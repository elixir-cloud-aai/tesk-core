"""The persistent volume claim of a task."""

from collections.abc import Callable
import json
import logging
import os
import time
from typing import Any

from kubernetes import client
from kubernetes.client.rest import ApiException
from urllib3.exceptions import HTTPError

from tesk_core.job import (
    MAX_CREATE_CHECK_INTERVAL,
    POD_CHECK_INTERVAL,
    QUOTA_MARKERS,
    beyond_quota,
    error_reason,
    is_transient,
    shorten_message,
)
from tesk_core.Util import pprint

# Part of the message with which Kubernetes refuses a claim because the quota
# changed while it counted the claim: no sign that the quota is full
CONFLICT_MARKER = "cannot be fulfilled on resourcequotas"
# Seconds after which a claim is tried again after such a conflict
CONFLICT_RETRY_INTERVAL = 5
# Seconds to connect to and to wait for the Kubernetes API when creating or
# reading a claim; without them, an API that never answers would block the
# taskmaster, which then notices neither a cancellation nor the max queue time
REQUEST_TIMEOUT = (5, 30)


class QuotaRefusedError(ApiException):
    """A quota refuses the claim (`QUOTA_MARKERS`, `CONFLICT_MARKER`).

    Attributes:
        message: Kubernetes' message.
    """

    def __init__(self, status: int, reason: str, message: str) -> None:
        """Describe the refusal.

        Args:
            status: The HTTP status of the Kubernetes API's response.
            reason: Its reason.
            message: Kubernetes' message.
        """
        super().__init__(status, reason)
        self.message = message


def quota_refusal(ex: ApiException) -> str | None:
    """Get the message with which a quota refuses a claim.

    Args:
        ex: The error of the Kubernetes API when creating the claim.

    Returns:
        The message in the error's response body, if the API refused the
        request (status 403 or 409) and the message has one of
        `QUOTA_MARKERS` or `CONFLICT_MARKER`; otherwise `None`.
    """
    if ex.status not in (403, 409):
        return None
    try:
        body = json.loads(ex.body or "")
    except ValueError:
        return None
    message = body.get("message") if isinstance(body, dict) else None
    markers = (*QUOTA_MARKERS, CONFLICT_MARKER)
    if isinstance(message, str) and any(marker in message for marker in markers):
        return message
    return None


class PVC:
    """The persistent volume claim of a task, shared by its jobs.

    Attributes:
        name: Name of the claim.
        spec: The manifest of the claim.
        subpath_idx: Index of the next subpath (`get_subpath`).
        namespace: Namespace of the claim.
        cv1: Client of the Kubernetes core API.
        volume_mounts: Volume mounts of the task's paths on the claim
            (`set_volume_mounts`).
    """

    volume_mounts: list[dict[str, Any]]

    def __init__(
        self,
        name: str = "task-pvc",
        size_gb: int = 1,
        namespace: str = "default",
        owner_references: list[dict[str, str]] | None = None,
    ) -> None:
        """Describe the claim; `create` creates it.

        The environment variable `STORAGE_CLASS_NAME` sets a storage class
        other than the cluster's default.

        Args:
            name: Name of the claim.
            size_gb: Requested storage, in GiB.
            namespace: Namespace of the claim.
            owner_references: Owners of the claim (e.g. the taskmaster's
                job), with which Kubernetes deletes it; none if empty.
        """
        self.name = name
        metadata: dict[str, Any] = {"name": name}
        if owner_references:
            metadata["ownerReferences"] = list(owner_references)
        self.spec: dict[str, Any] = {
            "apiVersion": "v1",
            "kind": "PersistentVolumeClaim",
            "metadata": metadata,
            "spec": {
                "accessModes": ["ReadWriteOnce"],
                "resources": {"requests": {"storage": str(size_gb) + "Gi"}},
            },
        }

        self.subpath_idx = 0
        self.namespace = namespace
        self.cv1 = client.CoreV1Api()

        # The environment variable 'TESK_API_TASKMASTER_ENVIRONMENT_STORAGE_CLASS_NAME'
        # can be set to the preferred, non-default, user-defined storageClass
        if os.environ.get("STORAGE_CLASS_NAME") is not None:
            self.spec["spec"].update(
                {"storageClassName": os.environ.get("STORAGE_CLASS_NAME")}
            )

    def set_volume_mounts(self, mounts: list[dict[str, Any]]) -> None:
        """Set the volume mounts of the task's paths on the claim.

        Args:
            mounts: The volume mounts.
        """
        self.volume_mounts = mounts

    def get_subpath(self) -> str:
        """Get a new subpath of the claim.

        Returns:
            The subpath, `dir<n>`, with `n` counting up from 0.
        """
        subpath = "dir" + str(self.subpath_idx)
        self.subpath_idx += 1
        return subpath

    def create(self) -> Any:
        """Create the claim, or read it if it exists.

        A claim that exists (of an earlier attempt of the taskmaster's pod)
        is also read if a quota refuses the request: Kubernetes checks the
        quota first.

        Returns:
            The claim, as returned by the Kubernetes API.

        Raises:
            QuotaRefusedError: A quota refuses the claim, and it doesn't
                exist.
            ApiException: The Kubernetes API returned another error than a
                conflict.
            HTTPError: The Kubernetes API didn't answer (`REQUEST_TIMEOUT`).
        """
        logging.debug("Creating PVC...")
        logging.debug(pprint(self.spec))
        try:
            return self.cv1.create_namespaced_persistent_volume_claim(
                self.namespace, self.spec, _request_timeout=REQUEST_TIMEOUT
            )
        except ApiException as ex:
            error = ex
        # Outside of `except`, so that the traceback of an error raised here
        # doesn't show the refusal's body, with the quota's usage
        refusal = quota_refusal(error)
        if error.status != 409 and refusal is None:
            # Without the response body, which can repeat the request
            logging.debug(
                "Can't create PVC '%s': %s %s", self.name, error.status, error.reason
            )
            raise ApiException(error.status, error.reason)
        logging.debug("Reading existing PVC: %s", self.name)
        try:
            return self.cv1.read_namespaced_persistent_volume_claim(
                self.name, self.namespace, _request_timeout=REQUEST_TIMEOUT
            )
        except ApiException as ex:
            if refusal is None or ex.status != 404:
                raise
        raise QuotaRefusedError(error.status, error.reason, refusal)

    def create_within_quota(
        self,
        poll_interval: float,
        check_cancelled: Callable[[], bool],
        max_queue: int | None = None,
    ) -> str:
        """Create the claim (`create`); wait while a quota has no room for it.

        A claim that a quota refuses is tried again after
        `POD_CHECK_INTERVAL` seconds, then after twice as long each time, up
        to `MAX_CREATE_CHECK_INTERVAL`, and a last time after `max_queue`. A
        claim that alone requests more than the quota's limit
        (`beyond_quota`) isn't waited for. The log, which the TESK API shows
        in the task's system logs, has Kubernetes' message.

        A conflict on the quota is tried again after
        `CONFLICT_RETRY_INTERVAL` seconds. Once the task waits, an error that
        can pass (`is_transient`) doesn't end the wait: it is tried again
        like a refusal, within the same `max_queue`.

        Args:
            poll_interval: Seconds between checks for cancellation.
            check_cancelled: Tells whether the task was cancelled.
            max_queue: Seconds after which to give up; `None` waits forever.

        Returns:
            `Created` (or it exists), `Failed` if the claim is refused for
            good or not created within `max_queue`, or `Cancelled`. After the
            last two, the claim can still exist, if a request had no answer.

        Raises:
            ApiException: The Kubernetes API returned an error other than a
                quota's refusal, at the first try or one that can't pass.
            HTTPError: The Kubernetes API didn't answer the first try.
        """
        next_try = time.monotonic()
        deadline = None if max_queue is None else next_try + max_queue
        interval = float(POD_CHECK_INTERVAL)
        waiting = False
        warned = False
        while True:
            now = time.monotonic()
            if now >= next_try:
                conflict = False
                try:
                    self.create()
                    return "Created"
                except QuotaRefusedError as ex:
                    message = shorten_message(ex.message)
                    if beyond_quota(ex.message):
                        logging.error(
                            "PVC '%s' can't be created: %s", self.name, message
                        )
                        return "Failed"
                    conflict = CONFLICT_MARKER in ex.message
                    if conflict:
                        logging.info(
                            "PVC '%s' can't be created yet: %s", self.name, message
                        )
                    elif not warned:
                        logging.warning(
                            "PVC '%s' can't be created yet; waiting for the quota: %s",
                            self.name,
                            message,
                        )
                        warned = True
                except (ApiException, HTTPError) as ex:
                    if not waiting or not is_transient(ex):
                        raise
                    message = error_reason(ex)
                    logging.warning(
                        "PVC '%s' can't be created yet (%s)", self.name, message
                    )
                waiting = True
                if deadline is not None and now >= deadline:
                    logging.error(
                        "PVC '%s' wasn't created within %s s: %s",
                        self.name,
                        max_queue,
                        message,
                    )
                    return "Failed"
                if conflict:
                    next_try = now + CONFLICT_RETRY_INTERVAL
                else:
                    next_try = now + interval
                    interval = min(2 * interval, MAX_CREATE_CHECK_INTERVAL)
                if deadline is not None:
                    next_try = min(next_try, deadline)
            time.sleep(poll_interval)
            if check_cancelled():
                return "Cancelled"

    def delete(self, request_timeout: tuple[float, float] | None = None) -> None:
        """Delete the claim.

        Args:
            request_timeout: Seconds to connect to and to wait for the
                Kubernetes API, per attempt; none waits as long as it takes.
        """
        cv1 = client.CoreV1Api()
        kwargs: dict[str, Any] = {}
        if request_timeout is not None:
            kwargs["_request_timeout"] = request_timeout
        cv1.delete_namespaced_persistent_volume_claim(
            self.name, self.namespace, body=client.V1DeleteOptions(), **kwargs
        )
