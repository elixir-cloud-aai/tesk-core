"""The persistent volume claim of a task."""

from collections.abc import Callable
import json
import logging
import os
import time
from typing import Any

from kubernetes import client
from kubernetes.client.rest import ApiException

from tesk_core.job import (
    MAX_CREATE_CHECK_INTERVAL,
    POD_CHECK_INTERVAL,
    beyond_quota,
    shorten_message,
)
from tesk_core.Util import pprint

# Parts of the message with which Kubernetes refuses a claim because of a
# quota, for a reason that can resolve by waiting: other claims use the quota
# up, its usage isn't known yet, or it changed while Kubernetes counted the
# claim
QUOTA_MARKERS = (
    "exceeded quota",
    "status unknown for quota",
    "cannot be fulfilled on resourcequotas",
)


class QuotaRefusedError(ApiException):
    """A quota refuses the claim (`QUOTA_MARKERS`).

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
        `QUOTA_MARKERS`; otherwise `None`.
    """
    if ex.status not in (403, 409):
        return None
    try:
        body = json.loads(ex.body or "")
    except ValueError:
        return None
    message = body.get("message") if isinstance(body, dict) else None
    if isinstance(message, str) and any(marker in message for marker in QUOTA_MARKERS):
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
        """
        logging.debug("Creating PVC...")
        logging.debug(pprint(self.spec))
        try:
            return self.cv1.create_namespaced_persistent_volume_claim(
                self.namespace, self.spec
            )
        except ApiException as ex:
            refusal = quota_refusal(ex)
            if ex.status == 409 or refusal is not None:
                logging.debug("Reading existing PVC: %s", self.name)
                try:
                    return self.cv1.read_namespaced_persistent_volume_claim(
                        self.name, self.namespace
                    )
                except ApiException as read_ex:
                    if refusal is None or read_ex.status != 404:
                        raise
                raise QuotaRefusedError(ex.status, ex.reason, refusal) from ex
            # Without the response body, which can repeat the request
            logging.debug(
                "Can't create PVC '%s': %s %s", self.name, ex.status, ex.reason
            )
            raise ApiException(ex.status, ex.reason) from ex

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

        Args:
            poll_interval: Seconds between checks for cancellation.
            check_cancelled: Tells whether the task was cancelled.
            max_queue: Seconds after which to give up; `None` waits forever.

        Returns:
            `Created` (or it exists), `Failed` if the quota refuses the
            claim for good or for longer than `max_queue`, or `Cancelled`.

        Raises:
            ApiException: The Kubernetes API returned an error other than a
                quota's refusal, at any try.
        """
        next_try = time.monotonic()
        deadline = None if max_queue is None else next_try + max_queue
        interval = float(POD_CHECK_INTERVAL)
        waiting = False
        while True:
            now = time.monotonic()
            if now >= next_try:
                try:
                    self.create()
                    return "Created"
                except QuotaRefusedError as ex:
                    message = ex.message
                if beyond_quota(message):
                    logging.error(
                        "PVC '%s' can't be created: %s",
                        self.name,
                        shorten_message(message),
                    )
                    return "Failed"
                if deadline is not None and now >= deadline:
                    logging.error(
                        "PVC '%s' wasn't created within %s s: %s",
                        self.name,
                        max_queue,
                        shorten_message(message),
                    )
                    return "Failed"
                if not waiting:
                    logging.warning(
                        "PVC '%s' can't be created yet; waiting for the quota: %s",
                        self.name,
                        shorten_message(message),
                    )
                    waiting = True
                next_try = now + interval
                if deadline is not None:
                    next_try = min(next_try, deadline)
                interval = min(2 * interval, MAX_CREATE_CHECK_INTERVAL)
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
