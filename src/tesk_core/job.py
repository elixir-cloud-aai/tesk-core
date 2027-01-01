"""Kubernetes jobs of a task: its executors and filers."""

from collections.abc import Callable
from datetime import datetime, timedelta, timezone
import logging
import re
import time
from typing import Any

from kubernetes import client
from kubernetes.client.rest import ApiException
from kubernetes.utils import parse_quantity
from urllib3.exceptions import HTTPError

from tesk_core.Util import pprint

# Job conditions that end a job, when their status is "True"
JOB_COMPLETE_CONDITIONS = frozenset({"Complete", "SuccessCriteriaMet"})
JOB_FAILED_CONDITIONS = frozenset({"Failed", "FailureTarget"})
# Active deadline that fails a job (`Job.fail`), in seconds
FAIL_DEADLINE = 1
# Seconds to connect to and to wait for the Kubernetes API when deleting a
# job, per attempt, so that a stalled API server can't block the taskmaster
# (for a job whose pod wasn't scheduled in time, the next poll tries again)
DELETE_TIMEOUT = (5, 30)
# Why a job whose pod wasn't scheduled in time is failed, for the log
UNSCHEDULED_REASON = "its pod wasn't scheduled in time"
# Why a job whose pods can't be created is failed, for the log
NOT_CREATED_REASON = "its pods can't be created"
# Seconds to connect to and to wait for the Kubernetes API when reading a
# job's events, per attempt
EVENTS_TIMEOUT = (5, 10)
# The most characters of a message of Kubernetes in the log
MAX_MESSAGE_LENGTH = 2000
# Parts of the message of a `FailedCreate` event with which Kubernetes
# refuses a pod as it is: invalid (e.g. a request above the default limit of
# a `LimitRange`), or forbidden (e.g. by a `LimitRange`'s maximum, a quota
# that requires limits, or Pod Security admission)
REFUSED_MARKERS = (" is invalid: ", " is forbidden: ")
# Parts of the message with which a quota refuses a pod or claim for now: other
# tasks use it up, or its usage isn't known yet
QUOTA_MARKERS = ("exceeded quota", "status unknown for quota")
# Parts of such messages of refusals that can resolve by waiting: a quota, a
# service account or webhook that isn't there yet, or a namespace that is
# being deleted
TEMPORARY_MARKERS = (
    *QUOTA_MARKERS,
    "error looking up service account",
    "failed calling webhook",
    "because it is being terminated",
)
# A quota's usage in its refusal, left out of the log
QUOTA_USAGE_PATTERN = re.compile(r"used: \S+?(?=, limited: )")
# A quota's refusal: what the object requests, what the namespace uses, and the
# quota's hard limits, each as `name=quantity,...`
QUOTA_PATTERN = re.compile(
    r"exceeded quota: .*?, requested: (\S+), used: \S+, limited: (\S+)"
)
# Seconds after which the events of a job without pods are first read, so
# that jobs whose first pod is on its way don't read them
CREATE_CHECK_DELAY = 10
# The longest interval between reads of a job's events: the interval starts
# at `POD_CHECK_INTERVAL` and doubles after each read that doesn't end the
# job, so that jobs that wait long (e.g. for a quota) read them rarely; also
# the longest interval between tries to create a claim that a quota refuses
MAX_CREATE_CHECK_INTERVAL = 600
# Seconds that Kubernetes may wait before it retries a failed pod (its
# longest pod failure backoff), which a job whose pod failed gets on top of
# the max queue time
MAX_RETRY_BACKOFF = 360
# Whether the Kubernetes API refused to list events (no right to): then no
# job reads them again, and the warning is logged once per taskmaster
events_forbidden = False
# Seconds between checks of a job's pending pods, so that queued tasks
# don't list their pods on every poll
POD_CHECK_INTERVAL = 60
# Reasons why containers of a pending pod wait that don't resolve by
# waiting; pods that wait for other reasons (e.g., to be scheduled, or while
# a large image is pulled) are queued and keep waiting
CANNOT_START_REASONS = frozenset(
    {
        "CreateContainerConfigError",
        "ErrImagePull",
        "ImagePullBackOff",
        "InvalidImageName",
    }
)


def cannot_start(pod: client.V1Pod) -> client.V1ContainerStateWaiting | None:
    """Find a container of a pod that waits for a reason that won't resolve.

    Args:
        pod: The pod.

    Returns:
        The waiting state of the first such container, init containers
        included, or `None`.
    """
    statuses = (pod.status.init_container_statuses or []) + (
        pod.status.container_statuses or []
    )
    for status in statuses:
        waiting = status.state.waiting if status.state is not None else None
        if waiting is not None and waiting.reason in CANNOT_START_REASONS:
            return waiting
    return None


def permanent_create_error(message: str) -> bool:
    """Tell whether Kubernetes refuses to create a pod for good.

    Args:
        message: The message of a `FailedCreate` event of the pod's job.

    Returns:
        Whether the pod is invalid or forbidden for a reason that waiting
        can't resolve (see `REFUSED_MARKERS` and `TEMPORARY_MARKERS`); a
        pod that requests more than a quota's hard limit (`beyond_quota`)
        is refused for good.
    """
    if not any(marker in message for marker in REFUSED_MARKERS):
        return False
    if beyond_quota(message):
        return True
    return not any(marker in message for marker in TEMPORARY_MARKERS)


def beyond_quota(message: str) -> bool:
    """Tell whether an object that a quota refuses requests more than its limit.

    Args:
        message: The refusal: the message of a `FailedCreate` event of a
            pod's job, or of the API's error for the task's claim.

    Returns:
        Whether the message is a quota's refusal (`QUOTA_PATTERN`) in which
        the object alone requests more of a resource than the quota's hard
        limit, so that no other task's end makes room; `False` for other
        messages, or quantities that can't be read.
    """
    match = QUOTA_PATTERN.search(message)
    if match is None:
        return False
    try:
        requested = _quantities(match.group(1))
        limited = _quantities(match.group(2))
    except ValueError:
        return False
    return any(
        name in limited and amount > limited[name] for name, amount in requested.items()
    )


def _quantities(text: str) -> dict[str, Any]:
    """Read the resources of a quota's message.

    Args:
        text: The resources, as `name=quantity,...`.

    Returns:
        The quantity of each resource, by name.

    Raises:
        ValueError: If a quantity can't be read.
    """
    quantities = {}
    for pair in text.rstrip(",.").split(","):
        name, _, quantity = pair.partition("=")
        quantities[name] = parse_quantity(quantity)
    return quantities


def _event_time(event: Any) -> datetime:
    """Get when an event was last seen.

    Args:
        event: The event.

    Returns:
        The latest of its last timestamp, the last time its series (of
        repeats) was seen and its event time; else its creation time; the
        earliest time if none is set.
    """
    times = [
        seen
        for seen in (
            getattr(event, "last_timestamp", None),
            getattr(getattr(event, "series", None), "last_observed_time", None),
            getattr(event, "event_time", None),
        )
        if isinstance(seen, datetime)
    ]
    if times:
        return max(times)
    created = getattr(getattr(event, "metadata", None), "creation_timestamp", None)
    if isinstance(created, datetime):
        return created
    return datetime.min.replace(tzinfo=timezone.utc)


def error_reason(ex: Exception) -> str:
    """Describe an error of the Kubernetes API, without its response body.

    Args:
        ex: The error.

    Returns:
        The status and reason of an API error, or the error's text.
    """
    return f"{ex.status} {ex.reason}" if isinstance(ex, ApiException) else str(ex)


def is_transient(ex: ApiException | HTTPError) -> bool:
    """Tell whether an error of the Kubernetes API can pass by itself.

    Args:
        ex: The error.

    Returns:
        Whether the API didn't answer (no status), had too many requests
        (429), or failed itself (500 and above).
    """
    if not isinstance(ex, ApiException):
        return True
    return not ex.status or ex.status == 429 or ex.status >= 500


def shorten_message(message: str) -> str:
    """Shorten a message of Kubernetes for the log, which the task's user sees.

    Args:
        message: The message.

    Returns:
        The message without a quota's usage, which tells about other
        workloads of the namespace, cut after `MAX_MESSAGE_LENGTH`
        characters.
    """
    message = QUOTA_USAGE_PATTERN.sub("used: (not shown)", message)
    if len(message) <= MAX_MESSAGE_LENGTH:
        return message
    return message[:MAX_MESSAGE_LENGTH] + "…"


def unschedulable(pod: client.V1Pod) -> str | None:
    """Tell why the scheduler can't place a pod, if it can't.

    Args:
        pod: The pod.

    Returns:
        The message of the pod's condition `PodScheduled`, if it is `False`
        with the reason `Unschedulable` (e.g. no node has enough CPU or
        memory), or `None`.
    """
    for condition in pod.status.conditions or []:
        if (
            condition.type == "PodScheduled"
            and condition.status == "False"
            and condition.reason == "Unschedulable"
        ):
            message: str = condition.message or "no reason given"
            return message
    return None


class Job:
    """A Kubernetes job, run to completion.

    Attributes:
        name: Name of the job.
        namespace: Namespace of the job.
        status: Last known status: `Initialized`, `Running`, `Complete` or
            `Failed`.
        bv1: Client of the Kubernetes batch API.
        cv1: Client of the Kubernetes core API.
        timeout: Seconds after which pending pods that can't start (see
            `CANNOT_START_REASONS`) fail the job.
        failing_since: When the job was failed (`fail`), to wait for
            Kubernetes to mark it `Failed`; `None` before.
        pod_check_interval: Seconds between checks of pending pods.
        next_pod_check: When pending pods are checked next; `None` before
            the first check.
        failed_pods: The number of the job's failed pods last seen; when it
            grows, the job's new pods are checked again.
        body: The manifest of the job.
        max_queue: Seconds after which a pod that the scheduler can't place
            (`unschedulable`), or a job without pods that Kubernetes doesn't
            refuse for good (`check_not_created`), ends the job; `None` waits
            forever.
        no_pods_since: Since when the job has had no pods, as far as the
            taskmaster has seen; `None` while it has some.
        next_create_check: When the events of a job without pods are read
            next (`check_not_created`); `None` before the first check.
        create_check_interval: Seconds until the events are read again;
            doubles after each read up to `MAX_CREATE_CHECK_INTERVAL`.
        pods_seen_at: When the taskmaster last knew the job to have a pod:
            the poll that saw it, or for a pod that failed between two polls,
            the earlier one; then only events since count
            (`failed_create_message`). `None` before the job had a pod.
        seen_failed: The number of the job's failed pods at the last check.
        last_create_check: When the job's pods were last checked
            (`check_not_created`).
        end_reason: Why the job is ended (`end_unschedulable`), for the log
            when its deletion is rejected and it is failed instead.
        deleting: Whether a deletion of `end_unschedulable` failed, and is
            tried again; a job that is gone then counts as deleted.
        delete_unschedulable: Whether such a job is deleted, rather than
            failed and kept (`fail`).
        ended_by_taskmaster: Whether the taskmaster ended the job, rather than
            its pods: it failed it (`fail`, also in an earlier run, as the job's
            `activeDeadlineSeconds` shows) or deleted it
            (`delete_unscheduled`), e.g. as its pod couldn't start or be
            scheduled in time. The job's failure then isn't the executor's
            own: its container may never have run.
    """

    def __init__(
        self, body: dict[str, Any], name: str = "task-job", namespace: str = "default"
    ) -> None:
        """Describe the job; `run_to_completion` runs it.

        Args:
            body: The manifest of the job; its name is set to `name`.
            name: Name of the job.
            namespace: Namespace of the job.
        """
        self.name = name
        self.namespace = namespace
        self.status = "Initialized"
        self.bv1 = client.BatchV1Api()
        self.cv1 = client.CoreV1Api()
        self.timeout = 240
        self.failing_since: datetime | None = None
        self.pod_check_interval = POD_CHECK_INTERVAL
        self.next_pod_check: datetime | None = None
        self.failed_pods = 0
        self.max_queue: int | None = None
        self.no_pods_since: datetime | None = None
        self.next_create_check: datetime | None = None
        self.create_check_interval = float(self.pod_check_interval)
        self.pods_seen_at: datetime | None = None
        self.seen_failed = 0
        self.last_create_check: datetime | None = None
        self.end_reason = UNSCHEDULED_REASON
        self.delete_unschedulable = False
        self.deleting = False
        self.ended_by_taskmaster = False
        self.body = body
        self.body["metadata"]["name"] = self.name

    def run_to_completion(
        self,
        poll_interval: float,
        check_cancelled: Callable[[], bool],
        pod_timeout: int,
    ) -> str:
        """Create the job, or read it if it exists, and wait until it ends.

        Args:
            poll_interval: Seconds between status checks.
            check_cancelled: Tells whether the task was cancelled; if so, the
                job is deleted.
            pod_timeout: Seconds after which pending pods that can't start
                (see `CANNOT_START_REASONS`) fail the job.

        Returns:
            The final status: `Complete`, `Failed` or `Cancelled`. Only a
            cancelled job is deleted.

        Raises:
            ApiException: The Kubernetes API returned an error other than a
                conflict when creating the job.
        """
        logging.debug("Creating job '%s'...", self.name)
        logging.debug(pprint(self.body))
        self.timeout = pod_timeout
        try:
            self.bv1.create_namespaced_job(self.namespace, self.body)
        except ApiException as ex:
            if ex.status == 409:
                logging.debug("Reading existing job: %s ", self.name)
                self.bv1.read_namespaced_job(self.name, self.namespace)
            else:
                # Without the response body, which can repeat the manifest
                logging.debug(
                    "Can't create job '%s': %s %s", self.name, ex.status, ex.reason
                )
                raise ApiException(ex.status, ex.reason) from ex
        is_all_pods_running = False
        status, is_all_pods_running = self.get_status(is_all_pods_running)
        while status == "Running":
            if check_cancelled():
                self.delete_quietly()
                return "Cancelled"
            time.sleep(poll_interval)
            status, is_all_pods_running = self.get_status(is_all_pods_running)
        return status

    def get_status(self, is_all_pods_runnning: bool) -> tuple[str, bool]:
        """Get the status of the job.

        A pending pod that can't start (see `CANNOT_START_REASONS`) for
        longer than `timeout`, counted from its start or, if it hasn't
        started, its creation, fails the job (`fail`). With `max_queue`, a
        pod that the scheduler can't place (`unschedulable`) for longer than
        that, counted from its creation, ends the job
        (`end_unschedulable`). Pending pods are checked at most every
        `pod_check_interval` seconds, once the job has run for longer than
        `timeout` or `max_queue`. A job without pods whose pods Kubernetes
        refuses to create ends the job (`check_not_created`). A failed job
        runs until Kubernetes marks it `Failed`, for at most another
        `timeout`; then it counts as `Failed`, and is kept.

        Args:
            is_all_pods_runnning: Whether all pods of the job were found
                running (no longer pending) by an earlier call.

        Returns:
            The status (`Running`, `Complete` or `Failed`) and whether all
            pods of the job are running.
        """
        # A deletion of `end_unschedulable` that failed is tried again first,
        # whatever the job and its pods do meanwhile
        if self.deleting:
            self.status = self.delete_unscheduled()
            return self.status, is_all_pods_runnning
        job = self.bv1.read_namespaced_job(self.name, self.namespace)
        spec = getattr(job, "spec", None)
        if getattr(spec, "active_deadline_seconds", None) == FAIL_DEADLINE:
            self.ended_by_taskmaster = True
        self.status = "Running"
        # Only conditions with the status "True" count. `FailureTarget`
        # (Kubernetes 1.31+) comes before `Failed`, `SuccessCriteriaMet`
        # before `Complete`; other conditions (e.g., `Suspended`) leave the
        # job running
        for condition in job.status.conditions or []:
            if condition.status != "True":
                continue
            if condition.type in JOB_COMPLETE_CONDITIONS:
                self.status = "Complete"
                break
            if condition.type in JOB_FAILED_CONDITIONS:
                self.status = "Failed"
                break
        if self.status != "Running":
            return self.status, is_all_pods_runnning
        # A pod failed, so the job may have created a new one (a retry, or
        # the replacement of an evicted pod): check the pods again
        failed_pods = job.status.failed or 0
        if failed_pods > self.failed_pods:
            self.failed_pods = failed_pods
            is_all_pods_runnning = False
        # A job that an earlier run of the taskmaster failed (see `fail`)
        if (
            self.failing_since is None
            and getattr(spec, "active_deadline_seconds", None) == FAIL_DEADLINE
        ):
            self.failing_since = datetime.now(timezone.utc)
        if self.failing_since is not None:
            waited = (datetime.now(timezone.utc) - self.failing_since).total_seconds()
            if waited > self.timeout:
                logging.warning(
                    "Job '%s' wasn't marked failed within %s s", self.name, self.timeout
                )
                self.status = "Failed"
            return self.status, is_all_pods_runnning
        # A job without pods: Kubernetes may refuse to create them
        if self.check_not_created(job):
            return self.status, is_all_pods_runnning

        job_duration = 0.0
        if job.status.active and job.status.start_time:
            job_duration = (
                datetime.now(timezone.utc) - job.status.start_time
            ).total_seconds()
        now = datetime.now(timezone.utc)
        check_after = self.timeout
        if self.max_queue is not None:
            check_after = min(check_after, self.max_queue)
        if (
            job_duration > check_after
            and not is_all_pods_runnning
            and (self.next_pod_check is None or now >= self.next_pod_check)
        ):
            pods = (
                self.cv1.list_namespaced_pod(
                    self.namespace, label_selector=f"job-name={self.name}"
                )
            ).items
            is_all_pods_runnning = True
            failed = False
            # Whether a pod of the job ran (or runs), so that its container
            # ran and its logs are kept
            ran = any(pod.status.phase != "Pending" for pod in pods)
            for pod in pods:
                if pod.status.phase != "Pending":
                    continue
                # Also pods that aren't scheduled yet, so that an image pull
                # error after scheduling is still found
                is_all_pods_runnning = False
                since = pod.status.start_time or pod.metadata.creation_timestamp
                if since is None:
                    continue
                delta = (datetime.now(timezone.utc) - since).total_seconds()
                # Only with a max queue time, and only once it has passed
                if (
                    self.max_queue is not None
                    and delta > self.max_queue
                    and (scheduling := unschedulable(pod)) is not None
                ):
                    logging.error(
                        "Pod '%s' of job '%s' wasn't scheduled within %s s: %s",
                        pod.metadata.name,
                        self.name,
                        self.max_queue,
                        scheduling,
                    )
                    self.status = self.end_unschedulable(ran=ran)
                    failed = True
                    break
                waiting = cannot_start(pod)
                if delta > self.timeout and waiting is not None:
                    logging.info(
                        "Pod '%s' of job '%s' can't start: %s",
                        pod.metadata.name,
                        self.name,
                        waiting,
                    )
                    self.status = self.fail()
                    failed = True
                    break
            # Not after trying to fail the job: after an error, the next poll
            # tries again
            if not is_all_pods_runnning and not failed:
                self.next_pod_check = now + timedelta(seconds=self.pod_check_interval)

        return self.status, is_all_pods_runnning

    def check_not_created(self, job: Any) -> bool:
        """End the job if Kubernetes refuses to create its pods.

        A job whose pods Kubernetes refuses (e.g. an invalid pod, or one
        that a `LimitRange`, a quota or an admission policy forbids) has no
        pods, and only events (`FailedCreate`) tell why. This applies to a
        running job without pods: none active, ready or terminating, none
        succeeded, and not suspended (e.g. by a queue such as Kueue). A job
        that never had a pod has had none since it started or resumed
        (`status.startTime`).

        The latest such event is read once the job has had no pods for
        `CREATE_CHECK_DELAY` seconds, then after `create_check_interval`
        seconds, which doubles each time. A permanent refusal
        (`permanent_create_error`) ends the job at once. Otherwise, the job
        ends once it has had no pods for longer than `max_queue`, if set,
        checked at every poll; a job whose pod failed before gets another
        `MAX_RETRY_BACKOFF` seconds, as Kubernetes may wait that long before
        it retries. Ending the job is as for a pod that can't be scheduled
        (`end_unschedulable`): an executor whose pods never ran is deleted,
        so that the TESK API reports `SYSTEM_ERROR`. The log, which the TESK
        API shows in the task's system logs, has Kubernetes' message.

        Args:
            job: The job, as read from the Kubernetes API.

        Returns:
            Whether the job was ended; `status` is set then.
        """
        status = job.status
        now = datetime.now(timezone.utc)
        has_pods = bool(
            status.active
            or getattr(status, "ready", None)
            or getattr(status, "terminating", None)
            or status.succeeded
        )
        failed = status.failed or 0
        if has_pods:
            self.pods_seen_at = now
        elif failed > self.seen_failed:
            # A pod failed since the last check, so it existed then, and the
            # job has had no pods only since
            self.pods_seen_at = self.last_create_check or now
            self.no_pods_since = None
            self.create_check_interval = float(self.pod_check_interval)
        self.seen_failed = failed
        self.last_create_check = now
        # A job that resumes counts as suspended until the job controller
        # has seen it (and reset its start time): its `Suspended` condition
        # is still true until then
        suspended = getattr(getattr(job, "spec", None), "suspend", None) or any(
            condition.type == "Suspended" and condition.status == "True"
            for condition in status.conditions or []
        )
        if has_pods or suspended:
            self.no_pods_since = None
            self.next_create_check = None
            self.create_check_interval = float(self.pod_check_interval)
            return False
        if self.no_pods_since is None:
            self.no_pods_since = now
            started = getattr(status, "start_time", None)
            if (
                not failed
                and self.pods_seen_at is None
                and isinstance(started, datetime)
            ):
                # A job that never had a pod has had none since it started
                # (or resumed, after a suspension), also for a taskmaster
                # that restarted
                self.no_pods_since = min(started, now)
            self.next_create_check = now + timedelta(seconds=CREATE_CHECK_DELAY)
        waited = (now - self.no_pods_since).total_seconds()
        max_wait = None
        if self.max_queue is not None:
            max_wait = self.max_queue + (MAX_RETRY_BACKOFF if status.failed else 0)
        timed_out = max_wait is not None and waited > max_wait
        if (
            not timed_out
            and self.next_create_check is not None
            and now < self.next_create_check
        ):
            return False
        self.next_create_check = now + timedelta(seconds=self.create_check_interval)
        self.create_check_interval = min(
            2 * self.create_check_interval, MAX_CREATE_CHECK_INTERVAL
        )
        message = self.failed_create_message(job)
        if message is not None and permanent_create_error(message):
            logging.error(
                "Pods of job '%s' can't be created: %s",
                self.name,
                shorten_message(message),
            )
            self.status = self.end_unschedulable(reason=NOT_CREATED_REASON)
            return True
        if timed_out:
            logging.error(
                "No pod of job '%s' was created within %s s: %s",
                self.name,
                max_wait,
                shorten_message(message)
                if message is not None
                else "see the job's events (kubectl describe job)",
            )
            self.status = self.end_unschedulable(reason=NOT_CREATED_REASON)
            return True
        return False

    def failed_create_message(self, job: Any) -> str | None:
        """Read why Kubernetes last refused to create a pod of the job.

        Lists the job's `FailedCreate` events (of this job, by its UID, not
        of an earlier one of the same name); if the job had a pod, only
        events last seen since the taskmaster last knew it to have one
        (`pods_seen_at`) count, so that a refusal from before a pod that was
        created after all doesn't end its retry. The Kubernetes API refuses
        the list if the taskmaster's role doesn't grant `list` on `events`:
        then a warning is logged, once per taskmaster, and no job reads
        events again (`events_forbidden`).
        Other errors are logged as warnings (at most once per check); the
        next check tries again.

        Args:
            job: The job, as read from the Kubernetes API.

        Returns:
            The message of the latest such event, or `None` if there is none
            or it can't be read.
        """
        global events_forbidden  # noqa: PLW0603 -- shared by the task's jobs
        if events_forbidden:
            return None
        selector = (
            f"involvedObject.kind=Job,involvedObject.name={self.name}"
            ",reason=FailedCreate"
        )
        uid = getattr(getattr(job, "metadata", None), "uid", None)
        if uid:
            selector += f",involvedObject.uid={uid}"
        try:
            events = self.cv1.list_namespaced_event(
                self.namespace,
                field_selector=selector,
                _request_timeout=EVENTS_TIMEOUT,
            ).items
        except ApiException as ex:
            if ex.status == 403:
                events_forbidden = True
                logging.warning(
                    "Can't read the events of job '%s' (%s %s): a pod that"
                    " Kubernetes refuses to create ends the task only after"
                    " TESK_MAX_QUEUE_SECONDS, if set; grant the taskmaster's"
                    " role 'list' on 'events'",
                    self.name,
                    ex.status,
                    ex.reason,
                )
            else:
                logging.warning(
                    "Can't read the events of job '%s' (%s)", self.name, ex.status
                )
            return None
        except HTTPError as ex:
            logging.warning("Can't read the events of job '%s' (%s)", self.name, ex)
            return None
        if self.pods_seen_at is not None:
            # Event times have whole seconds
            since = self.pods_seen_at.replace(microsecond=0)
            events = [event for event in events if _event_time(event) >= since]
        if not events:
            return None
        message: str | None = max(events, key=_event_time).message
        return message

    def end_unschedulable(
        self, ran: bool = False, reason: str = UNSCHEDULED_REASON
    ) -> str:
        """End the job, as its pod can't be scheduled (or created) in time.

        Deletes it (`delete_unscheduled`) if `delete_unschedulable` and none
        of its pods ran or failed before (so its container never ran);
        otherwise fails it (`fail`), which keeps the logs of pods that ran.

        Args:
            ran: Whether a pod of the job ran, or runs.
            reason: Why the job is ended, for the log (`end_reason`).

        Returns:
            The job's status, as `delete_unscheduled` or `fail`.
        """
        self.end_reason = reason
        if not self.delete_unschedulable or self.failed_pods or ran:
            return self.fail(reason)
        return self.delete_unscheduled()

    def delete_unscheduled(self) -> str:
        """Delete the job whose pod wasn't scheduled, or created, in time.

        If the Kubernetes API rejects the deletion (a client error), fails
        the job instead (`fail`). After other errors, including a request
        that times out (`DELETE_TIMEOUT`), the next poll tries again
        (`deleting`), so that the job can't run after the task stopped.

        Returns:
            The job's status: `Failed` once deleted (or already gone),
            `Running` to try again, otherwise as `fail`.
        """
        self.ended_by_taskmaster = True
        try:
            self.delete(request_timeout=DELETE_TIMEOUT)
        except ApiException as ex:
            if ex.status == 404:
                return "Failed"
            if ex.status is not None and 400 <= ex.status < 500:
                return self.fail(self.end_reason)
            logging.warning("Can't delete job '%s' (%s) yet", self.name, ex.status)
            self.deleting = True
            return "Running"
        except HTTPError as ex:
            logging.warning("Can't delete job '%s' (%s) yet", self.name, ex)
            self.deleting = True
            return "Running"
        return "Failed"

    def fail(self, reason: str = "its pod can't start") -> str:
        """Fail the job, and keep it.

        Sets an active deadline that has passed (`FAIL_DEADLINE`), so that
        Kubernetes deletes the job's active pods and marks the job `Failed`
        with the reason `DeadlineExceeded`. If the Kubernetes API rejects the
        change (a client error, e.g. a role without `patch` on jobs), the job
        is deleted instead, as it can't be left waiting; after other errors
        (e.g. server errors or no response), the next poll tries again.

        Args:
            reason: Why the job is failed, for the log.

        Returns:
            The job's status: `Running` while Kubernetes fails it, or the
            next poll tries again; `Failed` if the change was rejected.
        """
        self.ended_by_taskmaster = True
        logging.info("Failing job '%s': %s", self.name, reason)
        try:
            self.bv1.patch_namespaced_job(
                self.name,
                self.namespace,
                {"spec": {"activeDeadlineSeconds": FAIL_DEADLINE}},
            )
        except ApiException as ex:
            if ex.status is not None and 400 <= ex.status < 500:
                logging.error(
                    "Can't fail job '%s' (%s); deleting it", self.name, ex.status
                )
                self.delete_quietly()
                return "Failed"
            logging.warning("Can't fail job '%s' (%s) yet", self.name, ex.status)
            return "Running"
        self.failing_since = datetime.now(timezone.utc)
        return "Running"

    def wait_failed(self, poll_interval: float, timeout: float) -> bool:
        """Wait until Kubernetes marks the job `Failed`.

        A job counts as failed already with `FailureTarget` (Kubernetes
        1.31+), while its pods may still terminate; Kubernetes sets `Failed`
        once they have. Whoever goes on after the job's failure, e.g. with
        the next executor on the same volume, waits for that.

        Args:
            poll_interval: Seconds between reads of the job.
            timeout: Seconds after which to give up.

        Returns:
            Whether the job has the condition `Failed` (with the status
            `True`) within `timeout`.
        """
        deadline = time.monotonic() + timeout
        while True:
            job = self.bv1.read_namespaced_job(self.name, self.namespace)
            conditions = (job.status.conditions if job.status else None) or []
            if any(c.type == "Failed" and c.status == "True" for c in conditions):
                return True
            if time.monotonic() >= deadline:
                logging.warning(
                    "Job '%s' wasn't marked failed within %s s", self.name, timeout
                )
                return False
            time.sleep(poll_interval)

    def delete_quietly(self) -> None:
        """Delete the job, with a timeout; log an error if that fails.

        On cancellation, on an interrupt of the taskmaster, and if the
        Kubernetes API rejects failing the job (`fail`); see
        `delete_job_quietly`.
        """
        _quietly(self.name, lambda: self.delete(request_timeout=DELETE_TIMEOUT))

    def delete(self, request_timeout: tuple[float, float] | None = None) -> None:
        """Delete the job and, in the background, its pods.

        Only on cancellation, on an interrupt of the taskmaster, if the
        Kubernetes API rejects failing it (`fail`), and for an executor whose
        pod wasn't scheduled in time, or that Kubernetes refuses to create
        (`delete_unscheduled`).

        Args:
            request_timeout: Seconds to connect and to wait for the
                Kubernetes API, per attempt; none by default.
        """
        delete_job(self.bv1, self.name, self.namespace, request_timeout)


def delete_job(
    bv1: client.BatchV1Api,
    name: str,
    namespace: str,
    request_timeout: tuple[float, float] | None = None,
) -> None:
    """Delete a job and, in the background, its pods.

    Args:
        bv1: The client of the batch API.
        name: Name of the job.
        namespace: Namespace of the job.
        request_timeout: Seconds to connect and to wait for the Kubernetes
            API, per attempt; none by default.
    """
    logging.info("Deleting job '%s'", name)
    bv1.delete_namespaced_job(
        name,
        namespace,
        body=client.V1DeleteOptions(propagation_policy="Background"),
        _request_timeout=request_timeout,
    )


def delete_job_quietly(bv1: client.BatchV1Api, name: str, namespace: str) -> None:
    """Delete a job (`delete_job`) with a timeout; log an error if that fails.

    A job that is already gone counts as deleted. Other errors, including a
    request that times out (`DELETE_TIMEOUT`), are logged, not raised, so
    that the taskmaster goes on (e.g. deletes the task's PVC and stops).

    Args:
        bv1: The client of the batch API.
        name: Name of the job.
        namespace: Namespace of the job.
    """
    _quietly(name, lambda: delete_job(bv1, name, namespace, DELETE_TIMEOUT))


def _quietly(name: str, delete: Callable[[], None]) -> None:
    """Delete a job; a job that is gone is no error, others are logged.

    Args:
        name: Name of the job, for the log.
        delete: Deletes the job.
    """
    try:
        delete()
    except ApiException as ex:
        if ex.status == 404:
            logging.debug("Job '%s' is already gone", name)
            return
        reason = " ".join(str(part) for part in (ex.status, ex.reason) if part)
        logging.error("Can't delete job '%s' (%s)", name, reason)
    except HTTPError as ex:
        logging.error("Can't delete job '%s' (%s)", name, ex)
