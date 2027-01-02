"""Tests for claims that a storage quota refuses (issue #196)."""

from argparse import Namespace
from collections.abc import Callable
import json
import logging
from pathlib import Path
import traceback
from typing import Any
from unittest.mock import MagicMock, patch

from kubernetes.client.rest import ApiException
import pytest
from urllib3.exceptions import MaxRetryError, ReadTimeoutError

from tesk_core import pvc as pvc_module
from tesk_core import taskmaster
from tesk_core.job import MAX_MESSAGE_LENGTH, Job
from tesk_core.pvc import PVC, QuotaRefusedError
from tesk_core.taskmaster import run_task

RESOURCES = Path(__file__).parent / "resources"
QUOTA = (
    'persistentvolumeclaims "task-1-pvc" is forbidden: exceeded quota: q,'
    " requested: requests.storage=1Gi, used: requests.storage=8Gi,"
    " limited: requests.storage=8Gi"
)
# How it is logged: without the namespace's usage
QUOTA_LOGGED = QUOTA.replace("used: requests.storage=8Gi", "used: (not shown)")
TOO_LARGE = (
    'persistentvolumeclaims "task-1-pvc" is forbidden: exceeded quota: q,'
    " requested: requests.storage=9Gi, used: requests.storage=0,"
    " limited: requests.storage=8Gi"
)
STATUS_UNKNOWN = (
    'persistentvolumeclaims "task-1-pvc" is forbidden: status unknown for'
    " quota: q, resources: requests.storage"
)
# Kubernetes couldn't count the claim, as other requests changed the quota
QUOTA_CONFLICT = (
    'Operation cannot be fulfilled on resourcequotas "q": the object has been'
    " modified; please apply your changes to the latest version and try again"
)
NO_PERMISSION = (
    'persistentvolumeclaims is forbidden: User "u" cannot create resource'
    ' "persistentvolumeclaims" in API group "" in the namespace "tesk"'
)


def error(message: str | None, status: int = 403) -> ApiException:
    """Build an error of the Kubernetes API.

    Args:
        message: The message of its response body; none for no body.
        status: The HTTP status.

    Returns:
        The error.
    """
    ex = ApiException(status=status, reason="Reason")
    if message is not None:
        ex.body = json.dumps({"kind": "Status", "message": message})
    return ex


NOT_FOUND = error("not found", 404)


class Clock:
    """A clock that only `sleep` moves on, in place of the module `time`."""

    def __init__(self) -> None:
        """Start at a time other than 0."""
        self.now = 1000.0

    def monotonic(self) -> float:
        """Get the time.

        Returns:
            The time, in seconds.
        """
        return self.now

    def sleep(self, seconds: float) -> None:
        """Move the time on.

        Args:
            seconds: The seconds to move on.
        """
        self.now += seconds


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> Clock:
    """Replace the clock of the module.

    Args:
        monkeypatch: The fixture that restores the clock afterwards.

    Returns:
        The clock.
    """
    fake = Clock()
    monkeypatch.setattr(pvc_module, "time", fake)
    return fake


@pytest.fixture
def pvc() -> PVC:
    """Get a claim whose Kubernetes client is mocked and finds no claim.

    Returns:
        The claim.
    """
    claim = PVC("task-1-pvc", 1, "tesk")
    claim.cv1 = MagicMock()
    claim.cv1.read_namespaced_persistent_volume_claim.side_effect = NOT_FOUND
    return claim


def refuse(pvc: PVC, clock: Clock, *results: Any) -> list[float]:
    """Let the Kubernetes API answer the creations of a claim in turn.

    Args:
        pvc: The claim.
        clock: The clock.
        *results: The answers: errors, or the claim; the last one repeats.

    Returns:
        The times of the creations, in seconds since now, filled later.
    """
    start = clock.now
    times: list[float] = []

    def create(namespace: str, body: Any, **kwargs: Any) -> Any:
        result = results[min(len(times), len(results) - 1)]
        times.append(clock.now - start)
        if isinstance(result, Exception):
            raise result
        return result

    pvc.cv1.create_namespaced_persistent_volume_claim.side_effect = create
    return times


def never() -> bool:
    """Tell that the task isn't cancelled.

    Returns:
        False.
    """
    return False


@pytest.mark.parametrize(
    "refusal",
    [error(QUOTA), error(STATUS_UNKNOWN)],
    ids=["used up", "status unknown"],
)
def test_waits_until_quota_has_room(
    refusal: ApiException, pvc: PVC, clock: Clock, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that a refused claim is created once the quota has room again.

    It is tried again after a minute, then after twice as long each time. The
    first refusal is logged once, without the namespace's usage.

    Args:
        refusal: The refusal.
        pvc: The claim.
        clock: The clock.
        caplog: The captured log.
    """
    caplog.set_level(logging.INFO)
    times = refuse(pvc, clock, refusal, refusal, refusal, MagicMock())

    assert pvc.create_within_quota(5, never) == "Created"

    assert times == [0, 60, 180, 420]
    waiting = [r.getMessage() for r in caplog.records if "waiting" in r.getMessage()]
    assert len(waiting) == 1
    assert "task-1-pvc" in waiting[0]
    assert "used: requests.storage" not in caplog.text


def test_conflict_is_tried_again_soon(
    pvc: PVC, clock: Clock, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that a conflict on the quota isn't taken for a full quota.

    It is tried again after a few seconds, without a warning, and doesn't
    make the waits for a full quota longer.

    Args:
        pvc: The claim.
        clock: The clock.
        caplog: The captured log.
    """
    conflict = error(QUOTA_CONFLICT, 409)
    times = refuse(
        pvc,
        clock,
        conflict,
        conflict,
        error(QUOTA),
        conflict,
        error(QUOTA),
        MagicMock(),
    )

    assert pvc.create_within_quota(1, never) == "Created"

    assert times == [0, 5, 10, 70, 75, 195]
    assert caplog.text.count("waiting for the quota") == 1


def test_conflicts_end_at_max_queue(pvc: PVC, clock: Clock) -> None:
    """Test that conflicts are tried again within the max queue time only.

    Args:
        pvc: The claim.
        clock: The clock.
    """
    times = refuse(pvc, clock, error(QUOTA_CONFLICT, 409))

    assert pvc.create_within_quota(1, never, 12) == "Failed"

    assert times == [0, 5, 10, 12]


TRANSIENT = {
    "too many requests": error("slow down", 429),
    "server error": error("quota evaluation timed out", 500),
    "unavailable": error(None, 503),
    "no status": ApiException(status=0, reason="SSLError"),
    "no connection": MaxRetryError(MagicMock(), "/api"),
    "no answer": ReadTimeoutError(MagicMock(), "/api", "Read timed out."),
}


@pytest.mark.parametrize("problem", TRANSIENT.values(), ids=TRANSIENT.keys())
def test_transient_error_while_waiting_is_tried_again(
    problem: Exception, pvc: PVC, clock: Clock, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that an error that can pass doesn't end the wait, nor restart it.

    Args:
        problem: The error.
        pvc: The claim.
        clock: The clock.
        caplog: The captured log.
    """
    times = refuse(pvc, clock, error(QUOTA), problem, problem, MagicMock())

    assert pvc.create_within_quota(5, never) == "Created"

    assert times == [0, 60, 180, 420]
    assert caplog.text.count("PVC 'task-1-pvc' can't be created yet (") == 2


@pytest.mark.parametrize("problem", TRANSIENT.values(), ids=TRANSIENT.keys())
def test_transient_error_reading_claim_while_waiting(
    problem: Exception, pvc: PVC, clock: Clock
) -> None:
    """Test that an error reading the claim after a refusal is tried again.

    Args:
        problem: The error.
        pvc: The claim.
        clock: The clock.
    """
    times = refuse(pvc, clock, error(QUOTA))
    existing = MagicMock()
    pvc.cv1.read_namespaced_persistent_volume_claim.side_effect = [
        NOT_FOUND,
        problem,
        existing,
    ]

    assert pvc.create_within_quota(5, never) == "Created"

    assert times == [0, 60, 180]


def test_requests_have_a_timeout(pvc: PVC, clock: Clock) -> None:
    """Test that a Kubernetes API that never answers can't block the wait.

    Without a timeout, the client waits forever, and the task notices neither
    its max queue time nor a cancellation.

    Args:
        pvc: The claim.
        clock: The clock.
    """
    refuse(pvc, clock, error(QUOTA))

    assert pvc.create_within_quota(5, never, 1) == "Failed"

    for request in (
        pvc.cv1.create_namespaced_persistent_volume_claim,
        pvc.cv1.read_namespaced_persistent_volume_claim,
    ):
        assert request.call_count == 2
        for call in request.call_args_list:
            assert call.kwargs["_request_timeout"] == (5, 30)


def test_transient_errors_end_at_max_queue(
    pvc: PVC, clock: Clock, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that errors while waiting don't extend the max queue time.

    Args:
        pvc: The claim.
        clock: The clock.
        caplog: The captured log.
    """
    times = refuse(pvc, clock, error(QUOTA), error(None, 503))

    assert pvc.create_within_quota(5, never, 100) == "Failed"

    assert times == [0, 60, 100]
    assert "PVC 'task-1-pvc' wasn't created within 100 s: 503 Reason" in caplog.text


def test_other_error_while_waiting_is_raised(pvc: PVC, clock: Clock) -> None:
    """Test that an error that can't pass ends the wait.

    Args:
        pvc: The claim.
        clock: The clock.
    """
    times = refuse(pvc, clock, error(QUOTA), error(NO_PERMISSION))

    with pytest.raises(ApiException) as raised:
        pvc.create_within_quota(5, never)

    assert raised.value.status == 403
    assert times == [0, 60]


def test_tries_at_most_every_ten_minutes(pvc: PVC, clock: Clock) -> None:
    """Test that the interval between tries stops growing, and has no end.

    Args:
        pvc: The claim.
        clock: The clock.
    """
    times = refuse(pvc, clock, *[error(QUOTA)] * 9, MagicMock())

    assert pvc.create_within_quota(5, never) == "Created"

    assert times == [0, 60, 180, 420, 900, 1500, 2100, 2700, 3300, 3900]


def test_claim_beyond_quota_fails_at_once(
    pvc: PVC, clock: Clock, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that a claim larger than the quota's limit isn't waited for.

    Args:
        pvc: The claim.
        clock: The clock.
        caplog: The captured log.
    """
    times = refuse(pvc, clock, error(TOO_LARGE))

    assert pvc.create_within_quota(5, never) == "Failed"

    assert times == [0]
    assert "PVC 'task-1-pvc' can't be created: persistentvolumeclaims" in caplog.text
    assert "requested: requests.storage=9Gi, used: (not shown)" in caplog.text
    assert "limited: requests.storage=8Gi" in caplog.text


@pytest.mark.parametrize(
    ("max_queue", "expected"), [(100, [0, 60, 100]), (30, [0, 30]), (180, [0, 60, 180])]
)
def test_gives_up_after_max_queue(
    max_queue: int,
    expected: list[float],
    pvc: PVC,
    clock: Clock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test that the wait ends after the max queue time, with a last try.

    Args:
        max_queue: The max queue time.
        expected: The times of the tries.
        pvc: The claim.
        clock: The clock.
        caplog: The captured log.
    """
    times = refuse(pvc, clock, error(QUOTA))

    assert pvc.create_within_quota(5, never, max_queue) == "Failed"

    assert times == expected
    assert (
        f"PVC 'task-1-pvc' wasn't created within {max_queue} s: {QUOTA_LOGGED}"
        in caplog.text
    )


def test_cancelled_while_waiting(pvc: PVC, clock: Clock) -> None:
    """Test that a cancellation is noticed at the next poll, before a new try.

    Args:
        pvc: The claim.
        clock: The clock.
    """
    start = clock.now
    times = refuse(pvc, clock, error(QUOTA), MagicMock())

    assert pvc.create_within_quota(5, lambda: clock.now >= start + 60) == "Cancelled"

    assert times == [0]
    assert clock.now == start + 60


@pytest.mark.parametrize(
    "refusal",
    [error(QUOTA), error(TOO_LARGE), error(QUOTA_CONFLICT, 409)],
    ids=["used up", "too large", "conflict"],
)
def test_existing_claim_is_reused(
    refusal: ApiException, pvc: PVC, clock: Clock
) -> None:
    """Test that a claim of an earlier attempt of the pod is reused at once.

    Kubernetes checks the quota before it checks whether the claim exists, so
    a full quota also refuses a claim that exists.

    Args:
        refusal: The refusal.
        pvc: The claim.
        clock: The clock.
    """
    times = refuse(pvc, clock, refusal)
    existing = MagicMock()
    read = pvc.cv1.read_namespaced_persistent_volume_claim
    read.side_effect = None
    read.return_value = existing

    assert pvc.create() is existing
    assert pvc.create_within_quota(5, never) == "Created"

    assert times == [0, 0]


@pytest.mark.parametrize(
    ("refusal", "status"),
    [
        (error(NO_PERMISSION), 403),
        (error(None), 403),
        (error("exceeded quota", 500), 500),
        (error(None, 503), 503),
        (error("already exists", 409), 404),
    ],
    ids=[
        "no permission",
        "no body",
        "server error",
        "unavailable",
        "claim gone meanwhile",
    ],
)
def test_other_errors_fail_at_once(
    refusal: ApiException, status: int, pvc: PVC, clock: Clock
) -> None:
    """Test that errors other than a quota's refusal are raised, without body.

    Args:
        refusal: The error of the creation.
        status: The status of the error that is raised.
        pvc: The claim.
        clock: The clock.
    """
    times = refuse(pvc, clock, refusal)

    with pytest.raises(ApiException) as raised:
        pvc.create_within_quota(5, never)

    assert raised.value.status == status
    assert not isinstance(raised.value, QuotaRefusedError)
    assert times == [0]


@pytest.mark.parametrize(
    "body",
    ["not JSON: exceeded quota", '["exceeded quota"]', '{"message": 1}', b"\xff"],
)
def test_unreadable_body_is_no_quota_refusal(
    body: str | bytes, pvc: PVC, clock: Clock
) -> None:
    """Test that an error whose body has no message fails at once.

    Args:
        body: The response body.
        pvc: The claim.
        clock: The clock.
    """
    refusal = error(None)
    refusal.body = body
    refuse(pvc, clock, refusal)

    with pytest.raises(ApiException) as raised:
        pvc.create()

    assert not isinstance(raised.value, QuotaRefusedError)


def test_error_reading_existing_claim_is_raised(pvc: PVC, clock: Clock) -> None:
    """Test that an error reading the claim at the first try is raised.

    Its traceback, which goes to the task's system logs, doesn't show the
    refusal with the namespace's usage.

    Args:
        pvc: The claim.
        clock: The clock.
    """
    refuse(pvc, clock, error(QUOTA))
    pvc.cv1.read_namespaced_persistent_volume_claim.side_effect = error("x", 500)

    with pytest.raises(ApiException) as raised:
        pvc.create_within_quota(5, never)

    assert raised.value.status == 500
    assert "used: requests.storage" not in "".join(
        traceback.format_exception(raised.value)
    )


def test_long_message_is_cut(
    pvc: PVC, clock: Clock, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that a long message of a refusal is cut in the log.

    Args:
        pvc: The claim.
        clock: The clock.
        caplog: The captured log.
    """
    refuse(pvc, clock, error(QUOTA + "x" * 2 * MAX_MESSAGE_LENGTH))

    assert pvc.create_within_quota(5, never, 1) == "Failed"

    assert "x" * MAX_MESSAGE_LENGTH not in caplog.text


@pytest.fixture
def run(monkeypatch: pytest.MonkeyPatch) -> Callable[[], None]:
    """Set the module state of the taskmaster, and get a run of a task.

    Args:
        monkeypatch: The fixture that restores the module state afterwards.

    Returns:
        A function that runs a task with inputs.
    """
    args = Namespace(
        debug=False, namespace="tesk", pull_policy_always=False, pod_timeout=240
    )
    monkeypatch.setattr(taskmaster, "args", args)
    monkeypatch.setattr(taskmaster, "created_jobs", [])
    monkeypatch.setattr(taskmaster, "created_pvc", None)
    monkeypatch.setattr(taskmaster, "poll_interval", 7)
    monkeypatch.setattr(taskmaster, "max_queue", 600)
    monkeypatch.setattr(taskmaster, "logger", logging.getLogger("tesk_core.test"))
    data = json.loads((RESOURCES / "inputFile.json").read_text())
    return lambda: run_task(data, "filer_name", "filer_version")


@pytest.mark.parametrize("status", ["Failed", "Cancelled"])
@patch("tesk_core.taskmaster.PVC.delete")
@patch("tesk_core.taskmaster.stop_task_jobs")
@patch("tesk_core.taskmaster.PVC.create_within_quota")
def test_task_without_claim_ends(
    mock_create: MagicMock,
    mock_stop: MagicMock,
    mock_delete: MagicMock,
    status: str,
    run: Callable[[], None],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test that a task whose claim isn't created ends without any job.

    The taskmaster exits with code 0, so that its pod isn't tried again, and
    the TESK API reports `SYSTEM_ERROR` for the missing executors. The claim
    is deleted, not kept (`KEEP_FAILED_PVC`): it holds no files, and may exist
    after a request without an answer.

    Args:
        mock_create: The mocked creation of the claim.
        mock_stop: The mocked stop of a cancelled task's jobs.
        mock_delete: The mocked deletion of the claim.
        status: The result of the creation.
        run: The run of the task.
        monkeypatch: The fixture that restores the module state afterwards.
        caplog: The captured log.
    """
    caplog.set_level(logging.INFO)
    monkeypatch.setenv("KEEP_FAILED_PVC", "true")
    # As `run_main` sets it before the claim is created
    monkeypatch.setattr(taskmaster, "created_pvc", PVC("task-1-pvc"))
    mock_create.return_value = status

    with (
        patch.object(Job, "run_to_completion") as mock_run,
        pytest.raises(SystemExit) as exit_info,
    ):
        run()

    assert exit_info.value.code == 0
    mock_create.assert_called_once_with(7, taskmaster.check_cancelled, 600)
    mock_run.assert_not_called()
    assert mock_stop.called == (status == "Cancelled")
    mock_delete.assert_called_once()
    assert "Keeping PVC" not in caplog.text
    expected = {
        "Failed": "Cancelling taskmaster: The PVC can't be created",
        "Cancelled": "Cancelling taskmaster: Cancelled while waiting for storage",
    }
    assert expected[status] in caplog.text
