"""Unit tests for ``app.services.ingest``'s stage-failure record and its health report.

No database is needed here: the two stage runners are driven with a fake session and a
callable that fails on demand, so the burst bound, the visibility window, the redaction
and the health composition are exercised without PostgreSQL. The ``job_runs`` row a
burst writes is asserted row-for-row against a real database in the integration suite.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy.dialects import postgresql

from app.schemas.system import WorkerStatus
from app.services import ingest, notifications
from app.services.notifications import NotificationHealth
from app.workers import scheduler as scheduler_module
from app.workers.scheduler import JOB_NOTIFICATIONS, Scheduler

# One 26-character ULID-shaped host id and one fixed instant, so every assertion counts
# from the same values rather than from the wall clock.
HOST_ID = "01HZX5K7Q9V4T3W2Y1Z0A8B7C6"
NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)

# Assembled from parts so no credential-shaped literal sits in this file. It rides behind
# an ``Authorization: Bearer`` header, the shape ``app.settings.redact`` replaces with
# ``***``, so every publication of the error text must lose it.
_SECRET = "s3cr" + "3t.tok" + "3n"

# Longer than MAX_STAGE_ERROR_CHARS on its own, so the bound is what cuts the text.
_LONG_DETAIL = "x" * (ingest.MAX_STAGE_ERROR_CHARS * 2)

_STAGE_ORDER = [ingest.JOB_INGEST_EVALUATION, ingest.JOB_INGEST_DISCOVERY]


@pytest.fixture(autouse=True)
def _clean_ingest_state() -> Iterator[None]:
    """Start and end every test with empty ingest module state."""
    ingest.reset_ingest_state()
    yield
    ingest.reset_ingest_state()


class _Savepoint:
    """The async context manager ``AsyncSession.begin_nested`` returns."""

    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *exc_info: object) -> bool:
        return False


class _FakeSession:
    """A session stand-in that counts savepoints and records every ``execute`` it is given."""

    def __init__(self, *, write_error: BaseException | None = None) -> None:
        self.savepoints = 0
        self.statements: list[Any] = []
        self.write_error = write_error

    def begin_nested(self) -> _Savepoint:
        self.savepoints += 1
        return _Savepoint()

    async def execute(self, statement: Any) -> Any:
        self.statements.append(statement)
        if self.write_error is not None:
            raise self.write_error
        return None


def _host() -> SimpleNamespace:
    """A host row stand-in: the stage runners read ``id`` and nothing else."""
    return SimpleNamespace(id=HOST_ID)


def _report(sequence: int) -> SimpleNamespace:
    """A report stand-in: the stage runners read ``sequence``, ``inventory`` and ``services``."""
    return SimpleNamespace(sequence=sequence, inventory=None, services=())


async def _fail_evaluation(
    session: _FakeSession,
    moment: datetime,
    *,
    sequence: int = 1,
    error: BaseException | None = None,
) -> None:
    """Drive one report through a failing evaluator at ``moment``."""
    failure = (
        error
        if error is not None
        else RuntimeError(f"rule engine exploded with Authorization: Bearer {_SECRET}")
    )

    async def failing(host: Any, report: Any, *, session: Any, now: Any = None) -> None:
        raise failure

    await ingest._run_evaluation(failing, _host(), _report(sequence), session=session, now=moment)


async def _succeed_evaluation(session: _FakeSession, moment: datetime) -> None:
    """Drive one report through an evaluator that succeeds at ``moment``."""

    async def succeeding(host: Any, report: Any, *, session: Any, now: Any = None) -> None:
        return None

    await ingest._run_evaluation(succeeding, _host(), _report(1), session=session, now=moment)


async def _fail_discovery(
    monkeypatch: pytest.MonkeyPatch, session: _FakeSession, moment: datetime
) -> None:
    """Drive one report through a discovery call that fails at ``moment``."""

    async def failing(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("discovery exploded")

    monkeypatch.setattr(ingest.discovery, "apply_inventory", failing)
    await ingest._run_discovery(session, _host(), _report(1), now=moment)


def _stage(job: str, moment: datetime) -> ingest.StageFailure:
    """Return the health record ``failure_report`` publishes for ``job`` at ``moment``."""
    return {report.job: report for report in ingest.failure_report(now=moment)}[job]


def _compose_only_hooks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Compose ``scheduler.status()`` with no loops and a healthy dispatcher report."""
    report = NotificationHealth(
        ok=True,
        detail="email notification dispatcher running",
        last_failure_at=None,
        last_error=None,
        channels={},
    )
    monkeypatch.setattr(notifications, "health", lambda: report)
    monkeypatch.setattr(scheduler_module, "scheduler", Scheduler([]))


# --- The burst bound -----------------------------------------------------------------


async def test_the_first_failure_opens_a_burst_and_a_second_inside_the_window_records_nothing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """One burst is one ERROR record and one ``job_runs`` insert, however many reports fail."""
    session = _FakeSession()

    with caplog.at_level(logging.DEBUG, logger="app.services.ingest"):
        await _fail_evaluation(session, NOW, sequence=1)
        await _fail_evaluation(session, NOW + timedelta(seconds=59), sequence=2)

    errors = [record for record in caplog.records if record.levelno == logging.ERROR]
    assert len(errors) == 1
    assert len(session.statements) == 1
    # Three savepoints for two failures: each evaluator savepoint, and the bookkeeping
    # savepoint only the burst-opening failure opened.
    assert session.savepoints == 3
    stage = _stage(ingest.JOB_INGEST_EVALUATION, NOW + timedelta(seconds=59))
    assert stage.last_error is not None
    assert stage.last_run_at is None


async def test_a_failure_a_minute_after_the_last_recorded_one_opens_a_new_burst(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A failure at the far edge of the 60 s window logs again and writes its own row."""
    session = _FakeSession()

    with caplog.at_level(logging.DEBUG, logger="app.services.ingest"):
        await _fail_evaluation(session, NOW, sequence=1)
        await _fail_evaluation(session, NOW + timedelta(seconds=60), sequence=2)

    errors = [record for record in caplog.records if record.levelno == logging.ERROR]
    assert len(errors) == 2
    assert len(session.statements) == 2
    assert session.savepoints == 4


async def test_a_discovery_failure_records_its_own_job_and_summary(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Discovery goes through the same shared helper, naming its own job and judgment."""
    session = _FakeSession()

    with caplog.at_level(logging.ERROR, logger="app.services.ingest"):
        await _fail_discovery(monkeypatch, session, NOW)

    errors = [record for record in caplog.records if record.levelno == logging.ERROR]
    assert len(errors) == 1
    assert "service discovery failed" in errors[0].getMessage()
    assert errors[0].job == ingest.JOB_INGEST_DISCOVERY
    assert errors[0].host_id == HOST_ID
    assert len(session.statements) == 1


# --- The health visibility window ----------------------------------------------------


async def test_a_stage_reports_failing_for_the_visibility_window_and_healthy_after() -> None:
    """The stage stays failing for 180 s after its last failure and then decays on its own."""
    session = _FakeSession()
    await _fail_evaluation(session, NOW)

    assert _stage(ingest.JOB_INGEST_EVALUATION, NOW).last_error is not None
    assert _stage(ingest.JOB_INGEST_EVALUATION, NOW + timedelta(seconds=179)).last_error is not None
    expired = _stage(ingest.JOB_INGEST_EVALUATION, NOW + timedelta(seconds=180))
    assert expired.last_error is None
    assert expired.last_run_at is None


async def test_a_later_failure_extends_the_visibility_window() -> None:
    """The window is anchored at the last failure of any kind, not at the opening one."""
    session = _FakeSession()
    await _fail_evaluation(session, NOW)
    await _fail_evaluation(session, NOW + timedelta(seconds=60))

    still_failing = _stage(ingest.JOB_INGEST_EVALUATION, NOW + timedelta(seconds=239))
    assert still_failing.last_error is not None
    expired = _stage(ingest.JOB_INGEST_EVALUATION, NOW + timedelta(seconds=240))
    assert expired.last_error is None


async def test_a_success_moves_last_run_at_without_clearing_a_fresh_failure() -> None:
    """A success from the same stage moves ``last_run_at`` and leaves the failure standing."""
    session = _FakeSession()
    await _fail_evaluation(session, NOW)
    await _succeed_evaluation(session, NOW + timedelta(seconds=30))

    stage = _stage(ingest.JOB_INGEST_EVALUATION, NOW + timedelta(seconds=31))
    assert stage.last_error is not None
    assert stage.last_run_at == NOW + timedelta(seconds=30)


async def test_failure_report_orders_evaluation_then_discovery_and_reset_clears_both(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both stages are always reported in run order, and a reset clears every outcome."""
    assert [report.job for report in ingest.failure_report(now=NOW)] == _STAGE_ORDER

    session = _FakeSession()
    await _succeed_evaluation(session, NOW)
    await _fail_discovery(monkeypatch, session, NOW + timedelta(seconds=5))

    reports = ingest.failure_report(now=NOW + timedelta(seconds=5))
    assert [report.job for report in reports] == _STAGE_ORDER
    assert reports[0].last_error is None
    assert reports[0].last_run_at == NOW
    assert reports[1].last_error is not None
    assert reports[1].last_run_at is None

    ingest.reset_ingest_state()

    cleared = ingest.failure_report(now=NOW + timedelta(seconds=5))
    assert [(report.job, report.last_run_at, report.last_error) for report in cleared] == [
        (ingest.JOB_INGEST_EVALUATION, None, None),
        (ingest.JOB_INGEST_DISCOVERY, None, None),
    ]


def test_failure_report_reads_a_naive_now_as_utc_and_none_as_now() -> None:
    """A naive ``now`` is read as UTC and ``None`` means the current instant."""
    assert [report.job for report in ingest.failure_report(now=NOW.replace(tzinfo=None))] == (
        _STAGE_ORDER
    )
    assert len(ingest.failure_report()) == 2


# --- The redacted, bounded text and the durable row ----------------------------------


async def test_the_error_record_names_the_job_with_structured_fields_and_bounded_redacted_text(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The ERROR carries job, host_id and sequence as fields; the text is redacted and bounded."""
    session = _FakeSession()
    error = RuntimeError(
        f"rule engine exploded with Authorization: Bearer {_SECRET} {_LONG_DETAIL}"
    )

    with caplog.at_level(logging.ERROR, logger="app.services.ingest"):
        await _fail_evaluation(session, NOW, sequence=7, error=error)

    errors = [record for record in caplog.records if record.levelno == logging.ERROR]
    assert len(errors) == 1
    record = errors[0]
    assert record.job == ingest.JOB_INGEST_EVALUATION
    assert record.host_id == HOST_ID
    assert record.sequence == 7
    message = record.getMessage()
    assert message.startswith("alert evaluation failed: RuntimeError: rule engine exploded")
    assert _SECRET not in message
    assert "***" in message
    assert message.endswith("\u2026")
    assert len(message) <= len("alert evaluation failed: ") + ingest.MAX_STAGE_ERROR_CHARS
    stage = _stage(ingest.JOB_INGEST_EVALUATION, NOW)
    assert stage.last_error is not None
    assert len(stage.last_error) == ingest.MAX_STAGE_ERROR_CHARS
    assert stage.last_error.endswith("\u2026")
    assert _SECRET not in stage.last_error


async def test_the_durable_record_is_one_job_runs_row_with_a_redacted_failed_result() -> None:
    """The insert names the stage's job and minute key and stores the redacted bounded text."""
    session = _FakeSession()
    error = RuntimeError(
        f"rule engine exploded with Authorization: Bearer {_SECRET} {_LONG_DETAIL}"
    )

    await _fail_evaluation(session, NOW, sequence=4, error=error)

    assert len(session.statements) == 1
    compiled = session.statements[0].compile(dialect=postgresql.dialect())
    sql = str(compiled)
    assert "INSERT INTO job_runs" in sql
    assert "ON CONFLICT (job, run_key) DO NOTHING" in sql
    values = [value for value in compiled.params.values() if isinstance(value, str)]
    assert ingest.JOB_INGEST_EVALUATION in values
    assert f"{HOST_ID}:2026-05-04T10:15Z" in values
    result = next(value for value in values if value.startswith("failed: "))
    assert result.startswith("failed: RuntimeError: rule engine exploded")
    assert _SECRET not in result
    assert "***" in result
    assert result.endswith("\u2026")
    assert len(result) == len("failed: ") + ingest.MAX_STAGE_ERROR_CHARS


async def test_a_bookkeeping_write_that_cannot_land_warns_once_and_never_fails_the_stage(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A ``job_runs`` insert that raises is reported by one redacted WARNING and nothing else."""
    session = _FakeSession(
        write_error=RuntimeError(f"job_runs unavailable with Authorization: Bearer {_SECRET}")
    )

    with caplog.at_level(logging.DEBUG, logger="app.services.ingest"):
        await _fail_evaluation(session, NOW, sequence=9)

    errors = [record for record in caplog.records if record.levelno == logging.ERROR]
    warnings = [record for record in caplog.records if record.levelno == logging.WARNING]
    assert len(errors) == 1
    assert len(warnings) == 1
    assert warnings[0].job == ingest.JOB_INGEST_EVALUATION
    assert warnings[0].host_id == HOST_ID
    message = warnings[0].getMessage()
    assert "failure record could not be written" in message
    assert _SECRET not in message
    assert "***" in message
    assert _stage(ingest.JOB_INGEST_EVALUATION, NOW).last_error is not None


# --- The composed health report ------------------------------------------------------


async def test_status_composes_both_stages_before_the_notifications_job(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``scheduler.status`` publishes evaluation, then discovery, then the dispatcher."""
    _compose_only_hooks(monkeypatch)
    session = _FakeSession()
    await _fail_evaluation(session, datetime.now(tz=UTC), sequence=2)

    statuses = scheduler_module.status()

    assert [status.job for status in statuses] == [*_STAGE_ORDER, JOB_NOTIFICATIONS]
    assert all(isinstance(status, WorkerStatus) for status in statuses)
    failing = statuses[0]
    assert failing.last_error is not None
    assert failing.last_error.startswith("RuntimeError: rule engine exploded")
    assert failing.last_run_at is None
    assert statuses[1] == WorkerStatus(
        job=ingest.JOB_INGEST_DISCOVERY, last_run_at=None, last_error=None
    )
    assert statuses[2] == WorkerStatus(job=JOB_NOTIFICATIONS, last_run_at=None, last_error=None)


def test_a_failing_stage_turns_the_composed_worker_status_bounded_to_max_chars(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stage's error is bounded again by the scheduler, so health never outgrows the limit."""
    _compose_only_hooks(monkeypatch)
    failed_at = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
    text = "RuntimeError: " + "x" * (ingest.MAX_STAGE_ERROR_CHARS * 2)
    monkeypatch.setattr(
        ingest,
        "failure_report",
        lambda *, now=None: (
            ingest.StageFailure(
                job=ingest.JOB_INGEST_EVALUATION, last_run_at=failed_at, last_error=text
            ),
            ingest.StageFailure(job=ingest.JOB_INGEST_DISCOVERY, last_run_at=None, last_error=None),
        ),
    )

    failing = scheduler_module.status()[0]

    assert failing.job == ingest.JOB_INGEST_EVALUATION
    assert failing.last_run_at == failed_at
    assert failing.last_error is not None
    assert len(failing.last_error) == ingest.MAX_STAGE_ERROR_CHARS
    assert failing.last_error.endswith("\u2026")


def test_a_raising_failure_report_marks_both_stages_without_raising(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A probe that raises reports both stages degraded instead of failing the endpoint."""
    _compose_only_hooks(monkeypatch)

    def broken(*, now: datetime | None = None) -> Any:
        raise RuntimeError("stage state unavailable")

    monkeypatch.setattr(ingest, "failure_report", broken)

    statuses = scheduler_module.status()

    assert [status.job for status in statuses] == [*_STAGE_ORDER, JOB_NOTIFICATIONS]
    assert statuses[0].last_error == "RuntimeError: stage state unavailable"
    assert statuses[1].last_error == "RuntimeError: stage state unavailable"
    assert statuses[2] == WorkerStatus(job=JOB_NOTIFICATIONS, last_run_at=None, last_error=None)
