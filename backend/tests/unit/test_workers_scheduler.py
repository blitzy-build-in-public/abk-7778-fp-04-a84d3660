"""Unit tests for ``app.workers.scheduler``: the supervised in-process job registry.

The scheduler is what plan 0.7.4 requires of the backend's periodic work: every loop
runs inside the backend process, a failing tick is logged with the job's name and
recorded in that job's ``last_error`` for the health endpoints, and one failing job
cannot stop the loop or a sibling job. The cases below drive it with fake jobs on
millisecond intervals on a real event loop, so none of them touches PostgreSQL,
InfluxDB or the agent registry.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import ModuleType, SimpleNamespace

import pytest

from app.agent_hub import registry as hub_registry
from app.db import session as db_session
from app.influx import client as influx_client
from app.schemas.system import WorkerStatus
from app.security import tickets as tickets_module
from app.security.tickets import TicketResource
from app.services import actions as actions_module
from app.services import ingest, notifications, uptime
from app.services.notifications import NotificationHealth
from app.workers import evaluation, liveness, log_partitions, retention, topology_worker
from app.workers import scheduler as scheduler_module
from app.workers.scheduler import (
    AGENT_CHANNELS_INTERVAL_SECONDS,
    HOUSEKEEPING_INTERVAL_SECONDS,
    INFLUX_TASKS_INTERVAL_SECONDS,
    JOB_AGENT_CHANNELS,
    JOB_EVALUATION,
    JOB_HOUSEKEEPING,
    JOB_INFLUX_TASKS,
    JOB_LIVENESS,
    JOB_LOG_PARTITIONS,
    JOB_NOTIFICATIONS,
    JOB_RETENTION,
    JOB_TOPOLOGY,
    JOB_UPTIME_CLOSER,
    MAX_ERROR_CHARS,
    UPTIME_CLOSER_INTERVAL_SECONDS,
    Job,
    Scheduler,
    bootstrap_influx,
    default_jobs,
)

# How many event-loop turns any wait in this module may take before a test fails. Everything
# these tests wait for is produced in this process on this loop: ``Scheduler.start`` creates
# one task per job, the task's first tick runs immediately, and every later tick follows the
# job's own ``asyncio.sleep`` timer. Turns of the loop, not seconds of the host's clock, are
# therefore what a wait is really bounded by: a loaded or descheduled host can spend an
# arbitrary amount of wall-clock time inside one turn while the scheduler is behaving, so a
# bound on the clock would fail there while the loop was correct. A turn bound still fails
# instead of hanging, because every turn hands control back to the loop and the turns are
# counted; a state that can never be reached is reported after _WAIT_TURNS turns.
_WAIT_TURNS = 10_000

# The turns spent on a bare yield before each turn of a wait costs real time instead. The
# first turns are the common case: what a job's first, immediate tick produces — a tick
# counter, a ``last_run_at``, a redacted ``last_error`` — is there within a turn or two, so
# a bare yield reaches it at no cost. A later tick is the exception: the job's loop sleeps
# out its interval on an asyncio timer, so the loop has to turn for that long in real time
# before the tick can run. From _SPIN_TURNS on, each turn waits _TURN_DELAY, which gives a
# job on the tests' 0.01 s interval up to (_WAIT_TURNS - _SPIN_TURNS) * _TURN_DELAY seconds
# to run its later ticks while leaving the bound on turns.
_SPIN_TURNS = 32
_TURN_DELAY = 0.005

# Assembled from parts so no credential-shaped literal sits in this file; the password
# is what the failure text must lose before it reaches a log line or last_error.
_DSN_PREFIX = "postgresql+asyncpg://fleetview:"
_DSN_PASSWORD = "hunter" + "2"
_DSN_SUFFIX = "@127.0.0.1:5432/fleetview"


def _failing_dsn() -> str:
    """Return a DSN whose password is a value redaction must replace with ``***``."""
    return f"{_DSN_PREFIX}{_DSN_PASSWORD}{_DSN_SUFFIX}"


async def _turns_until(predicate: Callable[[], bool], *, what: str) -> None:
    """Yield event-loop turns until ``predicate`` holds, failing past the turn bound.

    The bound is turns of the event loop rather than seconds of the host's clock, because
    everything these waits observe is produced by this process: a loaded or descheduled
    host can stretch the wall clock between two turns without the scheduler doing anything
    wrong, and a wait that gave up on the clock would fail there. The first turns are bare
    yields, which reaches what a job's immediate first tick produces at no cost; from
    :data:`_SPIN_TURNS` on each turn waits :data:`_TURN_DELAY` so a later tick, whose loop
    is sleeping out its interval on an asyncio timer, can still arrive. A predicate that
    can never hold fails instead of hanging, because each turn hands control back to the
    loop and the turns are counted; ``what`` names the awaited outcome in that failure.
    """
    for turn in range(_WAIT_TURNS):
        if predicate():
            return
        await asyncio.sleep(0 if turn < _SPIN_TURNS else _TURN_DELAY)
    raise AssertionError(f"{what} was not reached within {_WAIT_TURNS} event-loop turns")


async def _noop() -> None:
    """A tick that does nothing, for jobs whose behaviour the test does not exercise."""
    return None


def _dispatcher_report(
    *,
    ok: bool = True,
    detail: str = "email notification dispatcher running",
    last_failure_at: datetime | None = None,
) -> NotificationHealth:
    """Return the report ``notifications.health()`` would build, without reading settings.

    The real ``health()`` reads the process configuration through
    ``app.settings.get_settings`` and inspects the live per-channel worker tasks; the
    unit suite runs with no ``FLEETVIEW_*`` environment, so every test that reaches
    ``app.workers.scheduler.status()`` stubs the probe with one of these instead.
    """
    return NotificationHealth(
        ok=ok,
        detail=detail,
        last_failure_at=last_failure_at,
        last_error=None if last_failure_at is None else "simulated delivery failure",
        channels={},
    )


# --- The registered jobs -----------------------------------------------------------


def test_default_jobs_are_every_loop_plan_0_7_4_runs_in_this_process() -> None:
    jobs = default_jobs()

    assert [(job.name, job.interval_seconds) for job in jobs] == [
        (JOB_LIVENESS, liveness.INTERVAL_SECONDS),
        (JOB_EVALUATION, evaluation.INTERVAL_SECONDS),
        (JOB_TOPOLOGY, topology_worker.REFRESH_INTERVAL_SECONDS),
        (JOB_LOG_PARTITIONS, log_partitions.INTERVAL_SECONDS),
        (JOB_RETENTION, retention.INTERVAL_SECONDS),
        (JOB_INFLUX_TASKS, INFLUX_TASKS_INTERVAL_SECONDS),
        (JOB_AGENT_CHANNELS, AGENT_CHANNELS_INTERVAL_SECONDS),
        (JOB_HOUSEKEEPING, HOUSEKEEPING_INTERVAL_SECONDS),
        (JOB_UPTIME_CLOSER, UPTIME_CLOSER_INTERVAL_SECONDS),
    ]
    assert liveness.INTERVAL_SECONDS == 15.0
    assert evaluation.INTERVAL_SECONDS == 15.0
    assert topology_worker.REFRESH_INTERVAL_SECONDS == 30
    assert log_partitions.INTERVAL_SECONDS == 3600.0
    assert retention.INTERVAL_SECONDS == 3600.0
    assert INFLUX_TASKS_INTERVAL_SECONDS == 600.0
    assert AGENT_CHANNELS_INTERVAL_SECONDS == 10.0
    assert HOUSEKEEPING_INTERVAL_SECONDS == 60.0
    assert UPTIME_CLOSER_INTERVAL_SECONDS == 60.0
    assert [job.tick for job in jobs[:5]] == [
        liveness.run,
        evaluation.run,
        topology_worker.run,
        log_partitions.run,
        retention.run,
    ]


def test_default_jobs_are_fresh_records_on_every_call() -> None:
    first = default_jobs()
    second = default_jobs()

    assert first is not second
    assert all(left is not right for left, right in zip(first, second, strict=True))


@pytest.mark.parametrize(
    ("name", "module"),
    [
        pytest.param(JOB_LIVENESS, liveness, id="liveness"),
        pytest.param(JOB_EVALUATION, evaluation, id="evaluation"),
        pytest.param(JOB_LOG_PARTITIONS, log_partitions, id="log_partitions"),
        pytest.param(JOB_RETENTION, retention, id="retention"),
    ],
)
async def test_each_sweep_and_maintenance_job_ticks_through_its_own_module(
    monkeypatch: pytest.MonkeyPatch, name: str, module: ModuleType
) -> None:
    calls: list[tuple[object, ...]] = []

    async def fake_run(*args: object) -> None:
        calls.append(args)

    monkeypatch.setattr(module, "run", fake_run)
    job = next(job for job in default_jobs() if job.name == name)

    await job.tick()

    # No argument: the worker owns its session, its clock and its transaction boundary.
    assert calls == [()]


async def test_the_housekeeping_job_purges_expired_tickets_and_reaps_idle_terminals(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[str] = []

    class _FakeTicketStore:
        async def purge_expired(self) -> int:
            calls.append("purge")
            return 2

    async def fake_reap() -> list[str]:
        calls.append("reap")
        return []

    monkeypatch.setattr(tickets_module, "tickets", _FakeTicketStore())
    monkeypatch.setattr(actions_module, "reap_idle_terminals", fake_reap)
    job = next(job for job in default_jobs() if job.name == JOB_HOUSEKEEPING)

    await job.tick()

    assert calls == ["purge", "reap"]


async def test_the_housekeeping_tick_purges_an_expired_ticket_from_the_real_store(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The scheduler's tick reaches the process-wide store the routes mint from."""

    async def no_idle_terminals() -> list[str]:
        return []

    monkeypatch.setattr(actions_module, "reap_idle_terminals", no_idle_terminals)
    tickets_module.reset_tickets()
    try:
        minted = datetime.now(UTC) - timedelta(seconds=120)
        await tickets_module.tickets.mint(
            7,
            TicketResource.stream,
            role="operator",
            ttl=timedelta(seconds=60),
            now=minted,
        )
        assert len(tickets_module.tickets) == 1
        tick = next(job for job in default_jobs() if job.name == JOB_HOUSEKEEPING).tick

        await tick()

        assert len(tickets_module.tickets) == 0
    finally:
        tickets_module.reset_tickets()


async def test_a_failing_housekeeping_tick_is_recorded_as_the_jobs_last_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _FakeTicketStore:
        async def purge_expired(self) -> int:
            return 0

    async def broken_reap() -> list[str]:
        raise RuntimeError("the audit row could not be completed")

    monkeypatch.setattr(tickets_module, "tickets", _FakeTicketStore())
    monkeypatch.setattr(actions_module, "reap_idle_terminals", broken_reap)
    tick = next(job for job in default_jobs() if job.name == JOB_HOUSEKEEPING).tick
    scheduler = Scheduler([Job(name=JOB_HOUSEKEEPING, interval_seconds=0.01, tick=tick)])
    await scheduler.start()
    try:
        await _turns_until(
            lambda: scheduler.status()[0].last_error is not None,
            what="the failed housekeeping tick's error on the scheduler's job record",
        )
    finally:
        await scheduler.stop()

    assert scheduler.status()[0].last_error == (
        "RuntimeError: the audit row could not be completed"
    )


@pytest.mark.parametrize(
    ("repaired", "logged"),
    [
        pytest.param(3, True, id="repairs-logged"),
        pytest.param(0, False, id="no-op-silent"),
    ],
)
async def test_the_uptime_closer_job_reconciles_on_its_own_session_scope(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    repaired: int,
    logged: bool,
) -> None:
    """Plan 0.7.4's 60 s closer opens its own session and calls the repair through its module."""
    sessions: list[object] = []
    reconciled: list[object] = []

    @asynccontextmanager
    async def _scope() -> AsyncIterator[SimpleNamespace]:
        session = SimpleNamespace()
        sessions.append(session)
        yield session

    async def fake_reconcile(session: object, *, now: datetime | None = None) -> int:
        reconciled.append(session)
        return repaired

    monkeypatch.setattr(db_session, "session_scope", _scope)
    monkeypatch.setattr(uptime, "reconcile_open_intervals", fake_reconcile)
    job = next(job for job in default_jobs() if job.name == JOB_UPTIME_CLOSER)

    with caplog.at_level(logging.INFO, logger="app.workers.scheduler"):
        await job.tick()

    assert len(sessions) == 1
    assert reconciled == sessions
    message = f"Background job {JOB_UPTIME_CLOSER} repaired {repaired} orphaned uptime interval(s)"
    assert (message in caplog.text) is logged


async def test_a_failing_uptime_closer_tick_is_recorded_as_the_jobs_last_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    @asynccontextmanager
    async def _scope() -> AsyncIterator[SimpleNamespace]:
        yield SimpleNamespace()

    async def broken_reconcile(session: object, *, now: datetime | None = None) -> int:
        raise RuntimeError("the interval repair could not commit")

    monkeypatch.setattr(db_session, "session_scope", _scope)
    monkeypatch.setattr(uptime, "reconcile_open_intervals", broken_reconcile)
    tick = next(job for job in default_jobs() if job.name == JOB_UPTIME_CLOSER).tick
    scheduler = Scheduler([Job(name=JOB_UPTIME_CLOSER, interval_seconds=0.01, tick=tick)])
    await scheduler.start()
    try:
        await _turns_until(
            lambda: scheduler.status()[0].last_error is not None,
            what="the failed uptime-closer tick's error on the scheduler's job record",
        )
    finally:
        await scheduler.stop()

    assert scheduler.status()[0].last_error == (
        "RuntimeError: the interval repair could not commit"
    )


async def test_the_agent_channels_job_reaps_through_the_module_registry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[float | None] = []

    class _FakeRegistry:
        async def reap_dead_connections(self, now: float | None = None) -> list[str]:
            calls.append(now)
            return []

    monkeypatch.setattr(hub_registry, "registry", _FakeRegistry())
    job = next(job for job in default_jobs() if job.name == JOB_AGENT_CHANNELS)

    await job.tick()

    # One call with no argument: the registry's own clock decides which channels are dead.
    assert calls == [None]


async def test_the_influx_tasks_job_bootstraps_through_the_module_store(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[str] = []

    class _FakeStore:
        async def ensure_buckets(self) -> bool:
            calls.append("buckets")
            return True

        async def ensure_tasks(self) -> bool:
            calls.append("rollup-tasks")
            return True

    monkeypatch.setattr(influx_client, "get_influx", lambda: _FakeStore())
    job = next(job for job in default_jobs() if job.name == JOB_INFLUX_TASKS)

    await job.tick()

    assert calls == ["buckets", "rollup-tasks"]


async def test_a_degraded_influx_bootstrap_is_logged_and_leaves_the_job_without_an_error(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """An unreachable store degrades storage; it must not make the job look failed."""

    class _FakeStore:
        async def ensure_buckets(self) -> bool:
            raise RuntimeError(f"could not reach {_failing_dsn()}")

        async def ensure_tasks(self) -> bool:
            return False

    monkeypatch.setattr(influx_client, "get_influx", lambda: _FakeStore())
    tick = next(job for job in default_jobs() if job.name == JOB_INFLUX_TASKS).tick
    scheduler = Scheduler([Job(name=JOB_INFLUX_TASKS, interval_seconds=0.01, tick=tick)])
    with caplog.at_level(logging.WARNING, logger="app.workers.scheduler"):
        await scheduler.start()
        try:
            await _turns_until(
                lambda: scheduler.status()[0].last_run_at is not None,
                what="the degraded influx bootstrap tick to be recorded as the job's last run",
            )
        finally:
            await scheduler.stop()

    assert scheduler.status()[0].last_error is None
    assert "InfluxDB buckets bootstrap failed" in caplog.text
    assert "rollup tasks are not ready" in caplog.text
    assert f"Background job {JOB_INFLUX_TASKS}" in caplog.text
    assert _DSN_PASSWORD not in caplog.text


async def test_bootstrap_influx_still_runs_the_tasks_step_when_the_buckets_step_raises() -> None:
    calls: list[str] = []

    class _FakeStore:
        async def ensure_buckets(self) -> bool:
            calls.append("buckets")
            raise RuntimeError("permission denied")

        async def ensure_tasks(self) -> bool:
            calls.append("rollup-tasks")
            return True

    assert await bootstrap_influx(_FakeStore()) is False
    assert calls == ["buckets", "rollup-tasks"]


# --- A failing tick ----------------------------------------------------------------


async def test_a_failing_tick_records_a_redacted_error_and_the_next_success_clears_it() -> None:
    failing = True
    ticks = 0

    async def tick() -> None:
        nonlocal ticks
        ticks += 1
        if failing:
            raise RuntimeError(f"could not reach {_failing_dsn()}")

    scheduler = Scheduler([Job(name="flaky", interval_seconds=0.01, tick=tick)])
    await scheduler.start()
    try:
        await _turns_until(
            lambda: scheduler.status()[0].last_error is not None,
            what="the failed tick's error on the scheduler's job record",
        )
        failed = scheduler.status()[0]

        assert failed.job == "flaky"
        assert failed.last_run_at is None
        assert failed.last_error is not None
        assert failed.last_error.startswith("RuntimeError: ")
        assert _DSN_PASSWORD not in failed.last_error
        assert "***" in failed.last_error

        failing = False
        await _turns_until(
            lambda: scheduler.status()[0].last_error is None,
            what="the recovered tick to clear the job's last error",
        )
        recovered = scheduler.status()[0]

        assert recovered.last_error is None
        assert recovered.last_run_at is not None
        assert ticks >= 2
    finally:
        await scheduler.stop()


async def test_a_failing_job_never_stops_its_loop_or_its_sibling() -> None:
    failures = 0
    healthy = 0

    async def broken() -> None:
        nonlocal failures
        failures += 1
        raise ValueError("always failing")

    async def fine() -> None:
        nonlocal healthy
        healthy += 1

    scheduler = Scheduler(
        [
            Job(name="broken", interval_seconds=0.01, tick=broken),
            Job(name="fine", interval_seconds=0.01, tick=fine),
        ]
    )
    await scheduler.start()
    try:
        await _turns_until(
            lambda: failures >= 3 and healthy >= 3,
            what="three failures and three healthy ticks to be recorded",
        )
        by_name = {item.job: item for item in scheduler.status()}

        assert by_name["broken"].last_error is not None
        assert by_name["broken"].last_run_at is None
        assert by_name["fine"].last_error is None
        assert by_name["fine"].last_run_at is not None
    finally:
        await scheduler.stop()


# --- run_once() --------------------------------------------------------------------


async def test_run_once_stamps_last_run_at_clears_a_previous_error_and_returns_the_value() -> None:
    outcome = object()
    ticks = 0

    async def tick() -> object:
        nonlocal ticks
        ticks += 1
        return outcome

    job = Job(name="ok", interval_seconds=30.0, tick=tick)
    job.last_error = "RuntimeError: the previous tick failed"
    scheduler = Scheduler([job])

    before = datetime.now(UTC)
    value = await scheduler.run_once("ok")
    after = datetime.now(UTC)

    assert value is outcome
    assert ticks == 1
    assert job.last_run_at is not None
    assert before <= job.last_run_at <= after
    assert job.last_error is None
    assert scheduler.running is False
    assert scheduler.status() == [
        WorkerStatus(job="ok", last_run_at=job.last_run_at, last_error=None)
    ]


async def test_run_once_records_a_redacted_error_logs_once_and_reraises(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The tick's failure is the loop's record and log, and the caller still sees why."""
    previous_run = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)

    async def tick() -> None:
        raise RuntimeError(f"could not reach {_failing_dsn()}")

    job = Job(name="broken", interval_seconds=30.0, tick=tick)
    job.last_run_at = previous_run
    scheduler = Scheduler([job])

    with (
        caplog.at_level(logging.DEBUG, logger="app.workers.scheduler"),
        pytest.raises(RuntimeError, match="could not reach"),
    ):
        await scheduler.run_once("broken")

    assert job.last_error is not None
    assert job.last_error.startswith("RuntimeError: ")
    assert _DSN_PASSWORD not in job.last_error
    assert "***" in job.last_error
    assert len(job.last_error) <= MAX_ERROR_CHARS
    assert job.last_run_at == previous_run
    assert scheduler.status() == [
        WorkerStatus(job="broken", last_run_at=previous_run, last_error=job.last_error)
    ]
    errors = [record for record in caplog.records if record.levelno >= logging.ERROR]
    assert [record.getMessage() for record in errors] == [
        f"Background job broken failed: {job.last_error}"
    ]
    assert errors[0].name == "app.workers.scheduler"


async def test_run_once_refuses_a_name_no_registered_job_carries() -> None:
    scheduler = Scheduler(
        [
            Job(name="beta", interval_seconds=30.0, tick=_noop),
            Job(name="alpha", interval_seconds=10.0, tick=_noop),
        ]
    )

    with pytest.raises(ValueError) as raised:
        await scheduler.run_once("missing")

    assert str(raised.value) == "no scheduler job named 'missing'; known: alpha, beta"


# --- status() ----------------------------------------------------------------------


def test_status_reports_every_registered_job_as_a_worker_status() -> None:
    scheduler = Scheduler(
        [
            Job(name="first", interval_seconds=30.0, tick=_noop),
            Job(name="second", interval_seconds=10.0, tick=_noop),
        ]
    )

    statuses = scheduler.status()

    assert [status.job for status in statuses] == ["first", "second"]
    assert all(isinstance(status, WorkerStatus) for status in statuses)
    assert all(status.last_run_at is None and status.last_error is None for status in statuses)
    assert statuses[0].model_dump() == {"job": "first", "last_run_at": None, "last_error": None}


def test_reset_scheduler_replaces_the_process_scheduler_with_fresh_jobs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(notifications, "health", lambda: _dispatcher_report())
    ingest.reset_ingest_state()
    scheduler_module.reset_scheduler()
    first = scheduler_module.scheduler
    first_jobs = scheduler_module.scheduler.jobs()

    scheduler_module.reset_scheduler()

    assert scheduler_module.scheduler is not first
    assert [status.job for status in scheduler_module.status()] == [
        JOB_LIVENESS,
        JOB_EVALUATION,
        JOB_TOPOLOGY,
        JOB_LOG_PARTITIONS,
        JOB_RETENTION,
        JOB_INFLUX_TASKS,
        JOB_AGENT_CHANNELS,
        JOB_HOUSEKEEPING,
        JOB_UPTIME_CLOSER,
        ingest.JOB_INGEST_EVALUATION,
        ingest.JOB_INGEST_DISCOVERY,
        JOB_NOTIFICATIONS,
    ]
    for stale, fresh in zip(first_jobs, scheduler_module.scheduler.jobs(), strict=True):
        assert stale is not fresh


def test_the_notifications_dispatcher_is_not_one_of_the_scheduled_loops() -> None:
    """The dispatcher is composed into ``status()``, never registered as a tick.

    ``notifications.start()`` owns its per-channel tasks and the lifespan starts them
    at startup regardless of the store probe, so the dispatcher is a queue consumer the
    scoped status appends rather than a loop :func:`default_jobs` schedules.
    """
    assert JOB_NOTIFICATIONS not in [job.name for job in default_jobs()]


def test_the_ingest_stages_are_not_scheduled_loops() -> None:
    """Evaluation and discovery run inside each report, so no tick loop registers them.

    They are per-report hooks rather than loops with a cadence of their own, so
    :func:`default_jobs` never lists them and :func:`status` composes their failure state
    from ``app.services.ingest.failure_report`` instead.
    """
    names = [job.name for job in default_jobs()]

    assert ingest.JOB_INGEST_EVALUATION not in names
    assert ingest.JOB_INGEST_DISCOVERY not in names


def test_status_appends_a_healthy_notifications_job_without_an_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A healthy report leaves the job's ``last_run_at`` and ``last_error`` unset."""
    monkeypatch.setattr(notifications, "health", lambda: _dispatcher_report())
    ingest.reset_ingest_state()
    scheduler_module.reset_scheduler()

    statuses = scheduler_module.status()

    assert [status.job for status in statuses] == [job.name for job in default_jobs()] + [
        ingest.JOB_INGEST_EVALUATION,
        ingest.JOB_INGEST_DISCOVERY,
        JOB_NOTIFICATIONS,
    ]
    assert statuses[-3:] == [
        WorkerStatus(job=ingest.JOB_INGEST_EVALUATION, last_run_at=None, last_error=None),
        WorkerStatus(job=ingest.JOB_INGEST_DISCOVERY, last_run_at=None, last_error=None),
        WorkerStatus(job=JOB_NOTIFICATIONS, last_run_at=None, last_error=None),
    ]


@pytest.mark.parametrize(
    ("detail", "expected_last_error"),
    [
        pytest.param(
            "email dispatcher is not running; email circuit breaker is open",
            "email dispatcher is not running; email circuit breaker is open",
            id="short-detail",
        ),
        pytest.param(
            "email delivery failed: " + "x" * (MAX_ERROR_CHARS * 2),
            ("email delivery failed: " + "x" * (MAX_ERROR_CHARS * 2))[: MAX_ERROR_CHARS - 1]
            + "\u2026",
            id="detail-cut-at-max-error-chars",
        ),
    ],
)
def test_a_failing_notifications_report_becomes_the_jobs_error_and_failure_time(
    monkeypatch: pytest.MonkeyPatch, detail: str, expected_last_error: str
) -> None:
    """``ok=False`` maps ``detail`` to ``last_error`` and ``last_failure_at`` to ``last_run_at``."""
    failed_at = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
    report = _dispatcher_report(ok=False, detail=detail, last_failure_at=failed_at)
    monkeypatch.setattr(notifications, "health", lambda: report)
    scheduler_module.reset_scheduler()

    job = scheduler_module.status()[-1]

    assert job.job == JOB_NOTIFICATIONS
    assert job.last_run_at == failed_at
    assert job.last_error == expected_last_error
    assert job.last_error is not None
    assert len(job.last_error) <= MAX_ERROR_CHARS


def test_a_raising_notifications_probe_becomes_the_jobs_error_and_status_still_returns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A health probe that raises reports the dispatcher degraded instead of the endpoint."""

    def broken() -> NotificationHealth:
        raise RuntimeError("dispatcher state unavailable")

    monkeypatch.setattr(notifications, "health", broken)
    ingest.reset_ingest_state()
    scheduler_module.reset_scheduler()

    statuses = scheduler_module.status()

    assert len(statuses) == len(default_jobs()) + 3
    assert statuses[-1] == WorkerStatus(
        job=JOB_NOTIFICATIONS,
        last_run_at=None,
        last_error="RuntimeError: dispatcher state unavailable",
    )


# --- Start and stop ----------------------------------------------------------------


async def test_start_is_idempotent_and_creates_one_task_per_job() -> None:
    scheduler = Scheduler([Job(name="only", interval_seconds=0.01, tick=_noop)])
    await scheduler.start()
    await scheduler.start()
    try:
        names = [
            task.get_name()
            for task in asyncio.all_tasks()
            if task.get_name().startswith("fleetview-job-")
        ]

        assert names == ["fleetview-job-only"]
        assert scheduler.running is True
    finally:
        await scheduler.stop()


async def test_stop_is_idempotent_and_keeps_the_last_outcome() -> None:
    ticks = 0

    async def tick() -> None:
        nonlocal ticks
        ticks += 1

    scheduler = Scheduler([Job(name="fake", interval_seconds=0.01, tick=tick)])
    await scheduler.start()
    await _turns_until(lambda: ticks >= 1, what="the job's first tick to run")
    await scheduler.stop()

    stopped = scheduler.status()
    assert scheduler.running is False
    assert [status.job for status in stopped] == ["fake"]
    assert stopped[0].last_run_at is not None
    assert stopped[0].last_error is None

    seen = ticks
    await scheduler.stop()
    assert scheduler.status()[0].last_run_at == stopped[0].last_run_at
    await asyncio.sleep(0.02)
    assert ticks == seen

    await scheduler.start()
    try:
        await _turns_until(lambda: ticks > seen, what="the restarted job's first tick to run")
        assert scheduler.running is True
    finally:
        await scheduler.stop()


async def test_stop_returns_within_its_timeout_when_a_tick_ignores_cancellation() -> None:
    entered = asyncio.Event()
    released = asyncio.Event()
    cancellations = 0

    async def stubborn() -> None:
        nonlocal cancellations
        entered.set()
        while True:
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                cancellations += 1
                if cancellations >= 2:
                    released.set()
                    raise

    scheduler = Scheduler([Job(name="stubborn", interval_seconds=1.0, tick=stubborn)])
    await scheduler.start()
    await _turns_until(entered.is_set, what="the stubborn tick to start")

    await scheduler.stop(budget_seconds=0.05)

    # What the budget guarantees is an ordering of loop turns, not a reading on a
    # stopwatch: stop() returned while the tick was still running, before its second
    # cancellation reached the tick. The real time the budget spans can stretch
    # arbitrarily on a loaded or descheduled host while stop still waits no longer on
    # the tick, so elapsed wall-clock time says nothing about the behaviour under test.
    assert released.is_set() is False
    assert cancellations == 1
    assert scheduler.running is False
    assert [status.job for status in scheduler.status()] == ["stubborn"]
    # stop()'s second cancellation lets the tick finish; awaiting it keeps the test's
    # event loop clean.
    await _turns_until(released.is_set, what="stop()'s second cancellation to reach the tick")
    assert cancellations == 2
    await asyncio.sleep(0)


async def test_stop_with_no_started_jobs_is_a_no_op() -> None:
    scheduler = Scheduler([Job(name="idle", interval_seconds=1.0, tick=_noop)])

    await scheduler.stop()

    assert scheduler.running is False
    assert [status.job for status in scheduler.status()] == ["idle"]


async def test_register_refuses_duplicates_and_a_job_added_while_running() -> None:
    scheduler = Scheduler([Job(name="one", interval_seconds=1.0, tick=_noop)])

    with pytest.raises(ValueError, match="already registered"):
        scheduler.register(Job(name="one", interval_seconds=1.0, tick=_noop))

    await scheduler.start()
    try:
        with pytest.raises(RuntimeError, match="while the scheduler is running"):
            scheduler.register(Job(name="two", interval_seconds=1.0, tick=_noop))
    finally:
        await scheduler.stop()

    scheduler.register(Job(name="two", interval_seconds=1.0, tick=_noop))
    assert [status.job for status in scheduler.status()] == ["one", "two"]


@pytest.mark.parametrize(
    ("name", "interval"),
    [
        pytest.param("", 1.0, id="empty-name"),
        pytest.param("   ", 1.0, id="blank-name"),
        pytest.param("job", 0.0, id="zero-interval"),
        pytest.param("job", -1.0, id="negative-interval"),
    ],
)
def test_a_job_requires_a_name_and_a_positive_interval(name: str, interval: float) -> None:
    with pytest.raises(ValueError):
        Job(name=name, interval_seconds=interval, tick=_noop)
