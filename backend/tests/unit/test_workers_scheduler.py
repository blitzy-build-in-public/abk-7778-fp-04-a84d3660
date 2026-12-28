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
import time
from collections.abc import Callable

import pytest

from app.agent_hub import registry as hub_registry
from app.influx import client as influx_client
from app.schemas.system import WorkerStatus
from app.workers import scheduler as scheduler_module
from app.workers import topology_worker
from app.workers.scheduler import (
    AGENT_CHANNELS_INTERVAL_SECONDS,
    INFLUX_TASKS_INTERVAL_SECONDS,
    JOB_AGENT_CHANNELS,
    JOB_INFLUX_TASKS,
    JOB_TOPOLOGY,
    Job,
    Scheduler,
    bootstrap_influx,
    default_jobs,
)

# Assembled from parts so no credential-shaped literal sits in this file; the password
# is what the failure text must lose before it reaches a log line or last_error.
_DSN_PREFIX = "postgresql+asyncpg://fleetview:"
_DSN_PASSWORD = "hunter" + "2"
_DSN_SUFFIX = "@127.0.0.1:5432/fleetview"


def _failing_dsn() -> str:
    """Return a DSN whose password is a value redaction must replace with ``***``."""
    return f"{_DSN_PREFIX}{_DSN_PASSWORD}{_DSN_SUFFIX}"


async def _wait_until(predicate: Callable[[], bool], *, within_seconds: float = 2.0) -> None:
    """Poll ``predicate`` until it holds, failing the test if it never does."""
    deadline = time.monotonic() + within_seconds
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError("the expected scheduler outcome did not arrive in time")
        await asyncio.sleep(0.002)


async def _noop() -> None:
    """A tick that does nothing, for jobs whose behaviour the test does not exercise."""
    return None


# --- The registered jobs -----------------------------------------------------------


def test_default_jobs_are_the_three_loops_that_exist_in_this_tree() -> None:
    jobs = default_jobs()

    assert [(job.name, job.interval_seconds) for job in jobs] == [
        (JOB_TOPOLOGY, topology_worker.REFRESH_INTERVAL_SECONDS),
        (JOB_AGENT_CHANNELS, AGENT_CHANNELS_INTERVAL_SECONDS),
        (JOB_INFLUX_TASKS, INFLUX_TASKS_INTERVAL_SECONDS),
    ]
    assert topology_worker.REFRESH_INTERVAL_SECONDS == 30
    assert AGENT_CHANNELS_INTERVAL_SECONDS == 10.0
    assert INFLUX_TASKS_INTERVAL_SECONDS == 600.0
    assert jobs[0].tick is topology_worker.run


def test_default_jobs_are_fresh_records_on_every_call() -> None:
    first = default_jobs()
    second = default_jobs()

    assert first is not second
    assert all(left is not right for left, right in zip(first, second, strict=True))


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
            await _wait_until(lambda: scheduler.status()[0].last_run_at is not None)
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
        await _wait_until(lambda: scheduler.status()[0].last_error is not None)
        failed = scheduler.status()[0]

        assert failed.job == "flaky"
        assert failed.last_run_at is None
        assert failed.last_error is not None
        assert failed.last_error.startswith("RuntimeError: ")
        assert _DSN_PASSWORD not in failed.last_error
        assert "***" in failed.last_error

        failing = False
        await _wait_until(lambda: scheduler.status()[0].last_error is None)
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
        await _wait_until(lambda: failures >= 3 and healthy >= 3)
        by_name = {item.job: item for item in scheduler.status()}

        assert by_name["broken"].last_error is not None
        assert by_name["broken"].last_run_at is None
        assert by_name["fine"].last_error is None
        assert by_name["fine"].last_run_at is not None
    finally:
        await scheduler.stop()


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


def test_reset_scheduler_replaces_the_process_scheduler_with_fresh_jobs() -> None:
    scheduler_module.reset_scheduler()
    first = scheduler_module.scheduler
    first_jobs = scheduler_module.scheduler.jobs()

    scheduler_module.reset_scheduler()

    assert scheduler_module.scheduler is not first
    assert [status.job for status in scheduler_module.status()] == [
        JOB_TOPOLOGY,
        JOB_AGENT_CHANNELS,
        JOB_INFLUX_TASKS,
    ]
    for stale, fresh in zip(first_jobs, scheduler_module.scheduler.jobs(), strict=True):
        assert stale is not fresh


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
    await _wait_until(lambda: ticks >= 1)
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
        await _wait_until(lambda: ticks > seen)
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
    await asyncio.wait_for(entered.wait(), timeout=2.0)

    started = time.monotonic()
    await scheduler.stop(budget_seconds=0.05)
    elapsed = time.monotonic() - started

    assert elapsed < 0.5
    assert scheduler.running is False
    assert [status.job for status in scheduler.status()] == ["stubborn"]
    # stop()'s second cancellation lets the tick finish; awaiting it keeps the test's
    # event loop clean.
    await asyncio.wait_for(released.wait(), timeout=2.0)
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
