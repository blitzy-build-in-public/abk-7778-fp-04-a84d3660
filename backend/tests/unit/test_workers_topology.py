"""Unit tests for ``app.workers.topology_worker``: the 30-second snapshot refresh tick.

What is asserted here is the worker's side of its contract with the scheduler (plan
0.7.4): a tick that cannot rebuild the snapshot keeps the previous graph, records the
failure so ``is_stale()`` is true and the job's ``last_error`` names the cause, and emits
no record of its own — the scheduler's job-named ``error`` record is the single record of
the failed tick. The graph, its cache and ``app.services.topology.refresh`` are exercised
against real state in ``tests/unit/test_services_topology.py``; here ``refresh`` and
``stats`` are stubbed so both failure paths can be driven without a database.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from app.workers import topology_worker
from app.workers.scheduler import JOB_TOPOLOGY, Job, Scheduler
from app.workers.topology_worker import (
    REFRESH_INTERVAL_SECONDS,
    STALE_AFTER_INTERVALS,
    TopologyRefreshError,
    is_stale,
    refresh_once,
    reset_topology_worker,
    run,
)

NOW = datetime(2026, 5, 4, 12, 0, tzinfo=UTC)

# Assembled from parts so no credential-shaped literal sits in this file; the password is
# what must not survive into the record the scheduler prints or into ``last_error``.
_DSN_PREFIX = "postgresql+asyncpg://fleetview:"
_DSN_PASSWORD = "hunter" + "2"
_DSN_SUFFIX = "@127.0.0.1:5432/fleetview"

# The stats of a snapshot kept from an earlier tick: the previous graph's counts with
# ``stale`` set, which is how ``app.services.topology.refresh`` reports a failure.
_STALE_STATS = {"hosts": 1, "nodes": 1, "links": 0, "stale": 1}
_FRESH_STATS = {"hosts": 1, "nodes": 1, "links": 0, "stale": 0}

# A cadence long enough that the tick the scheduler runs at start is the only one, so a
# test that counts records counts one failed tick.
_ONE_TICK_CADENCE = 600.0

# The two loggers a failed tick reaches: the worker, which must emit nothing itself, and
# the scheduler, whose job-named record is the single one.
_WORKER_LOGGER = "app.workers.topology_worker"
_SCHEDULER_LOGGER = "app.workers.scheduler"

# How many event-loop turns a wait in this module may take before a test fails. Everything
# these tests wait for is produced in this process on this loop: ``Scheduler.start`` creates
# one task per job, the task's first tick runs immediately, and the failed tick's
# ``last_error`` lands on the job record ``Scheduler.status`` reads — the stubbed session and
# refresh never leave the loop. Turns of the loop, not seconds of the host's clock, are
# therefore what a wait is really bounded by: a loaded or descheduled host can spend an
# arbitrary amount of wall-clock time inside one turn while the application is behaving, so a
# bound on the clock would fail there while the tick was correct. A turn bound still fails
# instead of hanging, because every turn hands control back to the loop and the turns are
# counted; a state that can never be reached is reported after _WAIT_TURNS turns.
_WAIT_TURNS = 10_000


def _failing_dsn() -> str:
    """Return a DSN whose password redaction must replace with ``***``."""
    return f"{_DSN_PREFIX}{_DSN_PASSWORD}{_DSN_SUFFIX}"


def _session() -> Any:
    """Return a stand-in session: ``refresh`` is stubbed, so nothing touches it."""
    return SimpleNamespace()


@pytest.fixture(autouse=True)
def _cold_worker() -> AsyncIterator[None]:
    """Give every test a cold worker and leave the process-wide state clean behind it."""
    reset_topology_worker()
    yield
    reset_topology_worker()


async def _turns_until(predicate: Callable[[], bool], *, what: str) -> None:
    """Yield event-loop turns until ``predicate`` holds, failing past the turn bound.

    The bound is turns of the event loop rather than seconds of the host's clock, because
    everything these waits observe is produced by this process: a loaded or descheduled
    host can stretch the wall clock between two turns without the scheduler doing anything
    wrong, and a wait that gave up on the clock would fail there. A bare yield on each turn
    is all the tick needs — the stubbed session and refresh answer without leaving the loop
    — and it is also why a predicate that can never hold fails instead of hanging: every
    turn hands control back to the loop and the turns are counted.
    """
    for _ in range(_WAIT_TURNS):
        if predicate():
            return
        await asyncio.sleep(0)
    raise AssertionError(f"{what} was not reached within {_WAIT_TURNS} event-loop turns")


@asynccontextmanager
async def _fake_scope(*args: Any, **kwargs: Any) -> AsyncIterator[object]:
    """Stand in for ``session_scope`` without opening a connection."""
    yield _session()


def _stub_refresh(
    monkeypatch: pytest.MonkeyPatch,
    *,
    error: Exception | None = None,
    stats: dict[str, int] = _FRESH_STATS,
) -> list[object]:
    """Replace ``topology.refresh`` and ``topology.stats``, recording the sessions used.

    ``refresh`` never raises by contract — a read that failed is a stale snapshot, not an
    exception — so both failure paths are reproduced through its two observable outcomes:
    an error escaping the call, and ``stats()["stale"]`` after it returned.
    """
    sessions: list[object] = []

    async def fake_refresh(session: Any, *, now: Any = None) -> None:
        sessions.append(session)
        if error is not None:
            raise error

    monkeypatch.setattr(topology_worker.topology, "refresh", fake_refresh)
    monkeypatch.setattr(topology_worker.topology, "stats", lambda: dict(stats))
    return sessions


def _scheduler() -> Scheduler:
    """Return a scheduler holding only the ``topology`` job, at a one-tick cadence."""
    return Scheduler([Job(name=JOB_TOPOLOGY, interval_seconds=_ONE_TICK_CADENCE, tick=run)])


def _records_at_or_above(records: list[logging.LogRecord], level: int, logger: str) -> list[str]:
    """Return the messages of the records ``logger`` emitted at ``level`` or above."""
    return [
        record.getMessage()
        for record in records
        if record.name == logger and record.levelno >= level
    ]


def _worker_warnings(records: list[logging.LogRecord]) -> list[str]:
    """Return the worker's own records at warning or above: a failed tick emits none."""
    return _records_at_or_above(records, logging.WARNING, _WORKER_LOGGER)


def _scheduler_errors(records: list[logging.LogRecord]) -> list[str]:
    """Return the scheduler's error records: the single record of a failed tick."""
    return _records_at_or_above(records, logging.ERROR, _SCHEDULER_LOGGER)


# --- A tick that rebuilds the snapshot ----------------------------------------------


def test_a_worker_that_has_not_completed_a_tick_reports_itself_stale() -> None:
    """No tick yet is not "current": the graph this worker would serve has never been built."""
    assert topology_worker.last_refresh_at is None
    assert is_stale() is True


async def test_a_tick_opens_one_session_and_records_the_injected_clock(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    sessions = _stub_refresh(monkeypatch, stats=_FRESH_STATS)
    monkeypatch.setattr(topology_worker, "session_scope", _fake_scope)
    caplog.set_level(logging.DEBUG)

    await run(now=NOW)

    assert len(sessions) == 1
    assert topology_worker.last_refresh_at == NOW
    assert is_stale() is False
    assert _worker_warnings(caplog.records) == []


# --- A tick that cannot rebuild the snapshot ----------------------------------------


async def test_a_swallowed_failure_raises_topology_refresh_error_and_logs_no_record(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The common path: ``refresh`` kept the previous snapshot, visible only through stats."""
    _stub_refresh(monkeypatch, stats=_STALE_STATS)
    caplog.set_level(logging.DEBUG)

    with pytest.raises(TopologyRefreshError) as caught:
        await refresh_once(_session())

    assert str(caught.value) == "topology refresh failed; serving the previous snapshot"
    assert is_stale() is True
    assert topology_worker.last_refresh_at is None
    assert caplog.records == []


async def test_an_error_escaping_refresh_is_reraised_and_logs_no_record(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _stub_refresh(monkeypatch, error=RuntimeError(f"could not reach {_failing_dsn()}"))
    caplog.set_level(logging.DEBUG)

    with pytest.raises(RuntimeError) as caught:
        await refresh_once(_session())

    assert _DSN_PASSWORD in str(caught.value)
    assert is_stale() is True
    assert caplog.records == []


async def test_a_failed_tick_keeps_the_last_good_refresh_time_and_a_later_tick_clears_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failure cannot make an ageing snapshot look current; recovery sets it again."""
    _stub_refresh(monkeypatch, stats=_FRESH_STATS)
    monkeypatch.setattr(topology_worker, "_now", lambda: NOW)
    assert await refresh_once(_session()) is True
    assert is_stale() is False

    monkeypatch.setattr(topology_worker.topology, "stats", lambda: dict(_STALE_STATS))
    with pytest.raises(TopologyRefreshError):
        await refresh_once(_session())

    assert is_stale() is True
    assert topology_worker.last_refresh_at == NOW

    monkeypatch.setattr(topology_worker.topology, "stats", lambda: dict(_FRESH_STATS))
    monkeypatch.setattr(topology_worker, "_now", lambda: NOW + timedelta(seconds=1))
    assert await refresh_once(_session()) is True

    assert is_stale() is False
    assert topology_worker.last_refresh_at == NOW + timedelta(seconds=1)
    # Two missed cadences, the rule is_stale() applies, are a minute at 30 s.
    assert STALE_AFTER_INTERVALS * REFRESH_INTERVAL_SECONDS == 60


# --- What the scheduler records of a failed tick ------------------------------------


async def test_a_failed_tick_reaches_the_scheduler_as_one_job_named_error_record(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The scheduler's record is the single one: the worker emits none of its own."""
    _stub_refresh(monkeypatch, stats=_STALE_STATS)
    monkeypatch.setattr(topology_worker, "session_scope", _fake_scope)
    caplog.set_level(logging.DEBUG)
    scheduler = _scheduler()

    await scheduler.start()
    try:
        await _turns_until(
            lambda: scheduler.status()[0].last_error is not None,
            what="the failed tick to reach the scheduler's job record",
        )
        status = scheduler.status()[0]
    finally:
        await scheduler.stop()

    assert _worker_warnings(caplog.records) == []
    assert _scheduler_errors(caplog.records) == [
        "Background job topology failed: TopologyRefreshError: "
        "topology refresh failed; serving the previous snapshot"
    ]
    assert status.job == JOB_TOPOLOGY
    assert status.last_run_at is None
    assert status.last_error == (
        "TopologyRefreshError: topology refresh failed; serving the previous snapshot"
    )
    assert is_stale() is True


async def test_the_scheduler_record_and_last_error_carry_no_dsn_password(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Removing the worker's own ``redact`` leaves the message redacted where it prints."""
    _stub_refresh(monkeypatch, error=RuntimeError(f"could not reach {_failing_dsn()}"))
    monkeypatch.setattr(topology_worker, "session_scope", _fake_scope)
    caplog.set_level(logging.DEBUG)
    scheduler = _scheduler()

    await scheduler.start()
    try:
        await _turns_until(
            lambda: scheduler.status()[0].last_error is not None,
            what="the failing tick's error on the scheduler's job record",
        )
        last_error = scheduler.status()[0].last_error
    finally:
        await scheduler.stop()

    assert last_error is not None
    assert last_error.startswith("RuntimeError: could not reach ")
    assert _DSN_PASSWORD not in last_error
    assert "***" in last_error
    assert _DSN_PASSWORD not in caplog.text
    assert _worker_warnings(caplog.records) == []
