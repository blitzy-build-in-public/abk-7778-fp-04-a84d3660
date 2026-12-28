"""Unit tests for ``app.workers.log_partitions``: the hourly partition maintenance tick.

The worker is driven here without a database and without settings: the log store's
partition helpers are replaced by doubles that record the calls and answer with the
day names and the catalog the test decides, and the session is a fake that records
the ``job_runs`` rows the tick adds. What the cases pin is the tick's decision
logic — which partitions it creates, when it writes its ``job_runs`` row, what it
logs loudly, and that a failure writes nothing — rather than any PostgreSQL
behaviour, which the integration suite covers.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta, timezone
from typing import Any

import pytest

from app.db.models import JobRun
from app.services import logs
from app.workers import log_partitions
from app.workers.log_partitions import (
    INTERVAL_SECONDS,
    JOB_NAME,
    RUN_KEY_PREFIX,
    PartitionMaintenance,
    maintain_once,
    partition_run_key,
    run,
)

NOW = datetime(2026, 5, 4, 10, 0, tzinfo=UTC)
TODAY_NAME = "log_entries_20260504"
TOMORROW_NAME = "log_entries_20260505"


def _day_name(day: date) -> str:
    """Answer the partition name the way the database's ``log_partition_name`` does."""
    return f"log_entries_{day:%Y%m%d}"


class _FakeSession:
    """A session double that answers the ``job_runs`` lookup and records what was added."""

    def __init__(self, *, existing_run: JobRun | None = None) -> None:
        self.existing_run = existing_run
        self.added: list[Any] = []
        self.flushes = 0
        self.lookups = 0

    def add(self, instance: Any) -> None:
        self.added.append(instance)

    async def flush(self) -> None:
        self.flushes += 1

    async def scalar(self, statement: Any) -> Any:
        self.lookups += 1
        return self.existing_run


@dataclass
class _ServiceCalls:
    """The calls the tick made on the log store, and the answers it was given."""

    catalog: list[str]
    drop_count: int = 0
    fail_on: date | None = None
    named: list[date] = field(default_factory=list)
    ensured: list[date] = field(default_factory=list)
    dropped_now: list[datetime | None] = field(default_factory=list)
    dropped_window: list[int | None] = field(default_factory=list)


def _patch_service(
    monkeypatch: pytest.MonkeyPatch,
    *,
    catalog: list[str],
    drop_count: int = 0,
    fail_on: date | None = None,
) -> _ServiceCalls:
    """Replace the log store's partition helpers with doubles that record their calls."""
    calls = _ServiceCalls(catalog=list(catalog), drop_count=drop_count, fail_on=fail_on)

    async def partition_names(session: Any) -> tuple[str, ...]:
        return tuple(calls.catalog)

    async def partition_name(session: Any, day: date) -> str:
        calls.named.append(day)
        return _day_name(day)

    async def ensure_partition(session: Any, day: date) -> None:
        calls.ensured.append(day)
        if calls.fail_on == day:
            raise RuntimeError("ensure_log_partition refused the day")
        calls.catalog.append(_day_name(day))

    async def drop_expired(
        session: Any, retention_days: int | None = None, *, now: datetime | None = None
    ) -> int:
        calls.dropped_window.append(retention_days)
        calls.dropped_now.append(now)
        return calls.drop_count

    monkeypatch.setattr(logs, "partition_names", partition_names)
    monkeypatch.setattr(logs, "partition_name", partition_name)
    monkeypatch.setattr(logs, "ensure_partition", ensure_partition)
    monkeypatch.setattr(logs, "drop_expired", drop_expired)
    return calls


def _recorded_run(day: date) -> JobRun:
    """Return the ``job_runs`` row a tick for ``day``'s partition would have written."""
    return JobRun(
        job=JOB_NAME,
        run_key=partition_run_key(day),
        started_at=NOW,
        finished_at=NOW,
        result=f"ensured {_day_name(day)}; dropped 0",
    )


def _errors(caplog: pytest.LogCaptureFixture) -> list[str]:
    """Return the ERROR records the tick logged, as formatted messages."""
    return [record.getMessage() for record in caplog.records if record.levelno == logging.ERROR]


# --- The module surface ------------------------------------------------------------


def test_the_module_exposes_its_public_surface() -> None:
    """The cadence, the job name, the key prefix and the tick are the published names."""
    assert INTERVAL_SECONDS == 3600.0
    assert JOB_NAME == "log_partitions"
    assert RUN_KEY_PREFIX == "partition:"
    assert partition_run_key(date(2026, 5, 5)) == "partition:2026-05-05"
    assert log_partitions.__all__ == [
        "INTERVAL_SECONDS",
        "JOB_NAME",
        "RUN_KEY_PREFIX",
        "PartitionMaintenance",
        "maintain_once",
        "partition_run_key",
        "run",
    ]


# --- One tick ----------------------------------------------------------------------


async def test_the_first_tick_creates_tomorrows_partition_and_records_one_job_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unrecorded day is ensured, expired days are dropped and the tick is recorded."""
    calls = _patch_service(monkeypatch, catalog=[TODAY_NAME], drop_count=2)
    session = _FakeSession()

    outcome = await maintain_once(session, now=NOW)

    assert outcome == PartitionMaintenance(
        today=date(2026, 5, 4),
        tomorrow=date(2026, 5, 5),
        run_key="partition:2026-05-05",
        created=(TOMORROW_NAME,),
        dropped=2,
        recorded=True,
    )
    # Both day names came from the store's own naming helper, never from formatting here.
    assert calls.named == [date(2026, 5, 4), date(2026, 5, 5)]
    assert calls.ensured == [date(2026, 5, 5)]
    # The retention window is the configured default and the clock is the tick's own.
    assert calls.dropped_window == [None]
    assert calls.dropped_now == [NOW]
    assert len(session.added) == 1
    row = session.added[0]
    assert isinstance(row, JobRun)
    assert row.job == "log_partitions"
    assert row.run_key == "partition:2026-05-05"
    assert row.started_at == NOW
    assert row.finished_at is not None
    assert "log_entries_20260505" in (row.result or "")
    assert "2" in (row.result or "")
    assert session.flushes == 1
    assert session.lookups == 1


async def test_a_second_tick_for_the_same_day_changes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With its row written and the partition present, a repeat tick creates and drops nothing."""
    calls = _patch_service(monkeypatch, catalog=[TODAY_NAME, TOMORROW_NAME], drop_count=3)
    session = _FakeSession(existing_run=_recorded_run(date(2026, 5, 5)))

    outcome = await maintain_once(session, now=NOW)

    assert outcome == PartitionMaintenance(
        today=date(2026, 5, 4),
        tomorrow=date(2026, 5, 5),
        run_key="partition:2026-05-05",
        created=(),
        dropped=0,
        recorded=False,
    )
    assert calls.ensured == []
    assert calls.dropped_now == []
    assert session.added == []
    assert session.flushes == 0
    assert session.lookups == 1


@pytest.mark.parametrize(
    ("now", "expected_today", "expected_tomorrow"),
    [
        # Late on the 4th in UTC: the tick is preparing the 5th.
        (datetime(2026, 5, 4, 23, 30, tzinfo=UTC), date(2026, 5, 4), date(2026, 5, 5)),
        # Just after UTC midnight: the 6th is now the partition to prepare.
        (datetime(2026, 5, 5, 0, 30, tzinfo=UTC), date(2026, 5, 5), date(2026, 5, 6)),
        # A naive clock is read as UTC rather than as the server's local day.
        (datetime(2026, 5, 4, 23, 30), date(2026, 5, 4), date(2026, 5, 5)),
        # An aware clock in another zone is converted to UTC before its day is taken.
        (
            datetime(2026, 5, 4, 23, 30, tzinfo=timezone(timedelta(hours=-5))),
            date(2026, 5, 5),
            date(2026, 5, 6),
        ),
    ],
)
async def test_the_run_key_names_the_partition_day_across_utc_midnight(
    monkeypatch: pytest.MonkeyPatch,
    now: datetime,
    expected_today: date,
    expected_tomorrow: date,
) -> None:
    """The key follows the UTC day being prepared, so the tick after midnight is a new key."""
    _patch_service(monkeypatch, catalog=[])
    session = _FakeSession()

    outcome = await maintain_once(session, now=now)

    assert outcome.today == expected_today
    assert outcome.tomorrow == expected_tomorrow
    assert outcome.run_key == partition_run_key(expected_tomorrow)
    assert outcome.run_key == f"partition:{expected_tomorrow.isoformat()}"
    row = session.added[0]
    assert row.run_key == outcome.run_key


async def test_a_missing_todays_partition_is_logged_loudly_and_recreated(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Batches for today are being refused until the partition exists, so the tick says so."""
    calls = _patch_service(monkeypatch, catalog=[])
    session = _FakeSession()

    with caplog.at_level(logging.ERROR, logger="app.workers.log_partitions"):
        outcome = await maintain_once(session, now=NOW)

    assert outcome.created == (TODAY_NAME, TOMORROW_NAME)
    assert calls.ensured == [date(2026, 5, 4), date(2026, 5, 5)]
    errors = _errors(caplog)
    assert len(errors) == 1
    assert TODAY_NAME in errors[0]
    assert "2026-05-04" in errors[0]
    assert "refused" in errors[0]


async def test_a_recorded_partition_that_has_vanished_is_recreated_without_a_second_row(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A row that says the partition was ensured beside a catalog that lacks it is an error."""
    calls = _patch_service(monkeypatch, catalog=[TODAY_NAME], drop_count=4)
    session = _FakeSession(existing_run=_recorded_run(date(2026, 5, 5)))

    with caplog.at_level(logging.ERROR, logger="app.workers.log_partitions"):
        outcome = await maintain_once(session, now=NOW)

    assert outcome == PartitionMaintenance(
        today=date(2026, 5, 4),
        tomorrow=date(2026, 5, 5),
        run_key="partition:2026-05-05",
        created=(TOMORROW_NAME,),
        dropped=0,
        recorded=False,
    )
    assert calls.ensured == [date(2026, 5, 5)]
    # No drop and no second row: the recorded tick keeps its single job_runs entry.
    assert calls.dropped_now == []
    assert session.added == []
    assert session.flushes == 0
    errors = _errors(caplog)
    assert len(errors) == 1
    assert TOMORROW_NAME in errors[0]
    assert "2026-05-05" in errors[0]
    assert "partition:2026-05-05" in errors[0]


async def test_a_failed_tick_propagates_and_records_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The error reaches the scheduler for last_error; neither the work nor the row lands."""
    _patch_service(monkeypatch, catalog=[TODAY_NAME], fail_on=date(2026, 5, 5))
    session = _FakeSession()

    with pytest.raises(RuntimeError, match="refused the day"):
        await maintain_once(session, now=NOW)

    assert session.added == []
    assert session.flushes == 0


# --- run(): the scheduler's zero-argument tick -------------------------------------


def _scope_recorder(session: _FakeSession, entered: list[int]) -> Any:
    """Return a ``session_scope`` stand-in that yields ``session`` and counts entries."""

    @asynccontextmanager
    async def _scope() -> AsyncIterator[_FakeSession]:
        entered.append(1)
        yield session

    return _scope


async def test_run_opens_one_session_scope_and_returns_the_tick_outcome(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The tick opens exactly one scope of its own and hands its outcome back."""
    _patch_service(monkeypatch, catalog=[TODAY_NAME])
    session = _FakeSession()
    entered: list[int] = []
    monkeypatch.setattr(log_partitions, "session_scope", _scope_recorder(session, entered))

    outcome = await run(now=NOW)

    assert entered == [1]
    assert outcome.recorded is True
    assert outcome.created == (TOMORROW_NAME,)
    assert len(session.added) == 1
    assert isinstance(session.added[0], JobRun)


async def test_run_propagates_a_failed_tick_and_adds_no_job_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``run`` catches nothing: the scheduler owns last_error and the next hour retries."""
    _patch_service(monkeypatch, catalog=[TODAY_NAME], fail_on=date(2026, 5, 5))
    session = _FakeSession()
    entered: list[int] = []
    monkeypatch.setattr(log_partitions, "session_scope", _scope_recorder(session, entered))

    with pytest.raises(RuntimeError, match="refused the day"):
        await run(now=NOW)

    assert entered == [1]
    assert session.added == []
