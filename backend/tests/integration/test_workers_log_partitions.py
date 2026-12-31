"""Integration tests for ``app.workers.log_partitions`` against a real PostgreSQL 17 instance.

What is asserted here is the behaviour only the database can show: that a tick claims its
run key with ``INSERT ... ON CONFLICT DO NOTHING`` and so leaves exactly one
``job_runs`` row per UTC day, that it creates the day partition through
``ensure_log_partition``, that a line just after UTC midnight lands in the partition the
tick created, that an expired day partition is dropped whole while the boundary day and
every configuration row stay, and that a failing tick commits its redacted failure marker
on its own transaction — after the work is rolled back — so the next hourly tick retries
and leaves every existing partition intact.

The harness is the shared one in ``tests/conftest.py``: the schema is the one the Alembic
migrations build, with the ``ts_search`` trigger and both partition helpers migration
``0002`` installs, and every test starts from truncated tables. Because that schema is
shared by every module of the run, the day partitions in its catalog are emptied before
each test and the migrated catalog is put back afterwards through production's own
``ensure_log_partition``.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.db.models import Host, JobRun, LogEntry, LogSource
from app.schemas.logs import LogLineIn
from app.services import logs
from app.workers.log_partitions import MaintenanceResult, maintain, run

pytestmark = pytest.mark.integration

# The tick's clock: late morning UTC on the 4th, so today is the 4th and the partition
# the tick prepares is the 5th.
NOW = datetime(2026, 5, 4, 10, 0, tzinfo=UTC)
TODAY = date(2026, 5, 4)
TOMORROW = date(2026, 5, 5)

TODAY_NAME = "log_entries_20260504"
TOMORROW_NAME = "log_entries_20260505"


@dataclass
class _Store:
    """The session, engine and seeded rows one test works with."""

    session: AsyncSession
    engine: AsyncEngine
    host_id: str
    source_id: int


@pytest.fixture
async def store(
    _migrated_partition_catalog: None,
    db_session: AsyncSession,
    db_engine: AsyncEngine,
    make_host: Callable[..., Any],
    make_log_source: Callable[..., Any],
) -> _Store:
    """The shared session and engine over the migrated schema, with the host and its source."""
    host, _token = await make_host(name="web-1")
    source = await make_log_source(
        host,
        name="app",
        path="/var/log/fleetview/app.log",
        allowed_root="/var/log/fleetview",
    )
    return _Store(
        session=db_session,
        engine=db_engine,
        host_id=str(host.id),
        source_id=int(source.id),
    )


@pytest.fixture
async def _migrated_partition_catalog(db_session: AsyncSession) -> AsyncIterator[None]:
    """Empty the day-partition catalog for the test and put the migrated one back after.

    The shared schema already carries the day partition the migration created for the
    current date, and a module elsewhere in the run may have attached another; a case that
    asserts the exact catalog a tick leaves behind needs a known starting set. Every
    partition present on entry is dropped before the test runs and re-created through
    production's own ``ensure_log_partition`` afterwards, so every other module still sees
    the catalog its own calls left.
    """
    existing = list(await logs.partition_names(db_session))
    for name in existing:
        await db_session.execute(sa.text(f'DROP TABLE IF EXISTS "{name}"'))
    await db_session.commit()
    try:
        yield
    finally:
        await db_session.rollback()
        attached = set(await logs.partition_names(db_session))
        for name in attached - set(existing):
            await db_session.execute(sa.text(f'DROP TABLE IF EXISTS "{name}"'))
        for name in existing:
            if name not in attached:
                day = datetime.strptime(name.removeprefix("log_entries_"), "%Y%m%d").date()
                await logs.ensure_partition(db_session, day)
        await db_session.commit()


@pytest.fixture(autouse=True)
def _clean_log_store_module_state() -> Iterator[None]:
    """Start every test with no tail subscriber and no recorded partition gap."""
    logs._tail_subscribers.clear()
    logs._last_partition_gap = None
    yield
    logs._tail_subscribers.clear()
    logs._last_partition_gap = None


async def _attach(session: AsyncSession, *days: date) -> None:
    """Create the day partitions of ``days`` through the store's own helper."""
    for day in days:
        await logs.ensure_partition(session, day)
    await session.commit()


async def _partitions(session: AsyncSession) -> list[str]:
    """Return the day partitions currently attached to ``log_entries``."""
    return list(await logs.partition_names(session))


async def _job_runs(session: AsyncSession) -> list[JobRun]:
    """Return every ``job_runs`` row, oldest first."""
    rows = (await session.execute(sa.select(JobRun).order_by(JobRun.id))).scalars().all()
    return list(rows)


async def _fresh_job_runs(engine: AsyncEngine) -> list[JobRun]:
    """Return the ``job_runs`` rows as a new connection sees them, proving what committed."""
    factory = async_sessionmaker(bind=engine, expire_on_commit=False)
    async with factory() as session:
        rows = (await session.execute(sa.select(JobRun).order_by(JobRun.id))).scalars().all()
        return list(rows)


def _errors(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    """Return the ERROR records the tick logged, so their fields can be asserted."""
    return [record for record in caplog.records if record.levelno == logging.ERROR]


# --- One tick ----------------------------------------------------------------------


async def test_a_first_tick_ensures_tomorrows_partition_and_records_one_job_run(
    store: _Store,
) -> None:
    """The tick ensures the next UTC day's partition and writes one completed job_runs row."""
    await _attach(store.session, TODAY)

    outcome = await maintain(store.session, now=NOW)

    assert outcome == MaintenanceResult(
        created=(TOMORROW_NAME, TODAY_NAME),
        dropped=(),
        skipped=False,
        ran_at=NOW,
    )
    assert await _partitions(store.session) == [TODAY_NAME, TOMORROW_NAME]
    rows = await _job_runs(store.session)
    assert len(rows) == 1
    assert rows[0].job == "log_partitions"
    assert rows[0].run_key == "partition:2026-05-04"
    assert rows[0].started_at == NOW
    assert rows[0].finished_at is not None
    assert rows[0].result == f"created={TOMORROW_NAME},{TODAY_NAME};dropped=-"


async def test_a_line_just_after_midnight_lands_in_the_partition_the_tick_created(
    store: _Store,
) -> None:
    """A row at 00:00:01 UTC on the prepared day lands there, and today's still lands today."""
    await _attach(store.session, TODAY)
    await maintain(store.session, now=NOW)

    just_after_midnight = datetime(2026, 5, 5, 0, 0, 1, tzinfo=UTC)
    last_minute = datetime(2026, 5, 4, 23, 59, 59, tzinfo=UTC)
    await logs.store(
        store.session,
        store.host_id,
        store.source_id,
        [
            LogLineIn(ts=just_after_midnight, level="info", message="just after midnight"),
            LogLineIn(ts=last_minute, level="info", message="last minute of today"),
        ],
    )
    await store.session.commit()

    rows = (
        await store.session.execute(
            sa.select(LogEntry.ts, LogEntry.message, sa.text("tableoid::regclass::text")).order_by(
                LogEntry.ts
            )
        )
    ).all()
    assert [(row.ts, row.message, row[2]) for row in rows] == [
        (last_minute, "last minute of today", TODAY_NAME),
        (just_after_midnight, "just after midnight", TOMORROW_NAME),
    ]


async def test_a_missing_todays_partition_is_logged_at_error_and_created(
    store: _Store,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A database with no partition for today is repaired, and the log says why it mattered."""

    with caplog.at_level(logging.ERROR, logger="app.workers.log_partitions"):
        outcome = await maintain(store.session, now=NOW)

    assert outcome.created == (TOMORROW_NAME, TODAY_NAME)
    assert await _partitions(store.session) == [TODAY_NAME, TOMORROW_NAME]
    errors = _errors(caplog)
    assert len(errors) == 1
    assert errors[0].run_key == "partition:2026-05-04"
    assert errors[0].day == "2026-05-04"
    assert errors[0].partition == TODAY_NAME
    assert "refused" in errors[0].getMessage()


async def test_run_returns_nothing_and_commits_through_the_session_scope(
    app_instance: Any,
    store: _Store,
) -> None:
    """The scheduler's tick opens one scope, commits the work and hands back no value."""
    await _attach(store.session, TODAY)

    outcome = await run(now=NOW)

    assert outcome is None
    assert await _partitions(store.session) == [TODAY_NAME, TOMORROW_NAME]
    rows = await _fresh_job_runs(store.engine)
    assert [row.run_key for row in rows] == ["partition:2026-05-04"]


# --- Idempotency -------------------------------------------------------------------


async def test_a_second_tick_in_the_same_day_is_skipped_and_adds_no_row(
    store: _Store,
) -> None:
    """Once the day is recorded a repeat tick is a no-op, even with an expired day present."""
    await _attach(store.session, TODAY)
    first = await maintain(store.session, now=NOW)

    # An expired partition that appears after the recorded tick is left for the day's
    # first tick: the drop belongs to the run that claimed the day, not to every repeat.
    await _attach(store.session, date(2026, 4, 19))
    second = await maintain(store.session, now=NOW)

    assert first.skipped is False
    assert second == MaintenanceResult(created=(), dropped=(), skipped=True, ran_at=NOW)
    assert len(await _job_runs(store.session)) == 1
    assert await _partitions(store.session) == [
        "log_entries_20260419",
        TODAY_NAME,
        TOMORROW_NAME,
    ]


async def test_a_partition_dropped_after_the_days_claim_is_repaired_by_the_next_tick(
    store: _Store,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A day partition that vanishes beside the recorded row is repaired within the same UTC day."""
    await _attach(store.session, TODAY)
    first = await maintain(store.session, now=NOW)

    await store.session.execute(sa.text(f'DROP TABLE "{TOMORROW_NAME}"'))
    await store.session.commit()

    with caplog.at_level(logging.ERROR, logger="app.workers.log_partitions"):
        second = await maintain(store.session, now=NOW)

    assert first.skipped is False
    assert second == MaintenanceResult(
        created=(TOMORROW_NAME,), dropped=(), skipped=True, ran_at=NOW
    )
    assert await _partitions(store.session) == [TODAY_NAME, TOMORROW_NAME]
    rows = await _job_runs(store.session)
    assert len(rows) == 1
    assert rows[0].result == f"created={TOMORROW_NAME},{TODAY_NAME};dropped=-"
    errors = _errors(caplog)
    assert len(errors) == 1
    assert errors[0].run_key == "partition:2026-05-04"
    assert errors[0].day == "2026-05-04"
    assert errors[0].partitions == [TOMORROW_NAME]


async def test_a_job_run_claim_in_flight_is_skipped_and_left_untouched(
    store: _Store,
) -> None:
    """A result-NULL claim started inside the cadence is a running tick, so this tick skips."""
    started_at = NOW - timedelta(minutes=30)
    await store.session.execute(
        sa.insert(JobRun).values(
            job="log_partitions",
            run_key="partition:2026-05-04",
            started_at=started_at,
            finished_at=None,
            result=None,
        )
    )
    await _attach(store.session, date(2026, 4, 19))
    await store.session.commit()

    outcome = await maintain(store.session, now=NOW)

    assert outcome == MaintenanceResult(created=(), dropped=(), skipped=True, ran_at=NOW)
    assert await _partitions(store.session) == ["log_entries_20260419"]
    rows = await _job_runs(store.session)
    assert len(rows) == 1
    assert rows[0].started_at == started_at
    assert rows[0].finished_at is None
    assert rows[0].result is None


async def test_a_job_run_claim_older_than_the_cadence_is_retried_and_completed(
    store: _Store,
) -> None:
    """A result-NULL claim older than the cadence is abandoned, so the tick runs again."""
    started_at = NOW - timedelta(hours=2)
    await store.session.execute(
        sa.insert(JobRun).values(
            job="log_partitions",
            run_key="partition:2026-05-04",
            started_at=started_at,
            finished_at=None,
            result=None,
        )
    )
    await store.session.commit()

    outcome = await maintain(store.session, now=NOW)

    assert outcome.skipped is False
    assert outcome.created == (TOMORROW_NAME, TODAY_NAME)
    assert outcome.dropped == ()
    assert await _partitions(store.session) == [TODAY_NAME, TOMORROW_NAME]
    rows = await _job_runs(store.session)
    assert len(rows) == 1
    assert rows[0].started_at == NOW
    assert rows[0].finished_at == NOW
    assert rows[0].result == f"created={TOMORROW_NAME},{TODAY_NAME};dropped=-"


async def test_a_failed_tick_is_retried_on_the_next_tick_and_leaves_one_row(
    store: _Store,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The day's run is repeated after a failure, and the retry completes the same row."""
    await _attach(store.session, TODAY)
    real_ensure = logs.ensure_partition

    async def failing_ensure(session: AsyncSession, day: date) -> None:
        raise RuntimeError("ensure_log_partition refused the day")

    monkeypatch.setattr(logs, "ensure_partition", failing_ensure)
    with pytest.raises(RuntimeError, match="refused the day"):
        await maintain(store.session, now=NOW)

    monkeypatch.setattr(logs, "ensure_partition", real_ensure)
    outcome = await maintain(store.session, now=NOW)

    assert outcome.skipped is False
    assert outcome.created == (TOMORROW_NAME, TODAY_NAME)
    assert await _partitions(store.session) == [TODAY_NAME, TOMORROW_NAME]
    rows = await _job_runs(store.session)
    assert len(rows) == 1
    assert rows[0].run_key == "partition:2026-05-04"
    assert (rows[0].result or "").startswith("created=")


# --- Retention ---------------------------------------------------------------------


async def test_an_expired_partition_is_dropped_whole_while_config_and_recent_days_stay(
    store: _Store,
) -> None:
    """A day older than the window is dropped whole; configuration rows are untouched."""
    await _attach(store.session, date(2026, 4, 19), date(2026, 4, 20), TODAY)

    outcome = await maintain(store.session, now=NOW)

    # 2026-05-04 minus 14 days is 2026-04-20: the 19th goes, the 20th survives.
    assert outcome.dropped == ("log_entries_20260419",)
    assert outcome.created == (TOMORROW_NAME, TODAY_NAME)
    assert await _partitions(store.session) == [
        "log_entries_20260420",
        TODAY_NAME,
        TOMORROW_NAME,
    ]
    hosts = int((await store.session.scalar(sa.select(sa.func.count()).select_from(Host))) or 0)
    sources = int(
        (await store.session.scalar(sa.select(sa.func.count()).select_from(LogSource))) or 0
    )
    assert (hosts, sources) == (1, 1)


async def test_an_explicit_retention_window_drops_the_partitions_older_than_it(
    store: _Store,
) -> None:
    """``retention_days`` sets the cutoff for the whole-day drop rather than the setting."""
    await _attach(store.session, date(2026, 5, 2), date(2026, 5, 3), TODAY)

    outcome = await maintain(store.session, now=NOW, retention_days=1)

    assert outcome.dropped == ("log_entries_20260502",)
    assert await _partitions(store.session) == [
        "log_entries_20260503",
        TODAY_NAME,
        TOMORROW_NAME,
    ]


# --- Failure -----------------------------------------------------------------------


async def test_a_failed_tick_commits_a_redacted_marker_and_leaves_partitions_intact(
    app_instance: Any,
    store: _Store,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The marker survives the rollback of a failing ``run``, and nothing else is committed."""
    await _attach(store.session, TODAY)

    async def failing_ensure(session: AsyncSession, day: date) -> None:
        raise RuntimeError(
            "could not connect postgresql://fleetview:not-a-real-db-password@db:5432/fleetview"
        )

    monkeypatch.setattr(logs, "ensure_partition", failing_ensure)

    with (
        caplog.at_level(logging.ERROR, logger="app.workers.log_partitions"),
        pytest.raises(RuntimeError, match="could not connect") as excinfo,
    ):
        await run(now=NOW)

    # The work was rolled back and every partition that existed before is still there.
    assert await _partitions(store.session) == [TODAY_NAME]
    # The failure marker was committed on its own transaction, so a new connection sees it.
    rows = await _fresh_job_runs(store.engine)
    assert len(rows) == 1
    assert rows[0].job == "log_partitions"
    assert rows[0].run_key == "partition:2026-05-04"
    result = rows[0].result or ""
    assert result.startswith("failed step=create day=2026-05-05: RuntimeError: ")
    assert "not-a-real-db-password" not in result
    assert "***" in result
    # The tick logs no ERROR of its own: the scheduler logs the failed job once by name.
    assert _errors(caplog) == []
    message = str(excinfo.value)
    assert "partition:2026-05-04" in message
    assert "step create" in message
    assert "2026-05-05" in message
    assert "not-a-real-db-password" not in message
    assert "***" in message
