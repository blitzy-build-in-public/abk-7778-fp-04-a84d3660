"""Integration tests for ``app.workers.log_partitions`` against a real PostgreSQL 17 instance.

What is asserted here is the behaviour only the database can show: that a tick
creates the day partition through ``ensure_log_partition``, that a line just after
UTC midnight lands in the partition the tick created, that a repeat tick leaves one
``job_runs`` row because ``uq_job_runs_job_run_key`` admits only one, that an
expired day partition is dropped whole while the boundary day and every
configuration row stay, and that a tick which raises commits neither its partition
nor its ``job_runs`` row so the next hourly tick retries from the same point.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` — the one environment key the
backend reads its database from — and the run is skipped when it is unset, so a
unit-only run needs no database. Every test works in its own throwaway schema
holding the whole ORM metadata, the ``ts_search`` trigger and both partition
helpers migration ``0002`` installs, and the schema is dropped on the way out.
"""

from __future__ import annotations

import logging
import os
import uuid
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime
from types import SimpleNamespace

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

from app.db.models import Base, Host, JobRun, LogEntry, LogSource
from app.schemas.logs import LogLineIn
from app.services import logs
from app.workers import log_partitions
from app.workers.log_partitions import run

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

# The tick's clock: late morning UTC on the 4th, so today is the 4th and the
# partition it prepares is the 5th.
NOW = datetime(2026, 5, 4, 10, 0, tzinfo=UTC)
TODAY = date(2026, 5, 4)
TOMORROW = date(2026, 5, 5)

TODAY_NAME = "log_entries_20260504"
TOMORROW_NAME = "log_entries_20260505"

# The retention window the tests' settings stub reports, so ``drop_expired`` reads
# its default from a stub instead of a full environment.
RETENTION_DAYS = 14

# The trigger, the naming helper and the creation helper migration 0002 installs.
# The worker never derives a partition name or creates a table itself, so the
# fixture installs all three exactly as the migration does.
_TS_SEARCH_FUNCTION = """CREATE FUNCTION log_entries_ts_search() RETURNS trigger AS $$
BEGIN
    NEW.ts_search := to_tsvector('english', NEW.message);
    RETURN NEW;
END
$$ LANGUAGE plpgsql"""

_TS_SEARCH_TRIGGER = (
    "CREATE TRIGGER log_entries_ts_search_trigger BEFORE INSERT ON log_entries "
    "FOR EACH ROW EXECUTE FUNCTION log_entries_ts_search()"
)

_PARTITION_NAME_FUNCTION = """CREATE FUNCTION log_partition_name(target_date date) RETURNS text
    LANGUAGE sql STABLE
AS $function$
    SELECT 'log_entries_' || to_char(target_date, 'YYYYMMDD')
$function$"""

_ENSURE_PARTITION_FUNCTION = """CREATE FUNCTION ensure_log_partition(target_date date) RETURNS void
    LANGUAGE plpgsql
AS $function$
DECLARE
    partition_name text;
    parent_schema text;
    qualified_partition text;
    day_start timestamptz;
    day_end timestamptz;
BEGIN
    IF target_date IS NULL THEN
        RAISE EXCEPTION 'ensure_log_partition requires a target date';
    END IF;

    SELECT n.nspname INTO parent_schema
    FROM pg_class AS c
    JOIN pg_namespace AS n ON n.oid = c.relnamespace
    WHERE c.oid = to_regclass('log_entries');
    IF parent_schema IS NULL THEN
        RAISE EXCEPTION
            'ensure_log_partition requires log_entries to be visible in the search path';
    END IF;

    partition_name := log_partition_name(target_date);
    day_start := (target_date::timestamp AT TIME ZONE 'UTC');
    day_end := ((target_date + 1)::timestamp AT TIME ZONE 'UTC');
    qualified_partition := quote_ident(parent_schema) || '.' || quote_ident(partition_name);

    IF to_regclass(qualified_partition) IS NULL THEN
        BEGIN
            EXECUTE 'CREATE TABLE ' || qualified_partition
                || ' PARTITION OF ' || quote_ident(parent_schema)
                || '.log_entries FOR VALUES FROM (' || quote_literal(day_start)
                || ') TO (' || quote_literal(day_end) || ')';
        EXCEPTION WHEN duplicate_table THEN
            NULL;
        END;
    END IF;
END;
$function$"""


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(
            f"{DSN_ENV} is unset: the log partition integration tests need a real PostgreSQL"
        )
    scheme, separator, remainder = raw.partition("://")
    if separator == "" or remainder == "":
        pytest.skip(f"{DSN_ENV} is not a PostgreSQL DSN: cannot run the integration suite")
    if scheme == "postgresql+asyncpg":
        return raw
    if scheme in {"postgresql", "postgres"}:
        return f"postgresql+asyncpg://{remainder}"
    pytest.skip(f"{DSN_ENV} names another driver: the integration suite needs PostgreSQL")


@dataclass
class _Store:
    """The session, engine and seeded rows one test works with."""

    session: AsyncSession
    engine: AsyncEngine
    host_id: str
    source_id: int


@pytest.fixture
async def store() -> AsyncIterator[_Store]:
    """Yield a session in a private schema holding the metadata, trigger and helpers."""
    dsn = _database_url()
    schema_name = f"log_partitions_test_{uuid.uuid4().hex[:12]}"
    admin_engine = create_async_engine(dsn, poolclass=NullPool)
    try:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'CREATE SCHEMA "{schema_name}"'))
        engine = create_async_engine(
            dsn,
            poolclass=NullPool,
            connect_args={"server_settings": {"search_path": schema_name}},
        )
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
                await connection.execute(sa.text(_TS_SEARCH_FUNCTION))
                await connection.execute(sa.text(_TS_SEARCH_TRIGGER))
                await connection.execute(sa.text(_PARTITION_NAME_FUNCTION))
                await connection.execute(sa.text(_ENSURE_PARTITION_FUNCTION))
            factory = async_sessionmaker(bind=engine, expire_on_commit=False)
            async with factory() as session:
                host_id, source_id = await _seed_source(session, "web-1")
                yield _Store(session=session, engine=engine, host_id=host_id, source_id=source_id)
        finally:
            await engine.dispose()
    finally:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
        await admin_engine.dispose()


@pytest.fixture(autouse=True)
def _clean_log_store_module_state() -> Iterator[None]:
    """Start every test with no tail subscriber and no recorded partition gap."""
    logs._tail_subscribers.clear()
    logs._last_partition_gap = None
    yield
    logs._tail_subscribers.clear()
    logs._last_partition_gap = None


@pytest.fixture
def retention_settings(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """Give ``drop_expired`` its default retention window without a full environment."""
    stub = SimpleNamespace(log_retention_days=RETENTION_DAYS)
    monkeypatch.setattr(logs, "get_settings", lambda: stub)
    return stub


async def _seed_source(session: AsyncSession, host_name: str) -> tuple[str, int]:
    """Insert one host and one enabled log source, and return their identifiers."""
    host_id = str(
        (
            await session.execute(sa.insert(Host).values(name=host_name).returning(Host.id))
        ).scalar_one()
    )
    source_id = int(
        (
            await session.execute(
                sa.insert(LogSource)
                .values(
                    host_id=host_id,
                    name="app",
                    path="/var/log/fleetview/app.log",
                    allowed_root="/var/log/fleetview",
                )
                .returning(LogSource.id)
            )
        ).scalar_one()
    )
    return host_id, source_id


def _patch_session_scope(monkeypatch: pytest.MonkeyPatch, session: AsyncSession) -> None:
    """Make ``log_partitions.run`` open ``session``, committing or rolling back as it does."""

    @asynccontextmanager
    async def _scope() -> AsyncIterator[AsyncSession]:
        try:
            yield session
        except BaseException:
            await session.rollback()
            raise
        await session.commit()

    monkeypatch.setattr(log_partitions, "session_scope", _scope)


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


# --- One tick ----------------------------------------------------------------------


async def test_run_creates_tomorrows_partition_and_records_one_job_run(
    store: _Store,
    monkeypatch: pytest.MonkeyPatch,
    retention_settings: SimpleNamespace,
) -> None:
    """The tick ensures the next UTC day's partition and writes one completed job_runs row."""
    await _attach(store.session, TODAY)
    _patch_session_scope(monkeypatch, store.session)

    outcome = await run(now=NOW)

    assert outcome.recorded is True
    assert outcome.created == (TOMORROW_NAME,)
    assert outcome.run_key == "partition:2026-05-05"
    assert await _partitions(store.session) == [TODAY_NAME, TOMORROW_NAME]
    rows = await _job_runs(store.session)
    assert len(rows) == 1
    assert rows[0].job == "log_partitions"
    assert rows[0].run_key == "partition:2026-05-05"
    assert rows[0].started_at == NOW
    assert rows[0].finished_at is not None
    assert TOMORROW_NAME in (rows[0].result or "")


async def test_a_line_just_after_midnight_lands_in_the_partition_the_tick_created(
    store: _Store,
    monkeypatch: pytest.MonkeyPatch,
    retention_settings: SimpleNamespace,
) -> None:
    """A row at 00:00:01 UTC on the prepared day is stored into the partition the tick made."""
    await _attach(store.session, TODAY)
    _patch_session_scope(monkeypatch, store.session)
    await run(now=NOW)

    first_second = datetime(2026, 5, 5, 0, 0, 1, tzinfo=UTC)
    await logs.store(
        store.session,
        store.host_id,
        store.source_id,
        [LogLineIn(ts=first_second, level="info", message="just after midnight")],
    )
    await store.session.commit()

    row = (await store.session.execute(sa.select(LogEntry.ts, LogEntry.message))).one()
    assert row.ts == first_second
    assert row.message == "just after midnight"
    landed_in = await store.session.scalar(
        sa.text("SELECT tableoid::regclass::text FROM log_entries")
    )
    assert landed_in == TOMORROW_NAME


async def test_a_second_tick_for_the_same_day_adds_no_row_and_drops_nothing(
    store: _Store,
    monkeypatch: pytest.MonkeyPatch,
    retention_settings: SimpleNamespace,
) -> None:
    """Once the partition day is recorded, a repeat tick is a no-op even with an expired day."""
    await _attach(store.session, TODAY)
    _patch_session_scope(monkeypatch, store.session)
    first = await run(now=NOW)

    # An expired partition that appears after the recorded tick is left for retention:
    # the drop belongs to the tick that wrote the row, not to every repeat of it.
    await _attach(store.session, date(2026, 4, 19))
    second = await run(now=NOW)

    assert first.recorded is True
    assert second.recorded is False
    assert second.created == ()
    assert second.dropped == 0
    assert len(await _job_runs(store.session)) == 1
    assert await _partitions(store.session) == [
        "log_entries_20260419",
        TODAY_NAME,
        TOMORROW_NAME,
    ]


async def test_a_partition_past_retention_is_dropped_while_boundary_and_recent_days_stay(
    store: _Store,
    monkeypatch: pytest.MonkeyPatch,
    retention_settings: SimpleNamespace,
) -> None:
    """The day before the cutoff goes whole; the boundary day, today, tomorrow and config stay."""
    await _attach(store.session, date(2026, 4, 19), date(2026, 4, 20), TODAY)
    _patch_session_scope(monkeypatch, store.session)

    outcome = await run(now=NOW)

    # 2026-05-04 minus 14 days is 2026-04-20: the 19th goes, the 20th survives.
    assert outcome.dropped == 1
    assert outcome.created == (TOMORROW_NAME,)
    assert await _partitions(store.session) == [
        "log_entries_20260420",
        TODAY_NAME,
        TOMORROW_NAME,
    ]
    # Dropping a partition must never touch configuration.
    hosts = int((await store.session.scalar(sa.select(sa.func.count()).select_from(Host))) or 0)
    assert hosts == 1


async def test_a_missing_todays_partition_is_logged_at_error_and_recreated(
    store: _Store,
    monkeypatch: pytest.MonkeyPatch,
    retention_settings: SimpleNamespace,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """With today's partition absent the tick logs loudly and repairs it before midnight work."""
    _patch_session_scope(monkeypatch, store.session)

    with caplog.at_level(logging.ERROR, logger="app.workers.log_partitions"):
        outcome = await run(now=NOW)

    assert outcome.created == (TODAY_NAME, TOMORROW_NAME)
    assert await _partitions(store.session) == [TODAY_NAME, TOMORROW_NAME]
    errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1
    assert TODAY_NAME in errors[0]
    assert "2026-05-04" in errors[0]
    assert "refused" in errors[0]


async def test_a_recorded_partition_that_has_vanished_is_recreated_without_a_second_row(
    store: _Store,
    monkeypatch: pytest.MonkeyPatch,
    retention_settings: SimpleNamespace,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A row that outlived its partition is an error; the partition returns, the row stays one."""
    await _attach(store.session, TODAY)
    _patch_session_scope(monkeypatch, store.session)
    await run(now=NOW)
    await store.session.execute(sa.text(f'DROP TABLE "{TOMORROW_NAME}"'))
    await store.session.commit()

    with caplog.at_level(logging.ERROR, logger="app.workers.log_partitions"):
        outcome = await run(now=NOW)

    assert outcome.recorded is False
    assert outcome.created == (TOMORROW_NAME,)
    assert outcome.dropped == 0
    assert await _partitions(store.session) == [TODAY_NAME, TOMORROW_NAME]
    assert len(await _job_runs(store.session)) == 1
    errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1
    assert TOMORROW_NAME in errors[0]
    assert "partition:2026-05-05" in errors[0]


async def test_a_tick_that_raises_commits_nothing_and_the_next_tick_records_the_row(
    store: _Store,
    monkeypatch: pytest.MonkeyPatch,
    retention_settings: SimpleNamespace,
) -> None:
    """A failed tick rolls back both its work and its row, so the next hourly tick retries."""
    await _attach(store.session, TODAY)
    _patch_session_scope(monkeypatch, store.session)
    real_ensure = logs.ensure_partition

    async def failing_ensure(session: AsyncSession, day: date) -> None:
        raise RuntimeError("ensure_log_partition refused the day")

    monkeypatch.setattr(logs, "ensure_partition", failing_ensure)
    with pytest.raises(RuntimeError, match="refused the day"):
        await run(now=NOW)

    assert await _job_runs(store.session) == []
    assert await _partitions(store.session) == [TODAY_NAME]

    # The next hourly tick, with the failure gone, still finds no row and does the work.
    monkeypatch.setattr(logs, "ensure_partition", real_ensure)
    outcome = await run(now=NOW)

    assert outcome.recorded is True
    assert await _partitions(store.session) == [TODAY_NAME, TOMORROW_NAME]
    assert len(await _job_runs(store.session)) == 1
