"""Integration tests for ``app.services.logs`` against a real PostgreSQL 17 instance.

What is asserted here is the database's behaviour, which no double can show: the
``tsvector`` trigger that fills ``ts_search`` from the message, the bulk insert
that one prepared statement performs, the ``websearch_to_tsquery`` predicate
over a real GIN index, the ``(ts, id)`` row comparison that pages a day-partitioned
table, the partition drop that leaves every configuration table intact, the live
tail delivery that follows a real commit and skips a real rollback, and the
partition gap ``partition_health`` reports until the next insert lands.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` — the one environment key the
backend reads its database from — and the run is skipped when it is unset, so a
unit-only run needs no database. Every test works in its own throwaway schema
holding the whole ORM metadata and the statements migration ``0002`` defines, which
the fixture installs from the revision module itself; partitions are created and
enumerated through the product's own statements, and the schema is dropped on the
way out.
"""

from __future__ import annotations

import importlib.util
import json
import os
import uuid
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy import event
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

from app.db.models import Base, Host, LogEntry, LogSource
from app.schemas.common import AppError, ErrorCode
from app.schemas.logs import LogEntryRead, LogLineIn
from app.services import logs

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

# The fixture corpus every search assertion is counted against.
CORPUS_PATH = Path(__file__).resolve().parents[3] / "fixtures" / "log-corpus.ndjson"
CORPUS_DAY = date(2026, 5, 4)
CORPUS_INSTANT = datetime(2026, 5, 4, 12, 0, tzinfo=UTC)

# The phrase the acceptance suite searches for, and how many of the 60 corpus
# records carry it (fixtures/log-corpus.ndjson).
SEARCH_PHRASE = "payment-gateway"
SEARCH_PHRASE_HITS = 6

# Migration 0002 owns the trigger function, the trigger and the partition helpers the
# fixture installs. The revision module is loaded from its own file and its statement
# constants are run verbatim, in the order `upgrade()` runs them — the name function
# before the helper that calls it, the trigger function before the trigger — because
# the service never writes `ts_search` and never creates a partition itself, and a
# hand-kept copy of this SQL drifts from the migration without any test noticing.
# Loading the module defines constants and functions only; it runs no DDL.
MIGRATION_0002_PATH = (
    Path(__file__).resolve().parents[2] / "alembic" / "versions" / "0002_log_partitions.py"
)


def _load_migration_0002() -> ModuleType:
    """Return revision ``0002_log_partitions`` loaded from its own file on disk."""
    spec = importlib.util.spec_from_file_location(
        "fleetview_0002_log_partitions", MIGRATION_0002_PATH
    )
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load migration 0002 from {MIGRATION_0002_PATH}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_MIGRATION_0002 = _load_migration_0002()

_MIGRATION_0002_STATEMENTS = (
    _MIGRATION_0002.LOG_PARTITION_NAME_FUNCTION,
    _MIGRATION_0002.ENSURE_LOG_PARTITION_FUNCTION,
    _MIGRATION_0002.TS_SEARCH_FUNCTION,
    _MIGRATION_0002.TS_SEARCH_TRIGGER,
)


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the log store integration tests need a real PostgreSQL")
    scheme, separator, remainder = raw.partition("://")
    if separator == "" or remainder == "":
        pytest.skip(f"{DSN_ENV} is not a PostgreSQL DSN: cannot run the integration suite")
    if scheme == "postgresql+asyncpg":
        return raw
    if scheme in {"postgresql", "postgres"}:
        return f"postgresql+asyncpg://{remainder}"
    pytest.skip(f"{DSN_ENV} names another driver: the integration suite needs PostgreSQL")


@dataclass
class _Database:
    """The session, engine, schema name and seeded rows one test works with."""

    session: AsyncSession
    engine: AsyncEngine
    schema_name: str
    host_id: str
    source_id: int
    other_host_id: str
    other_source_id: int


def _ensure_partition_statement(day: date) -> sa.TextClause:
    """Return the product's own statement that creates ``day``'s day partition.

    ``logs._ENSURE_PARTITION_SQL`` is the statement ``logs.ensure_partition`` runs, so
    the fixture and the tests that add a day call migration 0002's
    ``ensure_log_partition`` — the one place that names a partition and places it in the
    parent's own schema — instead of repeating that DDL here.
    """
    return sa.text(logs._ENSURE_PARTITION_SQL).bindparams(
        sa.bindparam("day", value=day, type_=sa.Date)
    )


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


@pytest.fixture
async def database() -> AsyncIterator[_Database]:
    """Yield a session in a private schema holding the metadata, migration 0002 and a day."""
    dsn = _database_url()
    schema_name = f"logs_test_{uuid.uuid4().hex[:12]}"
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
                for statement in _MIGRATION_0002_STATEMENTS:
                    await connection.execute(sa.text(statement))
                await connection.execute(_ensure_partition_statement(CORPUS_DAY))
            factory = async_sessionmaker(bind=engine, expire_on_commit=False)
            async with factory() as session:
                host_id, source_id = await _seed_source(session, "web-1")
                other_host_id, other_source_id = await _seed_source(session, "web-2")
                await session.commit()
                yield _Database(
                    session=session,
                    engine=engine,
                    schema_name=schema_name,
                    host_id=host_id,
                    source_id=source_id,
                    other_host_id=other_host_id,
                    other_source_id=other_source_id,
                )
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


def _drained(queue: logs._SubscriberQueue) -> list[LogEntryRead]:
    """Return every line currently queued for a tail subscriber and leave the queue empty."""
    lines: list[LogEntryRead] = []
    while not queue.empty():
        item = queue.get_nowait()
        if isinstance(item, LogEntryRead):
            lines.append(item)
    return lines


def _corpus() -> list[dict[str, Any]]:
    """Return the seeded log corpus, in ``seq`` order."""
    with CORPUS_PATH.open(encoding="utf-8") as handle:
        return [json.loads(line) for line in handle if line.strip()]


def _corpus_instant(record: dict[str, Any]) -> datetime:
    """Return the instant a corpus record names."""
    return datetime.fromisoformat(str(record["ts"]).replace("Z", "+00:00"))


def _corpus_lines() -> list[LogLineIn]:
    """Return the corpus as agent-shipped lines: the record's instant, level and text."""
    return [
        LogLineIn(ts=_corpus_instant(record), level=record["level"], message=record["line"])
        for record in _corpus()
    ]


async def _rows(session: AsyncSession) -> int:
    """Return how many lines are stored."""
    return int(await session.scalar(sa.select(sa.func.count()).select_from(LogEntry)) or 0)


async def _partitions(session: AsyncSession) -> list[str]:
    """Return the day partitions the service enumerates for the ``log_entries`` on the path."""
    return await logs._partition_names(session)


# --------------------------------------------------------------------------- store


async def test_store_persists_the_corpus_and_the_trigger_fills_ts_search(
    database: _Database,
) -> None:
    """Sixty corpus lines land whole, and the database — not the service — indexes them."""
    stored = await logs.store(
        database.session, database.host_id, database.source_id, _corpus_lines(), now=CORPUS_INSTANT
    )
    await database.session.commit()

    assert stored == 60
    assert await _rows(database.session) == 60
    unindexed = await database.session.scalar(
        sa.select(sa.func.count()).select_from(LogEntry).where(sa.text("ts_search IS NULL"))
    )
    assert unindexed == 0


async def test_store_writes_one_statement_for_five_hundred_lines(database: _Database) -> None:
    """The whole batch reaches the database as one statement, not one per line."""
    statements: list[str] = []

    def _record(conn: Any, cursor: Any, statement: str, *args: Any) -> None:
        if statement.lstrip().upper().startswith("INSERT INTO LOG_ENTRIES"):
            statements.append(statement)

    event.listen(database.engine.sync_engine, "before_cursor_execute", _record)
    try:
        lines = [
            LogLineIn(ts=datetime(2026, 5, 4, 10, 0, tzinfo=UTC), level="info", message=f"line {i}")
            for i in range(500)
        ]
        stored = await logs.store(
            database.session, database.host_id, database.source_id, lines, now=CORPUS_INSTANT
        )
        await database.session.commit()
    finally:
        event.remove(database.engine.sync_engine, "before_cursor_execute", _record)

    assert stored == 500
    assert len(statements) == 1
    assert await _rows(database.session) == 500


async def test_store_refuses_a_source_that_belongs_to_another_host(
    database: _Database,
) -> None:
    """A host cannot write lines into another host's source, and nothing is inserted."""
    with pytest.raises(AppError) as caught:
        await logs.store(
            database.session,
            database.host_id,
            database.other_source_id,
            _corpus_lines(),
            now=CORPUS_INSTANT,
        )

    assert caught.value.code is ErrorCode.not_found
    assert await _rows(database.session) == 0


async def test_store_refuses_a_disabled_source(database: _Database) -> None:
    """An administrator disabling a source stops its agent's writes at once."""
    await database.session.execute(
        sa.update(LogSource).where(LogSource.id == database.source_id).values(enabled=False)
    )

    with pytest.raises(AppError) as caught:
        await logs.store(
            database.session,
            database.host_id,
            database.source_id,
            _corpus_lines(),
            now=CORPUS_INSTANT,
        )

    assert caught.value.code is ErrorCode.not_found
    assert await _rows(database.session) == 0


async def test_store_raises_storage_unavailable_when_the_day_has_no_partition(
    database: _Database,
) -> None:
    """A line whose day has no partition is reported as a gap, never filed under another day."""
    elsewhere = datetime(2026, 6, 1, 0, 0, 1, tzinfo=UTC)
    line = LogLineIn(ts=elsewhere, level="info", message="no partition for June yet")

    with pytest.raises(AppError) as caught:
        async with database.session.begin_nested():
            await logs.store(database.session, database.host_id, database.source_id, [line])

    assert caught.value.code is ErrorCode.storage_unavailable
    assert caught.value.status_code == 503
    assert caught.value.message == "log partition missing"
    assert await _rows(database.session) == 0
    # The instant is never rewritten to make the row fit.
    assert await _partitions(database.session) == ["log_entries_20260504"]


async def test_partition_health_names_the_missing_day_until_the_next_store_lands(
    database: _Database,
) -> None:
    """A refused day leaves partition_health naming it; the next successful insert clears it."""
    june = datetime(2026, 6, 1, 0, 0, 1, tzinfo=UTC)
    line = LogLineIn(ts=june, level="info", message="no partition for June yet")

    with pytest.raises(AppError) as caught:
        async with database.session.begin_nested():
            await logs.store(database.session, database.host_id, database.source_id, [line])

    assert caught.value.code is ErrorCode.storage_unavailable
    gap = logs.partition_health()
    assert gap is not None
    assert gap.host_id == database.host_id
    assert gap.source_id == database.source_id
    assert gap.days == (date(2026, 6, 1),)
    assert gap.lines == 1
    assert gap.detected_at.utcoffset() == timedelta(0)

    await logs.store(
        database.session,
        database.host_id,
        database.source_id,
        [LogLineIn(ts=CORPUS_INSTANT, level="info", message="a line that landed")],
    )
    await database.session.commit()

    assert logs.partition_health() is None
    assert await _rows(database.session) == 1


async def test_store_truncates_a_message_past_the_cap(database: _Database) -> None:
    """A 100 KB message is stored truncated inside the 64 KiB cap, marker included."""
    oversized = LogLineIn.model_construct(
        ts=datetime(2026, 5, 4, 10, 0, tzinfo=UTC), level="info", message="y" * 100_000
    )

    await logs.store(database.session, database.host_id, database.source_id, [oversized])
    await database.session.commit()

    row = (
        await database.session.execute(
            sa.select(
                LogEntry.message, LogEntry.message_size, sa.func.octet_length(LogEntry.message)
            )
        )
    ).one()
    assert row[0].endswith("…[truncated]")
    assert row[1] == logs.MAX_MESSAGE_BYTES
    assert row[2] == logs.MAX_MESSAGE_BYTES
    assert row[1] == row[2]


async def test_store_folds_a_fatal_line_into_the_column_vocabulary(database: _Database) -> None:
    """A FATAL line is stored as ``error`` because that is all the check constraint allows."""
    line = LogLineIn(
        ts=datetime(2026, 5, 4, 10, 0, tzinfo=UTC), level="FATAL", message="FATAL: database gone"
    )

    await logs.store(database.session, database.host_id, database.source_id, [line])
    await database.session.commit()

    assert await database.session.scalar(sa.select(LogEntry.level)) == "error"


async def test_store_files_a_line_without_a_timestamp_under_its_own_instant(
    database: _Database,
) -> None:
    """A line that carries no ``ts`` takes the instant its message opens with."""
    record = _corpus()[20]
    line = LogLineIn.model_construct(ts=None, level=record["level"], message=record["line"])

    await logs.store(database.session, database.host_id, database.source_id, [line])
    await database.session.commit()

    assert await database.session.scalar(sa.select(LogEntry.ts)) == _corpus_instant(record)


async def test_store_broadcasts_to_the_tail_only_after_the_caller_commits(
    database: _Database,
) -> None:
    """A rolled-back batch reaches no subscriber and no search; a committed one reaches both."""
    queue = logs._subscribe(database.host_id, database.source_id)
    try:
        now = datetime(2026, 5, 4, 10, 0, tzinfo=UTC)
        await logs.store(
            database.session,
            database.host_id,
            database.source_id,
            [LogLineIn(ts=now, level="info", message="rolled-back line")],
        )
        assert _drained(queue) == []

        await database.session.rollback()
        assert _drained(queue) == []
        discarded, _ = await logs.search(database.session, host_id=database.host_id)
        assert discarded == []

        await logs.store(
            database.session,
            database.host_id,
            database.source_id,
            [LogLineIn(ts=now, level="info", message="committed line")],
        )
        assert _drained(queue) == []

        await database.session.commit()
        received = _drained(queue)
        durable, _ = await logs.search(database.session, host_id=database.host_id)
        assert [item.message for item in received] == ["committed line"]
        assert [item.id for item in received] == [item.id for item in durable]
        assert received[0].source == "app"
        assert received[0].host_id == database.host_id
    finally:
        logs._unsubscribe(database.host_id, database.source_id, queue)


# --------------------------------------------------------------------------- search


async def test_search_finds_the_corpus_phrase_through_the_full_text_index(
    database: _Database,
) -> None:
    """The seeded phrase returns its fixed count, each row carrying host, source and level."""
    await logs.store(
        database.session, database.host_id, database.source_id, _corpus_lines(), now=CORPUS_INSTANT
    )
    await database.session.commit()

    items, next_cursor = await logs.search(database.session, q=SEARCH_PHRASE, limit=100)

    assert len(items) == SEARCH_PHRASE_HITS
    assert next_cursor is None
    assert all(SEARCH_PHRASE in item.message for item in items)
    assert all(item.host_id == database.host_id for item in items)
    assert {item.source for item in items} <= {"app", "access"}
    assert {item.level for item in items} == {"warn", "error"}
    assert [item.ts for item in items] == sorted((item.ts for item in items), reverse=True)


async def test_search_returns_an_empty_page_for_a_phrase_that_matches_nothing(
    database: _Database,
) -> None:
    """No match is a 200 with an empty page, never a 500 (plan 0.4.8)."""
    await logs.store(
        database.session, database.host_id, database.source_id, _corpus_lines(), now=CORPUS_INSTANT
    )
    await database.session.commit()

    items, next_cursor = await logs.search(database.session, q="no-such-phrase-anywhere")

    assert items == []
    assert next_cursor is None


async def test_search_lists_recent_lines_when_no_query_is_given(database: _Database) -> None:
    """With no search term the newest stored lines come back, newest first."""
    await logs.store(
        database.session, database.host_id, database.source_id, _corpus_lines(), now=CORPUS_INSTANT
    )
    await database.session.commit()

    items, _ = await logs.search(database.session, q="   ", limit=10)

    assert len(items) == 10
    assert [item.ts for item in items] == sorted((item.ts for item in items), reverse=True)


async def test_search_pages_with_the_cursor_without_gaps_or_duplicates(
    database: _Database,
) -> None:
    """Every row is returned exactly once across pages, in ``ts DESC, id DESC`` order."""
    lines = [
        LogLineIn(
            ts=datetime(2026, 5, 4, 10, 0, tzinfo=UTC) + timedelta(seconds=index),
            level="info",
            message=f"page line {index}",
        )
        for index in range(12)
    ]
    await logs.store(database.session, database.host_id, database.source_id, lines)
    await database.session.commit()

    seen: list[int] = []
    cursor: str | None = None
    pages = 0
    while True:
        items, cursor = await logs.search(database.session, limit=5, cursor=cursor)
        if not items:
            break
        seen.extend(item.id for item in items)
        pages += 1
        if cursor is None:
            break

    assert pages == 3
    assert len(seen) == 12
    assert len(set(seen)) == 12
    assert seen == sorted(seen, reverse=True)


async def test_search_clamps_a_page_to_five_hundred(database: _Database) -> None:
    """A request for 1,000 rows answers with 500 and a cursor for the rest."""
    lines = [
        LogLineIn(
            ts=datetime(2026, 5, 4, 10, 0, tzinfo=UTC) + timedelta(seconds=index),
            level="info",
            message=f"clamp line {index}",
        )
        for index in range(520)
    ]
    await logs.store(database.session, database.host_id, database.source_id, lines)
    await database.session.commit()

    items, next_cursor = await logs.search(database.session, limit=1000)

    assert len(items) == 500
    assert next_cursor is not None


async def test_search_filters_by_level_and_a_half_open_window(database: _Database) -> None:
    """``[start, stop)`` keeps the start instant, drops the stop instant, and applies level."""
    base = datetime(2026, 5, 4, 10, 0, tzinfo=UTC)
    lines = [
        LogLineIn(ts=base, level="error", message="at the start instant"),
        LogLineIn(ts=base + timedelta(seconds=1), level="warn", message="one second in"),
        LogLineIn(ts=base + timedelta(seconds=2), level="error", message="at the stop instant"),
    ]
    await logs.store(database.session, database.host_id, database.source_id, lines)
    await database.session.commit()

    errors, _ = await logs.search(database.session, level="error")
    windowed, _ = await logs.search(database.session, start=base, stop=base + timedelta(seconds=2))
    errors_in_window, _ = await logs.search(
        database.session, level="CRITICAL", start=base, stop=base + timedelta(seconds=2)
    )

    assert sorted(item.message for item in errors) == [
        "at the start instant",
        "at the stop instant",
    ]
    assert sorted(item.message for item in windowed) == ["at the start instant", "one second in"]
    assert [item.message for item in errors_in_window] == ["at the start instant"]


async def test_search_scopes_to_one_host_and_one_source(database: _Database) -> None:
    """A host-scoped page never shows another host's line."""
    await logs.store(
        database.session, database.host_id, database.source_id, _corpus_lines(), now=CORPUS_INSTANT
    )
    await logs.store(
        database.session,
        database.other_host_id,
        database.other_source_id,
        [LogLineIn(ts=_corpus_instant(_corpus()[0]), level="info", message="other host line")],
    )
    await database.session.commit()

    mine, _ = await logs.search(database.session, host_id=database.host_id, limit=100)
    theirs, _ = await logs.search(database.session, host_id=database.other_host_id)

    assert len(mine) == 60
    assert all(item.host_id == database.host_id for item in mine)
    assert [item.message for item in theirs] == ["other host line"]


async def test_search_renders_the_source_id_when_the_source_row_is_gone(
    database: _Database,
) -> None:
    """Dropping a source leaves its stored lines readable, named by their source id."""
    await logs.store(
        database.session, database.host_id, database.source_id, _corpus_lines(), now=CORPUS_INSTANT
    )
    await database.session.execute(sa.delete(LogSource).where(LogSource.id == database.source_id))
    await database.session.commit()

    items, _ = await logs.search(database.session, q=SEARCH_PHRASE)

    assert len(items) == SEARCH_PHRASE_HITS
    assert {item.source for item in items} == {str(database.source_id)}


async def test_search_refuses_a_tampered_cursor(database: _Database) -> None:
    """A cursor this API did not issue is an invalid_cursor, not a database error."""
    with pytest.raises(AppError) as caught:
        await logs.search(database.session, cursor="bm90LWEtY3Vyc29y")

    assert caught.value.code is ErrorCode.invalid_cursor


# --------------------------------------------------------------------------- partitions


async def test_ensure_partition_twice_creates_one_partition_and_takes_midnight(
    database: _Database,
) -> None:
    """The helper is idempotent, and a line at 00:00:01 finds the partition it made."""
    tomorrow = date(2026, 5, 5)

    await logs.ensure_partition(database.session, tomorrow)
    await logs.ensure_partition(database.session, tomorrow)
    await database.session.commit()

    assert await _partitions(database.session) == ["log_entries_20260504", "log_entries_20260505"]
    first_second = datetime(2026, 5, 5, 0, 0, 1, tzinfo=UTC)
    await logs.store(
        database.session,
        database.host_id,
        database.source_id,
        [LogLineIn(ts=first_second, level="info", message="just after midnight")],
    )
    await database.session.commit()

    assert await database.session.scalar(sa.select(LogEntry.ts)) == first_second


async def test_drop_expired_drops_only_the_days_before_the_window(
    database: _Database,
) -> None:
    """Whole day partitions go; the boundary day, configuration and stored lines stay put."""
    for day in (date(2026, 4, 30), date(2026, 5, 1), date(2026, 5, 2)):
        await database.session.execute(_ensure_partition_statement(day))
    await logs.store(
        database.session, database.host_id, database.source_id, _corpus_lines(), now=CORPUS_INSTANT
    )
    await database.session.commit()

    dropped = await logs.drop_expired(
        database.session, retention_days=2, now=datetime(2026, 5, 4, 12, tzinfo=UTC)
    )
    await database.session.commit()

    # 2026-05-04 minus 2 days is 2026-05-02: the 30th and the 1st go, the 2nd stays.
    assert dropped == 2
    assert await _partitions(database.session) == ["log_entries_20260502", "log_entries_20260504"]
    assert await _rows(database.session) == 60
    assert (
        int(await database.session.scalar(sa.select(sa.func.count()).select_from(Host)) or 0) == 2
    )
    assert (
        int(await database.session.scalar(sa.select(sa.func.count()).select_from(LogSource)) or 0)
        == 2
    )


async def test_drop_expired_refuses_a_stray_table_and_drops_nothing(
    database: _Database,
) -> None:
    """A default partition under log_entries is named something retention must not touch."""
    await database.session.execute(
        sa.text("CREATE TABLE log_entries_stray PARTITION OF log_entries DEFAULT")
    )
    await database.session.commit()

    with pytest.raises(AppError) as caught:
        await logs.drop_expired(
            database.session, retention_days=1, now=datetime(2026, 5, 4, 12, tzinfo=UTC)
        )
    await database.session.rollback()

    assert caught.value.code is ErrorCode.validation_error
    assert await _partitions(database.session) == ["log_entries_20260504", "log_entries_stray"]


async def test_drop_expired_keeps_today_and_yesterday_under_the_default_window(
    database: _Database,
) -> None:
    """At the configured 14-day default nothing inside the window is dropped."""
    today = datetime(2026, 5, 4, 12, tzinfo=UTC)
    for day in (date(2026, 4, 19), date(2026, 4, 20), date(2026, 5, 3)):
        await database.session.execute(_ensure_partition_statement(day))
    await database.session.commit()

    dropped = await logs.drop_expired(database.session, retention_days=14, now=today)
    await database.session.commit()

    assert dropped == 1
    assert await _partitions(database.session) == [
        "log_entries_20260420",
        "log_entries_20260503",
        "log_entries_20260504",
    ]


async def test_ensure_partition_lands_in_the_parent_schema_under_a_leading_empty_schema(
    database: _Database,
) -> None:
    """A search path led by an empty schema still creates and drops in the parent's schema."""
    leading = f"logs_lead_{uuid.uuid4().hex[:12]}"
    planned_day = date(2026, 4, 1)
    async with database.engine.begin() as connection:
        await connection.execute(sa.text(f'CREATE SCHEMA "{leading}"'))
    try:
        # The empty schema leads the path and the fixture schema, which holds the parent,
        # follows it. A statement that resolved the parent or its children by
        # current_schema() would therefore land in `leading`, while one that resolves the
        # parent by name through the path reaches the fixture schema.
        await database.session.execute(
            sa.text("SELECT set_config('search_path', :path, false)"),
            {"path": f'"{leading}", "{database.schema_name}"'},
        )
        # The divergence is in effect only if the server resolved the path in this order.
        assert await database.session.scalar(sa.text("SELECT current_schemas(false)")) == [
            leading,
            database.schema_name,
        ]
        await logs.ensure_partition(database.session, planned_day)

        # The catalog, not either enumeration, is the witness: every child of the parent
        # is reported with the schema its own namespace names.
        children = (
            await database.session.execute(
                sa.text(
                    "SELECT child_ns.nspname, child.relname "
                    "FROM pg_inherits "
                    "JOIN pg_class AS parent ON parent.oid = pg_inherits.inhparent "
                    "JOIN pg_class AS child ON child.oid = pg_inherits.inhrelid "
                    "JOIN pg_namespace AS child_ns ON child_ns.oid = child.relnamespace "
                    "WHERE parent.oid = to_regclass('log_entries') "
                    "ORDER BY child_ns.nspname, child.relname"
                )
            )
        ).all()
        planned_name = await database.session.scalar(
            sa.text("SELECT log_partition_name(:day)").bindparams(
                sa.bindparam("day", value=planned_day, type_=sa.Date)
            )
        )
        leading_tables = await database.session.scalar(
            sa.text("SELECT count(*) FROM pg_tables WHERE schemaname::text = :schema"),
            {"schema": leading},
        )

        assert planned_name == "log_entries_20260401"
        assert [(row[0], row[1]) for row in children] == [
            (database.schema_name, planned_name),
            (database.schema_name, "log_entries_20260504"),
        ]
        assert leading_tables == 0
        assert await logs._partition_names(database.session) == [
            planned_name,
            "log_entries_20260504",
        ]

        # Retention drops the unqualified `log_entries_20260401`, which resolves through
        # the same search path to the parent's schema; the corpus day stays.
        dropped = await logs.drop_expired(
            database.session, retention_days=2, now=datetime(2026, 5, 4, 12, tzinfo=UTC)
        )

        assert dropped == 1
        assert await logs._partition_names(database.session) == ["log_entries_20260504"]
        await database.session.commit()
    finally:
        # The transaction is ended before the schema is dropped: a partition that landed in
        # `leading` is a table this session created, and a DROP SCHEMA from another
        # connection would wait on that transaction's lock for as long as it stayed open.
        # Rolling back an already committed session is a no-op, so a passing test loses
        # nothing and a failing one releases its locks instead of hanging.
        await database.session.rollback()
        async with database.engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{leading}" CASCADE'))
