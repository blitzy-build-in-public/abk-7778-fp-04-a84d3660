"""Unit tests for the log store in ``app.services.logs``.

The module has two halves and this suite pins both without a database, a socket or
a real sleep:

* **The heuristic and the value shaping** — ``parse_level`` over every documented
  line shape (JSON, ``<N>`` syslog priority, a leading level word, a bracketed
  tag, a level after the leading timestamp, and the corpus shape ``<ts> <LEVEL>
  <source> evt=<NNNN> <message>``) with the ``info`` fallback for anything else;
  ``_storable_level`` folding ``fatal`` to the spelling the column's check
  constraint allows; ``_prepare_message`` truncating at a character boundary with
  the marker inside the 64 KiB cap and replacing a lone surrogate;
  ``_message_timestamp`` reading a line's own leading RFC 3339 instant.
* **The I/O boundaries** — ``store`` issuing exactly one bulk insert for the whole
  batch with ``ts_search`` absent from what it sends, refusing a source that
  belongs to another host or is disabled, and turning a missing partition into
  ``storage_unavailable``; ``search`` binding the search term as a parameter,
  clamping the page, paging on ``(ts, id)`` and answering an empty page for a
  query that matched nothing; ``drop_expired`` dropping only validated
  ``log_entries_YYYYMMDD`` partitions older than the window and refusing anything
  else; the tail fan-out, its commit-deferred delivery through real SQLAlchemy
  session events (nothing on rollback, nothing on a savepoint release until the
  outer commit, both batches in order on one commit), its bounded queue, its drop
  accounting, its 200-line / 500 ms batching with an injected clock and sleeper,
  and its end frame; and the partition-gap signal ``partition_health`` reports and
  the next successful insert clears.

The autouse fixture clears the module's subscriber registry and the recorded
partition gap so nothing can leak between tests. :func:`_settings` builds the
configuration ``drop_expired`` reads its default retention window from, the same
way the other unit suites do.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.db.models import Host, LogLevel
from app.schemas.common import AppError, ErrorCode
from app.schemas.logs import LogEntryRead, LogLineIn
from app.services import logs
from app.settings import Settings

NOW = datetime(2026, 5, 4, 10, 0, tzinfo=UTC)
HOST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7F"
OTHER_HOST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7G"
SOURCE_ID = 7

CORPUS_LINE = (
    "2026-05-04T10:00:42Z WARN app evt=0022 payment-gateway timeout after 5000ms attempt=1 retrying"
)
NGINX_LINE = '192.0.2.1 - - [04/May/2026] "GET / HTTP/1.1" 200 12'


@pytest.fixture(autouse=True)
def _clean_module_state() -> Iterator[None]:
    """Start every test with no tail subscribers registered and no recorded partition gap."""
    logs._tail_subscribers.clear()
    logs._last_partition_gap = None
    yield
    logs._tail_subscribers.clear()
    logs._last_partition_gap = None


def _settings(**overrides: object) -> Settings:
    """Return a validated configuration carrying this suite's fixed store values."""
    payload: dict[str, object] = {
        "jwt_secret": "unit-jwt" + "-secret" * 5,
        "agent_token_pepper": "unit-pepper" + "-pepper" * 3,
        "database_url": "postgresql+asyncpg://fleetview@127.0.0.1:5432/fleetview",
        "influx_url": "http://127.0.0.1:8086",
        "influx_token": "unit-influx-token",
        "influx_org": "fleetview",
    }
    payload.update(overrides)
    return Settings(**payload)


def _entry(index: int, *, level: str = "info") -> LogEntryRead:
    """Return a stored entry distinguishable by ``index``."""
    return LogEntryRead(
        id=index,
        ts=NOW + timedelta(seconds=index),
        host_id=HOST_ID,
        source="app",
        level=level,
        message=f"line {index}",
    )


def _line(message: str, *, level: str | None = None, ts: datetime | None = NOW) -> LogLineIn:
    """Return an agent-shipped log line with the given message and level."""
    return LogLineIn(ts=ts, level=level or "info", message=message)


class _FakeResult:
    """The slice of ``sqlalchemy.Result`` the service reads."""

    def __init__(
        self,
        *,
        scalar_values: list[int] | None = None,
        rows: list[Any] | None = None,
    ) -> None:
        self._scalar_values = scalar_values or []
        self._rows = rows or []

    def scalars(self) -> _FakeResult:
        return self

    def all(self) -> list[Any]:
        return self._scalar_values if self._scalar_values else self._rows

    def first(self) -> Any | None:
        return self._rows[0] if self._rows else None


class _FakeSession:
    """A session double that records what ``store`` executed.

    ``execute(statement, parameters)`` with parameters is the bulk insert; without
    them it is the source lookup, whose single row the test decides. ``sync_session``
    is a real unbound :class:`~sqlalchemy.orm.Session`, so the post-commit fan-out
    runs on the genuine SQLAlchemy events rather than an imitation of them.
    """

    def __init__(
        self,
        *,
        source_row: Any | None = None,
        error: Exception | None = None,
        identifiers: list[int] | None = None,
    ) -> None:
        self.source_row = source_row
        self.error = error
        self.identifiers = identifiers
        self.sync_session = Session()
        self.inserts: list[list[dict[str, Any]]] = []
        self.selects: list[Any] = []

    async def execute(self, statement: Any, parameters: Any = None) -> _FakeResult:
        if parameters is not None:
            batch = list(parameters)
            self.inserts.append(batch)
            if self.error is not None:
                raise self.error
            assigned = self.identifiers or list(range(1, len(batch) + 1))
            return _FakeResult(scalar_values=list(assigned))
        self.selects.append(statement)
        return _FakeResult(rows=[self.source_row] if self.source_row is not None else [])


class _FakePartitionSession:
    """A session double that answers the child-partition query and records every drop."""

    def __init__(self, names: list[str]) -> None:
        self.names = names
        self.drops: list[str] = []
        self.statements: list[Any] = []

    async def execute(self, statement: Any, parameters: Any = None) -> _FakeResult:
        sql = str(statement)
        self.statements.append(statement)
        if sql.startswith("SELECT child.relname"):
            return _FakeResult(scalar_values=list(self.names))
        self.drops.append(sql)
        return _FakeResult()


class _RecordingSession:
    """A session double that records the statement it was handed and nothing else."""

    def __init__(self) -> None:
        self.statements: list[Any] = []

    async def execute(self, statement: Any, parameters: Any = None) -> _FakeResult:
        self.statements.append(statement)
        return _FakeResult()


class _FakeSearchSession:
    """A session double that records the statement ``search`` built and returns fixed rows."""

    def __init__(self, rows: list[Any] | None = None) -> None:
        self.rows = rows or []
        self.statements: list[Any] = []

    async def execute(self, statement: Any, parameters: Any = None) -> _FakeResult:
        self.statements.append(statement)
        return _FakeResult(rows=list(self.rows))


class _FakeSourceSession:
    """A session double for ``log_sources_for_host``."""

    def __init__(self, rows: list[Any]) -> None:
        self.rows = rows

    async def execute(self, statement: Any, parameters: Any = None) -> _FakeResult:
        return _FakeResult(rows=list(self.rows))


# --------------------------------------------------------------------------- parse_level


@pytest.mark.parametrize(
    ("line", "expected"),
    [
        # A level after the leading RFC 3339 instant.
        ("2026-05-04T10:15:30Z ERROR payment-gateway timeout", "error"),
        # The seeded corpus shape: <ts> <LEVEL> <source> evt=<NNNN> <message>.
        (
            "2026-05-04T10:00:00Z INFO app evt=0001 fleetview-agent started version=1.0.0",
            "info",
        ),
        (CORPUS_LINE, "warn"),
        ("2026-05-04T10:15:30Z ERROR app evt=0021 upstream refused", "error"),
        ("2026-05-04 10:15:30,123 ERROR module: boom", "error"),
        # A JSON log object.
        ('{"level":"warn","msg":"x"}', "warn"),
        ('{"severity":"CRITICAL","msg":"x"}', "error"),
        ('{"lvl":"DEBUG","msg":"x"}', "debug"),
        ('{"level":50,"msg":"x"}', "fatal"),
        ('{"level":30,"msg":"x"}', "warn"),
        ('{"level":5,"msg":"x"}', "info"),
        ('{"msg":"no level key here"}', "info"),
        ('{"level":"bogus","severity":"err"}', "error"),
        ("[1, 2, 3]", "info"),
        ("{not json at all", "info"),
        # A syslog priority, and a syslog line with the level behind prog[pid]:.
        ("<3>May  4 10:15:30 host app: x", "error"),
        ("<0>kernel panic", "fatal"),
        ("<4>warning: disk almost full", "warn"),
        ("<7>debug trace", "debug"),
        ("May  4 10:15:30 host prog[1]: ERROR failed to connect", "error"),
        ("May  4 10:15:30 host prog[1]: something happened", "info"),
        # A leading level word, and words that only look like one.
        ("ERROR: could not connect to server", "error"),
        ("FATAL:  database absent", "fatal"),
        ("WARNING disk almost full", "warn"),
        ("trace_id=abc started", "info"),
        ("error_count=3 at start", "info"),
        ("debugging tool started", "info"),
        # A bracketed tag.
        ("[debug] x", "debug"),
        ("[WARN] disk almost full", "warn"),
        ("2026-05-04T10:15:30Z [error] upstream refused", "error"),
        # A line with no level at all.
        (NGINX_LINE, "info"),
        ("", "info"),
        ("   ", "info"),
        ("plain text with no timestamp and no level", "info"),
    ],
)
def test_parse_level_reads_the_documented_shapes(line: str, expected: str) -> None:
    """Every documented heuristic resolves to the level it names, and nothing raises."""
    assert logs.parse_level(line) == expected


@pytest.mark.parametrize(
    ("declared", "expected"),
    [
        ("warn", "warn"),
        ("WARNING", "warn"),
        ("critical", "error"),
        ("crit", "error"),
        ("err", "error"),
        ("FATAL", "fatal"),
        ("Debug", "debug"),
        ("notice", "info"),
        ("trace", "debug"),
    ],
)
def test_parse_level_normalises_the_declared_level(declared: str, expected: str) -> None:
    """A level the agent shipped beside the line wins over the line's own text."""
    assert logs.parse_level("2026-05-04T10:15:30Z INFO app: x", declared) == expected


def test_parse_level_falls_through_an_unusable_declared_level() -> None:
    """A declared value that names no level leaves the decision to the line itself."""
    assert logs.parse_level("2026-05-04T10:15:30Z ERROR app: x", "nonsense") == "error"
    assert logs.parse_level("2026-05-04T10:15:30Z ERROR app: x", "") == "error"
    assert logs.parse_level(NGINX_LINE, "nonsense") == "info"


def test_parse_level_is_linear_on_a_pathological_line() -> None:
    """Anchored, bounded patterns mean a 64 KiB line of near-matches still parses fast.

    Both parses cost well under a millisecond, so the ten-second budget is scheduling
    headroom rather than the expected cost: only a scan that stopped being linear over
    this input can reach it, and the monotonic clock keeps a wall-clock step out of it.
    """
    hostile = "[" * 40_000 + " " + "a-" * 20_000
    started = time.monotonic()
    assert logs.parse_level(hostile) == "info"
    assert logs.parse_level("2026-05-04T10:15:30Z " + "x" * 40_000) == "info"
    assert time.monotonic() - started < 10.0


def test_levels_and_message_cap_are_the_exported_constants() -> None:
    """The module's documented vocabulary and message cap are the values the API expects."""
    assert logs.LEVELS == ("debug", "info", "warn", "error", "fatal")
    assert logs.MAX_MESSAGE_BYTES == 65_536


def test_storable_level_folds_fatal_into_the_column_vocabulary() -> None:
    """``fatal`` cannot be stored, so it lands as ``error``; the rest pass through."""
    assert logs._storable_level("fatal") == "error"
    for level in ("debug", "info", "warn", "error"):
        assert logs._storable_level(level) == level


def test_stored_level_vocabulary_is_derived_from_the_log_level_enum() -> None:
    """The stored levels are ``LogLevel``'s members, not a second hand-written copy.

    ``ck_log_entries_level_allowed`` mirrors that enum, so deriving the set keeps the
    store and the column in step: a level added to one and not the other would
    otherwise silently fold into ``error`` on the ingest path.
    """
    assert frozenset(member.value for member in LogLevel) == logs._STORED_LEVELS


def test_search_level_resolves_synonyms_without_widening() -> None:
    """A synonym names its level; a value the column cannot hold matches nothing."""
    assert logs._search_level("CRITICAL") == "error"
    assert logs._search_level("Warn") == "warn"
    assert logs._search_level("fatal") == "fatal"
    assert logs._search_level("bogus") == "bogus"


# --------------------------------------------------------------------------- message shaping


def test_prepare_message_truncates_a_hundred_kilobyte_line_with_the_marker() -> None:
    """A message past the cap is cut inside it with the marker appended."""
    message = "x" * 100_000
    stored, size = logs._prepare_message(message)
    assert stored.endswith("…[truncated]")
    assert size == len(stored.encode("utf-8"))
    assert size == logs.MAX_MESSAGE_BYTES


def test_prepare_message_cuts_at_a_character_boundary() -> None:
    """A multi-byte message is cut so the stored bytes stay valid UTF-8 and inside the cap."""
    stored, size = logs._prepare_message("é" * 40_000)
    assert stored.endswith("…[truncated]")
    assert size == len(stored.encode("utf-8"))
    assert size <= logs.MAX_MESSAGE_BYTES
    assert "é" * 10 in stored


def test_prepare_message_replaces_a_lone_surrogate() -> None:
    """A surrogate cannot be encoded, so it is replaced instead of failing the insert."""
    stored, size = logs._prepare_message("before \ud800 after")
    assert stored == "before ? after"
    assert size == len(stored.encode("utf-8"))


def test_prepare_message_leaves_a_short_line_untouched() -> None:
    """A line inside the cap is stored whole, with its byte length recorded."""
    stored, size = logs._prepare_message("fleetview-agent started")
    assert stored == "fleetview-agent started"
    assert size == 23


# --------------------------------------------------------------------------- timestamps


def test_message_timestamp_reads_a_leading_rfc3339_instant() -> None:
    """A line that opens with an instant gives the row its day, zone and all."""
    assert logs._message_timestamp(CORPUS_LINE) == datetime(2026, 5, 4, 10, 0, 42, tzinfo=UTC)
    assert logs._message_timestamp("2026-05-04T10:00:42+02:00 ERROR x") == datetime(
        2026, 5, 4, 8, 0, 42, tzinfo=UTC
    )


@pytest.mark.parametrize(
    "message",
    [
        NGINX_LINE,
        "2026-05-04 10:00:42 ERROR no zone, so no instant",
        "plain text",
        "2026-13-40T99:99:99Z out of range",
        "",
    ],
)
def test_message_timestamp_ignores_a_line_without_a_usable_instant(message: str) -> None:
    """No leading zoned RFC 3339 token means no instant, never a guessed one."""
    assert logs._message_timestamp(message) is None


def test_line_timestamp_prefers_the_payload_then_the_message_then_the_fallback() -> None:
    """The row's instant comes from the line's own ts, then its message, then ``now``."""
    explicit = datetime(2026, 5, 4, 9, 0, tzinfo=UTC)
    assert logs._line_timestamp(_line("x", ts=explicit), NOW) == explicit

    without_ts = LogLineIn.model_construct(ts=None, level="info", message=CORPUS_LINE)
    assert logs._line_timestamp(without_ts, NOW) == datetime(2026, 5, 4, 10, 0, 42, tzinfo=UTC)

    bare = LogLineIn.model_construct(ts=None, level="info", message="just text")
    assert logs._line_timestamp(bare, NOW) == NOW


def test_line_timestamp_refuses_a_naive_line_timestamp() -> None:
    """A naive ts would land in the wrong partition, so it is refused."""
    naive = LogLineIn.model_construct(ts=datetime(2026, 5, 4, 10, 0), level="info", message="x")
    with pytest.raises(AppError) as caught:
        logs._line_timestamp(naive, NOW)
    assert caught.value.code is ErrorCode.validation_error


# --------------------------------------------------------------------------- store

SOURCE_ROW = SimpleNamespace(name="app", enabled=True)
DISABLED_SOURCE_ROW = SimpleNamespace(name="app", enabled=False)


async def test_store_writes_one_bulk_statement_for_the_whole_batch() -> None:
    """500 lines cost one insert, and the row the service sends never carries ts_search."""
    session = _FakeSession(source_row=SOURCE_ROW)
    lines = [_line(f"line {index}") for index in range(500)]

    stored = await logs.store(session, HOST_ID, SOURCE_ID, lines, now=NOW)

    assert stored == 500
    assert len(session.inserts) == 1
    assert len(session.inserts[0]) == 500
    row = session.inserts[0][0]
    assert set(row) == {"ts", "host_id", "source_id", "level", "message", "message_size"}
    assert "ts_search" not in row
    assert row["host_id"] == HOST_ID
    assert row["source_id"] == SOURCE_ID
    assert row["ts"] == NOW
    assert row["level"] == "info"
    assert row["message"] == "line 0"
    assert row["message_size"] == 6


async def test_store_accepts_a_host_row_and_resolves_the_source_by_host() -> None:
    """A flushed ``Host`` row resolves to the same source the id string does."""
    session = _FakeSession(source_row=SOURCE_ROW)
    host = Host(id=HOST_ID, name="web-1")

    stored = await logs.store(session, host, SOURCE_ID, [_line("x")], now=NOW)

    assert stored == 1
    assert session.inserts[0][0]["host_id"] == HOST_ID


@pytest.mark.parametrize("row", [None, DISABLED_SOURCE_ROW])
async def test_store_refuses_an_unknown_or_disabled_source(row: Any) -> None:
    """A source of another host, or one an administrator disabled, writes nothing."""
    session = _FakeSession(source_row=row)

    with pytest.raises(AppError) as caught:
        await logs.store(session, HOST_ID, SOURCE_ID, [_line("x")], now=NOW)

    assert caught.value.code is ErrorCode.not_found
    assert caught.value.status_code == 404
    assert caught.value.message == "log source not found"
    assert session.inserts == []


async def test_store_writes_nothing_for_an_empty_batch() -> None:
    """An empty batch still resolves the source and returns zero."""
    session = _FakeSession(source_row=SOURCE_ROW)

    assert await logs.store(session, HOST_ID, SOURCE_ID, [], now=NOW) == 0
    assert session.inserts == []
    assert len(session.selects) == 1


async def test_store_stores_a_fatal_line_as_error() -> None:
    """``parse_level`` reports fatal, and the column's vocabulary folds it to error."""
    session = _FakeSession(source_row=SOURCE_ROW)

    await logs.store(
        session,
        HOST_ID,
        SOURCE_ID,
        [_line("x", level="critical"), _line("y", level="FATAL"), _line("z", level="warn")],
        now=NOW,
    )

    assert [row["level"] for row in session.inserts[0]] == ["error", "error", "warn"]


async def test_store_truncates_a_long_message_and_records_the_stored_size() -> None:
    """A line at the character cap in multi-byte text still fits the byte cap."""
    session = _FakeSession(source_row=SOURCE_ROW)

    await logs.store(session, HOST_ID, SOURCE_ID, [_line("é" * 65_536)], now=NOW)

    row = session.inserts[0][0]
    assert row["message"].endswith("…[truncated]")
    assert row["message_size"] == len(row["message"].encode("utf-8"))
    assert row["message_size"] == logs.MAX_MESSAGE_BYTES


async def test_store_truncates_a_line_over_the_byte_cap_before_it_reaches_the_column() -> None:
    """A 100 KB message that bypassed the wire schema is cut here, marker included."""
    session = _FakeSession(source_row=SOURCE_ROW)
    oversized = LogLineIn.model_construct(ts=NOW, level="info", message="y" * 100_000)

    await logs.store(session, HOST_ID, SOURCE_ID, [oversized], now=NOW)

    row = session.inserts[0][0]
    assert row["message"].endswith("…[truncated]")
    assert row["message_size"] == len(row["message"].encode("utf-8"))
    assert row["message_size"] == logs.MAX_MESSAGE_BYTES


def _drained(queue: logs._SubscriberQueue) -> list[LogEntryRead]:
    """Return every line currently queued for a tail subscriber and leave the queue empty."""
    lines: list[LogEntryRead] = []
    while not queue.empty():
        item = queue.get_nowait()
        if isinstance(item, LogEntryRead):
            lines.append(item)
    return lines


async def test_store_hands_the_stored_lines_to_tail_subscribers() -> None:
    """A subscriber receives the rows on the caller's commit, with the insert's identifiers."""
    queue = logs._subscribe(HOST_ID, SOURCE_ID)
    session = _FakeSession(source_row=SOURCE_ROW)
    session.sync_session.begin()

    stored = await logs.store(
        session, HOST_ID, SOURCE_ID, [_line("first"), _line("second")], now=NOW
    )

    assert stored == 2
    assert _drained(queue) == []

    session.sync_session.commit()

    received = _drained(queue)
    assert [item.message for item in received] == ["first", "second"]
    assert [item.id for item in received] == [1, 2]
    assert all(item.source == "app" for item in received)
    assert all(item.host_id == HOST_ID for item in received)


async def test_store_broadcasts_nothing_when_the_caller_rolls_back() -> None:
    """A rolled-back batch never reaches a live tail reader."""
    queue = logs._subscribe(HOST_ID, SOURCE_ID)
    session = _FakeSession(source_row=SOURCE_ROW)
    session.sync_session.begin()

    await logs.store(session, HOST_ID, SOURCE_ID, [_line("undone")], now=NOW)
    session.sync_session.rollback()

    assert _drained(queue) == []


async def test_store_broadcasts_nothing_when_the_session_closes_without_committing() -> None:
    """A session closed before its transaction commits delivers nothing."""
    queue = logs._subscribe(HOST_ID, SOURCE_ID)
    session = _FakeSession(source_row=SOURCE_ROW)
    session.sync_session.begin()

    await logs.store(session, HOST_ID, SOURCE_ID, [_line("undone")], now=NOW)
    session.sync_session.close()

    assert _drained(queue) == []


async def test_store_holds_a_savepoint_batch_until_the_outer_transaction_commits() -> None:
    """Releasing a savepoint is not the commit: the outer commit is what delivers."""
    queue = logs._subscribe(HOST_ID, SOURCE_ID)
    session = _FakeSession(source_row=SOURCE_ROW)
    session.sync_session.begin()
    savepoint = session.sync_session.begin_nested()

    await logs.store(session, HOST_ID, SOURCE_ID, [_line("nested")], now=NOW)
    savepoint.commit()

    assert _drained(queue) == []

    session.sync_session.commit()

    assert [item.message for item in _drained(queue)] == ["nested"]


async def test_store_drops_a_batch_whose_savepoint_rolled_back() -> None:
    """Rolling back a savepoint undoes its batch, so the outer commit delivers nothing."""
    queue = logs._subscribe(HOST_ID, SOURCE_ID)
    session = _FakeSession(source_row=SOURCE_ROW)
    session.sync_session.begin()
    savepoint = session.sync_session.begin_nested()

    await logs.store(session, HOST_ID, SOURCE_ID, [_line("undone")], now=NOW)
    savepoint.rollback()
    session.sync_session.commit()

    assert _drained(queue) == []


async def test_a_rolled_back_savepoint_drops_only_the_batch_written_inside_it() -> None:
    """A batch the outer transaction still holds is delivered when that transaction commits."""
    queue = logs._subscribe(HOST_ID, SOURCE_ID)
    session = _FakeSession(source_row=SOURCE_ROW)
    session.sync_session.begin()

    await logs.store(session, HOST_ID, SOURCE_ID, [_line("kept")], now=NOW)
    savepoint = session.sync_session.begin_nested()
    await logs.store(session, HOST_ID, SOURCE_ID, [_line("undone")], now=NOW)
    savepoint.rollback()
    session.sync_session.commit()

    assert [item.message for item in _drained(queue)] == ["kept"]


async def test_two_store_calls_in_one_transaction_broadcast_both_batches_in_order() -> None:
    """One commit delivers every batch queued in the transaction, in the order stored."""
    queue = logs._subscribe(HOST_ID, SOURCE_ID)
    session = _FakeSession(source_row=SOURCE_ROW)
    session.sync_session.begin()

    await logs.store(session, HOST_ID, SOURCE_ID, [_line("first-a"), _line("first-b")], now=NOW)
    await logs.store(session, HOST_ID, SOURCE_ID, [_line("second-a")], now=NOW)
    assert _drained(queue) == []

    session.sync_session.commit()

    assert [item.message for item in _drained(queue)] == ["first-a", "first-b", "second-a"]
    assert _drained(queue) == []


async def test_store_warns_when_the_database_returns_fewer_identifiers(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A short identifier list is logged rather than silently shortening the tail batch."""
    session = _FakeSession(source_row=SOURCE_ROW, identifiers=[1])

    with caplog.at_level(logging.WARNING):
        stored = await logs.store(session, HOST_ID, SOURCE_ID, [_line("a"), _line("b")], now=NOW)

    assert stored == 2
    assert "received 1 identifiers" in caplog.text


async def test_store_raises_storage_unavailable_when_no_partition_exists(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A missing partition is loud and visible in /system/health, never a silent loss."""
    error = IntegrityError(
        "INSERT INTO log_entries", {}, Exception('no partition of relation "log_entries" found')
    )
    session = _FakeSession(source_row=SOURCE_ROW, error=error)

    with caplog.at_level(logging.ERROR), pytest.raises(AppError) as caught:
        await logs.store(session, HOST_ID, SOURCE_ID, [_line("x")], now=NOW)

    assert caught.value.code is ErrorCode.storage_unavailable
    assert caught.value.status_code == 503
    assert caught.value.message == "log partition missing"
    assert "no partition" in caplog.text


async def test_store_reraises_an_integrity_error_it_does_not_own() -> None:
    """A constraint violation is a defect to surface, not a storage outage to mask."""
    error = IntegrityError(
        "INSERT INTO log_entries", {}, Exception('violates check constraint "ck_log_entries_level"')
    )
    session = _FakeSession(source_row=SOURCE_ROW, error=error)

    with pytest.raises(IntegrityError):
        await logs.store(session, HOST_ID, SOURCE_ID, [_line("x")], now=NOW)


async def test_store_never_repeats_a_line_into_the_application_log(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A line may hold a credential, so the service logs counts and identifiers only."""
    session = _FakeSession(source_row=SOURCE_ROW)

    with caplog.at_level(logging.DEBUG):
        await logs.store(
            session, HOST_ID, SOURCE_ID, [_line("password=hunter2 token=abc123")], now=NOW
        )

    assert "hunter2" not in caplog.text
    assert "abc123" not in caplog.text
    assert "stored 1 log lines" in caplog.text


def test_host_identifier_refuses_an_empty_value() -> None:
    """A host with no identifier is a programmer error, not a row to write."""
    with pytest.raises(AppError) as caught:
        logs._host_identifier(SimpleNamespace(id="", name="web-1"))
    assert caught.value.code is ErrorCode.validation_error


# --------------------------------------------------------------------------- partition health


def test_partition_health_is_none_until_an_insert_finds_no_partition() -> None:
    """A store that has never hit a missing partition reports no gap."""
    assert logs.partition_health() is None


async def test_partition_health_names_the_gap_a_missing_partition_created(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The gap carries the host, source, UTC days, line count and detection instant."""
    monkeypatch.setattr(logs, "_utc_now", lambda: NOW)
    error = IntegrityError(
        "INSERT INTO log_entries", {}, Exception('no partition of relation "log_entries" found')
    )
    session = _FakeSession(source_row=SOURCE_ROW, error=error)
    lines = [
        _line("later day", ts=datetime(2026, 6, 2, 0, 0, 1, tzinfo=UTC)),
        _line("first day, late", ts=datetime(2026, 6, 1, 23, 59, 59, tzinfo=UTC)),
        _line("first day, early", ts=datetime(2026, 6, 1, 9, 0, tzinfo=UTC)),
    ]

    with pytest.raises(AppError) as caught:
        await logs.store(session, HOST_ID, SOURCE_ID, lines, now=NOW)

    assert caught.value.code is ErrorCode.storage_unavailable
    gap = logs.partition_health()
    assert gap is not None
    assert gap.host_id == HOST_ID
    assert gap.source_id == SOURCE_ID
    assert gap.days == (date(2026, 6, 1), date(2026, 6, 2))
    assert gap.lines == 3
    assert gap.detected_at == NOW
    assert gap.detected_at.utcoffset() == timedelta(0)


async def test_partition_health_is_cleared_by_the_next_successful_insert() -> None:
    """The next insert that lands clears the gap, so the signal answers "is it blocked now"."""
    missing = IntegrityError(
        "INSERT INTO log_entries", {}, Exception('no partition of relation "log_entries" found')
    )
    with pytest.raises(AppError):
        await logs.store(
            _FakeSession(source_row=SOURCE_ROW, error=missing),
            HOST_ID,
            SOURCE_ID,
            [_line("refused", ts=datetime(2026, 6, 1, 9, 0, tzinfo=UTC))],
            now=NOW,
        )
    assert logs.partition_health() is not None

    await logs.store(
        _FakeSession(source_row=SOURCE_ROW), HOST_ID, SOURCE_ID, [_line("stored")], now=NOW
    )

    assert logs.partition_health() is None


# --------------------------------------------------------------------------- search


def _row(**overrides: Any) -> Any:
    """Return one projected search row."""
    fields: dict[str, Any] = {
        "id": 9,
        "ts": NOW,
        "host_id": HOST_ID,
        "source_id": SOURCE_ID,
        "source_name": "app",
        "level": "error",
        "message": "payment-gateway timeout",
    }
    fields.update(overrides)
    return SimpleNamespace(**fields)


async def test_search_binds_the_term_orders_descending_and_clamps_the_page() -> None:
    """The search term is a bound parameter, the order is ts then id, the page is capped."""
    session = _FakeSearchSession([_row()])

    items, next_cursor = await logs.search(
        session, host_id=HOST_ID, q="payment-gateway", limit=1000
    )

    assert [item.message for item in items] == ["payment-gateway timeout"]
    assert items[0].source == "app"
    assert next_cursor is None
    statement = session.statements[0]
    sql = str(statement)
    assert "payment-gateway" not in sql
    assert "websearch_to_tsquery" in sql
    assert "ORDER BY log_entries.ts DESC, log_entries.id DESC" in sql
    params = statement.compile().params
    assert "payment-gateway" in params.values()
    assert logs._MAX_LIMIT in params.values()


async def test_search_skips_the_full_text_predicate_for_a_blank_query() -> None:
    """An empty or whitespace-only term lists recent lines instead of matching nothing."""
    for blank in (None, "", "   "):
        session = _FakeSearchSession([_row()])
        items, _ = await logs.search(session, q=blank)
        assert len(items) == 1
        assert "websearch_to_tsquery" not in str(session.statements[0])


async def test_search_returns_an_empty_page_when_nothing_matched() -> None:
    """A query with no match is a 200 with an empty page, never an error (plan 0.4.8)."""
    session = _FakeSearchSession([])

    items, next_cursor = await logs.search(session, q="no-such-phrase")

    assert items == []
    assert next_cursor is None


async def test_search_filters_by_level_window_and_source() -> None:
    """Level, host, source and the half-open window narrow the page."""
    session = _FakeSearchSession([_row()])
    start = NOW - timedelta(hours=1)
    stop = NOW + timedelta(hours=1)

    await logs.search(
        session,
        host_id=HOST_ID,
        source_id=SOURCE_ID,
        level="CRITICAL",
        start=start,
        stop=stop,
    )

    statement = session.statements[0]
    sql = str(statement)
    assert "log_entries.host_id = " in sql
    assert "log_entries.source_id = " in sql
    assert "log_entries.level = " in sql
    assert "log_entries.ts >= " in sql
    assert "log_entries.ts < " in sql
    params = statement.compile().params
    assert "error" in params.values()
    assert start in params.values()
    assert stop in params.values()


async def test_search_pages_on_the_ts_and_id_row_comparison() -> None:
    """A full page returns a cursor whose predicate is the (ts, id) row comparison."""
    session = _FakeSearchSession([_row(id=3), _row(id=2), _row(id=1)])

    _, next_cursor = await logs.search(session, limit=3)

    assert next_cursor is not None
    session.statements.clear()
    following = _FakeSearchSession([_row(id=0, ts=NOW - timedelta(seconds=1))])
    items, next_next = await logs.search(following, limit=3, cursor=next_cursor)

    sql = str(following.statements[0])
    assert "(log_entries.ts, log_entries.id) < (" in sql
    assert [(item.id, item.ts) for item in items] == [(0, NOW - timedelta(seconds=1))]
    assert next_next is None


async def test_search_refuses_a_tampered_cursor() -> None:
    """A cursor this API did not issue is an invalid_cursor, not a 500."""
    session = _FakeSearchSession([_row()])

    with pytest.raises(AppError) as caught:
        await logs.search(session, cursor="not-a-cursor-this-api-issued")

    assert caught.value.code is ErrorCode.invalid_cursor
    assert session.statements == []


async def test_search_renders_the_source_id_when_the_source_row_is_gone() -> None:
    """The table has no foreign key, so a line whose source was deleted still renders."""
    session = _FakeSearchSession([_row(source_name=None)])

    items, _ = await logs.search(session)

    assert items[0].source == str(SOURCE_ID)


async def test_search_refuses_a_naive_window() -> None:
    """A naive window boundary would compare in the server's zone, so it is refused."""
    session = _FakeSearchSession([_row()])

    with pytest.raises(AppError) as caught:
        await logs.search(session, start=datetime(2026, 5, 4, 9, 0))

    assert caught.value.code is ErrorCode.validation_error


# --------------------------------------------------------------------------- partitions


async def test_ensure_partition_binds_the_day_and_accepts_a_datetime() -> None:
    """The helper is called through a bound parameter, with a datetime folded to its day."""
    session = _RecordingSession()

    await logs.ensure_partition(session, datetime(2026, 5, 5, 0, 0, 1, tzinfo=UTC))
    await logs.ensure_partition(session, date(2026, 5, 6))

    first, second = session.statements
    assert str(first).startswith("SELECT ensure_log_partition")
    assert first._bindparams["day"].value == date(2026, 5, 5)
    assert second._bindparams["day"].value == date(2026, 5, 6)


async def test_ensure_partition_refuses_a_value_that_is_not_a_day() -> None:
    """Anything but a date is a programmer error and never reaches the database."""
    session = _RecordingSession()

    with pytest.raises(AppError) as caught:
        await logs.ensure_partition(session, "2026-05-05")  # type: ignore[arg-type]

    assert caught.value.code is ErrorCode.validation_error
    assert session.statements == []


async def test_drop_expired_drops_only_the_partitions_older_than_the_window() -> None:
    """The boundary day survives; only the days before it are dropped."""
    session = _FakePartitionSession(
        [
            "log_entries_20260418",
            "log_entries_20260419",
            "log_entries_20260420",
            "log_entries_20260503",
            "log_entries_20260504",
        ]
    )

    dropped = await logs.drop_expired(session, retention_days=14, now=NOW)

    # NOW is 2026-05-04, so the cutoff is 2026-04-20: the 18th and 19th go, the
    # boundary day the 20th stays, and so do yesterday and today.
    assert dropped == 2
    assert session.drops == [
        'DROP TABLE IF EXISTS "log_entries_20260418"',
        'DROP TABLE IF EXISTS "log_entries_20260419"',
    ]


async def test_drop_expired_defaults_to_the_configured_retention_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no argument the window is ``settings.log_retention_days``."""
    monkeypatch.setattr(logs, "get_settings", lambda: _settings(log_retention_days=7))
    session = _FakePartitionSession(["log_entries_20260426", "log_entries_20260427"])

    dropped = await logs.drop_expired(session, now=NOW)

    assert dropped == 1
    assert session.drops == ['DROP TABLE IF EXISTS "log_entries_20260426"']


async def test_drop_expired_refuses_a_child_whose_name_is_not_a_day_partition() -> None:
    """A stray table under log_entries is refused rather than dropped."""
    session = _FakePartitionSession(["log_entries_stray_rows"])

    with pytest.raises(AppError) as caught:
        await logs.drop_expired(session, retention_days=1, now=NOW)

    assert caught.value.code is ErrorCode.validation_error
    assert "log_entries_<8 digits>" in caught.value.message
    assert session.drops == []


async def test_drop_expired_refuses_a_partition_name_that_is_not_a_date() -> None:
    """A name matching the pattern but naming no calendar day is refused too."""
    session = _FakePartitionSession(["log_entries_20261340"])

    with pytest.raises(AppError) as caught:
        await logs.drop_expired(session, retention_days=1, now=NOW)

    assert caught.value.code is ErrorCode.validation_error
    assert session.drops == []


async def test_drop_expired_refuses_a_negative_window() -> None:
    """A negative window would mean "drop everything", which is never what was meant."""
    session = _FakePartitionSession(["log_entries_20260504"])

    with pytest.raises(AppError) as caught:
        await logs.drop_expired(session, retention_days=-1, now=NOW)

    assert caught.value.code is ErrorCode.validation_error
    assert session.drops == []


async def test_drop_expired_keeps_a_future_partition(tmp_path: Any) -> None:
    """A partition the maintenance worker created ahead of midnight is never dropped."""
    session = _FakePartitionSession(["log_entries_20260504", "log_entries_20260505"])

    dropped = await logs.drop_expired(session, retention_days=0, now=NOW)

    assert dropped == 0
    assert session.drops == []


# --------------------------------------------------------------------------- UI read helper


async def test_log_sources_for_host_projects_the_configured_sources() -> None:
    """The helper renders each source and fills the size the agent reported, when it has one."""
    rows = [
        SimpleNamespace(
            id=1,
            name="app",
            path="/var/log/fleetview/app.log",
            allowed_root="/var/log",
            enabled=True,
        ),
        SimpleNamespace(
            id=2,
            name="access",
            path="/var/log/fleetview/access.log",
            allowed_root="/var/log",
            enabled=False,
        ),
    ]
    session = _FakeSourceSession(rows)

    sources = await logs.log_sources_for_host(session, HOST_ID, sizes={1: 48_213})

    assert [(source.id, source.name, source.enabled) for source in sources] == [
        (1, "app", True),
        (2, "access", False),
    ]
    assert [source.last_seen_size for source in sources] == [48_213, None]
    assert sources[0].allowed_root == "/var/log"


# --------------------------------------------------------------------------- tail fan-out


def _flapping_clock() -> tuple[Any, Any, list[float]]:
    """Return a clock, a sleeper that advances it, and the list of waits performed."""
    current = [NOW]

    def now() -> datetime:
        return current[0]

    async def sleep(seconds: float) -> None:
        waited.append(seconds)
        current[0] += timedelta(seconds=seconds)

    waited: list[float] = []
    return now, sleep, waited


async def test_tail_frames_batches_the_lines_that_arrive_inside_one_window() -> None:
    """Lines stored after the stream opened arrive in one frame inside the 500 ms window."""
    now, sleep, waited = _flapping_clock()
    stream = logs.tail_frames(HOST_ID, SOURCE_ID, batch_ms=500, now=now, sleep=sleep)
    pending = asyncio.create_task(anext(stream))
    await asyncio.sleep(0)
    assert logs.subscriber_count(HOST_ID, SOURCE_ID) == 1

    logs._broadcast(HOST_ID, SOURCE_ID, [_entry(1), _entry(2), _entry(3)])
    frame = await pending

    assert frame.type == "log"
    assert [item.id for item in frame.lines] == [1, 2, 3]
    assert frame.dropped is None
    assert waited == [0.5]
    await stream.aclose()
    assert logs.subscriber_count(HOST_ID, SOURCE_ID) == 0


async def test_tail_frames_with_a_zero_window_sends_at_once_on_the_default_clock() -> None:
    """``batch_ms=0`` closes the window immediately, through the real clock and sleeper."""
    stream = logs.tail_frames(HOST_ID, SOURCE_ID, batch_ms=0)
    pending = asyncio.create_task(anext(stream))
    await asyncio.sleep(0)

    logs._broadcast(HOST_ID, SOURCE_ID, [_entry(1), _entry(2)])
    frame = await pending

    assert [item.id for item in frame.lines] == [1, 2]
    await stream.aclose()
    assert logs.subscriber_count(HOST_ID, SOURCE_ID) == 0


async def test_tail_frames_stops_when_the_injected_clock_does_not_advance() -> None:
    """A clock that cannot say the window has closed ends the wait instead of spinning."""

    def frozen() -> datetime:
        return NOW

    waits: list[float] = []

    async def sleep(seconds: float) -> None:
        waits.append(seconds)

    stream = logs.tail_frames(HOST_ID, SOURCE_ID, batch_ms=500, now=frozen, sleep=sleep)
    pending = asyncio.create_task(anext(stream))
    await asyncio.sleep(0)

    logs._broadcast(HOST_ID, SOURCE_ID, [_entry(1)])
    frame = await pending

    assert [item.id for item in frame.lines] == [1]
    assert waits == [0.5]
    await stream.aclose()


async def test_tail_frames_waits_out_a_real_window_on_the_real_sleeper() -> None:
    """The batcher completes on the loop's own clock, not only on an injected one."""
    stream = logs.tail_frames(HOST_ID, SOURCE_ID, batch_ms=10)
    pending = asyncio.create_task(anext(stream))
    await asyncio.sleep(0)

    logs._broadcast(HOST_ID, SOURCE_ID, [_entry(1)])
    frame = await asyncio.wait_for(pending, timeout=5)

    assert [item.id for item in frame.lines] == [1]
    await stream.aclose()
    assert logs.subscriber_count(HOST_ID, SOURCE_ID) == 0


async def test_tail_frames_splits_a_burst_at_the_batch_ceiling() -> None:
    """A batch is at most 200 lines; the overflow follows in the next frame."""
    now, sleep, waited = _flapping_clock()
    stream = logs.tail_frames(HOST_ID, SOURCE_ID, now=now, sleep=sleep)
    pending = asyncio.create_task(anext(stream))
    await asyncio.sleep(0)

    logs._broadcast(HOST_ID, SOURCE_ID, [_entry(index) for index in range(1, 251)])
    first = await pending
    second = await anext(stream)

    assert len(first.lines) == logs._TAIL_BATCH_MAX_LINES
    assert len(second.lines) == 50
    # A full batch is sent at once; only the partial one waits out its window.
    assert waited == [0.5]
    await stream.aclose()


async def test_tail_frames_reports_the_lines_a_slow_reader_never_saw() -> None:
    """A reader that fell behind is told how many lines it lost before the lines it gets."""
    now, sleep, _ = _flapping_clock()
    stream = logs.tail_frames(HOST_ID, SOURCE_ID, now=now, sleep=sleep)
    pending = asyncio.create_task(anext(stream))
    await asyncio.sleep(0)

    logs._broadcast(HOST_ID, SOURCE_ID, [_entry(index) for index in range(1, 1006)])
    notice = await pending
    lines = await anext(stream)

    assert notice.type == "log"
    assert notice.lines == []
    assert notice.dropped == 5
    assert lines.type == "log"
    assert len(lines.lines) == logs._TAIL_BATCH_MAX_LINES
    assert lines.lines[0].id == 6
    await stream.aclose()


async def test_a_consumer_that_never_drains_keeps_its_queue_at_the_cap() -> None:
    """Bounded memory: the queue stays at 1,000 lines and the excess is counted."""
    queue = logs._subscribe(HOST_ID, SOURCE_ID)

    logs._broadcast(HOST_ID, SOURCE_ID, [_entry(index) for index in range(1, 1004)])

    assert queue.qsize() == logs._TAIL_QUEUE_MAXSIZE
    assert queue.dropped == 3
    assert logs.subscriber_count(HOST_ID, SOURCE_ID) == 1


async def test_broadcast_with_no_subscriber_costs_nothing() -> None:
    """Ingest never fails because nobody is watching."""
    logs._broadcast(HOST_ID, SOURCE_ID, [_entry(1)])
    logs._broadcast(HOST_ID, SOURCE_ID, [])
    assert logs.subscriber_count(HOST_ID, SOURCE_ID) == 0


async def test_removing_the_source_ends_the_stream_with_its_reason() -> None:
    """Disabling a source drains what is queued, then ends with ``source removed``."""
    now, sleep, _ = _flapping_clock()
    stream = logs.tail_frames(HOST_ID, SOURCE_ID, now=now, sleep=sleep)
    pending = asyncio.create_task(anext(stream))
    await asyncio.sleep(0)

    logs._broadcast(HOST_ID, SOURCE_ID, [_entry(1)])
    assert logs.notify_source_removed(HOST_ID, SOURCE_ID) == 1
    first = await pending
    end = await anext(stream)

    assert first.type == "log"
    assert [item.id for item in first.lines] == [1]
    assert end.type == "end"
    assert end.reason == "source removed"
    assert end.lines == []
    with pytest.raises(StopAsyncIteration):
        await anext(stream)
    assert logs.subscriber_count(HOST_ID, SOURCE_ID) == 0


async def test_notifying_an_idle_stream_wakes_it_into_the_end_frame() -> None:
    """A reader blocked on an empty queue is woken, not left on a dead socket."""
    now, sleep, _ = _flapping_clock()
    stream = logs.tail_frames(HOST_ID, SOURCE_ID, now=now, sleep=sleep)
    pending = asyncio.create_task(anext(stream))
    await asyncio.sleep(0)

    assert logs.notify_source_removed(HOST_ID, SOURCE_ID) == 1
    frame = await pending

    assert frame.type == "end"
    assert frame.reason == "source removed"
    with pytest.raises(StopAsyncIteration):
        await anext(stream)


async def test_removing_the_source_ends_a_stream_whose_queue_is_full() -> None:
    """A full queue needs no wake: the reader drains it and then sees the end."""
    now, sleep, _ = _flapping_clock()
    stream = logs.tail_frames(HOST_ID, SOURCE_ID, now=now, sleep=sleep)
    pending = asyncio.create_task(anext(stream))
    await asyncio.sleep(0)

    logs._broadcast(HOST_ID, SOURCE_ID, [_entry(index) for index in range(1, 1001)])
    assert logs.notify_source_removed(HOST_ID, SOURCE_ID) == 1
    # A line offered after the source was removed is refused, not queued.
    logs._broadcast(HOST_ID, SOURCE_ID, [_entry(9_999)])

    first = await pending
    seen = len(first.lines)
    end = None
    while end is None:
        frame = await anext(stream)
        if frame.type == "end":
            end = frame
        else:
            seen += len(frame.lines)

    assert seen == 1000
    assert end.reason == "source removed"
    assert 9_999 not in [item.id for item in first.lines]


def test_notify_source_removed_is_a_no_op_without_subscribers() -> None:
    """Removing a source nobody is tailing reports that it told nobody."""
    assert logs.notify_source_removed(HOST_ID, SOURCE_ID) == 0
    assert logs.subscriber_count(HOST_ID, SOURCE_ID) == 0


def test_subscriber_count_is_per_host_and_per_source() -> None:
    """Two hosts sharing a source id are two separate fan-outs."""
    first = logs._subscribe(HOST_ID, SOURCE_ID)
    second = logs._subscribe(OTHER_HOST_ID, SOURCE_ID)
    third = logs._subscribe(HOST_ID, SOURCE_ID + 1)

    assert logs.subscriber_count(HOST_ID, SOURCE_ID) == 1
    assert logs.subscriber_count(OTHER_HOST_ID, SOURCE_ID) == 1
    assert logs.subscriber_count(HOST_ID, SOURCE_ID + 1) == 1
    assert (HOST_ID, SOURCE_ID) in logs._tail_subscribers

    logs._unsubscribe(HOST_ID, SOURCE_ID, first)
    assert logs.subscriber_count(HOST_ID, SOURCE_ID) == 0
    assert (HOST_ID, SOURCE_ID) not in logs._tail_subscribers
    assert logs._unsubscribe(HOST_ID, SOURCE_ID, first) is None
    assert second is not None
    assert third is not None
