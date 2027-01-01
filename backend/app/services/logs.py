"""The log store: batch insert, full-text search, day partitions and the live tail.

Logs are a search problem, not a time-series problem (plan 0.2.1). ``log_entries``
is a PostgreSQL table declared ``PARTITION BY RANGE (ts)`` with one partition per
day, so retention is a ``DROP TABLE`` with no vacuum debt, and a ``tsvector`` with
a GIN index gives stemming and phrase search. This module is the only writer and
the only reader of that table, and four properties of the schema drive all of it:

* **The parent is partitioned on ``ts``.** Every key is therefore ``(id, ts)`` —
  the parent's primary key — and ``id`` is not ordered across partitions. A page
  is always ordered ``ts DESC, id DESC`` and continues from the row comparison
  ``(ts, id) < (:cursor_ts, :cursor_id)``, never from a bare ``id``. A page is
  bounded in rows and in message bytes (:data:`MAX_PAGE_MESSAGE_BYTES`), and the
  cursor names the last row returned so a page trimmed by that ceiling resumes
  without a gap.
* **``ts_search`` belongs to the database.** Migration ``0002`` installs the
  trigger that derives it from ``message``; this module never writes that column
  and never computes a tsvector. The full-text predicate is passed to PostgreSQL
  as a bound parameter through ``text()`` — the SQL counterpart of the
  no-shell-text rule (plan 0.4.3), so a search term cannot become syntax.
* **There are no foreign keys.** Dropping an expired day partition must never
  touch configuration (plan 0.7.2), so ``host_id`` and ``source_id`` are plain
  reference values. A search therefore *outer* joins ``log_sources`` to render
  the source name and falls back to the source id when the row is gone, instead
  of dropping the line.
* **Retention is a partition drop.** Nothing here deletes rows: a day older than
  the window is a table that is dropped whole, after its name has been matched
  against ``^log_entries_[0-9]{8}$``. A child of ``log_entries`` with any other
  name is refused loudly rather than dropped.

Level parsing is a documented heuristic. The stored vocabulary is closed by the
``ck_log_entries_level_allowed`` check to ``debug``/``info``/``warn``/``error``,
so :func:`parse_level` recognises a fifth spelling — ``fatal`` — for callers
that route or display it, and :func:`store` folds it to ``error`` before the
column sees it. An unrecognised format falls back to ``info`` and never raises
(plan 0.4.8).

Live tail is an in-process fan-out that follows the write rather than preceding
it. :func:`store` queues every stored line for the subscribers of ``(host_id,
source_id)``, and a SQLAlchemy ``after_commit`` listener hands the batch over
once the caller's transaction commits: a batch whose transaction rolls back, is
closed or fails to commit reaches nobody, so the live tail never shows a line a
search cannot return, and a savepoint release delivers nothing until the outer
transaction commits. :func:`tail_frames` is the async generator the ``WS
/api/v1/logs/tail`` router consumes, coalescing up to 200 lines or 500 ms of wall
time into one frame (plan 0.4.5). Each subscriber owns a bounded queue of 1,000
lines: a reader that stops draining loses its oldest lines and is told how many
with a ``dropped`` frame, rather than growing the server's memory or stalling
ingest. A source that is disabled or deleted ends its streams with one ``end``
frame whose reason is ``source removed``; the router reports that by calling
:func:`notify_source_removed`.

A missing day partition is a visible state and not only a log record. The insert
that finds none refuses the batch, records a :class:`PartitionGap` that
:func:`partition_health` returns for ``GET /system/health`` to read, and the next
successful insert clears it. Nothing here creates a partition on the ingest path
or rewrites a line's timestamp to make it fit.

Everything here is async, touches only the session it is handed plus module
state, and logs no message content: a log line is the operator's data and may
hold a credential, so it is stored and never repeated into the application log.
Auditing a backfill read (``logs.read``) is ``app.services.actions.read_log_backfill``'s
job — it opens the agent stream and writes the row through ``app.services.audit.record``
(plan 0.4.3) — and is deliberately not done here.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import re
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any, Final, NoReturn

from sqlalchemy import Date, String, and_, bindparam, event, insert, select, text, tuple_
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session, SessionTransaction
from sqlalchemy.sql.elements import TextClause

from app.db.models import Host, LogEntry, LogLevel, LogSource
from app.schemas.common import AppError, ErrorCode
from app.schemas.hosts import LogSourceRead
from app.schemas.logs import LogEntryRead, LogLineIn, LogTailFrame
from app.security.allowlist import encode_cursor, validate_cursor
from app.settings import get_settings

__all__ = [
    "LEVELS",
    "MAX_LIMIT",
    "MAX_MESSAGE_BYTES",
    "MAX_PAGE_MESSAGE_BYTES",
    "MIN_LIMIT",
    "PartitionGap",
    "drop_expired",
    "ensure_partition",
    "log_sources_for_host",
    "notify_source_removed",
    "parse_level",
    "partition_health",
    "partition_name",
    "partition_names",
    "reset_logs_state",
    "search",
    "store",
    "subscriber_count",
    "tail_frames",
]

logger = logging.getLogger(__name__)

# --------------------------------------------------------------------------- vocabulary
#
# The five spellings the parser returns, in severity order. ``fatal`` is the one
# the column cannot hold — see `_storable_level` — but a line that says FATAL is
# still a fatal line to a reader, so the parser reports it and only the store
# folds it.
LEVELS: Final[tuple[str, ...]] = ("debug", "info", "warn", "error", "fatal")

# The closed vocabulary `log_entries.level` accepts, read from the enum that the
# ``ck_log_entries_level_allowed`` check constraint on the partitioned parent
# mirrors, so this module holds no second copy of the stored levels to drift.
_STORED_LEVELS: Final[frozenset[str]] = frozenset(member.value for member in LogLevel)

# Every spelling a log line uses for its level, and the canonical value it means.
# The aliases are the syslog severity words plus the two forms each log library
# tends to pick, so one table settles the whole vocabulary.
_LEVEL_ALIASES: Final[dict[str, str]] = {
    "alert": "fatal",
    "crit": "error",
    "critical": "error",
    "dbg": "debug",
    "debug": "debug",
    "emerg": "fatal",
    "emergency": "fatal",
    "err": "error",
    "error": "error",
    "fatal": "fatal",
    "info": "info",
    "informational": "info",
    "notice": "info",
    "panic": "fatal",
    "severe": "error",
    "trace": "debug",
    "warn": "warn",
    "warning": "warn",
}

# Syslog severity numbers, as they appear inside a ``<N>`` priority prefix.
_SYSLOG_PRIORITY_LEVELS: Final[dict[int, str]] = {
    0: "fatal",
    1: "fatal",
    2: "error",
    3: "error",
    4: "warn",
    5: "info",
    6: "info",
    7: "debug",
}

# Numeric levels of the structured-logging libraries that emit a number instead
# of a word (bunyan/pino, Python's `logging`): the highest threshold at or below
# the value names the level.
_NUMERIC_LEVELS: Final[tuple[tuple[int, str], ...]] = (
    (50, "fatal"),
    (40, "error"),
    (30, "warn"),
    (20, "info"),
    (10, "debug"),
)

# The keys a JSON log object uses for its level, in the order they are tried.
_JSON_LEVEL_KEYS: Final[tuple[str, ...]] = ("level", "severity", "lvl")

_DEFAULT_LEVEL: Final[str] = "info"

# The alternative of level words inside a pattern. Sorted longest-first so
# `warning` is tried before `warn` and `critical` before `crit`, and each
# alternative is followed by a negative lookahead for a letter so `errors` is
# not read as `error`. The set is closed and every branch is a literal, so the
# pattern cannot backtrack catastrophically.
_LEVEL_WORDS: Final[str] = "|".join(sorted(_LEVEL_ALIASES, key=len, reverse=True))

# A ``<3>``-style priority at the start of a syslog line.
_SYSLOG_PRIORITY_RE: Final[re.Pattern[str]] = re.compile(r"^<([0-7])>")

# A line that opens with the level word itself — ``ERROR: could not connect``,
# ``WARNING disk almost full`` — which is how a database, a supervisor or a
# hand-written logger tends to write. The delimiter lookahead is what keeps
# ``trace_id=7`` and ``error_count=3`` out: neither word ends where a level tag
# would.
_LEADING_LEVEL_RE: Final[re.Pattern[str]] = re.compile(
    rf"^(?P<level>{_LEVEL_WORDS})(?![A-Za-z])(?=\s*:|[\[\]]|\s|$)", re.IGNORECASE
)

# A bracketed tag anywhere near the start of the line: ``[error]``, ``[WARN]``.
_BRACKET_LEVEL_RE: Final[re.Pattern[str]] = re.compile(rf"\[({_LEVEL_WORDS})\]", re.IGNORECASE)

# The two leading timestamp forms: an ISO-8601 instant (with or without a
# fractional part and a zone) and the BSD syslog `May  4 10:15:30`.
_ISO_TIMESTAMP: Final[str] = (
    r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:[.,]\d{1,9})?(?:Z|[+-]\d{2}:?\d{2})?"
)
_SYSLOG_TIMESTAMP: Final[str] = (
    r"(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\s+\d{1,2}\s+\d{2}:\d{2}:\d{2}"
)

# The level word that follows the leading timestamp, optionally behind at most
# two bounded tokens — the host and the `prog[pid]:` prefix of a syslog line, or
# the source name of the `ts LEVEL source message` shape the log corpus uses.
# Every quantifier is bounded by a literal length, so matching stays linear.
_AFTER_TIMESTAMP_LEVEL_RE: Final[re.Pattern[str]] = re.compile(
    rf"^\s*(?:{_ISO_TIMESTAMP}|{_SYSLOG_TIMESTAMP})(?:\s+\S{{1,64}}){{0,2}}\s*"
    rf"\[?(?P<level>{_LEVEL_WORDS})\]?(?![A-Za-z])",
    re.IGNORECASE,
)

# Only the head of a line is scanned by the unanchored heuristics: a 64 KiB line
# must not cost a full scan per pattern, and a level tag sits at the front.
_LEVEL_SCAN_CHARS: Final[int] = 256

# The RFC 3339 instant a line may open with, with its zone. It has to carry one:
# a bare local time names no instant, and reading it as UTC would file the line
# in a partition hours away from the day it was written.
_LEADING_INSTANT_RE: Final[re.Pattern[str]] = re.compile(
    r"^(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:?\d{2}))"
)

# --------------------------------------------------------------------------- limits

# The most bytes of a message the store keeps (plan 0.4.8, and the cap
# `AgentLogLine.message` and `LogEntryRead.message` already enforce).
MAX_MESSAGE_BYTES: Final[int] = 65_536

# The most message text one page of :func:`search` may carry, in UTF-8 bytes.
# A line is capped at `MAX_MESSAGE_BYTES` and a page at `MAX_LIMIT` rows, so
# without this ceiling a legal page could return 500 x 64 KiB — about 32 MB of
# message text in one JSON body. An ordinary line of a few hundred bytes never
# reaches it, so a 500-row page of them is unchanged; a page of near-cap lines
# is cut short and the cursor resumes from the last row returned. JSON escaping
# can expand a pathological line (one control character becomes six bytes), so
# the ceiling bounds the message text rather than the serialized body exactly.
MAX_PAGE_MESSAGE_BYTES: Final[int] = 4 * 1024 * 1024

# Appended to a message that was longer than the cap, so a reader can see the
# line was cut rather than wondering where the sentence went.
_TRUNCATION_MARKER: Final[str] = "…[truncated]"

# Page bounds of :func:`search`, published so the route declares the same window on
# its `limit` query parameter: an out-of-range page size is then a 422 naming the
# parameter instead of a silently resized page. The ceiling is the API's (plan
# 0.7.3): a larger page would let one request pull a whole day of one host's logs.
# :func:`search` keeps clamping to this window as its own defensive bound, because a
# direct caller does not pass through the route's validation.
MIN_LIMIT: Final[int] = 1
MAX_LIMIT: Final[int] = 500

# Rule statements rather than formatted values: a rejected value can itself
# carry something secret-shaped, and these messages reach both the response and
# the log.
_PARTITION_RULE: Final[str] = (
    "partition does not match log_entries_<8 digits>; refusing to drop an unrecognised table"
)
_RETENTION_RULE: Final[str] = "retention_days must be zero or greater"
_DAY_RULE: Final[str] = "day must be a date"
_SOURCE_NOT_FOUND_MESSAGE: Final[str] = "log source not found"
_PARTITION_MISSING_MESSAGE: Final[str] = "log partition missing"

# The message PostgreSQL raises when a row's `ts` has no partition to land in.
# The service turns it into `storage_unavailable` and records the `PartitionGap`
# that `partition_health()` reports, so the gap reaches `GET /system/health`
# instead of being lost silently (plan 0.7.3).
_MISSING_PARTITION_MARKER: Final[str] = "no partition of relation"

# `SELECT ensure_log_partition(:day)` is the only way a partition is created
# (plan 0.4.4). The helper is defined by migration 0002 and is idempotent.
_ENSURE_PARTITION_SQL: Final[str] = "SELECT ensure_log_partition(:day)"

# `SELECT log_partition_name(:day)` is the one place the day-partition name is
# derived, because migration 0002 defines it there: a second spelling of
# `log_entries_YYYYMMDD` in Python would be a second place for the convention to
# drift from the DDL the database creates.
_PARTITION_NAME_SQL: Final[str] = "SELECT log_partition_name(:day)"

# The full-text predicate. `websearch_to_tsquery` accepts what a human types —
# quoted phrases, `-` exclusions, `or` — without ever being SQL syntax, and the
# term arrives as a bound parameter.
_FULL_TEXT_SQL: Final[str] = "log_entries.ts_search @@ websearch_to_tsquery('english', :q)"

# The day partitions are the children of the partitioned parent, and
# `log_entries_YYYYMMDD` is the only name shape retention acts on. The parent is
# resolved by name through the search path — `parent.oid = to_regclass(:parent)`
# — exactly as migration 0002's `ensure_log_partition` resolves it, so creation
# and this enumeration cannot diverge. The `DROP TABLE` in `drop_expired` stays
# unqualified and so resolves through that same search path, reaching the
# partition in the parent's own schema.
_PARTITION_NAME_RE: Final[re.Pattern[str]] = re.compile(r"^log_entries_([0-9]{8})$")

_CHILD_PARTITIONS_SQL: Final[str] = (
    "SELECT child.relname "
    "FROM pg_inherits "
    "JOIN pg_class AS parent ON pg_inherits.inhparent = parent.oid "
    "JOIN pg_class AS child ON pg_inherits.inhrelid = child.oid "
    "WHERE parent.oid = to_regclass(:parent) "
    "ORDER BY child.relname"
)

# The day partitions of the fixture corpus are created by migration 0002 with a
# `log_entries_<date>` name; this is the parent the enumeration above walks.
_LOG_ENTRIES_TABLE: Final[str] = "log_entries"


def _fail(code: ErrorCode, message: str, *, status_code: int = 400) -> NoReturn:
    """Raise the single error shape this module produces and stop."""
    raise AppError(code=code, message=message, status_code=status_code)


# --------------------------------------------------------------------------- level heuristic


def _normalise_level(value: str) -> str | None:
    """Return the canonical level ``value`` names, or ``None`` when it names none.

    Case, surrounding brackets and trailing punctuation are ignored, so ``INFO``,
    ``[warn]``, ``CRITICAL:`` and ``err`` all resolve. ``None`` leaves the
    decision to the next heuristic rather than guessing a level from a word that
    merely looks like one.
    """
    candidate = value.strip().strip("[]()").strip().lower().rstrip(":.,;")
    return _LEVEL_ALIASES.get(candidate)


def _level_from_numeric(value: int) -> str | None:
    """Return the level a structured-logging number names, or ``None``."""
    for threshold, level in _NUMERIC_LEVELS:
        if value >= threshold:
            return level
    return None


def _level_from_json(head: str) -> str | None:
    """Return the level a JSON log object declares, or ``None``.

    The object is parsed, never pattern-matched: a ``level`` inside a message
    body of a hundred lines is not the line's own level, while a top-level
    ``level``/``severity``/``lvl`` member is exactly that. Anything that is not
    a JSON object — including a line that merely starts with ``{`` — yields
    ``None`` so the remaining heuristics can run.
    """
    try:
        decoded = json.loads(head)
    except (ValueError, RecursionError):
        return None
    if not isinstance(decoded, dict):
        return None
    for key in _JSON_LEVEL_KEYS:
        if key not in decoded:
            continue
        value: Any = decoded[key]
        if isinstance(value, str):
            known = _normalise_level(value)
            if known is not None:
                return known
        elif isinstance(value, int) and not isinstance(value, bool):
            known = _level_from_numeric(value)
            if known is not None:
                return known
    return None


def parse_level(line: str, declared: str | None = None) -> str:
    """Return the canonical level of one log line: one of :data:`LEVELS`.

    The heuristic runs in a fixed order and stops at the first answer:

    1. ``declared`` — the level the agent shipped beside the line — wins when it
       names one of :data:`LEVELS` (``warning`` → ``warn``, ``critical`` →
       ``error``).
    2. A JSON log object with a ``level``, ``severity`` or ``lvl`` member.
    3. A syslog priority prefix: ``<3>`` is ``error``, ``<7>`` is ``debug``.
    4. A line that opens with the level word: ``ERROR: could not connect``,
       ``WARNING disk almost full``.
    5. A bracketed tag in the head of the line: ``[error]``, ``[WARN]``.
    6. A level word after the leading timestamp: the ``2026-05-04T10:15:30Z
       ERROR message`` shape and the corpus shape ``<ts> <LEVEL> <source>
       evt=<NNNN> <message>``, and a BSD syslog line whose ``prog[pid]:`` prefix
       is followed by one.
    7. Anything else — an nginx access line carrying no level at all — is
       ``info``.

    The function never raises: a line in an unrecognised format is stored as
    ``info`` rather than refused (plan 0.4.8), because the alternative is losing
    the line. ``fatal`` is a value this function can return and ``store`` cannot
    write; see :func:`_storable_level`.

    Each pattern is anchored or applied to a bounded prefix of the line, and
    every quantifier inside it has a literal bound, so no input can make the
    matcher backtrack exponentially.
    """
    if declared is not None:
        known = _normalise_level(declared)
        if known is not None:
            return known

    head = (line or "").lstrip()
    if not head:
        return _DEFAULT_LEVEL

    if head.startswith("{"):
        structured = _level_from_json(head)
        if structured is not None:
            return structured

    priority = _SYSLOG_PRIORITY_RE.match(head)
    if priority is not None:
        from_priority = _SYSLOG_PRIORITY_LEVELS.get(int(priority.group(1)))
        if from_priority is not None:
            return from_priority

    window = head[:_LEVEL_SCAN_CHARS]
    leading = _LEADING_LEVEL_RE.match(window)
    if leading is not None:
        from_leading = _normalise_level(leading.group("level"))
        if from_leading is not None:
            return from_leading

    bracketed = _BRACKET_LEVEL_RE.search(window)
    if bracketed is not None:
        from_bracket = _normalise_level(bracketed.group(1))
        if from_bracket is not None:
            return from_bracket

    prefixed = _AFTER_TIMESTAMP_LEVEL_RE.match(window)
    if prefixed is not None:
        from_prefix = _normalise_level(prefixed.group("level"))
        if from_prefix is not None:
            return from_prefix

    return _DEFAULT_LEVEL


def _storable_level(level: str) -> str:
    """Return the level spelling ``log_entries.level`` can hold.

    The parser reports ``fatal`` because a reader distinguishes it from
    ``error``, but the column is closed to ``debug``/``info``/``warn``/``error``
    by the ``ck_log_entries_level_allowed`` check constraint, so a fatal line is
    stored as ``error`` instead of failing the insert. Every other value the
    parser returns passes through unchanged.
    """
    return level if level in _STORED_LEVELS else "error"


def _prepare_message(message: str) -> tuple[str, int]:
    """Return the stored form of ``message`` and its size in bytes.

    Two things happen here and nothing else interprets the content — a log line
    is data the operator asked to see. Lone surrogates are replaced, because a
    string carrying one cannot be encoded as UTF-8 and would fail the insert;
    and a message longer than :data:`MAX_MESSAGE_BYTES` is cut at a character
    boundary with :data:`_TRUNCATION_MARKER` appended, the marker counted inside
    the cap so the stored bytes never exceed it.
    """
    cleaned = message.encode("utf-8", errors="replace").decode("utf-8")
    raw = cleaned.encode("utf-8")
    if len(raw) <= MAX_MESSAGE_BYTES:
        return cleaned, len(raw)
    budget = MAX_MESSAGE_BYTES - len(_TRUNCATION_MARKER.encode("utf-8"))
    kept = raw[:budget].decode("utf-8", errors="ignore")
    stored = kept + _TRUNCATION_MARKER
    return stored, len(stored.encode("utf-8"))


# --------------------------------------------------------------------------- tail fan-out
#
# A subscriber is one browser socket. Its queue is bounded and its overflow is
# counted, because the alternative to dropping the oldest line is growing the
# server's memory to whatever rate a source emits at while one client reads
# slowly (plan 0.4.5).

# How many stored lines one subscriber may be holding unread.
_TAIL_QUEUE_MAXSIZE: Final[int] = 1_000

# How many lines one tail frame coalesces before it is sent, and how long the
# batcher waits for the rest of them: whichever comes first (plan 0.4.5).
_TAIL_BATCH_MAX_LINES: Final[int] = 200
_DEFAULT_TAIL_BATCH_MS: Final[int] = 500

# The reason an `end` frame gives when the source it followed went away; the
# dashboard renders it verbatim (plan 0.4.8).
_SOURCE_REMOVED_REASON: Final[str] = "source removed"


class _TailWake:
    """Queued only to wake a reader blocked on a source that has just ended."""

    __slots__ = ()


_TAIL_WAKE: Final[_TailWake] = _TailWake()


class _SubscriberQueue(asyncio.Queue["LogEntryRead | _TailWake"]):
    """One subscriber's bounded queue of pending lines, its drops and its end flag.

    ``dropped`` counts the lines this subscriber never saw because its queue was
    full; :func:`tail_frames` reads and resets it when it builds a frame, so the
    number the browser is told is the number lost since the frame before.
    ``ended`` is set when the source the stream follows was disabled or deleted:
    the reader drains what is queued before it and then stops, which is what
    makes the ``source removed`` frame both reach the browser and be the last one.
    """

    def __init__(self, maxsize: int = _TAIL_QUEUE_MAXSIZE) -> None:
        super().__init__(maxsize=maxsize)
        self.dropped: int = 0
        self.ended: bool = False


# ``(host_id, source_id)`` to the queues currently reading that source. Module
# state by design: the fan-out lives in the same single process as ingest, which
# is the single-process assumption the realtime hub shares (plan 0.9.2).
_tail_subscribers: dict[tuple[str, int], set[_SubscriberQueue]] = {}


def _offer(queue: _SubscriberQueue, entry: LogEntryRead) -> None:
    """Put ``entry`` on ``queue``, dropping the oldest line when it is full.

    A full queue means the reader is behind: the oldest line goes, the drop is
    counted, and the new line is taken, so a slow browser converges on the
    present instead of on a backlog that grows faster than it drains. Nothing
    here awaits, so ingest is never delayed by a consumer.
    """
    if queue.ended:
        return
    try:
        queue.put_nowait(entry)
        return
    except asyncio.QueueFull:
        pass
    with contextlib.suppress(asyncio.QueueEmpty):  # pragma: no cover - a full queue is non-empty
        queue.get_nowait()
    queue.dropped += 1
    try:
        queue.put_nowait(entry)
    except asyncio.QueueFull:  # pragma: no cover - one slot was just freed
        queue.dropped += 1


def _subscribe(host_id: str, source_id: int) -> _SubscriberQueue:
    """Return a fresh subscriber queue registered for the source."""
    queue = _SubscriberQueue()
    _tail_subscribers.setdefault((host_id, source_id), set()).add(queue)
    return queue


def _unsubscribe(host_id: str, source_id: int, queue: _SubscriberQueue) -> None:
    """Remove ``queue`` from the source's subscribers and forget an empty set."""
    key = (host_id, source_id)
    subscribers = _tail_subscribers.get(key)
    if subscribers is None:
        return
    subscribers.discard(queue)
    if not subscribers:
        _tail_subscribers.pop(key, None)


def _broadcast(host_id: str, source_id: int, entries: Sequence[LogEntryRead]) -> None:
    """Hand stored ``entries`` to every subscriber of the source, without blocking.

    Called by the ``after_commit`` listener :func:`_queue_broadcast` installs, once
    the caller's transaction has committed, so a subscriber only ever receives rows
    a search can return. It never awaits: an offer is a ``put_nowait`` that drops
    the oldest line when the queue is full (:func:`_offer`), so one slow browser
    loses its own oldest lines and nothing else slows down.
    """
    if not entries:
        return
    subscribers = _tail_subscribers.get((host_id, source_id))
    if not subscribers:
        return
    # A snapshot: closing a socket removes a subscriber, and this loop holds no lock.
    for queue in tuple(subscribers):
        for entry in entries:
            _offer(queue, entry)


# ``session.info`` keys the queued batches and the registration marker that keeps a
# session which stores twice in one transaction from installing its listeners twice.
_PENDING_TAIL_KEY: Final[str] = "fleetview_logs_pending_tail"
_TAIL_LISTENER_KEY: Final[str] = "fleetview_logs_tail_listeners"

# One batch waiting for its transaction to commit: the transaction that wrote it, the
# host and source it belongs to, and the rows to hand to that source's subscribers.
_PendingTailBatch = tuple[SessionTransaction, str, int, list[LogEntryRead]]


def _queue_broadcast(
    session: AsyncSession,
    host_id: str,
    source_id: int,
    entries: Sequence[LogEntryRead],
) -> None:
    """Hold ``entries`` until the transaction that wrote them commits, then fan them out.

    :func:`store` never commits — the caller owns the transaction — so broadcasting
    there would push rows that a rollback, a close or a failed commit erases, and
    the live tail would show a line no later search returns. The batch is queued
    under the transaction that inserted it and handed to :func:`_broadcast` by the
    session listeners registered here: ``after_commit`` drains the queue once the
    top-level transaction has committed (a savepoint release raises the same event
    while its outer transaction is still open and delivers nothing yet),
    ``after_rollback`` drops the batches of the transaction it undid, and
    ``after_transaction_end`` drops what is left when the top-level transaction ends
    without a commit. The caller needs no second call.
    """
    if not entries:
        return
    sync_session = session.sync_session
    owner = sync_session.get_nested_transaction() or sync_session.get_transaction()
    if owner is None:  # pragma: no cover - the insert before this autobegan a transaction
        return
    pending: list[_PendingTailBatch] = sync_session.info.setdefault(_PENDING_TAIL_KEY, [])
    pending.append((owner, host_id, source_id, list(entries)))
    if not sync_session.info.get(_TAIL_LISTENER_KEY):
        event.listen(sync_session, "after_commit", _broadcast_committed_tail)
        event.listen(sync_session, "after_rollback", _forget_rolled_back_tail)
        event.listen(sync_session, "after_transaction_end", _forget_ended_tail)
        sync_session.info[_TAIL_LISTENER_KEY] = True


def _broadcast_committed_tail(session: Session) -> None:
    """Deliver every queued batch now that the transaction that wrote it committed.

    A savepoint release raises ``after_commit`` while the outer transaction is still
    open (:meth:`Session.in_nested_transaction`), so a nested commit delivers nothing
    and leaves the queue for the top-level commit.
    """
    if session.in_nested_transaction():
        return
    pending: list[_PendingTailBatch] | None = session.info.pop(_PENDING_TAIL_KEY, None)
    if not pending:
        return
    for _owner, host_id, source_id, entries in pending:
        _broadcast(host_id, source_id, entries)


def _forget_rolled_back_tail(session: Session) -> None:
    """Drop the queued batches a rollback has just undone.

    Rolling back the top-level transaction undoes every batch still queued; rolling
    back a savepoint undoes only the batches written inside it, so a batch the outer
    transaction is still holding is delivered when it commits.
    """
    rolled_back = session.get_nested_transaction() or session.get_transaction()
    pending: list[_PendingTailBatch] | None = session.info.get(_PENDING_TAIL_KEY)
    if rolled_back is None or not pending:
        return
    pending[:] = [batch for batch in pending if not _is_within(batch[0], rolled_back)]


def _forget_ended_tail(session: Session, transaction: SessionTransaction) -> None:
    """Forget anything still queued when the top-level transaction ends.

    A savepoint ends inside its transaction (``transaction.parent`` is not ``None``)
    and leaves the queue alone; the top-level transaction ending without a commit —
    a rollback, a close or a commit that failed — delivers nothing.
    """
    if transaction.parent is not None:
        return
    session.info.pop(_PENDING_TAIL_KEY, None)


def _is_within(transaction: SessionTransaction, ancestor: SessionTransaction) -> bool:
    """Return whether ``transaction`` is ``ancestor`` or a savepoint nested inside it."""
    current: SessionTransaction | None = transaction
    while current is not None:
        if current is ancestor:
            return True
        current = current.parent
    return False


def notify_source_removed(host_id: str, source_id: int) -> int:
    """End every live tail of a source that was disabled or deleted.

    The router calls this when an administrator removes or disables a log source:
    each open ``WS /api/v1/logs/tail`` stream for that source then yields one
    ``end`` frame whose reason is ``source removed`` and stops, instead of holding
    a socket that will never carry another line (plan 0.4.8). Returns how many
    streams were told, which is what the caller logs.
    """
    subscribers = _tail_subscribers.get((host_id, source_id))
    if not subscribers:
        return 0
    for queue in tuple(subscribers):
        queue.ended = True
        # A full queue needs no wake: the reader already has lines to read, and it
        # sees `ended` as soon as the queue is empty.
        with contextlib.suppress(asyncio.QueueFull):
            queue.put_nowait(_TAIL_WAKE)
    return len(subscribers)


def subscriber_count(host_id: str, source_id: int) -> int:
    """Return how many tail streams are open on one source (diagnostics and tests)."""
    return len(_tail_subscribers.get((host_id, source_id), ()))


def _take_dropped(queue: _SubscriberQueue) -> int:
    """Return the drops counted on ``queue`` and reset the counter."""
    dropped = queue.dropped
    queue.dropped = 0
    return dropped


def _drain_lines(queue: _SubscriberQueue, room: int) -> list[LogEntryRead]:
    """Return up to ``room`` queued lines, skipping the wake marker."""
    lines: list[LogEntryRead] = []
    while len(lines) < room:
        try:
            item = queue.get_nowait()
        except asyncio.QueueEmpty:
            break
        if isinstance(item, LogEntryRead):
            lines.append(item)
    return lines


async def _next_line(queue: _SubscriberQueue) -> LogEntryRead | None:
    """Return the next queued line, or ``None`` once an ended source is drained.

    Blocks only while the source is alive and nothing is queued; a source that
    ended while the reader was waiting is woken by :func:`notify_source_removed`
    and answers ``None`` as soon as its queue is empty.
    """
    while True:
        if queue.ended and queue.empty():
            return None
        try:
            item = queue.get_nowait()
        except asyncio.QueueEmpty:
            item = await queue.get()
        if isinstance(item, LogEntryRead):
            return item


async def tail_frames(
    host_id: str,
    source_id: int,
    *,
    batch_ms: int = _DEFAULT_TAIL_BATCH_MS,
    now: Callable[[], datetime] | None = None,
    sleep: Callable[[float], Awaitable[None]] | None = None,
) -> AsyncIterator[LogTailFrame]:
    """Yield the stored lines of one source as coalesced :class:`LogTailFrame`.

    The generator subscribes on entry and unsubscribes in its ``finally``, so the
    router consumes it directly and closing the generator is the whole cleanup. A
    frame carries at most ``_TAIL_BATCH_MAX_LINES`` lines and closes its window
    ``batch_ms`` after the first line of the batch arrived — whichever comes
    first (plan 0.4.5). Lines a reader never saw because its queue overflowed are
    reported first, as a ``log`` frame with no lines and ``dropped`` set, so the
    browser can render "N lines dropped" instead of the server growing a buffer.

    ``now`` is the clock the window is measured against and ``sleep`` is the wait
    it performs; both are injectable so a test drives the batcher without waiting
    out 500 ms of wall time. The generator never blocks the writer: it reads a
    bounded queue, and the writer only ever appends to it.

    A source disabled or deleted mid-stream drains what is still queued and then
    ends after one ``end`` frame whose reason is ``source removed``.
    """
    clock = now if now is not None else _utc_now
    sleeper = sleep if sleep is not None else asyncio.sleep
    queue = _subscribe(host_id, source_id)
    try:
        while True:
            first = await _next_line(queue)
            if first is None:
                yield LogTailFrame(type="end", reason=_SOURCE_REMOVED_REASON)
                return
            batch: list[LogEntryRead] = [first]
            batch.extend(_drain_lines(queue, _TAIL_BATCH_MAX_LINES - len(batch)))
            deadline = clock() + timedelta(milliseconds=batch_ms)
            while not queue.ended and len(batch) < _TAIL_BATCH_MAX_LINES:
                before = clock()
                remaining = (deadline - before).total_seconds()
                if remaining <= 0:
                    break
                await sleeper(remaining)
                batch.extend(_drain_lines(queue, _TAIL_BATCH_MAX_LINES - len(batch)))
                if clock() <= before:
                    # A clock that did not advance cannot say the window closed;
                    # stop rather than spin on the same deadline.
                    break
            dropped = _take_dropped(queue)
            if dropped:
                yield LogTailFrame(type="log", dropped=dropped)
            if batch:
                yield LogTailFrame(type="log", lines=batch)
            if queue.ended and queue.empty():
                yield LogTailFrame(type="end", reason=_SOURCE_REMOVED_REASON)
                return
    finally:
        _unsubscribe(host_id, source_id, queue)


def _utc_now() -> datetime:
    """Return the current instant in UTC, the batcher's default clock."""
    return datetime.now(UTC)


# --------------------------------------------------------------------------- value helpers


def _aware(moment: datetime, field: str) -> datetime:
    """Return ``moment`` as UTC, refusing a naive value.

    Every timestamp column here is ``TIMESTAMP WITH TIME ZONE``. A naive value
    would be read as the server's local time and land hours away from the instant
    the caller meant — which moves a line into another day partition and breaks
    the ``(ts, id)`` order paging depends on.
    """
    if moment.tzinfo is None or moment.utcoffset() is None:
        _fail(ErrorCode.validation_error, f"{field} must be a timezone-aware datetime")
    return moment.astimezone(UTC)


def _host_identifier(host: Host | str) -> str:
    """Return the host id of a ``Host`` row or a host id string, else raise."""
    candidate: object = host.id if isinstance(host, Host) else host
    if not isinstance(candidate, str) or not candidate.strip():
        _fail(ErrorCode.validation_error, "host must be a host id or a Host row with an identifier")
    return candidate


def _message_timestamp(message: str) -> datetime | None:
    """Return the instant a line's own leading RFC 3339 token names, or ``None``.

    The seeded corpus and most file-log formats open with the instant the line was
    written — ``2026-05-04T10:15:30Z ERROR app evt=0001 ...`` — so a line shipped
    without a separate timestamp still lands in the right day partition. A token
    with no zone names no instant and yields ``None``: it is never guessed at,
    because guessing would move a line into a partition hours off.
    """
    matched = _LEADING_INSTANT_RE.match(message.lstrip())
    if matched is None:
        return None
    try:
        parsed = datetime.fromisoformat(matched.group(1))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(UTC)


def _line_timestamp(line: LogLineIn, fallback: datetime) -> datetime:
    """Return the instant a line was written, or ``fallback`` when it carries none.

    The line's own ``ts`` wins. When it has none, the leading RFC 3339 token of
    its message is read (:func:`_message_timestamp`), and only a line that carries
    neither takes the batch's fallback instant. Whatever the source, the value is
    checked for a zone before it reaches a partition key.
    """
    candidate: datetime | None = getattr(line, "ts", None)
    if candidate is not None:
        return _aware(candidate, "log line ts")
    from_message = _message_timestamp(str(getattr(line, "message", "")))
    if from_message is not None:
        return from_message
    return fallback


def _full_text_predicate(term: str) -> TextClause:
    """Return the parameterised predicate a free-text search applies.

    ``websearch_to_tsquery`` parses what an operator types — quoted phrases, a
    leading ``-`` to exclude, ``or`` — and never treats it as ``tsquery`` syntax
    to be concatenated, so the search box is not an injection surface. The term
    is bound, not formatted into the statement, which is the same rule the
    allowlist enforces on every other privileged argument (plan 0.4.3).
    """
    return text(_FULL_TEXT_SQL).bindparams(bindparam("q", value=term, type_=String))


def _search_level(level: str) -> str:
    """Return the stored spelling a ``level`` filter compares against.

    A synonym resolves to the level it names (``critical`` → ``error``). A value
    that resolves to nothing the column can hold is compared as typed, so the
    filter matches no row instead of being widened to a level it did not ask
    for — filtering for ``fatal`` must not return every ``error``.
    """
    known = _normalise_level(level)
    if known is not None and known in _STORED_LEVELS:
        return known
    return level.strip().lower()


# --------------------------------------------------------------------------- store


async def store(
    session: AsyncSession,
    host: Host | str,
    source_id: int,
    lines: Sequence[LogLineIn],
    *,
    now: datetime | None = None,
) -> int:
    """Store one batch of agent-shipped lines and hand them to live tail readers.

    The source is resolved by ``(id, host_id)`` and must be enabled: an agent may
    write only for a source its own host has configured and an administrator has
    not disabled, so a host cannot inject lines into another host's source (plan
    0.7.3). A missing or disabled source raises ``not_found`` and writes nothing.

    Every line goes into **one** bulk insert statement, whatever the batch size —
    the ingest path is the hot one, and a round trip per line would make a burst
    of log output a burst of database calls. ``ts_search`` is deliberately not
    written: the migration's trigger derives it from the message, and a value
    computed here would be a second implementation of the same index.

    A line's instant is its own ``ts``, else the leading RFC 3339 token of its
    message, else ``now`` — so a line shipped without a timestamp still lands in
    the day it was written (:func:`_line_timestamp`). A message longer than
    :data:`MAX_MESSAGE_BYTES` is truncated with a marker and ``message_size``
    records the bytes actually stored. When a line's instant has no partition to
    land in, the insert fails: that is logged loudly, recorded for
    :func:`partition_health` and raised as ``storage_unavailable`` so the operator
    sees a partition gap in ``GET /system/health`` instead of a batch that vanished
    — the timestamp is never rewritten to make the row fit, because a line filed
    under the wrong day is worse than one that is visibly missing.

    The caller owns the transaction, as everywhere in ``app.services``: this
    method executes the insert and never commits. A failure leaves the
    transaction aborted for the caller to roll back.

    Live tail delivery waits for that commit. The batch is queued on the session
    (:func:`_queue_broadcast`) and handed to the subscribers of ``(host_id,
    source_id)`` once the caller commits, so the live tail never shows a line a
    search cannot return: a transaction that rolls back, is closed or fails to
    commit delivers nothing, and a savepoint release delivers nothing until the
    outer transaction commits. The caller commits once; no second call is needed.
    """
    host_id = _host_identifier(host)
    source_name = await _resolve_source(session, host_id, source_id)
    if not lines:
        return 0

    fallback = _utc_now() if now is None else _aware(now, "now")
    values: list[dict[str, Any]] = []
    prepared: list[tuple[datetime, str, str]] = []
    for line in lines:
        written_at = _line_timestamp(line, fallback)
        stored_level = _storable_level(parse_level(line.message, line.level))
        message, size = _prepare_message(line.message)
        values.append(
            {
                "ts": written_at,
                "host_id": host_id,
                "source_id": source_id,
                "level": stored_level,
                "message": message,
                "message_size": size,
            }
        )
        prepared.append((written_at, stored_level, message))

    identifiers = await _insert_lines(session, values, host_id, source_id)
    if len(identifiers) != len(prepared):
        logger.warning(
            "log store wrote %d lines for host_id=%s source_id=%s but received %d identifiers",
            len(prepared),
            host_id,
            source_id,
            len(identifiers),
            extra={
                "host_id": host_id,
                "source_id": source_id,
                "prepared": len(prepared),
                "identifiers": len(identifiers),
            },
        )
    entries = [
        LogEntryRead(
            id=identifier,
            ts=written_at,
            host_id=host_id,
            source=source_name,
            level=stored_level,
            message=message,
        )
        for identifier, (written_at, stored_level, message) in zip(
            identifiers, prepared, strict=False
        )
    ]
    _queue_broadcast(session, host_id, source_id, entries)
    logger.debug(
        "stored %d log lines host_id=%s source_id=%s",
        len(values),
        host_id,
        source_id,
        extra={
            "host_id": host_id,
            "source_id": source_id,
            "lines": len(values),
        },
    )
    return len(values)


async def _resolve_source(session: AsyncSession, host_id: str, source_id: int) -> str:
    """Return the source's name when it belongs to the host and is enabled, else raise."""
    row = (
        await session.execute(
            select(LogSource.name, LogSource.enabled).where(
                LogSource.id == source_id, LogSource.host_id == host_id
            )
        )
    ).first()
    if row is None or not row.enabled:
        raise AppError(code=ErrorCode.not_found, message=_SOURCE_NOT_FOUND_MESSAGE, status_code=404)
    return str(row.name)


async def _insert_lines(
    session: AsyncSession,
    values: Sequence[Mapping[str, Any]],
    host_id: str,
    source_id: int,
) -> list[int]:
    """Run the one bulk insert statement and return the identifiers it assigned.

    ``RETURNING id`` is what lets the tail fan-out hand subscribers rows with the
    identifiers a later search would return, so a dashboard can de-duplicate a
    line it received live against the same line in a search result.

    A missing day partition is refused rather than worked around: no partition is
    created here and no timestamp is rewritten to make the row fit. The refusal is
    logged at ERROR and recorded as a :class:`PartitionGap` that
    :func:`partition_health` returns for ``GET /system/health`` to read; the next
    insert that succeeds clears it again.
    """
    statement = insert(LogEntry).returning(LogEntry.id)
    try:
        result = await session.execute(statement, list(values))
    except IntegrityError as exc:
        if _MISSING_PARTITION_MARKER not in str(getattr(exc, "orig", exc)):
            raise
        logger.error(
            "log store found no partition for %d lines host_id=%s source_id=%s: %s",
            len(values),
            host_id,
            source_id,
            getattr(exc, "orig", exc),
            extra={
                "host_id": host_id,
                "source_id": source_id,
                "lines": len(values),
            },
        )
        _record_partition_gap(host_id, source_id, values)
        raise AppError(
            code=ErrorCode.storage_unavailable,
            message=_PARTITION_MISSING_MESSAGE,
            status_code=503,
        ) from exc
    identifiers = [int(identifier) for identifier in result.scalars().all()]
    _clear_partition_gap()
    return identifiers


# --------------------------------------------------------------------------- partition health
#
# A missing day partition is an operational state, not only an ERROR record: the
# partition maintenance worker creates tomorrow's partition ahead of midnight
# (plan 0.7.4), and when a batch still finds none, whoever answers
# `GET /system/health` has to be able to say so without reading the application
# log. Module state by design: the insert path and the health route run in the
# same single process (plan 0.9.2), the assumption the tail fan-out already makes.


@dataclass(frozen=True, slots=True)
class PartitionGap:
    """The last insert the log store refused because a day partition was missing.

    ``host_id`` and ``source_id`` name the batch's source, ``days`` the UTC days
    its instants fall on, oldest first — the missing partition is one of them —
    ``lines`` how many lines were refused, and ``detected_at`` the aware UTC
    instant the refusal was recorded.
    """

    host_id: str
    source_id: int
    days: tuple[date, ...]
    lines: int
    detected_at: datetime


# The last refusal, or ``None`` once an insert succeeds again.
_last_partition_gap: PartitionGap | None = None


def partition_health() -> PartitionGap | None:
    """Return the partition gap blocking the store's latest insert, or ``None``.

    ``GET /system/health`` reads this to report a missing day partition without an
    operator having to grep the application log: a non-``None`` answer names the
    host and source whose batch was refused, the UTC days its instants fall on
    (oldest first, the missing partition among them), how many lines were refused
    and when. The next insert that succeeds clears it, so this answers "is the
    store's latest insert blocked on a missing partition?", not a history of every
    gap; the ERROR record :func:`_insert_lines` logs is the trail.
    """
    return _last_partition_gap


def reset_logs_state() -> None:
    """Clear the tail subscribers and the last partition gap. For tests only.

    Two pieces of process state live in this module's globals. The tail fan-out
    maps ``(host_id, source_id)`` to the queues reading that source; it is
    single-process by design, the assumption the realtime hub shares (plan 0.9.2).
    The last partition gap is what :func:`partition_health` reports to
    ``GET /system/health``. A subscriber left behind by an earlier test would be
    offered the next test's lines, and a gap left behind would report a missing
    partition the next test never hit. Never a production operation: a restart
    begins with both empty.
    """
    global _last_partition_gap
    _tail_subscribers.clear()
    _last_partition_gap = None


def _partition_gap_days(values: Sequence[Mapping[str, Any]]) -> tuple[date, ...]:
    """Return the UTC days a refused batch's instants fall on, oldest first."""
    days: set[date] = set()
    for row in values:
        moment = row.get("ts")
        if isinstance(moment, datetime):
            days.add((moment.astimezone(UTC) if moment.tzinfo is not None else moment).date())
    return tuple(sorted(days))


def _record_partition_gap(
    host_id: str, source_id: int, values: Sequence[Mapping[str, Any]]
) -> None:
    """Record the batch a missing day partition refused, for :func:`partition_health`."""
    global _last_partition_gap
    _last_partition_gap = PartitionGap(
        host_id=host_id,
        source_id=source_id,
        days=_partition_gap_days(values),
        lines=len(values),
        detected_at=_utc_now(),
    )


def _clear_partition_gap() -> None:
    """Forget the last gap: the store's latest insert landed in a partition."""
    global _last_partition_gap
    _last_partition_gap = None


# --------------------------------------------------------------------------- search


async def search(
    session: AsyncSession,
    *,
    host_id: str | None = None,
    source_id: int | None = None,
    q: str | None = None,
    level: str | None = None,
    start: datetime | None = None,
    stop: datetime | None = None,
    limit: int = 100,
    cursor: str | None = None,
) -> tuple[list[LogEntryRead], str | None]:
    """Return one page of stored lines and the cursor that continues it.

    Rows are ordered ``ts DESC, id DESC`` — newest first, with the identity
    breaking ties inside one instant, which makes the order total so a page
    boundary falls between two rows and never inside a group of equal
    timestamps. ``limit`` is the page size, and this function clamps it to
    :data:`MIN_LIMIT`-:data:`MAX_LIMIT` (1-500, plan 0.7.3) as its own defensive bound:
    ``GET /api/v1/logs`` declares that same window on the query parameter and refuses an
    out-of-range value with a 422 naming ``limit``, so the clamp here only bounds a direct
    caller that never passed through the route's validation.

    A page is bounded in rows and in message bytes. ``limit`` names the rows the
    database may return, and the page keeps the longest in-order prefix of them
    whose messages total at most :data:`MAX_PAGE_MESSAGE_BYTES` UTF-8 bytes. The
    first row is always kept, so a page always makes progress even if one
    message were larger than the ceiling. An ordinary line of a few hundred
    bytes never reaches the ceiling, so a 500-row page of them comes back whole;
    a page of near-cap lines is cut short and the cursor continues from the last
    row it kept.

    ``q`` is a free-text search: an empty or whitespace-only term skips the
    full-text predicate entirely, so ``GET /logs`` with no query lists recent
    lines rather than matching nothing. ``level``, ``host_id``, ``source_id`` and
    the half-open window ``[start, stop)`` on ``ts`` are plain equality and range
    filters. A query that matches nothing answers ``([], None)`` — an empty page,
    never an error (plan 0.4.8).

    ``cursor`` is the opaque value the previous page returned.
    :func:`app.security.allowlist.validate_cursor` decodes it and raises
    ``invalid_cursor`` for anything this API did not issue; the page predicate is
    the row comparison ``(ts, id) < (cursor_ts, cursor_id)``, which is exactly
    "every row after the one the cursor names" under the ordering above.
    ``next_cursor`` is produced whenever rows may still follow the page the
    caller received: when the database returned a full page of ``limit`` rows, or
    when the byte ceiling trimmed rows out of the page the database returned. It
    names the last row *returned* — the last row kept, not the last row fetched —
    so a trimmed page resumes exactly where it stopped with no gap and no
    duplicate. Only a page that returned every matching row carries ``None``.

    ``log_sources`` is outer joined to render the source's name. The join is on
    ``source_id`` and ``host_id``, and a line whose source row is gone still
    renders — with the source id as its name — because the table has no foreign
    key on purpose (plan 0.7.2).
    """
    page_size = max(MIN_LIMIT, min(MAX_LIMIT, int(limit)))
    statement = (
        select(
            LogEntry.id,
            LogEntry.ts,
            LogEntry.host_id,
            LogEntry.source_id,
            LogSource.name.label("source_name"),
            LogEntry.level,
            LogEntry.message,
        )
        .select_from(LogEntry)
        .outerjoin(
            LogSource,
            and_(LogSource.id == LogEntry.source_id, LogSource.host_id == LogEntry.host_id),
        )
    )
    if host_id is not None:
        statement = statement.where(LogEntry.host_id == host_id)
    if source_id is not None:
        statement = statement.where(LogEntry.source_id == source_id)
    if level is not None:
        statement = statement.where(LogEntry.level == _search_level(level))
    if start is not None:
        statement = statement.where(LogEntry.ts >= _aware(start, "start"))
    if stop is not None:
        statement = statement.where(LogEntry.ts < _aware(stop, "stop"))
    term = (q or "").strip()
    if term:
        statement = statement.where(_full_text_predicate(term))
    if cursor is not None:
        cursor_ts, cursor_id = validate_cursor(cursor)
        statement = statement.where(tuple_(LogEntry.ts, LogEntry.id) < (cursor_ts, cursor_id))
    statement = statement.order_by(LogEntry.ts.desc(), LogEntry.id.desc()).limit(page_size)

    rows = (await session.execute(statement)).all()
    # Keep an in-order prefix whose message text fits the page ceiling, always
    # keeping the first row so a page makes progress.
    kept: list[Any] = []
    page_message_bytes = 0
    for row in rows:
        message_bytes = len(row.message.encode("utf-8"))
        if kept and page_message_bytes + message_bytes > MAX_PAGE_MESSAGE_BYTES:
            break
        page_message_bytes += message_bytes
        kept.append(row)
    items = [
        LogEntryRead(
            id=row.id,
            ts=row.ts,
            host_id=row.host_id,
            source=row.source_name if row.source_name is not None else str(row.source_id),
            level=row.level,
            message=row.message,
        )
        for row in kept
    ]
    next_cursor: str | None = None
    # A cursor follows whenever the caller has not seen every matching row: a full
    # page of ``page_size`` rows may have more behind it, and a page the ceiling
    # trimmed left rows of the fetched page behind it — whether or not the database
    # returned a full page. Omitting the cursor on a trimmed page would drop those
    # rows from the walk with no error to say so.
    if len(rows) == page_size or len(kept) < len(rows):
        last = kept[-1]
        next_cursor = encode_cursor(last.ts, last.id)
    return items, next_cursor


# --------------------------------------------------------------------------- partitions


def _as_day(value: date | datetime) -> date:
    """Return the UTC day ``value`` names, refusing anything that is not a date.

    An aware datetime is converted to UTC before its day is taken, because a
    partition covers a UTC day and reading the local day of a timestamp hours away
    from midnight would file it under the wrong table. A naive datetime is read as
    UTC, matching how the store treats a timestamp that carries no zone.
    """
    if isinstance(value, datetime):
        return value.astimezone(UTC).date() if value.tzinfo is not None else value.date()
    if isinstance(value, date):
        return value
    _fail(ErrorCode.validation_error, _DAY_RULE)


async def ensure_partition(session: AsyncSession, day: date) -> None:
    """Make sure the day partition of ``day`` exists.

    ``SELECT ensure_log_partition(:day)`` is the one way a partition is created
    (plan 0.4.4): the function is defined by migration ``0002`` and creates the
    table only when it is absent, so calling this twice for the same day is a
    no-op rather than an error. The partition maintenance worker calls it for
    tomorrow ahead of midnight, and the ingest path never creates a partition
    itself — a missing one is a defect the operator must see.
    """
    resolved = _as_day(day)
    statement = text(_ENSURE_PARTITION_SQL).bindparams(bindparam("day", value=resolved, type_=Date))
    await session.execute(statement)


async def partition_name(session: AsyncSession, day: date) -> str:
    """Return the database's own name for the day partition covering ``day``.

    The name comes from ``log_partition_name(:day)``, the SQL function migration
    ``0002`` installs, rather than from formatting in Python: the migration calls
    that function the only place the convention is derived, so creation, retention
    and the maintenance worker's catalog comparison cannot disagree about what a
    day's partition is called. The day is bound as a ``Date`` parameter, never
    interpolated.
    """
    resolved = _as_day(day)
    statement = text(_PARTITION_NAME_SQL).bindparams(bindparam("day", value=resolved, type_=Date))
    return str((await session.execute(statement)).scalar_one())


async def partition_names(session: AsyncSession) -> tuple[str, ...]:
    """Return the names of the day partitions currently attached to ``log_entries``.

    This module is the only reader of the partitioned table, so callers such as
    the partition maintenance worker ask it for the catalog instead of querying
    ``pg_inherits`` themselves. The tuple is ordered by name and is the set the
    worker compares today's and tomorrow's partition name against; it is read once
    per tick so the decision and the repair come from the same view of the catalog.
    """
    return tuple(await _partition_names(session))


async def drop_expired(
    session: AsyncSession,
    retention_days: int | None = None,
    *,
    now: datetime | None = None,
) -> int:
    """Drop the day partitions older than the retention window; return how many.

    ``retention_days`` defaults to ``settings.log_retention_days`` (14, from
    ``FLEETVIEW_LOG_RETENTION_DAYS``, plan 0.4.4). A partition is dropped when its
    day is earlier than ``today - retention_days``, so the boundary day itself is
    kept: with 14 days of retention on the 20th, the 6th survives and the 5th
    goes. Rows are never deleted, and nothing but a day partition of
    ``log_entries`` is ever touched — no configuration table loses a row because
    a log aged out.

    Every child name is matched against ``^log_entries_[0-9]{8}$`` before it is
    used, and the identifier is the only thing this module interpolates into
    SQL. A child of ``log_entries`` with any other name is a table nobody
    expected: it is logged and refused with ``validation_error`` rather than
    dropped, because dropping the wrong table is not a recoverable mistake.
    """
    days = get_settings().log_retention_days if retention_days is None else retention_days
    if isinstance(days, bool) or not isinstance(days, int) or days < 0:
        _fail(ErrorCode.validation_error, _RETENTION_RULE)
    today = (_utc_now() if now is None else _aware(now, "now")).date()
    cutoff = today - timedelta(days=days)

    dropped = 0
    for name in await _partition_names(session):
        if _partition_day(name) < cutoff:
            await session.execute(text(f'DROP TABLE IF EXISTS "{name}"'))
            dropped += 1
    if dropped:
        logger.info("dropped %d expired log partitions, retention_days=%d", dropped, days)
    return dropped


async def _partition_names(session: AsyncSession) -> list[str]:
    """Return the day partitions of the ``log_entries`` the search path resolves to."""
    result = await session.execute(
        text(_CHILD_PARTITIONS_SQL).bindparams(
            bindparam("parent", value=_LOG_ENTRIES_TABLE, type_=String)
        )
    )
    return [str(name) for name in result.scalars().all()]


def _partition_day(name: str) -> date:
    """Return the day a ``log_entries_YYYYMMDD`` partition covers, else raise."""
    matched = _PARTITION_NAME_RE.fullmatch(name)
    if matched is None:
        logger.error("refusing to drop %r: it is not a log_entries_<YYYYMMDD> partition", name)
        _fail(ErrorCode.validation_error, _PARTITION_RULE)
    try:
        return datetime.strptime(matched.group(1), "%Y%m%d").date()
    except ValueError:
        logger.error("refusing to drop %r: its date is not a calendar day", name)
        _fail(ErrorCode.validation_error, _PARTITION_RULE)


# --------------------------------------------------------------------------- UI read helper


async def log_sources_for_host(
    session: AsyncSession,
    host_id: str,
    *,
    sizes: Mapping[int, int] | None = None,
    limit: int | None = None,
) -> list[LogSourceRead]:
    """Return the log sources configured for a host, ordered by name.

    This is what ``GET /hosts/{id}/log-sources`` and the host detail screen read,
    so the router stays a projection of the table. ``sizes`` maps a source id to
    the file size the agent last reported for it; that number has no column —
    the agent's inventory is what carries it — so the caller passes it in and a
    source the host has not reported since configuration renders with
    ``last_seen_size`` ``None``. ``limit`` bounds the number of sources returned;
    ``None`` leaves the query unbounded.
    """
    rows = (
        await session.execute(
            select(
                LogSource.id,
                LogSource.name,
                LogSource.path,
                LogSource.allowed_root,
                LogSource.enabled,
            )
            .where(LogSource.host_id == host_id)
            .order_by(LogSource.name, LogSource.id)
            .limit(limit)
        )
    ).all()
    known_sizes = sizes or {}
    return [
        LogSourceRead(
            id=row.id,
            name=row.name,
            path=row.path,
            allowed_root=row.allowed_root,
            enabled=row.enabled,
            last_seen_size=known_sizes.get(row.id),
        )
        for row in rows
    ]
