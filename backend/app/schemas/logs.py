"""Log search, stored-line and live-tail contracts, plus the agent batch aliases.

Four shapes make up the log API surface: :class:`LogEntryRead` is one stored
``log_entries`` row as a search result returns it, :class:`LogSearchResponse`
is the page ``GET /api/v1/logs`` answers with, :class:`LogTailFrame` is one
frame of ``WS /api/v1/logs/tail``, and :class:`LogBackfillResponse` is what the
operator-initiated backfill ``POST /api/v1/hosts/{id}/log-sources/{sid}/read``
answers with — the agent's ``logs.read`` stream relayed as lines (plan 0.4.3,
plan 0.7.5). The agent's ``POST /api/v1/agent/logs`` body is defined in
:mod:`app.schemas.agent` and re-exported here under the names the service and
the router are written against.

This module imports :mod:`app.schemas.common` and :mod:`app.schemas.agent`
only. ``agent.py`` imports nothing but ``common``, so the graph stays acyclic
and ``import app.schemas.logs`` needs no configuration to succeed.

No field here is treated as secret-carrying, and none can be: a log line may
legitimately contain anything a service printed, up to and including a
credential, a token or a connection string. That is why the store caps a line's
size and never interprets its content — it is data the operator asked to see,
not a value the control plane derives meaning from.
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from app.schemas.agent import AgentLogBatch, AgentLogLine
from app.schemas.common import ULID, UtcDatetime

__all__ = [
    "LogBackfillLine",
    "LogBackfillRequest",
    "LogBackfillResponse",
    "LogBatchIn",
    "LogEntryRead",
    "LogLineIn",
    "LogSearchResponse",
    "LogTailFrame",
]

# The cap on a stored line's message, matching the store-side limit (plan
# 0.4.8): a line the agent shipped is one the store holds whole, so a search
# result can never carry more than the column can. It is the same 65 536
# characters ``AgentLogLine.message`` enforces at the ingest boundary.
_MESSAGE_MAX_CHARS = 65_536


class LogEntryRead(BaseModel):
    """One stored log line, as ``GET /api/v1/logs`` returns it.

    The fields are the ones the dashboard's ``LogEntry`` interface reads (plan
    0.7.3). A stored line is immutable — retention drops whole day partitions
    rather than editing or deleting rows (plan 0.7.2) — so this is a read
    contract only and there is no create shape here.

    ``id`` is the bigint identity column as a JSON number. ``source`` is the
    **name** of the ``log_sources`` row, not its id: the search joins the
    source by ``source_id`` so the operator reads the source they configured.
    ``level`` stays a plain ``str`` because a level is a heuristic parse of the
    line with an ``info`` fallback (plan 0.4.8), and a line in an unusual
    format must still render instead of failing a read. ``message`` is capped
    at 65 536 characters, the store-side cap.

    A log line may hold a password in a stack trace or a token in a URL; it is
    stored capped and never interpreted, and the application log never repeats
    it. No field on this model is a secret the control plane owns.
    """

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    id: int
    ts: UtcDatetime
    host_id: ULID
    # The log_sources.name joined by source_id — never the source id itself.
    source: str
    # Heuristic parse with an `info` fallback, so it is deliberately not a Literal.
    level: str
    message: str = Field(max_length=_MESSAGE_MAX_CHARS)


class LogSearchResponse(BaseModel):
    """Response of ``GET /api/v1/logs``: one page of stored lines and its cursor.

    Rows are ordered ``ts DESC, id DESC`` — the order the ``(host_id, ts DESC,
    id DESC)`` index serves a host-scoped page in. ``next_cursor`` is the opaque base64url
    ``(ts, id)`` of the previous page's last row, produced by
    ``app.security.allowlist.encode_cursor``; the client passes it back
    verbatim, and decoding, tamper detection and the ``(ts, id) < (...)``
    predicate belong to the service, which raises ``invalid_cursor`` for a
    cursor it cannot decode. ``next_cursor is None`` means the page returned
    was the last one.

    ``items == []`` with ``next_cursor is None`` is the correct answer to a
    query that matched nothing: a 200 with an empty page, never a 404 and never
    a 500 (plan 0.4.8).
    """

    model_config = ConfigDict(extra="forbid")

    items: list[LogEntryRead] = []
    next_cursor: str | None = None


class LogTailFrame(BaseModel):
    """One server-to-browser frame on ``WS /api/v1/logs/tail``.

    ``log`` frames carry the lines stored since the previous frame, batched at
    500 ms so a busy source does not emit one frame per line (plan 0.4.5). When
    a subscriber falls behind, the excess is coalesced rather than queued: the
    notice is a ``log`` frame with ``lines == []`` and ``dropped`` set to the
    number of lines discarded, which the client renders as "N lines dropped"
    instead of the server growing a buffer per socket (plan 0.4.5).

    ``end`` closes the stream: it carries ``lines == []`` and the router then
    closes the socket with code ``1000``. ``reason`` says why, and
    ``source removed`` is the case an administrator produces by deleting or
    disabling the source the ticket was minted for (plan 0.4.8); it is carried
    here because ``routes_logs`` sends it in the frame alongside the close.

    ``pause`` and ``resume`` are the flow-control messages the browser sends on
    this socket; they belong to this closed set so the vocabulary of the socket
    is defined in one place, whichever direction a frame travels.
    """

    model_config = ConfigDict(extra="forbid")

    type: Literal["log", "pause", "resume", "end"]
    lines: list[LogEntryRead] = []
    # The "N lines dropped" notice on a coalesced `log` frame; None when nothing
    # was dropped.
    dropped: int | None = Field(default=None, ge=0)
    # Why an `end` frame closed the stream, e.g. "source removed".
    reason: str | None = None


class LogBackfillRequest(BaseModel):
    """Body of ``POST /api/v1/hosts/{id}/log-sources/{sid}/read``: one backfill window.

    ``from_offset`` is the byte position in the source's file the window starts
    at; 0 reads from the beginning. ``limit_lines`` is the operator's page size
    and ``None`` leaves the agent's own ceiling (2000 lines) to bound the
    window; a larger value is clamped to that ceiling rather than refused, the
    same way the agent clamps every bound it receives as a ``logs.read``
    payload. No path travels here or in the frame: the source id names one
    configured ``log_sources`` row, and the agent re-checks its path against the
    host's own ``allowed_roots`` before opening it (plan 0.4.3).
    """

    model_config = ConfigDict(extra="forbid")

    from_offset: int = Field(default=0, ge=0)
    limit_lines: int | None = Field(default=None, ge=1)


class LogBackfillLine(BaseModel):
    """One line the agent read during a backfill, as its ``tailer.Line`` carries it.

    ``seq`` is the agent tailer's per-source ordinal — ordering and gap metadata
    rather than a deduplication key — ``ts`` the instant the line was read,
    ``level`` the agent's parse of the line (one of ``debug``, ``info``,
    ``warn``, ``error``, ``critical`` or ``fatal``) and ``message`` the line
    text, capped at the same 65 536 characters a stored line carries. A backfill
    is a read (plan 0.4.3): the lines are returned to the caller and never
    inserted into ``log_entries``, which has no dedupe key and would duplicate
    what the tailer already shipped.
    """

    model_config = ConfigDict(extra="forbid")

    seq: int
    ts: UtcDatetime
    # The agent's own level parse, deliberately not a Literal: `critical` and
    # `fatal` are spellings the tailer emits and the store folds to `error`.
    level: str
    message: str = Field(max_length=_MESSAGE_MAX_CHARS)


class LogBackfillResponse(BaseModel):
    """Response of ``POST /api/v1/hosts/{id}/log-sources/{sid}/read``: the lines read.

    ``count`` equals ``len(lines)``: the frames this side actually received. A
    frame the stream's bounded queue discarded while the reader fell behind is
    counted in ``dropped`` instead and never appears in ``lines``, so the two
    numbers together account for what the host sent.
    """

    model_config = ConfigDict(extra="forbid")

    source_id: int
    lines: list[LogBackfillLine] = []
    count: int
    dropped: int = Field(default=0, ge=0)


# The agent's log-batch wire contract is defined in `app.schemas.agent`, which
# owns the shape — `extra="ignore"` there, because a newer agent may add fields
# behind the same `schema_version` and a backend that refused them would drop
# lines from a compatible agent. These aliases are plain assignments rather
# than subclasses so `LogLineIn` and `LogBatchIn` are the same types as the
# agent models, and they exist because `app.services.logs` and
# `app.api.routes_logs` are written against those names.
LogLineIn = AgentLogLine
LogBatchIn = AgentLogBatch
