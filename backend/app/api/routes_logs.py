"""Log search and the live log tail socket: ``GET /api/v1/logs`` and ``WS /api/v1/logs/tail``.

``app.main`` mounts this router under ``/api/v1``, so the two routes are the log surface
plan 0.7.3 publishes:

* ``GET /api/v1/logs`` (viewer+) searches stored lines ordered ``ts DESC, id DESC`` and
  answers one page as ``{items, next_cursor}``;
* ``WS /api/v1/logs/tail`` (operator+) relays one log source's live lines as batched
  ``log`` frames over a socket authenticated by the single-use ``logs`` ticket.

Why the handlers are thin
-------------------------
Every rule about a log line belongs to ``app.services.logs``: the ``tsvector`` query
(``websearch_to_tsquery('english', :q)``), the outer join to ``log_sources`` that renders
the source name, the ``ts DESC, id DESC`` order, the ``(ts, id)`` row-comparison cursor
that ``app.security.allowlist.validate_cursor`` decodes, the half-open ``[start, stop)``
window, the 1-500 page window ``app.services.logs.MIN_LIMIT``-``app.services.logs.MAX_LIMIT``
this route declares on ``limit``, the batching of the live tail, the bounded per-subscriber
queue with its ``dropped`` notice and the ``source removed`` ending when a source is
disabled or deleted. This module builds no SQL, no tsquery and no partition name, and it
never reports a removal to the tail fan-out: ``app.api.routes_hosts`` already calls
``app.services.logs.notify_source_removed`` when a source is disabled, repointed or its
host deleted, and the service owns the rest.

Filters
-------
A blank or whitespace-only string filter is read as absent, the convention
``app.api.routes_services`` and ``app.api.routes_deployments`` set, because ``?q=`` is
what a form or an HTTP client emits for a field left unset. ``level`` is passed through
verbatim: the service compares an unknown spelling as typed, so it matches no rows rather
than refusing the search. ``source_id`` is bounded to the positive signed 64-bit range at
the query parameter, so an id asyncpg could not bind is a request-validation ``422``
rather than a ``500``.

The window is never defaulted: an absent bound means unbounded, because
``app.services.logs.search`` expects ``start=None``/``stop=None`` for that. ``to`` is an
ISO-8601 timestamp and nothing else, because a relative end would anchor the window where
no operator could predict it. ``from`` is an ISO-8601 timestamp or one of the plan's
relative look-backs (``-30m``, ``-1h``, ``-24h``, ``-7d``), and that relative form is
resolved through ``app.influx.queries.parse_window``, which owns the look-back grammar, its
unit table and its 730-day ceiling. Only the look-back goes through that function:
``parse_window``'s six-hour default and its ceiling are the chart window's rules, so a
``to``-only search stays unbounded below and an absolute ISO ``from`` is taken as given
rather than capped, because applying them here would silently hide retained lines. A
naive timestamp is read as UTC, an unparseable one is ``422 invalid_range`` naming the
parameter and never echoing the rejected text, and a window with ``stop <= start`` is
refused the same way — the refusal ``app.api.routes_deployments`` gives for its own
window. ``limit`` is the exception: the query parameter declares the page window
``app.services.logs.MIN_LIMIT``-``app.services.logs.MAX_LIMIT`` (1-500), the same constant
the service holds, so a value outside it is a request-validation ``422`` naming the
parameter rather than a silently resized page; the default 100 is the service's own
default, and the service keeps clamping to that window as its defensive bound for a direct
caller that never passes through this route.

The cursor and its status code
------------------------------
``app.services.logs.search`` decodes the cursor through
``app.security.allowlist.validate_cursor``, whose refusal raises ``invalid_cursor`` at
``400``. This route answers it as the ``422`` every other refused request parameter of
the API answers with — the same re-raise ``app.api.routes_hosts`` applies to
``validate_log_path`` — keeping the service's code, message and details and echoing no
part of the cursor text.

The tail socket
---------------
``WS /api/v1/logs/tail`` authenticates with the single-use ``logs`` ticket of plan 0.4.5
minted by ``POST /api/v1/stream/tickets`` for a ``(host_id, source_id)`` pair, and
re-checks the ``operator`` role plan 0.7.3 gives the surface. The ticket dependency runs
before the handshake is accepted and refuses a missing, spent or expired ticket with
``4401`` and a ticket of another user, another surface, another parameter set or a lower
role with ``4403``; it canonicalises the pair through ``app.schemas.auth.TicketRequest``,
so ``source_id=007`` and ``7`` name the same source.

After the accept the handler:

1. verifies the source exists for that host and is enabled, in a short-lived
   ``session_scope()`` released before the tail starts — the handshake's request session
   belongs to the ticket dependency and no pooled connection is held for the life of the
   socket. A missing, another host's or a disabled source is one ``end`` frame with
   reason ``source removed`` followed by close ``1000``;
2. relays ``app.services.logs.tail_frames`` unchanged, serialising each frame with
   ``exclude_none`` so ``dropped`` and ``reason`` are omitted when they are not set;
3. runs a concurrent reader for the browser's ``pause`` and ``resume`` frames. While
   paused the relay keeps draining the generator instead of buffering it, so a paused
   browser cannot grow a server buffer, and it discards nothing silently: the lines of
   every ``log`` frame it skipped, plus any ``dropped`` count the service itself
   reported, are coalesced into one ``log`` frame with ``lines == []`` and ``dropped``
   set — plan 0.4.5's "N lines dropped" notice — sent as soon as the browser resumes,
   without waiting for a next line an idle source may not send for a long time, and
   ahead of the terminal ``end`` frame. That ``end`` frame is still sent while paused: it
   carries no lines and is the one frame that says why the socket is closing. A client
   frame that is not a ``LogTailFrame`` — malformed JSON, another type, an unknown
   member — is ignored without closing the socket;
4. invents no heartbeat: the 20 s heartbeat published for this socket is uvicorn's
   protocol-level WebSocket ping, the same rule ``app.api.routes_deployments`` records for
   its progress socket.

Close semantics: ``1000`` after the ``end`` frame, ``1000`` when the client goes away, and
``1011`` after a warning record when the relay or the source check fails unexpectedly. A
client that has already disconnected is never sent a close frame: the ASGI server refuses a
close on a connection it has recorded as closed, so the handler ends quietly instead. The
handler runs the relay and the reader concurrently and stops as soon as either finishes,
so a client disconnect ends the handler at once rather than leaving the relay blocked
awaiting a line; it then cancels and awaits both tasks and closes the generator through
``contextlib.aclosing`` so the service's subscription is released immediately.

Nothing here logs a log line's message or any part of it: a line is the operator's data
and may hold a credential. The records this module writes carry the host id, the source
id, frame counts, error codes and — for an unexpected failure that would otherwise be
undiagnosable — the exception class and its message after ``app.settings.redact`` and
bounded; no error raised here repeats request text.

No user rules govern this file (plan 0.12 records that none were provided).
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncGenerator
from contextlib import aclosing
from datetime import UTC, datetime
from typing import Annotated, Final, cast

from fastapi import APIRouter, Depends, Query, WebSocket
from pydantic import ValidationError
from sqlalchemy import select
from starlette.websockets import WebSocketDisconnect, WebSocketState

from app.api.deps import (
    SEARCH_LIMIT,
    SessionDep,
    ViewerDep,
    log_tail_params,
    rate_limit,
    ticket_dependency,
)
from app.db.models import LogSource
from app.db.session import session_scope
from app.influx.queries import parse_window
from app.schemas.common import AppError, ErrorCode, ErrorEnvelope
from app.schemas.logs import LogSearchResponse, LogTailFrame
from app.security.tickets import Ticket, TicketResource
from app.services import logs
from app.settings import redact

__all__ = ["router"]

logger = logging.getLogger(__name__)

router = APIRouter(tags=["logs"])

# The largest id `log_sources.id` can hold: the column is a signed 64-bit bigint, and a
# larger number cannot be bound for a comparison without a driver error.
_MAX_SOURCE_ID: Final[int] = (1 << 63) - 1

# Browser socket close codes. `1000` is the normal close after the `end` frame or when the
# client goes away, and `1011` is an unexpected failure the client cannot act on.
_CLOSE_NORMAL: Final[int] = 1000
_CLOSE_UNEXPECTED: Final[int] = 1011

# The reason an `end` frame carries when the source the ticket names is gone or disabled.
_SOURCE_REMOVED_REASON: Final[str] = "source removed"

# Rule statements. Neither interpolates a caller's value: a rejected filter is request text
# and the API never echoes one (plan 0.14.1, the allowlist rule).
_RANGE_RULE: Final[str] = "the requested window ends before it starts"

# An unexpected failure's diagnostic is bounded so a verbose or hostile driver message
# cannot grow the record; the bound matches app.services.actions and app.agent_hub.registry.
_MAX_ERROR_CHARS: Final[int] = 300


# ------------------------------------------------------------------------------- helpers


def _filter_value(raw: str | None) -> str | None:
    """Return ``raw`` as a filter value, or ``None`` when the parameter carries nothing.

    An empty or whitespace-only value is read as an absent filter rather than as a value
    to match: ``?host_id=`` is what an HTML form and several HTTP clients emit for a field
    left unset, and answering it as a filter would tell an operator the search matched
    nothing when the query simply named nothing.
    """
    if raw is None:
        return None
    value = raw.strip()
    return value or None


def _parse_moment(raw: str | None, parameter: str) -> datetime | None:
    """Parse one ``from``/``to`` filter as an aware UTC instant, or ``None`` when absent.

    The accepted spelling is the ISO-8601 one the API itself emits: a trailing ``Z`` or a
    numeric offset is honoured and a naive value is read as UTC rather than as the
    server's local time, the rule :func:`app.influx.queries.parse_window` applies to the
    same two parameter names. A blank value is read as an absent bound. Anything else is
    ``invalid_range`` at ``422`` naming the parameter; the rejected text is never echoed,
    because it is caller-supplied and its only other destination would be a log line.
    """
    text = None if raw is None else raw.strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as error:
        raise AppError(
            code=ErrorCode.invalid_range,
            message=f"the {parameter} parameter is not an ISO-8601 timestamp",
            status_code=422,
            details={"parameter": parameter},
        ) from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _parse_lower_bound(raw: str | None) -> datetime | None:
    """Parse the ``from`` filter: an ISO-8601 instant or one of the plan's relative forms.

    "What was logged in the last hour" is the question a log search is read to answer, so
    ``from`` takes the relative look-backs the rest of the API takes (``-30m``, ``-1h``,
    ``-24h``, ``-7d``) as well as an instant. :func:`app.influx.queries.parse_window` owns
    that vocabulary — its grammar, its unit table and its 730-day ceiling — for every other
    ``from`` parameter, so a look-back is resolved through that function instead of a second
    copy of the table here, and the two cannot drift apart.

    The ISO attempt runs first so that an instant keeps its own reading, and a value that is
    neither an instant nor a look-back falls through to ``parse_window``'s ``invalid_range``,
    which for a non-relative value is the same "not an ISO-8601 timestamp" refusal the ISO
    attempt raised — or, when the look-back itself is out of range, the refusal that names
    the ceiling. A blank value is an absent bound, leaving that end of the window open; this
    route applies no default window width. ``to`` remains an instant: a relative end would
    anchor the window where no operator could predict it.
    """
    text = _filter_value(raw)
    if text is None:
        return None
    try:
        return _parse_moment(text, "from")
    except AppError:
        # ``parse_window`` resolves the look-back against its reference instant and also owns
        # the ceiling; the pair it answers is not this route's window, which leaves the end
        # the caller did not name open, so only its start is taken.
        reference = datetime.now(UTC)
        start, _stop = parse_window(text, reference.isoformat(), now=reference)
        return start


async def _close_quietly(websocket: WebSocket, code: int) -> None:
    """Close an accepted socket with ``code``, tolerating a peer that is already gone.

    A socket whose client disconnect the reader already took, or whose send already failed
    on a vanished peer, is skipped: its Starlette state is ``DISCONNECTED`` and the ASGI
    server answers a close frame on a closed connection with an exception instead of a
    frame. The remaining race — a browser that disappears while the close is in flight —
    raises ``WebSocketDisconnect`` from the close itself, which is caught here. Neither is
    a failure worth a traceback: the socket is gone either way.
    """
    if (
        websocket.client_state is WebSocketState.DISCONNECTED
        or websocket.application_state is WebSocketState.DISCONNECTED
    ):
        return
    try:
        await websocket.close(code=code)
    except WebSocketDisconnect:
        return


async def _send_frame(websocket: WebSocket, frame: LogTailFrame, flow: _TailFlow) -> None:
    """Serialise ``frame`` onto the socket and count it.

    ``exclude_none`` keeps the optional members out of the wire frame: a ``log`` frame
    carries ``dropped`` only when the service counted drops, and an ``end`` frame carries
    ``reason`` only when it named one — the union ``frontend/src/api/types.ts`` declares.
    """
    await websocket.send_json(frame.model_dump(mode="json", exclude_none=True))
    flow.frames_sent += 1


def _client_frame_type(text: str) -> str | None:
    """Return the frame type of one browser message, or ``None`` when it is not a frame.

    The browser's vocabulary is the closed one ``app.schemas.logs.LogTailFrame`` declares,
    so a message that is not JSON, not an object of that shape or carries a member the
    model forbids is ignored rather than treated as a protocol error.
    """
    try:
        payload = json.loads(text)
        frame = LogTailFrame.model_validate(payload)
    except (ValueError, ValidationError):
        return None
    return frame.type


async def _source_is_enabled(host_id: str, source_id: int) -> bool:
    """Return whether ``source_id`` exists for ``host_id`` and is enabled.

    A session of the stream's own, released before the tail starts: the handshake's
    request session belongs to the ticket dependency, and a tail may live for hours.
    """
    async with session_scope() as session:
        found = await session.scalar(
            select(LogSource.id).where(
                LogSource.id == source_id,
                LogSource.host_id == host_id,
                LogSource.enabled.is_(True),
            )
        )
    return found is not None


def _error_detail(error: BaseException) -> str:
    """Return an exception's class and its redacted message, bounded for a log record.

    An unexpected failure in the relay is otherwise undiagnosable: the handler catches
    every exception the driver can raise, and a record naming only the host, the source
    and the internal error code reads the same whether the network dropped or the query
    was malformed. The class name says which failure it was and the message says what
    happened. The record-scrubbing filter does redact every non-standard record member —
    this one included, beside the message, the arguments, the traceback and the stack
    text — so ``app.settings.redact`` here is the call site's own net, and the cut to
    ``_MAX_ERROR_CHARS`` is the bound the filter does not apply, keeping a verbose or
    hostile driver message from growing the record.
    """
    return redact(f"{type(error).__name__}: {error}").strip()[:_MAX_ERROR_CHARS]


# ------------------------------------------------------------------------ the tail relay


class _TailFlow:
    """The flow-control state and frame count the relay and the client reader share.

    ``paused`` is set by a ``pause`` frame and cleared by ``resume``, and ``resumed``
    carries the same transition as an event the relay can wait on: the relay keeps
    draining the service's generator while paused — a paused browser must not grow a
    server buffer — but the event wakes it the moment the browser resumes, so the
    coalesced notice does not wait for a line an idle source may never send.
    ``pending_dropped`` counts the lines skipped while paused (and any drop count the
    service reported on a frame that was skipped), which the relay reports as one
    notice on resume or ahead of the terminal ``end`` frame. ``frames_sent`` counts the
    frames that reached the socket, the notice included, which is the only number the
    closing record reports.
    """

    __slots__ = ("frames_sent", "paused", "pending_dropped", "resumed")

    def __init__(self) -> None:
        self.paused: bool = False
        # A stream that has never been paused is ready for frames, so the event starts
        # set: `pause` clears it and `resume` sets it again, alongside `paused`.
        self.resumed: asyncio.Event = asyncio.Event()
        self.resumed.set()
        self.pending_dropped: int = 0
        self.frames_sent: int = 0


async def _next_frame(relay: AsyncGenerator[LogTailFrame, None]) -> LogTailFrame:
    """Await the generator's next frame, as the coroutine a pull task wraps.

    ``anext`` is awaited in a task of its own because the relay must be able to stop
    waiting for a line the moment the browser resumes, while the pending pull stays
    alive: cancelling it would throw into the service's generator and tear the
    subscription down.
    """
    return await anext(relay)


async def _wait_while_paused(flow: _TailFlow, pull: asyncio.Task[LogTailFrame]) -> bool:
    """Wait while the browser is paused for ``pull`` to finish or the browser to resume.

    Returns ``True`` when ``pull`` finished, so the frame it holds is a paused frame the
    relay accounts for, and ``False`` when a ``resume`` arrived first. Racing the pending
    pull against the resume event is what lets the coalesced notice go out the moment the
    browser resumes, even when the source is idle and no line is on its way. The resume
    waiter is always cancelled and awaited, so a paused relay that ends early leaves no
    task behind.
    """
    resume_wait = asyncio.create_task(flow.resumed.wait())
    try:
        done, _pending = await asyncio.wait(
            {pull, resume_wait}, return_when=asyncio.FIRST_COMPLETED
        )
    finally:
        resume_wait.cancel()
        await asyncio.gather(resume_wait, return_exceptions=True)
    return pull in done


async def _send_dropped_notice(websocket: WebSocket, flow: _TailFlow) -> None:
    """Send the coalesced "N lines dropped" notice and reset the pending count.

    One ``log`` frame with no lines and ``dropped`` set to the total the browser missed
    while paused: the same frame ``app.services.logs.tail_frames`` emits for its own
    queue overflow (plan 0.4.5), so the socket's message set stays the ``log`` batch
    plan 0.7.3 publishes and the client renders one notice for the whole gap. Nothing is
    sent when no line was lost.
    """
    dropped = flow.pending_dropped
    if not dropped:
        return
    flow.pending_dropped = 0
    await _send_frame(websocket, LogTailFrame(type="log", dropped=dropped), flow)


async def _relay_frames(
    websocket: WebSocket, host_id: str, source_id: int, flow: _TailFlow
) -> None:
    """Send the service's tail frames until it ends, coalescing what a pause skipped.

    ``app.services.logs.tail_frames`` is the whole batching and backpressure contract:
    this loop sends each frame it yields unchanged and stops after the terminal ``end``.
    While the browser has paused the generator is still drained, but nothing drained is
    discarded silently: the lines of each skipped ``log`` frame, and any ``dropped``
    count the service reported on one, are added to ``flow.pending_dropped`` and leave
    as a single notice (plan 0.4.5) ahead of the next frame after a resume and ahead of
    the terminal ``end`` frame. The pending ``anext`` lives in one task across pause and
    resume and is cancelled and awaited here — inside the ``aclosing`` block — before
    the generator is closed, so closing the socket, a finished relay, an error or a
    cancelled task unsubscribes the queue at once and leaves no task behind.
    """
    frames = cast(AsyncGenerator[LogTailFrame, None], logs.tail_frames(host_id, source_id))
    async with aclosing(frames) as relay:
        pull: asyncio.Task[LogTailFrame] | None = None
        try:
            while True:
                if pull is None:
                    pull = asyncio.create_task(_next_frame(relay))
                if flow.paused:
                    # While paused a notice is owed as soon as the browser resumes, so
                    # the pending pull is raced against the resume event rather than
                    # waited on: an idle source must not hold the notice back.
                    if flow.pending_dropped and not await _wait_while_paused(flow, pull):
                        continue
                elif flow.pending_dropped:
                    # Resumed with lines lost: the notice goes out now, ahead of whatever
                    # the pending pull is waiting for.
                    await _send_dropped_notice(websocket, flow)
                    continue
                try:
                    frame = await pull
                except StopAsyncIteration:
                    # The generator ended without an `end` frame; what was skipped while
                    # paused is still reported before the socket closes.
                    await _send_dropped_notice(websocket, flow)
                    return
                pull = None
                if flow.paused:
                    # A pause that arrived while the pull was in flight: the frame is
                    # accounted rather than relayed, so no line is lost silently.
                    if frame.type == "end":
                        # The terminal `end` frame still reaches a paused browser: it
                        # carries no lines and is the one frame that says why the socket
                        # is closing, so the notice goes out ahead of it.
                        await _send_dropped_notice(websocket, flow)
                        await _send_frame(websocket, frame, flow)
                        return
                    flow.pending_dropped += len(frame.lines) + (frame.dropped or 0)
                    continue
                await _send_dropped_notice(websocket, flow)
                await _send_frame(websocket, frame, flow)
                if frame.type == "end":
                    return
        finally:
            if pull is not None:
                pull.cancel()
                await asyncio.gather(pull, return_exceptions=True)


async def _read_client_frames(websocket: WebSocket, flow: _TailFlow) -> None:
    """Apply the browser's ``pause`` and ``resume`` frames until the client goes away.

    Returns on the disconnect message, which is what ends the handler at once: the relay
    may be blocked waiting for a line that never comes, so the disconnect cannot be left
    for it to notice. Every other frame that is not a pause or a resume — a malformed
    message, an unknown member, a type that only travels outbound — is ignored without
    closing the socket.
    """
    while True:
        message = await websocket.receive()
        if message["type"] == "websocket.disconnect":
            return
        text = message.get("text")
        if not isinstance(text, str):
            continue
        kind = _client_frame_type(text)
        if kind == "pause":
            flow.paused = True
            flow.resumed.clear()
        elif kind == "resume":
            flow.paused = False
            flow.resumed.set()


async def _run_tail(websocket: WebSocket, host_id: str, source_id: int, flow: _TailFlow) -> None:
    """Relay frames and read client flow-control frames until either side finishes.

    Whichever task completes first ends the socket: the relay after the ``end`` frame (or
    a disconnect raised by its send), the reader on a client disconnect. The other task
    is cancelled and awaited, so no task outlives the handler and the relay's generator is
    closed through its ``aclosing`` block.
    """
    relay = asyncio.create_task(_relay_frames(websocket, host_id, source_id, flow))
    reader = asyncio.create_task(_read_client_frames(websocket, flow))
    try:
        done, _pending = await asyncio.wait({relay, reader}, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
    finally:
        for task in (relay, reader):
            task.cancel()
        await asyncio.gather(relay, reader, return_exceptions=True)


# ---------------------------------------------------------------------------- log routes


@router.get(
    "/logs",
    response_model=LogSearchResponse,
    summary="Search stored log lines",
    responses={
        422: {
            "model": ErrorEnvelope,
            "description": (
                "The from/to window is unparseable, inverted or empty, `from` is a look-back "
                "outside the supported vocabulary or ceiling, `limit` is not an integer or is "
                "outside 1-500, or the cursor is not one this API issued."
            ),
        },
    },
)
async def search_logs(
    session: SessionDep,
    _viewer: ViewerDep,
    _rate_limit: None = Depends(rate_limit(*SEARCH_LIMIT, key="user")),
    host_id: Annotated[
        str | None,
        Query(description="Restrict the page to one host (a host ULID)."),
    ] = None,
    source_id: Annotated[
        int | None,
        Query(
            ge=1,
            le=_MAX_SOURCE_ID,
            description="Restrict the page to one log source (a log_sources.id).",
        ),
    ] = None,
    q: Annotated[
        str | None,
        Query(description="Free-text search term; blank means no full-text predicate."),
    ] = None,
    level: Annotated[
        str | None,
        Query(description="Restrict the page to one stored level (debug, info, warn, error)."),
    ] = None,
    from_: Annotated[
        str | None,
        Query(
            alias="from",
            description=(
                "Oldest line of the window, as an ISO-8601 timestamp or a relative look-back "
                "such as -1h or -24h."
            ),
        ),
    ] = None,
    to: Annotated[
        str | None,
        Query(
            description="Exclusive end of the window, as an ISO-8601 timestamp.",
        ),
    ] = None,
    limit: Annotated[
        int,
        Query(
            ge=logs.MIN_LIMIT,
            le=logs.MAX_LIMIT,
            description="Page size in rows, 1-500; defaults to 100.",
        ),
    ] = 100,
    cursor: Annotated[
        str | None,
        Query(description="The opaque next_cursor of the previous page, passed back verbatim."),
    ] = None,
) -> LogSearchResponse:
    """Return one page of stored lines matching the caller's filters.

    The page itself is ``app.services.logs.search``: the ``tsvector`` predicate, the
    ``ts DESC, id DESC`` order, the ``(ts, id)`` cursor and the defensive 1-500 clamp are
    that function's, and this handler passes the caller's filters through unchanged apart
    from reading a blank value as absent and resolving a relative ``from`` look-back against
    the wall clock. ``limit`` is the one filter the query parameter bounds: it declares
    ``app.services.logs.MIN_LIMIT``-``app.services.logs.MAX_LIMIT`` (1-500), so a page size
    outside that window is a request-validation ``422`` naming ``limit`` before the handler
    runs, never a silently resized page. ``level`` is not pre-validated, so an unknown
    spelling matches no rows instead of being refused. An empty result is ``200`` with
    ``{"items": [], "next_cursor": null}``, never a 404 or a 500.

    The rate limit is the dependency and not a check in this body: sixty searches a minute
    per user (plan 0.7.3), refused ``429`` with ``Retry-After`` before any row is read.
    """
    start = _parse_lower_bound(from_)
    stop = _parse_moment(to, "to")
    if start is not None and stop is not None and stop <= start:
        # The same refusal `app.api.routes_deployments` gives an inverted window: the
        # window is half-open `[start, stop)`, so an end at or before the start names no
        # interval at all.
        raise AppError(code=ErrorCode.invalid_range, message=_RANGE_RULE, status_code=422)

    try:
        items, next_cursor = await logs.search(
            session,
            host_id=_filter_value(host_id),
            source_id=source_id,
            q=_filter_value(q),
            level=_filter_value(level),
            start=start,
            stop=stop,
            limit=limit,
            cursor=_filter_value(cursor),
        )
    except AppError as error:
        if error.code is not ErrorCode.invalid_cursor:
            raise
        # `validate_cursor` raises `invalid_cursor` at 400; the route answers a refused
        # request parameter with the 422 the rest of the API uses, keeping the service's
        # code, message and details.
        raise AppError(
            code=error.code,
            message=error.message,
            status_code=422,
            details=dict(error.details),
        ) from error
    return LogSearchResponse(items=items, next_cursor=next_cursor)


@router.websocket("/logs/tail")
async def tail_logs(
    websocket: WebSocket,
    _ticket: Annotated[
        Ticket,
        Depends(
            ticket_dependency(
                TicketResource.logs,
                params_builder=log_tail_params,
                required_role="operator",
            )
        ),
    ],
) -> None:
    """Relay one log source's live lines over the tail socket.

    The ticket dependency runs before the handshake is accepted: a missing, spent or
    expired ticket is refused ``4401``, and a ticket of another user, another surface or
    another ``(host_id, source_id)`` pair — or one whose user is no longer an operator —
    is refused ``4403``. The canonical pair the dependency validated is read again here,
    so a source that was disabled or deleted between the mint and the connect is answered
    with one ``end`` frame and a normal close rather than an empty socket.

    Frames come from ``app.services.logs.tail_frames``: it batches up to 200 lines or
    500 ms into a ``log`` frame, reports a queue overflow as a ``dropped`` notice and ends
    with ``source removed`` when an administrator disables or deletes the source. The
    router adds no buffer of its own: while the browser has paused the relay keeps
    draining the generator and counts every line it skips, then reports the total as one
    coalesced ``dropped`` notice when the browser resumes or ahead of the terminal ``end``
    frame, so a paused browser loses no line silently (plan 0.4.5). The terminal ``end``
    frame is sent before closing ``1000``. There is no application-level heartbeat:
    uvicorn sends the protocol-level ping every 20 s, the heartbeat plan 0.7.3 publishes
    for this socket. A client that goes away ends the handler quietly, and an unexpected
    failure closes ``1011`` after a warning carrying the host, the source and the code —
    and, for an exception this module did not raise itself, the exception class and its
    redacted, bounded message so the failure can be diagnosed. A log line's own message
    never reaches a record.
    """
    await websocket.accept()

    params = log_tail_params(websocket)
    host_id = params["host_id"]
    try:
        source_id = int(params["source_id"])
    except ValueError:
        # The dependency proved the pair parses before the accept; this is the defensive
        # path for a socket whose parameters stopped being a number.
        await _close_quietly(websocket, _CLOSE_NORMAL)
        return

    flow = _TailFlow()
    close_code = _CLOSE_NORMAL
    try:
        if await _source_is_enabled(host_id, source_id):
            await _run_tail(websocket, host_id, source_id, flow)
        else:
            end = LogTailFrame(type="end", reason=_SOURCE_REMOVED_REASON)
            await _send_frame(websocket, end, flow)
    except WebSocketDisconnect:
        close_code = _CLOSE_NORMAL
    except AppError as error:
        close_code = _CLOSE_UNEXPECTED
        logger.warning(
            "log tail failed",
            extra={"host_id": host_id, "source_id": source_id, "error_code": error.code.value},
        )
    except Exception as error:
        close_code = _CLOSE_UNEXPECTED
        logger.warning(
            "log tail failed",
            extra={
                "host_id": host_id,
                "source_id": source_id,
                "error_code": ErrorCode.internal_error.value,
                "error": _error_detail(error),
            },
        )
    logger.debug(
        "log tail closed",
        extra={
            "host_id": host_id,
            "source_id": source_id,
            "frames": flow.frames_sent,
            "close_code": close_code,
        },
    )
    await _close_quietly(websocket, close_code)
