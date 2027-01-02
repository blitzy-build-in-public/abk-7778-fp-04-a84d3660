"""Interactive shell sessions and the terminal's browser socket.

``app.main`` mounts this router under ``/api/v1``, so the two routes are the ones plan
0.7.3 publishes for the browser terminal:

* ``POST /api/v1/hosts/{id}/terminal/sessions`` (operator+) opens a shell on a host and
  mints the single-use ticket its socket presents, answering ``201`` with
  ``{session_id, ws_url, ticket, expires_at}``;
* ``WS /api/v1/terminals/{session_id}`` (session owner) relays the operator's frames to
  the host's PTY over the host's agent control channel and the PTY's output back to the
  browser.

Why the handlers are thin
-------------------------
Everything about a session is ``app.services.actions``: that module enforces the two
sessions per host ceiling (plan 0.4.3), refuses a role below ``operator``, mints the
ULID session id and the ticket bound to it, opens the ``pty.open`` stream on the host's
control channel, writes the ``terminal.session`` audit row with no keystroke content and
completes it with the duration and the reason the session ended (plan 0.7.1). Nothing
here builds a frame, reads a PTY or holds a host credential: ``terminal_input`` and
``terminal_resize`` turn a browser frame into the one ``pty.input`` or ``pty.resize``
operation it becomes, and the agent re-validates every value against its own
configuration (plan 0.4.3).

Two-hop authorisation of the socket
-----------------------------------
A browser cannot set request headers on a WebSocket handshake, so the socket is
authenticated twice over and both hops must agree (plan 0.4.5):

1. ``ticket_dependency(TicketResource.stream, required_role="operator")`` identifies the
   caller from the ``HttpOnly`` refresh cookie on the handshake, consumes the single-use
   ``?ticket=`` value for that user and re-checks the ``operator`` role the terminal
   needs. A missing, spent or expired ticket is refused ``4401``; a ticket minted for
   another user or below the role is refused ``4403``. No ``params_builder`` is passed:
   the ticket store has no query parameter to bind for this socket, so the session
   binding is enforced here instead.
2. The consumed ticket's ``session_id`` must equal the ``session_id`` in the path, and
   the live session's owner (``TerminalSession.user_id``) must be the user the cookie
   identified. The first comparison refuses ``4403`` a generic ``stream`` ticket minted
   by ``POST /api/v1/stream/tickets`` — its ``session_id`` is ``None`` — and a ticket
   minted for a different session; the second refuses ``4403`` a valid ticket of another
   user's for a session they do not own. So a valid ticket of their own can never join
   someone else's shell (plan 0.4.5).

Both refusals happen before the handshake is accepted, through this module's own
:func:`_refuse` helper: it accepts the socket first and then raises
``WebSocketException``, so Starlette's middleware sends the one close frame carrying the
documented code. A close sent while the socket is still connecting is the server
refusing the upgrade, which uvicorn answers with HTTP ``403`` that a browser reports as
``1006``, and a second close frame is rejected by the ASGI server. ``?ticket=`` is never
logged: the refusal record's ``path`` field names the socket's path only, and a path
carries no query string. That record is written at debug, because a refused handshake is
caller-driven and nothing rate-limits socket connects.

The frame contract
------------------
Inbound frames are :class:`app.schemas.terminals.TerminalClientFrame`:
``{"type":"input","data":...}``, ``{"type":"resize","cols":...,"rows":...}``,
``{"type":"pause"}``, ``{"type":"resume"}`` and ``{"type":"close"}``. Outbound frames are
:class:`app.schemas.terminals.TerminalServerFrame`: ``{"type":"data","seq":...,"data":...}``
with the PTY's output and a monotonic per-stream sequence number, ``{"type":"exit",
"exit_code":...}`` when the shell itself ended, and ``{"type":"closed","reason":...}``
when the session is gone for any other reason (plan 0.7.3). The union is closed with
``extra="forbid"``, so a malformed browser frame is ignored rather than answered, and a
binary frame — which carries no JSON text to validate — is ignored the same way rather
than ending the relay as an agent failure. No application-level heartbeat frame is
invented on the browser socket: uvicorn's protocol-level ping every 20 s is the
documented "server ping 20s", exactly as ``app.api.routes_deployments`` states for its
own socket. The host side of the relay is kept alive separately — every open stream sends
the agent one ``stream.keepalive`` every ten seconds
(:data:`app.agent_hub.protocol.STREAM_KEEPALIVE_INTERVAL`), so a connected but idle
operator is never reaped as an orphan — and a browser that disconnects ends the relay
quietly.

Close codes
-----------
``4401`` for a missing, spent or expired ticket and an invalid session cookie, ``4403``
for a ticket minted for another user, another resource or another session and for a
session owned by another user, ``4408`` when the session has expired or is gone by the
time the socket connects, ``1000`` on the shell exiting, the operator closing and the
idle timeout, and ``1001`` when the host or the agent went away (plan 0.7.3). ``1011``
closes a socket whose agent reported a stream error the browser can do nothing about.

What is never logged or stored
------------------------------
What the operator types is never logged, never stored and never returned: the input
frame's ``data`` goes only to ``pty.input`` on the session's own stream (plan 0.4.3),
a rejected inbound frame is logged at debug with the structured ``session_id``, ``loc``
and ``frame_type`` fields alone — never the frame text or pydantic's message, which
carries ``input_value`` — and the ticket value appears only in the session-creation
response that minted it. The same holds for the agent's PTY output: frames are relayed
and never echoed into a log line.

Flow control
------------
The agent control channel's operation vocabulary is closed (``SUPPORTED_OPS`` and
``STREAM_CONTROL_OPS`` in ``app.agent_hub.protocol``, mirrored by the ``Op*`` constants in
``agent/internal/channel/frames.go``), and its stream-control set holds ``pty.pause`` and
``pty.resume`` beside ``pty.input``, ``pty.resize`` and ``pty.close``. Browser flow control
is therefore the real thing plan 0.4.5 describes: a ``pause`` frame closes this relay's own
gate and sends ``pty.pause`` on the session's stream, so the agent stops draining the PTY
and the program is pushed back on as it would be in a real terminal, and ``resume`` sends
``pty.resume`` and reopens the gate. While the gate is closed this module also stops
reading the session's bounded :class:`app.agent_hub.registry.StreamHandle`, so the agent's
remaining frames land in a bounded queue rather than this process buffering them; anything
the queue does drop is counted and the browser sees it as a gap in the ``seq`` numbers.

No user rules govern this file (plan 0.12 records that none were provided).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated, Any, Final, NoReturn

from fastapi import APIRouter, Depends, WebSocket
from pydantic import ValidationError
from starlette.exceptions import WebSocketException
from starlette.websockets import WebSocketDisconnect, WebSocketState

from app.agent_hub.protocol import OP_PTY_PAUSE, OP_PTY_RESUME
from app.api.deps import (
    TERMINAL_CREATE_LIMIT,
    OperatorDep,
    SessionDep,
    rate_limit,
    ticket_dependency,
)
from app.db.models import Host
from app.schemas.common import AppError, ErrorCode, ErrorEnvelope, validated_host_id
from app.schemas.terminals import (
    TERMINAL_INPUT_CHUNK_CHARS,
    TerminalClientFrame,
    TerminalServerFrame,
    TerminalSessionRequest,
    TerminalSessionResponse,
)
from app.security.tickets import Ticket, TicketResource
from app.services import actions

__all__ = ["router"]

logger = logging.getLogger(__name__)

router = APIRouter(tags=["terminals"])

# Browser socket close codes (plan 0.7.3). ``4401`` and ``4403`` are the refusals of
# ``app.api.deps``; ``4408`` is this socket's session-expiry code, outside the WebSocket
# range like them because the ticket was valid and only the session is gone.
_CLOSE_NORMAL: Final[int] = 1000
_CLOSE_HOST_RESTART: Final[int] = 1001
_CLOSE_UNEXPECTED: Final[int] = 1011
_CLOSE_FORBIDDEN: Final[int] = 4403
_CLOSE_SESSION_EXPIRED: Final[int] = 4408

# How often the socket re-checks its session against the idle timeout and the hard
# maximum. The stream's own keepalive keeps a quiet session alive at the agent, which
# reaps an orphaned PTY 30 seconds after its keepalives stop (plan 0.4.5), so a
# quarter-minute tick notices a session past its idle limit well before that.
_WATCHDOG_INTERVAL_SECONDS: Final[float] = 15.0

# A reason the agent sends verbatim (``peer_silent`` or a reason a newer agent adds) is
# carried into the browser frame and the audit row, bounded so a hostile or broken agent
# cannot grow either.
_MAX_REASON_CHARS: Final[int] = 64

# Rule statements. None of them interpolates anything a caller sent: a reason from the
# agent is clipped before it is used and every other message is fixed text written here.
_HOST_NOT_FOUND: Final[str] = "host not found"
_TICKET_NOT_BOUND: Final[str] = "ticket is not bound to this session"
_NOT_THE_OWNER: Final[str] = "this terminal session belongs to another user"

# What each documented failure status means, for the OpenAPI operation object.
_ERROR_DESCRIPTIONS: Final[dict[int, str]] = {
    401: "No valid bearer access token was presented.",
    403: "The caller's role is below `operator`, which opening a shell requires.",
    404: "The id names no host.",
    409: (
        f"The host already holds {actions.PTY_MAX_SESSIONS_PER_HOST} open terminal sessions; "
        "one must be closed before another is opened."
    ),
    422: (
        "The request body failed validation — `cols` must be 20-500 and `rows` 5-200 — or "
        "the path id is not a 26-character uppercase ULID (`invalid_host_id`, with a fixed "
        "message that does not echo the rejected text). The uniform error envelope carries "
        "the detail in `details`."
    ),
    429: (
        f"The limit of {TERMINAL_CREATE_LIMIT[0]} terminal sessions per "
        f"{int(TERMINAL_CREATE_LIMIT[1].total_seconds())} seconds per user is exhausted. "
        "`Retry-After` carries the number of seconds to wait."
    ),
    503: "The host's agent has no control channel, so no shell can be opened on it.",
}


def _error_responses(*codes: int) -> dict[int | str, dict[str, Any]]:
    """Return the ``responses`` map documenting the uniform envelope for ``codes``.

    Built per route rather than shared as a module constant because FastAPI updates the
    mapping it is handed in place, so one dict reused across routes would accumulate
    another route's entries.
    """
    responses: dict[int | str, dict[str, Any]] = {}
    for code in codes:
        entry: dict[str, Any] = {
            "model": ErrorEnvelope,
            "description": _ERROR_DESCRIPTIONS[code],
        }
        if code == 429:
            entry["headers"] = {
                "Retry-After": {
                    "description": "Seconds to wait before the next terminal session request.",
                    "schema": {"type": "integer"},
                }
            }
        responses[code] = entry
    return responses


# ------------------------------------------------------------------ session creation


@router.post(
    "/hosts/{id}/terminal/sessions",
    response_model=TerminalSessionResponse,
    status_code=201,
    summary="Open an interactive shell on a host",
    responses=_error_responses(401, 403, 404, 409, 422, 429, 503),
)
async def create_terminal_session(
    id: str,
    body: TerminalSessionRequest,
    session: SessionDep,
    user: OperatorDep,
    _rate_limit: None = Depends(rate_limit(*TERMINAL_CREATE_LIMIT, key="user")),
) -> TerminalSessionResponse:
    """Open a shell on one host and answer how to join it.

    The host is resolved here: the path id is gated by
    :func:`app.schemas.common.validated_host_id` first, so a malformed id answers ``422
    invalid_host_id`` with a fixed message and a well-formed id that names no row answers
    ``404 not_found``. Everything
    else — the operator role re-check, the two-sessions-per-host ceiling (``409
    conflict``), the ULID session id, the ticket bound to it (``resource=stream``, with
    the session id carried on the ticket), the ``pty.open`` stream on the host's control
    channel (``503 agent_offline`` when the host has none) and the ``terminal.session``
    audit row — is :func:`app.services.actions.open_terminal`.

    The row is committed here: ``app.db.session.get_session`` never commits and rolls the
    transaction back on any exception, so an audit row opened by the service would
    otherwise vanish when the request ended. Nothing in this handler logs the ticket:
    the value leaves the process once, in the response that minted it.

    The rate limit is the dependency and not a check in this body: ten session creations
    a minute per user (plan 0.7.3), refused ``429`` with ``Retry-After`` before any row
    is read.
    """
    host_id = validated_host_id(id)
    host = await session.get(Host, host_id)
    if host is None:
        raise AppError(
            code=ErrorCode.not_found,
            message=_HOST_NOT_FOUND,
            status_code=404,
            details={"host_id": host_id},
        )
    # End the read-only lookup's transaction before the shell is opened on the host's agent:
    # a pooled connection held idle-in-transaction across a slow handshake would starve the
    # pool (ten connections plus twenty overflow, ten-second checkout timeout — app.db.session).
    await session.commit()
    response = await actions.open_terminal(
        session,
        host,
        actor=user,
        cols=body.cols,
        rows=body.rows,
    )
    await session.commit()
    return response


# ---------------------------------------------------------------- terminal socket


@dataclass(frozen=True, slots=True)
class _Ending:
    """How one relay task ended: the last frame to send, the close code and the reason.

    ``frame`` is the server frame the browser receives just before the close (a ``data``
    frame's task never returns one), ``code`` is the WebSocket close code plan 0.7.3
    fixes for that outcome, and ``reason`` is what the ``host_actions`` row records and
    the ``closed`` frame carries.
    """

    frame: TerminalServerFrame | None
    code: int
    reason: str


def _closed_frame(reason: str) -> TerminalServerFrame:
    """Return the ``closed`` server frame naming ``reason``."""
    return TerminalServerFrame(type="closed", reason=reason)


async def _refuse(websocket: WebSocket, code: int, reason: str) -> NoReturn:
    """Refuse this socket's handshake with the documented close ``code``.

    Mirrors ``app.api.deps``'s own refusal helper: the handshake is accepted before
    ``WebSocketException`` is raised so Starlette's exception middleware sends the one
    close frame carrying ``code``. A close sent while the socket is still connecting is
    how uvicorn refuses the upgrade, which the browser reports as ``1006`` instead of the
    ``4403`` plan 0.7.3 documents, and a manual close after the accept would make the
    middleware send a second one, which the ASGI server rejects with ``RuntimeError``.

    The record is written at debug, not info: a refused handshake is caller-driven and an
    unauthenticated client can open connections at will — the ten-a-minute limit covers
    ticket minting, not socket connects — so an info record per refusal would let that
    client drive unbounded log volume. Its structured fields are ``path`` (the socket's
    path only, never its query string, which carries ``?ticket=``), ``close_code`` and
    ``reason``, the last being fixed text written in this module: never a ticket, a
    cookie or a header.
    """
    logger.debug(
        "terminal socket refused",
        extra={"path": websocket.url.path, "close_code": code, "reason": reason},
    )
    if websocket.client_state is WebSocketState.CONNECTING:
        await websocket.accept()
    raise WebSocketException(code=code, reason=reason)


async def _send_frame(websocket: WebSocket, frame: TerminalServerFrame) -> None:
    """Send one server frame, tolerating a browser that has already gone away."""
    try:
        await websocket.send_json(frame.model_dump(mode="json", exclude_none=True))
    except (WebSocketDisconnect, RuntimeError):
        return


async def _close_quietly(websocket: WebSocket, code: int) -> None:
    """Close an accepted socket with ``code``, tolerating a peer that is already gone."""
    try:
        await websocket.close(code=code)
    except WebSocketDisconnect:
        return


def _stream_end_ending(payload: Mapping[str, Any] | None) -> _Ending:
    """Map the agent's ``stream.end`` payload onto the browser's terminal outcome.

    ``agent/internal/channel/pty.go`` puts the shell's ``exit_code`` and the session's
    ``reason`` into the ``stream.end`` frame, so the browser can tell a shell that exited
    from a session the agent closed and say which limit closed it:

    * ``shell_exit``, or an integer ``exit_code`` with no other reason, is the shell
      ending on its own: an ``exit`` frame carrying the code (``-1`` when the agent gave
      none, its own spelling for "no exit status"), close ``1000``, audit ``shell_exit``;
    * ``peer_close`` is a close the control plane asked for: closed ``closed_by_operator``,
      ``1000``;
    * ``idle_timeout``: closed ``idle_timeout``, ``1000``;
    * ``canceled`` (the stream or the agent went away): closed ``agent_restarted``, ``1001``;
    * ``peer_silent`` or any other non-empty reason is carried verbatim, clipped to
      :data:`_MAX_REASON_CHARS` characters, with close ``1000``;
    * no reason and no exit code is an agent that ended the stream without saying why:
      closed ``agent_restarted``, ``1001``.
    """
    reason: str | None = None
    exit_code: int | None = None
    if payload is not None:
        raw_reason = payload.get("reason")
        if isinstance(raw_reason, str) and raw_reason:
            reason = raw_reason[:_MAX_REASON_CHARS]
        raw_exit = payload.get("exit_code")
        if isinstance(raw_exit, int) and not isinstance(raw_exit, bool):
            exit_code = raw_exit

    if reason == "shell_exit" or (reason is None and exit_code is not None):
        return _Ending(
            TerminalServerFrame(type="exit", exit_code=-1 if exit_code is None else exit_code),
            _CLOSE_NORMAL,
            "shell_exit",
        )
    if reason == "peer_close":
        return _Ending(_closed_frame("closed_by_operator"), _CLOSE_NORMAL, "closed_by_operator")
    if reason == "idle_timeout":
        return _Ending(_closed_frame("idle_timeout"), _CLOSE_NORMAL, "idle_timeout")
    if reason == "canceled":
        return _Ending(_closed_frame("agent_restarted"), _CLOSE_HOST_RESTART, "agent_restarted")
    if reason is not None:
        return _Ending(_closed_frame(reason), _CLOSE_NORMAL, reason)
    return _Ending(_closed_frame("agent_restarted"), _CLOSE_HOST_RESTART, "agent_restarted")


async def _pump_agent(
    websocket: WebSocket,
    session_id: str,
    term: actions.TerminalSession,
    resumed: asyncio.Event,
) -> _Ending:
    """Relay the agent's PTY output to the browser until the stream ends.

    The loop waits on ``resumed`` before every read and again before every send, so a
    paused browser stops this relay consuming the session's bounded stream queue while
    the ``pty.pause`` the browser's ``pause`` frame sent has already stopped the agent
    draining the PTY, which pushes back on the program as a real terminal would (plan
    0.4.5). A ``stream.data`` frame whose ``data`` is not text is ignored; a frame
    without a ``seq`` takes a local monotonic counter seeded from the last sequence
    number the agent sent. Only the session id and the error code are logged, as the
    structured ``session_id`` and ``error_code`` fields: what the PTY printed never
    reaches a log line.
    """
    last_seq = 0
    while True:
        if not resumed.is_set():
            await resumed.wait()
        try:
            frame = await term.stream.recv()
        except AppError as error:
            logger.warning(
                "agent stream failed",
                extra={"session_id": session_id, "error_code": error.code.value},
            )
            if error.code is ErrorCode.agent_offline:
                return _Ending(
                    _closed_frame("host_restarted"), _CLOSE_HOST_RESTART, "host_restarted"
                )
            return _Ending(_closed_frame("agent_error"), _CLOSE_UNEXPECTED, "agent_error")
        if frame is None:
            return _stream_end_ending(term.stream.end_payload)
        actions.touch(session_id)
        data = frame.payload.get("data")
        if not isinstance(data, str):
            continue
        if isinstance(frame.seq, int) and not isinstance(frame.seq, bool):
            last_seq = frame.seq
            seq = frame.seq
        else:
            last_seq += 1
            seq = last_seq
        if not resumed.is_set():
            await resumed.wait()
        await _send_frame(websocket, TerminalServerFrame(type="data", seq=seq, data=data))


def _input_chunks(data: str) -> list[str]:
    """Split one browser input payload into the ordered ``pty.input`` chunks to send.

    Each chunk is at most :data:`app.schemas.terminals.TERMINAL_INPUT_CHUNK_CHARS`
    characters, which keeps even a worst-case JSON-escaped ``pty.input`` frame well
    under the agent channel's 262,144-byte frame bound, and the chunks concatenate back
    to exactly ``data``. An empty payload yields one empty chunk: the empty string is a
    valid input frame and stays the one ``pty.input`` operation it has always been.
    """
    chunks = [
        data[start : start + TERMINAL_INPUT_CHUNK_CHARS]
        for start in range(0, len(data), TERMINAL_INPUT_CHUNK_CHARS)
    ]
    return chunks or [""]


async def _pump_browser(
    websocket: WebSocket,
    session_id: str,
    resumed: asyncio.Event,
) -> _Ending:
    """Relay the browser's frames to the session's PTY until it closes or disconnects.

    A frame that fails validation is ignored: it is logged at debug with the structured
    ``session_id``, ``loc`` and ``frame_type`` fields only — ``frame_type`` carrying the
    first pydantic error's ``type`` — never the frame text or pydantic's ``str()``,
    which carries ``input_value``, the operator's keystrokes. A binary frame is ignored
    the same way, logged as a rejected frame with ``frame_type`` ``binary`` and none of
    its bytes. ``data`` travels only to :func:`app.services.actions.terminal_input`,
    which hands it to the PTY's stdin, in ``pty.input`` operations of at most
    :data:`app.schemas.terminals.TERMINAL_INPUT_CHUNK_CHARS` characters each and in
    order, so a large paste reaches the PTY whole without any one frame approaching the
    agent channel's 262,144-byte bound; an input frame longer than the schema's
    ``MAX_TERMINAL_INPUT_CHARS`` fails validation and is dropped like any other
    malformed frame. ``pause`` clears this relay's gate and sends
    ``pty.pause`` on the session's stream, so the agent stops draining the PTY and the
    program is pushed back on (plan 0.4.5), and ``resume`` sends ``pty.resume`` and
    reopens the gate. A control operation that cannot reach the stream ends the relay as
    a host failure, and a ``close`` frame ends the session as ``closed_by_operator``.
    """
    while True:
        message = await websocket.receive()
        if message["type"] == "websocket.disconnect":
            return _Ending(None, _CLOSE_NORMAL, "client_closed")
        text = message.get("text")
        if not isinstance(text, str):
            # A binary frame arrives as ``websocket.receive`` carrying ``bytes`` and no
            # ``text`` member, and ``WebSocket.receive_text`` indexes ``message["text"]``
            # directly: using it here would raise ``KeyError`` out of this task and end
            # the relay with the 1011 ``agent_error`` close the browser can do nothing
            # about. A non-text frame is one more message this surface does not accept,
            # so it is dropped like a malformed text frame and the relay continues.
            logger.debug(
                "terminal frame rejected",
                extra={"session_id": session_id, "loc": None, "frame_type": "binary"},
            )
            continue
        try:
            frame = TerminalClientFrame.model_validate_json(text)
        except ValueError as error:
            loc: object = None
            kind = "invalid"
            if isinstance(error, ValidationError):
                issues = error.errors()
                if issues:
                    loc = issues[0].get("loc")
                    kind = str(issues[0].get("type"))
            logger.debug(
                "terminal frame rejected",
                extra={"session_id": session_id, "loc": loc, "frame_type": kind},
            )
            continue
        actions.touch(session_id)
        if frame.type == "input" and frame.data is not None:
            try:
                for chunk in _input_chunks(frame.data):
                    await actions.terminal_input(session_id, chunk)
            except AppError as error:
                return _control_failure(session_id, error)
        elif frame.type == "resize" and frame.cols is not None and frame.rows is not None:
            try:
                await actions.terminal_resize(session_id, frame.cols, frame.rows)
            except AppError as error:
                return _control_failure(session_id, error)
        elif frame.type == "pause":
            resumed.clear()
            try:
                await actions.session(session_id).stream.send_control(OP_PTY_PAUSE)
            except AppError as error:
                return _control_failure(session_id, error)
        elif frame.type == "resume":
            try:
                await actions.session(session_id).stream.send_control(OP_PTY_RESUME)
            except AppError as error:
                return _control_failure(session_id, error)
            resumed.set()
        elif frame.type == "close":
            return _Ending(None, _CLOSE_NORMAL, "closed_by_operator")


def _control_failure(session_id: str, error: AppError) -> _Ending:
    """End the session when a control frame could not reach the host's stream.

    The only failures this module's control operations — ``terminal_input``,
    ``terminal_resize`` and the ``pty.pause``/``pty.resume`` frames it sends itself for
    the browser's pause and resume — raise for a live session are a closed stream or a
    dropped connection, so the browser is told the host went away and the audit row says
    ``host_restarted``. The session id and the error code are logged as the structured
    ``session_id`` and ``error_code`` fields; the frame's content never is.
    """
    logger.warning(
        "control frame failed",
        extra={"session_id": session_id, "error_code": error.code.value},
    )
    return _Ending(_closed_frame("host_restarted"), _CLOSE_HOST_RESTART, "host_restarted")


async def _watchdog(session_id: str) -> _Ending:
    """End the session over its socket once the idle timeout or hard maximum is reached.

    Re-checks every :data:`_WATCHDOG_INTERVAL_SECONDS`; the reason is chosen the way
    :func:`app.services.actions.reap_idle_terminals` chooses it, so a session past its
    ``expires_at`` closes ``session_expired`` at ``4408`` and one that merely went quiet
    closes ``idle_timeout`` at ``1000``.
    """
    while True:
        await asyncio.sleep(_WATCHDOG_INTERVAL_SECONDS)
        if not actions.is_idle(session_id):
            continue
        try:
            term = actions.session(session_id)
        except AppError:
            # The session was closed elsewhere; the relay is ending on its own task.
            continue
        if datetime.now(UTC) >= term.expires_at:
            return _Ending(
                _closed_frame("session_expired"),
                _CLOSE_SESSION_EXPIRED,
                "session_expired",
            )
        return _Ending(_closed_frame("idle_timeout"), _CLOSE_NORMAL, "idle_timeout")


def _settle_ending(done: set[asyncio.Task[_Ending]], session_id: str) -> _Ending:
    """Return the ending of the finished relay task, blaming the agent on a failure.

    A task that raised is logged with the structured ``session_id`` and ``error`` fields,
    ``error`` holding the exception class alone — a traceback text could carry a payload
    — and the socket is closed ``agent_error`` at ``1011``, the outcome plan 0.7.3 gives
    a relay the browser can do nothing about.
    """
    ending: _Ending | None = None
    for task in done:
        if task.cancelled():
            continue
        failure = task.exception()
        if failure is not None:
            logger.warning(
                "terminal relay task failed",
                extra={"session_id": session_id, "error": type(failure).__name__},
            )
            continue
        if ending is None:
            ending = task.result()
    if ending is not None:
        return ending
    return _Ending(_closed_frame("agent_error"), _CLOSE_UNEXPECTED, "agent_error")


@router.websocket("/terminals/{session_id}")
async def terminal_socket(
    websocket: WebSocket,
    session_id: str,
    ticket: Annotated[
        Ticket,
        Depends(ticket_dependency(TicketResource.stream, required_role="operator")),
    ],
) -> None:
    """Relay one interactive shell between the browser and the host's agent.

    The ticket dependency runs before the handshake is accepted: it identifies the caller
    from the refresh cookie, consumes the single-use ``?ticket=`` for that user and
    re-checks the ``operator`` role plan 0.7.3 gives this socket, refusing a missing,
    spent or expired ticket ``4401`` and a ticket of another user, resource or role
    ``4403``. The router then checks the two halves of the session binding the ticket
    store cannot check for it — the ticket's ``session_id`` must equal the one in the
    path, and the live session's owner must be the user the cookie named — and refuses a
    mismatch ``4403`` through :func:`_refuse` before the accept, so a generic ``stream``
    ticket and another user's valid ticket both fail to join this shell.

    A session that is already gone — unknown, closed or reaped — is answered on an
    accepted socket with ``{"type":"closed","reason":"session_expired"}`` and close
    ``4408``; nothing is audited, because ``close_terminal`` on an unknown id is a no-op.
    A session that has reached its idle timeout or hard maximum by the time the socket
    connects is closed the same way, with the reason
    :func:`app.services.actions.reap_idle_terminals` would have given it.

    Otherwise the socket is accepted and three tasks race: the agent's output to the
    browser, the browser's frames to the PTY, and the idle watchdog. The first to finish
    decides the ending — its last frame is sent, its close code applied, and
    :func:`app.services.actions.close_terminal` called once in a ``finally`` with the
    audit reason, which sends the enumerated ``pty.close`` to the agent and completes
    the ``host_actions`` row. uvicorn's protocol-level ping every 20 s is the browser
    socket's documented heartbeat, and the published frame union is ``data``, ``exit``
    and ``closed`` only. The session's agent stream carries its own keepalive — one
    ``stream.keepalive`` every ten seconds from the stream handle — so an idle operator
    stays connected while the control plane is alive, and a backend restart stops the
    keepalives so the agent reaps the orphaned shell inside 30 s (plan 0.4.5).
    """
    if ticket.session_id != session_id:
        await _refuse(websocket, _CLOSE_FORBIDDEN, _TICKET_NOT_BOUND)

    try:
        term = actions.session(session_id)
    except AppError:
        await websocket.accept()
        await _send_frame(websocket, _closed_frame("session_expired"))
        await _close_quietly(websocket, _CLOSE_SESSION_EXPIRED)
        return

    if term.user_id != ticket.user_id:
        await _refuse(websocket, _CLOSE_FORBIDDEN, _NOT_THE_OWNER)

    await websocket.accept()

    if actions.is_idle(session_id):
        expired = datetime.now(UTC) >= term.expires_at
        reason = "session_expired" if expired else "idle_timeout"
        code = _CLOSE_SESSION_EXPIRED if expired else _CLOSE_NORMAL
        await _send_frame(websocket, _closed_frame(reason))
        await _close_quietly(websocket, code)
        await actions.close_terminal(session_id, reason)
        return

    resumed = asyncio.Event()
    resumed.set()
    tasks: set[asyncio.Task[_Ending]] = {
        asyncio.create_task(_pump_agent(websocket, session_id, term, resumed)),
        asyncio.create_task(_pump_browser(websocket, session_id, resumed)),
        asyncio.create_task(_watchdog(session_id)),
    }
    reason = "client_closed"
    try:
        done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        ending = _settle_ending(done, session_id)
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        reason = ending.reason
        if ending.frame is not None:
            await _send_frame(websocket, ending.frame)
        await _close_quietly(websocket, ending.code)
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await actions.close_terminal(session_id, reason)
