"""The in-process map from a ``host_id`` to that host's live control channel.

One backend process owns every agent WebSocket: :class:`AgentRegistry` holds the
single map from a host's id to its :class:`AgentConnection`, and every operator
action that has to reach a host — a container listing, a terminal, a deployment,
a log backfill — travels through :meth:`AgentRegistry.request` or
:meth:`AgentRegistry.open_stream` and through nothing else (plan 0.8.2). The
registry is also where a connect or a disconnect becomes something the rest of
the application can hear, through the :class:`PresenceListener` seam.

Single-process by design. This state lives in this process's memory and is
deliberately not shared between processes: no broker, no cross-process hub. A
second uvicorn replica would split stream routing between two independent maps,
so horizontal scale-out is out of scope rather than half-solved (plan 0.9.2).

What a connection holds, and what it does not. A connection holds its socket,
its pending request futures and its open stream handles. It holds no host
credential: the agent token is verified in ``app.api.routes_agent`` before a
socket ever reaches :meth:`AgentRegistry.register`, and no token, payload or
terminal byte is stored, logged or put in a ``repr`` here. Nothing in this
module makes a policy decision either — authorisation, allowlisting and audit
belong to ``app.services.*``, which do them before calling in, and the agent
re-validates every frame it receives (plan 0.4.3).

Import direction. This module imports ``app.agent_hub.protocol`` and
``app.schemas.common`` and no other ``app`` module: a registry that imported
``app.services`` would close an import cycle with ``app.services.actions``, and
importing ``app.db`` would drag a database engine into a channel path. Anything
the rest of the application must be told goes through
:class:`PresenceListener`, which ``app.main`` installs.

Nothing happens at import time: the module-level :data:`registry` is an empty
registry, no task is created and no socket is opened. ``register`` is the one
entry point that needs a running event loop, because the read loop it starts is
a task on that loop — its caller is always the agent route handler.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Callable, Coroutine, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final, Protocol

from starlette.websockets import WebSocketDisconnect

from app.agent_hub.protocol import (
    CLOSE_HOST_RESTART,
    CLOSE_PROTOCOL_ERROR,
    INBOUND_TYPES,
    MAX_FRAME_BYTES,
    OP_PTY_CLOSE,
    OP_PTY_OPEN,
    OP_STREAM_KEEPALIVE,
    PONG_TIMEOUT,
    SERVER_PING_INTERVAL,
    STREAM_KEEPALIVE_INTERVAL,
    ConnectionLike,
    Frame,
    FrameType,
    SeqTracker,
    StreamRouter,
    pong_frame,
    stream_control_frame,
)
from app.schemas.common import AppError, ErrorCode, new_ulid

if TYPE_CHECKING:
    # Typing only: the runtime object a route hands to ``register`` is duck-typed
    # against WebSocketLike, which is what lets the test suite substitute a fake
    # socket. Starlette's own WebSocket satisfies that protocol structurally, and
    # ``_starlette_socket_matches_protocol`` below is the check mypy performs.
    from starlette.websockets import WebSocket

logger = logging.getLogger(__name__)

__all__ = [
    "STREAM_QUEUE_MAX",
    "AgentConnection",
    "AgentRegistry",
    "PresenceListener",
    "StreamHandle",
    "WebSocketLike",
    "registry",
    "reset_registry",
    "set_presence_listener",
    "stats",
]

# The number of frames one stream queues for its consumer before the oldest are
# dropped. Plan 0.4.5 forbids unbounded memory per stream: a browser holds a
# terminal, a log tail and at most a container log at once, and terminal flow
# control (its ``pause`` and ``resume`` frames) keeps this queue from filling in
# normal use, so 256 is a ceiling that only a stalled consumer reaches.
_QUEUE_MAX_DEFAULT: Final[int] = 256

#: Public spelling of the per-stream queue bound, for callers that size one.
STREAM_QUEUE_MAX: Final[int] = _QUEUE_MAX_DEFAULT

# A WebSocket close frame carries at most 123 bytes of reason text.
_MAX_CLOSE_REASON_BYTES: Final[int] = 123

# Agent error text becomes an operator-facing message; it is cut here so a large
# payload cannot ride into an API response or a log line.
_MAX_ERROR_CHARS: Final[int] = 300

# One-shot requests answer in well under this; container actions pass their own
# longer timeout as an argument (plan 0.4.3).
_DEFAULT_REQUEST_TIMEOUT: Final[float] = 30.0

# How long ``close_all`` waits for the background work a shutdown schedules —
# the presence notifications it just queued and the read loops it cancelled. The
# wait returns at this deadline whatever is still running, so a listener that
# never returns cannot stretch it: the lifespan shutdown has a 10-second budget
# (plan 0.7.3), and half of it is the most the drain may take.
_DRAIN_TIMEOUT: Final[float] = 5.0

_AGENT_ERROR_FALLBACK: Final[str] = "agent reported an error"


class PresenceListener(Protocol):
    """The single channel a connect or a disconnect reaches the application on.

    ``app.main`` installs one implementation, wired to liveness and uptime
    tracking (plan 0.4.6), so this module never imports those modules and the
    import graph stays acyclic. Because :meth:`AgentRegistry.register` and
    :meth:`AgentRegistry.unregister` are synchronous, notifications are scheduled
    as tasks and run in the order the events happened; a listener exception is
    logged and swallowed, because a listener bug must never break a channel.
    """

    async def on_connected(self, host_id: str) -> None: ...

    async def on_disconnected(self, host_id: str, reason: str) -> None: ...


class WebSocketLike(Protocol):
    """The three socket operations this module uses.

    Starlette's :class:`starlette.websockets.WebSocket` satisfies this shape, so
    the agent route passes the request's own socket straight to
    :meth:`AgentRegistry.register`; the test suite passes a fake built from two
    queues, which is the whole reason the protocol exists.
    """

    async def send_text(self, data: str) -> None: ...

    async def receive_text(self) -> str: ...

    async def close(self, code: int = 1000, reason: str | None = None) -> None: ...


def _starlette_socket_matches_protocol(socket: WebSocket) -> WebSocketLike:
    """Type-level proof that starlette's WebSocket satisfies :class:`WebSocketLike`.

    Never called at runtime. It exists so mypy checks the assignment that
    ``app.api.routes_agent`` performs, instead of leaving the compatibility of the
    two shapes to a wrapper function nobody needs.
    """
    return socket


def _consume_exception(future: asyncio.Future[Frame]) -> None:
    """Retrieve a finished future's exception so asyncio never reports it as unread.

    A request whose caller has already stopped waiting (a timeout, a connection
    that vanished) would otherwise leave its failure to be logged by the event
    loop as "Future exception was never retrieved" at garbage-collection time.
    A future that is still pending has no exception to read, and asking for one
    raises ``InvalidStateError``, so it is left alone.
    """
    if not future.done():
        return
    with contextlib.suppress(asyncio.CancelledError):
        future.exception()


def _current_loop() -> asyncio.AbstractEventLoop | None:
    """Return the running event loop, or ``None`` when called outside one."""
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


def _clip_close_reason(reason: str) -> str:
    """Fit a close reason into the 123 UTF-8 bytes a WebSocket close frame allows."""
    return reason.encode("utf-8")[:_MAX_CLOSE_REASON_BYTES].decode("utf-8", errors="ignore")


def _response_error_message(frame: Frame) -> str | None:
    """Return the agent's error text for a failed ``response``, or ``None`` if it succeeded.

    A refusal may arrive in the envelope's ``error`` field or as
    ``payload["error"]``; both carry the agent's own text. The text is trimmed
    and truncated before it becomes an error message, and the payload itself is
    never logged.
    """
    payload_error = frame.payload.get("error")
    if not frame.error and not payload_error:
        return None
    for candidate in (frame.error, payload_error):
        if isinstance(candidate, str) and candidate.strip():
            return candidate.strip()[:_MAX_ERROR_CHARS]
    return _AGENT_ERROR_FALLBACK


@dataclass(frozen=True, slots=True)
class _Terminal:
    """A private end-of-stream marker carried in a :class:`StreamHandle` queue.

    Only :meth:`StreamHandle.recv` interprets it. ``error`` is the failure to
    raise and ``None`` means the stream ended cleanly. The exception is kept as a
    prototype and a fresh :class:`AppError` is built on each raise, so one queue
    item cannot accumulate a second traceback.
    """

    error: AppError | None = None

    def build_error(self) -> AppError | None:
        """Return a fresh error to raise, or ``None`` when the stream simply ended."""
        if self.error is None:
            return None
        return AppError(
            code=self.error.code,
            message=self.error.message,
            status_code=self.error.status_code,
            details=dict(self.error.details),
        )


class StreamHandle:
    """One open stream on one connection's channel.

    A stream is a sequence of ``stream.data`` frames the agent sends on a
    ``stream_id`` that a ``stream.open`` frame established: container logs, image
    pull progress, a terminal, a deployment's output, a log backfill. The handle
    owns a bounded queue between the connection's single read loop and whichever
    caller consumes the frames, and it is the only thing that decides how the
    stream ends — ``stream.end``, an agent error, the connection going away or
    :meth:`aclose` from this side.

    Every terminal transition is idempotent and wakes a waiting consumer, so a
    caller's ``await handle.recv()`` can never hang on a stream that can no
    longer produce anything. That is the contract ``app.services.actions`` and
    ``app.services.deployments`` rely on. While the stream is open its keepalive task
    (:meth:`start_keepalive`) sends one ``stream.keepalive`` per
    :data:`app.agent_hub.protocol.STREAM_KEEPALIVE_INTERVAL` seconds, and every
    terminal transition cancels it, so no handle leaves a pending task behind
    (plan 0.4.5).
    """

    STREAM_QUEUE_MAX: Final[int] = _QUEUE_MAX_DEFAULT

    def __init__(
        self,
        *,
        connection: AgentConnection,
        stream_id: str,
        op: str,
        queue_max: int = STREAM_QUEUE_MAX,
    ) -> None:
        if queue_max < 1:
            raise ValueError("queue_max must be at least 1")
        self._connection = connection
        self._stream_id = stream_id
        self._op = op
        self._queue: asyncio.Queue[Frame | _Terminal] = asyncio.Queue(maxsize=queue_max)
        self._terminated = False
        self._exhausted = False
        self._end_payload: dict[str, Any] | None = None
        # The keepalive task :meth:`start_keepalive` starts, held here for its whole
        # life so the loop cannot collect it mid-flight.
        self._keepalive_task: asyncio.Task[None] | None = None
        #: Frames discarded because the consumer was slower than the agent.
        self.dropped: int = 0

    @property
    def stream_id(self) -> str:
        """The id every frame of this stream carries."""
        return self._stream_id

    @property
    def op(self) -> str:
        """The operation that opened this stream, such as ``docker.logs``."""
        return self._op

    @property
    def host_id(self) -> str:
        """The host this stream belongs to."""
        return self._connection.host_id

    @property
    def frame_type(self) -> FrameType:
        """The frame type a handle stands for: always ``stream.open``."""
        return FrameType.STREAM_OPEN

    @property
    def closed(self) -> bool:
        """Whether a terminal transition has already happened."""
        return self._terminated

    @property
    def end_payload(self) -> dict[str, Any] | None:
        """The agent's ``stream.end`` payload, or ``None`` when none arrived.

        :meth:`AgentConnection._on_stream_end` records the payload through
        :meth:`finish`, so a consumer whose :meth:`recv` has returned ``None`` can
        still read the agent's ``exit_code`` and ``reason``: on a terminal stream those
        are the two fields ``agent/internal/channel/pty.go`` puts in ``stream.end`` so
        the browser can tell a shell that exited from a session the agent closed and
        say which limit closed it. The caller gets a copy, so it cannot mutate what the
        registry recorded.
        """
        return None if self._end_payload is None else dict(self._end_payload)

    def push(self, frame: Frame) -> None:
        """Queue one ``stream.data`` frame for the consumer without awaiting.

        This runs on the connection's single read loop, so it must never block.
        On a full queue the *oldest* queued frame is dropped and counted in
        :attr:`dropped`, and the new frame is enqueued: the consumer always sees
        the freshest frames plus one counted notice, and a slow browser cannot
        grow this process's memory without limit (plan 0.4.5). A push after the
        stream has ended is ignored.
        """
        if self._terminated:
            return
        self._make_room()
        self._queue.put_nowait(frame)

    async def recv(self) -> Frame | None:
        """Await the next frame of this stream.

        Returns ``None`` once the stream has ended — the agent's ``stream.end``,
        an :meth:`aclose` from this side, or a failure a previous call already
        raised. Raises ``AppError`` with ``agent_offline`` (503) when the host's
        connection went away mid-stream and ``agent_error`` (502) when the agent
        reported a stream failure, so a caller never waits on a stream that can
        no longer answer.
        """
        if self._exhausted:
            return None
        item = await self._queue.get()
        if isinstance(item, Frame):
            return item
        self._exhausted = True
        error = item.build_error()
        if error is None:
            return None
        raise error

    def fail(self, reason: str, *, offline: bool = True) -> None:
        """End the stream with a failure, synchronously and idempotently.

        ``offline=True`` is the host's connection going away mid-stream and wakes
        a waiting :meth:`recv` with ``agent_offline`` (503); ``offline=False`` is
        the agent's own ``stream.error`` and wakes it with ``agent_error`` (502).
        The reason becomes the error's message.
        """
        if offline:
            error = AppError(
                code=ErrorCode.agent_offline,
                message=reason or "agent offline",
                status_code=503,
            )
        else:
            error = AppError(
                code=ErrorCode.agent_error,
                message=reason or "stream failed",
                status_code=502,
            )
        self._terminate(_Terminal(error=error))

    def finish(self, payload: Mapping[str, Any] | None = None) -> None:
        """End the stream cleanly (the agent sent ``stream.end``); idempotent.

        ``payload`` is the agent's ``stream.end`` payload, recorded so it can be read
        from :attr:`end_payload` after :meth:`recv` returns ``None``. A call that
        carries nothing, or a call after the handle has already terminated, leaves the
        recorded payload as it was: the first terminal transition is the one that
        decided how the stream ended.
        """
        if not self._terminated and payload:
            self._end_payload = dict(payload)
        self._terminate(_Terminal())

    async def send_control(self, op: str, payload: Mapping[str, Any] | None = None) -> None:
        """Send one stream-control operation on this stream, such as ``pty.input``.

        The frame is a ``request`` bound to this stream's id
        (:func:`app.agent_hub.protocol.stream_control_frame`) and carries an operator's
        keystrokes or the terminal geometry; the frame is never logged. A handle that has
        already terminated raises ``agent_offline`` (503), because the agent holds no
        stream left to address, and anything the connection raises propagates unchanged.
        """
        if self._terminated:
            raise AppError(
                code=ErrorCode.agent_offline,
                message="the stream is closed",
                status_code=503,
                details={"host_id": self._connection.host_id},
            )
        await self._connection.send(stream_control_frame(op, self._stream_id, payload))

    def start_keepalive(self) -> None:
        """Start this stream's per-stream keepalive task, idempotently.

        :meth:`AgentRegistry.open_stream` calls this for every stream it opens, so the
        agent receives one ``stream.keepalive`` request on this stream's id every
        :data:`app.agent_hub.protocol.STREAM_KEEPALIVE_INTERVAL` seconds for as long as
        the stream stays open, and an idle operator's terminal is never reaped as an
        orphan (plan 0.4.5). A handle built directly starts no timer until a caller
        calls this. A handle that has already terminated starts nothing, and a call
        outside a running event loop is a no-op: no task can be scheduled there, and a
        stream no loop holds is not open on any channel. The task is kept on the handle
        so the loop cannot collect it, and every terminal transition cancels it.
        """
        if self._terminated or self._keepalive_task is not None:
            return
        loop = _current_loop()
        if loop is None:
            return
        self._keepalive_task = loop.create_task(
            self._keepalive_loop(), name=f"agent-stream-keepalive-{self._stream_id}"
        )

    async def aclose(self, *, notify_agent: bool = True) -> None:
        """Close the stream from this side, idempotently.

        Marks the handle closed, forgets it on its connection, wakes any waiting
        :meth:`recv` with ``None`` and, when the stream was still live, tells the
        agent to close it with one enumerated ``pty.close`` request bound to this
        stream's id if the stream was opened with ``pty.open`` — the agent answers
        that by sending SIGHUP to the shell's process group (plan 0.4.5). That send
        is best effort: a failure is logged at debug and never raised to the
        operator. Every other stream kind sends nothing at all: the host action
        surface plan 0.4.3 enumerates has no generic close operation, so the
        keepalive stops and the agent's own 30-second orphan reaper ends the stream
        (plan 0.4.5).
        """
        was_closed = self._terminated
        self._terminate(_Terminal())
        connection = self._connection
        connection.streams.pop(self._stream_id, None)
        connection.seq.drop(self._stream_id)
        if not notify_agent or was_closed or self._op != OP_PTY_OPEN:
            return
        try:
            await connection.send(stream_control_frame(OP_PTY_CLOSE, self._stream_id))
        except AppError as exc:
            logger.debug(
                "pty.close could not be sent",
                extra={
                    "host_id": connection.host_id,
                    "stream_id": self._stream_id,
                    "reason": exc.message,
                },
            )

    def __repr__(self) -> str:
        """A bounded description: three identifiers and nothing that travelled."""
        return (
            f"StreamHandle(op={self._op:.64}, host_id={self._connection.host_id:.64}, "
            f"stream_id={self._stream_id:.64})"
        )

    async def _keepalive_loop(self) -> None:
        """Send one ``stream.keepalive`` per interval until the stream or the send ends.

        The first keepalive follows one full interval, because the ``stream.open`` frame
        that established the stream is already the agent's first liveness reading for it,
        and the agent's 30-second orphan reaper gives two intervals of room (plan 0.4.5).
        A failed send ends the loop with a debug record instead of an exception no caller
        awaits: a connection that cannot take this frame is gone, and the read loop owns
        its cleanup. Cancellation — the stream terminating — propagates untouched.
        """
        try:
            while not self._terminated:
                await asyncio.sleep(STREAM_KEEPALIVE_INTERVAL)
                await self._connection.send(
                    stream_control_frame(OP_STREAM_KEEPALIVE, self._stream_id)
                )
        except AppError as exc:
            logger.debug(
                "stream.keepalive could not be sent",
                extra={
                    "host_id": self._connection.host_id,
                    "stream_id": self._stream_id,
                    "reason": exc.message,
                },
            )
        except Exception as exc:
            logger.debug(
                "stream keepalive stopped",
                extra={
                    "host_id": self._connection.host_id,
                    "stream_id": self._stream_id,
                    "error": type(exc).__name__,
                },
            )

    def _terminate(self, terminal: _Terminal) -> None:
        """Apply one terminal transition: mark closed, stop the keepalive, wake the consumer."""
        if self._terminated:
            return
        self._terminated = True
        keepalive = self._keepalive_task
        if keepalive is not None and not keepalive.done():
            keepalive.cancel()
        if self._exhausted:
            return
        self._make_room()
        self._queue.put_nowait(terminal)

    def _make_room(self) -> None:
        """Drop the oldest queued frames until there is room for one more item."""
        while self._queue.full():
            discarded = self._queue.get_nowait()
            if isinstance(discarded, Frame):
                self.dropped += 1


class AgentConnection:
    """One live control-channel WebSocket for one host.

    A connection owns the socket, the write lock that serialises frames onto it,
    the pending-request futures a ``request`` is waiting on, the stream handles
    the agent is feeding, and the per-stream sequence tracker. It is the only
    reader of its socket: :meth:`read_loop` decodes each inbound frame and
    dispatches it through :attr:`router` to the handlers registered here.

    ``last_pong_at`` is a reading of the injected ``clock`` — ``time.monotonic``
    by default — rather than wall time, so a clock step cannot make a live agent
    look dead or a dead one look alive. It is what
    :meth:`AgentRegistry.reap_dead_connections` measures.
    """

    def __init__(
        self,
        host_id: str,
        ws: WebSocketLike,
        agent_version: str = "",
        *,
        registry: AgentRegistry,
        clock: Callable[[], float] = time.monotonic,
        stream_queue_max: int = STREAM_QUEUE_MAX,
    ) -> None:
        self.host_id = host_id
        #: Reported by the agent's ``hello`` frame; unknown until it arrives.
        self.agent_version = agent_version
        self.connected_at: datetime = datetime.now(UTC)
        #: Pending one-shot requests, keyed by the request id being echoed.
        self.pending: dict[str, asyncio.Future[Frame]] = {}
        #: Open streams, keyed by the ``stream_id`` the agent tags frames with.
        self.streams: dict[str, StreamHandle] = {}
        self.seq: SeqTracker = SeqTracker()
        self.router: StreamRouter = StreamRouter()
        #: Per-stream queue bound this connection's handles are created with.
        self.stream_queue_max = stream_queue_max
        self._ws = ws
        self._registry = registry
        self._clock = clock
        self._connected_monotonic = self._clock()
        self.last_pong_at: float = self._connected_monotonic
        self._write_lock = asyncio.Lock()
        self._dead = False
        self._close_sent = False
        self._read_task: asyncio.Task[None] | None = None
        self.router.register(FrameType.HELLO, self._on_hello)
        self.router.register(FrameType.PING, self._on_ping)
        self.router.register(FrameType.RESPONSE, self._on_response)
        self.router.register(FrameType.STREAM_DATA, self._on_stream_data)
        self.router.register(FrameType.STREAM_END, self._on_stream_end)
        self.router.register(FrameType.STREAM_ERROR, self._on_stream_error)

    async def send(self, frame: Frame) -> None:
        """Write one frame to the socket under the connection's write lock.

        A WebSocket cannot be written concurrently, and requests, stream openers
        and stream-control frames interleave from many tasks, so every write
        takes the one lock. A failure marks the connection dead — later sends are
        refused at once — and raises ``agent_offline`` chained to the socket's
        own error. Failing the work that is outstanding is left to the read loop,
        which owns the connection's death: it sees the broken socket on its next
        read and runs the same cleanup as any other disconnect, so a caller's
        specific error (a stream opener's ``agent_error``, say) is not overwritten
        here. The frame is never logged: its payload is an operator's keystrokes
        or a host's data.

        The 262,144-byte frame bound holds on this side of the channel too
        (:data:`app.agent_hub.protocol.MAX_FRAME_BYTES`): the agent refuses a larger
        frame with ``ErrReadLimit`` and drops the whole socket, failing every stream
        and pending request on that host, so an over-size frame is refused here
        first with ``400 validation_error`` — before anything is written and without
        marking the connection dead, so the next well-formed frame still travels.
        The refusal names the bound and never the frame's content.
        """
        if self._dead:
            raise AppError(
                code=ErrorCode.agent_offline,
                message="agent connection closed",
                status_code=503,
                details={"host_id": self.host_id},
            )
        text = frame.encode()
        try:
            encoded = text.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise AppError(
                code=ErrorCode.validation_error,
                message="frame text is not valid UTF-8",
                status_code=400,
                details={"host_id": self.host_id},
            ) from exc
        if len(encoded) > MAX_FRAME_BYTES:
            raise AppError(
                code=ErrorCode.validation_error,
                message=f"frame exceeds {MAX_FRAME_BYTES} bytes",
                status_code=400,
                details={"host_id": self.host_id},
            )
        try:
            async with self._write_lock:
                await self._ws.send_text(text)
        except Exception as exc:
            self._dead = True
            raise AppError(
                code=ErrorCode.agent_offline,
                message="agent connection lost",
                status_code=503,
                details={"host_id": self.host_id},
            ) from exc

    async def read_loop(self) -> None:
        """Read and dispatch frames until the socket ends, then clean up after it.

        The connection's single reader. Every frame that decodes refreshes
        :attr:`last_pong_at`: any inbound frame proves the agent is alive, and
        the agent's explicit ``ping`` is only the commonest case — this is
        exactly what :meth:`is_stale` measures. A frame whose type belongs to the
        outbound vocabulary is a protocol fault on this connection and closes it
        with 1011.

        Every exit path ends in the same cleanup — the peer closing, a protocol
        fault, an unexpected error — and all of them fail what is outstanding so
        no caller is left waiting. Cancellation cleans up and is re-raised,
        because a cancelled read loop is a shutdown or a replacement rather than
        a fault.
        """
        reason = "agent_disconnected"
        try:
            while True:
                raw = await self._ws.receive_text()
                frame = Frame.decode(raw)
                self.last_pong_at = self._clock()
                if frame.type not in INBOUND_TYPES:
                    logger.warning(
                        "unexpected inbound frame type",
                        extra={"host_id": self.host_id, "frame_type": str(frame.type)},
                    )
                    reason = "protocol_error"
                    await self.close(CLOSE_PROTOCOL_ERROR, "unexpected frame type")
                    return
                await self.router.dispatch(frame, self)
        except WebSocketDisconnect:
            reason = "agent_disconnected"
        except AppError as exc:
            reason = "protocol_error"
            logger.warning(
                "agent protocol error",
                extra={"host_id": self.host_id, "error": exc.message},
            )
            await self.close(CLOSE_PROTOCOL_ERROR, "protocol error")
        except asyncio.CancelledError:
            reason = "connection_cancelled"
            raise
        except Exception:
            reason = "connection_error"
            logger.exception("agent channel failed", extra={"host_id": self.host_id})
            with contextlib.suppress(Exception):
                await self.close(CLOSE_PROTOCOL_ERROR, "connection error")
        finally:
            self.fail_all(reason)
            self._registry.unregister(self.host_id, reason, connection=self)

    def fail_all(self, reason: str) -> None:
        """Fail every pending request and open stream, synchronously.

        Called whenever the connection goes away, so nothing waits on an answer
        that can no longer come: each pending future is failed with
        ``agent_offline`` and each stream handle is failed with the same reason.
        Every future is also marked read, so asyncio never reports "Future
        exception was never retrieved" for a caller that had already given up.
        """
        pending = list(self.pending.values())
        self.pending.clear()
        for future in pending:
            if not future.done():
                future.set_exception(
                    AppError(
                        code=ErrorCode.agent_offline,
                        message=reason or "agent offline",
                        status_code=503,
                        details={"host_id": self.host_id},
                    )
                )
            _consume_exception(future)
        streams = list(self.streams.items())
        self.streams.clear()
        for stream_id, handle in streams:
            handle.fail(reason or "agent offline")
            self.seq.drop(stream_id)

    async def close(self, code: int = CLOSE_HOST_RESTART, reason: str = "") -> None:
        """Fail everything outstanding and close the socket, idempotently.

        1001 (``CLOSE_HOST_RESTART``) is what the agent channel is closed with
        when the backend shuts down or replaces a connection: the agent reads it
        as "the control plane is unavailable" and reconnects with backoff, rather
        than as an authentication failure it must not retry. 1012 belongs to the
        dashboard stream and 1008 is issued by the agent route before a connection
        ever reaches this registry. A close error is logged at debug and
        swallowed, because the socket may already be gone.
        """
        if self._close_sent:
            return
        self._close_sent = True
        self._dead = True
        self.fail_all(reason or "agent connection closed")
        try:
            await self._ws.close(code=code, reason=_clip_close_reason(reason))
        except Exception as exc:
            logger.debug(
                "agent socket close failed",
                extra={"host_id": self.host_id, "close_code": code, "error": type(exc).__name__},
            )

    def is_stale(self, now: float | None = None) -> bool:
        """Whether this connection has been silent past the liveness deadline.

        The deadline is plan 0.7.3's: the server pings every
        ``SERVER_PING_INTERVAL`` (20 s) and expects an answer within
        ``PONG_TIMEOUT`` (10 s), so a connection that has produced nothing for
        30 s is dead. ``now`` is a ``clock()`` reading and is a parameter so a
        test can step past the deadline without sleeping.
        """
        current = self._clock() if now is None else now
        return current - self.last_pong_at > SERVER_PING_INTERVAL + PONG_TIMEOUT

    def stats(self) -> dict[str, int]:
        """Counts of this connection's outstanding work."""
        return {"pending_requests": len(self.pending), "open_streams": len(self.streams)}

    def uptime_seconds(self) -> float:
        """How long this connection has been live, measured on the injected clock."""
        return max(0.0, self._clock() - self._connected_monotonic)

    def attach_read_task(self, task: asyncio.Task[None]) -> None:
        """Hold a strong reference to the read task for the life of the connection.

        Without it the loop could collect the task mid-flight; the registry also
        keeps it in its background set.
        """
        self._read_task = task

    def take_read_task(self) -> asyncio.Task[None] | None:
        """Hand over the read task, if one is still attached, and forget it."""
        task = self._read_task
        self._read_task = None
        return task

    async def _on_hello(self, frame: Frame, _connection: ConnectionLike) -> None:
        """Adopt the agent version an inbound ``hello`` declares."""
        version = frame.payload.get("agent_version")
        if isinstance(version, str) and version:
            self.agent_version = version

    async def _on_ping(self, frame: Frame, _connection: ConnectionLike) -> None:
        """Answer the agent's application-level ping with a pong echoing its id."""
        await self.send(pong_frame(frame.id))

    async def _on_response(self, frame: Frame, _connection: ConnectionLike) -> None:
        """Complete the future waiting on the request id this response echoes."""
        if not frame.id:
            logger.debug("agent response without a request id", extra={"host_id": self.host_id})
            return
        future = self.pending.pop(frame.id, None)
        if future is None:
            # A late answer to a request that already timed out is normal.
            logger.debug(
                "agent response for an unknown request id", extra={"host_id": self.host_id}
            )
            return
        if future.done():
            return
        message = _response_error_message(frame)
        if message is None:
            future.set_result(frame)
            return
        future.set_exception(
            AppError(
                code=ErrorCode.agent_error,
                message=message,
                status_code=502,
                details={"host_id": self.host_id},
            )
        )

    async def _on_stream_data(self, frame: Frame, _connection: ConnectionLike) -> None:
        """Hand one stream frame to its handle, counting any sequence gap."""
        stream_id = frame.stream_id
        if not stream_id:
            logger.debug("stream.data without a stream id", extra={"host_id": self.host_id})
            return
        handle = self.streams.get(stream_id)
        if handle is None:
            # The stream was closed here while the agent was still sending: the
            # frame is dropped rather than given state of its own.
            logger.debug(
                "stream.data for an unknown stream",
                extra={"host_id": self.host_id, "stream_id": stream_id},
            )
            return
        if frame.seq is not None:
            gap = self.seq.observe(stream_id, frame.seq)
            if gap:
                logger.debug(
                    "stream sequence gap",
                    extra={"host_id": self.host_id, "stream_id": stream_id, "dropped": gap},
                )
        handle.push(frame)

    async def _on_stream_end(self, frame: Frame, _connection: ConnectionLike) -> None:
        """Finish the stream the agent just ended."""
        stream_id = frame.stream_id
        if not stream_id:
            return
        handle = self.streams.pop(stream_id, None)
        self.seq.drop(stream_id)
        if handle is not None:
            handle.finish(frame.payload)

    async def _on_stream_error(self, frame: Frame, _connection: ConnectionLike) -> None:
        """Fail the stream the agent reported an error on."""
        stream_id = frame.stream_id
        if not stream_id:
            return
        handle = self.streams.pop(stream_id, None)
        self.seq.drop(stream_id)
        if handle is not None:
            handle.fail(frame.error or "stream failed", offline=False)

    def __repr__(self) -> str:
        """A bounded description: identity and counts, never a payload."""
        return (
            f"AgentConnection(host_id={self.host_id:.64}, "
            f"agent_version={self.agent_version:.32}, "
            f"pending={len(self.pending)}, streams={len(self.streams)})"
        )


class AgentRegistry:
    """Every live agent control channel this process holds.

    The registry is the control plane's only route to a host: a caller asks for
    :meth:`request` (one frame, one answer) or :meth:`open_stream` (a sequence of
    frames), and a host with no channel is refused at once with
    ``agent_offline`` rather than made to wait. It keeps no connection state of
    its own beyond the map — the socket, the futures and the streams live on the
    :class:`AgentConnection` — and it starts no loop: :meth:`reap_dead_connections`
    is a plain coroutine for the scheduler to call.
    """

    def __init__(self) -> None:
        self._connections: dict[str, AgentConnection] = {}
        self._background: set[asyncio.Task[None]] = set()
        self._presence_tail: asyncio.Task[None] | None = None
        self._presence: PresenceListener | None = None

    def register(
        self,
        host_id: str,
        ws: WebSocketLike,
        agent_version: str = "",
    ) -> AgentConnection:
        """Attach a host's socket and start reading from it.

        Must be called from a coroutine — the agent route handler is the caller —
        because the read loop is started as a task on the running loop. Registering
        a host that already has a connection is what a reconnect after a network
        flap looks like, and it replaces the old connection: everything on the old
        one is failed with ``replaced_by_reconnect`` and its socket is closed with
        1001, and no disconnect is reported, because the host is still up. One
        ``on_connected`` is emitted per registration and one ``on_disconnected`` per
        real removal.
        """
        if not host_id.strip():
            raise AppError(
                code=ErrorCode.agent_error,
                message="host id is required to register an agent channel",
            )
        loop = asyncio.get_running_loop()
        replaced = self._connections.pop(host_id, None)
        if replaced is not None:
            replaced.fail_all("replaced_by_reconnect")
            replaced_task = replaced.take_read_task()
            if replaced_task is not None and not replaced_task.done():
                replaced_task.cancel()
            self._spawn(replaced.close(CLOSE_HOST_RESTART, "replaced"))
            logger.info(
                "agent channel replaced",
                extra={"host_id": host_id, "agent_version": agent_version},
            )
        connection = AgentConnection(
            host_id,
            ws,
            agent_version,
            registry=self,
            stream_queue_max=STREAM_QUEUE_MAX,
        )
        self._connections[host_id] = connection
        task: asyncio.Task[None] = loop.create_task(
            self._run_read_loop(connection), name=f"agent-channel-{host_id}"
        )
        connection.attach_read_task(task)
        self._background.add(task)
        task.add_done_callback(self._background.discard)
        logger.info(
            "agent channel connected",
            extra={"host_id": host_id, "agent_version": connection.agent_version},
        )
        self._spawn_presence(self._notify_connected(host_id))
        return connection

    def unregister(
        self,
        host_id: str,
        reason: str,
        *,
        connection: AgentConnection | None = None,
    ) -> None:
        """Forget a host's connection and report the disconnect.

        With ``connection`` given, the removal happens only if that is still the
        registered connection: a read loop that exits after a reconnect replaced it
        must not remove the new one or report the host down. Without it, whatever
        is registered for the host is removed. Idempotent — an unknown host is a
        no-op, so a read loop's cleanup never fails after a close that already
        happened.
        """
        current = self._connections.get(host_id)
        if current is None:
            return
        if connection is not None and current is not connection:
            return
        self._connections.pop(host_id, None)
        current.fail_all(reason)
        task = current.take_read_task()
        if task is not None:
            self._background.discard(task)
        logger.info(
            "agent channel disconnected",
            extra={
                "host_id": host_id,
                "reason": reason,
                "connected_seconds": round(current.uptime_seconds(), 1),
            },
        )
        self._spawn_presence(self._notify_disconnected(host_id, reason))

    async def request(
        self,
        host_id: str,
        frame: Frame,
        # The per-call deadline is part of this method's contract (plan 0.7.1:
        # request(host_id, frame, timeout)): container actions pass 60 s while
        # everything else takes the default, so it cannot become one fixed
        # asyncio.timeout inside the body. ASYNC109 is waived for this parameter.
        timeout: float = _DEFAULT_REQUEST_TIMEOUT,  # noqa: ASYNC109
    ) -> Frame:
        """Send a one-shot request to a host and await its response frame.

        A host with no channel raises ``agent_offline`` (503) immediately, so the
        dashboard shows "runtime unavailable" for that surface while everything
        else on the host keeps working; nothing here waits out a timeout for an
        agent that is not there. ``timeout`` is per call — the default is 30 s and
        container actions pass 60 s — which is why it is an argument and not a
        constant. No answer in time raises ``agent_error`` (502), and an agent
        that answers with an error raises ``agent_error`` carrying its own text.

        The frame is either a ``request`` carrying an ``op`` or a ``config.sync``
        push (plan 0.4.2): both are answered by exactly one ``response`` frame
        echoing the frame's id, which is what pairs the answer with the call.
        """
        connection = self._connections.get(host_id)
        if connection is None:
            raise AppError(
                code=ErrorCode.agent_offline,
                message="agent offline",
                status_code=503,
                details={"host_id": host_id},
            )
        request_id = frame.id
        # A ``config.sync`` push is answered by one ``response`` frame like a
        # request is, and is identified by its own type rather than by an ``op``
        # (plan 0.4.2): it is the one other frame this one-answer path carries.
        if frame.type not in {FrameType.REQUEST, FrameType.CONFIG_SYNC} or not request_id:
            raise AppError(
                code=ErrorCode.agent_error,
                message="a request needs a request frame with an id",
                status_code=400,
                details={"host_id": host_id},
            )
        future: asyncio.Future[Frame] = asyncio.get_running_loop().create_future()
        connection.pending[request_id] = future
        try:
            await connection.send(frame)
            async with asyncio.timeout(timeout):
                return await future
        except TimeoutError as exc:
            raise AppError(
                code=ErrorCode.agent_error,
                message=f"agent did not answer within {timeout}s",
                status_code=502,
                details={"host_id": host_id, "timeout_seconds": timeout},
            ) from exc
        finally:
            if connection.pending.get(request_id) is future:
                del connection.pending[request_id]
            if not future.done():
                # The send itself failed, so nothing will ever answer this
                # future: cancel it rather than leave it pending for the life
                # of the connection.
                future.cancel()
            _consume_exception(future)

    def open_stream(self, host_id: str, frame: Frame) -> StreamHandle:
        """Open a stream to a host and return the handle its frames arrive on.

        Synchronous by contract: the ``stream.open`` frame is sent as a scheduled
        task and the caller reads frames with :meth:`StreamHandle.recv`. If that
        send fails the handle is failed with ``agent_error``, so a consumer
        awaiting ``recv`` gets an error instead of hanging. The handle's keepalive
        task is started here, so every stream this registry opens carries one
        ``stream.keepalive`` every :data:`app.agent_hub.protocol.STREAM_KEEPALIVE_INTERVAL`
        seconds until it terminates and the agent's orphan reaper never sees a live
        stream fall silent (plan 0.4.5).
        """
        connection = self._connections.get(host_id)
        if connection is None:
            raise AppError(
                code=ErrorCode.agent_offline,
                message="agent offline",
                status_code=503,
                details={"host_id": host_id},
            )
        if frame.type is not FrameType.STREAM_OPEN:
            raise AppError(
                code=ErrorCode.agent_error,
                message="open_stream needs a stream.open frame",
                status_code=400,
                details={"host_id": host_id},
            )
        op = frame.payload.get("op")
        if not isinstance(op, str) or not op:
            raise AppError(
                code=ErrorCode.agent_error,
                message="a stream.open frame carries no operation",
                status_code=400,
                details={"host_id": host_id},
            )
        if not frame.stream_id:
            frame.stream_id = new_ulid()
        stream_id = frame.stream_id
        if stream_id in connection.streams:
            raise AppError(
                code=ErrorCode.agent_error,
                message="stream is already open on this host",
                status_code=409,
                details={"host_id": host_id, "stream_id": stream_id},
            )
        handle = StreamHandle(
            connection=connection,
            stream_id=stream_id,
            op=op,
            queue_max=connection.stream_queue_max,
        )
        connection.streams[stream_id] = handle
        handle.start_keepalive()
        self._spawn(self._send_stream_open(connection, frame, handle))
        return handle

    def is_connected(self, host_id: str) -> bool:
        """Whether a control channel is currently registered for ``host_id``."""
        return host_id in self._connections

    def connected_hosts(self) -> list[str]:
        """Every host id with a live channel, sorted so a caller's output is stable."""
        return sorted(self._connections)

    def open_stream_count(self, host_id: str) -> int:
        """How many streams the host has open; zero when it has no channel."""
        connection = self._connections.get(host_id)
        return 0 if connection is None else len(connection.streams)

    async def aclose_host(
        self,
        host_id: str,
        reason: str = "closed",
        code: int = CLOSE_HOST_RESTART,
    ) -> None:
        """Close a host's channel from this side and report the disconnect.

        Everything outstanding is failed before the socket goes away, so a caller
        awaiting a request or a stream learns of the closure. The read loop is
        cancelled unless it is the caller, and its own cleanup is a no-op because
        the connection has already been forgotten here.
        """
        connection = self._connections.pop(host_id, None)
        if connection is None:
            return
        connection.fail_all(reason)
        logger.info(
            "agent channel closed",
            extra={
                "host_id": host_id,
                "reason": reason,
                "close_code": code,
                "connected_seconds": round(connection.uptime_seconds(), 1),
            },
        )
        self._spawn_presence(self._notify_disconnected(host_id, reason))
        task = connection.take_read_task()
        if task is not None:
            self._background.discard(task)
            if not task.done() and task is not asyncio.current_task():
                task.cancel()
        await connection.close(code, reason)

    async def close_all(self, reason: str = "backend_restart") -> None:
        """Close every channel, as the lifespan shutdown does inside its 10 s budget.

        Each socket is closed with 1001 (``CLOSE_HOST_RESTART``): the agent reads
        that as "the control plane is unavailable" and reconnects with backoff
        instead of storming. 1012 belongs to the dashboard stream and is never
        used on an agent socket; 1008 is issued by the agent route before a
        connection reaches this registry. After the sockets are closed, the work a
        shutdown just scheduled — the disconnect notifications and the cancelled
        read loops — is given a bounded chance to finish, so a restart does not
        lose the record that a host went away.

        The bound is unconditional: this returns ``_DRAIN_TIMEOUT`` seconds after
        the sockets close whether or not the remaining work finished. Whatever is
        still running at the deadline has cancellation requested and is left to
        wind down on its own — the drain never waits on a task that ignores a
        cancellation — and the overrun is logged as a warning, because a shutdown
        that ran out of time is a fact an operator has to be able to see
        (plan 0.14.1).
        """
        for host_id in list(self._connections):
            await self.aclose_host(host_id, reason, CLOSE_HOST_RESTART)
        pending = [task for task in list(self._background) if not task.done()]
        if not pending:
            return
        # ``asyncio.wait`` returns at the deadline by itself, whereas a gather only
        # completes once every task in it has: one task that swallows cancellation
        # would hold the shutdown past its budget (plan 0.7.3).
        _, still_running = await asyncio.wait(pending, timeout=_DRAIN_TIMEOUT)
        if not still_running:
            return
        for task in still_running:
            task.cancel()
        logger.warning(
            "agent-hub drain timed out; cancelled remaining background tasks",
            extra={
                "pending_tasks": len(still_running),
                "drain_timeout_seconds": _DRAIN_TIMEOUT,
            },
        )

    async def reap_dead_connections(self, now: float | None = None) -> list[str]:
        """Close channels that have been silent past the liveness deadline.

        Returns the host ids that were reaped, so the caller can log or count
        them. ``now`` is a ``clock()`` reading and exists so a test can step past
        the deadline without sleeping.

        The scheduler is expected to call this every 10 s: the control plane pings
        each agent every 20 s and a connection silent for 30 s is dead, so 10 s is
        the cadence at which a dead channel is noticed within one report interval.
        This method owns no loop of its own — no task at import, no background
        thread.
        """
        stale = [
            host_id
            for host_id, connection in list(self._connections.items())
            if connection.is_stale(now)
        ]
        for host_id in stale:
            await self.aclose_host(host_id, "agent_restarted")
        return stale

    def set_presence_listener(self, listener: PresenceListener | None) -> None:
        """Install, or clear with ``None``, the listener that hears presence events."""
        self._presence = listener

    def stats(self) -> dict[str, int]:
        """Counts for ``GET /system/health``: connections, pending requests, open streams."""
        connections = list(self._connections.values())
        return {
            "connected": len(connections),
            "pending_requests": sum(len(connection.pending) for connection in connections),
            "open_streams": sum(len(connection.streams) for connection in connections),
        }

    async def _run_read_loop(self, connection: AgentConnection) -> None:
        """Run a connection's read loop, logging anything that escapes it."""
        try:
            await connection.read_loop()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("agent read loop crashed", extra={"host_id": connection.host_id})
            self.unregister(connection.host_id, "connection_error", connection=connection)

    async def _send_stream_open(
        self,
        connection: AgentConnection,
        frame: Frame,
        handle: StreamHandle,
    ) -> None:
        """Send a stream's opener, failing its handle when the send does not land."""
        try:
            await connection.send(frame)
        except AppError as exc:
            logger.debug(
                "stream.open could not be sent",
                extra={
                    "host_id": connection.host_id,
                    "stream_id": handle.stream_id,
                    "reason": exc.message,
                },
            )
            connection.streams.pop(handle.stream_id, None)
            connection.seq.drop(handle.stream_id)
            handle.fail(f"stream.open could not be sent: {exc.message}", offline=False)

    async def _notify_connected(self, host_id: str) -> None:
        """Tell the presence listener that a host's channel came up."""
        listener = self._presence
        if listener is None:
            return
        await listener.on_connected(host_id)

    async def _notify_disconnected(self, host_id: str, reason: str) -> None:
        """Tell the presence listener that a host's channel went away, and why."""
        listener = self._presence
        if listener is None:
            return
        await listener.on_disconnected(host_id, reason)

    def _spawn(self, coro: Coroutine[Any, Any, None]) -> None:
        """Schedule a fire-and-forget task, logging rather than propagating a failure.

        ``register``, ``unregister`` and ``open_stream`` are synchronous, so
        anything that must be awaited — a listener call, a best-effort socket
        close, the send of a stream's opener — is scheduled here. The task is kept
        in a set for its lifetime so the loop cannot collect it mid-flight, and a
        failure is logged and swallowed: a listener or close bug must never break a
        channel.
        """
        loop = _current_loop()
        if loop is None:
            logger.warning("no running event loop; dropping agent-hub background task")
            coro.close()
            return
        task = loop.create_task(self._guard(coro))
        self._background.add(task)
        task.add_done_callback(self._background.discard)

    def _spawn_presence(self, coro: Coroutine[Any, Any, None]) -> None:
        """Schedule a presence notification behind the one scheduled before it.

        A connect and a disconnect are not state this module keeps: the listener
        turns them into database writes. Running the notifications in the order
        the events happened is what stops a fast reconnect from being recorded
        after its own disconnect.
        """
        loop = _current_loop()
        if loop is None:
            logger.warning("no running event loop; dropping presence notification")
            coro.close()
            return
        previous = self._presence_tail
        task = loop.create_task(self._presence_chain(previous, coro))
        self._background.add(task)
        task.add_done_callback(self._forget_background)
        self._presence_tail = task

    def _forget_background(self, task: asyncio.Task[None]) -> None:
        """Drop a finished task from the background set and clear it if it is the tail."""
        self._background.discard(task)
        if self._presence_tail is task:
            self._presence_tail = None

    async def _presence_chain(
        self,
        previous: asyncio.Task[None] | None,
        coro: Coroutine[Any, Any, None],
    ) -> None:
        """Await the presence notification scheduled before this one, then this one.

        The wait on ``previous`` goes through :func:`asyncio.wait` rather than
        ``await previous``. Awaiting the task would hand this chain the previous
        task's cancellation as its own: a cancelled chain would swallow that
        ``CancelledError``, go on to run its listener and never complete, which is
        what let a stalled listener hold ``close_all`` past its drain bound.
        ``asyncio.wait`` sees the previous task finish whatever its outcome, leaves
        it running when this chain is cancelled, and raises here only for this
        chain's own cancellation.
        """
        if previous is not None and not previous.done():
            try:
                await asyncio.wait((previous,))
            except asyncio.CancelledError:
                # Cancelled before this notification started: close the listener
                # coroutine we were handed, since nothing will ever await it.
                coro.close()
                raise
        try:
            await coro
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.warning("presence listener failed", exc_info=True)

    async def _guard(self, coro: Coroutine[Any, Any, None]) -> None:
        """Await a background coroutine, logging a failure instead of propagating it."""
        try:
            await coro
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.warning("agent-hub background task failed", exc_info=True)


#: The process-wide registry every service and route uses. One process holds one
#: map; sharing it across processes is out of scope (plan 0.9.2).
registry: AgentRegistry = AgentRegistry()


def reset_registry() -> None:
    """Replace the module-level registry with a fresh, empty one.

    For tests, and nothing else. Synchronous by design: it does not await the
    closes of connections the previous registry held, so a test that needs those
    awaited calls ``await registry.close_all()`` first.
    """
    global registry
    registry = AgentRegistry()


def set_presence_listener(listener: PresenceListener | None) -> None:
    """Install the presence listener on the module-level registry.

    The one call ``app.main`` makes, so nothing else has to reach for
    :data:`registry` and install it by hand.
    """
    registry.set_presence_listener(listener)


def stats() -> dict[str, int]:
    """Counts for the module-level registry: connections, pending requests, open streams."""
    return registry.stats()
