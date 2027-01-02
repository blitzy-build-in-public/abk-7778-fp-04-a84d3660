"""Unit tests for the in-process agent control-channel registry in ``app.agent_hub.registry``.

``AgentRegistry`` is the control plane's only route to a host: every operator action that
reaches an agent — a container listing, a terminal, a deployment, a log backfill — travels
through ``AgentRegistry.request`` or ``AgentRegistry.open_stream``, and every host connect
or disconnect reaches the rest of the application through the ``PresenceListener`` seam.
This suite pins that contract on both branches of each entry point: registration and
replacement on the running loop, presence-notification order and listener isolation,
the bounded drain ``close_all`` gives a shutdown even when a listener stalls, per-request
correlation and error mapping with pending-future cleanup, the bounded per-stream queue
and its idempotent terminal states, the per-connection send, close and read-loop
lifecycle with the 123-byte close-reason bound and the injected-clock liveness deadline,
and the module-level singleton helpers. Everything is driven through a fake
``WebSocketLike`` socket and a recording ``PresenceListener`` on the event loop only — no
network, no real socket and no database — with ``now=`` supplied wherever the API takes it
so the liveness tests never sleep on the wall clock.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import AsyncIterator, Callable
from typing import Any

import pytest
from starlette.websockets import WebSocketDisconnect

from app.agent_hub import registry as registry_module
from app.agent_hub.protocol import (
    CLOSE_HOST_RESTART,
    CLOSE_PROTOCOL_ERROR,
    INBOUND_TYPES,
    MAX_FRAME_BYTES,
    OP_DOCKER_LOGS,
    OP_LOGS_READ,
    OP_PROBE_RUN,
    OP_PTY_CLOSE,
    OP_PTY_INPUT,
    OP_PTY_OPEN,
    OP_PTY_RESIZE,
    OP_STREAM_KEEPALIVE,
    PONG_TIMEOUT,
    SERVER_PING_INTERVAL,
    Frame,
    FrameType,
    pong_frame,
    request_frame,
    stream_open_frame,
)
from app.agent_hub.registry import (
    STREAM_QUEUE_MAX,
    AgentConnection,
    AgentRegistry,
    StreamHandle,
    reset_registry,
    set_presence_listener,
    stats,
)
from app.schemas.common import AppError, ErrorCode

HOST_ID = "host-primary"
OTHER_HOST_ID = "host-secondary"
STREAM_ID = "stream-primary"
# Data a fake frame carries that no repr or error message may ever echo.
PAYLOAD_SECRET = "operator-keystrokes-must-not-leak"
# The warning close_all logs when its bounded drain runs out of time.
DRAIN_TIMEOUT_WARNING = "agent-hub drain timed out; cancelled remaining background tasks"

# Every frame type the control plane may send, which is a protocol fault when inbound.
OUTBOUND_FRAME_TYPES = sorted(
    (member for member in FrameType if member not in INBOUND_TYPES),
    key=lambda member: member.value,
)


class FakeClock:
    """Monotonic clock double: ``__call__`` returns the current value a test steps."""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        """Move the clock forward and return the new reading."""
        self.now += seconds
        return self.now


class FakeSocket:
    """``WebSocketLike`` double built from two queues and a close log.

    ``send_text`` records the decoded :class:`Frame` it was handed (and the raw text),
    ``receive_text`` yields queued frames in order and raises
    :class:`starlette.websockets.WebSocketDisconnect` once ``feed_disconnect`` is reached,
    and ``close`` records the code and reason. A test can arm ``send_error`` or
    ``close_error`` to make that operation fail.
    """

    def __init__(self) -> None:
        self._inbound: asyncio.Queue[tuple[str, object]] = asyncio.Queue()
        self.sent: list[Frame] = []
        self.sent_text: list[str] = []
        self.close_calls: list[tuple[int, str | None]] = []
        self.send_error: BaseException | None = None
        self.close_error: BaseException | None = None

    def feed(self, item: Frame | str) -> None:
        """Queue one inbound frame (or raw text) for ``receive_text``."""
        self._inbound.put_nowait(("text", item))

    def feed_disconnect(self) -> None:
        """Make the next read raise ``WebSocketDisconnect`` after queued frames."""
        self._inbound.put_nowait(("disconnect", None))

    def feed_error(self, error: BaseException) -> None:
        """Make the next read raise ``error`` after queued frames."""
        self._inbound.put_nowait(("error", error))

    async def send_text(self, data: str) -> None:
        if self.send_error is not None:
            raise self.send_error
        self.sent_text.append(data)
        self.sent.append(Frame.decode(data))

    async def receive_text(self) -> str:
        kind, value = await self._inbound.get()
        if kind == "disconnect":
            raise WebSocketDisconnect()
        if kind == "error":
            assert isinstance(value, BaseException)
            raise value
        if isinstance(value, Frame):
            return value.encode()
        assert isinstance(value, str)
        return value

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        self.close_calls.append((code, reason))
        if self.close_error is not None:
            raise self.close_error


class RecordingListener:
    """``PresenceListener`` double recording events in the order they are delivered."""

    def __init__(self) -> None:
        self.events: list[tuple[str, str, str | None]] = []
        self.fail_on: set[str] = set()
        self.gate: asyncio.Event | None = None

    async def on_connected(self, host_id: str) -> None:
        await self._record("connected", host_id, None)

    async def on_disconnected(self, host_id: str, reason: str) -> None:
        await self._record("disconnected", host_id, reason)

    async def _record(self, kind: str, host_id: str, reason: str | None) -> None:
        if self.gate is not None:
            await self.gate.wait()
        if kind in self.fail_on:
            raise RuntimeError(f"presence listener could not record {kind}")
        self.events.append((kind, host_id, reason))


def _hello(agent_version: object = None) -> Frame:
    payload: dict[str, Any] = {} if agent_version is None else {"agent_version": agent_version}
    return Frame(type=FrameType.HELLO, payload=payload)


def _response(
    request_id: str | None,
    payload: dict[str, Any] | None = None,
    *,
    error: str | None = None,
) -> Frame:
    return Frame(type=FrameType.RESPONSE, id=request_id, payload=payload or {}, error=error)


def _stream_data(stream_id: str | None, seq: int | None = None, data: str = "chunk") -> Frame:
    return Frame(
        type=FrameType.STREAM_DATA,
        stream_id=stream_id,
        seq=seq,
        payload={"data": data},
    )


def _stream_end(stream_id: str | None) -> Frame:
    return Frame(type=FrameType.STREAM_END, stream_id=stream_id)


def _stream_end_with(stream_id: str | None, payload: dict[str, Any]) -> Frame:
    """A ``stream.end`` frame carrying the payload a PTY ends its stream with."""
    return Frame(type=FrameType.STREAM_END, stream_id=stream_id, payload=payload)


def _stream_error(stream_id: str | None, error: str | None) -> Frame:
    return Frame(type=FrameType.STREAM_ERROR, stream_id=stream_id, error=error)


def _connect_direct(
    socket: FakeSocket,
    *,
    host_id: str = HOST_ID,
    agent_version: str = "",
    clock: Callable[[], float] = time.monotonic,
    stream_queue_max: int = STREAM_QUEUE_MAX,
    registry: AgentRegistry | None = None,
) -> AgentConnection:
    """Build a connection without registering it, for the parts that need an injected clock."""
    return AgentConnection(
        host_id,
        socket,
        agent_version,
        registry=registry if registry is not None else AgentRegistry(),
        clock=clock,
        stream_queue_max=stream_queue_max,
    )


def _make_handle(
    connection: AgentConnection,
    *,
    stream_id: str = STREAM_ID,
    op: str = OP_DOCKER_LOGS,
    queue_max: int = STREAM_QUEUE_MAX,
) -> StreamHandle:
    return StreamHandle(connection=connection, stream_id=stream_id, op=op, queue_max=queue_max)


async def _settle(turns: int = 6) -> None:
    """Let the read loops and background tasks run the turns they need, without sleeping."""
    for _ in range(turns):
        await asyncio.sleep(0)


async def _wait_until(predicate: Callable[[], bool], *, turns: int = 100) -> None:
    """Yield loop turns until ``predicate`` holds, failing loudly if it never does."""
    for _ in range(turns):
        if predicate():
            return
        await asyncio.sleep(0)
    assert predicate(), "condition was not reached in the loop turns allowed"


async def _cancel(task: asyncio.Task[None]) -> None:
    """Cancel a background task and wait for its cancellation to run to completion."""
    if not task.done():
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


def _read_task_for(host_id: str) -> asyncio.Task[None]:
    """Return the live read task ``register`` names ``agent-channel-<host_id>``."""
    name = f"agent-channel-{host_id}"
    matches = [task for task in asyncio.all_tasks() if task.get_name() == name]
    assert len(matches) == 1, matches
    return matches[0]


async def _noop() -> None:
    """A coroutine that finishes immediately, for a finished-task stand-in."""


@pytest.fixture
async def agent_registry() -> AsyncIterator[AgentRegistry]:
    """A fresh registry per test, with every connection it leaves behind closed afterwards."""
    instance = AgentRegistry()
    try:
        yield instance
    finally:
        await instance.close_all("test_cleanup")
        await _settle()


def _isort_order(name: str) -> tuple[int, str]:
    """Order an export the way the repository's isort ``order-by-type`` rule does."""
    if name.isupper():
        return (0, name)
    if name[:1].isupper():
        return (1, name)
    return (2, name)


def test_module_all_is_sorted_duplicate_free_and_names_only_defined_attributes() -> None:
    exported = registry_module.__all__
    defined = vars(registry_module)

    assert exported == sorted(exported, key=_isort_order)
    assert len(exported) == len(set(exported))
    assert [name for name in exported if name not in defined] == []
    for name in exported:
        assert getattr(registry_module, name) is defined[name]


def test_public_stream_queue_bound_is_the_shared_256_frame_ceiling() -> None:
    assert STREAM_QUEUE_MAX == 256
    assert StreamHandle.STREAM_QUEUE_MAX == STREAM_QUEUE_MAX
    assert registry_module.STREAM_QUEUE_MAX is STREAM_QUEUE_MAX


def test_reset_registry_replaces_the_module_singleton_with_a_fresh_empty_registry() -> None:
    previous = registry_module.registry

    try:
        reset_registry()

        assert registry_module.registry is not previous
        assert isinstance(registry_module.registry, AgentRegistry)
        assert stats() == {"connected": 0, "pending_requests": 0, "open_streams": 0}
        assert registry_module.registry.is_connected(HOST_ID) is False
    finally:
        reset_registry()


def test_open_stream_raises_agent_offline_outside_a_running_loop() -> None:
    registry = AgentRegistry()

    with pytest.raises(AppError) as excinfo:
        registry.open_stream(HOST_ID, stream_open_frame(OP_DOCKER_LOGS))

    assert excinfo.value.code is ErrorCode.agent_offline
    assert excinfo.value.status_code == 503
    assert excinfo.value.message == "agent offline"
    assert excinfo.value.details == {"host_id": HOST_ID}


# --------------------------------------------------------------------------- StreamHandle


def test_stream_handle_exposes_its_identity_and_starts_open() -> None:
    connection = _connect_direct(FakeSocket())
    handle = _make_handle(connection, stream_id="stream-7", op="docker.logs")

    assert handle.stream_id == "stream-7"
    assert handle.op == "docker.logs"
    assert handle.host_id == HOST_ID
    assert handle.frame_type is FrameType.STREAM_OPEN
    assert handle.closed is False
    assert handle.dropped == 0

    handle.finish()

    assert handle.closed is True


@pytest.mark.parametrize("queue_max", [0, -1, -128], ids=["zero", "minus-one", "minus-128"])
def test_stream_handle_rejects_a_queue_bound_below_one(queue_max: int) -> None:
    connection = _connect_direct(FakeSocket())

    with pytest.raises(ValueError, match="queue_max must be at least 1"):
        _make_handle(connection, queue_max=queue_max)


async def test_stream_handle_default_queue_holds_the_public_bound_before_dropping() -> None:
    connection = _connect_direct(FakeSocket())
    handle = _make_handle(connection)

    for index in range(STREAM_QUEUE_MAX):
        handle.push(_stream_data(STREAM_ID, seq=index, data=f"frame-{index}"))

    assert handle.dropped == 0
    handle.push(_stream_data(STREAM_ID, seq=STREAM_QUEUE_MAX, data="overflow"))

    assert handle.dropped == 1
    oldest_kept = await handle.recv()
    assert oldest_kept is not None
    assert oldest_kept.payload == {"data": "frame-1"}


async def test_stream_handle_push_drops_the_oldest_frame_when_the_consumer_stalls() -> None:
    connection = _connect_direct(FakeSocket())
    handle = _make_handle(connection, queue_max=2)
    first = _stream_data(STREAM_ID, seq=0, data="first")
    second = _stream_data(STREAM_ID, seq=1, data="second")
    third = _stream_data(STREAM_ID, seq=2, data="third")

    handle.push(first)
    handle.push(second)
    handle.push(third)

    assert handle.dropped == 1
    assert await handle.recv() is second
    assert await handle.recv() is third


async def test_stream_handle_push_after_termination_is_ignored_and_recv_stays_exhausted() -> None:
    connection = _connect_direct(FakeSocket())
    handle = _make_handle(connection, queue_max=2)

    handle.finish()
    handle.push(_stream_data(STREAM_ID, seq=0, data="late"))

    assert handle.dropped == 0
    assert await handle.recv() is None
    assert await handle.recv() is None


async def test_stream_handle_finish_is_idempotent_and_wakes_a_waiting_consumer() -> None:
    connection = _connect_direct(FakeSocket())
    handle = _make_handle(connection)
    waiting = asyncio.create_task(handle.recv())
    await _settle(2)

    handle.finish()
    handle.finish()

    assert await waiting is None
    assert handle.closed is True


async def test_stream_handle_finish_records_the_end_payload_and_returns_a_copy() -> None:
    connection = _connect_direct(FakeSocket())
    handle = _make_handle(connection)

    handle.finish({"exit_code": 3, "reason": "shell_exit"})

    assert handle.end_payload == {"exit_code": 3, "reason": "shell_exit"}
    assert await handle.recv() is None
    returned = handle.end_payload
    assert returned is not None
    returned["exit_code"] = 99
    assert handle.end_payload == {"exit_code": 3, "reason": "shell_exit"}

    # The first terminal transition decided how the stream ended; a later one adds nothing.
    handle.finish({"reason": "peer_close"})
    assert handle.end_payload == {"exit_code": 3, "reason": "shell_exit"}


async def test_stream_handle_terminal_states_without_a_payload_leave_end_payload_none() -> None:
    connection = _connect_direct(FakeSocket())
    finished = _make_handle(connection, stream_id="stream-finished")
    failed = _make_handle(connection, stream_id="stream-failed")
    closed = _make_handle(connection, stream_id="stream-closed")

    finished.finish()
    finished.finish({})
    failed.fail("connection lost")
    await closed.aclose()

    assert finished.end_payload is None
    assert failed.end_payload is None
    assert closed.end_payload is None


async def test_stream_handle_send_control_writes_one_request_frame(
    caplog: pytest.LogCaptureFixture,
) -> None:
    socket = FakeSocket()
    connection = _connect_direct(socket)
    handle = _make_handle(connection)
    connection.streams[STREAM_ID] = handle

    with caplog.at_level(logging.DEBUG, logger="app.agent_hub.registry"):
        await handle.send_control(OP_PTY_INPUT, {"data": PAYLOAD_SECRET})

    assert len(socket.sent) == 1
    control = socket.sent[0]
    assert control.type is FrameType.REQUEST
    assert control.stream_id == STREAM_ID
    assert control.payload == {"op": OP_PTY_INPUT, "data": PAYLOAD_SECRET}
    assert control.id is not None
    assert control.id != ""
    assert control.seq is None
    assert PAYLOAD_SECRET not in caplog.text


async def test_stream_handle_send_control_carries_geometry(
    caplog: pytest.LogCaptureFixture,
) -> None:
    socket = FakeSocket()
    connection = _connect_direct(socket)
    handle = _make_handle(connection)

    with caplog.at_level(logging.DEBUG, logger="app.agent_hub.registry"):
        await handle.send_control(OP_PTY_RESIZE, {"cols": 120, "rows": 40})

    assert socket.sent[0].payload == {"op": OP_PTY_RESIZE, "cols": 120, "rows": 40}
    description = repr(handle)
    assert "120" not in description
    assert "40" not in description


async def test_stream_handle_send_control_raises_agent_offline_after_termination() -> None:
    socket = FakeSocket()
    connection = _connect_direct(socket)
    handle = _make_handle(connection)

    handle.finish()

    with pytest.raises(AppError) as raised:
        await handle.send_control(OP_PTY_INPUT, {"data": "typed-at-a-prompt"})

    assert raised.value.code is ErrorCode.agent_offline
    assert raised.value.status_code == 503
    assert raised.value.message == "the stream is closed"
    assert raised.value.details == {"host_id": HOST_ID}
    assert socket.sent == []


async def test_stream_handle_send_control_propagates_a_connection_failure() -> None:
    socket = FakeSocket()
    socket.send_error = RuntimeError("write failed")
    connection = _connect_direct(socket)
    handle = _make_handle(connection)

    with pytest.raises(AppError) as raised:
        await handle.send_control(OP_PTY_INPUT, {"data": "typed-at-a-prompt"})

    assert raised.value.code is ErrorCode.agent_offline
    assert raised.value.status_code == 503
    assert raised.value.message == "agent connection lost"


@pytest.mark.parametrize(
    ("offline", "reason", "expected_code", "expected_status", "expected_message"),
    [
        pytest.param(True, "connection lost", ErrorCode.agent_offline, 503, "connection lost"),
        pytest.param(True, "", ErrorCode.agent_offline, 503, "agent offline"),
        pytest.param(False, "boom", ErrorCode.agent_error, 502, "boom"),
        pytest.param(False, "", ErrorCode.agent_error, 502, "stream failed"),
    ],
    ids=["offline-reason", "offline-default", "agent-reason", "agent-default"],
)
async def test_stream_handle_fail_wakes_a_consumer_with_the_documented_error(
    offline: bool,
    reason: str,
    expected_code: ErrorCode,
    expected_status: int,
    expected_message: str,
) -> None:
    connection = _connect_direct(FakeSocket())
    handle = _make_handle(connection)
    waiting = asyncio.create_task(handle.recv())
    await _settle(2)

    handle.fail(reason, offline=offline)

    with pytest.raises(AppError) as excinfo:
        await waiting

    assert excinfo.value.code is expected_code
    assert excinfo.value.status_code == expected_status
    assert excinfo.value.message == expected_message
    assert handle.closed is True
    assert await handle.recv() is None


async def test_stream_handle_fail_after_finish_keeps_the_clean_terminal_state() -> None:
    connection = _connect_direct(FakeSocket())
    handle = _make_handle(connection)

    handle.finish()
    handle.fail("too late", offline=False)

    assert await handle.recv() is None


async def test_stream_handle_aclose_without_notifying_the_agent_removes_every_trace() -> None:
    socket = FakeSocket()
    connection = _connect_direct(socket)
    handle = _make_handle(connection)
    connection.streams[STREAM_ID] = handle
    assert connection.seq.observe(STREAM_ID, 4) is None
    waiting = asyncio.create_task(handle.recv())
    await _settle(2)

    await handle.aclose(notify_agent=False)

    assert await waiting is None
    assert handle.closed is True
    assert connection.streams == {}
    assert connection.seq.last_seq(STREAM_ID) is None
    assert socket.sent == []


async def test_stream_handle_aclose_sends_one_pty_close_and_is_idempotent() -> None:
    """A ``pty.open`` stream closes with the enumerated ``pty.close``, once, on its own id."""
    socket = FakeSocket()
    connection = _connect_direct(socket)
    handle = _make_handle(connection, op=OP_PTY_OPEN)
    connection.streams[STREAM_ID] = handle
    assert connection.seq.observe(STREAM_ID, 0) is None

    await handle.aclose()
    await handle.aclose()

    assert handle.closed is True
    assert connection.streams == {}
    assert connection.seq.last_seq(STREAM_ID) is None
    assert len(socket.sent) == 1
    closing = socket.sent[0]
    assert closing.type is FrameType.REQUEST
    assert closing.stream_id == STREAM_ID
    assert closing.payload == {"op": OP_PTY_CLOSE}
    assert closing.id is not None
    assert closing.id != ""


@pytest.mark.parametrize(
    "op", [OP_DOCKER_LOGS, OP_LOGS_READ], ids=["container-logs", "log-backfill"]
)
async def test_stream_handle_aclose_sends_nothing_for_a_non_terminal_stream(op: str) -> None:
    """No generic close exists: any other stream ends at the agent's orphan reaper.

    Plan 0.4.3 enumerates the host action surface and names no ``stream.close``, so
    closing a log or deploy stream only forgets the handle here; its keepalive stops and
    the agent's 30-second reaper ends the stream (plan 0.4.5).
    """
    socket = FakeSocket()
    connection = _connect_direct(socket)
    handle = _make_handle(connection, op=op)
    connection.streams[STREAM_ID] = handle

    await handle.aclose()

    assert handle.closed is True
    assert connection.streams == {}
    assert socket.sent == []


async def test_stream_handle_aclose_logs_and_swallows_a_failed_pty_close_send(
    caplog: pytest.LogCaptureFixture,
) -> None:
    socket = FakeSocket()
    socket.send_error = RuntimeError("write failed")
    connection = _connect_direct(socket)
    handle = _make_handle(connection, op=OP_PTY_OPEN)
    connection.streams[STREAM_ID] = handle
    with pytest.raises(AppError):
        await connection.send(pong_frame("ping-1"))
    socket.send_error = None
    caplog.clear()

    with caplog.at_level(logging.DEBUG, logger="app.agent_hub.registry"):
        await handle.aclose()

    assert handle.closed is True
    assert connection.streams == {}
    assert socket.sent == []
    messages = [record.getMessage() for record in caplog.records]
    assert "pty.close could not be sent" in messages


# ----------------------------------------------------------------------------- keepalive


def _keepalive_tasks(stream_id: str) -> list[asyncio.Task[Any]]:
    """Every live keepalive task the handle for ``stream_id`` started."""
    name = f"agent-stream-keepalive-{stream_id}"
    return [task for task in asyncio.all_tasks() if task.get_name() == name]


async def _wait_until_elapsed(
    predicate: Callable[[], bool], *, attempts: int = 400, delay: float = 0.005
) -> None:
    """Yield real time until ``predicate`` holds, for the tests that pace a timer."""
    for _ in range(attempts):
        if predicate():
            return
        await asyncio.sleep(delay)
    assert predicate(), "condition was not reached in the time allowed"


async def test_open_stream_keepalives_the_stream_every_interval(
    agent_registry: AgentRegistry, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every stream the registry opens carries ``stream.keepalive`` on its own id.

    The agent's orphan reaper closes a stream whose frames and keepalives have been
    silent for 30 s (plan 0.4.5), so each handle heartbeats at the protocol's interval;
    the test shortens that interval to observe the pace without waiting ten seconds.
    """
    monkeypatch.setattr(registry_module, "STREAM_KEEPALIVE_INTERVAL", 0.005)
    socket = FakeSocket()
    agent_registry.register(HOST_ID, socket)

    handle = agent_registry.open_stream(HOST_ID, stream_open_frame(OP_DOCKER_LOGS))
    await _wait_until_elapsed(
        lambda: (
            len([frame for frame in socket.sent if frame.payload.get("op") == OP_STREAM_KEEPALIVE])
            >= 2
        )
    )

    assert socket.sent[0].type is FrameType.STREAM_OPEN
    keepalives = socket.sent[1:]
    assert keepalives, "the opener is followed by the stream's keepalives"
    for frame in keepalives:
        assert frame.type is FrameType.REQUEST
        assert frame.stream_id == handle.stream_id
        assert frame.payload == {"op": OP_STREAM_KEEPALIVE}
        assert frame.id is not None
        assert frame.id != ""

    await handle.aclose()


async def test_a_directly_built_handle_starts_no_keepalive_until_it_is_started(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(registry_module, "STREAM_KEEPALIVE_INTERVAL", 0.005)
    socket = FakeSocket()
    connection = _connect_direct(socket)
    handle = _make_handle(connection)

    await asyncio.sleep(0.03)
    assert socket.sent == []
    assert _keepalive_tasks(STREAM_ID) == []

    handle.start_keepalive()
    handle.start_keepalive()
    await _wait_until_elapsed(lambda: len(socket.sent) >= 1)

    assert len(_keepalive_tasks(STREAM_ID)) == 1, "a second call starts no second timer"
    assert socket.sent[0].payload == {"op": OP_STREAM_KEEPALIVE}

    handle.finish()
    await _settle()
    assert _keepalive_tasks(STREAM_ID) == [], "finishing the stream cancels its keepalive"


@pytest.mark.parametrize("ending", ["finish", "fail", "aclose", "connection-loss"])
async def test_stream_keepalive_stops_with_its_handle(
    ending: str, agent_registry: AgentRegistry, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every terminal transition cancels the keepalive and nothing further is sent."""
    monkeypatch.setattr(registry_module, "STREAM_KEEPALIVE_INTERVAL", 0.005)
    socket = FakeSocket()
    connection = agent_registry.register(HOST_ID, socket)
    handle = agent_registry.open_stream(HOST_ID, stream_open_frame(OP_DOCKER_LOGS))
    await _wait_until_elapsed(lambda: len(socket.sent) >= 2)
    assert len(_keepalive_tasks(handle.stream_id)) == 1

    if ending == "finish":
        handle.finish()
    elif ending == "fail":
        handle.fail("stream failed", offline=False)
    elif ending == "aclose":
        await handle.aclose()
    else:
        connection.fail_all("connection lost")
    await _wait_until(lambda: _keepalive_tasks(handle.stream_id) == [])

    sent = len(socket.sent)
    await asyncio.sleep(0.02)
    assert len(socket.sent) == sent, "no keepalive follows the stream's terminal transition"


async def test_a_failed_keepalive_send_is_logged_and_ends_the_loop(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A send failure never escapes the keepalive task a caller never awaits."""
    monkeypatch.setattr(registry_module, "STREAM_KEEPALIVE_INTERVAL", 0.005)
    socket = FakeSocket()
    socket.send_error = RuntimeError("write failed")
    connection = _connect_direct(socket)
    handle = _make_handle(connection)
    connection.streams[STREAM_ID] = handle

    with caplog.at_level(logging.DEBUG, logger="app.agent_hub.registry"):
        handle.start_keepalive()
        await _wait_until_elapsed(lambda: _keepalive_tasks(STREAM_ID) == [])

    assert socket.sent == []
    assert handle.closed is False, "an undelivered keepalive is not a stream transition"
    messages = [record.getMessage() for record in caplog.records]
    assert "stream.keepalive could not be sent" in messages
    assert PAYLOAD_SECRET not in caplog.text


async def test_stream_handle_repr_is_bounded_and_carries_no_payload() -> None:
    long_host = "h" * 100
    long_stream = "s" * 100
    connection = _connect_direct(FakeSocket(), host_id=long_host)
    handle = _make_handle(connection, stream_id=long_stream, op="op" * 50)
    handle.push(
        Frame(
            type=FrameType.STREAM_DATA,
            stream_id=long_stream,
            seq=0,
            payload={"data": PAYLOAD_SECRET},
        )
    )

    described = repr(handle)

    assert PAYLOAD_SECRET not in described
    assert long_host not in described
    assert long_stream not in described
    assert ("op" * 50) not in described
    assert f"host_id={'h' * 64}" in described
    assert f"stream_id={'s' * 64}" in described
    assert described.startswith(f"StreamHandle(op={'op' * 32},")


# ------------------------------------------------------------------------ AgentConnection


async def test_connection_initial_state_exposes_the_injected_clock_and_task_holders() -> None:
    clock = FakeClock(500.0)
    connection = _connect_direct(FakeSocket(), agent_version="1.2.3", clock=clock)

    assert connection.host_id == HOST_ID
    assert connection.agent_version == "1.2.3"
    offset = connection.connected_at.utcoffset()
    assert offset is not None
    assert offset.total_seconds() == 0
    assert connection.last_pong_at == 500.0
    assert connection.uptime_seconds() == 0.0
    assert connection.pending == {}
    assert connection.streams == {}
    assert connection.stats() == {"pending_requests": 0, "open_streams": 0}
    assert connection.seq.last_seq(STREAM_ID) is None

    clock.now = 512.5
    assert connection.uptime_seconds() == 12.5
    clock.now = 400.0
    assert connection.uptime_seconds() == 0.0

    current = asyncio.current_task()
    assert current is not None
    connection.attach_read_task(current)
    assert connection.take_read_task() is current
    assert connection.take_read_task() is None


async def test_connection_send_writes_the_encoded_frame_to_the_socket() -> None:
    socket = FakeSocket()
    connection = _connect_direct(socket)
    frame = request_frame(OP_PROBE_RUN, {"service_id": "svc-1"})
    second = pong_frame("ping-1")

    await asyncio.gather(connection.send(frame), connection.send(second))

    assert sorted(socket.sent, key=lambda item: item.type.value) == sorted(
        [frame, second], key=lambda item: item.type.value
    )
    assert sorted(socket.sent_text) == sorted([frame.encode(), second.encode()])
    assert connection.stats() == {"pending_requests": 0, "open_streams": 0}


async def test_connection_send_failure_marks_dead_and_refuses_later_sends() -> None:
    socket = FakeSocket()
    failure = RuntimeError("broken pipe")
    socket.send_error = failure
    connection = _connect_direct(socket)
    frame = pong_frame("ping-1")

    with pytest.raises(AppError) as excinfo:
        await connection.send(frame)

    assert excinfo.value.code is ErrorCode.agent_offline
    assert excinfo.value.status_code == 503
    assert excinfo.value.message == "agent connection lost"
    assert excinfo.value.details == {"host_id": HOST_ID}
    assert excinfo.value.__cause__ is failure

    socket.send_error = None
    with pytest.raises(AppError) as refused:
        await connection.send(frame)

    assert refused.value.code is ErrorCode.agent_offline
    assert refused.value.status_code == 503
    assert refused.value.message == "agent connection closed"
    assert refused.value.details == {"host_id": HOST_ID}
    assert socket.sent == []


def _frame_of_bytes(size: int) -> Frame:
    """Return a frame whose compact UTF-8 JSON encoding is exactly ``size`` bytes."""
    frame = Frame(type=FrameType.STREAM_DATA, stream_id=STREAM_ID, seq=1, payload={"data": ""})
    overhead = len(frame.encode().encode("utf-8"))
    assert size > overhead, "the size asked for cannot hold the envelope"
    frame.payload["data"] = "a" * (size - overhead)
    assert len(frame.encode().encode("utf-8")) == size
    return frame


async def test_connection_send_accepts_a_frame_at_the_bound_and_refuses_one_byte_more() -> None:
    """The 262,144-byte frame bound holds on the write side too (plan 0.4.2)."""
    socket = FakeSocket()
    connection = _connect_direct(socket)
    at_bound = _frame_of_bytes(MAX_FRAME_BYTES)

    await connection.send(at_bound)

    assert socket.sent == [at_bound]

    over = _frame_of_bytes(MAX_FRAME_BYTES + 1)
    with pytest.raises(AppError) as excinfo:
        await connection.send(over)

    assert excinfo.value.code is ErrorCode.validation_error
    assert excinfo.value.status_code == 400
    assert excinfo.value.message == f"frame exceeds {MAX_FRAME_BYTES} bytes"
    assert excinfo.value.details == {"host_id": HOST_ID}
    assert socket.sent == [at_bound], "the over-size frame is refused before anything is written"


async def test_a_refused_over_size_frame_leaves_the_connection_usable(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The refusal turns a whole-channel drop into one refused frame.

    The agent's read limit would close the socket and fail every stream and pending
    request on that host; refusing the frame here leaves the connection alive for the
    next one, and neither the error nor a log record carries the frame's content.
    """
    socket = FakeSocket()
    connection = _connect_direct(socket)
    oversized = Frame(
        type=FrameType.STREAM_DATA,
        stream_id=STREAM_ID,
        seq=1,
        payload={"data": PAYLOAD_SECRET + "x" * MAX_FRAME_BYTES},
    )

    with (
        caplog.at_level(logging.DEBUG, logger="app.agent_hub.registry"),
        pytest.raises(AppError) as excinfo,
    ):
        await connection.send(oversized)

    assert excinfo.value.code is ErrorCode.validation_error
    assert excinfo.value.status_code == 400
    assert PAYLOAD_SECRET not in excinfo.value.message
    assert PAYLOAD_SECRET not in str(excinfo.value.details)
    assert PAYLOAD_SECRET not in caplog.text
    assert socket.sent == []

    after = pong_frame("ping-2")
    await connection.send(after)

    assert socket.sent == [after], "the connection still carries the next frame"


async def test_sending_a_frame_with_a_lone_surrogate_is_refused_without_killing_the_channel() -> (
    None
):
    """A frame that cannot be encoded as UTF-8 is one refused frame, not a dead socket."""
    socket = FakeSocket()
    connection = _connect_direct(socket)
    frame = Frame(
        type=FrameType.STREAM_DATA, stream_id=STREAM_ID, seq=1, payload={"data": "\ud800"}
    )

    with pytest.raises(AppError) as excinfo:
        await connection.send(frame)

    assert excinfo.value.code is ErrorCode.validation_error
    assert excinfo.value.status_code == 400
    assert excinfo.value.message == "frame text is not valid UTF-8"
    assert excinfo.value.details == {"host_id": HOST_ID}
    assert socket.sent == []

    after = pong_frame("ping-3")
    await connection.send(after)

    assert socket.sent == [after], "the refused frame did not mark the connection dead"


async def test_connection_fail_all_fails_pending_requests_and_handles_and_consumes_them() -> None:
    connection = _connect_direct(FakeSocket())
    loop = asyncio.get_running_loop()
    pending: asyncio.Future[Frame] = loop.create_future()
    resolved: asyncio.Future[Frame] = loop.create_future()
    resolved_frame = _response("done")
    resolved.set_result(resolved_frame)
    failed: asyncio.Future[Frame] = loop.create_future()
    failed.set_exception(RuntimeError("already failed"))
    cancelled: asyncio.Future[Frame] = loop.create_future()
    cancelled.cancel()
    connection.pending.update(
        {"pending": pending, "resolved": resolved, "failed": failed, "cancelled": cancelled}
    )
    handle = _make_handle(connection)
    connection.streams[STREAM_ID] = handle
    assert connection.seq.observe(STREAM_ID, 2) is None

    connection.fail_all("connection_lost")

    assert connection.pending == {}
    assert connection.streams == {}
    assert connection.seq.last_seq(STREAM_ID) is None
    with pytest.raises(AppError) as excinfo:
        await pending
    assert excinfo.value.code is ErrorCode.agent_offline
    assert excinfo.value.status_code == 503
    assert excinfo.value.message == "connection_lost"
    assert excinfo.value.details == {"host_id": HOST_ID}
    assert resolved.result() is resolved_frame
    assert isinstance(failed.exception(), RuntimeError)
    assert cancelled.cancelled()
    with pytest.raises(AppError) as stream_error:
        await handle.recv()
    assert stream_error.value.code is ErrorCode.agent_offline
    assert stream_error.value.message == "connection_lost"
    assert handle.closed is True


async def test_connection_fail_all_defaults_its_message_when_the_reason_is_empty() -> None:
    connection = _connect_direct(FakeSocket())
    pending: asyncio.Future[Frame] = asyncio.get_running_loop().create_future()
    connection.pending["req-1"] = pending
    handle = _make_handle(connection)
    connection.streams[STREAM_ID] = handle

    connection.fail_all("")

    with pytest.raises(AppError) as excinfo:
        await pending
    assert excinfo.value.code is ErrorCode.agent_offline
    assert excinfo.value.message == "agent offline"
    with pytest.raises(AppError) as stream_error:
        await handle.recv()
    assert stream_error.value.message == "agent offline"


@pytest.mark.parametrize(
    ("reason", "expected_reason"),
    [
        pytest.param("restart", "restart", id="short"),
        pytest.param("r" * 200, "r" * 123, id="ascii-truncated-to-123-bytes"),
        pytest.param("é" * 100, "é" * 61, id="multibyte-boundary"),
    ],
)
async def test_connection_close_clips_the_reason_and_is_idempotent(
    reason: str, expected_reason: str
) -> None:
    socket = FakeSocket()
    connection = _connect_direct(socket)
    pending: asyncio.Future[Frame] = asyncio.get_running_loop().create_future()
    connection.pending["req-1"] = pending
    handle = _make_handle(connection)
    connection.streams[STREAM_ID] = handle

    await connection.close(CLOSE_HOST_RESTART, reason)
    await connection.close(CLOSE_HOST_RESTART, reason)

    assert len(expected_reason.encode("utf-8")) <= 123
    assert socket.close_calls == [(CLOSE_HOST_RESTART, expected_reason)]
    assert connection.stats() == {"pending_requests": 0, "open_streams": 0}
    with pytest.raises(AppError) as excinfo:
        await pending
    assert excinfo.value.code is ErrorCode.agent_offline
    assert excinfo.value.message == reason
    assert handle.closed is True
    with pytest.raises(AppError) as refused:
        await connection.send(pong_frame("ping-1"))
    assert refused.value.message == "agent connection closed"


async def test_connection_close_defaults_to_host_restart_and_the_closed_message() -> None:
    socket = FakeSocket()
    connection = _connect_direct(socket)
    pending: asyncio.Future[Frame] = asyncio.get_running_loop().create_future()
    connection.pending["req-1"] = pending

    await connection.close()

    assert socket.close_calls == [(CLOSE_HOST_RESTART, "")]
    with pytest.raises(AppError) as excinfo:
        await pending
    assert excinfo.value.code is ErrorCode.agent_offline
    assert excinfo.value.message == "agent connection closed"


async def test_connection_close_swallows_a_socket_close_failure(
    caplog: pytest.LogCaptureFixture,
) -> None:
    socket = FakeSocket()
    socket.close_error = RuntimeError("socket already gone")
    connection = _connect_direct(socket)

    with caplog.at_level(logging.DEBUG, logger="app.agent_hub.registry"):
        await connection.close(1000, "bye")

    assert socket.close_calls == [(1000, "bye")]
    messages = [record.getMessage() for record in caplog.records]
    assert "agent socket close failed" in messages


def test_connection_is_stale_uses_the_injected_clock_and_accepts_an_explicit_now() -> None:
    clock = FakeClock(1000.0)
    connection = _connect_direct(FakeSocket(), clock=clock)
    deadline = SERVER_PING_INTERVAL + PONG_TIMEOUT

    assert deadline == 30.0
    assert connection.is_stale() is False
    clock.now = 1000.0 + deadline
    assert connection.is_stale() is False
    assert connection.is_stale(now=1000.0 + deadline + 0.001) is True
    clock.now = 1000.0 + deadline + 0.5
    assert connection.is_stale() is True
    assert connection.is_stale(now=1000.0) is False


async def test_connection_stats_and_repr_are_bounded_and_carry_no_payload() -> None:
    long_version = "v" * 100
    connection = _connect_direct(FakeSocket(), agent_version=long_version)
    pending: asyncio.Future[Frame] = asyncio.get_running_loop().create_future()
    connection.pending["req-1"] = pending
    handle = _make_handle(connection)
    connection.streams[STREAM_ID] = handle
    handle.push(_stream_data(STREAM_ID, seq=0, data=PAYLOAD_SECRET))

    assert connection.stats() == {"pending_requests": 1, "open_streams": 1}
    described = repr(connection)
    assert PAYLOAD_SECRET not in described
    assert long_version not in described
    assert described == (
        f"AgentConnection(host_id={HOST_ID}, agent_version={'v' * 32}, pending=1, streams=1)"
    )
    assert PAYLOAD_SECRET not in repr(handle)
    assert PAYLOAD_SECRET not in repr(AgentRegistry())
    pending.cancel()


async def test_read_loop_refreshes_last_pong_at_on_every_inbound_frame() -> None:
    readings = iter([100.0, 101.0, 102.0, 103.0])
    socket = FakeSocket()
    connection = _connect_direct(socket, clock=lambda: next(readings))
    socket.feed(_hello("1.0.0"))
    socket.feed(_response("unknown-request"))
    socket.feed(Frame(type=FrameType.PING, id="ping-1"))
    socket.feed_disconnect()

    await connection.read_loop()

    assert connection.last_pong_at == 103.0
    assert connection.agent_version == "1.0.0"


async def test_read_loop_dispatch_hello_adopts_a_non_empty_string_version() -> None:
    socket = FakeSocket()
    socket.feed(_hello("1.2.3"))
    socket.feed_disconnect()
    connection = _connect_direct(socket, agent_version="0.0.1")

    await connection.read_loop()

    assert connection.agent_version == "1.2.3"


@pytest.mark.parametrize(
    "frame",
    [
        pytest.param(_hello(), id="absent"),
        pytest.param(_hello(""), id="empty"),
        pytest.param(_hello(7), id="int"),
        pytest.param(_hello(["1.2.3"]), id="list"),
    ],
)
async def test_read_loop_dispatch_hello_keeps_the_version_when_the_frame_has_none(
    frame: Frame,
) -> None:
    socket = FakeSocket()
    socket.feed(frame)
    socket.feed_disconnect()
    connection = _connect_direct(socket, agent_version="0.0.1")

    await connection.read_loop()

    assert connection.agent_version == "0.0.1"


async def test_read_loop_dispatch_ping_answers_with_a_pong_echoing_the_id() -> None:
    socket = FakeSocket()
    connection = _connect_direct(socket)
    socket.feed(Frame(type=FrameType.PING, id="ping-7"))
    socket.feed(Frame(type=FrameType.PING))
    socket.feed_disconnect()

    await connection.read_loop()

    assert socket.sent == [pong_frame("ping-7"), pong_frame(None)]


async def test_read_loop_dispatch_response_resolves_the_matching_pending_future() -> None:
    socket = FakeSocket()
    connection = _connect_direct(socket)
    future: asyncio.Future[Frame] = asyncio.get_running_loop().create_future()
    connection.pending["req-1"] = future
    response = _response("req-1", {"ok": True})
    socket.feed(response)
    socket.feed_disconnect()

    await connection.read_loop()

    assert future.result() == response
    assert connection.pending == {}


async def test_read_loop_dispatch_response_ignores_missing_unknown_and_done_ids(
    caplog: pytest.LogCaptureFixture,
) -> None:
    socket = FakeSocket()
    connection = _connect_direct(socket)
    settled: asyncio.Future[Frame] = asyncio.get_running_loop().create_future()
    settled_frame = _response("req-done", {"ok": True})
    settled.set_result(settled_frame)
    connection.pending["req-done"] = settled
    socket.feed(_response(None, {"late": True}))
    socket.feed(_response("unknown", {"late": True}))
    socket.feed(_response("req-done", error="ignored"))
    socket.feed_disconnect()

    with caplog.at_level(logging.DEBUG, logger="app.agent_hub.registry"):
        await connection.read_loop()

    assert settled.result() is settled_frame
    assert connection.pending == {}
    messages = [record.getMessage() for record in caplog.records]
    assert "agent response without a request id" in messages
    assert "agent response for an unknown request id" in messages


async def test_read_loop_dispatch_response_maps_an_error_to_agent_error() -> None:
    socket = FakeSocket()
    connection = _connect_direct(socket)
    future: asyncio.Future[Frame] = asyncio.get_running_loop().create_future()
    connection.pending["req-1"] = future
    socket.feed(_response("req-1", error="permission denied"))
    socket.feed_disconnect()

    await connection.read_loop()

    assert connection.pending == {}
    with pytest.raises(AppError) as excinfo:
        await future
    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.status_code == 502
    assert excinfo.value.message == "permission denied"
    assert excinfo.value.details == {"host_id": HOST_ID}


@pytest.mark.parametrize("frame_type", OUTBOUND_FRAME_TYPES, ids=lambda member: member.value)
async def test_read_loop_closes_with_protocol_error_on_an_outbound_frame_type(
    agent_registry: AgentRegistry,
    frame_type: FrameType,
    caplog: pytest.LogCaptureFixture,
) -> None:
    listener = RecordingListener()
    agent_registry.set_presence_listener(listener)
    socket = FakeSocket()
    connection = agent_registry.register(HOST_ID, socket)
    pending: asyncio.Future[Frame] = asyncio.get_running_loop().create_future()
    connection.pending["req-1"] = pending
    handle = _make_handle(connection)
    connection.streams[STREAM_ID] = handle
    socket.feed(Frame(type=frame_type, id="frame-1"))

    with caplog.at_level(logging.WARNING, logger="app.agent_hub.registry"):
        await _wait_until(
            lambda: not agent_registry.is_connected(HOST_ID) and len(listener.events) == 2
        )

    assert socket.close_calls == [(CLOSE_PROTOCOL_ERROR, "unexpected frame type")]
    assert listener.events == [
        ("connected", HOST_ID, None),
        ("disconnected", HOST_ID, "protocol_error"),
    ]
    assert connection.pending == {}
    assert connection.streams == {}
    with pytest.raises(AppError) as excinfo:
        await pending
    assert excinfo.value.code is ErrorCode.agent_offline
    assert excinfo.value.message == "unexpected frame type"
    assert handle.closed is True
    messages = [record.getMessage() for record in caplog.records]
    assert "unexpected inbound frame type" in messages


async def test_read_loop_closes_with_protocol_error_when_a_frame_cannot_be_decoded(
    agent_registry: AgentRegistry,
    caplog: pytest.LogCaptureFixture,
) -> None:
    listener = RecordingListener()
    agent_registry.set_presence_listener(listener)
    socket = FakeSocket()
    connection = agent_registry.register(HOST_ID, socket)
    socket.feed("this is not a frame")

    with caplog.at_level(logging.WARNING, logger="app.agent_hub.registry"):
        await _wait_until(
            lambda: not agent_registry.is_connected(HOST_ID) and len(listener.events) == 2
        )

    assert socket.close_calls == [(CLOSE_PROTOCOL_ERROR, "protocol error")]
    assert listener.events == [
        ("connected", HOST_ID, None),
        ("disconnected", HOST_ID, "protocol_error"),
    ]
    assert connection.pending == {}
    messages = [record.getMessage() for record in caplog.records]
    assert "agent protocol error" in messages


async def test_read_loop_closes_with_protocol_error_when_a_handler_raises_app_error(
    agent_registry: AgentRegistry,
    caplog: pytest.LogCaptureFixture,
) -> None:
    listener = RecordingListener()
    agent_registry.set_presence_listener(listener)
    socket = FakeSocket()
    socket.send_error = RuntimeError("pong could not be written")
    connection = agent_registry.register(HOST_ID, socket)
    socket.feed(Frame(type=FrameType.PING, id="ping-1"))

    with caplog.at_level(logging.WARNING, logger="app.agent_hub.registry"):
        await _wait_until(
            lambda: not agent_registry.is_connected(HOST_ID) and len(listener.events) == 2
        )

    assert socket.close_calls == [(CLOSE_PROTOCOL_ERROR, "protocol error")]
    assert listener.events == [
        ("connected", HOST_ID, None),
        ("disconnected", HOST_ID, "protocol_error"),
    ]
    assert connection.stats() == {"pending_requests": 0, "open_streams": 0}
    messages = [record.getMessage() for record in caplog.records]
    assert "agent protocol error" in messages


async def test_read_loop_ends_quietly_on_websocket_disconnect(
    caplog: pytest.LogCaptureFixture,
) -> None:
    socket = FakeSocket()
    connection = _connect_direct(socket)
    socket.feed(_hello("1.0.0"))
    socket.feed_disconnect()

    with caplog.at_level(logging.WARNING, logger="app.agent_hub.registry"):
        await connection.read_loop()

    assert socket.close_calls == []
    assert connection.agent_version == "1.0.0"
    assert [record for record in caplog.records if record.levelno >= logging.WARNING] == []


async def test_read_loop_disconnect_cleanup_fails_pending_requests_and_streams() -> None:
    socket = FakeSocket()
    connection = _connect_direct(socket)
    pending: asyncio.Future[Frame] = asyncio.get_running_loop().create_future()
    connection.pending["req-1"] = pending
    handle = _make_handle(connection)
    connection.streams[STREAM_ID] = handle
    assert connection.seq.observe(STREAM_ID, 1) is None
    socket.feed_disconnect()

    await connection.read_loop()

    assert connection.pending == {}
    assert connection.streams == {}
    assert connection.seq.last_seq(STREAM_ID) is None
    with pytest.raises(AppError) as excinfo:
        await pending
    assert excinfo.value.code is ErrorCode.agent_offline
    assert excinfo.value.message == "agent_disconnected"
    with pytest.raises(AppError) as stream_error:
        await handle.recv()
    assert stream_error.value.message == "agent_disconnected"


async def test_read_loop_re_raises_cancellation_and_reports_connection_cancelled(
    agent_registry: AgentRegistry,
) -> None:
    listener = RecordingListener()
    agent_registry.set_presence_listener(listener)
    connection = agent_registry.register(HOST_ID, FakeSocket())
    pending: asyncio.Future[Frame] = asyncio.get_running_loop().create_future()
    connection.pending["req-1"] = pending
    handle = _make_handle(connection)
    connection.streams[STREAM_ID] = handle
    task = connection.take_read_task()
    assert task is not None
    await _settle(2)

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert connection.pending == {}
    assert connection.streams == {}
    with pytest.raises(AppError) as excinfo:
        await pending
    assert excinfo.value.code is ErrorCode.agent_offline
    assert excinfo.value.message == "connection_cancelled"
    with pytest.raises(AppError) as stream_error:
        await handle.recv()
    assert stream_error.value.message == "connection_cancelled"
    await _wait_until(lambda: len(listener.events) == 2)
    assert listener.events == [
        ("connected", HOST_ID, None),
        ("disconnected", HOST_ID, "connection_cancelled"),
    ]
    assert agent_registry.is_connected(HOST_ID) is False


async def test_read_loop_contains_an_unexpected_error_and_closes_with_protocol_error(
    agent_registry: AgentRegistry,
    caplog: pytest.LogCaptureFixture,
) -> None:
    listener = RecordingListener()
    agent_registry.set_presence_listener(listener)
    socket = FakeSocket()
    socket.close_error = RuntimeError("close also failed")
    connection = agent_registry.register(HOST_ID, socket)
    pending: asyncio.Future[Frame] = asyncio.get_running_loop().create_future()
    connection.pending["req-1"] = pending
    handle = _make_handle(connection)
    connection.streams[STREAM_ID] = handle
    socket.feed_error(RuntimeError("receive exploded"))

    with caplog.at_level(logging.ERROR, logger="app.agent_hub.registry"):
        await _wait_until(
            lambda: not agent_registry.is_connected(HOST_ID) and len(listener.events) == 2
        )

    assert socket.close_calls == [(CLOSE_PROTOCOL_ERROR, "connection error")]
    assert listener.events == [
        ("connected", HOST_ID, None),
        ("disconnected", HOST_ID, "connection_error"),
    ]
    assert connection.pending == {}
    assert connection.streams == {}
    with pytest.raises(AppError) as excinfo:
        await pending
    assert excinfo.value.code is ErrorCode.agent_offline
    assert excinfo.value.message == "connection error"
    assert handle.closed is True
    messages = [record.getMessage() for record in caplog.records]
    assert "agent channel failed" in messages


async def test_read_loop_stream_data_pushes_frames_and_reports_sequence_gaps(
    caplog: pytest.LogCaptureFixture,
) -> None:
    socket = FakeSocket()
    connection = _connect_direct(socket)
    handle = _make_handle(connection)
    connection.streams[STREAM_ID] = handle
    frames = [
        _stream_data(STREAM_ID, seq=0, data=PAYLOAD_SECRET),
        _stream_data(STREAM_ID, seq=1, data="one"),
        _stream_data(STREAM_ID, seq=3, data="three"),
        _stream_data(STREAM_ID, seq=None, data="unsequenced"),
    ]

    task = asyncio.create_task(connection.read_loop())
    with caplog.at_level(logging.DEBUG, logger="app.agent_hub.registry"):
        for frame in frames:
            socket.feed(frame)
            await _settle(2)
            assert await handle.recv() == frame
        assert connection.seq.last_seq(STREAM_ID) == 3
        socket.feed_disconnect()
        await task

    assert handle.dropped == 0
    messages = [record.getMessage() for record in caplog.records]
    assert "stream sequence gap" in messages
    assert all(PAYLOAD_SECRET not in message for message in messages)


async def test_read_loop_stream_data_without_a_stream_or_for_an_unknown_stream_is_dropped(
    caplog: pytest.LogCaptureFixture,
) -> None:
    socket = FakeSocket()
    connection = _connect_direct(socket)
    socket.feed(_stream_data(None, seq=0))
    socket.feed(_stream_data("unknown-stream", seq=5))
    socket.feed_disconnect()

    with caplog.at_level(logging.DEBUG, logger="app.agent_hub.registry"):
        await connection.read_loop()

    assert connection.seq.last_seq("unknown-stream") is None
    messages = [record.getMessage() for record in caplog.records]
    assert "stream.data without a stream id" in messages
    assert "stream.data for an unknown stream" in messages


async def test_read_loop_stream_end_finishes_the_stream_and_drops_its_sequence() -> None:
    socket = FakeSocket()
    connection = _connect_direct(socket)
    handle = _make_handle(connection)
    connection.streams[STREAM_ID] = handle
    assert connection.seq.observe(STREAM_ID, 0) is None
    socket.feed(_stream_data(STREAM_ID, seq=1, data="last"))
    socket.feed(_stream_end(STREAM_ID))
    socket.feed(_stream_end(None))
    socket.feed(_stream_end("unknown-stream"))
    socket.feed_disconnect()

    await connection.read_loop()

    assert handle.closed is True
    assert connection.streams == {}
    assert connection.seq.last_seq(STREAM_ID) is None
    first = await handle.recv()
    assert first is not None
    assert first.payload == {"data": "last"}
    assert await handle.recv() is None


async def test_read_loop_stream_end_records_the_payload_for_the_consumer() -> None:
    socket = FakeSocket()
    connection = _connect_direct(socket)
    handle = _make_handle(connection)
    connection.streams[STREAM_ID] = handle
    assert connection.seq.observe(STREAM_ID, 0) is None
    socket.feed(_stream_data(STREAM_ID, seq=1, data="last"))
    socket.feed(_stream_end_with(STREAM_ID, {"exit_code": 3, "reason": "shell_exit"}))
    socket.feed_disconnect()

    await connection.read_loop()

    assert handle.closed is True
    assert connection.streams == {}
    assert connection.seq.last_seq(STREAM_ID) is None
    first = await handle.recv()
    assert first is not None
    assert first.payload == {"data": "last"}
    assert await handle.recv() is None
    assert handle.end_payload == {"exit_code": 3, "reason": "shell_exit"}


@pytest.mark.parametrize(
    ("error", "expected_message"),
    [
        pytest.param("boom", "boom", id="agent-text"),
        pytest.param(None, "stream failed", id="absent"),
        pytest.param("", "stream failed", id="empty"),
    ],
)
async def test_read_loop_stream_error_fails_the_stream_with_the_agent_message(
    error: str | None, expected_message: str
) -> None:
    socket = FakeSocket()
    connection = _connect_direct(socket)
    handle = _make_handle(connection)
    connection.streams[STREAM_ID] = handle
    assert connection.seq.observe(STREAM_ID, 0) is None
    socket.feed(_stream_error(STREAM_ID, error))
    socket.feed(_stream_error(None, "ignored"))
    socket.feed(_stream_error("unknown-stream", "ignored"))
    socket.feed_disconnect()

    await connection.read_loop()

    with pytest.raises(AppError) as excinfo:
        await handle.recv()
    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.status_code == 502
    assert excinfo.value.message == expected_message
    assert handle.closed is True
    assert connection.seq.last_seq(STREAM_ID) is None
    assert connection.streams == {}


# ------------------------------------------------------------------------- AgentRegistry


@pytest.mark.parametrize("host_id", ["", "   ", "\t\n "], ids=["empty", "spaces", "whitespace"])
def test_register_rejects_a_blank_host_id(host_id: str) -> None:
    registry = AgentRegistry()

    with pytest.raises(AppError) as excinfo:
        registry.register(host_id, FakeSocket())

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.status_code == 400
    assert excinfo.value.message == "host id is required to register an agent channel"
    assert excinfo.value.details == {}
    assert registry.connected_hosts() == []


def test_register_is_the_one_entry_point_that_needs_a_running_event_loop() -> None:
    registry = AgentRegistry()
    socket = FakeSocket()

    with pytest.raises(RuntimeError, match="no running event loop"):
        registry.register(HOST_ID, socket)

    assert registry.connected_hosts() == []


def test_background_work_is_dropped_when_no_event_loop_is_running(
    caplog: pytest.LogCaptureFixture,
) -> None:
    registry = AgentRegistry()
    listener = RecordingListener()
    registry.set_presence_listener(listener)
    socket = FakeSocket()
    connection = AgentConnection(HOST_ID, socket, registry=registry)
    # Inserted directly: register is the one entry point that needs a loop, and this test
    # runs outside one on purpose.
    registry._connections[HOST_ID] = connection

    with caplog.at_level(logging.WARNING, logger="app.agent_hub.registry"):
        handle = registry.open_stream(HOST_ID, stream_open_frame(OP_DOCKER_LOGS))
        registry.unregister(HOST_ID, "no_loop")

    assert socket.sent == []
    assert handle.closed is True
    assert registry.is_connected(HOST_ID) is False
    assert listener.events == []
    messages = [record.getMessage() for record in caplog.records]
    assert "no running event loop; dropping agent-hub background task" in messages
    assert "no running event loop; dropping presence notification" in messages


async def test_register_starts_the_read_loop_and_reports_the_connection(
    agent_registry: AgentRegistry,
) -> None:
    listener = RecordingListener()
    agent_registry.set_presence_listener(listener)
    socket = FakeSocket()

    connection = agent_registry.register(HOST_ID, socket, "1.2.3")

    assert isinstance(connection, AgentConnection)
    assert connection.host_id == HOST_ID
    assert connection.agent_version == "1.2.3"
    assert agent_registry.is_connected(HOST_ID) is True
    assert agent_registry.connected_hosts() == [HOST_ID]
    task = _read_task_for(HOST_ID)
    assert task.get_name() == f"agent-channel-{HOST_ID}"
    assert task.done() is False
    assert connection.take_read_task() is task
    connection.attach_read_task(task)
    await _wait_until(lambda: listener.events == [("connected", HOST_ID, None)])

    socket.feed(_hello("2.0.0"))
    await _wait_until(lambda: connection.agent_version == "2.0.0")
    socket.feed_disconnect()
    await _wait_until(
        lambda: not agent_registry.is_connected(HOST_ID) and len(listener.events) == 2
    )
    await task

    assert connection.agent_version == "2.0.0"
    assert listener.events == [
        ("connected", HOST_ID, None),
        ("disconnected", HOST_ID, "agent_disconnected"),
    ]
    assert agent_registry.stats() == {"connected": 0, "pending_requests": 0, "open_streams": 0}


async def test_register_replaces_an_existing_connection_without_reporting_a_disconnect(
    agent_registry: AgentRegistry,
) -> None:
    listener = RecordingListener()
    agent_registry.set_presence_listener(listener)
    first_socket = FakeSocket()
    first = agent_registry.register(HOST_ID, first_socket, "1.0.0")
    first_task = _read_task_for(HOST_ID)
    await _wait_until(lambda: listener.events == [("connected", HOST_ID, None)])
    handle = agent_registry.open_stream(HOST_ID, stream_open_frame(OP_DOCKER_LOGS))
    await _wait_until(lambda: len(first_socket.sent) == 1)
    request = asyncio.create_task(agent_registry.request(HOST_ID, request_frame(OP_PROBE_RUN)))
    await _wait_until(lambda: len(first_socket.sent) == 2)
    stream_id = handle.stream_id
    assert first.seq.observe(stream_id, 0) is None
    second_socket = FakeSocket()

    second = agent_registry.register(HOST_ID, second_socket, "2.0.0")

    assert second is not first
    assert agent_registry.is_connected(HOST_ID) is True
    assert first.pending == {}
    assert first.streams == {}
    assert first.seq.last_seq(stream_id) is None
    with pytest.raises(asyncio.CancelledError):
        await first_task
    with pytest.raises(AppError) as excinfo:
        await request
    assert excinfo.value.code is ErrorCode.agent_offline
    assert excinfo.value.status_code == 503
    assert excinfo.value.message == "replaced_by_reconnect"
    with pytest.raises(AppError) as stream_error:
        await handle.recv()
    assert stream_error.value.code is ErrorCode.agent_offline
    assert stream_error.value.message == "replaced_by_reconnect"
    await _wait_until(
        lambda: (
            first_socket.close_calls == [(CLOSE_HOST_RESTART, "replaced")]
            and listener.events == [("connected", HOST_ID, None), ("connected", HOST_ID, None)]
        )
    )
    assert agent_registry.connected_hosts() == [HOST_ID]

    await agent_registry.close_all()
    await _settle()
    assert listener.events[-1] == ("disconnected", HOST_ID, "backend_restart")


async def test_register_replaces_a_connection_whose_read_task_is_not_attached(
    agent_registry: AgentRegistry,
) -> None:
    first_socket = FakeSocket()
    first = agent_registry.register(HOST_ID, first_socket)
    first_task = first.take_read_task()
    assert first_task is not None

    second = agent_registry.register(HOST_ID, FakeSocket())

    assert second is not first
    assert agent_registry.is_connected(HOST_ID) is True
    await _wait_until(lambda: first_socket.close_calls == [(CLOSE_HOST_RESTART, "replaced")])
    await _cancel(first_task)
    assert agent_registry.connected_hosts() == [HOST_ID]


async def test_unregister_removes_the_connection_and_reports_the_disconnect(
    agent_registry: AgentRegistry,
) -> None:
    listener = RecordingListener()
    agent_registry.set_presence_listener(listener)
    socket = FakeSocket()
    connection = agent_registry.register(HOST_ID, socket)
    await _wait_until(lambda: listener.events == [("connected", HOST_ID, None)])
    task = _read_task_for(HOST_ID)
    pending: asyncio.Future[Frame] = asyncio.get_running_loop().create_future()
    connection.pending["req-1"] = pending
    handle = _make_handle(connection)
    connection.streams[STREAM_ID] = handle

    agent_registry.unregister(HOST_ID, "operator_closed")

    assert agent_registry.is_connected(HOST_ID) is False
    assert agent_registry.connected_hosts() == []
    assert connection.take_read_task() is None
    assert connection.pending == {}
    assert connection.streams == {}
    with pytest.raises(AppError) as excinfo:
        await pending
    assert excinfo.value.code is ErrorCode.agent_offline
    assert excinfo.value.message == "operator_closed"
    assert handle.closed is True
    await _wait_until(lambda: len(listener.events) == 2)
    assert listener.events == [
        ("connected", HOST_ID, None),
        ("disconnected", HOST_ID, "operator_closed"),
    ]
    await _cancel(task)
    agent_registry.unregister(HOST_ID, "again")
    await _settle()
    assert len(listener.events) == 2


async def test_unregister_ignores_an_unknown_host_and_a_mismatched_connection(
    agent_registry: AgentRegistry,
) -> None:
    listener = RecordingListener()
    agent_registry.set_presence_listener(listener)

    agent_registry.unregister("ghost", "never_connected")
    await _settle()
    assert listener.events == []

    socket = FakeSocket()
    connection = agent_registry.register(HOST_ID, socket)
    other = _connect_direct(FakeSocket())
    await _wait_until(lambda: listener.events == [("connected", HOST_ID, None)])
    task = _read_task_for(HOST_ID)

    agent_registry.unregister(HOST_ID, "stale", connection=other)

    assert agent_registry.is_connected(HOST_ID) is True
    await _settle()
    assert listener.events == [("connected", HOST_ID, None)]

    agent_registry.unregister(HOST_ID, "real", connection=connection)

    assert agent_registry.is_connected(HOST_ID) is False
    await _wait_until(lambda: len(listener.events) == 2)
    assert listener.events[-1] == ("disconnected", HOST_ID, "real")
    await _cancel(task)


async def test_request_raises_agent_offline_for_a_host_with_no_channel(
    agent_registry: AgentRegistry,
) -> None:
    with pytest.raises(AppError) as excinfo:
        await agent_registry.request(HOST_ID, request_frame(OP_PROBE_RUN))

    assert excinfo.value.code is ErrorCode.agent_offline
    assert excinfo.value.status_code == 503
    assert excinfo.value.message == "agent offline"
    assert excinfo.value.details == {"host_id": HOST_ID}


@pytest.mark.parametrize(
    "frame",
    [
        pytest.param(stream_open_frame(OP_DOCKER_LOGS), id="stream-open"),
        pytest.param(Frame(type=FrameType.REQUEST), id="missing-id"),
        pytest.param(Frame(type=FrameType.REQUEST, id=""), id="empty-id"),
        pytest.param(Frame(type=FrameType.PONG, id="req-1"), id="outbound-pong"),
    ],
)
async def test_request_requires_a_request_frame_with_an_id(
    agent_registry: AgentRegistry, frame: Frame
) -> None:
    socket = FakeSocket()
    connection = agent_registry.register(HOST_ID, socket)

    with pytest.raises(AppError) as excinfo:
        await agent_registry.request(HOST_ID, frame)

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.status_code == 400
    assert excinfo.value.message == "a request needs a request frame with an id"
    assert excinfo.value.details == {"host_id": HOST_ID}
    assert connection.pending == {}
    assert socket.sent == []


async def test_request_sends_the_frame_and_resolves_with_the_matching_response(
    agent_registry: AgentRegistry,
) -> None:
    socket = FakeSocket()
    connection = agent_registry.register(HOST_ID, socket)
    request = request_frame(OP_PROBE_RUN, {"service_id": "svc-1"})
    task = asyncio.create_task(agent_registry.request(HOST_ID, request, timeout=60.0))
    await _wait_until(lambda: len(socket.sent) == 1)

    sent = socket.sent[0]
    assert sent.type is FrameType.REQUEST
    assert sent.payload == {"op": "probe.run", "service_id": "svc-1"}
    assert sent.id is not None
    assert sent.id != ""
    assert connection.pending.get(sent.id) is not None
    assert agent_registry.stats()["pending_requests"] == 1
    response = _response(sent.id, {"result": "ok"})

    socket.feed(response)

    assert await task == response
    assert connection.pending == {}
    assert agent_registry.stats() == {"connected": 1, "pending_requests": 0, "open_streams": 0}


@pytest.mark.parametrize(
    ("frame_error", "payload", "expected_message"),
    [
        pytest.param("permission denied", {}, "permission denied", id="envelope-text"),
        pytest.param(None, {"error": "payload refused"}, "payload refused", id="payload-text"),
        pytest.param("  spaced  ", {}, "spaced", id="trimmed"),
        pytest.param("x" * 400, {}, "x" * 300, id="clipped-to-300-chars"),
        pytest.param("   ", {}, "agent reported an error", id="blank-envelope"),
        pytest.param(None, {"error": "   "}, "agent reported an error", id="blank-payload"),
        pytest.param(None, {"error": 7}, "agent reported an error", id="non-string-payload"),
    ],
)
async def test_request_maps_an_error_response_to_an_agent_error(
    agent_registry: AgentRegistry,
    frame_error: str | None,
    payload: dict[str, Any],
    expected_message: str,
) -> None:
    socket = FakeSocket()
    connection = agent_registry.register(HOST_ID, socket)
    task = asyncio.create_task(agent_registry.request(HOST_ID, request_frame(OP_PROBE_RUN)))
    await _wait_until(lambda: len(socket.sent) == 1)
    request_id = socket.sent[0].id
    assert request_id is not None
    socket.feed(_response(request_id, payload, error=frame_error))

    with pytest.raises(AppError) as excinfo:
        await task

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.status_code == 502
    assert excinfo.value.message == expected_message
    assert excinfo.value.details == {"host_id": HOST_ID}
    assert len(excinfo.value.message) <= 300
    assert connection.pending == {}


@pytest.mark.parametrize("request_timeout", [0.0, 0.01], ids=["zero", "ten-milliseconds"])
async def test_request_times_out_honouring_the_caller_timeout_and_cleans_up(
    agent_registry: AgentRegistry,
    request_timeout: float,
) -> None:
    socket = FakeSocket()
    connection = agent_registry.register(HOST_ID, socket)

    with pytest.raises(AppError) as excinfo:
        await agent_registry.request(HOST_ID, request_frame(OP_PROBE_RUN), timeout=request_timeout)

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.status_code == 502
    assert excinfo.value.message == f"agent did not answer within {request_timeout}s"
    assert excinfo.value.details == {"host_id": HOST_ID, "timeout_seconds": request_timeout}
    assert connection.pending == {}
    assert len(socket.sent) == 1
    late_id = socket.sent[0].id
    assert late_id is not None
    socket.feed(_response(late_id, {"late": True}))
    await _settle()

    second = asyncio.create_task(agent_registry.request(HOST_ID, request_frame(OP_PROBE_RUN)))
    await _wait_until(lambda: len(socket.sent) == 2)
    second_id = socket.sent[1].id
    assert second_id is not None
    response = _response(second_id, {"ok": True})
    socket.feed(response)
    assert await second == response
    assert connection.pending == {}


async def test_request_raises_agent_offline_when_the_connection_drops_while_waiting(
    agent_registry: AgentRegistry,
) -> None:
    socket = FakeSocket()
    connection = agent_registry.register(HOST_ID, socket)
    task = asyncio.create_task(agent_registry.request(HOST_ID, request_frame(OP_PROBE_RUN)))
    await _wait_until(lambda: len(socket.sent) == 1)

    socket.feed_disconnect()
    await _wait_until(lambda: not agent_registry.is_connected(HOST_ID))

    with pytest.raises(AppError) as excinfo:
        await task
    assert excinfo.value.code is ErrorCode.agent_offline
    assert excinfo.value.status_code == 503
    assert excinfo.value.message == "agent_disconnected"
    assert excinfo.value.details == {"host_id": HOST_ID}
    assert connection.pending == {}


async def test_request_cleans_up_when_the_send_fails(agent_registry: AgentRegistry) -> None:
    socket = FakeSocket()
    socket.send_error = RuntimeError("write failed")
    connection = agent_registry.register(HOST_ID, socket)

    with pytest.raises(AppError) as excinfo:
        await agent_registry.request(HOST_ID, request_frame(OP_PROBE_RUN))

    assert excinfo.value.code is ErrorCode.agent_offline
    assert excinfo.value.status_code == 503
    assert excinfo.value.message == "agent connection lost"
    assert excinfo.value.details == {"host_id": HOST_ID}
    assert connection.pending == {}

    socket.send_error = None
    with pytest.raises(AppError) as second:
        await agent_registry.request(HOST_ID, request_frame(OP_PROBE_RUN))

    assert second.value.code is ErrorCode.agent_offline
    assert second.value.message == "agent connection closed"
    assert connection.pending == {}
    assert socket.sent == []


async def test_request_matches_interleaved_responses_by_request_id(
    agent_registry: AgentRegistry,
) -> None:
    socket = FakeSocket()
    agent_registry.register(HOST_ID, socket)
    first = asyncio.create_task(
        agent_registry.request(HOST_ID, request_frame(OP_PROBE_RUN, {"which": "first"}))
    )
    second = asyncio.create_task(
        agent_registry.request(HOST_ID, request_frame(OP_PROBE_RUN, {"which": "second"}))
    )
    await _wait_until(lambda: len(socket.sent) == 2)
    first_id = socket.sent[0].id
    second_id = socket.sent[1].id
    assert first_id is not None
    assert second_id is not None
    assert first_id != second_id

    socket.feed(_response("unknown-request", {"which": "nobody"}))
    socket.feed(_response(second_id, {"which": "second"}))
    socket.feed(_response(first_id, {"which": "first"}))

    first_response = await first
    second_response = await second
    assert first_response.id == first_id
    assert first_response.payload == {"which": "first"}
    assert second_response.id == second_id
    assert second_response.payload == {"which": "second"}


async def test_request_cancelled_by_the_caller_cleans_up_and_ignores_the_late_answer(
    agent_registry: AgentRegistry,
) -> None:
    socket = FakeSocket()
    connection = agent_registry.register(HOST_ID, socket)
    task = asyncio.create_task(agent_registry.request(HOST_ID, request_frame(OP_PROBE_RUN)))
    await _wait_until(lambda: len(socket.sent) == 1)
    request_id = socket.sent[0].id
    assert request_id is not None

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert connection.pending == {}
    socket.feed(_response(request_id, {"late": True}))
    await _settle()
    assert connection.pending == {}
    assert agent_registry.stats()["pending_requests"] == 0


async def test_open_stream_requires_a_stream_open_frame(agent_registry: AgentRegistry) -> None:
    agent_registry.register(HOST_ID, FakeSocket())

    with pytest.raises(AppError) as excinfo:
        agent_registry.open_stream(HOST_ID, request_frame(OP_PROBE_RUN))

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.status_code == 400
    assert excinfo.value.message == "open_stream needs a stream.open frame"
    assert excinfo.value.details == {"host_id": HOST_ID}
    assert agent_registry.open_stream_count(HOST_ID) == 0


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param({}, id="absent"),
        pytest.param({"op": ""}, id="empty"),
        pytest.param({"op": 7}, id="non-string"),
        pytest.param({"op": None}, id="none"),
    ],
)
async def test_open_stream_requires_a_non_empty_operation(
    agent_registry: AgentRegistry, payload: dict[str, Any]
) -> None:
    agent_registry.register(HOST_ID, FakeSocket())
    frame = Frame(type=FrameType.STREAM_OPEN, stream_id=STREAM_ID, payload=payload)

    with pytest.raises(AppError) as excinfo:
        agent_registry.open_stream(HOST_ID, frame)

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.status_code == 400
    assert excinfo.value.message == "a stream.open frame carries no operation"
    assert excinfo.value.details == {"host_id": HOST_ID}
    assert agent_registry.open_stream_count(HOST_ID) == 0


async def test_open_stream_returns_a_handle_and_sends_the_opener(
    agent_registry: AgentRegistry,
) -> None:
    socket = FakeSocket()
    connection = agent_registry.register(HOST_ID, socket)
    frame = stream_open_frame(OP_DOCKER_LOGS, {"container_id": "c-1"})

    handle = agent_registry.open_stream(HOST_ID, frame)

    assert handle.stream_id == frame.stream_id
    assert handle.op == OP_DOCKER_LOGS
    assert handle.host_id == HOST_ID
    assert handle.frame_type is FrameType.STREAM_OPEN
    assert handle.closed is False
    assert handle.stream_id is not None
    assert connection.streams[handle.stream_id] is handle
    assert agent_registry.open_stream_count(HOST_ID) == 1
    assert agent_registry.stats() == {"connected": 1, "pending_requests": 0, "open_streams": 1}
    await _wait_until(lambda: len(socket.sent) == 1)
    assert socket.sent == [frame]


async def test_open_stream_mints_a_stream_id_when_the_frame_has_none(
    agent_registry: AgentRegistry,
) -> None:
    socket = FakeSocket()
    agent_registry.register(HOST_ID, socket)
    frame = Frame(type=FrameType.STREAM_OPEN, payload={"op": OP_DOCKER_LOGS})
    assert frame.stream_id is None

    handle = agent_registry.open_stream(HOST_ID, frame)

    assert frame.stream_id is not None
    assert frame.stream_id != ""
    assert handle.stream_id == frame.stream_id
    await _wait_until(lambda: len(socket.sent) == 1)
    assert socket.sent[0].stream_id == frame.stream_id


async def test_open_stream_refuses_a_stream_id_already_open_on_the_host(
    agent_registry: AgentRegistry,
) -> None:
    agent_registry.register(HOST_ID, FakeSocket())
    first = agent_registry.open_stream(
        HOST_ID, stream_open_frame(OP_DOCKER_LOGS, stream_id=STREAM_ID)
    )

    with pytest.raises(AppError) as excinfo:
        agent_registry.open_stream(HOST_ID, stream_open_frame(OP_DOCKER_LOGS, stream_id=STREAM_ID))

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.status_code == 409
    assert excinfo.value.message == "stream is already open on this host"
    assert excinfo.value.details == {"host_id": HOST_ID, "stream_id": STREAM_ID}
    assert agent_registry.open_stream_count(HOST_ID) == 1
    assert first.closed is False


async def test_open_stream_fails_the_handle_when_the_opener_cannot_be_sent(
    agent_registry: AgentRegistry,
    caplog: pytest.LogCaptureFixture,
) -> None:
    socket = FakeSocket()
    socket.send_error = RuntimeError("write failed")
    connection = agent_registry.register(HOST_ID, socket)
    handle = agent_registry.open_stream(HOST_ID, stream_open_frame(OP_DOCKER_LOGS))
    assert connection.seq.observe(handle.stream_id, 0) is None

    with (
        caplog.at_level(logging.DEBUG, logger="app.agent_hub.registry"),
        pytest.raises(AppError) as excinfo,
    ):
        await handle.recv()

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.status_code == 502
    assert excinfo.value.message == "stream.open could not be sent: agent connection lost"
    assert handle.closed is True
    assert connection.streams == {}
    assert connection.seq.last_seq(handle.stream_id) is None
    assert agent_registry.open_stream_count(HOST_ID) == 0
    messages = [record.getMessage() for record in caplog.records]
    assert "stream.open could not be sent" in messages


async def test_registry_queries_report_connected_hosts_sorted_and_stream_counts(
    agent_registry: AgentRegistry,
) -> None:
    assert agent_registry.connected_hosts() == []
    assert agent_registry.is_connected(HOST_ID) is False
    assert agent_registry.open_stream_count(HOST_ID) == 0
    agent_registry.register(OTHER_HOST_ID, FakeSocket())
    agent_registry.register(HOST_ID, FakeSocket())
    await _wait_until(lambda: len(agent_registry.connected_hosts()) == 2)

    assert agent_registry.connected_hosts() == sorted([OTHER_HOST_ID, HOST_ID])
    assert agent_registry.is_connected(HOST_ID) is True
    assert agent_registry.is_connected(OTHER_HOST_ID) is True
    assert agent_registry.is_connected("ghost") is False
    assert agent_registry.open_stream_count("ghost") == 0

    one = agent_registry.open_stream(HOST_ID, stream_open_frame(OP_DOCKER_LOGS))
    two = agent_registry.open_stream(HOST_ID, stream_open_frame(OP_DOCKER_LOGS))

    assert agent_registry.open_stream_count(HOST_ID) == 2
    assert agent_registry.open_stream_count(OTHER_HOST_ID) == 0
    assert one.stream_id != two.stream_id


async def test_registry_stats_aggregates_connections_pending_requests_and_streams(
    agent_registry: AgentRegistry,
) -> None:
    assert agent_registry.stats() == {"connected": 0, "pending_requests": 0, "open_streams": 0}
    first_socket = FakeSocket()
    second_socket = FakeSocket()
    first = agent_registry.register(HOST_ID, first_socket)
    agent_registry.register(OTHER_HOST_ID, second_socket)
    request = asyncio.create_task(agent_registry.request(HOST_ID, request_frame(OP_PROBE_RUN)))
    await _wait_until(lambda: len(first_socket.sent) == 1)
    agent_registry.open_stream(HOST_ID, stream_open_frame(OP_DOCKER_LOGS))
    agent_registry.open_stream(OTHER_HOST_ID, stream_open_frame(OP_DOCKER_LOGS))
    agent_registry.open_stream(OTHER_HOST_ID, stream_open_frame(OP_DOCKER_LOGS))

    assert agent_registry.stats() == {"connected": 2, "pending_requests": 1, "open_streams": 3}
    assert first.stats() == {"pending_requests": 1, "open_streams": 1}
    assert agent_registry.connected_hosts() == sorted([HOST_ID, OTHER_HOST_ID])

    await agent_registry.aclose_host(HOST_ID, "done")
    with pytest.raises(AppError):
        await request
    await _settle()


async def test_aclose_host_fails_work_closes_the_socket_and_reports_the_disconnect(
    agent_registry: AgentRegistry,
) -> None:
    listener = RecordingListener()
    agent_registry.set_presence_listener(listener)
    socket = FakeSocket()
    connection = agent_registry.register(HOST_ID, socket)
    await _wait_until(lambda: listener.events == [("connected", HOST_ID, None)])
    request = asyncio.create_task(agent_registry.request(HOST_ID, request_frame(OP_PROBE_RUN)))
    await _wait_until(lambda: len(socket.sent) == 1)
    handle = agent_registry.open_stream(HOST_ID, stream_open_frame(OP_DOCKER_LOGS))
    await _wait_until(lambda: len(socket.sent) == 2)
    other_socket = FakeSocket()
    agent_registry.register(OTHER_HOST_ID, other_socket)

    await agent_registry.aclose_host(HOST_ID, "maintenance")

    assert socket.close_calls == [(CLOSE_HOST_RESTART, "maintenance")]
    assert agent_registry.is_connected(HOST_ID) is False
    assert connection.pending == {}
    assert connection.streams == {}
    with pytest.raises(AppError) as excinfo:
        await request
    assert excinfo.value.code is ErrorCode.agent_offline
    assert excinfo.value.status_code == 503
    assert excinfo.value.message == "maintenance"
    with pytest.raises(AppError) as stream_error:
        await handle.recv()
    assert stream_error.value.message == "maintenance"
    await _wait_until(lambda: len(listener.events) == 3)
    assert listener.events == [
        ("connected", HOST_ID, None),
        ("connected", OTHER_HOST_ID, None),
        ("disconnected", HOST_ID, "maintenance"),
    ]
    assert agent_registry.connected_hosts() == [OTHER_HOST_ID]

    await agent_registry.aclose_host(HOST_ID, "again")
    await _settle()
    assert len(listener.events) == 3


async def test_aclose_host_honours_a_custom_close_code(agent_registry: AgentRegistry) -> None:
    socket = FakeSocket()
    agent_registry.register(HOST_ID, socket)

    await agent_registry.aclose_host(HOST_ID, "rotated", code=1000)

    assert socket.close_calls == [(1000, "rotated")]
    assert agent_registry.is_connected(HOST_ID) is False


async def test_aclose_host_tolerates_a_connection_with_no_attached_read_task(
    agent_registry: AgentRegistry,
) -> None:
    listener = RecordingListener()
    agent_registry.set_presence_listener(listener)
    socket = FakeSocket()
    connection = agent_registry.register(HOST_ID, socket)
    await _wait_until(lambda: listener.events == [("connected", HOST_ID, None)])
    task = connection.take_read_task()
    assert task is not None

    await agent_registry.aclose_host(HOST_ID, "detached")

    assert socket.close_calls == [(CLOSE_HOST_RESTART, "detached")]
    assert connection.take_read_task() is None
    await _wait_until(lambda: len(listener.events) == 2)
    assert listener.events[-1] == ("disconnected", HOST_ID, "detached")
    await _cancel(task)
    await _settle()
    assert len(listener.events) == 2


async def test_aclose_host_skips_cancelling_a_finished_or_current_read_task(
    agent_registry: AgentRegistry,
) -> None:
    listener = RecordingListener()
    agent_registry.set_presence_listener(listener)
    socket = FakeSocket()
    connection = agent_registry.register(HOST_ID, socket)
    await _wait_until(lambda: listener.events == [("connected", HOST_ID, None)])
    original = _read_task_for(HOST_ID)
    finished: asyncio.Task[None] = asyncio.create_task(_noop())
    await finished
    connection.attach_read_task(finished)

    await agent_registry.aclose_host(HOST_ID, "finished-task")

    assert finished.cancelled() is False
    assert socket.close_calls == [(CLOSE_HOST_RESTART, "finished-task")]
    await _cancel(original)
    await _wait_until(lambda: len(listener.events) == 2)
    assert listener.events[-1] == ("disconnected", HOST_ID, "finished-task")

    second_socket = FakeSocket()
    second = agent_registry.register(OTHER_HOST_ID, second_socket)
    second_original = _read_task_for(OTHER_HOST_ID)
    current = asyncio.current_task()
    assert current is not None
    second.attach_read_task(current)

    await agent_registry.aclose_host(OTHER_HOST_ID, "current-task")

    assert current.cancelled() is False
    assert second_socket.close_calls == [(CLOSE_HOST_RESTART, "current-task")]
    assert agent_registry.connected_hosts() == []
    await _cancel(second_original)
    await _settle()


async def test_close_all_closes_every_channel_and_drains_presence_notifications(
    agent_registry: AgentRegistry,
) -> None:
    listener = RecordingListener()
    agent_registry.set_presence_listener(listener)
    first_socket = FakeSocket()
    second_socket = FakeSocket()
    agent_registry.register(HOST_ID, first_socket)
    agent_registry.register(OTHER_HOST_ID, second_socket)
    await _wait_until(lambda: len(listener.events) == 2)

    await agent_registry.close_all()

    assert first_socket.close_calls == [(CLOSE_HOST_RESTART, "backend_restart")]
    assert second_socket.close_calls == [(CLOSE_HOST_RESTART, "backend_restart")]
    assert agent_registry.connected_hosts() == []
    assert agent_registry.stats() == {"connected": 0, "pending_requests": 0, "open_streams": 0}
    assert listener.events == [
        ("connected", HOST_ID, None),
        ("connected", OTHER_HOST_ID, None),
        ("disconnected", HOST_ID, "backend_restart"),
        ("disconnected", OTHER_HOST_ID, "backend_restart"),
    ]

    await agent_registry.close_all()
    assert len(listener.events) == 4


async def test_close_all_on_an_empty_registry_is_a_no_op(agent_registry: AgentRegistry) -> None:
    await agent_registry.close_all()

    assert agent_registry.stats() == {"connected": 0, "pending_requests": 0, "open_streams": 0}


async def test_reap_dead_connections_drops_and_reports_only_stale_hosts(
    agent_registry: AgentRegistry,
) -> None:
    listener = RecordingListener()
    agent_registry.set_presence_listener(listener)
    stale_socket = FakeSocket()
    fresh_socket = FakeSocket()
    stale = agent_registry.register(HOST_ID, stale_socket)
    fresh = agent_registry.register(OTHER_HOST_ID, fresh_socket)
    await _wait_until(lambda: len(listener.events) == 2)
    deadline = SERVER_PING_INTERVAL + PONG_TIMEOUT
    now = stale.last_pong_at + deadline + 1.0
    fresh.last_pong_at = now

    assert await agent_registry.reap_dead_connections(now=now) == [HOST_ID]

    assert stale_socket.close_calls == [(CLOSE_HOST_RESTART, "agent_restarted")]
    assert agent_registry.connected_hosts() == [OTHER_HOST_ID]
    await _wait_until(lambda: len(listener.events) == 3)
    assert listener.events[-1] == ("disconnected", HOST_ID, "agent_restarted")

    boundary = fresh.last_pong_at + deadline
    assert await agent_registry.reap_dead_connections(now=boundary) == []
    assert agent_registry.connected_hosts() == [OTHER_HOST_ID]
    assert await agent_registry.reap_dead_connections(now=boundary + 0.001) == [OTHER_HOST_ID]
    assert fresh_socket.close_calls == [(CLOSE_HOST_RESTART, "agent_restarted")]
    await _settle()


async def test_reap_dead_connections_uses_each_connections_clock_when_now_is_omitted() -> None:
    registry = AgentRegistry()
    clock = FakeClock(2000.0)
    socket = FakeSocket()
    connection = AgentConnection(HOST_ID, socket, registry=registry, clock=clock)
    # Inserted directly: register() builds the connection on the default clock and takes
    # no clock argument, while reap_dead_connections() reads each connection's own clock.
    registry._connections[HOST_ID] = connection
    deadline = SERVER_PING_INTERVAL + PONG_TIMEOUT

    assert await registry.reap_dead_connections() == []
    clock.advance(deadline)
    assert await registry.reap_dead_connections() == []
    clock.advance(0.001)
    assert await registry.reap_dead_connections() == [HOST_ID]

    assert socket.close_calls == [(CLOSE_HOST_RESTART, "agent_restarted")]
    assert registry.connected_hosts() == []


async def test_set_presence_listener_replaces_and_clears_the_listener(
    agent_registry: AgentRegistry,
) -> None:
    first = RecordingListener()
    second = RecordingListener()
    agent_registry.set_presence_listener(first)
    agent_registry.register(HOST_ID, FakeSocket())
    await _wait_until(lambda: len(first.events) == 1)

    agent_registry.set_presence_listener(second)
    agent_registry.register(OTHER_HOST_ID, FakeSocket())
    await _wait_until(lambda: len(second.events) == 1)

    agent_registry.set_presence_listener(None)
    await agent_registry.close_all()
    await _settle()

    assert first.events == [("connected", HOST_ID, None)]
    assert second.events == [("connected", OTHER_HOST_ID, None)]


async def test_presence_notifications_are_delivered_in_event_order(
    agent_registry: AgentRegistry,
) -> None:
    listener = RecordingListener()
    agent_registry.set_presence_listener(listener)
    agent_registry.register(HOST_ID, FakeSocket())
    task = _read_task_for(HOST_ID)
    agent_registry.unregister(HOST_ID, "first_out")
    agent_registry.register(HOST_ID, FakeSocket())

    await _wait_until(lambda: len(listener.events) == 3)

    assert listener.events == [
        ("connected", HOST_ID, None),
        ("disconnected", HOST_ID, "first_out"),
        ("connected", HOST_ID, None),
    ]
    await _cancel(task)
    await _settle()
    assert len(listener.events) == 3


async def test_presence_notifications_are_no_ops_without_a_listener(
    agent_registry: AgentRegistry,
) -> None:
    agent_registry.register(HOST_ID, FakeSocket())
    task = _read_task_for(HOST_ID)
    await _settle()

    assert agent_registry.is_connected(HOST_ID) is True
    agent_registry.unregister(HOST_ID, "gone")
    await _cancel(task)
    await _settle()

    assert agent_registry.connected_hosts() == []


async def test_presence_listener_failure_is_logged_and_swallowed(
    agent_registry: AgentRegistry,
    caplog: pytest.LogCaptureFixture,
) -> None:
    listener = RecordingListener()
    listener.fail_on = {"connected", "disconnected"}
    agent_registry.set_presence_listener(listener)
    socket = FakeSocket()
    agent_registry.register(HOST_ID, socket)
    task = _read_task_for(HOST_ID)

    with caplog.at_level(logging.WARNING, logger="app.agent_hub.registry"):
        await _settle(4)
        failures = [
            record for record in caplog.records if record.getMessage() == "presence listener failed"
        ]
        assert len(failures) == 1
        assert agent_registry.is_connected(HOST_ID) is True
        request = asyncio.create_task(agent_registry.request(HOST_ID, request_frame(OP_PROBE_RUN)))
        await _wait_until(lambda: len(socket.sent) == 1)
        request_id = socket.sent[0].id
        assert request_id is not None
        socket.feed(_response(request_id, {"ok": True}))
        assert (await request).payload == {"ok": True}
        agent_registry.unregister(HOST_ID, "closed")
        await _settle(4)

    failures = [
        record for record in caplog.records if record.getMessage() == "presence listener failed"
    ]
    assert len(failures) == 2
    assert listener.events == []
    await _cancel(task)


async def test_read_loop_crash_is_logged_and_reported_as_connection_error(
    agent_registry: AgentRegistry,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    listener = RecordingListener()
    agent_registry.set_presence_listener(listener)

    async def _crash(self: AgentConnection) -> None:
        raise RuntimeError("read loop exploded")

    monkeypatch.setattr(AgentConnection, "read_loop", _crash)
    socket = FakeSocket()
    connection = agent_registry.register(HOST_ID, socket)
    task = _read_task_for(HOST_ID)
    pending: asyncio.Future[Frame] = asyncio.get_running_loop().create_future()
    connection.pending["req-1"] = pending
    handle = _make_handle(connection)
    connection.streams[STREAM_ID] = handle

    with caplog.at_level(logging.ERROR, logger="app.agent_hub.registry"):
        await _wait_until(
            lambda: not agent_registry.is_connected(HOST_ID) and len(listener.events) == 2
        )
    await task

    assert listener.events == [
        ("connected", HOST_ID, None),
        ("disconnected", HOST_ID, "connection_error"),
    ]
    assert socket.close_calls == []
    with pytest.raises(AppError) as excinfo:
        await pending
    assert excinfo.value.message == "connection_error"
    assert handle.closed is True
    messages = [record.getMessage() for record in caplog.records]
    assert "agent read loop crashed" in messages


async def test_spawn_logs_and_swallows_a_failing_background_coroutine(
    agent_registry: AgentRegistry,
    caplog: pytest.LogCaptureFixture,
) -> None:
    started = asyncio.Event()
    gate = asyncio.Event()

    async def _fail() -> None:
        started.set()
        await gate.wait()
        raise RuntimeError("background failure")

    with caplog.at_level(logging.WARNING, logger="app.agent_hub.registry"):
        agent_registry._spawn(_fail())
        await started.wait()
        gate.set()
        await _wait_until(lambda: not agent_registry._background)

    messages = [record.getMessage() for record in caplog.records]
    assert "agent-hub background task failed" in messages


async def test_spawn_re_raises_cancellation_to_the_task(agent_registry: AgentRegistry) -> None:
    started = asyncio.Event()

    async def _block() -> None:
        started.set()
        await asyncio.Event().wait()

    agent_registry._spawn(_block())
    await started.wait()
    task = next(task for task in agent_registry._background if not task.done())
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    await _wait_until(lambda: not agent_registry._background)


async def test_cancelling_a_scheduled_presence_notification_propagates_cancellation(
    agent_registry: AgentRegistry,
) -> None:
    listener = RecordingListener()
    gate = asyncio.Event()
    listener.gate = gate
    agent_registry.set_presence_listener(listener)
    agent_registry.register(HOST_ID, FakeSocket())
    await _wait_until(lambda: agent_registry._presence_tail is not None)
    await _settle(2)
    task = agent_registry._presence_tail
    assert task is not None
    assert task.done() is False

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    await _wait_until(lambda: agent_registry._presence_tail is None)
    agent_registry.set_presence_listener(None)
    await agent_registry.close_all()
    assert listener.events == []


async def test_close_all_returns_at_the_drain_deadline_when_a_presence_listener_stalls(
    agent_registry: AgentRegistry,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A listener that never returns must not hold close_all past its drain bound."""
    listener = RecordingListener()
    gate = asyncio.Event()
    listener.gate = gate
    agent_registry.set_presence_listener(listener)
    first_socket = FakeSocket()
    second_socket = FakeSocket()
    agent_registry.register(HOST_ID, first_socket)
    agent_registry.register(OTHER_HOST_ID, second_socket)
    await _settle()
    monkeypatch.setattr(registry_module, "_DRAIN_TIMEOUT", 0.01)

    with caplog.at_level(logging.WARNING, logger="app.agent_hub.registry"):
        await asyncio.wait_for(agent_registry.close_all(), timeout=1.0)

    assert first_socket.close_calls == [(CLOSE_HOST_RESTART, "backend_restart")]
    assert second_socket.close_calls == [(CLOSE_HOST_RESTART, "backend_restart")]
    assert agent_registry.connected_hosts() == []
    assert agent_registry.stats() == {"connected": 0, "pending_requests": 0, "open_streams": 0}
    timed_out = [
        record for record in caplog.records if record.getMessage() == DRAIN_TIMEOUT_WARNING
    ]
    assert len(timed_out) == 1
    assert timed_out[0].drain_timeout_seconds == 0.01
    assert timed_out[0].pending_tasks >= 1
    # Release the listener so no cancelled notification is left waiting on it.
    gate.set()
    await _wait_until(lambda: not agent_registry._background)
    assert listener.events == []


async def test_close_all_drain_bound_holds_when_a_background_task_ignores_cancellation(
    agent_registry: AgentRegistry,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The drain returns at the deadline and cancels what is left without awaiting it."""
    started = asyncio.Event()
    release = asyncio.Event()

    async def _refuse_to_stop() -> None:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await release.wait()

    agent_registry._spawn(_refuse_to_stop())
    await started.wait()
    monkeypatch.setattr(registry_module, "_DRAIN_TIMEOUT", 0.01)

    with caplog.at_level(logging.WARNING, logger="app.agent_hub.registry"):
        await asyncio.wait_for(agent_registry.close_all(), timeout=1.0)

    timed_out = [
        record for record in caplog.records if record.getMessage() == DRAIN_TIMEOUT_WARNING
    ]
    assert len(timed_out) == 1
    assert timed_out[0].drain_timeout_seconds == 0.01
    assert timed_out[0].pending_tasks == 1
    task = next(task for task in agent_registry._background if not task.done())
    assert task.cancelled() is False
    release.set()
    await task
    await _wait_until(lambda: not agent_registry._background)


async def test_cancelling_a_queued_presence_notification_never_runs_its_listener(
    agent_registry: AgentRegistry,
) -> None:
    """A chain cancelled behind a stalled one raises CancelledError and never starts."""
    entered = 0

    class _CountingListener(RecordingListener):
        async def _record(self, kind: str, host_id: str, reason: str | None) -> None:
            nonlocal entered
            entered += 1
            await super()._record(kind, host_id, reason)

    listener = _CountingListener()
    gate = asyncio.Event()
    listener.gate = gate
    agent_registry.set_presence_listener(listener)
    agent_registry.register(HOST_ID, FakeSocket())
    read_task = _read_task_for(HOST_ID)
    await _wait_until(lambda: entered == 1)
    stalled_chain = agent_registry._presence_tail
    assert stalled_chain is not None
    agent_registry.unregister(HOST_ID, "first_out")
    queued_chain = agent_registry._presence_tail
    assert queued_chain is not None
    assert queued_chain is not stalled_chain
    await _settle(2)

    queued_chain.cancel()
    with pytest.raises(asyncio.CancelledError):
        await queued_chain

    assert entered == 1
    assert listener.events == []
    assert stalled_chain.done() is False
    gate.set()
    await _wait_until(lambda: listener.events == [("connected", HOST_ID, None)])
    await _cancel(read_task)
    await _wait_until(lambda: agent_registry._presence_tail is None)
    assert entered == 1


async def test_consume_exception_ignores_pending_and_retrieves_done_failures() -> None:
    loop = asyncio.get_running_loop()
    pending: asyncio.Future[Frame] = loop.create_future()

    registry_module._consume_exception(pending)

    assert pending.done() is False

    failed: asyncio.Future[Frame] = loop.create_future()
    failed.set_exception(RuntimeError("failed"))
    registry_module._consume_exception(failed)
    assert isinstance(failed.exception(), RuntimeError)

    cancelled: asyncio.Future[Frame] = loop.create_future()
    cancelled.cancel()
    registry_module._consume_exception(cancelled)
    assert cancelled.cancelled() is True

    resolved: asyncio.Future[Frame] = loop.create_future()
    resolved.set_result(_response("ok"))
    registry_module._consume_exception(resolved)
    assert resolved.result() == _response("ok")


# -------------------------------------------------------------------------- module helpers


async def test_module_registry_helpers_operate_on_the_singleton() -> None:
    reset_registry()
    listener = RecordingListener()
    set_presence_listener(listener)
    socket = FakeSocket()
    try:
        connection = registry_module.registry.register(HOST_ID, socket)
        await _wait_until(lambda: listener.events == [("connected", HOST_ID, None)])
        handle = registry_module.registry.open_stream(HOST_ID, stream_open_frame(OP_DOCKER_LOGS))

        assert connection.host_id == HOST_ID
        assert handle.host_id == HOST_ID
        assert stats() == {"connected": 1, "pending_requests": 0, "open_streams": 1}

        set_presence_listener(None)
        await registry_module.registry.close_all()
        await _settle()

        assert socket.close_calls == [(CLOSE_HOST_RESTART, "backend_restart")]
        assert stats() == {"connected": 0, "pending_requests": 0, "open_streams": 0}
        assert registry_module.registry.connected_hosts() == []
        assert listener.events == [("connected", HOST_ID, None)]
    finally:
        await registry_module.registry.close_all()
        reset_registry()
