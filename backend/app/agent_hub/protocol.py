"""The wire contract of the agent control channel.

Every message a Fleetview agent and this control plane exchange on the persistent
WebSocket at ``/api/v1/agent/channel`` is a :class:`Frame`: one compact JSON
envelope with the six keys ``id``, ``type``, ``stream_id``, ``seq``, ``payload``
and ``error``, where a field that is ``None`` is left out entirely rather than
sent as ``null``. The same shape is produced by the agent's
``agent/internal/channel/frames.go``, and ``AgentFrameEnvelope`` in
``backend/app/schemas/agent.py`` is its pydantic mirror — the three must stay
key-for-key identical, because renaming one key breaks the channel silently.

The ``error`` field is the stable code string on both sides: this side writes
the code, and ``agent/internal/channel/frames.go`` marshals its frame error as
that same code string. :meth:`Frame.decode` also accepts the object
``{"code": ..., "message": ...}`` an earlier agent build sent and normalises it
to its code, so a ``stream.error`` frame from either agent generation is parsed
rather than rejected (see :func:`_optional_error_code`).

The frame ``type`` decides how a message is transported. The eleven members of
:class:`FrameType` split into :data:`INBOUND_TYPES` (agent to control plane) and
:data:`OUTBOUND_TYPES` (control plane to agent), and the direction of every
member is fixed by those two sets. One socket carries many concurrent streams, so
a frame that belongs to a stream carries a ``stream_id`` and a per-stream ``seq``
counter (plan 0.4.5). Sequence gaps are reported to the consumer through
:class:`SeqTracker` and are never repaired: a gap of N frames is a fact the
browser shows as "N frames dropped", not something this side invents data to
fill in.

This module sits at the bottom of the control plane's import graph beside
``app.schemas.common``: it imports the standard library and that one module,
holds no clock, no randomness and no configuration, and is importable with no
database, no environment and no FastAPI application. ``app.agent_hub.registry``
imports this module and never the reverse — the connection it dispatches to is
typed by the :class:`ConnectionLike` protocol declared below, which is what keeps
the two modules acyclic.
"""

from __future__ import annotations

import json
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Protocol

from app.schemas.common import AppError, ErrorCode, new_ulid

__all__ = [
    "CLOSE_AUTH_FAILED",
    "CLOSE_HOST_RESTART",
    "CLOSE_NORMAL",
    "CLOSE_PROTOCOL_ERROR",
    "CLOSE_SERVICE_RESTART",
    "INBOUND_TYPES",
    "MAX_FRAME_BYTES",
    "OP_DEPLOY_ROLLBACK",
    "OP_DEPLOY_RUN",
    "OP_DOCKER_INSPECT",
    "OP_DOCKER_LIST",
    "OP_DOCKER_LOGS",
    "OP_DOCKER_PULL",
    "OP_DOCKER_RESTART",
    "OP_DOCKER_START",
    "OP_DOCKER_STOP",
    "OP_LOGS_READ",
    "OP_PROBE_RUN",
    "OP_PTY_CLOSE",
    "OP_PTY_INPUT",
    "OP_PTY_OPEN",
    "OP_PTY_PAUSE",
    "OP_PTY_RESIZE",
    "OP_PTY_RESUME",
    "OP_STREAM_KEEPALIVE",
    "OUTBOUND_TYPES",
    "PONG_TIMEOUT",
    "REQUEST_OPS",
    "SEQ_TRACKER_MAX_STREAMS",
    "SERVER_PING_INTERVAL",
    "STREAM_CONTROL_OPS",
    "STREAM_KEEPALIVE_INTERVAL",
    "STREAM_OPS",
    "SUPPORTED_OPS",
    "ConnectionLike",
    "Frame",
    "FrameHandler",
    "FrameType",
    "SeqTracker",
    "StreamRouter",
    "config_sync_frame",
    "parse_frame_type",
    "pong_frame",
    "request_frame",
    "stream_control_frame",
    "stream_open_frame",
]


class FrameType(StrEnum):
    """Every frame type that may travel on the agent control channel.

    The spelling of each member is the wire value: the agent's
    ``agent/internal/channel/frames.go`` sends and matches exactly these strings,
    so a member is added here only together with its Go constant. The eleven
    members are the plan's two frame lists (plan 0.7.3) and nothing else. The
    vocabulary is closed — an unknown string is rejected by
    :func:`parse_frame_type` rather than carried on an opaque frame, because a
    frame this side cannot route is a fault on the connection, not a message.
    """

    # Agent to control plane (INBOUND_TYPES).
    HELLO = "hello"
    PING = "ping"
    RESPONSE = "response"
    STREAM_DATA = "stream.data"
    STREAM_END = "stream.end"
    STREAM_ERROR = "stream.error"

    # Control plane to agent (OUTBOUND_TYPES).
    REQUEST = "request"
    STREAM_OPEN = "stream.open"
    STREAM_ACK = "stream.ack"
    CONFIG_SYNC = "config.sync"
    PONG = "pong"


# Plan 0.7.3 says the server pings every SERVER_PING_INTERVAL seconds and closes
# the socket when the agent has not answered within PONG_TIMEOUT, while the
# plan's own frame lists put ``ping`` inbound only and ``pong`` outbound only.
# Both hold at once because they are two different layers: application-level
# liveness is the agent's inbound ``ping`` answered with an outbound ``pong``
# (see :func:`pong_frame`), and the backend's own 20s/10s ping is the ASGI
# server's protocol-level WebSocket keepalive, which emits no application frame
# at all. Both startup paths set that keepalive at 20s/10s: ``python -m app.cli
# serve`` passes the two constants below to ``uvicorn.run`` as
# ``ws_ping_interval`` and ``ws_ping_timeout`` (``app/cli.py``), and the
# ``backend/Dockerfile`` ENTRYPOINT passes ``--ws-ping-interval 20
# --ws-ping-timeout 10`` to ``python -m uvicorn``, whose own defaults would leave
# the pong timeout at 20s. Do not add a PING member to OUTBOUND_TYPES: the
# agent's router has no inbound ping handler. The two constants below are what
# the CLI passes to uvicorn and what the registry's liveness deadline reads; the
# Dockerfile's two literals repeat them and move with any change here.
INBOUND_TYPES: frozenset[FrameType] = frozenset(
    {
        FrameType.HELLO,
        FrameType.PING,
        FrameType.RESPONSE,
        FrameType.STREAM_DATA,
        FrameType.STREAM_END,
        FrameType.STREAM_ERROR,
    }
)

OUTBOUND_TYPES: frozenset[FrameType] = frozenset(
    {
        FrameType.REQUEST,
        FrameType.STREAM_OPEN,
        FrameType.STREAM_ACK,
        FrameType.CONFIG_SYNC,
        FrameType.PONG,
    }
)


def _describe(value: object, limit: int) -> str:
    """Render a rejected vocabulary value for an error message, truncated.

    Only a frame type or an operation name is ever described through here. Both
    are vocabulary the peer chose to name and neither carries payload contents,
    so quoting one cannot leak a token, a path or a container reference. A value
    that is not text is described by its type name, since ``repr`` of an
    arbitrary object may be arbitrarily long or may quote its contents.
    """
    text = value if isinstance(value, str) else type(value).__name__
    return text[:limit]


def parse_frame_type(value: object) -> FrameType:
    """Return the :class:`FrameType` that ``value`` names.

    Accepts an existing member — so a frame already decoded can be re-checked —
    or the wire spelling of one. Anything else (an unknown string, an empty
    string, ``None``, a number) is rejected: a frame whose type this side does
    not understand cannot be routed and must not be guessed at.
    """
    if isinstance(value, FrameType):
        return value
    if isinstance(value, str):
        try:
            return FrameType(value)
        except ValueError as exc:
            raise AppError(
                code=ErrorCode.agent_error,
                message=f"unknown frame type: {_describe(value, 32)}",
            ) from exc
    raise AppError(
        code=ErrorCode.agent_error,
        message=f"unknown frame type: {_describe(value, 32)}",
    )


# Operation names carried in ``payload["op"]`` of a ``request`` or ``stream.open``
# frame (plan 0.4.3). A frame's type says how a message travels; its op says what
# the host should do. This allowlist is the API-side counterpart of the agent's
# verb allowlist: services build frames through the builders below and cannot
# invent an operation, exactly as ``agent/internal/docker/allowlist.go`` compiles
# only seven daemon calls into the agent binary. The docker.* names are those
# seven calls — ContainerList, ContainerInspect, ContainerLogs, ContainerStart,
# ContainerStop, ContainerRestart and ImagePull. An op travels in one of three
# classes: a ``stream.open`` opener (:data:`STREAM_OPS`), a one-shot request
# answered by one ``response`` (:data:`REQUEST_OPS`), or an operation on a stream
# an opener already established (:data:`STREAM_CONTROL_OPS`).
OP_DOCKER_LIST = "docker.list"
OP_DOCKER_INSPECT = "docker.inspect"
OP_DOCKER_LOGS = "docker.logs"
OP_DOCKER_START = "docker.start"
OP_DOCKER_STOP = "docker.stop"
OP_DOCKER_RESTART = "docker.restart"
OP_DOCKER_PULL = "docker.pull"
OP_PTY_OPEN = "pty.open"
# The five operations on a terminal stream that ``pty.open`` already opened
# (plan 0.4.3: ``pty.open`` → ``pty.data`` ↔ ``pty.input``, ``pty.resize``,
# ``pty.close``; plan 0.4.5: ``pty.pause`` and ``pty.resume`` for flow control).
# ``pty.open`` stays the only terminal stream opener: these act on the stream it
# established and are addressed to that stream's id. Their payloads carry the
# operator's keystrokes, the terminal geometry, or nothing at all; the text of a
# ``pty.input`` payload goes only to the PTY's stdin (plan 0.4.3) and is never a
# command line. ``pty.pause`` stops the agent draining the PTY, which pushes back
# on the program as a real terminal would, and ``pty.resume`` starts it again
# (plan 0.4.5). The host action surface plan 0.4.3 enumerates is closed: there is
# no generic close operation, a terminal closes with ``pty.close`` and any other
# stream ends at the agent's 30-second orphan reaper once its keepalives stop.
OP_PTY_INPUT = "pty.input"
OP_PTY_RESIZE = "pty.resize"
OP_PTY_PAUSE = "pty.pause"
OP_PTY_RESUME = "pty.resume"
OP_PTY_CLOSE = "pty.close"
# The keepalive for any open stream, terminal or not: a ``request`` bound to the
# stream's id with no payload, refreshing that stream's peer-liveness deadline and,
# for a PTY stream, its session's (plan 0.4.5). The control plane sends it every
# :data:`STREAM_KEEPALIVE_INTERVAL` seconds, which is what keeps a connected but idle
# operator from being reaped by the agent's 30-second orphan reaper.
OP_STREAM_KEEPALIVE = "stream.keepalive"
OP_DEPLOY_RUN = "deploy.run"
OP_DEPLOY_ROLLBACK = "deploy.rollback"
OP_LOGS_READ = "logs.read"
# The on-demand probe beside the periodic report's ``services[]`` (plan 0.4.3):
# one request answered by one response carrying the probe results, with no audit
# row per probe.
OP_PROBE_RUN = "probe.run"

SUPPORTED_OPS: frozenset[str] = frozenset(
    {
        OP_DOCKER_LIST,
        OP_DOCKER_INSPECT,
        OP_DOCKER_LOGS,
        OP_DOCKER_START,
        OP_DOCKER_STOP,
        OP_DOCKER_RESTART,
        OP_DOCKER_PULL,
        OP_PTY_OPEN,
        OP_PTY_INPUT,
        OP_PTY_RESIZE,
        OP_PTY_PAUSE,
        OP_PTY_RESUME,
        OP_PTY_CLOSE,
        OP_STREAM_KEEPALIVE,
        OP_DEPLOY_RUN,
        OP_DEPLOY_ROLLBACK,
        OP_LOGS_READ,
        OP_PROBE_RUN,
    }
)

# Operations that answer with a sequence of frames, so they travel on a
# ``stream.open`` frame and carry a ``stream_id``: container logs, image pull
# progress, the interactive shell, deploy and rollback output, log backfill.
# These are the only operations that open a stream.
STREAM_OPS: frozenset[str] = frozenset(
    {
        OP_DOCKER_LOGS,
        OP_DOCKER_PULL,
        OP_PTY_OPEN,
        OP_DEPLOY_RUN,
        OP_DEPLOY_ROLLBACK,
        OP_LOGS_READ,
    }
)

# Operations that act on a stream an earlier ``stream.open`` opened. They belong
# to neither group beside them: they neither open a stream nor answer once with a
# ``response``, so they travel on a ``request`` frame bound to the open stream's
# id. The set is closed and holds the terminal's ``pty.input``, ``pty.resize``,
# ``pty.pause``, ``pty.resume`` and ``pty.close`` plus ``stream.keepalive``, which
# every open stream of any kind carries so the agent's orphan reaper can tell a
# live operator from a control plane that has gone away (plan 0.4.5). There is no
# generic close operation: plan 0.4.3 enumerates the host action surface, a
# terminal closes with ``pty.close``, and any other stream ends at the agent's
# 30-second orphan reaper once its keepalives stop (plan 0.4.5). A stream id the
# host is not holding is the agent's to refuse; this side validates only the
# envelope.
STREAM_CONTROL_OPS: frozenset[str] = frozenset(
    {
        OP_PTY_INPUT,
        OP_PTY_RESIZE,
        OP_PTY_PAUSE,
        OP_PTY_RESUME,
        OP_PTY_CLOSE,
        OP_STREAM_KEEPALIVE,
    }
)

# Operations answered by a single ``response`` frame on a ``request`` frame:
# everything in :data:`SUPPORTED_OPS` that neither opens a stream nor acts on one
# that is already open — the five remaining daemon calls and the on-demand probe.
REQUEST_OPS: frozenset[str] = SUPPORTED_OPS - STREAM_OPS - STREAM_CONTROL_OPS

# The largest frame this side will decode or write, in bytes. It matches the plan's
# 256 KB per-stream buffer bound (plan 0.4.2) and holds in both directions: on decode
# it stops a hostile or broken agent from making :meth:`Frame.decode` allocate without
# limit, because the check runs on the raw length before any JSON parser sees the
# text; on write the registry's ``AgentConnection.send`` refuses a larger frame before
# anything reaches the socket, because the agent's read limit would otherwise drop the
# whole channel.
MAX_FRAME_BYTES: int = 262_144


@dataclass(slots=True)
class Frame:
    """One frame of the agent control channel, in either direction.

    ``type`` is the only required field, so it is declared first: Python's
    dataclass rules forbid a field without a default from following one with a
    default. Everything else is optional on the wire — a ``request`` carries an
    ``id`` and a payload, a ``stream.data`` frame carries a ``stream_id``, a
    ``seq`` and a payload, a ``pong`` echoes an ``id`` and nothing more.

    This is a plain dataclass and not a pydantic model on purpose: it is the hot
    path of one persistent socket per host, and :meth:`decode` validates every
    field explicitly, in a fixed order, raising the application's own
    :class:`AppError`. Equality is the dataclass default, which is what lets a
    round-trip test read as a plain ``==``. ``payload`` defaults to a fresh dict
    per instance, never to one shared mutable default.
    """

    type: FrameType
    id: str | None = None
    stream_id: str | None = None
    seq: int | None = None
    payload: dict[str, Any] = field(default_factory=dict)
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Return the wire mapping, leaving every unset field out.

        A ``None`` is never sent as ``null``: the peer reads an absent field as
        "not applicable to this frame", and an explicit null payload would fail
        its object check. ``payload`` is always present — an empty object is a
        valid payload — and is copied, so a caller that mutates the returned
        mapping cannot change the frame afterwards.
        """
        body: dict[str, Any] = {"type": str(self.type)}
        if self.id is not None:
            body["id"] = self.id
        if self.stream_id is not None:
            body["stream_id"] = self.stream_id
        if self.seq is not None:
            body["seq"] = self.seq
        body["payload"] = dict(self.payload)
        if self.error is not None:
            body["error"] = self.error
        return body

    def encode(self) -> str:
        """Serialise the frame as compact UTF-8 JSON text.

        Separators carry no spaces and ``ensure_ascii`` is off: a terminal data
        frame is the characters the operator typed, and it should travel as
        those characters rather than as ``\\uXXXX`` escapes.
        """
        return json.dumps(self.to_dict(), separators=(",", ":"), ensure_ascii=False)

    @classmethod
    def decode(cls, raw: str | bytes) -> Frame:
        """Parse one inbound frame from text or bytes.

        This is the only inbound parser, and it validates in a fixed order so a
        malformed frame always fails on its first real fault: the input type,
        UTF-8 decoding of bytes, the frame size, JSON syntax, the JSON value
        being an object, the presence and spelling of ``type``, the payload
        being an object, then the optional fields. The frame size is measured in
        UTF-8 bytes for both input types, so the bound is the same 256 KB the
        agent's buffer is held to whichever form the frame arrives in. Unknown
        envelope keys are ignored rather than rejected — the agent may add a
        field before this side knows of it — but they are dropped and never
        passed through; the agent's ``Decode`` in
        ``agent/internal/channel/frames.go`` applies the same
        ignore-unknown-keys policy.

        Every message names the field at fault and never its contents, so a
        rejected frame cannot deposit a token, a path or a container reference
        into a log line.
        """
        if isinstance(raw, bytes):
            try:
                text = raw.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise AppError(
                    code=ErrorCode.agent_error,
                    message="frame bytes are not valid UTF-8",
                ) from exc
            size = len(raw)
        elif isinstance(raw, str):
            text = raw
            try:
                size = len(raw.encode("utf-8"))
            except UnicodeEncodeError as exc:
                raise AppError(
                    code=ErrorCode.agent_error,
                    message="frame text is not valid UTF-8",
                ) from exc
        else:
            raise AppError(code=ErrorCode.agent_error, message="frame must be str or bytes")

        if size > MAX_FRAME_BYTES:
            raise AppError(
                code=ErrorCode.agent_error,
                message=f"frame exceeds {MAX_FRAME_BYTES} bytes",
            )

        try:
            body = json.loads(text)
        except json.JSONDecodeError as exc:
            raise AppError(code=ErrorCode.agent_error, message="frame is not valid JSON") from exc

        if not isinstance(body, dict):
            raise AppError(code=ErrorCode.agent_error, message="frame JSON must be an object")

        if "type" not in body:
            raise AppError(code=ErrorCode.agent_error, message="frame is missing the type field")

        frame_type = parse_frame_type(body["type"])

        payload_value = body.get("payload", {})
        if not isinstance(payload_value, dict):
            raise AppError(code=ErrorCode.agent_error, message="frame payload must be an object")

        return cls(
            type=frame_type,
            id=_optional_str(body, "id"),
            stream_id=_optional_str(body, "stream_id"),
            seq=_optional_seq(body),
            payload=dict(payload_value),
            error=_optional_error_code(body),
        )


def _optional_str(body: Mapping[str, Any], name: str) -> str | None:
    """Return the string field ``name``, or None when it is absent or null.

    A value that is present and not text is a fault: the six envelope fields
    have fixed types, and a number or an object where the peer promised a string
    is a protocol error rather than something to coerce.
    """
    value = body.get(name)
    if value is None:
        return None
    if not isinstance(value, str):
        raise AppError(
            code=ErrorCode.agent_error,
            message=f"frame field {name} must be a string",
        )
    return value


def _optional_error_code(body: Mapping[str, Any]) -> str | None:
    """Return the ``error`` field as a stable code string, or None when unset.

    The field carries a code and nothing else, and it is a string on both
    sides: this side writes the code string alone, and the agent's
    ``agent/internal/channel/frames.go`` marshals its frame error as that same
    code string. An object ``{"code": ..., "message": ...}`` is still read
    because an earlier agent build wrote one — ``code`` being the stable
    identifier the control plane acts on and ``message`` that build's own
    human-readable text, which has no field in this envelope and belongs in the
    agent's logs. An object therefore normalises to its ``code``, so an inbound
    ``stream.error`` frame from either agent generation is understood instead
    of failing validation on a value shape a deployed peer may still send.

    Any other shape, or an error object without a usable ``code`` string, is a
    protocol fault: a failure whose code cannot be read must not be silently
    turned into "no error", because that would hide the agent's fault from the
    caller waiting on the stream.
    """
    value = body.get("error")
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, Mapping):
        code = value.get("code")
        if isinstance(code, str) and code.strip():
            return code
        raise AppError(
            code=ErrorCode.agent_error,
            message="frame field error object must carry a code string",
        )
    raise AppError(
        code=ErrorCode.agent_error,
        message="frame field error must be a string or an error object",
    )


def _optional_seq(body: Mapping[str, Any]) -> int | None:
    """Return the ``seq`` field as an int, or None when it is absent or null.

    ``bool`` is rejected explicitly: it is a subclass of ``int`` in Python, so
    ``isinstance(True, int)`` is true and a JSON ``true`` would otherwise be
    read as sequence number one.
    """
    value = body.get("seq")
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise AppError(
            code=ErrorCode.agent_error,
            message="frame field seq must be an integer",
        )
    return value


def _op_payload(
    op: str,
    payload: Mapping[str, Any] | None,
    *,
    allowed: frozenset[str],
) -> dict[str, Any]:
    """Validate ``op`` against ``allowed`` and merge it into a fresh payload dict.

    The result has exactly one ``op``, and it is the validated one: a payload
    that already carries an ``op`` key is refused rather than allowed to
    overwrite or be overwritten, so there is one place an operation name can
    come from. The caller's mapping is copied, never mutated and never retained.
    """
    if not isinstance(op, str) or op not in allowed:
        raise AppError(
            code=ErrorCode.agent_error,
            message=f"unsupported operation: {_describe(op, 64)}",
        )
    if payload is None:
        body: dict[str, Any] = {}
    elif isinstance(payload, Mapping):
        body = dict(payload)
    else:
        raise AppError(code=ErrorCode.agent_error, message="payload must be a mapping")
    if "op" in body:
        raise AppError(code=ErrorCode.agent_error, message="payload must not carry an op key")
    for key in body:
        if not isinstance(key, str):
            raise AppError(code=ErrorCode.agent_error, message="payload keys must be strings")
    return {"op": op, **body}


# No service may construct a frame by hand: these five builders are the only way
# a message enters the channel. They guarantee the envelope is well formed and
# the operation is one the host's allowlist can answer. They deliberately do not
# decide policy — authorisation, audit and whether the named id belongs to the
# host are settled in ``app.services.*`` before a builder is called. The only
# free-form text a payload carries is a ``pty.input`` frame's keystrokes, which
# go only to the PTY's stdin (plan 0.4.3) and never reach a command line; every
# other payload carries ids, references and configuration maps.
def request_frame(
    op: str,
    payload: Mapping[str, Any] | None = None,
    *,
    request_id: str | None = None,
) -> Frame:
    """Build a ``request`` frame for a one-shot operation.

    ``op`` must be one of :data:`REQUEST_OPS`: an operation that answers with a
    stream is refused here rather than left for the agent to reject, so a caller
    cannot open a request whose frames would have nowhere to go. A request id is
    minted with :func:`new_ulid` unless the caller supplies one; the agent echoes
    it on its ``response`` so the reply can be paired with this request.
    """
    return Frame(
        type=FrameType.REQUEST,
        id=request_id or new_ulid(),
        payload=_op_payload(op, payload, allowed=REQUEST_OPS),
    )


def stream_open_frame(
    op: str,
    payload: Mapping[str, Any] | None = None,
    *,
    stream_id: str | None = None,
) -> Frame:
    """Build a ``stream.open`` frame, minting a stream id when none is given.

    ``op`` must be one of :data:`STREAM_OPS`. The stream id is what the agent
    tags every ``stream.data``, ``stream.end`` and ``stream.error`` frame with,
    so it is the routing key for the whole life of the stream and is never
    reused for a second stream.
    """
    return Frame(
        type=FrameType.STREAM_OPEN,
        stream_id=stream_id or new_ulid(),
        payload=_op_payload(op, payload, allowed=STREAM_OPS),
    )


def stream_control_frame(
    op: str,
    stream_id: str,
    payload: Mapping[str, Any] | None = None,
    *,
    request_id: str | None = None,
) -> Frame:
    """Build a ``request`` frame for an operation on an already-open stream.

    ``op`` must be one of :data:`STREAM_CONTROL_OPS` and ``stream_id`` the id of a
    stream :func:`stream_open_frame` opened: the set is closed and holds the terminal's
    ``pty.input``, ``pty.resize``, ``pty.pause``, ``pty.resume`` and ``pty.close`` plus
    ``stream.keepalive``, which every open stream of any kind carries. They act on the
    stream :func:`stream_open_frame` opened and never open one, so ``stream.open`` stays
    the only opener. There is no generic close operation: plan 0.4.3 enumerates the host
    action surface, a terminal closes with ``pty.close``, and any other stream ends at
    the agent's 30-second orphan reaper once its keepalives stop (plan 0.4.5). The frame
    is a ``request`` because the plan's five outbound frame types leave no
    stream-control type of their own (plan 0.7.3), and it carries the id of the stream
    it acts on. Whether the host still holds that stream is the agent's to settle: a
    stream id it is not holding is refused there, and its 30-second orphan reaper closes
    any stream whose frames and keepalives have stopped (plan 0.4.5). A request
    id is minted with :func:`new_ulid` unless the caller supplies one. A ``pty.input``
    payload carries the operator's keystrokes, which go only to the PTY's stdin (plan
    0.4.3); ``pty.pause``, ``pty.resume``, ``pty.close`` and ``stream.keepalive`` carry
    no payload at all.
    """
    if not isinstance(stream_id, str) or not stream_id:
        raise AppError(
            code=ErrorCode.agent_error,
            message="stream id must be a non-empty string",
        )
    return Frame(
        type=FrameType.REQUEST,
        id=request_id or new_ulid(),
        stream_id=stream_id,
        payload=_op_payload(op, payload, allowed=STREAM_CONTROL_OPS),
    )


def config_sync_frame(config: Mapping[str, Any]) -> Frame:
    """Build a ``config.sync`` frame carrying a host's effective configuration.

    ``app.api.routes_hosts`` sends this after an administrator edits a host's log
    sources, service checks or deployment targets (plan 0.4.2, 0.4.3). The
    configuration is the frame payload itself — top-level ``log_sources``,
    ``deployment_targets`` and ``service_checks``, the shape the agent's
    ``Config.ApplySync`` decodes strictly into ``SyncPayload`` and persists to
    ``<state_dir>/config.effective.json`` — and is never wrapped under a
    ``config`` key: the agent refuses any key it does not declare, so a wrapped
    object fails the push and leaves the host's configuration untouched.
    Validating every path in it against the host's local
    ``allowed_roots`` is the agent's job and is deliberately not duplicated
    here: the agent's copy of those roots is the one that binds, and a control
    plane that could widen them would be the escalation the plan forbids.
    """
    if not isinstance(config, Mapping):
        raise AppError(code=ErrorCode.agent_error, message="config must be a mapping")
    body = dict(config)
    for key in body:
        if not isinstance(key, str):
            raise AppError(code=ErrorCode.agent_error, message="config keys must be strings")
    return Frame(type=FrameType.CONFIG_SYNC, payload=body)


def pong_frame(echo_id: str | None) -> Frame:
    """Build the ``pong`` answering an inbound ``ping``, echoing its id.

    The echoed id is what pairs the answer with the ping the agent sent. A ping
    that arrived without an id is answered with a ``pong`` that carries none,
    which the agent still counts as liveness.
    """
    return Frame(type=FrameType.PONG, id=echo_id, payload={})


# The most streams one tracker remembers, per connection. A fleet grows by hosts,
# not by streams per host: a browser holds a terminal, a log tail and at most a
# container log open at once, so 128 covers every stream one host channel can
# plausibly have open while keeping the tracker's memory bounded for the life of
# that connection (plan 0.4.5, bounded buffering).
SEQ_TRACKER_MAX_STREAMS: int = 128


class SeqTracker:
    """Detects per-stream sequence gaps without repairing them.

    ``stream.data`` frames carry a per-stream ``seq`` counter. A frame missing
    from the middle of a stream is not re-requested — the agent keeps no replay
    buffer for it, and an operator is better served by knowing the gap than by an
    invented frame — so :meth:`observe` returns the number of missing frames and
    the caller reports it (plan 0.4.5: a gap is reported, not repaired). The
    browser turns that number into its "N frames dropped" notice.

    State is one ``OrderedDict`` used as an LRU, so the tracker holds at most
    ``max_streams`` entries however many streams a long-lived connection sees:
    every observation moves its stream to the most-recently-used end, and an
    insertion past the bound evicts the least recently used stream. Eviction
    loses only a watermark — the next frame on that stream is then taken as its
    first, and the count starts again.
    """

    def __init__(self, *, max_streams: int = SEQ_TRACKER_MAX_STREAMS) -> None:
        if max_streams < 1:
            raise AppError(
                code=ErrorCode.agent_error,
                message="max_streams must be at least 1",
            )
        self._max_streams = max_streams
        self._last: OrderedDict[str, int] = OrderedDict()

    def observe(self, stream_id: str, seq: int) -> int | None:
        """Record ``seq`` for ``stream_id`` and return how many frames were missed.

        Returns ``None`` for a stream's first frame, for a frame contiguous with
        the last one seen, and for a duplicate or out-of-order frame. The last of
        those leaves the watermark untouched: a late duplicate must not rewind a
        stream and make every following frame look like a gap.
        """
        if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0:
            raise AppError(
                code=ErrorCode.agent_error,
                message="seq must be a non-negative integer",
            )
        last = self._last.get(stream_id)
        if last is None:
            self._remember(stream_id, seq)
            return None
        self._last.move_to_end(stream_id)
        if seq <= last:
            return None
        self._remember(stream_id, seq)
        return None if seq == last + 1 else seq - last - 1

    def last_seq(self, stream_id: str) -> int | None:
        """Return the highest ``seq`` seen on ``stream_id``, or None if untracked."""
        last = self._last.get(stream_id)
        if last is None:
            return None
        self._last.move_to_end(stream_id)
        return last

    def drop(self, stream_id: str) -> None:
        """Forget ``stream_id``. A no-op when the stream is not tracked."""
        self._last.pop(stream_id, None)

    def clear(self) -> None:
        """Forget every tracked stream."""
        self._last.clear()

    def _remember(self, stream_id: str, seq: int) -> None:
        """Store the watermark, move it to the MRU end and evict past the bound."""
        self._last[stream_id] = seq
        self._last.move_to_end(stream_id)
        while len(self._last) > self._max_streams:
            self._last.popitem(last=False)


class ConnectionLike(Protocol):
    """The part of an agent connection the dispatcher is allowed to touch.

    Declared as a protocol so this module can type :meth:`StreamRouter.dispatch`
    without importing ``app.agent_hub.registry``: the registry imports this module
    to build frames, so importing it back would close a cycle. A real connection
    is a ``registry.AgentConnection``, whose ``host_id`` and ``send`` satisfy
    this shape structurally.
    """

    host_id: str

    async def send(self, frame: Frame) -> None: ...


# A handler for one inbound frame type. It receives the frame and the connection
# the frame arrived on, and awaits whatever it must do — complete a pending
# request, hand stream data to that stream's subscriber, refresh a delivery
# record. It is a coroutine function so the dispatcher never blocks the shared
# event loop.
FrameHandler = Callable[[Frame, ConnectionLike], Awaitable[None]]


class StreamRouter:
    """A dispatch table from an inbound frame type to its handler.

    One router belongs to one agent connection and is filled at construction with
    the handlers for ``hello``, ``ping``, ``response``, ``stream.data``,
    ``stream.end`` and ``stream.error``. :meth:`dispatch` awaits the handler for
    the frame's type, so a handler's failure propagates to the caller that read
    the frame. There is no I/O, no retry and no logging of payloads in here: a
    frame's contents belong to its handler and to nothing else.
    """

    def __init__(self) -> None:
        self._handlers: dict[FrameType, FrameHandler] = {}

    def register(self, frame_type: FrameType, handler: FrameHandler) -> None:
        """Route ``frame_type`` to ``handler``, replacing any earlier handler."""
        self._handlers[frame_type] = handler

    async def dispatch(self, frame: Frame, connection: ConnectionLike) -> None:
        """Await the handler registered for ``frame.type``.

        An inbound frame type with no handler is a protocol fault on this
        connection rather than something to swallow: the caller closes the socket
        with :data:`CLOSE_PROTOCOL_ERROR` and records why.
        """
        handler = self._handlers.get(frame.type)
        if handler is None:
            raise AppError(
                code=ErrorCode.agent_error,
                message=f"unhandled frame type: {frame.type}",
            )
        await handler(frame, connection)


# Liveness numbers from plan 0.7.3. The server pings every SERVER_PING_INTERVAL
# seconds and closes the socket when the agent has not answered within
# PONG_TIMEOUT; see the note beside INBOUND_TYPES for why the agent channel
# carries no server-side ping frame.
SERVER_PING_INTERVAL: float = 20.0
PONG_TIMEOUT: float = 10.0

# How often the control plane refreshes one open stream's liveness on the agent
# channel (plan 0.4.5, plan 0.7.3). The agent's orphan reaper closes a stream —
# and its PTY session with it — once frames and keepalives have been silent for
# 30 seconds, so a keepalive every 10 seconds leaves room for two to be lost and
# still keeps an idle operator's shell alive; a control plane that has restarted
# and forgotten the stream stops sending them, and the agent reaps the orphan
# inside its 30 seconds as plan 0.4.5 requires. app.agent_hub.registry reads this
# module-level name to pace each open handle's keepalive task, and tests patch it
# to a small value.
STREAM_KEEPALIVE_INTERVAL: float = 10.0

# WebSocket close codes for the agent channel (plan 0.7.3). 1000 is a normal,
# completed close. 1001 (CLOSE_HOST_RESTART) is what the agent channel is closed
# with when the backend shuts down, and the agent reconnects with backoff. 1008
# signals an authentication failure: the agent stops and logs rather than
# reconnecting in a storm. 1011 marks a protocol error on the connection.
CLOSE_NORMAL: int = 1000
CLOSE_HOST_RESTART: int = 1001
CLOSE_AUTH_FAILED: int = 1008
CLOSE_PROTOCOL_ERROR: int = 1011
# 1012 is the dashboard stream's code, used by app.services.realtime so a browser
# knows to reconnect and resubscribe; it is declared here so every socket in the
# product reads its close codes from one place. The agent channel must never be
# closed with it: an agent seeing 1012 would read a backend restart as a service
# restart rather than the shutdown it is.
CLOSE_SERVICE_RESTART: int = 1012
