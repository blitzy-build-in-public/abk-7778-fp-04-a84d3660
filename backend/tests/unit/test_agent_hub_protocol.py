"""Unit tests for the agent control-channel wire contract in ``app.agent_hub.protocol``.

The module is one half of the contract the agent's ``agent/internal/channel/frames.go``
implements: the closed operation vocabulary (plan 0.4.3), the frame builders and the
envelope parser. These tests pin the parts of that contract the terminal data plane and
the on-demand probe depend on — ``pty.input``, ``pty.resize``, ``pty.pause``,
``pty.resume`` and ``pty.close`` travelling as stream-bound requests, ``stream.keepalive``
on every open stream, ``probe.run`` as a
one-shot request, the closed vocabulary carrying no generic close operation, the size
bound measured in UTF-8 bytes, and the ignore-unknown-envelope-keys policy shared with
the agent's decoder.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from app.agent_hub import protocol
from app.agent_hub.protocol import (
    CLOSE_AUTH_FAILED,
    CLOSE_HOST_RESTART,
    CLOSE_NORMAL,
    CLOSE_PROTOCOL_ERROR,
    CLOSE_SERVICE_RESTART,
    INBOUND_TYPES,
    MAX_FRAME_BYTES,
    OP_DOCKER_LIST,
    OP_PROBE_RUN,
    OP_PTY_CLOSE,
    OP_PTY_INPUT,
    OP_PTY_OPEN,
    OP_PTY_PAUSE,
    OP_PTY_RESIZE,
    OP_PTY_RESUME,
    OP_STREAM_KEEPALIVE,
    OUTBOUND_TYPES,
    PONG_TIMEOUT,
    REQUEST_OPS,
    SEQ_TRACKER_MAX_STREAMS,
    SERVER_PING_INTERVAL,
    STREAM_CONTROL_OPS,
    STREAM_KEEPALIVE_INTERVAL,
    STREAM_OPS,
    SUPPORTED_OPS,
    ConnectionLike,
    Frame,
    FrameType,
    SeqTracker,
    StreamRouter,
    config_sync_frame,
    parse_frame_type,
    pong_frame,
    request_frame,
    stream_control_frame,
    stream_open_frame,
)
from app.schemas.common import AppError, ErrorCode

# The operations the two halves of the wire contract share. The agent's
# frames_test.go lists the same names, so renaming one breaks both suites.
EXPECTED_SUPPORTED_OPS = frozenset(
    {
        "docker.list",
        "docker.inspect",
        "docker.logs",
        "docker.start",
        "docker.stop",
        "docker.restart",
        "docker.pull",
        "pty.open",
        "pty.input",
        "pty.resize",
        "pty.pause",
        "pty.resume",
        "pty.close",
        "stream.keepalive",
        "deploy.run",
        "deploy.rollback",
        "logs.read",
        "probe.run",
    }
)

STREAM_ID = "01JQ8Z3M6T9V2B4N7R1C5X8D0F"

# A frame content no rejection message may ever carry: every decode fault names the
# field at fault and never the value it holds.
SENTINEL = "frame-contents-must-never-be-echoed"


@pytest.mark.parametrize(
    ("op", "payload", "expected_payload"),
    [
        pytest.param(OP_PTY_INPUT, {"data": "ls\n"}, {"data": "ls\n"}, id="pty.input"),
        pytest.param(
            OP_PTY_RESIZE, {"cols": 120, "rows": 40}, {"cols": 120, "rows": 40}, id="pty.resize"
        ),
        pytest.param(OP_PTY_PAUSE, None, {}, id="pty.pause"),
        pytest.param(OP_PTY_RESUME, None, {}, id="pty.resume"),
        pytest.param(OP_PTY_CLOSE, None, {}, id="pty.close"),
        pytest.param(OP_STREAM_KEEPALIVE, None, {}, id="stream.keepalive"),
    ],
)
def test_stream_control_frame_builds_a_request_bound_to_the_open_stream(
    op: str, payload: dict[str, object] | None, expected_payload: dict[str, object]
) -> None:
    frame = stream_control_frame(op, STREAM_ID, payload)

    assert frame.type is FrameType.REQUEST
    assert frame.stream_id == STREAM_ID
    assert frame.id is not None
    assert frame.id != ""
    assert frame.payload == {"op": op, **expected_payload}

    wire = json.loads(frame.encode())
    assert set(wire) == {"type", "id", "stream_id", "payload"}
    assert wire["type"] == "request"
    assert wire["id"] == frame.id
    assert wire["stream_id"] == STREAM_ID
    assert wire["payload"] == {"op": op, **expected_payload}


def test_stream_control_frame_honours_a_supplied_request_id() -> None:
    frame = stream_control_frame(OP_PTY_CLOSE, STREAM_ID, request_id="req-1")

    assert frame.id == "req-1"


@pytest.mark.parametrize("op", sorted(STREAM_CONTROL_OPS))
def test_request_frame_refuses_the_stream_control_ops(op: str) -> None:
    with pytest.raises(AppError) as excinfo:
        request_frame(op, {"data": "ls\n"})

    assert excinfo.value.code is ErrorCode.agent_error
    assert op in excinfo.value.message


@pytest.mark.parametrize("op", sorted(STREAM_CONTROL_OPS))
def test_stream_open_frame_refuses_the_stream_control_ops(op: str) -> None:
    with pytest.raises(AppError) as excinfo:
        stream_open_frame(op, {"data": "ls\n"})

    assert excinfo.value.code is ErrorCode.agent_error
    assert op in excinfo.value.message


def test_pty_open_stays_the_only_terminal_stream_opener() -> None:
    frame = stream_open_frame(OP_PTY_OPEN)

    assert frame.type is FrameType.STREAM_OPEN
    assert frame.stream_id is not None
    assert frame.stream_id != ""
    assert frame.payload == {"op": "pty.open"}


@pytest.mark.parametrize(
    "op", [OP_PTY_OPEN, OP_DOCKER_LIST, OP_PROBE_RUN, "pty.exec"], ids=lambda op: op
)
def test_stream_control_frame_refuses_an_op_outside_its_class(op: str) -> None:
    with pytest.raises(AppError) as excinfo:
        stream_control_frame(op, STREAM_ID)

    assert excinfo.value.code is ErrorCode.agent_error
    assert "unsupported operation" in excinfo.value.message


@pytest.mark.parametrize(
    "stream_id", ["", None, 17, b"bytes"], ids=["empty", "none", "int", "bytes"]
)
def test_stream_control_frame_refuses_a_missing_stream_id(stream_id: object) -> None:
    with pytest.raises(AppError) as excinfo:
        stream_control_frame(OP_PTY_INPUT, stream_id)  # type: ignore[arg-type]

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == "stream id must be a non-empty string"


def test_stream_control_frame_refuses_a_payload_that_carries_an_op_key() -> None:
    with pytest.raises(AppError) as excinfo:
        stream_control_frame(OP_PTY_INPUT, STREAM_ID, {"op": OP_PTY_INPUT})

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == "payload must not carry an op key"


def test_stream_keepalive_interval_leaves_room_for_two_lost_keepalives() -> None:
    """The heartbeat paces well inside the agent's 30-second orphan reaper (plan 0.4.5).

    Two keepalives may be lost and the stream still stays alive, while a control plane
    that has restarted and stopped sending them lets the reaper end the stream inside its
    30 seconds.
    """
    assert OP_STREAM_KEEPALIVE == "stream.keepalive"
    assert OP_STREAM_KEEPALIVE in SUPPORTED_OPS
    assert OP_STREAM_KEEPALIVE in STREAM_CONTROL_OPS
    assert STREAM_KEEPALIVE_INTERVAL == 10.0
    assert STREAM_KEEPALIVE_INTERVAL * 2 < 30.0
    assert STREAM_KEEPALIVE_INTERVAL < 30.0


def test_probe_run_builds_a_one_shot_request() -> None:
    frame = request_frame(OP_PROBE_RUN, {"service_id": "svc-1"})

    assert OP_PROBE_RUN == "probe.run"
    assert OP_PROBE_RUN in SUPPORTED_OPS
    assert OP_PROBE_RUN in REQUEST_OPS
    assert frame.type is FrameType.REQUEST
    assert frame.id is not None
    assert frame.id != ""
    assert frame.payload == {"op": "probe.run", "service_id": "svc-1"}


def test_supported_ops_is_the_closed_vocabulary_in_three_disjoint_classes() -> None:
    assert len(SUPPORTED_OPS) == len(EXPECTED_SUPPORTED_OPS)
    assert SUPPORTED_OPS == EXPECTED_SUPPORTED_OPS
    assert SUPPORTED_OPS == STREAM_OPS | REQUEST_OPS | STREAM_CONTROL_OPS
    assert STREAM_OPS.isdisjoint(REQUEST_OPS)
    assert STREAM_OPS.isdisjoint(STREAM_CONTROL_OPS)
    assert REQUEST_OPS.isdisjoint(STREAM_CONTROL_OPS)


def test_the_vocabulary_carries_no_generic_close_operation() -> None:
    """Plan 0.4.3 enumerates the host action surface; ``stream.close`` is not on it.

    A terminal closes with ``pty.close`` and any other stream ends at the agent's
    30-second orphan reaper once its keepalives stop, so neither the allowlist nor the
    stream-control builder accepts a generic close.
    """
    assert "stream.close" not in SUPPORTED_OPS
    assert "stream.close" not in STREAM_CONTROL_OPS
    with pytest.raises(AppError) as excinfo:
        stream_control_frame("stream.close", STREAM_ID)

    assert excinfo.value.code is ErrorCode.agent_error
    assert "unsupported operation" in excinfo.value.message


def test_every_op_constant_in_the_module_is_a_supported_op() -> None:
    constants = {name: value for name, value in vars(protocol).items() if name.startswith("OP_")}

    assert len(constants) == len(SUPPORTED_OPS)
    assert frozenset(constants.values()) == SUPPORTED_OPS


def _valid_frame_of_bytes(size: int) -> str:
    """Build a valid JSON frame whose UTF-8 encoding is exactly ``size`` bytes."""
    prefix = '{"type":"response","payload":{"data":"'
    suffix = '"}}'
    pad = size - len(prefix.encode("utf-8")) - len(suffix.encode("utf-8"))
    return prefix + "a" * pad + suffix


def test_decode_rejects_a_multibyte_text_frame_whose_bytes_exceed_the_bound() -> None:
    raw = '{"type":"response","payload":{"data":"' + "é" * 200_000 + '"}}'
    assert len(raw) < MAX_FRAME_BYTES < len(raw.encode("utf-8"))

    for attempt in (raw, raw.encode("utf-8")):
        with pytest.raises(AppError) as excinfo:
            Frame.decode(attempt)

        assert excinfo.value.code is ErrorCode.agent_error
        assert str(MAX_FRAME_BYTES) in excinfo.value.message
        assert "bytes" in excinfo.value.message


def test_decode_accepts_a_frame_of_exactly_the_bound_and_refuses_one_byte_more() -> None:
    at_bound = _valid_frame_of_bytes(MAX_FRAME_BYTES)
    assert len(at_bound.encode("utf-8")) == MAX_FRAME_BYTES
    empty_frame_bytes = len('{"type":"response","payload":{"data":""}}')

    for raw in (at_bound, at_bound.encode("utf-8")):
        frame = Frame.decode(raw)
        assert frame.type is FrameType.RESPONSE
        assert len(frame.payload["data"]) == MAX_FRAME_BYTES - empty_frame_bytes

    over_bound = _valid_frame_of_bytes(MAX_FRAME_BYTES + 1)
    for raw in (over_bound, over_bound.encode("utf-8")):
        with pytest.raises(AppError) as excinfo:
            Frame.decode(raw)

        assert excinfo.value.code is ErrorCode.agent_error
        assert str(MAX_FRAME_BYTES) in excinfo.value.message


def test_decode_ignores_an_unknown_envelope_key_and_does_not_carry_it() -> None:
    frame = Frame.decode('{"type":"hello","new_field":{"nested":1},"payload":{}}')

    assert frame.type is FrameType.HELLO
    assert frame.payload == {}
    assert "new_field" not in frame.to_dict()
    assert "new_field" not in json.loads(frame.encode())


def test_decode_keeps_seq_zero_distinct_from_an_absent_seq() -> None:
    with_zero = Frame.decode('{"type":"stream.data","stream_id":"s-1","seq":0,"payload":{}}')
    without_seq = Frame.decode('{"type":"response","payload":{}}')

    assert with_zero.seq == 0
    assert without_seq.seq is None


@pytest.mark.parametrize(
    ("error_value", "expected"),
    [
        pytest.param({"code": "x", "message": "y"}, "x", id="earlier-agent-object"),
        pytest.param("x", "x", id="code-string"),
    ],
)
def test_decode_normalises_the_error_field_to_its_code(error_value: object, expected: str) -> None:
    raw = json.dumps({"type": "stream.error", "error": error_value, "payload": {}})

    assert Frame.decode(raw).error == expected


@pytest.mark.parametrize(
    "value",
    [
        *[pytest.param(member, id=f"member-{member.name}") for member in FrameType],
        *[pytest.param(member.value, id=f"wire-{member.name}") for member in FrameType],
    ],
)
def test_parse_frame_type_accepts_a_member_and_each_wire_spelling(value: FrameType | str) -> None:
    assert parse_frame_type(value) is FrameType(value)


@pytest.mark.parametrize(
    ("value", "described"),
    [
        pytest.param("hello!", "hello!", id="unknown-string"),
        pytest.param("HELLO", "HELLO", id="wrong-case"),
        pytest.param("", "", id="empty-string"),
        pytest.param(None, "NoneType", id="none"),
        pytest.param(7, "int", id="int"),
        pytest.param(b"hello", "bytes", id="bytes"),
        pytest.param("x" * 64, "x" * 32, id="long-string-truncated"),
    ],
)
def test_parse_frame_type_rejects_anything_else_naming_it_truncated(
    value: object, described: str
) -> None:
    with pytest.raises(AppError) as excinfo:
        parse_frame_type(value)

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == f"unknown frame type: {described}"
    assert '"' not in excinfo.value.message
    assert "'" not in excinfo.value.message


@pytest.mark.parametrize(
    ("echo_id", "expected_wire"),
    [
        pytest.param("ping-7", {"type": "pong", "id": "ping-7", "payload": {}}, id="with-id"),
        pytest.param(None, {"type": "pong", "payload": {}}, id="without-id"),
    ],
)
def test_pong_frame_echoes_a_ping_id_or_leaves_it_out(
    echo_id: str | None, expected_wire: dict[str, object]
) -> None:
    frame = pong_frame(echo_id)

    assert frame.type is FrameType.PONG
    assert frame.id == echo_id
    assert frame.stream_id is None
    assert frame.seq is None
    assert frame.error is None
    assert frame.payload == {}
    assert frame.to_dict() == expected_wire
    assert json.loads(frame.encode()) == expected_wire
    assert frame.encode() == json.dumps(expected_wire, separators=(",", ":"))


def test_to_dict_leaves_every_unset_field_out_and_keeps_every_set_one() -> None:
    assert Frame(type=FrameType.PING).to_dict() == {"type": "ping", "payload": {}}
    explicit_none = Frame(
        type=FrameType.PING, id=None, stream_id=None, seq=None, payload={}, error=None
    )
    assert explicit_none.to_dict() == {"type": "ping", "payload": {}}

    full = Frame(
        type=FrameType.STREAM_DATA,
        id="frame-1",
        stream_id=STREAM_ID,
        seq=0,
        payload={"data": "ls\n"},
        error="agent_error",
    )
    assert full.to_dict() == {
        "type": "stream.data",
        "id": "frame-1",
        "stream_id": STREAM_ID,
        "seq": 0,
        "payload": {"data": "ls\n"},
        "error": "agent_error",
    }


def test_to_dict_copies_the_payload_so_the_caller_cannot_change_the_frame() -> None:
    frame = Frame(type=FrameType.STREAM_DATA, stream_id=STREAM_ID, payload={"data": "ls\n"})

    wire = frame.to_dict()
    wire["payload"]["data"] = "injected"
    wire["extra"] = True

    assert frame.payload == {"data": "ls\n"}
    assert frame.to_dict() == {
        "type": "stream.data",
        "stream_id": STREAM_ID,
        "payload": {"data": "ls\n"},
    }


def test_encode_writes_compact_json_and_keeps_non_ascii_keystrokes_unescaped() -> None:
    frame = Frame(
        type=FrameType.STREAM_DATA,
        stream_id=STREAM_ID,
        seq=1,
        payload={"data": "café ✓ 日本語\n"},
    )

    encoded = frame.encode()

    assert encoded == (
        '{"type":"stream.data","stream_id":"' + STREAM_ID + '","seq":1,'
        '"payload":{"data":"café ✓ 日本語\\n"}}'
    )
    assert "\\u" not in encoded
    assert '": ' not in encoded
    assert ', "' not in encoded
    assert json.loads(encoded) == frame.to_dict()


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param(7, id="int"),
        pytest.param(None, id="none"),
        pytest.param(['{"type":"hello"}'], id="list"),
        pytest.param({"type": "hello"}, id="mapping"),
    ],
)
def test_decode_rejects_input_that_is_neither_str_nor_bytes(raw: object) -> None:
    with pytest.raises(AppError) as excinfo:
        Frame.decode(raw)  # type: ignore[arg-type]

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == "frame must be str or bytes"


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param(b"\xff\xfe", id="invalid-start-byte"),
        pytest.param(b'{"type":"hello","payload":{"data":"\xc3\x28"}}', id="invalid-continuation"),
        pytest.param(b'{"type":"hello","payload":{"data":"\xed\xa0\x80"}}', id="encoded-surrogate"),
    ],
)
def test_decode_rejects_bytes_that_are_not_valid_utf8(raw: bytes) -> None:
    with pytest.raises(AppError) as excinfo:
        Frame.decode(raw)

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == "frame bytes are not valid UTF-8"


def test_decode_rejects_text_that_cannot_be_encoded_as_utf8() -> None:
    raw = '{"type":"hello","payload":{"data":"\ud800"}}'

    with pytest.raises(AppError) as excinfo:
        Frame.decode(raw)

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == "frame text is not valid UTF-8"


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param("{", id="truncated-object"),
        pytest.param("", id="empty-text"),
        pytest.param("{'type':'hello'}", id="single-quotes"),
        pytest.param('{"type":"hello","token":"' + SENTINEL + '"', id="truncated-with-sentinel"),
        pytest.param("token=" + SENTINEL, id="plain-text-with-sentinel"),
    ],
)
def test_decode_rejects_text_that_is_not_json(raw: str) -> None:
    with pytest.raises(AppError) as excinfo:
        Frame.decode(raw)

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == "frame is not valid JSON"
    assert SENTINEL not in excinfo.value.message


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param("[]", id="array"),
        pytest.param('"' + SENTINEL + '"', id="string"),
        pytest.param("7", id="number"),
        pytest.param("null", id="null"),
        pytest.param("true", id="bool"),
    ],
)
def test_decode_rejects_json_that_is_not_an_object(raw: str) -> None:
    with pytest.raises(AppError) as excinfo:
        Frame.decode(raw)

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == "frame JSON must be an object"
    assert SENTINEL not in excinfo.value.message


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param("{}", id="empty-object"),
        pytest.param('{"payload":{"data":"' + SENTINEL + '"}}', id="payload-only"),
        pytest.param('{"frame_type":"hello"}', id="misspelled-key"),
    ],
)
def test_decode_rejects_a_frame_without_a_type(raw: str) -> None:
    with pytest.raises(AppError) as excinfo:
        Frame.decode(raw)

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == "frame is missing the type field"
    assert SENTINEL not in excinfo.value.message


@pytest.mark.parametrize(
    ("raw", "described"),
    [
        pytest.param('{"type":"teleport"}', "teleport", id="unknown-string"),
        pytest.param('{"type":7}', "int", id="non-string"),
        pytest.param('{"type":""}', "", id="empty-string"),
    ],
)
def test_decode_rejects_a_frame_type_outside_the_vocabulary(raw: str, described: str) -> None:
    with pytest.raises(AppError) as excinfo:
        Frame.decode(raw)

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == f"unknown frame type: {described}"


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param('"' + SENTINEL + '"', id="string"),
        pytest.param("[]", id="array"),
        pytest.param("7", id="number"),
        pytest.param("null", id="null"),
        pytest.param("true", id="bool"),
    ],
)
def test_decode_rejects_a_payload_that_is_not_an_object(payload: str) -> None:
    with pytest.raises(AppError) as excinfo:
        Frame.decode('{"type":"hello","payload":' + payload + "}")

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == "frame payload must be an object"
    assert SENTINEL not in excinfo.value.message


@pytest.mark.parametrize(
    ("field", "value"),
    [
        pytest.param("id", 7, id="id-int"),
        pytest.param("id", True, id="id-bool"),
        pytest.param("id", ["frame-1"], id="id-array"),
        pytest.param("id", {"text": "frame-1"}, id="id-object"),
        pytest.param("stream_id", 7, id="stream-id-int"),
        pytest.param("stream_id", ["s-1"], id="stream-id-array"),
    ],
)
def test_decode_rejects_a_non_string_id_field(field: str, value: object) -> None:
    raw = json.dumps({"type": "response", field: value, "payload": {"data": SENTINEL}})

    with pytest.raises(AppError) as excinfo:
        Frame.decode(raw)

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == f"frame field {field} must be a string"
    assert SENTINEL not in excinfo.value.message


@pytest.mark.parametrize(
    "seq",
    [
        pytest.param(1.0, id="float"),
        pytest.param(1.5, id="fraction"),
        pytest.param("1", id="string"),
        pytest.param(True, id="bool-true"),
        pytest.param(False, id="bool-false"),
        pytest.param([1], id="array"),
        pytest.param({"n": 1}, id="object"),
    ],
)
def test_decode_rejects_a_non_integer_seq(seq: object) -> None:
    raw = json.dumps(
        {
            "type": "stream.data",
            "stream_id": STREAM_ID,
            "seq": seq,
            "payload": {"data": SENTINEL},
        }
    )

    with pytest.raises(AppError) as excinfo:
        Frame.decode(raw)

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == "frame field seq must be an integer"
    assert SENTINEL not in excinfo.value.message


@pytest.mark.parametrize(
    "error_value",
    [
        pytest.param({}, id="empty-object"),
        pytest.param({"code": ""}, id="empty-code"),
        pytest.param({"code": "   "}, id="blank-code"),
        pytest.param({"code": 7}, id="non-string-code"),
        pytest.param({"code": None, "message": SENTINEL}, id="null-code"),
        pytest.param({"message": SENTINEL}, id="message-only"),
    ],
)
def test_decode_rejects_an_error_object_without_a_usable_code(
    error_value: dict[str, object],
) -> None:
    raw = json.dumps({"type": "stream.error", "error": error_value, "payload": {"data": SENTINEL}})

    with pytest.raises(AppError) as excinfo:
        Frame.decode(raw)

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == "frame field error object must carry a code string"
    assert SENTINEL not in excinfo.value.message


@pytest.mark.parametrize(
    "error_value",
    [
        pytest.param(7, id="int"),
        pytest.param(True, id="bool"),
        pytest.param(1.5, id="float"),
        pytest.param(["stream.error"], id="array"),
    ],
)
def test_decode_rejects_an_error_that_is_neither_a_string_nor_an_object(
    error_value: object,
) -> None:
    raw = json.dumps({"type": "stream.error", "error": error_value, "payload": {"data": SENTINEL}})

    with pytest.raises(AppError) as excinfo:
        Frame.decode(raw)

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == "frame field error must be a string or an error object"
    assert SENTINEL not in excinfo.value.message


def test_decode_treats_explicit_nulls_as_unset_optional_fields() -> None:
    frame = Frame.decode(
        json.dumps(
            {
                "type": "hello",
                "id": None,
                "stream_id": None,
                "seq": None,
                "payload": {"data": SENTINEL},
                "error": None,
            }
        )
    )

    assert frame.type is FrameType.HELLO
    assert frame.id is None
    assert frame.stream_id is None
    assert frame.seq is None
    assert frame.error is None
    assert frame.payload == {"data": SENTINEL}
    assert Frame.decode('{"type":"hello"}').payload == {}


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param(["data"], id="array"),
        pytest.param("data", id="string"),
        pytest.param(7, id="int"),
        pytest.param(b"data", id="bytes"),
    ],
)
def test_request_frame_refuses_a_payload_that_is_not_a_mapping(payload: object) -> None:
    with pytest.raises(AppError) as excinfo:
        request_frame(OP_PROBE_RUN, payload)  # type: ignore[arg-type]

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == "payload must be a mapping"


@pytest.mark.parametrize("key", [1, 2.5, None, ("a",)], ids=["int", "float", "none", "tuple"])
def test_request_frame_refuses_a_payload_key_that_is_not_a_string(key: object) -> None:
    with pytest.raises(AppError) as excinfo:
        request_frame(OP_PROBE_RUN, {key: "value"})  # type: ignore[dict-item]

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == "payload keys must be strings"


def test_config_sync_frame_moves_the_config_mapping_into_the_payload_as_its_own_copy() -> None:
    config: dict[str, object] = {
        "log_sources": [{"id": "app", "path": "/var/log/app.log"}],
        "report_interval": "30s",
    }

    frame = config_sync_frame(config)

    assert frame.type is FrameType.CONFIG_SYNC
    assert frame.id is None
    assert frame.stream_id is None
    assert frame.seq is None
    assert frame.error is None
    assert frame.payload == config
    assert "config" not in frame.payload
    config["report_interval"] = "5s"
    assert frame.payload["report_interval"] == "30s"

    wire = json.loads(frame.encode())
    assert wire["type"] == "config.sync"
    assert wire["payload"] == {
        "log_sources": [{"id": "app", "path": "/var/log/app.log"}],
        "report_interval": "30s",
    }
    assert "config" not in wire["payload"]


@pytest.mark.parametrize(
    "config",
    [
        pytest.param(["log_sources"], id="array"),
        pytest.param("/etc/fleetview/agent.yaml", id="string"),
        pytest.param(7, id="int"),
        pytest.param(None, id="none"),
        pytest.param(b"config", id="bytes"),
    ],
)
def test_config_sync_frame_refuses_a_config_that_is_not_a_mapping(config: object) -> None:
    with pytest.raises(AppError) as excinfo:
        config_sync_frame(config)  # type: ignore[arg-type]

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == "config must be a mapping"


@pytest.mark.parametrize("key", [1, 2.5, None], ids=["int", "float", "none"])
def test_config_sync_frame_refuses_a_config_key_that_is_not_a_string(key: object) -> None:
    with pytest.raises(AppError) as excinfo:
        config_sync_frame({key: "value"})  # type: ignore[dict-item]

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == "config keys must be strings"


def test_seq_tracker_reports_no_gap_for_first_contiguous_duplicate_and_reordered_frames() -> None:
    tracker = SeqTracker()

    assert tracker.observe(STREAM_ID, 0) is None
    assert tracker.observe(STREAM_ID, 1) is None
    assert tracker.observe(STREAM_ID, 1) is None
    assert tracker.observe(STREAM_ID, 0) is None
    assert tracker.observe(STREAM_ID, 2) is None
    assert tracker.observe(STREAM_ID, 5) == 2
    assert tracker.last_seq(STREAM_ID) == 5


def test_seq_tracker_tracks_each_stream_independently() -> None:
    tracker = SeqTracker()
    other = "01JQ8Z3M6T9V2B4N7R1C5X8D0G"

    assert tracker.observe(STREAM_ID, 3) is None
    assert tracker.observe(other, 0) is None
    assert tracker.observe(other, 2) == 1
    assert tracker.observe(STREAM_ID, 4) is None
    assert tracker.last_seq(STREAM_ID) == 4
    assert tracker.last_seq(other) == 2


def test_seq_tracker_last_seq_is_none_for_an_unknown_stream() -> None:
    tracker = SeqTracker()

    assert tracker.last_seq(STREAM_ID) is None
    assert tracker.observe(STREAM_ID, 7) is None
    assert tracker.last_seq(STREAM_ID) == 7


def test_seq_tracker_evicts_the_least_recently_used_stream_past_the_bound() -> None:
    tracker = SeqTracker(max_streams=2)

    assert tracker.observe("stream-a", 1) is None
    assert tracker.observe("stream-b", 1) is None
    assert tracker.last_seq("stream-a") == 1
    assert tracker.observe("stream-c", 1) is None

    assert tracker.last_seq("stream-a") == 1
    assert tracker.last_seq("stream-c") == 1
    assert tracker.last_seq("stream-b") is None
    assert tracker.observe("stream-b", 0) is None
    assert tracker.last_seq("stream-b") == 0
    assert tracker.last_seq("stream-a") is None


def test_seq_tracker_observe_moves_a_tracked_stream_to_the_most_recently_used_end() -> None:
    tracker = SeqTracker(max_streams=2)

    assert tracker.observe("stream-a", 1) is None
    assert tracker.observe("stream-b", 1) is None
    assert tracker.observe("stream-a", 2) is None
    assert tracker.observe("stream-c", 1) is None

    assert tracker.last_seq("stream-a") == 2
    assert tracker.last_seq("stream-c") == 1
    assert tracker.last_seq("stream-b") is None


def test_seq_tracker_defaults_to_the_module_stream_bound() -> None:
    tracker = SeqTracker()

    for index in range(SEQ_TRACKER_MAX_STREAMS):
        assert tracker.observe(f"stream-{index}", 1) is None
    assert tracker.observe("one-too-many", 1) is None

    assert tracker.last_seq("stream-0") is None
    assert tracker.last_seq("stream-1") == 1


@pytest.mark.parametrize(
    "seq",
    [
        pytest.param(-1, id="negative"),
        pytest.param(True, id="bool-true"),
        pytest.param(False, id="bool-false"),
        pytest.param(1.0, id="float"),
        pytest.param("1", id="string"),
        pytest.param(None, id="none"),
    ],
)
def test_seq_tracker_observe_rejects_a_seq_that_is_not_a_non_negative_integer(
    seq: object,
) -> None:
    tracker = SeqTracker()

    with pytest.raises(AppError) as excinfo:
        tracker.observe(STREAM_ID, seq)  # type: ignore[arg-type]

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == "seq must be a non-negative integer"
    assert tracker.last_seq(STREAM_ID) is None


@pytest.mark.parametrize("max_streams", [0, -1, -128], ids=["zero", "minus-one", "minus-128"])
def test_seq_tracker_rejects_a_bound_below_one(max_streams: int) -> None:
    with pytest.raises(AppError) as excinfo:
        SeqTracker(max_streams=max_streams)

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == "max_streams must be at least 1"


def test_seq_tracker_drop_forgets_one_stream_and_ignores_an_unknown_one() -> None:
    tracker = SeqTracker()
    assert tracker.observe(STREAM_ID, 4) is None

    tracker.drop("never-seen")
    tracker.drop(STREAM_ID)

    assert tracker.last_seq(STREAM_ID) is None
    assert tracker.observe(STREAM_ID, 0) is None


def test_seq_tracker_clear_forgets_every_stream() -> None:
    tracker = SeqTracker()
    assert tracker.observe("stream-a", 2) is None
    assert tracker.observe("stream-b", 3) is None

    tracker.clear()

    assert tracker.last_seq("stream-a") is None
    assert tracker.last_seq("stream-b") is None


class _FakeConnection:
    """A connection stand-in carrying only what ``StreamRouter`` touches."""

    def __init__(self, host_id: str) -> None:
        self.host_id = host_id
        self.sent: list[Frame] = []

    async def send(self, frame: Frame) -> None:
        self.sent.append(frame)


async def test_stream_router_dispatch_awaits_the_handler_with_the_frame_and_connection() -> None:
    router = StreamRouter()
    connection = _FakeConnection(host_id="host-1")
    ping = Frame(type=FrameType.PING, id="ping-1")
    events: list[str] = []
    received: list[tuple[Frame, ConnectionLike]] = []

    async def handle_ping(frame: Frame, conn: ConnectionLike) -> None:
        received.append((frame, conn))
        await asyncio.sleep(0)
        await conn.send(pong_frame(frame.id))
        events.append("handler-returned")

    router.register(FrameType.PING, handle_ping)
    await router.dispatch(ping, connection)
    events.append("dispatch-returned")

    assert received == [(ping, connection)]
    assert events == ["handler-returned", "dispatch-returned"]
    assert connection.sent == [pong_frame("ping-1")]


async def test_stream_router_register_replaces_the_handler_for_that_frame_type() -> None:
    router = StreamRouter()
    connection = _FakeConnection(host_id="host-1")
    calls: list[str] = []

    async def old_handler(frame: Frame, conn: ConnectionLike) -> None:
        calls.append(f"old:{frame.type}")

    async def new_handler(frame: Frame, conn: ConnectionLike) -> None:
        calls.append(f"new:{frame.type}")

    router.register(FrameType.PING, old_handler)
    router.register(FrameType.PING, new_handler)
    router.register(FrameType.HELLO, old_handler)

    await router.dispatch(Frame(type=FrameType.PING, id="ping-1"), connection)
    await router.dispatch(Frame(type=FrameType.HELLO, id="hello-1"), connection)

    assert calls == ["new:ping", "old:hello"]


@pytest.mark.parametrize(
    "frame_type",
    [
        pytest.param(FrameType.REQUEST, id="request"),
        pytest.param(FrameType.CONFIG_SYNC, id="config.sync"),
        pytest.param(FrameType.STREAM_ERROR, id="stream.error"),
    ],
)
async def test_stream_router_dispatch_rejects_a_frame_type_with_no_handler(
    frame_type: FrameType,
) -> None:
    router = StreamRouter()

    with pytest.raises(AppError) as excinfo:
        await router.dispatch(Frame(type=frame_type), _FakeConnection(host_id="host-1"))

    assert excinfo.value.code is ErrorCode.agent_error
    assert excinfo.value.message == f"unhandled frame type: {frame_type}"


async def test_stream_router_dispatch_propagates_an_exception_from_the_handler() -> None:
    router = StreamRouter()
    failure = AppError(code=ErrorCode.agent_error, message="stream handler failed")

    async def failing_handler(frame: Frame, conn: ConnectionLike) -> None:
        raise failure

    router.register(FrameType.STREAM_ERROR, failing_handler)

    with pytest.raises(AppError) as excinfo:
        await router.dispatch(
            Frame(type=FrameType.STREAM_ERROR, stream_id=STREAM_ID, error="agent_error"),
            _FakeConnection(host_id="host-1"),
        )

    assert excinfo.value is failure


@pytest.mark.parametrize(
    ("constant", "expected"),
    [
        pytest.param(SERVER_PING_INTERVAL, 20.0, id="server-ping-interval"),
        pytest.param(PONG_TIMEOUT, 10.0, id="pong-timeout"),
        pytest.param(MAX_FRAME_BYTES, 262_144, id="max-frame-bytes"),
        pytest.param(SEQ_TRACKER_MAX_STREAMS, 128, id="seq-tracker-max-streams"),
    ],
)
def test_liveness_and_bound_constants_match_the_plan(constant: float, expected: float) -> None:
    assert constant == expected


@pytest.mark.parametrize(
    ("constant", "expected"),
    [
        pytest.param(CLOSE_NORMAL, 1000, id="normal"),
        pytest.param(CLOSE_HOST_RESTART, 1001, id="host-restart"),
        pytest.param(CLOSE_AUTH_FAILED, 1008, id="auth-failed"),
        pytest.param(CLOSE_PROTOCOL_ERROR, 1011, id="protocol-error"),
        pytest.param(CLOSE_SERVICE_RESTART, 1012, id="service-restart"),
    ],
)
def test_close_codes_match_the_plan(constant: int, expected: int) -> None:
    assert constant == expected


def test_frame_types_partition_into_the_six_inbound_and_five_outbound_members() -> None:
    expected_inbound = frozenset(
        {
            FrameType.HELLO,
            FrameType.PING,
            FrameType.RESPONSE,
            FrameType.STREAM_DATA,
            FrameType.STREAM_END,
            FrameType.STREAM_ERROR,
        }
    )
    expected_outbound = frozenset(
        {
            FrameType.REQUEST,
            FrameType.STREAM_OPEN,
            FrameType.STREAM_ACK,
            FrameType.CONFIG_SYNC,
            FrameType.PONG,
        }
    )
    all_members = frozenset(FrameType)

    assert len(FrameType) == 11
    assert len(INBOUND_TYPES) == 6
    assert len(OUTBOUND_TYPES) == 5
    assert INBOUND_TYPES.isdisjoint(OUTBOUND_TYPES)
    assert all_members == INBOUND_TYPES | OUTBOUND_TYPES
    assert expected_inbound == INBOUND_TYPES
    assert expected_outbound == OUTBOUND_TYPES
    assert {member.value for member in FrameType} == {
        "hello",
        "ping",
        "response",
        "stream.data",
        "stream.end",
        "stream.error",
        "request",
        "stream.open",
        "stream.ack",
        "config.sync",
        "pong",
    }


def _isort_order(name: str) -> tuple[int, str]:
    """Order an export the way the repository's isort ``order-by-type`` rule does.

    ``__all__`` lists the module's constants, then its classes, then its functions,
    each block sorted; plain ``sorted()`` puts every capitalised name first instead.
    """
    if name.isupper():
        return (0, name)
    if name[:1].isupper():
        return (1, name)
    return (2, name)


def test_module_all_is_sorted_duplicate_free_and_names_only_defined_attributes() -> None:
    exported = protocol.__all__
    defined = vars(protocol)

    assert exported == sorted(exported, key=_isort_order)
    assert len(exported) == len(set(exported))
    assert [name for name in exported if name not in defined] == []
    for name in exported:
        assert getattr(protocol, name) is defined[name]
