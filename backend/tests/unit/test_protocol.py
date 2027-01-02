"""Unit tests for the agent control-channel wire contract in ``app.agent_hub.protocol``.

The module under test is the envelope every message on ``/api/v1/agent/channel`` travels
in (plan 0.4.5, 0.7.3): one compact JSON object with the six keys ``id``, ``type``,
``stream_id``, ``seq``, ``payload`` and ``error``, a closed vocabulary of eleven frame
types split by direction, the five builders every outbound message is made by, the
per-stream sequence tracker that reports dropped frames without inventing replacements,
the dispatch table from an inbound type to its handler, and the heartbeat and close-code
constants the registry closes the connection with.

Nothing here opens a socket, a connection or a transaction: frames are encoded, decoded,
built, observed and dispatched in memory, and the one collaborator a handler receives is
a recorder standing in for ``registry.AgentConnection``. Every assertion is deterministic
— no clock, no sleep, no randomness — and every rejection asserts the ``agent_error``
code rather than a bare exception.
"""

from __future__ import annotations

import json
import re
from typing import Any

import pytest

from app.agent_hub.protocol import (
    CLOSE_AUTH_FAILED,
    CLOSE_HOST_RESTART,
    CLOSE_NORMAL,
    CLOSE_PROTOCOL_ERROR,
    CLOSE_SERVICE_RESTART,
    INBOUND_TYPES,
    MAX_FRAME_BYTES,
    OP_DOCKER_LIST,
    OP_DOCKER_LOGS,
    OP_DOCKER_START,
    OP_PTY_INPUT,
    OP_PTY_OPEN,
    OUTBOUND_TYPES,
    PONG_TIMEOUT,
    SEQ_TRACKER_MAX_STREAMS,
    SERVER_PING_INTERVAL,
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

# Identities the frames name. None of them is a credential: the request id is a literal
# chosen to read as a test value, and the ULIDs are opaque routing keys.
HOST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7F"
STREAM_ID = "01JQ8Z3M6T9V2B4N7R1C5X8D0F"
CONTAINER_ID = "9c4f0d2a7b1e4f6a8c0d2e4f6a8b0c2d"
REQUEST_ID = "test-request-id-not-a-real-id"
PING_ID = "test-ping-id-not-a-real-id"

# The canonical ULID spelling: 26 uppercase Crockford base32 characters, the alphabet of
# ``app.schemas.common.ULID``, which omits I, L, O and U.
ULID_PATTERN = re.compile(r"^[0-9A-HJKMNP-TV-Z]{26}$")

# A frame content no rejection message may ever carry: every decode fault names the
# field at fault and never the value it holds.
SENTINEL = "frame-contents-must-never-be-echoed"

ALL_FRAME_TYPES = INBOUND_TYPES | OUTBOUND_TYPES

# The eleven members of the plan's two frame lists (plan 0.7.3), spelled out so a member
# added to the enum without a plan change, or moved between the directions, fails here.
EXPECTED_INBOUND = frozenset(
    {"hello", "ping", "response", "stream.data", "stream.end", "stream.error"}
)
EXPECTED_OUTBOUND = frozenset({"request", "stream.open", "stream.ack", "config.sync", "pong"})

# A payload of every shape the envelope carries: nested objects, lists, a float, a
# boolean, a null, a non-ASCII character and text holding quotes and a newline.
NESTED_PAYLOAD: dict[str, Any] = {
    "container_id": CONTAINER_ID,
    "labels": {"tier": "web", "region": "eu-west-1"},
    "ports": [80, 443],
    "checks": [{"name": "http", "status": "ok", "latency_ms": 4}],
    "note": 'café — "quoted"\nsecond line',
    "enabled": True,
    "ratio": 0.5,
    "detail": None,
}


# ---------------------------------------------------------------------------------------
# Task 1 — the envelope round-trips, and unset fields stay off the wire
# ---------------------------------------------------------------------------------------


@pytest.mark.parametrize("frame_type", sorted(ALL_FRAME_TYPES), ids=str)
def test_every_frame_type_round_trips_through_encode_and_decode(frame_type: FrameType) -> None:
    """All six envelope fields survive encoding and decoding for every frame type."""
    frame = Frame(
        type=frame_type,
        id=REQUEST_ID,
        stream_id=STREAM_ID,
        seq=7,
        payload=dict(NESTED_PAYLOAD),
        error="stream_closed",
    )
    text = frame.encode()

    assert json.loads(text) == {
        "type": str(frame_type),
        "id": REQUEST_ID,
        "stream_id": STREAM_ID,
        "seq": 7,
        "payload": NESTED_PAYLOAD,
        "error": "stream_closed",
    }
    assert Frame.decode(text) == frame


def test_a_frame_with_every_optional_field_unset_encodes_to_the_smallest_documented_object() -> (
    None
):
    """``type`` and ``payload`` are the only keys a bare frame carries: no nulls."""
    text = Frame(type=FrameType.HELLO).encode()

    assert text == '{"type":"hello","payload":{}}'
    assert set(json.loads(text)) == {"type", "payload"}


def test_encode_leaves_out_only_the_fields_that_are_unset() -> None:
    """A set field is kept — ``seq`` of zero included — and an unset one is absent."""
    text = Frame(type=FrameType.STREAM_ACK, seq=0).encode()

    assert json.loads(text) == {"type": "stream.ack", "seq": 0, "payload": {}}
    assert '"id"' not in text
    assert '"stream_id"' not in text
    assert '"error"' not in text


def test_a_frame_with_an_empty_payload_decodes_to_an_empty_object_not_none() -> None:
    decoded = Frame.decode(Frame(type=FrameType.PONG, id="abc").encode())

    assert decoded.payload == {}
    assert isinstance(decoded.payload, dict)
    assert decoded.type is FrameType.PONG
    assert decoded.id == "abc"


def test_non_ascii_and_escaped_text_round_trips_unchanged() -> None:
    """Terminal keystrokes travel as the characters typed, not as escapes."""
    payload = {"data": 'echo "héllo ✓"\nsecond line\ttab'}
    frame = Frame(type=FrameType.STREAM_DATA, stream_id=STREAM_ID, seq=1, payload=payload)
    text = frame.encode()

    assert "héllo ✓" in text
    assert Frame.decode(text) == frame


# ---------------------------------------------------------------------------------------
# Task 2 — malformed input is a protocol fault, reported as ``agent_error``
# ---------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param("{", id="truncated-json"),
        pytest.param("not json", id="bare-text"),
        pytest.param("", id="empty-text"),
        pytest.param(b"\x00\x01", id="control-bytes"),
        pytest.param(b"\xff\xfe", id="invalid-utf-8-bytes"),
        pytest.param("\ud800", id="unpaired-surrogate"),
    ],
)
def test_input_that_is_not_a_json_frame_is_rejected_as_agent_error(raw: str | bytes) -> None:
    with pytest.raises(AppError) as raised:
        Frame.decode(raw)

    assert raised.value.code is ErrorCode.agent_error


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param("[]", id="empty-list"),
        pytest.param("[1, 2]", id="list"),
        pytest.param('"hello"', id="string"),
        pytest.param("42", id="number"),
        pytest.param("null", id="null"),
        pytest.param("true", id="boolean"),
    ],
)
def test_json_that_is_not_an_object_is_rejected_as_agent_error(raw: str) -> None:
    with pytest.raises(AppError) as raised:
        Frame.decode(raw)

    assert raised.value.code is ErrorCode.agent_error
    assert "object" in raised.value.message


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param('{"type":"docker.exec"}', id="op-is-not-a-frame-type"),
        pytest.param('{"type":"PING"}', id="wrong-case"),
        pytest.param('{"type":""}', id="empty-type"),
        pytest.param('{"type":42}', id="numeric-type"),
        pytest.param('{"type":null}', id="null-type"),
        pytest.param('{"payload":{}}', id="missing-type"),
    ],
)
def test_a_frame_type_outside_the_vocabulary_is_rejected_as_agent_error(raw: str) -> None:
    with pytest.raises(AppError) as raised:
        Frame.decode(raw)

    assert raised.value.code is ErrorCode.agent_error
    assert "type" in raised.value.message


def test_an_unknown_frame_type_names_the_rejected_type_and_never_the_payload() -> None:
    raw = json.dumps({"type": "docker.exec", "payload": {"secret": SENTINEL}})

    with pytest.raises(AppError) as raised:
        Frame.decode(raw)

    assert raised.value.code is ErrorCode.agent_error
    assert raised.value.message.startswith("unknown frame type: ")
    assert "docker.exec" in raised.value.message
    assert SENTINEL not in raised.value.message


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param("[]", id="empty-list"),
        pytest.param('["payment-gateway"]', id="list-of-strings"),
        pytest.param('"text"', id="string"),
        pytest.param("7", id="number"),
        pytest.param("null", id="null"),
    ],
)
def test_a_payload_that_is_not_an_object_is_rejected_as_agent_error(payload: str) -> None:
    with pytest.raises(AppError) as raised:
        Frame.decode(f'{{"type":"hello","payload":{payload}}}')

    assert raised.value.code is ErrorCode.agent_error
    assert "payload" in raised.value.message


def test_a_rejected_payload_is_named_by_field_and_never_echoed() -> None:
    raw = json.dumps({"type": "hello", "payload": [SENTINEL]})

    with pytest.raises(AppError) as raised:
        Frame.decode(raw)

    assert raised.value.code is ErrorCode.agent_error
    assert SENTINEL not in raised.value.message


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param(None, id="none"),
        pytest.param(42, id="integer"),
        pytest.param({"type": "hello"}, id="mapping"),
        pytest.param(bytearray(b"{}"), id="bytearray"),
    ],
)
def test_input_that_is_neither_text_nor_bytes_is_rejected_as_agent_error(raw: object) -> None:
    with pytest.raises(AppError) as raised:
        Frame.decode(raw)  # type: ignore[arg-type]

    assert raised.value.code is ErrorCode.agent_error
    assert "str or bytes" in raised.value.message


def test_a_frame_past_the_size_bound_is_rejected_before_it_is_parsed() -> None:
    """The bound is the plan's 256 KB per-stream buffer, checked on the raw length."""
    raw = '{"type":"hello","payload":{"blob":"' + "x" * MAX_FRAME_BYTES + '"}}'

    with pytest.raises(AppError) as raised:
        Frame.decode(raw)

    assert raised.value.code is ErrorCode.agent_error
    assert str(MAX_FRAME_BYTES) in raised.value.message


@pytest.mark.parametrize("field", ["id", "stream_id"])
@pytest.mark.parametrize("value", [7, True, ["a"], {"a": 1}])
def test_a_text_field_that_is_not_text_is_rejected_as_agent_error(
    field: str, value: object
) -> None:
    raw = json.dumps({"type": "hello", field: value})

    with pytest.raises(AppError) as raised:
        Frame.decode(raw)

    assert raised.value.code is ErrorCode.agent_error
    assert field in raised.value.message


@pytest.mark.parametrize(
    "seq",
    [
        pytest.param(True, id="true"),
        pytest.param(False, id="false"),
        pytest.param(2.5, id="float"),
        pytest.param("2", id="string"),
        pytest.param([2], id="list"),
    ],
)
def test_a_seq_that_is_not_an_integer_is_rejected_as_agent_error(seq: object) -> None:
    """A JSON ``true`` is not sequence number one: bool is refused before int."""
    raw = json.dumps({"type": "stream.data", "seq": seq})

    with pytest.raises(AppError) as raised:
        Frame.decode(raw)

    assert raised.value.code is ErrorCode.agent_error
    assert "seq" in raised.value.message


def test_an_error_object_normalises_to_its_code() -> None:
    raw = json.dumps(
        {"type": "stream.error", "error": {"code": "stream_closed", "message": SENTINEL}}
    )

    decoded = Frame.decode(raw)

    assert decoded.error == "stream_closed"
    assert SENTINEL not in decoded.encode()


@pytest.mark.parametrize(
    "error_value",
    [
        pytest.param({"message": "no code at all"}, id="object-without-a-code"),
        pytest.param({"code": "   "}, id="blank-code"),
        pytest.param({"code": 7}, id="non-text-code"),
    ],
)
def test_an_error_object_without_a_usable_code_is_rejected_as_agent_error(
    error_value: dict[str, object],
) -> None:
    raw = json.dumps({"type": "stream.error", "error": error_value})

    with pytest.raises(AppError) as raised:
        Frame.decode(raw)

    assert raised.value.code is ErrorCode.agent_error
    assert "error" in raised.value.message


@pytest.mark.parametrize("error_value", [7, True, ["stream_closed"]])
def test_an_error_that_is_neither_text_nor_an_object_is_rejected_as_agent_error(
    error_value: object,
) -> None:
    raw = json.dumps({"type": "stream.error", "error": error_value})

    with pytest.raises(AppError) as raised:
        Frame.decode(raw)

    assert raised.value.code is ErrorCode.agent_error
    assert "error" in raised.value.message


def test_the_frame_vocabulary_is_exactly_the_plans_eleven_types_in_two_directions() -> None:
    assert {str(frame_type) for frame_type in INBOUND_TYPES} == EXPECTED_INBOUND
    assert {str(frame_type) for frame_type in OUTBOUND_TYPES} == EXPECTED_OUTBOUND
    assert INBOUND_TYPES.isdisjoint(OUTBOUND_TYPES)
    assert frozenset(FrameType) == INBOUND_TYPES | OUTBOUND_TYPES
    assert len(ALL_FRAME_TYPES) == 11


@pytest.mark.parametrize("frame_type", sorted(ALL_FRAME_TYPES), ids=str)
def test_parse_frame_type_accepts_a_decoded_member_as_well_as_its_wire_spelling(
    frame_type: FrameType,
) -> None:
    assert parse_frame_type(frame_type) is frame_type
    assert parse_frame_type(str(frame_type)) is frame_type


# ---------------------------------------------------------------------------------------
# Task 3 — the builders are the only way a message enters the channel
# ---------------------------------------------------------------------------------------


def test_request_frame_builds_a_request_with_a_minted_id_and_no_stream() -> None:
    frame = request_frame(OP_DOCKER_START, {"container_id": CONTAINER_ID})

    assert frame.type is FrameType.REQUEST
    assert frame.id is not None
    assert frame.id != ""
    assert frame.stream_id is None
    assert frame.seq is None
    assert frame.error is None
    assert frame.payload == {"op": "docker.start", "container_id": CONTAINER_ID}


def test_request_frame_builds_a_payload_less_request_with_only_its_op() -> None:
    frame = request_frame(OP_DOCKER_LIST)

    assert frame.type is FrameType.REQUEST
    assert frame.payload == {"op": "docker.list"}


def test_the_minted_request_id_is_a_ulid_and_two_in_a_row_sort_in_creation_order() -> None:
    """The builders are the only unit-level consumer of the ULID generator."""
    first = request_frame(OP_DOCKER_START, {"container_id": CONTAINER_ID}).id
    second = request_frame(OP_DOCKER_START, {"container_id": CONTAINER_ID}).id

    assert first is not None and second is not None
    assert ULID_PATTERN.match(first)
    assert ULID_PATTERN.match(second)
    assert first != second
    assert first < second


def test_request_frame_honours_a_supplied_request_id() -> None:
    frame = request_frame(OP_DOCKER_START, {"container_id": CONTAINER_ID}, request_id="fixed-id")

    assert frame.id == "fixed-id"


def test_stream_open_frame_mints_a_fresh_stream_id_for_every_stream_opened() -> None:
    """A stream id is the routing key for one stream's whole life and is never reused."""
    first = stream_open_frame(OP_DOCKER_LOGS, {"container_id": CONTAINER_ID})
    second = stream_open_frame(OP_DOCKER_LOGS, {"container_id": CONTAINER_ID})

    assert first.type is FrameType.STREAM_OPEN
    assert first.id is None
    assert first.stream_id is not None
    assert ULID_PATTERN.match(first.stream_id)
    assert second.stream_id is not None
    assert second.stream_id != first.stream_id
    assert first.payload == {"op": "docker.logs", "container_id": CONTAINER_ID}


def test_stream_open_frame_honours_a_supplied_stream_id() -> None:
    frame = stream_open_frame(OP_DOCKER_LOGS, {"container_id": CONTAINER_ID}, stream_id=STREAM_ID)

    assert frame.stream_id == STREAM_ID


def test_stream_control_frame_binds_keystrokes_to_the_stream_that_is_already_open() -> None:
    frame = stream_control_frame(OP_PTY_INPUT, STREAM_ID, {"data": "ls\n"})

    assert frame.type is FrameType.REQUEST
    assert frame.stream_id == STREAM_ID
    assert frame.id is not None
    assert frame.payload == {"op": "pty.input", "data": "ls\n"}


@pytest.mark.parametrize("stream_id", [81, "", None])
def test_stream_control_frame_refuses_a_stream_id_that_is_not_a_non_empty_string(
    stream_id: object,
) -> None:
    with pytest.raises(AppError) as raised:
        stream_control_frame(OP_PTY_INPUT, stream_id, {"data": "ls\n"})  # type: ignore[arg-type]

    assert raised.value.code is ErrorCode.agent_error
    assert "stream id" in raised.value.message


def test_config_sync_frame_carries_the_configuration_as_the_payload_itself() -> None:
    config: dict[str, Any] = {
        "report_interval": 30,
        "log_sources": [{"id": "app", "path": "/var/log/fleetview/app.log"}],
    }

    frame = config_sync_frame(config)

    assert frame.type is FrameType.CONFIG_SYNC
    assert frame.id is None
    assert frame.stream_id is None
    assert frame.payload == {
        "report_interval": 30,
        "log_sources": [{"id": "app", "path": "/var/log/fleetview/app.log"}],
    }
    assert "config" not in frame.payload
    config["report_interval"] = 0
    assert frame.payload["report_interval"] == 30


@pytest.mark.parametrize(
    "config",
    [
        pytest.param([{"report_interval": 30}], id="list"),
        pytest.param("report_interval=30", id="string"),
        pytest.param({1: "report_interval"}, id="non-string-key"),
    ],
)
def test_config_sync_frame_refuses_a_configuration_it_cannot_send_as_an_object(
    config: Any,
) -> None:
    with pytest.raises(AppError) as raised:
        config_sync_frame(config)

    assert raised.value.code is ErrorCode.agent_error


def test_pong_frame_echoes_the_ping_id_on_the_wire() -> None:
    decoded = Frame.decode(pong_frame(PING_ID).encode())

    assert decoded.type is FrameType.PONG
    assert decoded.id == PING_ID
    assert decoded.stream_id is None
    assert decoded.seq is None
    assert decoded.payload == {}


def test_pong_frame_answering_an_id_less_ping_sends_no_id_field() -> None:
    encoded = pong_frame(None).encode()

    assert json.loads(encoded) == {"type": "pong", "payload": {}}
    assert Frame.decode(encoded).id is None


def test_request_frame_refuses_an_op_that_opens_a_stream() -> None:
    with pytest.raises(AppError) as raised:
        request_frame(OP_PTY_OPEN, {"cols": 80, "rows": 24})

    assert raised.value.code is ErrorCode.agent_error
    assert raised.value.message.startswith("unsupported operation: ")


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param({"op": "docker.exec", "container_id": CONTAINER_ID}, id="carries-an-op"),
        pytest.param([CONTAINER_ID], id="not-a-mapping"),
        pytest.param({1: CONTAINER_ID}, id="non-string-key"),
    ],
)
def test_request_frame_refuses_a_payload_it_cannot_build_one_op_from(payload: Any) -> None:
    with pytest.raises(AppError) as raised:
        request_frame(OP_DOCKER_START, payload)

    assert raised.value.code is ErrorCode.agent_error


# ---------------------------------------------------------------------------------------
# Task 4 — SeqTracker reports a gap instead of repairing it
# ---------------------------------------------------------------------------------------


def test_contiguous_frames_report_no_gap_and_leave_the_watermark_at_the_last_seq() -> None:
    tracker = SeqTracker()

    assert tracker.observe("s1", 1) is None
    assert tracker.observe("s1", 2) is None
    assert tracker.observe("s1", 3) is None
    assert tracker.last_seq("s1") == 3


def test_a_missing_middle_reports_exactly_the_number_of_frames_lost() -> None:
    tracker = SeqTracker()

    assert tracker.observe("s1", 1) is None
    assert tracker.observe("s1", 2) is None
    assert tracker.observe("s1", 5) == 2
    assert tracker.last_seq("s1") == 5


def test_a_first_observation_establishes_the_baseline_without_a_gap() -> None:
    tracker = SeqTracker()

    assert tracker.observe("s1", 40) is None
    assert tracker.last_seq("s1") == 40
    assert tracker.observe("s1", 41) is None


def test_a_duplicate_or_late_frame_reports_no_gap_and_leaves_the_watermark_untouched() -> None:
    tracker = SeqTracker()
    assert tracker.observe("s1", 3) is None

    assert tracker.observe("s1", 3) is None
    assert tracker.observe("s1", 2) is None
    assert tracker.last_seq("s1") == 3
    assert tracker.observe("s1", 4) is None


def test_streams_are_tracked_independently() -> None:
    tracker = SeqTracker()
    tracker.observe("s1", 1)
    tracker.observe("s2", 10)

    assert tracker.observe("s1", 4) == 2
    assert tracker.observe("s2", 11) is None
    assert tracker.last_seq("s1") == 4
    assert tracker.last_seq("s2") == 11


def test_drop_forgets_a_stream_so_the_next_frame_is_a_new_baseline() -> None:
    tracker = SeqTracker()
    tracker.observe("s1", 1)
    tracker.observe("s1", 2)

    tracker.drop("s1")

    assert tracker.last_seq("s1") is None
    assert tracker.observe("s1", 40) is None
    assert tracker.last_seq("s1") == 40


def test_drop_of_an_unknown_stream_is_a_no_op() -> None:
    tracker = SeqTracker()
    tracker.observe("s1", 1)

    tracker.drop("never-observed")

    assert tracker.last_seq("never-observed") is None
    assert tracker.last_seq("s1") == 1


def test_clear_forgets_every_tracked_stream() -> None:
    tracker = SeqTracker()
    tracker.observe("s1", 1)
    tracker.observe("s2", 2)

    tracker.clear()

    assert tracker.last_seq("s1") is None
    assert tracker.last_seq("s2") is None


@pytest.mark.parametrize(
    "seq",
    [
        pytest.param(True, id="true"),
        pytest.param(2.5, id="float"),
        pytest.param("1", id="string"),
        pytest.param(None, id="none"),
    ],
)
def test_observe_refuses_a_seq_that_is_not_a_non_negative_integer(seq: object) -> None:
    tracker = SeqTracker()

    with pytest.raises(AppError) as raised:
        tracker.observe("s1", seq)  # type: ignore[arg-type]

    assert raised.value.code is ErrorCode.agent_error
    assert "seq" in raised.value.message


def test_a_stream_bound_below_one_is_refused() -> None:
    with pytest.raises(AppError) as raised:
        SeqTracker(max_streams=0)

    assert raised.value.code is ErrorCode.agent_error
    assert "max_streams" in raised.value.message


def test_the_tracker_holds_no_more_than_the_documented_maximum_number_of_streams() -> None:
    """A long-lived connection evicts least-recently-used watermarks past the bound."""
    tracker = SeqTracker()

    for index in range(1000):
        tracker.observe(f"stream-{index:04d}", 1)

    assert tracker.last_seq("stream-0000") is None
    assert tracker.last_seq("stream-0999") == 1


def test_the_eviction_boundary_is_the_module_constant() -> None:
    tracker = SeqTracker()
    overflow = SEQ_TRACKER_MAX_STREAMS + 2

    for index in range(overflow):
        tracker.observe(f"stream-{index:04d}", 1)

    assert tracker.last_seq("stream-0000") is None
    assert tracker.last_seq("stream-0001") is None
    assert tracker.last_seq("stream-0002") == 1
    assert tracker.last_seq(f"stream-{overflow - 1:04d}") == 1


# ---------------------------------------------------------------------------------------
# Task 5 — StreamRouter dispatches an inbound type to its one handler
# ---------------------------------------------------------------------------------------


class _RecordingConnection:
    """A stand-in for ``registry.AgentConnection``.

    The dispatcher's ``ConnectionLike`` protocol only reads ``host_id`` and awaits
    ``send``, so a recorder is enough to prove the caller's own connection object is
    handed through untouched.
    """

    def __init__(self, host_id: str = HOST_ID) -> None:
        self.host_id = host_id
        self.sent: list[Frame] = []

    async def send(self, frame: Frame) -> None:
        self.sent.append(frame)


async def test_dispatch_awaits_the_registered_handler_with_the_frame_and_connection() -> None:
    router = StreamRouter()
    handled: list[tuple[Frame, ConnectionLike]] = []

    async def handler(frame: Frame, connection: ConnectionLike) -> None:
        await connection.send(pong_frame(frame.id))
        handled.append((frame, connection))

    router.register(FrameType.PING, handler)
    frame = Frame(type=FrameType.PING, id=PING_ID)
    connection = _RecordingConnection()

    await router.dispatch(frame, connection)

    assert len(handled) == 1
    assert handled[0][0] is frame
    assert handled[0][1] is connection
    assert connection.sent == [pong_frame(PING_ID)]


async def test_register_replaces_the_handler_for_a_frame_type() -> None:
    router = StreamRouter()
    calls: list[str] = []

    async def first(frame: Frame, connection: ConnectionLike) -> None:
        calls.append("first")

    async def second(frame: Frame, connection: ConnectionLike) -> None:
        calls.append("second")

    router.register(FrameType.RESPONSE, first)
    router.register(FrameType.RESPONSE, second)

    await router.dispatch(Frame(type=FrameType.RESPONSE), _RecordingConnection())

    assert calls == ["second"]


async def test_dispatch_of_a_type_with_no_handler_raises_agent_error_and_calls_nothing() -> None:
    router = StreamRouter()
    called: list[Frame] = []

    async def handler(frame: Frame, connection: ConnectionLike) -> None:
        called.append(frame)

    router.register(FrameType.RESPONSE, handler)
    connection = _RecordingConnection()

    with pytest.raises(AppError) as raised:
        await router.dispatch(Frame(type=FrameType.HELLO), connection)

    assert raised.value.code is ErrorCode.agent_error
    assert "hello" in raised.value.message
    assert called == []
    assert connection.sent == []


# ---------------------------------------------------------------------------------------
# Task 6 — the heartbeat and the close codes are the plan's numbers
# ---------------------------------------------------------------------------------------


def test_the_heartbeat_is_a_twenty_second_ping_with_a_ten_second_pong_deadline() -> None:
    assert SERVER_PING_INTERVAL == 20.0
    assert PONG_TIMEOUT == 10.0
    assert PONG_TIMEOUT < SERVER_PING_INTERVAL


def test_the_agent_channel_close_codes_are_the_plans_five() -> None:
    assert CLOSE_NORMAL == 1000
    assert CLOSE_HOST_RESTART == 1001
    assert CLOSE_AUTH_FAILED == 1008
    assert CLOSE_PROTOCOL_ERROR == 1011
    assert CLOSE_SERVICE_RESTART == 1012
    assert (
        len(
            {
                CLOSE_NORMAL,
                CLOSE_HOST_RESTART,
                CLOSE_AUTH_FAILED,
                CLOSE_PROTOCOL_ERROR,
                CLOSE_SERVICE_RESTART,
            }
        )
        == 5
    )
