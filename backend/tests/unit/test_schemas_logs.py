"""Unit tests for the log search, stored-line and live-tail contracts in ``app.schemas.logs``.

Four shapes make up the log API surface: ``LogEntryRead`` is one stored ``log_entries``
row as a search result returns it, ``LogSearchResponse`` is the page ``GET /api/v1/logs``
answers with, ``LogTailFrame`` is one frame of ``WS /api/v1/logs/tail`` (all plan 0.7.3),
and ``LogBackfillResponse`` is what the operator-initiated backfill
``POST /api/v1/hosts/{id}/log-sources/{sid}/read`` answers with — with its request
``LogBackfillRequest`` and line ``LogBackfillLine`` (plan 0.4.3, §0.7.5). ``LogLineIn``
and ``LogBatchIn`` are the agent's own ingest models — defined in
``app.schemas.agent`` and re-exported under the names the service and router are written
against.

What this suite pins. A stored line's message bound is the store-side cap of 65 536
characters (plan 0.4.8): accepted exactly at the bound and refused one over, on both
``LogEntryRead.message`` and the re-exported ``LogLineIn.message``. ``level`` stays a plain
``str`` on a stored row — a level is a heuristic parse with an ``info`` fallback, so no
vocabulary is enforced — while the agent line defaults to ``info`` inside a 16-character
bound. ``ts`` is timezone-aware and normalised to UTC; ``host_id`` is a 26-character
Crockford ULID; ``id`` is the bigint identity as a JSON number. The page keeps the order
the query gave it, because the ``ts DESC, id DESC`` ordering and the ``(ts, id) < (...)``
cursor predicate belong to the service, and ``next_cursor`` is passed through verbatim
because decoding, tamper detection and ``invalid_cursor`` are the service's. Every
dashboard-facing model is closed (``extra="forbid"``); the re-exported agent models keep
``extra="ignore"`` so a newer agent's extra field cannot drop a shipped log line.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import BaseModel, ValidationError

from app.schemas import logs
from app.schemas.agent import AgentLogBatch, AgentLogLine
from app.schemas.logs import (
    LogBackfillLine,
    LogBackfillRequest,
    LogBackfillResponse,
    LogBatchIn,
    LogEntryRead,
    LogLineIn,
    LogSearchResponse,
    LogTailFrame,
)

HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
NOW = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
_ULID_RULE = "String should match pattern '^[0-9A-HJKMNP-TV-Z]{26}$'"
_MESSAGE_CAP_MESSAGE = "String should have at most 65536 characters"
_NAIVE_RULE = "Value error, datetime must be timezone-aware (UTC)"
_STR_TYPE = "Input should be a valid string"
_EXTRA_FORBIDDEN = "Extra inputs are not permitted"
_INT_TYPE = "Input should be a valid integer"
_INT_FROM_FLOAT = "Input should be a valid integer, got a number with a fractional part"
_INT_PARSING = "Input should be a valid integer, unable to parse string as an integer"
_MODEL_ATTR_TYPE = "Input should be a valid dictionary or object to extract fields from"

Expected = tuple[str, tuple[Any, ...], str]


def _errors(excinfo: pytest.ExceptionInfo[ValidationError]) -> list[Expected]:
    """Return ``(type, location, message)`` for every error pydantic reported."""
    return [(error["type"], error["loc"], error["msg"]) for error in excinfo.value.errors()]


def _entry_payload(**overrides: object) -> dict[str, object]:
    """A minimal valid ``LogEntryRead`` payload."""
    payload: dict[str, object] = {
        "id": 42,
        "ts": NOW,
        "host_id": HOST_ID,
        "source": "nginx-error",
        "level": "error",
        "message": "upstream timed out while reading response header",
    }
    payload.update(overrides)
    return payload


def _backfill_line_payload(**overrides: object) -> dict[str, object]:
    """A minimal valid ``LogBackfillLine`` payload, as the agent's tailer emits it."""
    payload: dict[str, object] = {
        "seq": 7,
        "ts": NOW,
        "level": "info",
        "message": "started",
    }
    payload.update(overrides)
    return payload


# --------------------------------------------------------------------------- LogEntryRead


def test_log_entry_read_round_trips_a_stored_row() -> None:
    payload = _entry_payload()

    row = LogEntryRead.model_validate(payload)

    assert row.model_dump() == payload
    dumped = json.loads(row.model_dump_json())
    assert dumped == {**payload, "ts": "2026-03-01T10:00:00Z"}
    assert set(dumped) == {"id", "ts", "host_id", "source", "level", "message"}


def test_log_entry_read_normalises_an_offset_timestamp_to_utc() -> None:
    row = LogEntryRead.model_validate(
        _entry_payload(ts=datetime(2026, 3, 1, 12, 0, tzinfo=timezone(timedelta(hours=2))))
    )

    assert row.ts == NOW
    assert row.ts.utcoffset() == timedelta(0)
    assert json.loads(row.model_dump_json())["ts"] == "2026-03-01T10:00:00Z"


def test_log_entry_read_refuses_a_naive_timestamp() -> None:
    with pytest.raises(ValidationError) as excinfo:
        LogEntryRead.model_validate(_entry_payload(ts=datetime(2026, 3, 1, 10, 0)))

    assert _errors(excinfo) == [("value_error", ("ts",), _NAIVE_RULE)]


@pytest.mark.parametrize(
    ("level", "source"),
    [
        ("info", "nginx-error"),
        ("error", "nginx-access"),
        ("warn", "app"),
        ("critical", "kernel"),
        ("trace", "app"),
        ("", ""),
        ("INFO", "capitalised"),
        ("[notice]", "my source.log"),
    ],
)
def test_log_entry_read_accepts_any_level_and_source_text(level: str, source: str) -> None:
    """A level is a heuristic parse with an ``info`` fallback, so it is not a Literal."""
    row = LogEntryRead.model_validate(_entry_payload(level=level, source=source))

    assert (row.level, row.source) == (level, source)


def test_the_message_cap_matches_the_store_side_limit() -> None:
    assert logs._MESSAGE_MAX_CHARS == 65_536


@pytest.mark.parametrize("length", [0, 1, 65_536, 65_537])
def test_log_entry_read_accepts_a_message_at_the_cap_and_refuses_one_over(length: int) -> None:
    message = "x" * length

    if length <= 65_536:
        row = LogEntryRead.model_validate(_entry_payload(message=message))
        assert row.message == message
        return

    with pytest.raises(ValidationError) as excinfo:
        LogEntryRead.model_validate(_entry_payload(message=message))

    assert _errors(excinfo) == [("string_too_long", ("message",), _MESSAGE_CAP_MESSAGE)]


@pytest.mark.parametrize(
    "host_id",
    [
        "01arz3ndektsv4rrffq69g5fav",
        HOST_ID[:25],
        HOST_ID + "A",
        HOST_ID[:25] + "I",
        HOST_ID + " ",
        HOST_ID + "\n",
        "",
        "not-a-ulid",
    ],
)
def test_log_entry_read_refuses_a_host_id_outside_the_ulid_grammar(host_id: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        LogEntryRead.model_validate(_entry_payload(host_id=host_id))

    assert _errors(excinfo) == [("string_pattern_mismatch", ("host_id",), _ULID_RULE)]


@pytest.mark.parametrize("entry_id", [0, 1, 2**31 - 1, 2**63 - 1])
def test_log_entry_read_accepts_any_non_negative_bigint_identity(entry_id: int) -> None:
    row = LogEntryRead.model_validate(_entry_payload(id=entry_id))

    assert row.model_dump()["id"] == entry_id


@pytest.mark.parametrize(
    ("entry_id", "expected"),
    [
        ("abc", ("int_parsing", ("id",), _INT_PARSING)),
        (None, ("int_type", ("id",), _INT_TYPE)),
        (1.5, ("int_from_float", ("id",), _INT_FROM_FLOAT)),
        ([1], ("int_type", ("id",), _INT_TYPE)),
    ],
)
def test_log_entry_read_refuses_a_non_integer_identity(
    entry_id: object, expected: Expected
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        LogEntryRead.model_validate(_entry_payload(id=entry_id))

    assert _errors(excinfo) == [expected]


@pytest.mark.parametrize(
    "field",
    ["id", "ts", "host_id", "source", "level", "message"],
)
def test_log_entry_read_requires_every_member(field: str) -> None:
    payload = _entry_payload()
    del payload[field]

    with pytest.raises(ValidationError) as excinfo:
        LogEntryRead.model_validate(payload)

    assert _errors(excinfo) == [("missing", (field,), "Field required")]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("source", 5),
        ("source", None),
        ("level", 5),
        ("message", None),
        ("message", ["line"]),
    ],
)
def test_log_entry_read_refuses_a_non_string_member(field: str, value: object) -> None:
    with pytest.raises(ValidationError) as excinfo:
        LogEntryRead.model_validate(_entry_payload(**{field: value}))

    assert _errors(excinfo) == [("string_type", (field,), _STR_TYPE)]


def test_log_entry_read_validates_an_orm_row_by_attribute() -> None:
    """Extra row columns such as ``source_id`` and ``message_size`` are not declared here."""
    row = LogEntryRead.model_validate(
        SimpleNamespace(**_entry_payload(), source_id=3, message_size=44)
    )

    assert row.model_dump() == _entry_payload()


# ----------------------------------------------------------------------- LogSearchResponse


def test_log_search_response_defaults_to_the_empty_page() -> None:
    page = LogSearchResponse.model_validate({})

    assert (page.items, page.next_cursor) == ([], None)
    assert page.model_dump() == {"items": [], "next_cursor": None}


def test_log_search_response_keeps_the_order_and_cursor_the_service_gave_it() -> None:
    """``ts DESC, id DESC`` ordering and cursor decoding are the service's, not the model's."""
    items = [
        _entry_payload(id=9, ts=datetime(2026, 3, 1, 10, 0, 1, tzinfo=UTC)),
        _entry_payload(id=8, ts=NOW),
    ]
    payload = {"items": items, "next_cursor": "not a base64url cursor; passed through"}

    page = LogSearchResponse.model_validate(payload)

    assert [item.id for item in page.items] == [9, 8]
    assert all(isinstance(item, LogEntryRead) for item in page.items)
    assert page.next_cursor == payload["next_cursor"]
    assert page.model_dump() == {"items": items, "next_cursor": payload["next_cursor"]}


def test_log_search_response_default_items_are_not_shared_between_instances() -> None:
    first = LogSearchResponse.model_validate({})
    second = LogSearchResponse.model_validate({})

    first.items.append(LogEntryRead.model_validate(_entry_payload()))

    assert second.items == []


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        ({"items": None}, [("list_type", ("items",), "Input should be a valid list")]),
        ({"items": "one"}, [("list_type", ("items",), "Input should be a valid list")]),
        ({"next_cursor": 5}, [("string_type", ("next_cursor",), _STR_TYPE)]),
        ({"items": [None]}, [("model_attributes_type", ("items", 0), _MODEL_ATTR_TYPE)]),
        (
            {"items": [{"id": 1}]},
            [
                ("missing", ("items", 0, "ts"), "Field required"),
                ("missing", ("items", 0, "host_id"), "Field required"),
                ("missing", ("items", 0, "source"), "Field required"),
                ("missing", ("items", 0, "level"), "Field required"),
                ("missing", ("items", 0, "message"), "Field required"),
            ],
        ),
        (
            {"items": [{**_entry_payload(), "host_name": "sim-a"}]},
            [("extra_forbidden", ("items", 0, "host_name"), _EXTRA_FORBIDDEN)],
        ),
    ],
)
def test_log_search_response_refuses_a_malformed_page(
    payload: dict[str, object], expected: list[Expected]
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        LogSearchResponse.model_validate(payload)

    assert _errors(excinfo) == expected


# -------------------------------------------------------------------------- LogTailFrame


@pytest.mark.parametrize("frame_type", ["log", "pause", "resume", "end"])
def test_log_tail_frame_accepts_the_closed_frame_vocabulary(frame_type: str) -> None:
    frame = LogTailFrame.model_validate({"type": frame_type})

    assert (frame.lines, frame.dropped, frame.reason) == ([], None, None)
    assert frame.model_dump() == {
        "type": frame_type,
        "lines": [],
        "dropped": None,
        "reason": None,
    }


def test_log_tail_frame_carries_a_batch_and_a_dropped_notice() -> None:
    payload = {"type": "log", "lines": [_entry_payload(id=2), _entry_payload(id=1)], "dropped": 3}

    frame = LogTailFrame.model_validate(payload)

    assert [line.id for line in frame.lines] == [2, 1]
    assert frame.dropped == 3
    assert frame.model_dump() == {
        "type": "log",
        "lines": payload["lines"],
        "dropped": 3,
        "reason": None,
    }


def test_log_tail_frame_carries_the_end_reason_and_an_empty_batch() -> None:
    frame = LogTailFrame.model_validate({"type": "end", "reason": "source removed"})

    assert (frame.lines, frame.dropped, frame.reason) == ([], None, "source removed")


@pytest.mark.parametrize("dropped", [None, 0, 1, 1_000_000, "7"])
def test_log_tail_frame_accepts_a_non_negative_dropped_count(dropped: object) -> None:
    frame = LogTailFrame.model_validate({"type": "log", "dropped": dropped})

    assert frame.dropped == (None if dropped is None else int(str(dropped)))


@pytest.mark.parametrize(
    ("dropped", "expected"),
    [
        (-1, ("greater_than_equal", ("dropped",), "Input should be greater than or equal to 0")),
        (1.5, ("int_from_float", ("dropped",), _INT_FROM_FLOAT)),
        ("many", ("int_parsing", ("dropped",), _INT_PARSING)),
    ],
)
def test_log_tail_frame_refuses_a_bad_dropped_count(dropped: object, expected: Expected) -> None:
    with pytest.raises(ValidationError) as excinfo:
        LogTailFrame.model_validate({"type": "log", "dropped": dropped})

    assert _errors(excinfo) == [expected]


@pytest.mark.parametrize("frame_type", ["start", "LOG", "error", "", None])
def test_log_tail_frame_refuses_an_unknown_type(frame_type: object) -> None:
    with pytest.raises(ValidationError) as excinfo:
        LogTailFrame.model_validate({"type": frame_type})

    assert _errors(excinfo) == [
        (
            "literal_error",
            ("type",),
            "Input should be 'log', 'pause', 'resume' or 'end'",
        )
    ]


def test_log_tail_frame_requires_a_type_and_refuses_a_non_string_reason() -> None:
    with pytest.raises(ValidationError) as excinfo:
        LogTailFrame.model_validate({})
    assert _errors(excinfo) == [("missing", ("type",), "Field required")]

    with pytest.raises(ValidationError) as excinfo:
        LogTailFrame.model_validate({"type": "end", "reason": 5})
    assert _errors(excinfo) == [("string_type", ("reason",), _STR_TYPE)]


def test_log_tail_frame_refuses_lines_that_are_not_a_batch_of_stored_rows() -> None:
    with pytest.raises(ValidationError) as excinfo:
        LogTailFrame.model_validate({"type": "log", "lines": {"id": 1}})
    assert _errors(excinfo) == [("list_type", ("lines",), "Input should be a valid list")]

    with pytest.raises(ValidationError) as excinfo:
        LogTailFrame.model_validate(
            {"type": "log", "lines": [_entry_payload(message="x" * 65_537)]}
        )
    assert _errors(excinfo) == [("string_too_long", ("lines", 0, "message"), _MESSAGE_CAP_MESSAGE)]


def test_log_tail_frame_default_lines_are_not_shared_between_instances() -> None:
    first = LogTailFrame.model_validate({"type": "log"})
    second = LogTailFrame.model_validate({"type": "log"})

    first.lines.append(LogEntryRead.model_validate(_entry_payload()))

    assert second.lines == []


def test_log_tail_frame_declares_no_sequence_field_and_refuses_one() -> None:
    """The live-tail frame carries no ``seq`` of its own; sequence numbers are the agent's."""
    with pytest.raises(ValidationError) as excinfo:
        LogTailFrame.model_validate({"type": "log", "seq": 1})

    assert _errors(excinfo) == [("extra_forbidden", ("seq",), _EXTRA_FORBIDDEN)]


# ------------------------------------------------------------------------------ closed set


@pytest.mark.parametrize(
    ("model", "payload"),
    [
        (LogEntryRead, _entry_payload()),
        (LogSearchResponse, {"items": [_entry_payload()], "next_cursor": "cursor"}),
        (LogTailFrame, {"type": "log", "lines": [_entry_payload()], "dropped": 0}),
        (LogBackfillRequest, {"from_offset": 0, "limit_lines": 50}),
        (LogBackfillLine, _backfill_line_payload()),
        (
            LogBackfillResponse,
            {"source_id": 3, "lines": [_backfill_line_payload()], "count": 1, "dropped": 0},
        ),
    ],
)
def test_every_dashboard_facing_model_refuses_an_unknown_key(
    model: type[BaseModel], payload: dict[str, object]
) -> None:
    """Every browser-facing model is closed: an undeclared member is refused, not dropped."""
    with pytest.raises(ValidationError) as excinfo:
        model.model_validate({**payload, "undeclared": "x"})

    assert _errors(excinfo) == [("extra_forbidden", ("undeclared",), _EXTRA_FORBIDDEN)]


def test_the_module_exports_the_backfill_models_and_the_two_agent_aliases() -> None:
    assert logs.__all__ == [
        "LogBackfillLine",
        "LogBackfillRequest",
        "LogBackfillResponse",
        "LogBatchIn",
        "LogEntryRead",
        "LogLineIn",
        "LogSearchResponse",
        "LogTailFrame",
    ]


def test_backfill_request_defaults_and_bounds() -> None:
    """``from_offset`` defaults to 0 and is never negative; ``limit_lines`` is at least 1."""
    request = LogBackfillRequest.model_validate({})

    assert (request.from_offset, request.limit_lines) == (0, None)
    assert LogBackfillRequest.model_validate({"limit_lines": None}).limit_lines is None

    with pytest.raises(ValidationError) as offset_error:
        LogBackfillRequest.model_validate({"from_offset": -1})
    assert [(kind, where) for kind, where, _msg in _errors(offset_error)] == [
        ("greater_than_equal", ("from_offset",))
    ]

    with pytest.raises(ValidationError) as limit_error:
        LogBackfillRequest.model_validate({"limit_lines": 0})
    assert [(kind, where) for kind, where, _msg in _errors(limit_error)] == [
        ("greater_than_equal", ("limit_lines",))
    ]


def test_backfill_line_holds_the_store_cap_and_an_aware_timestamp() -> None:
    """A tailer line validates at the store cap and refuses one over it, and a naive ts."""
    line = LogBackfillLine.model_validate(_backfill_line_payload(message="x" * 65_536))

    assert (line.seq, line.ts, line.level, len(line.message)) == (7, NOW, "info", 65_536)

    with pytest.raises(ValidationError) as too_long:
        LogBackfillLine.model_validate(_backfill_line_payload(message="x" * 65_537))
    assert [(kind, where) for kind, where, _msg in _errors(too_long)] == [
        ("string_too_long", ("message",))
    ]

    with pytest.raises(ValidationError) as naive:
        LogBackfillLine.model_validate(_backfill_line_payload(ts=datetime(2026, 3, 1, 10, 0)))
    assert _errors(naive) == [("value_error", ("ts",), _NAIVE_RULE)]


def test_backfill_response_defaults_dropped_and_counts_its_lines() -> None:
    response = LogBackfillResponse.model_validate(
        {"source_id": 3, "lines": [_backfill_line_payload()], "count": 1}
    )

    assert (response.source_id, response.count, response.dropped) == (3, 1, 0)
    assert json.loads(response.model_dump_json())["lines"][0]["ts"] == "2026-03-01T10:00:00Z"


# --------------------------------------------------------------- re-exported agent models


def test_the_agent_aliases_are_the_agent_models_themselves() -> None:
    assert LogLineIn is AgentLogLine
    assert LogBatchIn is AgentLogBatch


def test_log_line_in_defaults_level_and_holds_a_message_at_the_store_cap() -> None:
    line = LogLineIn.model_validate({"ts": NOW, "message": "x" * 65_536})

    assert (line.level, len(line.message)) == ("info", 65_536)
    assert line.ts == NOW


@pytest.mark.parametrize(
    ("member", "value", "expected"),
    [
        ("message", "x" * 65_537, ("string_too_long", ("message",), _MESSAGE_CAP_MESSAGE)),
        (
            "level",
            "x" * 17,
            ("string_too_long", ("level",), "String should have at most 16 characters"),
        ),
        ("level", 5, ("string_type", ("level",), _STR_TYPE)),
        ("ts", datetime(2026, 3, 1, 10, 0), ("value_error", ("ts",), _NAIVE_RULE)),
    ],
)
def test_log_line_in_refuses_a_member_outside_the_ingest_bounds(
    member: str, value: object, expected: Expected
) -> None:
    payload: dict[str, object] = {"ts": NOW, "message": "line"}
    payload[member] = value

    with pytest.raises(ValidationError) as excinfo:
        LogLineIn.model_validate(payload)

    assert _errors(excinfo) == [expected]


def test_log_line_in_ignores_an_unknown_field_from_a_newer_agent() -> None:
    """``extra="ignore"`` keeps a compatible agent's added field from dropping the line."""
    line = LogLineIn.model_validate({"ts": NOW, "message": "line", "stream": "stderr"})

    assert "stream" not in line.model_dump()
    assert line.model_dump() == {"ts": NOW, "level": "info", "message": "line"}


def test_log_batch_in_requires_a_ulid_host_and_a_source_id_and_defaults_lines_to_empty() -> None:
    batch = LogBatchIn.model_validate({"host_id": HOST_ID, "source_id": 7})

    assert (batch.host_id, batch.source_id, batch.lines) == (HOST_ID, 7, [])
    assert (batch.schema_version, batch.sent_at, batch.dropped) == (1, None, 0)
    assert batch.model_dump() == {
        "schema_version": 1,
        "host_id": HOST_ID,
        "source_id": 7,
        "sent_at": None,
        "dropped": 0,
        "lines": [],
    }


def test_log_batch_in_ignores_unknown_fields_and_validates_its_lines() -> None:
    batch = LogBatchIn.model_validate(
        {
            "schema_version": 1,
            "host_id": HOST_ID,
            "source_id": 7,
            "sent_at": "2026-03-01T10:00:00Z",
            "dropped": 3,
            "agent_version": "1.2.3",
            "lines": [{"seq": 1, "ts": NOW, "message": "line"}],
        }
    )

    assert batch.model_dump() == {
        "schema_version": 1,
        "host_id": HOST_ID,
        "source_id": 7,
        "sent_at": NOW,
        "dropped": 3,
        "lines": [{"ts": NOW, "level": "info", "message": "line"}],
    }


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        (
            {},
            [
                ("missing", ("host_id",), "Field required"),
                ("missing", ("source_id",), "Field required"),
            ],
        ),
        (
            {"host_id": "nope", "source_id": 1},
            [("string_pattern_mismatch", ("host_id",), _ULID_RULE)],
        ),
        (
            {"host_id": HOST_ID, "source_id": "seven"},
            [("int_parsing", ("source_id",), _INT_PARSING)],
        ),
        (
            {"host_id": HOST_ID, "source_id": "app"},
            [("int_parsing", ("source_id",), _INT_PARSING)],
        ),
        (
            {"host_id": HOST_ID, "source_id": 1, "lines": [_entry_payload(message="x" * 65_537)]},
            [("string_too_long", ("lines", 0, "message"), _MESSAGE_CAP_MESSAGE)],
        ),
    ],
)
def test_log_batch_in_refuses_a_malformed_batch(
    payload: dict[str, object], expected: list[Expected]
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        LogBatchIn.model_validate(payload)

    assert _errors(excinfo) == expected
