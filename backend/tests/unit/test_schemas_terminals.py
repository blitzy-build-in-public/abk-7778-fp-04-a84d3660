"""Unit tests for the terminal session and frame contracts in ``app.schemas.terminals``.

Four shapes are the whole terminal API surface (plan 0.7.3): ``TerminalSessionRequest`` is
the ``{cols, rows}`` body of ``POST /api/v1/hosts/{id}/terminal/sessions`` and
``TerminalSessionResponse`` is the ``{session_id, ws_url, ticket, expires_at}`` session
that call answers with (plan 0.4.5); ``TerminalClientFrame`` and ``TerminalServerFrame``
are the two directions of the streaming row at ``WS /api/v1/terminals/{session_id}`` — the
browser's ``input``, ``resize``, ``pause``, ``resume`` and ``close`` frames and the
server's ``data``, ``exit`` and ``closed`` frames.

What this suite pins, because a later change could quietly reverse it. The PTY geometry
bounds (``cols`` 20 to 500, ``rows`` 5 to 200) are judged at the schema on the session
request and on a ``resize`` frame, inclusive at each bound and before a frame's
cross-field rule runs, so a pathological resize never reaches the window-size ioctl. Every
model is closed (``extra="forbid"``). ``expires_at`` is UTC: a naive value is refused and
an offset is normalised, so the JSON form always ends in ``Z``, while the session's three
strings pass through verbatim. A client frame carries exactly the payload its type
declares, and ``input.data`` is carried byte for byte, never interpreted, stripped or
reordered, because it goes only into the PTY's stdin and never onto a command line (plan
0.4.3): a payload of ``; rm -rf / && echo pwned`` types four harmless commands at the
operator's own prompt. ``TerminalServerFrame`` declares no cross-field rule and keeps
``reason`` a plain ``str``.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest
from pydantic import BaseModel, ValidationError

from app.schemas import terminals
from app.schemas.terminals import (
    TerminalClientFrame,
    TerminalServerFrame,
    TerminalSessionRequest,
    TerminalSessionResponse,
)

SESSION_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7F"
EXPIRES_AT = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
# Pydantic's own refusal wording, repeated often enough to name once.
_EXTRA_FORBIDDEN = "Extra inputs are not permitted"
_STR_TYPE = "Input should be a valid string"
_INT_TYPE = "Input should be a valid integer"
_INT_FROM_FLOAT = "Input should be a valid integer, got a number with a fractional part"
_INT_PARSING = "Input should be a valid integer, unable to parse string as an integer"
_NAIVE_RULE = "Value error, datetime must be timezone-aware (UTC)"
_COLS_MIN = "Input should be greater than or equal to 20"
_COLS_MAX = "Input should be less than or equal to 500"
_ROWS_MIN = "Input should be greater than or equal to 5"
_ROWS_MAX = "Input should be less than or equal to 200"
# The frame rules, asserted verbatim: a reworded rule is a contract change.
_INPUT_DATA_RULE = "Value error, an input frame requires data (an empty string is allowed)"
_INPUT_ONLY_DATA_RULE = "Value error, an input frame carries only data, never cols or rows"
_RESIZE_DIMENSIONS_RULE = "Value error, a resize frame requires both cols and rows"
_RESIZE_NO_DATA_RULE = "Value error, a resize frame carries cols and rows, not data"

Expected = tuple[str, tuple[Any, ...], str]


def _errors(excinfo: pytest.ExceptionInfo[ValidationError]) -> list[Expected]:
    """Return ``(type, location, message)`` for every error pydantic reported."""
    return [(error["type"], error["loc"], error["msg"]) for error in excinfo.value.errors()]


def _session_payload(**overrides: object) -> dict[str, object]:
    """A minimal valid ``TerminalSessionRequest`` payload."""
    payload: dict[str, object] = {"cols": 80, "rows": 24}
    payload.update(overrides)
    return payload


def _response_payload(**overrides: object) -> dict[str, object]:
    """A minimal valid ``TerminalSessionResponse`` payload."""
    payload: dict[str, object] = {
        "session_id": SESSION_ID,
        "ws_url": f"/api/v1/terminals/{SESSION_ID}",
        "ticket": "tkt-abc",
        "expires_at": EXPIRES_AT,
    }
    payload.update(overrides)
    return payload


# ----------------------------------------------------------------- TerminalSessionRequest


def test_session_request_round_trips_the_pty_geometry() -> None:
    request = TerminalSessionRequest.model_validate(_session_payload())

    assert request.model_dump() == {"cols": 80, "rows": 24}
    assert request.model_dump_json() == '{"cols":80,"rows":24}'


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        ({"cols": 20, "rows": 5}, {"cols": 20, "rows": 5}),
        ({"cols": 500, "rows": 200}, {"cols": 500, "rows": 200}),
        ({"cols": "80", "rows": "24"}, {"cols": 80, "rows": 24}),
    ],
)
def test_session_request_accepts_geometry_inside_the_bounds(
    payload: dict[str, object], expected: dict[str, object]
) -> None:
    """Both bounds are inclusive, and a decimal string is the same geometry."""
    request = TerminalSessionRequest.model_validate(payload)

    assert request.model_dump() == expected


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        ({"cols": 19, "rows": 24}, ("greater_than_equal", ("cols",), _COLS_MIN)),
        ({"cols": 501, "rows": 24}, ("less_than_equal", ("cols",), _COLS_MAX)),
        ({"cols": 80, "rows": 4}, ("greater_than_equal", ("rows",), _ROWS_MIN)),
        ({"cols": 80, "rows": 201}, ("less_than_equal", ("rows",), _ROWS_MAX)),
    ],
)
def test_session_request_refuses_geometry_outside_the_bounds(
    payload: dict[str, object], expected: Expected
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        TerminalSessionRequest.model_validate(payload)

    assert _errors(excinfo) == [expected]


def test_session_request_reports_both_bad_dimensions_in_field_order() -> None:
    with pytest.raises(ValidationError) as excinfo:
        TerminalSessionRequest.model_validate({"cols": 19, "rows": 201})

    assert _errors(excinfo) == [
        ("greater_than_equal", ("cols",), _COLS_MIN),
        ("less_than_equal", ("rows",), _ROWS_MAX),
    ]


def test_session_request_requires_both_dimensions() -> None:
    with pytest.raises(ValidationError) as excinfo:
        TerminalSessionRequest.model_validate({})

    assert _errors(excinfo) == [
        ("missing", ("cols",), "Field required"),
        ("missing", ("rows",), "Field required"),
    ]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (80.5, ("int_from_float", ("cols",), _INT_FROM_FLOAT)),
        ("eighty", ("int_parsing", ("cols",), _INT_PARSING)),
        (None, ("int_type", ("cols",), _INT_TYPE)),
        ([80], ("int_type", ("cols",), _INT_TYPE)),
    ],
)
def test_session_request_refuses_a_dimension_that_is_not_an_integer(
    value: object, expected: Expected
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        TerminalSessionRequest.model_validate(_session_payload(cols=value))

    assert _errors(excinfo) == [expected]


def test_session_request_reads_a_boolean_as_the_integer_it_coerces_to() -> None:
    """``True`` is not a geometry: pydantic reads it as 1, which the lower bound refuses."""
    with pytest.raises(ValidationError) as excinfo:
        TerminalSessionRequest.model_validate({"cols": True, "rows": 24})

    assert _errors(excinfo) == [("greater_than_equal", ("cols",), _COLS_MIN)]


# ---------------------------------------------------------------- TerminalSessionResponse


def test_session_response_round_trips_the_session() -> None:
    response = TerminalSessionResponse.model_validate(_response_payload())

    assert response.model_dump() == _response_payload()
    assert json.loads(response.model_dump_json()) == {
        "session_id": SESSION_ID,
        "ws_url": f"/api/v1/terminals/{SESSION_ID}",
        "ticket": "tkt-abc",
        "expires_at": "2026-05-04T10:15:30Z",
    }


@pytest.mark.parametrize(
    "expiry",
    [
        datetime(2026, 5, 4, 12, 15, 30, tzinfo=timezone(timedelta(hours=2))),
        "2026-05-04T12:15:30+02:00",
        "2026-05-04T10:15:30Z",
    ],
)
def test_session_response_normalises_an_expiry_to_utc(expiry: object) -> None:
    """An offset or an ISO string arrives as the same instant, serialised with a ``Z``."""
    response = TerminalSessionResponse.model_validate(_response_payload(expires_at=expiry))

    assert response.expires_at == EXPIRES_AT
    assert response.expires_at.utcoffset() == timedelta(0)
    assert json.loads(response.model_dump_json())["expires_at"] == "2026-05-04T10:15:30Z"


@pytest.mark.parametrize(
    ("expiry", "expected"),
    [
        (datetime(2026, 5, 4, 10, 15, 30), ("value_error", ("expires_at",), _NAIVE_RULE)),
        ("2026-05-04T10:15:30", ("value_error", ("expires_at",), _NAIVE_RULE)),
        (None, ("datetime_type", ("expires_at",), "Input should be a valid datetime")),
        (
            "not-a-timestamp",
            (
                "datetime_from_date_parsing",
                ("expires_at",),
                "Input should be a valid datetime or date, invalid character in year",
            ),
        ),
    ],
)
def test_session_response_refuses_a_naive_or_malformed_expiry(
    expiry: object, expected: Expected
) -> None:
    """A naive expiry is refused rather than read as local time, on the wire or in Python."""
    with pytest.raises(ValidationError) as excinfo:
        TerminalSessionResponse.model_validate(_response_payload(expires_at=expiry))

    assert _errors(excinfo) == [expected]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("session_id", ""),
        ("session_id", "not-a-ulid"),
        ("ws_url", f"/api/v1/terminals/{SESSION_ID}"),
        ("ws_url", f"wss://fleetview.example/api/v1/terminals/{SESSION_ID}"),
        ("ws_url", ""),
        ("ticket", "tkt-abc"),
        ("ticket", ""),
    ],
)
def test_session_response_passes_its_strings_through_verbatim(field: str, value: str) -> None:
    """The ULID and ticket checks belong to the service; the model judges no URL form."""
    response = TerminalSessionResponse.model_validate(_response_payload(**{field: value}))

    assert getattr(response, field) == value
    assert response.model_dump()[field] == value


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("session_id", 7),
        ("session_id", None),
        ("ws_url", 7),
        ("ws_url", None),
        ("ticket", ["x"]),
        ("ticket", None),
    ],
)
def test_session_response_refuses_a_non_string_member(field: str, value: object) -> None:
    with pytest.raises(ValidationError) as excinfo:
        TerminalSessionResponse.model_validate(_response_payload(**{field: value}))

    assert _errors(excinfo) == [("string_type", (field,), _STR_TYPE)]


@pytest.mark.parametrize("field", ["session_id", "ws_url", "ticket", "expires_at"])
def test_session_response_requires_every_member(field: str) -> None:
    payload = _response_payload()
    del payload[field]

    with pytest.raises(ValidationError) as excinfo:
        TerminalSessionResponse.model_validate(payload)

    assert _errors(excinfo) == [("missing", (field,), "Field required")]


# ------------------------------------------------------------------- TerminalClientFrame


@pytest.mark.parametrize("data", ["ls\n", ""])
def test_client_input_frame_round_trips_the_keystrokes(data: str) -> None:
    """``data=""`` is a valid input frame: a bare keypress passes straight through."""
    frame = TerminalClientFrame.model_validate({"type": "input", "data": data})

    assert frame.data == data
    assert frame.model_dump() == {"type": "input", "data": data, "cols": None, "rows": None}


@pytest.mark.parametrize("payload", [{"type": "input"}, {"type": "input", "data": None}])
def test_client_input_frame_requires_data(payload: dict[str, object]) -> None:
    with pytest.raises(ValidationError) as excinfo:
        TerminalClientFrame.model_validate(payload)

    assert _errors(excinfo) == [("value_error", (), _INPUT_DATA_RULE)]


@pytest.mark.parametrize(
    "payload",
    [
        {"type": "input", "data": "x", "cols": 80},
        {"type": "input", "data": "x", "rows": 24},
        {"type": "input", "data": "x", "cols": 80, "rows": 24},
    ],
)
def test_client_input_frame_refuses_cols_or_rows(payload: dict[str, object]) -> None:
    with pytest.raises(ValidationError) as excinfo:
        TerminalClientFrame.model_validate(payload)

    assert _errors(excinfo) == [("value_error", (), _INPUT_ONLY_DATA_RULE)]


@pytest.mark.parametrize(("cols", "rows"), [(160, 40), (20, 5), (500, 200)])
def test_client_resize_frame_round_trips_the_new_geometry(cols: int, rows: int) -> None:
    """Both geometry bounds are inclusive on a resize frame too."""
    frame = TerminalClientFrame.model_validate({"type": "resize", "cols": cols, "rows": rows})

    assert frame.model_dump() == {"type": "resize", "data": None, "cols": cols, "rows": rows}


@pytest.mark.parametrize(
    "payload",
    [
        {"type": "resize", "rows": 40},
        {"type": "resize", "cols": 160},
        {"type": "resize"},
        {"type": "resize", "cols": None, "rows": 40},
    ],
)
def test_client_resize_frame_requires_both_dimensions(payload: dict[str, object]) -> None:
    with pytest.raises(ValidationError) as excinfo:
        TerminalClientFrame.model_validate(payload)

    assert _errors(excinfo) == [("value_error", (), _RESIZE_DIMENSIONS_RULE)]


def test_client_resize_frame_refuses_data() -> None:
    with pytest.raises(ValidationError) as excinfo:
        TerminalClientFrame.model_validate({"type": "resize", "cols": 160, "rows": 40, "data": "x"})

    assert _errors(excinfo) == [("value_error", (), _RESIZE_NO_DATA_RULE)]


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        (
            {"type": "resize", "cols": 19, "rows": 40},
            ("greater_than_equal", ("cols",), _COLS_MIN),
        ),
        (
            {"type": "resize", "cols": 160, "rows": 201},
            ("less_than_equal", ("rows",), _ROWS_MAX),
        ),
        (
            {"type": "resize", "cols": 80.5, "rows": 40},
            ("int_from_float", ("cols",), _INT_FROM_FLOAT),
        ),
    ],
)
def test_client_resize_frame_judges_the_geometry_before_its_cross_field_rule(
    payload: dict[str, object], expected: Expected
) -> None:
    """A field error stops the ``mode="after"`` validator, so pydantic's wording wins."""
    with pytest.raises(ValidationError) as excinfo:
        TerminalClientFrame.model_validate(payload)

    assert _errors(excinfo) == [expected]


@pytest.mark.parametrize(
    ("frame_type", "payload"),
    [
        ("pause", {"type": "pause"}),
        ("pause", {"type": "pause", "data": None, "cols": None, "rows": None}),
        ("resume", {"type": "resume"}),
        ("resume", {"type": "resume", "data": None, "cols": None, "rows": None}),
        ("close", {"type": "close"}),
        ("close", {"type": "close", "data": None, "cols": None, "rows": None}),
    ],
)
def test_client_pauseless_frames_accept_no_payload(
    frame_type: str, payload: dict[str, object]
) -> None:
    frame = TerminalClientFrame.model_validate(payload)

    assert frame.model_dump() == {"type": frame_type, "data": None, "cols": None, "rows": None}


@pytest.mark.parametrize("frame_type", ["pause", "resume", "close"])
@pytest.mark.parametrize(
    ("field", "value"),
    [("data", "x"), ("data", ""), ("cols", 80), ("rows", 24)],
)
def test_client_pauseless_frames_refuse_any_payload(
    frame_type: str, field: str, value: object
) -> None:
    """``data=""`` is a payload: an empty string on a pause frame is refused, not ignored."""
    expected = ("value_error", (), f"Value error, a {frame_type} frame carries no payload")

    with pytest.raises(ValidationError) as excinfo:
        TerminalClientFrame.model_validate({"type": frame_type, field: value})

    assert _errors(excinfo) == [expected]


@pytest.mark.parametrize("frame_type", ["paste", "INPUT", "", None, 1])
def test_client_frame_refuses_an_unknown_type(frame_type: object) -> None:
    with pytest.raises(ValidationError) as excinfo:
        TerminalClientFrame.model_validate({"type": frame_type})

    assert _errors(excinfo) == [
        (
            "literal_error",
            ("type",),
            "Input should be 'input', 'resize', 'pause', 'resume' or 'close'",
        )
    ]


def test_client_frame_requires_a_type() -> None:
    with pytest.raises(ValidationError) as excinfo:
        TerminalClientFrame.model_validate({})

    assert _errors(excinfo) == [("missing", ("type",), "Field required")]


def test_client_frame_refuses_non_string_data() -> None:
    with pytest.raises(ValidationError) as excinfo:
        TerminalClientFrame.model_validate({"type": "input", "data": 5})

    assert _errors(excinfo) == [("string_type", ("data",), _STR_TYPE)]


@pytest.mark.parametrize(
    "keystrokes",
    [
        "; rm -rf / && echo pwned\n",
        "a\x00b\x1b[31mé",
        "echo one\necho two\n",
        "ls\t-la\r\n",
    ],
)
def test_client_input_frame_carries_the_keystrokes_verbatim(keystrokes: str) -> None:
    """Plan 0.4.3: ``data`` goes only into the PTY's stdin, so nothing judges its text."""
    frame = TerminalClientFrame.model_validate({"type": "input", "data": keystrokes})

    assert frame.data == keystrokes
    assert json.loads(frame.model_dump_json())["data"] == keystrokes


# ------------------------------------------------------------------- TerminalServerFrame


def test_server_data_frame_round_trips_pty_output() -> None:
    frame = TerminalServerFrame.model_validate({"type": "data", "seq": 7, "data": "ok\r\n"})

    assert frame.model_dump() == {
        "type": "data",
        "seq": 7,
        "data": "ok\r\n",
        "exit_code": None,
        "reason": None,
    }


def test_server_data_frame_serialises_absent_members_as_null() -> None:
    frame = TerminalServerFrame.model_validate({"type": "data", "seq": 1, "data": "hi"})

    assert json.loads(frame.model_dump_json()) == {
        "type": "data",
        "seq": 1,
        "data": "hi",
        "exit_code": None,
        "reason": None,
    }


@pytest.mark.parametrize(
    ("payload", "exit_code"),
    [
        ({"type": "exit", "exit_code": 0}, 0),
        ({"type": "exit", "exit_code": 130}, 130),
        ({"type": "exit"}, None),
    ],
)
def test_server_exit_frame_accepts_an_exit_code_or_none(
    payload: dict[str, object], exit_code: int | None
) -> None:
    """The schema does not require ``exit_code``: the emitter decides whether it knows one."""
    frame = TerminalServerFrame.model_validate(payload)

    assert frame.exit_code == exit_code
    assert frame.model_dump() == {
        "type": "exit",
        "seq": None,
        "data": None,
        "exit_code": exit_code,
        "reason": None,
    }


@pytest.mark.parametrize(
    "reason",
    [
        "host_restarted",
        "agent_restarted",
        "idle_timeout",
        "session_expired",
        "closed_by_operator",
        "backend_restarted",
    ],
)
def test_server_closed_frame_accepts_each_documented_reason(reason: str) -> None:
    frame = TerminalServerFrame.model_validate({"type": "closed", "reason": reason})

    assert frame.reason == reason
    assert frame.model_dump() == {
        "type": "closed",
        "seq": None,
        "data": None,
        "exit_code": None,
        "reason": reason,
    }


@pytest.mark.parametrize(
    "payload",
    [{"type": "closed", "reason": "some_future_reason"}, {"type": "closed"}],
)
def test_server_closed_frame_reason_stays_a_plain_string(payload: dict[str, object]) -> None:
    """A reason a newer backend adds must still reach an older browser as displayable text."""
    frame = TerminalServerFrame.model_validate(payload)

    assert frame.reason == payload.get("reason")


def test_server_frame_declares_no_cross_field_rule() -> None:
    """Per-type rules for the server frames live in the relay, not in this model.

    The docstring's ``closed`` reason list is the emitter's contract: the model judges
    no combination of ``seq``, ``data``, ``exit_code`` and ``reason``, so a frame
    carrying all four members round-trips unchanged and a bare ``data`` frame is taken.
    """
    full = {"type": "data", "seq": 0, "data": "x", "exit_code": 0, "reason": "idle_timeout"}

    assert TerminalServerFrame.model_validate(full).model_dump() == full
    assert TerminalServerFrame.model_validate({"type": "data"}).model_dump() == {
        "type": "data",
        "seq": None,
        "data": None,
        "exit_code": None,
        "reason": None,
    }


@pytest.mark.parametrize("frame_type", ["error", "DATA", "", None])
def test_server_frame_refuses_an_unknown_type(frame_type: object) -> None:
    with pytest.raises(ValidationError) as excinfo:
        TerminalServerFrame.model_validate({"type": frame_type})

    assert _errors(excinfo) == [
        ("literal_error", ("type",), "Input should be 'data', 'exit' or 'closed'")
    ]


def test_server_frame_requires_a_type() -> None:
    with pytest.raises(ValidationError) as excinfo:
        TerminalServerFrame.model_validate({})

    assert _errors(excinfo) == [("missing", ("type",), "Field required")]


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        ({"type": "data", "seq": "seven"}, ("int_parsing", ("seq",), _INT_PARSING)),
        ({"type": "data", "seq": 7.5}, ("int_from_float", ("seq",), _INT_FROM_FLOAT)),
        ({"type": "exit", "exit_code": "zero"}, ("int_parsing", ("exit_code",), _INT_PARSING)),
        ({"type": "exit", "exit_code": 1.5}, ("int_from_float", ("exit_code",), _INT_FROM_FLOAT)),
    ],
)
def test_server_frame_refuses_a_non_integer_counter(
    payload: dict[str, object], expected: Expected
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        TerminalServerFrame.model_validate(payload)

    assert _errors(excinfo) == [expected]


@pytest.mark.parametrize(
    ("field", "value"),
    [("data", 3), ("data", ["hi"]), ("reason", 3), ("reason", ["x"])],
)
def test_server_frame_refuses_a_non_string_field(field: str, value: object) -> None:
    with pytest.raises(ValidationError) as excinfo:
        TerminalServerFrame.model_validate({"type": "data", field: value})

    assert _errors(excinfo) == [("string_type", (field,), _STR_TYPE)]


# ------------------------------------------------------------------------------ closed set


@pytest.mark.parametrize(
    ("model", "payload"),
    [
        (TerminalSessionRequest, _session_payload()),
        (TerminalSessionResponse, _response_payload()),
        (TerminalClientFrame, {"type": "input", "data": "ls\n"}),
        (TerminalServerFrame, {"type": "data", "seq": 1, "data": "hi"}),
    ],
)
def test_every_model_refuses_an_unknown_key(
    model: type[BaseModel], payload: dict[str, object]
) -> None:
    """Every model in the module is closed: an undeclared member is refused, not dropped."""
    with pytest.raises(ValidationError) as excinfo:
        model.model_validate({**payload, "undeclared": "x"})

    assert _errors(excinfo) == [("extra_forbidden", ("undeclared",), _EXTRA_FORBIDDEN)]


def test_the_module_exports_the_four_models() -> None:
    assert terminals.__all__ == [
        "TerminalClientFrame",
        "TerminalServerFrame",
        "TerminalSessionRequest",
        "TerminalSessionResponse",
    ]
