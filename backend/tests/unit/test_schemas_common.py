"""Unit tests for the shared paging response models and host-id gate in ``app.schemas.common``.

``PageMeta`` and ``Paginated`` are the cursor-paging contracts every paged listing answers
with (plan 0.7.3: ``{items, next_cursor}``). Like ``HealthComponent`` and the error
envelope in the same module they are closed — ``extra="forbid"`` — so a body carrying a
field the contract does not declare fails validation instead of silently losing it, and a
parametrised ``Paginated[...]`` page keeps that configuration.

``validated_host_id`` is the one gate every host-id path parameter calls: a malformed id
is ``422 invalid_host_id`` with a fixed message that never echoes the rejected text, the
same answer a malformed ``host_ids`` query selection gives (plan 0.7.2, plan 0.7.3).

``validated_stored_text`` and ``validated_text`` are the two stored-text rules: the first is
the byte set no UTF-8 ``text`` column can hold (NUL, DEL and the unpaired surrogates) and is
what a shipped log line is judged by, matching what the agent's tailer replaces or passes; the
second adds the C0 controls a single-line stored value must not carry while still letting TAB
and ESC pass. Both raise ``ValueError`` with the caller's fixed rule text and never echo the
rejected value.
"""

from __future__ import annotations

from dataclasses import FrozenInstanceError

import pytest
from pydantic import BaseModel, ValidationError

from app.schemas.common import (
    AppError,
    AppErrorResponse,
    ErrorCode,
    HealthComponent,
    PageMeta,
    Paginated,
    validated_host_id,
    validated_stored_text,
    validated_text,
)

PAGED_MODELS = [
    pytest.param(PageMeta, {"next_cursor": "cursor-1"}, id="PageMeta"),
    pytest.param(
        Paginated[dict],
        {"items": [{"id": 1}], "next_cursor": "cursor-1"},
        id="Paginated",
    ),
]


@pytest.mark.parametrize(
    ("model", "payload", "expected"),
    [
        pytest.param(PageMeta, {"next_cursor": "cursor-1"}, {"next_cursor": "cursor-1"}),
        pytest.param(
            Paginated[dict],
            {"items": [{"id": 1}], "next_cursor": "cursor-1"},
            {"items": [{"id": 1}], "next_cursor": "cursor-1"},
        ),
    ],
)
def test_paging_models_serialise_exactly_their_declared_fields(
    model: type[BaseModel], payload: dict[str, object], expected: dict[str, object]
) -> None:
    dumped = model.model_validate(payload).model_dump()

    assert dumped == expected
    assert set(dumped) == set(expected)


@pytest.mark.parametrize(("model", "payload"), PAGED_MODELS)
def test_paging_models_refuse_unknown_keys(
    model: type[BaseModel], payload: dict[str, object]
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        model.model_validate({**payload, "__unexpected_key__": 1})

    assert [(error["type"], error["loc"]) for error in excinfo.value.errors()] == [
        ("extra_forbidden", ("__unexpected_key__",))
    ]


def test_page_meta_defaults_next_cursor_to_null() -> None:
    assert PageMeta().model_dump() == {"next_cursor": None}


def test_paginated_requires_items_and_defaults_next_cursor_to_null() -> None:
    page = Paginated[HealthComponent](items=[HealthComponent(ok=True)])

    assert page.model_dump() == {"items": [{"ok": True, "detail": None}], "next_cursor": None}
    with pytest.raises(ValidationError) as excinfo:
        Paginated[HealthComponent].model_validate({"next_cursor": "cursor-1"})

    assert [(error["type"], error["loc"]) for error in excinfo.value.errors()] == [
        ("missing", ("items",))
    ]


def test_a_parametrised_paginated_page_keeps_the_closed_configuration() -> None:
    model = Paginated[HealthComponent]

    assert model.model_config["extra"] == "forbid"
    with pytest.raises(ValidationError) as excinfo:
        model.model_validate({"items": [{"ok": True}], "total": 1})

    assert [(error["type"], error["loc"]) for error in excinfo.value.errors()] == [
        ("extra_forbidden", ("total",))
    ]


# --- AppError HTTP serialisation: the envelope and the Retry-After header (plan 0.7.3)


def test_http_response_renders_the_envelope_and_takes_retry_after_from_details() -> None:
    error = AppError(
        code=ErrorCode.rate_limited,
        message="rate limit exceeded: 5 requests per 60s",
        status_code=429,
        details={"retry_after": 17},
    )

    response = error.http_response()

    assert isinstance(response, AppErrorResponse)
    assert response.status_code == 429
    assert response.headers == {"Retry-After": "17"}
    assert response.body == {
        "error": {
            "code": "rate_limited",
            "message": "rate limit exceeded: 5 requests per 60s",
            "details": {"retry_after": 17},
        }
    }
    assert set(response.body) == {"error"}
    assert set(response.body["error"]) == {"code", "message", "details"}


def test_http_response_without_retry_after_carries_no_retry_after_header() -> None:
    error = AppError(code=ErrorCode.not_found, message="no such host", status_code=404)

    response = error.http_response()

    assert response.status_code == 404
    assert response.headers == {}
    assert response.body == {
        "error": {"code": "not_found", "message": "no such host", "details": {}}
    }


@pytest.mark.parametrize(
    "retry_after",
    [
        pytest.param("17", id="string"),
        pytest.param(17.5, id="float"),
        pytest.param(True, id="bool"),
        pytest.param(False, id="false"),
        pytest.param(-1, id="negative"),
        pytest.param(None, id="null"),
    ],
)
def test_http_response_leaves_a_malformed_retry_after_out_of_the_headers(
    retry_after: object,
) -> None:
    error = AppError(
        code=ErrorCode.rate_limited,
        message="rate limit exceeded",
        status_code=429,
        details={"retry_after": retry_after},
    )

    response = error.http_response()

    assert "Retry-After" not in response.headers
    assert response.headers == {}
    assert response.body["error"]["details"] == {"retry_after": retry_after}


def test_retry_after_zero_is_a_valid_whole_second_header() -> None:
    error = AppError(
        code=ErrorCode.rate_limited,
        message="rate limit exceeded",
        status_code=429,
        details={"retry_after": 0},
    )

    assert error.http_response().headers == {"Retry-After": "0"}


def test_http_response_is_immutable() -> None:
    response = AppError(code=ErrorCode.not_found, message="gone", status_code=404).http_response()

    with pytest.raises(FrozenInstanceError):
        response.status_code = 200  # type: ignore[misc]


# One canonical 26-character uppercase ULID, the shape hosts.id holds (plan 0.7.2).
_CANONICAL_HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"

# Values that cannot name a host: the wrong length, lowercase letters, an excluded
# Crockford letter and a query-fragment breakout, each refused with the same fixed text.
_MALFORMED_HOST_IDS = [
    pytest.param("not-an-ulid", id="not-a-ulid"),
    pytest.param("01ARZ3NDEK", id="too-short"),
    pytest.param("01arz3ndektsv4rrffq69g5fav", id="lowercase"),
    pytest.param("01ARZ3NDEKTSV4RRFFQ69G5FAI", id="excluded-letter"),
    pytest.param('01ARZ3NDEKTSV4RRFFQ69G5FAV" or true', id="injection"),
]


def test_validated_host_id_returns_a_canonical_ulid_unchanged() -> None:
    assert validated_host_id(_CANONICAL_HOST_ID) == _CANONICAL_HOST_ID


@pytest.mark.parametrize("value", _MALFORMED_HOST_IDS)
def test_validated_host_id_refuses_a_malformed_value_with_a_fixed_422_message(
    value: str,
) -> None:
    with pytest.raises(AppError) as excinfo:
        validated_host_id(value)

    error = excinfo.value
    assert error.code is ErrorCode.invalid_host_id
    assert error.status_code == 422
    assert error.message == "host_id must be a 26-character uppercase ULID"
    assert error.details == {}
    assert value not in error.message
    assert value not in str(error.envelope().model_dump())


# The rule text both stored-text gates report, asserted verbatim: the caller's own fixed
# sentence that names the field and never interpolates the rejected value.
_TEXT_RULE = "field must not contain refused text characters"


# Values a UTF-8 ``text`` column holds verbatim and that every stored-text gate accepts: plain
# and multilingual text, a genuine U+FFFD, and the tab and ANSI escape a log line must keep
# (the tailer replaces only NUL, DEL and invalid UTF-8).
_TEXT_VALUES_EVERY_GATE_ACCEPTS = [
    pytest.param("plain text", id="plain"),
    pytest.param("2026-05-04T10:15:30Z INFO app a\tb\tc", id="tab-separated"),
    pytest.param("2026-05-04T10:15:30Z INFO app \x1b[31mred\x1b[0m", id="ansi-escape"),
    pytest.param("café — naïve", id="accented-unicode"),
    pytest.param("deployed 🚀 to web-1", id="astral-emoji"),
    pytest.param("replacement \ufffd character", id="genuine-replacement-char"),
]

# Values only a stored log line may carry: the raw file content a single-line value must
# not hold because a newline or a BEL rewrites what the dashboard renders.
_MULTILINE_AND_BELL_VALUES = [
    pytest.param("two\nlines", id="newline"),
    pytest.param("two\rlines", id="carriage-return"),
    pytest.param("bell\x07", id="bell"),
]

# Values no UTF-8 ``text`` column can hold, refused by both gates: NUL the driver refuses
# outright, DEL and the surrogate code points that no UTF-8 encoding can carry.
_VALUES_NO_TEXT_COLUMN_CAN_HOLD = [
    pytest.param("nul\x00byte", id="nul-byte"),
    pytest.param("del\x7fbyte", id="del"),
    pytest.param("low\ud800surrogate", id="lone-low-surrogate"),
    pytest.param("high\udfffsurrogate", id="lone-high-surrogate"),
]

# The other C0 controls the single-line rule refuses beside the three above. TAB (0x09) and
# ESC (0x1b) are not among them: they pass both rules.
_SINGLE_LINE_ONLY_REFUSED = [
    pytest.param("start\x01of-heading", id="start-of-heading"),
    pytest.param("form\x0cfeed", id="form-feed"),
    pytest.param("unit\x1fseparator", id="unit-separator"),
]


@pytest.mark.parametrize("value", _TEXT_VALUES_EVERY_GATE_ACCEPTS)
def test_both_stored_text_gates_accept_a_tab_an_escape_and_ordinary_unicode(value: str) -> None:
    """TAB and ESC are ordinary stored content for both rules; so is any printable text."""
    assert validated_stored_text(value, _TEXT_RULE) == value
    assert validated_text(value, _TEXT_RULE) == value


@pytest.mark.parametrize("value", _MULTILINE_AND_BELL_VALUES)
def test_stored_text_accepts_a_log_line_the_single_line_rule_refuses(value: str) -> None:
    """A log line is the file's content verbatim: a newline, a CR and a BEL pass it.

    The single-line rule refuses them, because a name, label or version carrying one
    rewrites what the dashboard renders as one line.
    """
    assert validated_stored_text(value, _TEXT_RULE) == value
    with pytest.raises(ValueError, match=_TEXT_RULE):
        validated_text(value, _TEXT_RULE)


@pytest.mark.parametrize("value", _VALUES_NO_TEXT_COLUMN_CAN_HOLD)
def test_both_stored_text_gates_refuse_a_character_no_text_column_can_hold(value: str) -> None:
    """NUL, DEL and a lone surrogate are refused by both rules and never echoed back."""
    for gate in (validated_stored_text, validated_text):
        with pytest.raises(ValueError) as excinfo:
            gate(value, _TEXT_RULE)

        assert str(excinfo.value) == _TEXT_RULE
        assert value not in str(excinfo.value)


@pytest.mark.parametrize("value", _SINGLE_LINE_ONLY_REFUSED)
def test_validated_text_refuses_the_remaining_c0_controls_a_single_line_value_cannot_hold(
    value: str,
) -> None:
    """A single-line value refuses the C0 controls that a stored log line keeps verbatim."""
    assert validated_stored_text(value, _TEXT_RULE) == value
    with pytest.raises(ValueError, match=_TEXT_RULE):
        validated_text(value, _TEXT_RULE)
