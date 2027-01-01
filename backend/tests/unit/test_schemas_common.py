"""Unit tests for the shared paging response models and host-id gate in ``app.schemas.common``.

``PageMeta`` and ``Paginated`` are the cursor-paging contracts every paged listing answers
with (plan 0.7.3: ``{items, next_cursor}``). Like ``HealthComponent`` and the error
envelope in the same module they are closed — ``extra="forbid"`` — so a body carrying a
field the contract does not declare fails validation instead of silently losing it, and a
parametrised ``Paginated[...]`` page keeps that configuration.

``validated_host_id`` is the one gate every host-id path parameter calls: a malformed id
is ``422 invalid_host_id`` with a fixed message that never echoes the rejected text, the
same answer a malformed ``host_ids`` query selection gives (plan 0.7.2, plan 0.7.3).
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
