"""Unit tests for the host-action audit read contract in ``app.schemas.audit``.

``HostActionRead`` mirrors a ``host_actions`` row one field at a time (plan 0.7.2): the two
argument columns are NOT NULL, so ``args_summary`` and ``args_digest`` are required strings,
while the joined ``host_name``, the actor fields and the duration a still-running action has not
recorded yet stay nullable. The 500-character bound on the summary lives on the column's CHECK
constraint rather than on the response model, so a stored row longer than that still renders
instead of turning the audit listing into a response-validation 500. The model is asserted on
directly: FastAPI serialises responses through the same pydantic validation exercised here.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from app.schemas.audit import HostActionRead

NOW = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
OPTIONAL_FIELDS = ("host_name", "user_id", "user_email", "error", "duration_ms")
REQUIRED_ARGUMENT_FIELDS = ("args_summary", "args_digest")


def _row_payload(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "id": 7,
        "host_id": HOST_ID,
        "host_name": None,
        "user_id": None,
        "user_email": None,
        "action": "container.restart",
        "args_summary": "container=web-1 (a1b2c3d4)",
        "args_digest": "0" * 64,
        "result": "ok",
        "error": None,
        "started_at": NOW,
        "duration_ms": None,
    }
    payload.update(overrides)
    return payload


def test_row_with_every_optional_field_null_validates_and_round_trips() -> None:
    row = HostActionRead.model_validate(_row_payload())

    for field in OPTIONAL_FIELDS:
        assert getattr(row, field) is None

    assert row.model_dump() == _row_payload()
    dumped = json.loads(row.model_dump_json())
    assert dumped["host_id"] == HOST_ID
    assert dumped["started_at"] == "2026-03-01T10:00:00Z"
    assert set(dumped) == set(_row_payload())


@pytest.mark.parametrize(
    ("field", "value"),
    [
        pytest.param("host_name", None, id="host_name-absent"),
        pytest.param("host_name", "sim-a", id="host_name-joined"),
        pytest.param("duration_ms", None, id="duration_ms-running"),
        pytest.param("duration_ms", 1_250, id="duration_ms-finished"),
        pytest.param("duration_ms", 0, id="duration_ms-instant"),
    ],
)
def test_host_name_and_duration_ms_accept_null_and_values(field: str, value: object) -> None:
    row = HostActionRead.model_validate(_row_payload(**{field: value}))

    assert getattr(row, field) == value
    assert row.model_dump()[field] == value


def test_a_full_row_round_trips_with_a_human_actor() -> None:
    payload = _row_payload(
        host_name="sim-a",
        user_id=3,
        user_email="ops@fleetview.test",
        action="terminal.session",
        result="denied",
        error="forbidden",
        duration_ms=4_200,
    )

    row = HostActionRead.model_validate(payload)

    assert row.model_dump() == payload
    assert json.loads(row.model_dump_json())["user_email"] == "ops@fleetview.test"


@pytest.mark.parametrize("field", REQUIRED_ARGUMENT_FIELDS)
def test_an_absent_argument_field_is_rejected(field: str) -> None:
    payload = _row_payload()
    del payload[field]

    with pytest.raises(ValidationError) as excinfo:
        HostActionRead.model_validate(payload)

    assert [(error["type"], error["loc"]) for error in excinfo.value.errors()] == [
        ("missing", (field,))
    ]


@pytest.mark.parametrize("field", REQUIRED_ARGUMENT_FIELDS)
def test_a_null_argument_field_is_rejected(field: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        HostActionRead.model_validate(_row_payload(**{field: None}))

    assert [(error["type"], error["loc"]) for error in excinfo.value.errors()] == [
        ("string_type", (field,))
    ]


def test_an_over_long_stored_args_summary_still_renders() -> None:
    summary = "x" * 501

    row = HostActionRead.model_validate(_row_payload(args_summary=summary))

    assert row.args_summary == summary
    assert row.model_dump()["args_summary"] == summary


def test_unknown_keys_are_refused() -> None:
    with pytest.raises(ValidationError) as excinfo:
        HostActionRead.model_validate(_row_payload(args="container=web-1"))

    assert [(error["type"], error["loc"]) for error in excinfo.value.errors()] == [
        ("extra_forbidden", ("args",))
    ]


def test_a_row_object_exposing_attributes_validates() -> None:
    payload = _row_payload(host_name="sim-a", user_id=3, user_email="ops@fleetview.test")
    row_object = SimpleNamespace(**payload)

    row = HostActionRead.model_validate(row_object)

    assert row.model_dump() == payload
