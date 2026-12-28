"""Unit tests for the availability-interval contracts in ``app.schemas.uptime``.

``GET /api/v1/uptime`` answers ``{intervals, totals}`` (plan 0.7.3) and the dashboard's
``UptimeTotals`` interface closes ``totals`` at four required numbers. These tests pin that
the server can no longer serialise ``{}`` in its place, silently accept a misspelt key, or
build a response that omits the totals block at all.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from app.schemas.uptime import UptimeResponse, UptimeTotals

STARTED_AT = datetime(2026, 3, 1, 9, 0, tzinfo=UTC)
ENDED_AT = datetime(2026, 3, 1, 9, 30, tzinfo=UTC)
HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
TOTALS_KEYS = ("up_seconds", "down_seconds", "total_seconds", "availability_percent")


def _totals(**overrides: object) -> dict[str, object]:
    totals: dict[str, object] = {
        "up_seconds": 1740.0,
        "down_seconds": 60.0,
        "total_seconds": 1800.0,
        "availability_percent": 96.66666666666667,
    }
    totals.update(overrides)
    return totals


def _interval() -> dict[str, object]:
    return {
        "id": 11,
        "host_id": HOST_ID,
        "status": "down",
        "started_at": STARTED_AT,
        "ended_at": ENDED_AT,
        "reason": "agent_silent",
    }


def _response(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {"intervals": [_interval()], "totals": _totals()}
    payload.update(overrides)
    return payload


def test_an_empty_totals_object_is_rejected() -> None:
    with pytest.raises(ValidationError):
        UptimeTotals.model_validate({})
    with pytest.raises(ValidationError):
        UptimeResponse.model_validate(_response(totals={}))


@pytest.mark.parametrize("key", TOTALS_KEYS)
def test_every_totals_key_is_required(key: str) -> None:
    incomplete = _totals()
    del incomplete[key]

    with pytest.raises(ValidationError):
        UptimeTotals.model_validate(incomplete)
    with pytest.raises(ValidationError):
        UptimeResponse.model_validate(_response(totals=incomplete))


def test_an_unknown_key_inside_totals_is_rejected() -> None:
    with pytest.raises(ValidationError):
        UptimeTotals.model_validate(_totals(availabilty_percent=42.0))
    with pytest.raises(ValidationError):
        UptimeResponse.model_validate(_response(totals=_totals(extra_seconds=1.0)))


def test_a_valid_totals_object_round_trips_with_exactly_four_keys() -> None:
    totals = UptimeTotals.model_validate(_totals())

    assert totals.up_seconds == 1740.0
    assert totals.down_seconds == 60.0
    assert totals.total_seconds == 1800.0
    assert totals.availability_percent == 96.66666666666667
    dumped = totals.model_dump()
    assert set(dumped) == set(TOTALS_KEYS)
    assert dumped == _totals()


def test_uptime_response_requires_the_totals_block() -> None:
    with pytest.raises(ValidationError):
        UptimeResponse.model_validate({"intervals": []})
    with pytest.raises(ValidationError):
        UptimeResponse.model_validate(_response(totals=None))
    with pytest.raises(ValidationError):
        UptimeResponse()


def test_a_valid_uptime_response_serialises_the_four_totals_keys() -> None:
    response = UptimeResponse.model_validate(_response())

    assert response.totals == UptimeTotals.model_validate(_totals())
    dumped = response.model_dump()
    assert set(dumped) == {"intervals", "totals"}
    totals = dumped["totals"]
    assert isinstance(totals, dict)
    assert set(totals) == set(TOTALS_KEYS)

    serialised = json.loads(response.model_dump_json())
    assert set(serialised["totals"]) == set(TOTALS_KEYS)
