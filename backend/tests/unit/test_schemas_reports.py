"""Unit tests for the SLA-report contracts in ``app.schemas.reports``.

``GET /api/v1/reports/sla`` reports the window it was computed over, and the dashboard's
``SlaWindow`` interface closes that window at ``from`` and ``to``. These tests pin the
closed window: an empty object or a missing bound is rejected rather than serialised, the
reserved ``from`` key is emitted under its wire spelling and never as ``from_``, and a
report that names no window cannot be built.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from app.schemas.reports import SlaHostReport, SlaReportResponse, SlaWindow

WINDOW_FROM = datetime(2026, 3, 1, 9, 0, tzinfo=UTC)
WINDOW_TO = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
WINDOW_FROM_ISO = "2026-03-01T09:00:00Z"
WINDOW_TO_ISO = "2026-03-01T10:00:00Z"
WINDOW_KEYS = ("from", "to")


def _window(**overrides: object) -> dict[str, object]:
    window: dict[str, object] = {"from": WINDOW_FROM, "to": WINDOW_TO}
    window.update(overrides)
    return window


def _fleet() -> dict[str, object]:
    return {
        "available_seconds": 3540.0,
        "total_seconds": 3600.0,
        "downtime_seconds": 60.0,
        "availability_percent": 98.33333333333333,
        "incident_count": 1,
        "incident_downtime_seconds": 0.0,
        "host_count": 1,
        "hosts_below_target": 1,
        "mtta_seconds": 12.0,
        "mttr_seconds": None,
    }


def _report(**overrides: object) -> dict[str, object]:
    report: dict[str, object] = {
        "per_host": [],
        "fleet": _fleet(),
        "incidents": [],
        "window": _window(),
        "target": 99.9,
    }
    report.update(overrides)
    return report


def test_an_empty_window_is_rejected() -> None:
    with pytest.raises(ValidationError):
        SlaWindow.model_validate({})
    with pytest.raises(ValidationError):
        SlaReportResponse.model_validate(_report(window={}))


@pytest.mark.parametrize("key", WINDOW_KEYS)
def test_every_window_bound_is_required(key: str) -> None:
    incomplete = _window()
    del incomplete[key]

    with pytest.raises(ValidationError):
        SlaWindow.model_validate(incomplete)
    with pytest.raises(ValidationError):
        SlaReportResponse.model_validate(_report(window=incomplete))


def test_an_unknown_key_inside_the_window_is_rejected() -> None:
    with pytest.raises(ValidationError):
        SlaWindow.model_validate(_window(seconds=3600.0))
    with pytest.raises(ValidationError):
        SlaReportResponse.model_validate(_report(window=_window(seconds=3600.0)))


def test_the_window_accepts_the_wire_keys_and_the_attribute_spelling() -> None:
    from_wire = SlaWindow.model_validate(_window())
    from_attribute = SlaWindow(from_=WINDOW_FROM, to=WINDOW_TO)

    assert from_wire == from_attribute
    assert from_wire.from_ == WINDOW_FROM
    assert from_wire.to == WINDOW_TO


@pytest.mark.parametrize("key", WINDOW_KEYS)
def test_the_window_rejects_a_naive_timestamp(key: str) -> None:
    with pytest.raises(ValidationError, match="timezone-aware"):
        SlaWindow.model_validate(_window(**{key: datetime(2026, 3, 1, 9, 0)}))


def test_the_window_dumps_under_from_and_never_from_underscore() -> None:
    dumped = SlaWindow.model_validate(_window()).model_dump(by_alias=True)

    assert set(dumped) == set(WINDOW_KEYS)
    assert "from_" not in dumped
    assert dumped == {"from": WINDOW_FROM, "to": WINDOW_TO}


def test_a_report_requires_its_window() -> None:
    payload = _report()
    del payload["window"]

    with pytest.raises(ValidationError):
        SlaReportResponse.model_validate(payload)
    with pytest.raises(ValidationError):
        SlaReportResponse.model_validate(_report(window=None))


def test_a_valid_report_serialises_the_window_with_iso_from_and_to() -> None:
    report = SlaReportResponse.model_validate(_report())

    assert report.window == SlaWindow(from_=WINDOW_FROM, to=WINDOW_TO)
    dumped = report.model_dump(by_alias=True)
    assert set(dumped) == {"per_host", "fleet", "incidents", "window", "target"}
    assert dumped["window"] == {"from": WINDOW_FROM, "to": WINDOW_TO}

    serialised = json.loads(report.model_dump_json(by_alias=True))
    assert serialised["window"] == {"from": WINDOW_FROM_ISO, "to": WINDOW_TO_ISO}


def test_incident_downtime_defaults_to_zero_and_is_serialised_on_both_rows() -> None:
    report = SlaReportResponse.model_validate(_report())

    assert report.fleet.incident_downtime_seconds == 0.0
    assert "incident_downtime_seconds" in report.model_dump(by_alias=True)["fleet"]

    host = SlaHostReport(
        host_id="01ARZ3NDEKTSV4RRFFQ69G5FAV",
        host_name="web-1",
        available_seconds=3600.0,
        total_seconds=3600.0,
        availability_percent=100.0,
        downtime_seconds=0.0,
        incident_count=0,
    )
    assert host.incident_downtime_seconds == 0.0
    assert host.model_dump()["incident_downtime_seconds"] == 0.0
