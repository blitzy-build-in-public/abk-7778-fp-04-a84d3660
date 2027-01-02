"""Unit tests for the discovered-service contracts in ``app.schemas.services``.

The module is the wire contract of ``GET /api/v1/services`` and
``GET /api/v1/services/{id}/health``: a never-probed service reads as ``unknown`` with no
ports, every model refuses keys it does not declare and a status outside the four-value
vocabulary, every timestamp is timezone-aware and normalised to UTC, and a health event's
latency stays whole milliseconds — the unit the agent reports and the INTEGER column
stores — so a fractional value is refused.

``ServiceProbeResult`` is the result contract of the on-demand probe the host Services
screen triggers (plan 0.4.3, 0.7.5), so it is held to the same rules: the agent's
``probe.Result`` shape validates, a missing or out-of-vocabulary status is refused, and
its latency stays whole milliseconds.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import pytest
from pydantic import BaseModel, ValidationError

from app.schemas.services import (
    ServiceHealthEventRead,
    ServiceHealthResponse,
    ServiceProbeResult,
    ServiceRead,
    ServiceWithStatus,
)

FIRST_SEEN = datetime(2026, 3, 1, 9, 30, tzinfo=UTC)
LAST_SEEN = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
CHECKED_AT = datetime(2026, 3, 1, 10, 0, 30, tzinfo=UTC)


def _service_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "id": 7,
        "signature": "redis",
        "display_name": "redis",
        "unit": None,
        "first_seen_at": FIRST_SEEN,
        "last_seen_at": LAST_SEEN,
    }
    row.update(overrides)
    return row


def test_null_unit_row_reads_unknown_with_no_ports() -> None:
    service = ServiceRead.model_validate(_service_row())

    assert service.unit is None
    assert service.status == "unknown"
    assert service.ports == []
    assert service.process is None
    assert service.model_dump()["status"] == "unknown"


def test_a_discovered_service_carries_its_ports_and_status() -> None:
    service = ServiceRead.model_validate(
        _service_row(unit="redis-server.service", status="ok", ports=[6379])
    )

    assert service.unit == "redis-server.service"
    assert service.status == "ok"
    assert service.ports == [6379]


@pytest.mark.parametrize("process", [None, "redis-server"], ids=["unnamed", "named"])
def test_service_read_carries_the_matched_process_name(process: str | None) -> None:
    service = ServiceRead.model_validate(_service_row(process=process))

    assert service.process == process
    assert service.model_dump()["process"] == process


@pytest.mark.parametrize(
    "model",
    [ServiceRead, ServiceWithStatus, ServiceHealthEventRead, ServiceProbeResult],
)
def test_models_refuse_unknown_keys(model: type[BaseModel]) -> None:
    payloads: dict[type[BaseModel], dict[str, object]] = {
        ServiceRead: _service_row(),
        ServiceWithStatus: {
            "service": _service_row(),
            "status": "down",
            "last_check": CHECKED_AT,
        },
        ServiceHealthEventRead: {
            "status": "down",
            "latency_ms": 12,
            "detail": "connect timed out",
            "created_at": CHECKED_AT,
        },
        ServiceProbeResult: {"name": "http", "status": "ok", "latency_ms": 4},
    }
    payload = dict(payloads[model])
    payload["unexpected"] = "value"

    with pytest.raises(ValidationError):
        model.model_validate(payload)


@pytest.mark.parametrize("status", ["healthy", "up", "", "OK"])
def test_models_refuse_a_status_outside_the_vocabulary(status: str) -> None:
    with pytest.raises(ValidationError):
        ServiceRead.model_validate(_service_row(status=status))
    with pytest.raises(ValidationError):
        ServiceWithStatus.model_validate({"service": _service_row(), "status": status})
    with pytest.raises(ValidationError):
        ServiceHealthEventRead.model_validate({"status": status, "created_at": CHECKED_AT})
    with pytest.raises(ValidationError):
        ServiceProbeResult.model_validate({"name": "http", "status": status})


@pytest.mark.parametrize("field", ["first_seen_at", "last_seen_at"])
def test_service_read_rejects_a_naive_timestamp(field: str) -> None:
    with pytest.raises(ValidationError, match="timezone-aware"):
        ServiceRead.model_validate(_service_row(**{field: datetime(2026, 3, 1, 9, 30)}))


def test_service_with_status_rejects_a_naive_last_check() -> None:
    with pytest.raises(ValidationError, match="timezone-aware"):
        ServiceWithStatus.model_validate(
            {"service": _service_row(), "status": "ok", "last_check": datetime(2026, 3, 1, 10, 0)}
        )


def test_health_event_rejects_a_naive_created_at() -> None:
    with pytest.raises(ValidationError, match="timezone-aware"):
        ServiceHealthEventRead.model_validate(
            {"status": "ok", "created_at": datetime(2026, 3, 1, 10, 0)}
        )


def test_aware_offsets_normalise_to_utc() -> None:
    plus_two = timezone(timedelta(hours=2))
    service = ServiceRead.model_validate(
        _service_row(
            first_seen_at=datetime(2026, 3, 1, 11, 30, tzinfo=plus_two),
            last_seen_at=datetime(2026, 3, 1, 12, 0, tzinfo=plus_two),
        )
    )
    assert service.first_seen_at == FIRST_SEEN
    assert service.first_seen_at.tzinfo is UTC
    assert service.last_seen_at == LAST_SEEN
    assert service.last_seen_at.tzinfo is UTC

    health = ServiceWithStatus.model_validate(
        {
            "service": _service_row(),
            "status": "ok",
            "last_check": datetime(2026, 3, 1, 12, 0, 30, tzinfo=plus_two),
        }
    )
    assert health.last_check == CHECKED_AT
    assert health.last_check is not None
    assert health.last_check.tzinfo is UTC

    event = ServiceHealthEventRead.model_validate(
        {"status": "ok", "created_at": datetime(2026, 3, 1, 12, 0, 30, tzinfo=plus_two)}
    )
    assert event.created_at == CHECKED_AT
    assert event.created_at.tzinfo is UTC


def test_service_health_response_defaults_to_an_empty_event_list() -> None:
    assert ServiceHealthResponse().model_dump() == {"events": []}

    response = ServiceHealthResponse(
        events=[
            ServiceHealthEventRead.model_validate(
                {
                    "status": "down",
                    "latency_ms": None,
                    "detail": "connection refused",
                    "created_at": CHECKED_AT,
                }
            )
        ]
    )
    assert len(response.events) == 1
    assert response.events[0].latency_ms is None
    assert response.events[0].detail == "connection refused"


def test_a_stored_latency_round_trips_as_whole_milliseconds() -> None:
    event = ServiceHealthEventRead.model_validate(
        {"status": "ok", "latency_ms": 4, "created_at": CHECKED_AT}
    )

    assert event.latency_ms == 4
    assert isinstance(event.latency_ms, int)
    assert event.model_dump()["latency_ms"] == 4
    assert '"latency_ms":4' in event.model_dump_json()


@pytest.mark.parametrize(
    ("model", "payload"),
    [
        (ServiceHealthEventRead, {"status": "ok", "latency_ms": 12.5, "created_at": CHECKED_AT}),
        (ServiceProbeResult, {"name": "http", "status": "ok", "latency_ms": 12.5}),
    ],
    ids=["health_event", "probe_result"],
)
def test_a_latency_that_is_not_a_whole_millisecond_is_refused(
    model: type[BaseModel], payload: dict[str, object]
) -> None:
    with pytest.raises(ValidationError):
        model.model_validate(payload)


def test_a_probe_result_round_trips_the_agent_result() -> None:
    result = ServiceProbeResult.model_validate({"name": "http", "status": "ok", "latency_ms": 4})

    assert result.name == "http"
    assert result.status == "ok"
    assert result.latency_ms == 4
    assert isinstance(result.latency_ms, int)
    # The agent leaves Detail empty for a healthy check, so the field is absent there.
    assert result.detail is None
    assert result.model_dump() == {
        "name": "http",
        "status": "ok",
        "latency_ms": 4,
        "detail": None,
    }
    assert '"latency_ms":4' in result.model_dump_json()


@pytest.mark.parametrize(
    ("status", "detail"),
    [("degraded", "http_404"), ("down", "connect timed out")],
    ids=["degraded", "down"],
)
def test_a_probe_result_carries_the_failure_code_of_an_unhealthy_check(
    status: str, detail: str
) -> None:
    result = ServiceProbeResult.model_validate(
        {"name": "tcp", "status": status, "latency_ms": 0, "detail": detail}
    )

    assert result.status == status
    assert result.latency_ms == 0
    assert result.detail == detail


def test_a_probe_result_without_a_status_is_refused() -> None:
    with pytest.raises(ValidationError):
        ServiceProbeResult.model_validate({"name": "http", "latency_ms": 4})


def test_a_probe_result_may_report_no_measurement() -> None:
    result = ServiceProbeResult.model_validate({"name": "process", "status": "down"})

    assert result.latency_ms is None
    assert result.detail is None
