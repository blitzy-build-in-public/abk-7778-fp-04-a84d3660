"""Unit tests for the system and notification-channel contracts in ``app.schemas.system``.

Two bodies are covered: ``GET /api/v1/settings/channels``, whose serialised keys are exactly
the fields plan 0.4.7 fixes — ``from`` on the email member and nothing else — and
``GET /api/v1/system/health``, whose five components are all required and whose ``workers``
member carries the per-job outcomes of plan 0.7.4.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from app.schemas.common import HealthComponent
from app.schemas.system import (
    ChannelStatus,
    EmailChannelStatus,
    HealthReport,
    SlackChannelStatus,
    WorkersHealth,
    WorkerStatus,
)

NOW = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)


def _health_dict() -> dict[str, object]:
    return {
        "database": {"ok": True, "detail": None},
        "influx": {"ok": False, "detail": "storage_unavailable"},
        "agent_channels": {"ok": True, "detail": "3 connected"},
        "workers": {"ok": True, "detail": None, "jobs": []},
        "static_bundle": {"ok": True, "detail": None},
    }


def test_channel_status_serialises_the_email_sender_under_from() -> None:
    status = ChannelStatus(
        email=EmailChannelStatus(enabled=True, from_="alerts@example.com"),
        slack=SlackChannelStatus(enabled=False),
    )
    dumped = status.model_dump(by_alias=True)

    assert dumped == {
        "email": {"enabled": True, "from": "alerts@example.com"},
        "slack": {"enabled": False},
    }
    assert set(dumped) == {"email", "slack"}
    email = dumped["email"]
    assert isinstance(email, dict)
    assert set(email) == {"enabled", "from"}
    slack = dumped["slack"]
    assert isinstance(slack, dict)
    assert set(slack) == {"enabled"}


def test_email_channel_status_without_a_sender_serialises_from_as_null() -> None:
    dumped = EmailChannelStatus(enabled=True, from_=None).model_dump(by_alias=True)

    assert dumped == {"enabled": True, "from": None}
    assert set(dumped) == {"enabled", "from"}


def test_slack_channel_status_refuses_any_field_beyond_enabled() -> None:
    with pytest.raises(ValidationError):
        SlackChannelStatus.model_validate({"enabled": True, "url": "https://hooks.slack.com/x"})
    with pytest.raises(ValidationError):
        SlackChannelStatus.model_validate({"enabled": True, "channel": "#ops"})


def test_email_channel_status_refuses_smtp_credentials_and_host_fields() -> None:
    for extra in (
        {"host": "smtp.example.com"},
        {"port": 587},
        {"username": "alerts"},
        {"password": "secret"},
    ):
        with pytest.raises(ValidationError):
            EmailChannelStatus.model_validate({"enabled": True, "from": None, **extra})


def test_email_channel_status_accepts_the_local_relay_sender_and_rejects_junk() -> None:
    local = EmailChannelStatus(enabled=True, from_="alerts@fleetview.local")
    assert local.from_ == "alerts@fleetview.local"
    assert local.model_dump(by_alias=True) == {
        "enabled": True,
        "from": "alerts@fleetview.local",
    }

    with pytest.raises(ValidationError):
        EmailChannelStatus(enabled=True, from_="not-an-email")


def test_health_component_refuses_unknown_keys() -> None:
    for extra in (
        {"dsn": "postgresql+asyncpg://postgres:5432/fleetview"},
        {"url": "http://influxdb:8086"},
    ):
        with pytest.raises(ValidationError):
            HealthComponent(ok=True, detail=None, **extra)
        with pytest.raises(ValidationError):
            HealthComponent.model_validate({"ok": True, "detail": None, **extra})

    assert HealthComponent(ok=True, detail=None).model_dump() == {"ok": True, "detail": None}


def test_workers_health_inherits_the_closed_configuration_of_health_component() -> None:
    assert HealthComponent.model_config["extra"] == "forbid"
    assert WorkersHealth.model_config["extra"] == "forbid"
    with pytest.raises(ValidationError):
        WorkersHealth.model_validate({"ok": True, "detail": None, "dsn": "postgres://x"})


def test_health_report_requires_all_five_components() -> None:
    report = HealthReport.model_validate(_health_dict())
    assert report.database == HealthComponent(ok=True, detail=None)
    assert report.influx.ok is False
    assert report.influx.detail == "storage_unavailable"
    assert report.agent_channels.detail == "3 connected"
    assert isinstance(report.workers, WorkersHealth)
    assert report.static_bundle.ok is True

    for component in ("database", "influx", "agent_channels", "workers", "static_bundle"):
        incomplete = _health_dict()
        del incomplete[component]
        with pytest.raises(ValidationError):
            HealthReport.model_validate(incomplete)


def test_health_report_refuses_a_plain_component_for_workers() -> None:
    payload = _health_dict()
    payload["workers"] = HealthComponent(ok=True, detail=None)

    with pytest.raises(ValidationError):
        HealthReport.model_validate(payload)

    with pytest.raises(ValidationError):
        HealthReport(
            database=HealthComponent(ok=True),
            influx=HealthComponent(ok=True),
            agent_channels=HealthComponent(ok=True),
            workers=HealthComponent(ok=True),  # type: ignore[arg-type]
            static_bundle=HealthComponent(ok=True),
        )


def test_worker_status_accepts_job_and_the_name_alias_and_dumps_job() -> None:
    by_job = WorkerStatus(job="retention", last_run_at=NOW)
    assert by_job.job == "retention"
    assert by_job.model_dump()["job"] == "retention"
    assert set(by_job.model_dump()) == {"job", "last_run_at", "last_error"}

    by_name = WorkerStatus(name="retention", last_run_at=NOW, last_error="boom")
    assert by_name.job == "retention"
    assert by_name.model_dump() == {
        "job": "retention",
        "last_run_at": NOW,
        "last_error": "boom",
    }


def test_worker_status_rejects_a_naive_last_run_at() -> None:
    with pytest.raises(ValidationError, match="timezone-aware"):
        WorkerStatus(job="retention", last_run_at=datetime(2026, 3, 1, 10, 0))


def test_workers_health_refuses_unknown_keys_and_requires_a_list_of_jobs() -> None:
    with pytest.raises(ValidationError):
        WorkersHealth.model_validate({"ok": True, "unexpected": "value"})
    with pytest.raises(ValidationError):
        WorkersHealth.model_validate({"ok": True, "jobs": ["retention"]})
