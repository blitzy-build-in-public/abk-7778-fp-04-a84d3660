"""Integration tests for the alert-rule, override, instance and queue-action API.

This module proves the HTTP surface plan 0.7.3 publishes for alerting against a real
PostgreSQL 17 instance: ``GET/POST /api/v1/alert-rules``, ``PATCH /api/v1/alert-rules/{id}``,
``PUT /api/v1/alert-rules/{id}/overrides/{host_id}``, ``GET /api/v1/alerts`` with its
``state``, ``host_id`` and ``from``/``to`` filters, and the three operator actions
``POST /api/v1/alerts/{id}/ack``, ``/resolve`` and ``/silence``.

**Nothing on this path is faked.** The routers, ``app.services.alerting`` (breach counting,
the ``pending`` → ``firing`` → ``acknowledged`` → ``resolved`` machine, the ``alert_events``
rows and the notification enqueue), ``app.schemas.alerts``, ``app.security.allowlist`` and
the constraints the migrations created are all the product's own. Instances are opened the
way ingest opens them — by posting breaching reports to ``POST /api/v1/agent/reports`` — so
``app.services.ingest`` drives the evaluator for real. The pure state machine is covered
separately in ``tests/unit/test_alerting_state_machine.py``; what this module adds is the
API contract and the database constraints behind it:

* the four request-named defaults of plan 0.4.6 (CPU ``gt 90 %``, disk ``gt 85 %``, memory
  ``gt 95 %``, ``process.present`` ``absent``) and their two-breach, one-hour-repeat
  defaults;
* the per-host override upsert on ``(rule_id, host_id)`` and the effective rule that
  results;
* the API-layer validators of plan 0.7.2 — an ``absent`` rule needs a target, the ``email``
  channel needs recipients, the breach count, repeat interval and per-unit threshold bounds
  hold, recipients parse, and a silence expiry lies in the future;
* the one-open-instance-per-``(host_id, rule_id, target)`` partial unique index
  (``uq_alert_instances_open``, revision 0003), the per-mount disk key with ``tmpfs``
  excluded, the rule that a silenced instance stays visible while nothing is enqueued, and
  the rule that every transition writes one ``alert_events`` row.

It is also where ``app/services/alerting.py`` and ``app/schemas/alerts.py`` are exercised
through the API for plan 0.14.2.

**Time is fixed rather than read.** The alert routes call the service without a ``now``, so
``app.services.alerting._moment`` reads the process clock and no injected clock reaches
them. This module therefore reads no clock at all: silence expiry and window bounds are
:data:`_FAR_PAST` and :data:`_FAR_FUTURE`, which lie before and after any plausible run
date, so no assertion depends on when the suite runs and no case can flake at a minute
boundary. Timestamps the server stamps itself (``started_at``, ``acknowledged_at``,
``resolved_at``) are asserted for presence and for surviving the transition, never for a
value.

**Recipients are reserved-domain addresses.** Every recipient literal is on ``.test``,
which cannot reach a mailbox, and no body here carries a webhook URL or a credential:
plan 0.4.7 keeps the SMTP relay and the Slack endpoint in process environment, and no
alert schema has a member that could carry one.

**Delivery is not proved here.** Email and Slack attempts belong to
``tests/unit/test_notifications.py`` and the end-to-end proof to ``tests/e2e/test_alerting.py``.
What is asserted is one database fact — a silenced instance enqueues no
``notification_deliveries`` row while an identical, unsilenced instance does.

Plan 0.9.2 puts escalation policies, on-call schedules, grouping, inhibition rules and
maintenance windows out of scope, and nothing here assumes any of them: silencing an
instance suppresses its delivery only, and its host still counts its downtime in the SLA
report.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import session as db_session_module
from app.db.models import (
    AlertEvent,
    AlertInstance,
    AlertRule,
    AlertRuleOverride,
    NotificationDelivery,
)
from app.schemas.alerts import (
    AlertInstanceRead,
    AlertRuleOverrideRead,
    AlertRuleRead,
    AlertRuleWithOverrides,
    AlertWithContext,
)
from app.services import alerting
from tests.conftest import agent_headers

pytestmark = pytest.mark.integration

# Two instants that sit before and after any plausible run date, so a silence expiry or an
# alert window can be expressed without reading the process clock. Both are aware UTC, as
# every timestamp this API accepts or emits is (plan 0.7.2).
_FAR_PAST = datetime(2000, 1, 1, tzinfo=UTC)
_FAR_FUTURE = datetime(2099, 1, 1, tzinfo=UTC)

# Reserved-domain recipient addresses: RFC 6761 reserves ``.test``, so neither can name a
# real mailbox and neither can be mistaken for a live contact.
_RECIPIENT = "ops@example.test"
_SECOND_RECIPIENT = "sre@example.test"

# The exact member sets the dashboard reads off each response, taken from the schemas
# themselves so a model that grows a member fails here instead of silently changing the
# wire shape the screens parse.
_RULE_KEYS = frozenset(AlertRuleRead.model_fields)
_OVERRIDE_KEYS = frozenset(AlertRuleOverrideRead.model_fields)
_RULE_WITH_OVERRIDES_KEYS = frozenset(AlertRuleWithOverrides.model_fields)
_INSTANCE_KEYS = frozenset(AlertInstanceRead.model_fields)
_ALERT_ROW_KEYS = frozenset(AlertWithContext.model_fields)

# The uniform error envelope of plan 0.7.3 and the three members its ``error`` object has.
_ENVELOPE_KEYS = frozenset({"error"})
_ERROR_KEYS = frozenset({"code", "message", "details"})


# -------------------------------------------------------------------------------- helpers


def _iso(moment: datetime) -> str:
    """Render an instant as the ISO-8601 string a window or silence parameter takes."""
    return moment.astimezone(UTC).isoformat()


def _parse(raw: str) -> datetime:
    """Parse an ISO-8601 timestamp the API emitted back into an aware instant."""
    return datetime.fromisoformat(raw.replace("Z", "+00:00"))


def _error(response: httpx.Response) -> dict[str, Any]:
    """Return the envelope's ``error`` object, holding ``response`` to the wire shape.

    Every failure of this API answers ``{"error": {"code", "message", "details"}}`` with
    all three members present, so a response that drifts from that shape fails here rather
    than in a later assertion that only reads one key.
    """
    body = response.json()
    assert set(body) == _ENVELOPE_KEYS, f"not the uniform envelope: {body!r}"
    error = body["error"]
    assert isinstance(error, dict) and set(error) == _ERROR_KEYS, f"bad error object: {error!r}"
    assert isinstance(error["code"], str) and error["code"]
    assert isinstance(error["message"], str) and error["message"].strip()
    assert isinstance(error["details"], dict)
    return dict(error)


def _assert_validation_refusal(response: httpx.Response, *, status: int = 422) -> dict[str, str]:
    """Hold a refusal to ``validation_error`` at ``status`` and return its field map.

    The plan does not fix the status of every refusal, so the caller passes the one the
    route publishes; what is fixed is the envelope code and the shape of ``details`` — a
    rejected request names the field it is about under ``details["fields"]``.
    """
    assert response.status_code == status, f"{response.status_code}: {response.text}"
    error = _error(response)
    assert error["code"] == "validation_error", error
    fields = error["details"].get("fields")
    assert isinstance(fields, dict) and fields, f"the refusal named no field: {error!r}"
    return {str(name): str(message) for name, message in fields.items()}


async def _scalar(query: Any) -> Any:
    """Run one aggregate query through ``app.db.session.session_scope()``.

    ``app_instance`` points ``session_scope`` at the test's session, so a count taken this
    way reads exactly the rows the requests wrote, through the factory the product's own
    code opens sessions with.
    """
    async with db_session_module.session_scope() as session:
        return (await session.execute(query)).scalar_one()


async def _row_count(model: type[Any]) -> int:
    """Return how many rows ``model`` holds, for the "nothing was written" assertions."""
    return int(await _scalar(select(func.count()).select_from(model)))


def _reload(session: AsyncSession) -> None:
    """Detach the session's cached rows so the next read answers from the database.

    The fixture layer hands every request the test's one ``AsyncSession``, while the
    product opens a fresh session per request (``app.db.session.get_session``). A
    relationship loaded before a write therefore stays stale in-process where production
    would re-read it, so a test that reads a row back after changing it clears the
    identity map first; the assertion then proves the stored state rather than the
    session's copy. ``expunge_all`` rather than ``expire_all``: expiring would leave the
    rows the test still holds needing a lazy refresh the async session cannot perform.
    """
    session.expunge_all()


async def _open_instance_count(host_id: str, rule_id: int, target: str = "") -> int:
    """Count the non-resolved instances of one ``(host, rule, target)`` triple."""
    query = (
        select(func.count())
        .select_from(AlertInstance)
        .where(
            AlertInstance.host_id == host_id,
            AlertInstance.rule_id == rule_id,
            AlertInstance.target == target,
            AlertInstance.state != "resolved",
        )
    )
    return int(await _scalar(query))


async def _delivery_count(instance_id: int) -> int:
    """Count the ``notification_deliveries`` rows an instance has enqueued."""
    query = (
        select(func.count())
        .select_from(NotificationDelivery)
        .where(NotificationDelivery.instance_id == instance_id)
    )
    return int(await _scalar(query))


async def _events(instance_id: int) -> list[tuple[str, int | None, float | None]]:
    """Return ``(event_type, actor, value)`` for an instance's timeline, oldest first.

    This is how the timeline is proved without reading the realtime hub: every transition
    the state machine takes writes exactly one ``alert_events`` row (plan 0.4.6, 0.7.2).
    """
    query = select(AlertEvent).where(AlertEvent.instance_id == instance_id).order_by(AlertEvent.id)
    async with db_session_module.session_scope() as session:
        rows = (await session.execute(query)).scalars().all()
        return [(str(row.event_type), row.actor, row.value) for row in rows]


async def _event_types(instance_id: int) -> list[str]:
    """Return just the event types of an instance's timeline, oldest first."""
    return [event_type for event_type, _actor, _value in await _events(instance_id)]


def _rule_body(**overrides: Any) -> dict[str, Any]:
    """Return a valid ``POST /alert-rules`` body, with ``overrides`` applied.

    Only the members a caller must decide are set: ``consecutive_breaches``, ``severity``,
    ``repeat_interval_seconds``, ``enabled`` and ``target`` are left out so a create that
    uses this body exercises the plan's defaults rather than restating them.
    """
    body: dict[str, Any] = {
        "name": "cpu-high",
        "metric": "cpu.usage_total",
        "comparison": "gt",
        "threshold": 90.0,
        "unit": "%",
        "channels": ["email"],
        "channel_config": {"recipients": [_RECIPIENT]},
    }
    body.update(overrides)
    return body


async def _create_rule(
    client: httpx.AsyncClient, headers: Mapping[str, str], **overrides: Any
) -> dict[str, Any]:
    """Create one rule through ``POST /alert-rules`` and return the rule it answers."""
    response = await client.post(
        "/api/v1/alert-rules", json=_rule_body(**overrides), headers=headers
    )
    assert response.status_code == 201, f"{response.status_code}: {response.text}"
    wrapper = response.json()
    assert set(wrapper) == {"rule"}, wrapper
    rule: dict[str, Any] = wrapper["rule"]
    assert set(rule) == _RULE_KEYS, rule
    return rule


async def _alerts(
    client: httpx.AsyncClient, headers: Mapping[str, str], **params: Any
) -> list[dict[str, Any]]:
    """Read ``GET /alerts`` and hold every row to the ``{instance, rule, host}`` shape."""
    response = await client.get("/api/v1/alerts", params=params, headers=headers)
    assert response.status_code == 200, f"{response.status_code}: {response.text}"
    rows: list[dict[str, Any]] = response.json()
    for row in rows:
        assert set(row) == _ALERT_ROW_KEYS, row
        assert set(row["instance"]) == _INSTANCE_KEYS, row["instance"]
        assert set(row["rule"]) == _RULE_KEYS, row["rule"]
        assert isinstance(row["host"], dict) and row["host"]["id"]
    return rows


async def _caller_id(client: httpx.AsyncClient, headers: Mapping[str, str]) -> int:
    """Return the id of the user a bearer header belongs to, read from ``/auth/me``."""
    response = await client.get("/api/v1/auth/me", headers=headers)
    assert response.status_code == 200, f"{response.status_code}: {response.text}"
    return int(response.json()["id"])


async def _post_report(
    client: httpx.AsyncClient,
    make_report: Any,
    host: Any,
    token: str,
    *,
    sequence: int,
    **readings: Any,
) -> None:
    """Post one agent report and hold the ``202`` acknowledgement to its shape."""
    report = make_report(host.id, sequence=sequence, **readings)
    response = await client.post(
        "/api/v1/agent/reports",
        json=report.model_dump(mode="json"),
        headers=agent_headers(host, token),
    )
    assert response.status_code == 202, f"{response.status_code}: {response.text}"
    assert response.json() == {"accepted": True, "duplicate": False}


async def _breach(
    client: httpx.AsyncClient,
    make_report: Any,
    host: Any,
    token: str,
    sequence: int,
    **readings: Any,
) -> None:
    """Send one breaching report: 95 % CPU unless ``readings`` names another measurement."""
    readings.setdefault("cpu_used_percent", 95.0)
    await _post_report(client, make_report, host, token, sequence=sequence, **readings)


def _disk(path: str, used_percent: float, fstype: str = "ext4") -> dict[str, Any]:
    """Return one filesystem entry for a report's ``disk`` list."""
    return {
        "device": f"/dev/disk{path.replace('/', '-')}",
        "path": path,
        "fstype": fstype,
        "used_percent": used_percent,
        "used_bytes": 20 * 1024**3,
        "free_bytes": 20 * 1024**3,
        "total_bytes": 40 * 1024**3,
        "inodes_free": 500_000,
    }


# ------------------------------------------------------------------- rule configuration


async def test_list_alert_rules_carries_each_rule_with_its_overrides(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    viewer_headers: dict[str, str],
    make_host: Any,
    make_alert_rule: Any,
    make_alert_rule_override: Any,
) -> None:
    """``GET /alert-rules`` is ``[{rule, overrides}]`` in the schema's own key set."""
    host, _token = await make_host(name="web-1")
    rule = await make_alert_rule(name="cpu-high")
    await make_alert_rule_override(rule, host, threshold=80.0, consecutive_breaches=3)
    _reload(db_session)

    response = await client.get("/api/v1/alert-rules", headers=viewer_headers)
    assert response.status_code == 200, response.text
    rows = response.json()
    assert len(rows) == 1
    row = rows[0]
    assert set(row) == _RULE_WITH_OVERRIDES_KEYS, row
    assert set(row["rule"]) == _RULE_KEYS, row["rule"]
    assert row["rule"]["id"] == rule.id
    assert row["rule"]["name"] == "cpu-high"
    assert row["rule"]["threshold"] == 90.0
    assert len(row["overrides"]) == 1
    override = row["overrides"][0]
    assert set(override) == _OVERRIDE_KEYS, override
    assert override == {
        "rule_id": rule.id,
        "host_id": host.id,
        "threshold": 80.0,
        "consecutive_breaches": 3,
        "target": None,
        "enabled": None,
    }


async def test_list_alert_rules_is_empty_before_any_rule_is_created(
    client: httpx.AsyncClient, viewer_headers: dict[str, str]
) -> None:
    """A fresh installation answers ``[]`` rather than an error (plan 0.7.3)."""
    response = await client.get("/api/v1/alert-rules", headers=viewer_headers)
    assert response.status_code == 200, response.text
    assert response.json() == []


# The two roles that read rules without the entitlement to edit one: both are answered
# the recipient count in place of the addresses.
_BELOW_ADMIN_ROLES = ("viewer", "operator")


def _headers_for(
    role: str,
    *,
    admin: Mapping[str, str],
    operator: Mapping[str, str],
    viewer: Mapping[str, str],
) -> Mapping[str, str]:
    """Return the bearer header of ``role`` from the three the fixtures mint."""

    return {"admin": admin, "operator": operator, "viewer": viewer}[role]


@pytest.mark.parametrize("role", _BELOW_ADMIN_ROLES)
async def test_a_caller_below_admin_reads_a_recipient_count_on_both_rule_lists(
    client: httpx.AsyncClient,
    role: str,
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
    make_host: Any,
    make_report: Any,
) -> None:
    """A viewer and an operator read how many recipients a rule has, never who they are.

    ``channel_config.recipients`` is a distribution list of personal addresses, and the
    rules table renders only the number of them. Both ``GET /alert-rules`` and the
    ``rule`` of each ``GET /alerts`` row therefore answer a caller below admin
    ``{"recipient_count": n}`` with no address anywhere in the body, while an admin reading
    the same two endpoints receives the stored list the rule editor edits.
    """
    host, token = await make_host(name="web-1")
    rule = await _create_rule(
        client,
        admin_headers,
        name="cpu-high",
        consecutive_breaches=1,
        channel_config={"recipients": [_RECIPIENT, _SECOND_RECIPIENT]},
    )
    assert rule["channel_config"] == {"recipients": [_RECIPIENT, _SECOND_RECIPIENT]}
    await _breach(client, make_report, host, token, 1)

    headers = _headers_for(
        role, admin=admin_headers, operator=operator_headers, viewer=viewer_headers
    )

    rules = await client.get("/api/v1/alert-rules", headers=headers)
    assert rules.status_code == 200, rules.text
    rows = rules.json()
    assert len(rows) == 1
    assert set(rows[0]["rule"]) == _RULE_KEYS, rows[0]["rule"]
    assert rows[0]["rule"]["channel_config"] == {"recipient_count": 2}
    assert _RECIPIENT not in rules.text and _SECOND_RECIPIENT not in rules.text

    alerts = await client.get("/api/v1/alerts", headers=headers)
    assert alerts.status_code == 200, alerts.text
    alert_rows = alerts.json()
    assert len(alert_rows) == 1
    assert set(alert_rows[0]["rule"]) == _RULE_KEYS, alert_rows[0]["rule"]
    assert alert_rows[0]["rule"]["channel_config"] == {"recipient_count": 2}
    assert _RECIPIENT not in alerts.text and _SECOND_RECIPIENT not in alerts.text

    # The admin reads the same two endpoints and receives the addresses themselves.
    stored = {"recipients": [_RECIPIENT, _SECOND_RECIPIENT]}
    admin_rules = await client.get("/api/v1/alert-rules", headers=admin_headers)
    assert admin_rules.status_code == 200, admin_rules.text
    assert admin_rules.json()[0]["rule"]["channel_config"] == stored
    admin_alerts = await client.get("/api/v1/alerts", headers=admin_headers)
    assert admin_alerts.status_code == 200, admin_alerts.text
    assert admin_alerts.json()[0]["rule"]["channel_config"] == stored


@pytest.mark.parametrize("role", ("viewer", "operator", "admin"))
async def test_a_rule_without_a_channel_config_answers_null_for_every_role(
    client: httpx.AsyncClient,
    role: str,
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    """A Slack-only rule has no recipients to withhold, so every role reads ``null``."""
    await _create_rule(
        client, admin_headers, name="cpu-slack", channels=["slack"], channel_config=None
    )
    headers = _headers_for(
        role, admin=admin_headers, operator=operator_headers, viewer=viewer_headers
    )

    response = await client.get("/api/v1/alert-rules", headers=headers)
    assert response.status_code == 200, response.text
    assert response.json()[0]["rule"]["channel_config"] is None


@pytest.mark.parametrize("role", _BELOW_ADMIN_ROLES)
async def test_a_host_down_alert_carries_the_system_rules_recipient_count_below_admin(
    client: httpx.AsyncClient,
    role: str,
    db_session: AsyncSession,
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
    make_host: Any,
) -> None:
    """The system-owned "Host down" rule is shaped by role on ``GET /alerts`` too.

    Its stored ``channel_config`` addresses the operations mailbox, so a caller below
    admin reads ``{"recipient_count": 1}`` with no address in the body, and an admin reads
    the stored list — the same rule the two operator-rule endpoints never list.
    """
    host, _token = await make_host(name="web-1")
    await alerting.host_down(db_session, host, opened_at=_FAR_PAST)
    await db_session.commit()

    headers = _headers_for(
        role, admin=admin_headers, operator=operator_headers, viewer=viewer_headers
    )
    alerts = await client.get("/api/v1/alerts", headers=headers)
    assert alerts.status_code == 200, alerts.text
    rows = alerts.json()
    assert [row["rule"]["metric"] for row in rows] == ["host.alive"]
    assert rows[0]["rule"]["channel_config"] == {"recipient_count": 1}
    for recipient in alerting.HOST_DOWN_RECIPIENTS:
        assert recipient not in alerts.text

    admin_alerts = await client.get("/api/v1/alerts", headers=admin_headers)
    assert admin_alerts.status_code == 200, admin_alerts.text
    assert admin_alerts.json()[0]["rule"]["channel_config"] == {
        "recipients": list(alerting.HOST_DOWN_RECIPIENTS)
    }


@pytest.mark.parametrize(
    "body",
    [
        pytest.param(_rule_body(name="cpu-above-90"), id="cpu-above-90-percent"),
        pytest.param(
            _rule_body(name="disk-above-85", metric="disk.used_percent", threshold=85.0),
            id="disk-above-85-percent",
        ),
        pytest.param(
            _rule_body(name="mem-above-95", metric="mem.used_percent", threshold=95.0),
            id="mem-above-95-percent",
        ),
        pytest.param(
            _rule_body(
                name="process-not-running",
                metric="process.present",
                comparison="absent",
                threshold=None,
                unit="count",
                target="nginx.service",
                channels=[],
                channel_config=None,
            ),
            id="process-not-running",
        ),
    ],
)
async def test_create_rule_round_trips_the_four_request_named_defaults(
    client: httpx.AsyncClient, admin_headers: dict[str, str], body: dict[str, Any]
) -> None:
    """Each of the four checks is stored exactly as configured, with the plan's defaults."""
    response = await client.post("/api/v1/alert-rules", json=body, headers=admin_headers)
    assert response.status_code == 201, f"{response.status_code}: {response.text}"
    wrapper = response.json()
    assert set(wrapper) == {"rule"}, wrapper
    rule = wrapper["rule"]
    assert set(rule) == _RULE_KEYS, rule

    for member in (
        "name",
        "metric",
        "comparison",
        "threshold",
        "unit",
        "channels",
        "channel_config",
    ):
        assert rule[member] == body[member], member
    # ``target`` is the rule-level default: the process or unit for an ``absent`` rule, the
    # empty string for the host-level metric rules (plan 0.4.6, 0.7.2).
    assert rule["target"] == body.get("target", "")

    # The members the body left out take the plan's defaults.
    assert rule["consecutive_breaches"] == 2
    assert rule["repeat_interval_seconds"] == 3600
    assert rule["severity"] == "critical"
    assert rule["enabled"] is True
    assert isinstance(rule["id"], int)

    # The rule is what the rules screen reads back.
    listed = await client.get("/api/v1/alert-rules", headers=admin_headers)
    assert listed.status_code == 200, listed.text
    stored = listed.json()
    assert len(stored) == 1
    assert stored[0]["rule"] == rule
    assert stored[0]["overrides"] == []


async def test_create_rule_refuses_a_name_another_rule_already_holds(
    client: httpx.AsyncClient, admin_headers: dict[str, str]
) -> None:
    """A taken name is ``409 conflict`` and leaves the first rule as it stands."""
    first = await _create_rule(client, admin_headers, name="cpu-high")
    response = await client.post(
        "/api/v1/alert-rules",
        json=_rule_body(name="cpu-high", threshold=80.0),
        headers=admin_headers,
    )
    assert response.status_code == 409, f"{response.status_code}: {response.text}"
    error = _error(response)
    assert error["code"] == "conflict"
    assert await _row_count(AlertRule) == 1
    stored = (await client.get("/api/v1/alert-rules", headers=admin_headers)).json()[0]["rule"]
    assert stored == first


async def test_patch_rule_changes_only_the_named_members(
    client: httpx.AsyncClient, admin_headers: dict[str, str]
) -> None:
    """A partial ``PATCH`` writes the members it names and leaves the rest of the row alone."""
    created = await _create_rule(client, admin_headers, name="cpu-high")
    response = await client.patch(
        f"/api/v1/alert-rules/{created['id']}",
        json={
            "threshold": 75.5,
            "channels": ["slack"],
            "repeat_interval_seconds": 600,
            "enabled": False,
        },
        headers=admin_headers,
    )
    assert response.status_code == 200, f"{response.status_code}: {response.text}"
    wrapper = response.json()
    assert set(wrapper) == {"rule"}, wrapper
    rule = wrapper["rule"]
    assert set(rule) == _RULE_KEYS, rule

    assert rule["threshold"] == 75.5
    assert rule["channels"] == ["slack"]
    assert rule["repeat_interval_seconds"] == 600
    assert rule["enabled"] is False

    touched = {"threshold", "channels", "repeat_interval_seconds", "enabled"}
    for member, value in created.items():
        if member in touched:
            continue
        assert rule[member] == value, f"{member} changed although the patch did not name it"

    stored = (await client.get("/api/v1/alert-rules", headers=admin_headers)).json()[0]["rule"]
    assert stored == rule


async def test_patch_rule_retargets_an_absent_rule_and_replaces_its_recipients(
    client: httpx.AsyncClient, admin_headers: dict[str, str]
) -> None:
    """``target`` and ``channel_config`` are patchable on an ``absent`` rule that has both."""
    rule = await _create_rule(
        client,
        admin_headers,
        name="process-not-running",
        metric="process.present",
        comparison="absent",
        threshold=None,
        unit="count",
        target="nginx.service",
    )
    response = await client.patch(
        f"/api/v1/alert-rules/{rule['id']}",
        json={
            "target": "redis-server.service",
            "channel_config": {"recipients": [_SECOND_RECIPIENT]},
        },
        headers=admin_headers,
    )
    assert response.status_code == 200, f"{response.status_code}: {response.text}"
    updated = response.json()["rule"]
    assert updated["target"] == "redis-server.service"
    assert updated["channel_config"] == {"recipients": [_SECOND_RECIPIENT]}
    # The rule still compares presence with no numeric bound.
    assert updated["threshold"] is None
    assert updated["comparison"] == "absent"
    assert updated["unit"] == "count"


async def test_put_override_upserts_one_row_and_the_effective_rule_follows(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    admin_headers: dict[str, str],
    make_host: Any,
    make_alert_rule: Any,
) -> None:
    """A second ``PUT`` updates the one row for the host and the effective rule reflects it."""
    host, _token = await make_host(name="web-1")
    rule = await make_alert_rule(name="cpu-high")
    url = f"/api/v1/alert-rules/{rule.id}/overrides/{host.id}"

    first = await client.put(
        url,
        json={"threshold": 80.0, "consecutive_breaches": 3, "enabled": False},
        headers=admin_headers,
    )
    assert first.status_code == 200, f"{first.status_code}: {first.text}"
    assert set(first.json()) == {"override"}, first.json()
    assert first.json()["override"] == {
        "rule_id": rule.id,
        "host_id": host.id,
        "threshold": 80.0,
        "consecutive_breaches": 3,
        "target": None,
        "enabled": False,
    }

    second = await client.put(
        url, json={"threshold": 70.0, "target": "nginx.service"}, headers=admin_headers
    )
    assert second.status_code == 200, f"{second.status_code}: {second.text}"
    override = second.json()["override"]
    assert override["threshold"] == 70.0
    assert override["target"] == "nginx.service"
    # The members the second call left out keep what the first call wrote.
    assert override["consecutive_breaches"] == 3
    assert override["enabled"] is False

    # One row, not two: the composite primary key is claimed by the upsert.
    assert await _row_count(AlertRuleOverride) == 1
    _reload(db_session)
    listed = (await client.get("/api/v1/alert-rules", headers=admin_headers)).json()
    assert len(listed) == 1
    assert len(listed[0]["overrides"]) == 1

    # The evaluator resolves the host's effective rule from the rule and this one override.
    async with db_session_module.session_scope() as session:
        stored_rule = (
            await session.execute(select(AlertRule).where(AlertRule.id == rule.id))
        ).scalar_one()
        stored_override = (await session.execute(select(AlertRuleOverride))).scalars().one()
        effective = alerting.effective_rule(stored_rule, stored_override)
    assert effective.threshold == 70.0
    assert effective.consecutive_breaches == 3
    assert effective.target == "nginx.service"
    assert effective.enabled is False


# ------------------------------------------------------- validators at the API boundary


@pytest.mark.parametrize("target", ["", "   "])
async def test_an_absent_rule_without_a_target_is_refused(
    client: httpx.AsyncClient, admin_headers: dict[str, str], target: str
) -> None:
    """A presence check with nothing to look for is refused before a row is written."""
    before = await _row_count(AlertRule)
    response = await client.post(
        "/api/v1/alert-rules",
        json=_rule_body(
            name="process-not-running",
            metric="process.present",
            comparison="absent",
            threshold=None,
            unit="count",
            target=target,
            channels=[],
            channel_config=None,
        ),
        headers=admin_headers,
    )
    fields = _assert_validation_refusal(response)
    assert set(fields) == {"body"}, fields
    assert "target" in fields["body"]
    assert await _row_count(AlertRule) == before


async def test_a_patch_whose_merged_rule_is_illegal_is_refused(
    client: httpx.AsyncClient, admin_headers: dict[str, str]
) -> None:
    """The merged rule is judged as a whole, so a legal fragment cannot store an illegal rule."""
    rule = await _create_rule(client, admin_headers, name="cpu-high")
    response = await client.patch(
        f"/api/v1/alert-rules/{rule['id']}",
        json={"metric": "process.present", "comparison": "absent"},
        headers=admin_headers,
    )
    fields = _assert_validation_refusal(response)
    assert "target" in " ".join(fields.values())
    stored = (await client.get("/api/v1/alert-rules", headers=admin_headers)).json()[0]["rule"]
    assert stored == rule


@pytest.mark.parametrize(
    "channel_config",
    [
        pytest.param(None, id="no-channel-config-at-all"),
        pytest.param({"recipients": []}, id="empty-recipient-list"),
    ],
)
async def test_the_email_channel_without_recipients_is_refused(
    client: httpx.AsyncClient, admin_headers: dict[str, str], channel_config: Any
) -> None:
    """A rule that would fire and page nobody never reaches the table."""
    before = await _row_count(AlertRule)
    response = await client.post(
        "/api/v1/alert-rules",
        json=_rule_body(name="cpu-high", channel_config=channel_config),
        headers=admin_headers,
    )
    fields = _assert_validation_refusal(response)
    assert set(fields) == {"body"}, fields
    assert "recipients" in fields["body"]
    assert await _row_count(AlertRule) == before


async def test_a_slack_only_rule_needs_no_channel_config(
    client: httpx.AsyncClient, admin_headers: dict[str, str]
) -> None:
    """The recipients requirement belongs to the email channel alone."""
    rule = await _create_rule(
        client, admin_headers, name="cpu-slack", channels=["slack"], channel_config=None
    )
    assert rule["channels"] == ["slack"]
    assert rule["channel_config"] is None


@pytest.mark.parametrize(
    ("value", "status"),
    [
        pytest.param(59, 422, id="one-second-below-the-floor"),
        pytest.param(60, 201, id="the-floor"),
        pytest.param(86400, 201, id="the-ceiling"),
        pytest.param(86401, 422, id="one-second-above-the-ceiling"),
    ],
)
async def test_repeat_interval_is_bounded(
    client: httpx.AsyncClient, admin_headers: dict[str, str], value: int, status: int
) -> None:
    """``repeat_interval_seconds`` is 60-86400 (plan 0.7.2), both ends included."""
    before = await _row_count(AlertRule)
    response = await client.post(
        "/api/v1/alert-rules",
        json=_rule_body(name=f"repeat-{value}", repeat_interval_seconds=value),
        headers=admin_headers,
    )
    if status == 201:
        assert response.status_code == 201, response.text
        assert response.json()["rule"]["repeat_interval_seconds"] == value
        assert await _row_count(AlertRule) == before + 1
        return
    _assert_validation_refusal(response, status=status)
    assert await _row_count(AlertRule) == before


@pytest.mark.parametrize(
    ("value", "status"),
    [
        pytest.param(0, 422, id="zero-breaches"),
        pytest.param(1, 201, id="one-breach-fires-at-once"),
        pytest.param(10, 201, id="the-ceiling"),
        pytest.param(11, 422, id="one-above-the-ceiling"),
    ],
)
async def test_consecutive_breaches_is_bounded(
    client: httpx.AsyncClient, admin_headers: dict[str, str], value: int, status: int
) -> None:
    """``consecutive_breaches`` is 1-10 (plan 0.7.2), both ends included."""
    before = await _row_count(AlertRule)
    response = await client.post(
        "/api/v1/alert-rules",
        json=_rule_body(name=f"breaches-{value}", consecutive_breaches=value),
        headers=admin_headers,
    )
    if status == 201:
        assert response.status_code == 201, response.text
        assert response.json()["rule"]["consecutive_breaches"] == value
        assert await _row_count(AlertRule) == before + 1
        return
    _assert_validation_refusal(response, status=status)
    assert await _row_count(AlertRule) == before


@pytest.mark.parametrize(
    ("value", "status"),
    [
        pytest.param(-1, 422, id="below-zero"),
        pytest.param(0, 201, id="zero"),
        pytest.param(100, 201, id="one-hundred"),
        pytest.param(101, 422, id="above-one-hundred"),
    ],
)
async def test_a_percent_threshold_is_bounded(
    client: httpx.AsyncClient, admin_headers: dict[str, str], value: float, status: int
) -> None:
    """A percentage threshold is 0-100 (plan 0.7.2), so no sample can fall outside it."""
    before = await _row_count(AlertRule)
    response = await client.post(
        "/api/v1/alert-rules",
        json=_rule_body(name=f"percent-{value}", threshold=value),
        headers=admin_headers,
    )
    if status == 201:
        assert response.status_code == 201, response.text
        assert response.json()["rule"]["threshold"] == float(value)
        assert await _row_count(AlertRule) == before + 1
        return
    _assert_validation_refusal(response, status=status)
    assert await _row_count(AlertRule) == before


async def test_a_byte_metric_rule_is_refused_and_a_negative_override_threshold_is_refused(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    make_host: Any,
    make_alert_rule: Any,
) -> None:
    """The rule vocabulary is the four the request names, and a threshold is never negative."""
    before = await _row_count(AlertRule)
    for threshold in (-1, 1024):
        response = await client.post(
            "/api/v1/alert-rules",
            json=_rule_body(
                name="mem-bytes",
                metric="mem.used_bytes",
                threshold=threshold,
                unit="bytes",
                channels=[],
                channel_config=None,
            ),
            headers=admin_headers,
        )
        fields = _assert_validation_refusal(response)
        assert set(fields) == {"metric"}, fields
    assert await _row_count(AlertRule) == before

    host, _token = await make_host(name="web-1")
    rule = await make_alert_rule(name="cpu-high")
    url = f"/api/v1/alert-rules/{rule.id}/overrides/{host.id}"

    # The override body names no metric, so the schema bounds it at zero and the router
    # then applies the rule's own percent bound.
    negative = await client.put(url, json={"threshold": -1}, headers=admin_headers)
    fields = _assert_validation_refusal(negative)
    assert set(fields) == {"threshold"}, fields
    assert "zero or greater" in fields["threshold"]

    over_bound = await client.put(url, json={"threshold": 101}, headers=admin_headers)
    fields = _assert_validation_refusal(over_bound)
    assert set(fields) == {"threshold"}, fields
    assert await _row_count(AlertRuleOverride) == 0

    accepted = await client.put(url, json={"threshold": 0}, headers=admin_headers)
    assert accepted.status_code == 200, accepted.text
    assert accepted.json()["override"]["threshold"] == 0.0


async def test_an_unparseable_recipient_is_refused(
    client: httpx.AsyncClient, admin_headers: dict[str, str]
) -> None:
    """A recipient that is not an address is refused rather than stored and never sent."""
    before = await _row_count(AlertRule)
    response = await client.post(
        "/api/v1/alert-rules",
        json=_rule_body(name="cpu-high", channel_config={"recipients": ["not-an-email"]}),
        headers=admin_headers,
    )
    fields = _assert_validation_refusal(response)
    assert set(fields) == {"recipients"}, fields
    assert await _row_count(AlertRule) == before


async def test_silence_with_an_expiry_in_the_past_is_refused(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    operator_headers: dict[str, str],
    make_host: Any,
    make_alert_rule: Any,
    make_report: Any,
) -> None:
    """An expiry already past would silence nothing, so it is refused and stores nothing."""
    host, token = await make_host(name="web-1")
    await make_alert_rule(name="cpu-high", consecutive_breaches=1)
    await _breach(client, make_report, host, token, 1)
    instance = (await _alerts(client, viewer_headers, state="firing"))[0]["instance"]
    events_before = await _events(instance["id"])

    response = await client.post(
        f"/api/v1/alerts/{instance['id']}/silence",
        json={"until": _iso(_FAR_PAST), "reason": "already over"},
        headers=operator_headers,
    )
    fields = _assert_validation_refusal(response)
    assert set(fields) == {"until"}, fields
    assert "future" in fields["until"]

    assert await _events(instance["id"]) == events_before
    unchanged = (await _alerts(client, viewer_headers, state="firing"))[0]["instance"]
    assert unchanged["silenced_until"] is None
    assert unchanged["silence_reason"] is None


async def test_rule_writes_require_the_admin_role(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
    make_host: Any,
) -> None:
    """``POST``/``PATCH`` on rules and ``PUT`` on overrides are admin-only (plan 0.7.3)."""
    host, _token = await make_host(name="web-1")
    rule = await _create_rule(client, admin_headers, name="cpu-high")
    patch_url = f"/api/v1/alert-rules/{rule['id']}"
    override_url = f"/api/v1/alert-rules/{rule['id']}/overrides/{host.id}"

    attempts = (
        ("POST", "/api/v1/alert-rules", _rule_body(name="second-rule")),
        ("PATCH", patch_url, {"threshold": 80.0}),
        ("PUT", override_url, {"threshold": 80.0}),
    )
    for headers in (operator_headers, viewer_headers):
        for method, url, payload in attempts:
            response = await client.request(method, url, json=payload, headers=headers)
            assert response.status_code == 403, f"{method} {url}: {response.text}"
            assert _error(response)["code"] == "forbidden"

    # Nothing a refused caller sent was written, and the rule still holds its own values.
    assert await _row_count(AlertRule) == 1
    assert await _row_count(AlertRuleOverride) == 0
    # Read back as an admin: a caller below admin is answered the recipient count, so the
    # whole stored rule — addresses included — is the admin's answer alone.
    stored = (await client.get("/api/v1/alert-rules", headers=admin_headers)).json()[0]["rule"]
    assert stored == rule

    anonymous = await client.post("/api/v1/alert-rules", json=_rule_body(name="third-rule"))
    assert anonymous.status_code == 401, anonymous.text
    assert _error(anonymous)["code"] == "unauthorized"


async def test_a_viewer_cannot_act_on_an_alert_instance(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Any,
    make_alert_rule: Any,
    make_report: Any,
) -> None:
    """``ack``, ``resolve`` and ``silence`` need the operator role (plan 0.7.3)."""
    host, token = await make_host(name="web-1")
    await make_alert_rule(name="cpu-high", consecutive_breaches=1)
    await _breach(client, make_report, host, token, 1)
    instance = (await _alerts(client, viewer_headers, state="firing"))[0]["instance"]

    attempts = (
        ("ack", None),
        ("resolve", None),
        ("silence", {"until": _iso(_FAR_FUTURE), "reason": "planned work"}),
    )
    for action, payload in attempts:
        response = await client.post(
            f"/api/v1/alerts/{instance['id']}/{action}", json=payload, headers=viewer_headers
        )
        assert response.status_code == 403, f"{action}: {response.text}"
        assert _error(response)["code"] == "forbidden"

    # The instance and its timeline are untouched by the refused attempts.
    unchanged = (await _alerts(client, viewer_headers, state="firing"))[0]["instance"]
    assert unchanged == instance
    assert await _event_types(instance["id"]) == ["alert_firing"]


# ------------------------------------------------------------- instances and the queue


async def test_breaching_reports_open_a_pending_then_firing_instance(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
    make_host: Any,
    make_report: Any,
) -> None:
    """One breach shows a ``pending`` instance; the second fires it (plan 0.4.6)."""
    host, token = await make_host(name="web-1")
    rule = await _create_rule(client, admin_headers, name="cpu-high", threshold=90.0)

    await _breach(client, make_report, host, token, 1)
    pending = await _alerts(client, viewer_headers)
    assert len(pending) == 1
    assert pending[0]["instance"]["state"] == "pending"
    assert pending[0]["instance"]["breach_count"] == 1
    assert await _event_types(pending[0]["instance"]["id"]) == []

    await _breach(client, make_report, host, token, 2)
    rows = await _alerts(client, viewer_headers)
    assert len(rows) == 1
    row = rows[0]
    assert row["instance"]["id"] == pending[0]["instance"]["id"]
    assert row["instance"]["state"] == "firing"
    assert row["instance"]["target"] == ""
    assert row["instance"]["severity"] == "critical"
    # The observed reading is the derived ``usage_total`` the evaluator compared.
    assert row["instance"]["value"] == 95.0
    assert row["instance"]["breach_count"] == 2
    assert row["instance"]["started_at"] is not None
    assert row["rule"]["id"] == rule["id"]
    assert row["rule"]["name"] == "cpu-high"
    assert row["rule"]["threshold"] == 90.0
    assert row["host"]["id"] == host.id
    assert row["host"]["name"] == "web-1"
    assert await _event_types(row["instance"]["id"]) == ["alert_firing"]


async def test_a_breach_under_the_threshold_opens_nothing(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Any,
    make_report: Any,
    make_alert_rule: Any,
) -> None:
    """A report below the threshold is judged and records no alert."""
    host, token = await make_host(name="web-1")
    await make_alert_rule(name="cpu-high", consecutive_breaches=1)
    await _post_report(client, make_report, host, token, sequence=1, cpu_used_percent=50.0)

    assert await _alerts(client, viewer_headers) == []
    assert await _row_count(AlertInstance) == 0


async def test_repeated_breaches_keep_one_open_instance_per_triple(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Any,
    make_alert_rule: Any,
    make_report: Any,
) -> None:
    """The partial unique index holds: repeated breaches update one instance, never open another."""
    host, token = await make_host(name="web-1")
    rule = await make_alert_rule(name="cpu-high", consecutive_breaches=1)
    for sequence in (1, 2, 3):
        await _breach(client, make_report, host, token, sequence)

    rows = await _alerts(client, viewer_headers)
    assert len(rows) == 1
    assert rows[0]["instance"]["state"] == "firing"
    assert await _row_count(AlertInstance) == 1
    assert await _open_instance_count(host.id, rule.id) == 1
    # A breach that does not change the state writes no second firing event.
    assert await _event_types(rows[0]["instance"]["id"]) == ["alert_firing"]


async def test_the_alert_list_filters_by_state_and_host(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    operator_headers: dict[str, str],
    make_host: Any,
    make_alert_rule: Any,
    make_report: Any,
) -> None:
    """``state`` and ``host_id`` each filter, and a resolved instance leaves the open set."""
    host_a, token_a = await make_host(name="web-a")
    host_b, _token_b = await make_host(name="web-b")
    await make_alert_rule(name="cpu-high", consecutive_breaches=1)

    await _breach(client, make_report, host_a, token_a, 1)
    first = (await _alerts(client, viewer_headers, state="firing"))[0]["instance"]
    closed = await client.post(f"/api/v1/alerts/{first['id']}/resolve", headers=operator_headers)
    assert closed.status_code == 200, closed.text

    await _breach(client, make_report, host_a, token_a, 2)
    firing = await _alerts(client, viewer_headers, state="firing")
    assert len(firing) == 1
    second_id = firing[0]["instance"]["id"]
    assert second_id != first["id"]

    resolved = await _alerts(client, viewer_headers, state="resolved")
    assert {row["instance"]["id"] for row in resolved} == {first["id"]}

    on_a = await _alerts(client, viewer_headers, host_id=host_a.id)
    assert {row["instance"]["id"] for row in on_a} == {first["id"], second_id}
    assert all(row["host"]["id"] == host_a.id for row in on_a)

    # A host that never alerted is an empty list, not an error.
    assert await _alerts(client, viewer_headers, host_id=host_b.id) == []
    assert await _alerts(client, viewer_headers, state="firing", host_id=host_b.id) == []

    # The default list is the retained history, so it holds both states, newest first.
    history = await _alerts(client, viewer_headers)
    assert [row["instance"]["id"] for row in history] == [second_id, first["id"]]

    # A state outside the machine has nothing to match, so it is refused rather than
    # answered with an empty queue.
    response = await client.get(
        "/api/v1/alerts", params={"state": "exploded"}, headers=viewer_headers
    )
    fields = _assert_validation_refusal(response)
    assert set(fields) == {"state"}, fields


async def test_the_alert_list_filters_by_window(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    operator_headers: dict[str, str],
    make_host: Any,
    make_alert_rule: Any,
    make_report: Any,
) -> None:
    """``from``/``to`` select the instances whose lifetime overlaps the window."""
    host, token = await make_host(name="web-a")
    await make_alert_rule(name="cpu-high", consecutive_breaches=1)

    await _breach(client, make_report, host, token, 1)
    first = (await _alerts(client, viewer_headers, state="firing"))[0]["instance"]
    closed = await client.post(f"/api/v1/alerts/{first['id']}/resolve", headers=operator_headers)
    assert closed.status_code == 200, closed.text
    await _breach(client, make_report, host, token, 2)
    second = (await _alerts(client, viewer_headers, state="firing"))[0]["instance"]

    covering = await _alerts(
        client, viewer_headers, **{"from": _iso(_FAR_PAST), "to": _iso(_FAR_FUTURE)}
    )
    assert {row["instance"]["id"] for row in covering} == {first["id"], second["id"]}

    # A window that ends before either instance started holds nothing.
    before_both = await _alerts(client, viewer_headers, to=_iso(_FAR_PAST))
    assert before_both == []

    # A window that starts after both started still holds the open instance, because an
    # instance with no ``resolved_at`` overlaps every window that ends after it began; the
    # closed one is over and drops out.
    future = await _alerts(
        client,
        viewer_headers,
        **{"from": _iso(_FAR_FUTURE), "to": _iso(_FAR_FUTURE + timedelta(days=1))},
    )
    assert {row["instance"]["id"] for row in future} == {second["id"]}

    # The resolved instance is reachable in a window that contains its lifetime.
    in_window = await _alerts(
        client,
        viewer_headers,
        **{"from": _iso(_FAR_PAST), "to": _iso(_FAR_FUTURE), "state": "resolved"},
    )
    assert {row["instance"]["id"] for row in in_window} == {first["id"]}


async def test_acknowledging_records_the_actor_and_writes_one_event(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    operator_headers: dict[str, str],
    make_host: Any,
    make_alert_rule: Any,
    make_report: Any,
) -> None:
    """One ack stamps the actor and adds one ``alert_events`` row; a second adds none."""
    host, token = await make_host(name="web-1")
    await make_alert_rule(name="cpu-high", consecutive_breaches=1)
    await _breach(client, make_report, host, token, 1)
    instance = (await _alerts(client, viewer_headers, state="firing"))[0]["instance"]
    operator_id = await _caller_id(client, operator_headers)
    assert await _event_types(instance["id"]) == ["alert_firing"]

    response = await client.post(
        f"/api/v1/alerts/{instance['id']}/ack",
        json={"note": "paging the on-call"},
        headers=operator_headers,
    )
    assert response.status_code == 200, f"{response.status_code}: {response.text}"
    body = response.json()
    assert set(body) == {"instance"}, body
    acknowledged = body["instance"]
    assert set(acknowledged) == _INSTANCE_KEYS, acknowledged
    assert acknowledged["state"] == "acknowledged"
    assert acknowledged["acknowledged_at"] is not None
    assert acknowledged["acknowledged_by"] == operator_id

    events = await _events(instance["id"])
    assert [event_type for event_type, _actor, _value in events] == [
        "alert_firing",
        "alert_acknowledged",
    ]
    assert events[-1][1] == operator_id

    # The second acknowledgement is idempotent: the first actor and instant stand and the
    # timeline keeps the one row (plan 0.4.6).
    repeated = await client.post(f"/api/v1/alerts/{instance['id']}/ack", headers=operator_headers)
    assert repeated.status_code == 200, repeated.text
    assert repeated.json()["instance"]["acknowledged_at"] == acknowledged["acknowledged_at"]
    assert await _events(instance["id"]) == events


async def test_resolving_closes_the_instance_and_frees_the_open_key(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    operator_headers: dict[str, str],
    make_host: Any,
    make_alert_rule: Any,
    make_report: Any,
) -> None:
    """A manual resolve writes one event, and the next breach opens a new instance."""
    host, token = await make_host(name="web-1")
    rule = await make_alert_rule(name="cpu-high", consecutive_breaches=1)
    await _breach(client, make_report, host, token, 1)
    instance = (await _alerts(client, viewer_headers, state="firing"))[0]["instance"]
    operator_id = await _caller_id(client, operator_headers)

    response = await client.post(
        f"/api/v1/alerts/{instance['id']}/resolve", headers=operator_headers
    )
    assert response.status_code == 200, f"{response.status_code}: {response.text}"
    resolved = response.json()["instance"]
    assert resolved["state"] == "resolved"
    assert resolved["resolved_at"] is not None
    # A closed instance carries neither the reading nor the count: the rule-state row has
    # moved on, so a number copied from it would be stale (plan 0.7.2).
    assert resolved["value"] is None
    assert resolved["breach_count"] is None

    events = await _events(instance["id"])
    assert [event_type for event_type, _actor, _value in events] == [
        "alert_firing",
        "alert_resolved",
    ]
    assert events[-1][1] == operator_id

    # The partial unique index holds no row for this triple any more, so the next breach
    # opens a new instance instead of resurrecting the resolved one.
    await _breach(client, make_report, host, token, 2)
    rows = await _alerts(client, viewer_headers)
    assert instance["id"] in {row["instance"]["id"] for row in rows}
    reopened = [row for row in rows if row["instance"]["id"] != instance["id"]]
    assert len(reopened) == 1
    assert reopened[0]["instance"]["state"] == "firing"
    assert await _open_instance_count(host.id, rule.id) == 1

    # Closing an already-resolved instance is a conflict, not a second event.
    again = await client.post(f"/api/v1/alerts/{instance['id']}/resolve", headers=operator_headers)
    assert again.status_code == 409, f"{again.status_code}: {again.text}"
    assert _error(again)["code"] == "conflict"
    assert await _event_types(instance["id"]) == ["alert_firing", "alert_resolved"]


async def test_silencing_keeps_the_instance_visible_and_enqueues_nothing(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    operator_headers: dict[str, str],
    make_host: Any,
    make_alert_rule: Any,
    make_report: Any,
) -> None:
    """A silenced instance stays listed and open while no delivery row is written for it."""
    host_a, token_a = await make_host(name="web-a")
    host_b, token_b = await make_host(name="web-b")
    await make_alert_rule(name="cpu-high", consecutive_breaches=2)

    # One breach: a pending instance, which has notified nobody.
    await _breach(client, make_report, host_a, token_a, 1)
    silenced_id = (await _alerts(client, viewer_headers, host_id=host_a.id))[0]["instance"]["id"]
    assert await _delivery_count(silenced_id) == 0

    response = await client.post(
        f"/api/v1/alerts/{silenced_id}/silence",
        json={"until": _iso(_FAR_FUTURE), "reason": "planned maintenance"},
        headers=operator_headers,
    )
    assert response.status_code == 200, f"{response.status_code}: {response.text}"
    silenced = response.json()["instance"]
    assert silenced["state"] == "pending"
    assert _parse(silenced["silenced_until"]) == _FAR_FUTURE
    assert silenced["silence_reason"] == "planned maintenance"

    # Silencing is an overlay, not a resolution: the instance is still listed.
    listed = await _alerts(client, viewer_headers, host_id=host_a.id)
    assert [row["instance"]["id"] for row in listed] == [silenced_id]

    # The second breach fires the instance, which would notify — except it is silenced, so
    # the further breaching report writes no delivery row either.
    await _breach(client, make_report, host_a, token_a, 2)
    await _breach(client, make_report, host_a, token_a, 3)
    fired = (await _alerts(client, viewer_headers, host_id=host_a.id))[0]["instance"]
    assert fired["state"] == "firing"
    assert _parse(fired["silenced_until"]) == _FAR_FUTURE
    assert await _delivery_count(silenced_id) == 0

    # The same rule on a host that is not silenced does enqueue, so the zero above is the
    # overlay's doing rather than a channel this environment could not send on.
    await _breach(client, make_report, host_b, token_b, 1)
    await _breach(client, make_report, host_b, token_b, 2)
    control_id = (await _alerts(client, viewer_headers, host_id=host_b.id))[0]["instance"]["id"]
    assert await _delivery_count(control_id) == 1

    # The timeline holds the silence and the firing, in the order they happened.
    assert await _event_types(silenced_id) == ["alert_silenced", "alert_firing"]


async def test_a_disk_rule_opens_one_instance_per_breaching_mount_and_skips_tmpfs(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Any,
    make_alert_rule: Any,
    make_report: Any,
) -> None:
    """Each breaching mount is its own target; ``tmpfs`` never opens one (plan 0.4.6)."""
    host, token = await make_host(name="web-1")
    await make_alert_rule(
        name="disk-high",
        metric="disk.used_percent",
        threshold=85.0,
        unit="%",
        consecutive_breaches=1,
    )
    disks = [
        _disk("/", 91.0, "ext4"),
        _disk("/data", 88.0, "xfs"),
        _disk("/run", 99.0, "tmpfs"),
    ]
    await _post_report(client, make_report, host, token, sequence=1, disk=disks)
    await _post_report(client, make_report, host, token, sequence=2, disk=disks)

    firing = await _alerts(client, viewer_headers, state="firing")
    assert len(firing) == 2
    assert {row["instance"]["target"] for row in firing} == {"/", "/data"}

    # A mount that recovers closes only its own instance; the other keeps firing.
    recovered = [
        _disk("/", 91.0, "ext4"),
        _disk("/data", 40.0, "xfs"),
        _disk("/run", 99.0, "tmpfs"),
    ]
    await _post_report(client, make_report, host, token, sequence=3, disk=recovered)
    still_firing = await _alerts(client, viewer_headers, state="firing")
    closed = await _alerts(client, viewer_headers, state="resolved")
    assert {row["instance"]["target"] for row in still_firing} == {"/"}
    assert {row["instance"]["target"] for row in closed} == {"/data"}
