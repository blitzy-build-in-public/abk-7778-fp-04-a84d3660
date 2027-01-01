"""Integration tests for ``app.api.routes_alerts`` against a real PostgreSQL 17 instance.

The eight alert routes of plan 0.7.3 are exercised over ASGI with the real schema, the
real ``app.services.alerting`` state machine and the real request models, so what is
asserted is what a browser receives: the wrapper each answer is published under
(``{rule}``, ``{override}``, ``{instance}``, ``[{rule, overrides}]``, ``[{instance, rule,
host}]``), the role each route requires, and the uniform error envelope for every
refusal. A firing instance is produced the way ingest produces one — two breaching
reports through ``alerting.evaluate_report`` — so the operator actions act on rows the
evaluator wrote, not on fixtures.

The harness is the shared one in ``tests/conftest.py``: the schema is the one the Alembic
migrations build and it is truncated around every test, the application is
``app.main.create_app`` driven through ``httpx.ASGITransport`` — the router under
``/api/v1`` with the application's own error envelope for both an ``AppError`` and a
rejected body — the host comes from ``make_host``, and the credentials are the shared
``admin_headers``/``operator_headers``/``viewer_headers`` fixtures, each minted through the
real ``create_access_token``. No transport is involved: the notification workers are never
started (rules here carry ``channels: []``) and no InfluxDB is touched.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.db.models import (
    AlertEvent,
    AlertInstance,
    AlertRule,
    AlertRuleOverride,
    AlertRuleState,
    Host,
)
from app.schemas.agent import (
    AgentReport,
    CpuMetrics,
    DiskMetrics,
    InventoryBlock,
    MemMetrics,
    MetricsBlock,
    ProcessInfo,
    SystemdUnit,
)
from app.services import alerting, notifications

pytestmark = pytest.mark.integration

NOW = datetime(2026, 5, 4, 10, 15, 0, tzinfo=UTC)
RECIPIENT = "ops@fleetview.local"

# A host id in the canonical 26-character ULID shape that names no row in the test schema.
UNKNOWN_HOST_ID = "01BX5ZZKBKACTAV9WEVGEMMVRZ"

# The free-text rule messages the alert request models raise for a refused value, asserted
# verbatim so a reworded rule fails here, and the field-less sentence the PostgreSQL driver
# path answers instead of naming a field.
_UNIT_TEXT_RULE = "unit must not contain control characters or unpaired surrogates"
_TARGET_TEXT_RULE = "target must not contain control characters or unpaired surrogates"
_REASON_TEXT_RULE = "reason must not contain control characters or unpaired surrogates"
_UNSTORABLE_SENTENCE = "cannot be stored"

# A fixed far-future instant for the silence bodies, so the case never depends on the clock.
SILENCE_UNTIL = datetime(2099, 1, 1, tzinfo=UTC)


@dataclass
class _Database:
    """The session, its factory, the monitored host and one user per role."""

    session: AsyncSession
    factory: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    host_id: str
    admin_id: int
    operator_id: int
    viewer_id: int


@pytest.fixture(autouse=True)
def _fresh_alert_state() -> Iterator[None]:
    """Start and end every test with no alerting or notification module state.

    ``reset_singletons`` clears the limiter, the registry, the hub, ingest and the alert
    engine's in-flight set and notification queues and breaker as well; this module clears
    its own so its cases do not depend on that fixture. A fresh queue per test is also what
    keeps a queue's waiters bound to the loop that first waited on it.
    """
    alerting.reset_alerting()
    notifications.reset_notifications()
    yield
    alerting.reset_alerting()
    notifications.reset_notifications()


@pytest.fixture
async def database(
    db_session: AsyncSession,
    db_engine: AsyncEngine,
    make_host: Callable[..., Any],
    users: Any,
) -> _Database:
    """The shared session and engine over the migrated schema, with the monitored host.

    The host is enrolled through ``make_host`` and carries no clock offset or agent
    version, which is the state the alert listing renders; the three users are the shared
    ``users`` rows, each minted once per test, so the operator actions can name the actor
    and the role gates are driven by the shared bearer fixtures.
    """
    host, _token = await make_host(
        name="sim-host-a",
        status="up",
        last_report_at=NOW,
        report_interval_seconds=30,
        clock_offset_ms=None,
        agent_version=None,
    )
    admin = await users.admin()
    operator = await users.operator()
    viewer = await users.viewer()
    return _Database(
        session=db_session,
        factory=async_sessionmaker(bind=db_engine, expire_on_commit=False),
        engine=db_engine,
        host_id=host.id,
        admin_id=int(admin.id),
        operator_id=int(operator.id),
        viewer_id=int(viewer.id),
    )


# --------------------------------------------------------------------------- builders


def _rule_payload(**overrides: Any) -> dict[str, Any]:
    """One valid create body: CPU above 90 %, two breaches, emailing one recipient."""
    payload: dict[str, Any] = {
        "name": "cpu-above-90",
        "metric": "cpu.usage_total",
        "comparison": "gt",
        "threshold": 90,
        "unit": "%",
        "target": "",
        "consecutive_breaches": 2,
        "severity": "critical",
        "channels": ["email"],
        "channel_config": {"recipients": [RECIPIENT]},
        "repeat_interval_seconds": 3600,
        "enabled": True,
    }
    payload.update(overrides)
    return payload


def _absent_payload(**overrides: Any) -> dict[str, Any]:
    """One valid presence rule: nginx not running, notifying nobody."""
    payload: dict[str, Any] = {
        "name": "nginx-not-running",
        "metric": "process.present",
        "comparison": "absent",
        "threshold": None,
        "unit": "",
        "target": "nginx.service",
        "consecutive_breaches": 2,
        "severity": "critical",
        "channels": [],
        "channel_config": None,
        "repeat_interval_seconds": 3600,
        "enabled": True,
    }
    payload.update(overrides)
    return payload


def _report(
    *,
    usage_idle: float = 50.0,
    used_percent: float = 40.0,
    disks: list[DiskMetrics] | None = None,
    processes: list[ProcessInfo] | None = None,
    units: list[SystemdUnit] | None = None,
    sequence: int = 0,
    collected_at: datetime = NOW,
) -> AgentReport:
    """One valid report: ``usage_idle`` 5 is 95 % CPU, ``used_percent`` is memory."""
    return AgentReport(
        schema_version=1,
        host_id=UNKNOWN_HOST_ID,
        sequence=sequence,
        collected_at=collected_at,
        metrics=MetricsBlock(
            cpu=CpuMetrics(
                usage_user=10.0,
                usage_system=5.0,
                usage_idle=usage_idle,
                usage_iowait=0.0,
                usage_steal=0.0,
            ),
            mem=MemMetrics(
                used_percent=used_percent,
                used_bytes=4_000,
                available_bytes=6_000,
                total_bytes=10_000,
                cached_bytes=500,
                swap_used_percent=0.0,
            ),
            disk=disks if disks is not None else [],
            net=[],
        ),
        inventory=InventoryBlock(
            hostname="sim-host-a",
            processes=processes if processes is not None else [],
            units=units if units is not None else [],
            systemd=units is not None,
        ),
    )


def _disk(path: str, used_percent: float, *, fstype: str = "ext4") -> DiskMetrics:
    return DiskMetrics(
        device="/dev/sda1",
        path=path,
        fstype=fstype,
        used_percent=used_percent,
        used_bytes=1_000,
        free_bytes=1_000,
        total_bytes=2_000,
        inodes_free=100,
    )


# --------------------------------------------------------------------------- helpers


async def _create_rule(
    client: httpx.AsyncClient, headers: dict[str, str], **overrides: Any
) -> dict[str, Any]:
    """Create one rule as the admin and return its ``rule`` member."""
    response = await client.request(
        "POST",
        "/api/v1/alert-rules",
        headers=headers,
        json=_rule_payload(**overrides),
    )
    assert response.status_code == 201, response.text
    body: dict[str, Any] = response.json()["rule"]
    return body


async def _evaluate(database: _Database, report: AgentReport, *, now: datetime = NOW) -> None:
    """Run one report through the real evaluator and commit, as ingest does."""
    host = await database.session.get(Host, database.host_id)
    assert host is not None
    await alerting.evaluate_report(host, report, session=database.session, now=now)
    await database.session.commit()


async def _events(database: _Database, instance_id: int) -> list[AlertEvent]:
    """Read one instance's ``alert_events`` rows oldest first through a fresh session."""
    async with database.factory() as session:
        rows = (
            await session.execute(
                sa.select(AlertEvent)
                .where(AlertEvent.instance_id == instance_id)
                .order_by(AlertEvent.id)
            )
        ).scalars()
        return list(rows)


async def _state_breach_count(database: _Database) -> int:
    """Read the single ``alert_rule_state`` row's ``breach_count`` through a fresh session."""
    async with database.factory() as session:
        rows = list((await session.execute(sa.select(AlertRuleState))).scalars())
    assert len(rows) == 1, f"expected one alert_rule_state row, found {len(rows)}"
    return int(rows[0].breach_count)


def _assert_named_field_refusal(response: httpx.Response, field: str, rule: str) -> None:
    """Assert a 422 whose envelope names ``field`` with ``rule`` and nothing echoed.

    The driver path answers the same 422 status with the fixed "the submitted value cannot
    be stored" sentence and empty ``details``; a body that names the offending field and
    carries its rule message is the contract these fields owe their callers.
    """
    assert response.status_code == 422, response.text
    error = response.json()["error"]
    assert error["code"] == "validation_error"
    assert error["details"] == {"fields": {field: f"Value error, {rule}"}}
    assert _UNSTORABLE_SENTENCE not in response.text


# -------------------------------------------------------------------------- rule reads


async def test_the_rules_list_starts_empty(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:

    response = await client.request("GET", "/api/v1/alert-rules", headers=viewer_headers)

    assert response.status_code == 200
    assert response.json() == []


async def test_an_admin_creates_a_rule_and_it_round_trips_under_rule(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:

    created = await client.request(
        "POST",
        "/api/v1/alert-rules",
        headers=admin_headers,
        json=_rule_payload(),
    )

    assert created.status_code == 201
    body = created.json()
    assert set(body) == {"rule"}
    rule = body["rule"]
    assert rule["name"] == "cpu-above-90"
    assert rule["metric"] == "cpu.usage_total"
    assert rule["comparison"] == "gt"
    assert rule["threshold"] == 90.0
    assert rule["unit"] == "%"
    assert rule["target"] == ""
    assert rule["consecutive_breaches"] == 2
    assert rule["severity"] == "critical"
    assert rule["channels"] == ["email"]
    assert rule["channel_config"] == {"recipients": [RECIPIENT]}
    assert rule["repeat_interval_seconds"] == 3600
    assert rule["enabled"] is True
    assert isinstance(rule["id"], int)

    listed = await client.request("GET", "/api/v1/alert-rules", headers=admin_headers)
    assert listed.status_code == 200
    assert listed.json() == [{"rule": rule, "overrides": []}]

    # The same rule read by a viewer: the recipients are reduced to their count.
    hidden = await client.request("GET", "/api/v1/alert-rules", headers=viewer_headers)
    assert hidden.status_code == 200
    assert hidden.json() == [
        {"rule": {**rule, "channel_config": {"recipient_count": 1}}, "overrides": []}
    ]


async def test_a_duplicate_rule_name_is_a_conflict(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
) -> None:
    await _create_rule(client, admin_headers)

    response = await client.request(
        "POST",
        "/api/v1/alert-rules",
        headers=admin_headers,
        json=_rule_payload(),
    )

    assert response.status_code == 409
    error = response.json()["error"]
    assert error["code"] == "conflict"
    assert error["details"] == {"name": "cpu-above-90"}


async def test_rule_create_refuses_the_cross_field_violations(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    admin = admin_headers

    absent_without_target = await client.request(
        "POST",
        "/api/v1/alert-rules",
        headers=admin,
        json=_absent_payload(target=""),
    )
    assert absent_without_target.status_code == 422
    error = absent_without_target.json()["error"]
    assert error["code"] == "validation_error"
    assert any("target" in message for message in error["details"]["fields"].values())

    email_without_recipients = await client.request(
        "POST",
        "/api/v1/alert-rules",
        headers=admin,
        json=_rule_payload(name="no-recipients", channel_config=None),
    )
    assert email_without_recipients.status_code == 422
    assert any(
        "recipients" in message
        for message in email_without_recipients.json()["error"]["details"]["fields"].values()
    )

    breach_count = await client.request(
        "POST",
        "/api/v1/alert-rules",
        headers=admin,
        json=_rule_payload(name="too-many-breaches", consecutive_breaches=11),
    )
    assert breach_count.status_code == 422
    # A cross-field rule is a model-level validator, so pydantic locates it at the body root.
    assert any(
        "consecutive_breaches" in message
        for message in breach_count.json()["error"]["details"]["fields"].values()
    )

    repeat_interval = await client.request(
        "POST",
        "/api/v1/alert-rules",
        headers=admin,
        json=_rule_payload(name="too-short-repeat", repeat_interval_seconds=30),
    )
    assert repeat_interval.status_code == 422
    assert any(
        "repeat_interval_seconds" in message
        for message in repeat_interval.json()["error"]["details"]["fields"].values()
    )

    percent_bound = await client.request(
        "POST",
        "/api/v1/alert-rules",
        headers=admin,
        json=_rule_payload(name="over-100", threshold=101),
    )
    assert percent_bound.status_code == 422
    assert any(
        "threshold" in message
        for message in percent_bound.json()["error"]["details"]["fields"].values()
    )

    listed = await client.request("GET", "/api/v1/alert-rules", headers=viewer_headers)
    assert listed.json() == []


async def test_an_absent_rule_round_trips_with_a_null_threshold(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
) -> None:

    response = await client.request(
        "POST",
        "/api/v1/alert-rules",
        headers=admin_headers,
        json=_absent_payload(),
    )

    assert response.status_code == 201
    rule = response.json()["rule"]
    assert rule["metric"] == "process.present"
    assert rule["comparison"] == "absent"
    assert rule["threshold"] is None
    assert rule["target"] == "nginx.service"
    assert rule["channels"] == []
    assert rule["channel_config"] is None


# --------------------------------------------------------------------------- rule edits


async def test_a_patch_applies_only_the_supplied_members(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    rule = await _create_rule(client, admin_headers)

    response = await client.request(
        "PATCH",
        f"/api/v1/alert-rules/{rule['id']}",
        headers=admin_headers,
        json={"threshold": 88, "severity": "warning"},
    )

    assert response.status_code == 200
    patched = response.json()["rule"]
    assert patched["threshold"] == 88.0
    assert patched["severity"] == "warning"
    assert patched["name"] == rule["name"]
    assert patched["channels"] == ["email"]
    assert patched["channel_config"] == {"recipients": [RECIPIENT]}

    listed = await client.request("GET", "/api/v1/alert-rules", headers=viewer_headers)
    assert listed.json()[0]["rule"]["threshold"] == 88.0


async def test_a_patch_is_judged_on_the_merged_rule_and_stores_nothing_when_refused(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    rule = await _create_rule(client, admin_headers)
    admin = admin_headers

    dropped_recipients = await client.request(
        "PATCH",
        f"/api/v1/alert-rules/{rule['id']}",
        headers=admin,
        json={"channel_config": None},
    )
    assert dropped_recipients.status_code == 422
    assert dropped_recipients.json()["error"]["details"]["fields"], "the refused field is named"

    over_bound = await client.request(
        "PATCH",
        f"/api/v1/alert-rules/{rule['id']}",
        headers=admin,
        json={"threshold": 101},
    )
    assert over_bound.status_code == 422

    absent_on_cpu = await client.request(
        "PATCH",
        f"/api/v1/alert-rules/{rule['id']}",
        headers=admin,
        json={"comparison": "absent", "target": "nginx.service"},
    )
    assert absent_on_cpu.status_code == 422

    listed = await client.request("GET", "/api/v1/alert-rules", headers=viewer_headers)
    stored = listed.json()[0]["rule"]
    assert stored["threshold"] == 90.0
    assert stored["comparison"] == "gt"
    # The recipient list is untouched: the viewer reads its one recipient as a count.
    assert stored["channel_config"] == {"recipient_count": 1}


async def test_a_patch_can_clear_the_recipients_of_a_slack_only_rule(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
) -> None:
    rule = await _create_rule(client, admin_headers, channels=["slack"], channel_config=None)

    response = await client.request(
        "PATCH",
        f"/api/v1/alert-rules/{rule['id']}",
        headers=admin_headers,
        json={"threshold": 95, "channel_config": None},
    )

    assert response.status_code == 200
    assert response.json()["rule"]["threshold"] == 95.0


async def test_editing_an_unknown_rule_is_not_found(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
) -> None:

    response = await client.request(
        "PATCH",
        "/api/v1/alert-rules/999999",
        headers=admin_headers,
        json={"threshold": 50},
    )

    assert response.status_code == 404
    error = response.json()["error"]
    assert error["code"] == "not_found"
    assert error["details"] == {"rule_id": 999999}


async def test_renaming_a_rule_onto_another_rules_name_is_a_conflict(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
) -> None:
    first = await _create_rule(client, admin_headers)
    await _create_rule(
        client, admin_headers, name="mem-above-95", metric="mem.used_percent", threshold=95
    )

    response = await client.request(
        "PATCH",
        f"/api/v1/alert-rules/{first['id']}",
        headers=admin_headers,
        json={"name": "mem-above-95"},
    )

    assert response.status_code == 409
    assert response.json()["error"]["code"] == "conflict"


# ---------------------------------------------- a rule saved before the text character rule


async def _store_legacy_rule(
    database: _Database,
    *,
    name: str,
    target: str,
    metric: str = "cpu.usage_total",
    comparison: str = "gt",
    threshold: float | None = 90,
    unit: str = "%",
) -> int:
    """Insert one ``alert_rules`` row straight into PostgreSQL, bypassing the request schema.

    This is how a rule saved before the character rule landed is held: PostgreSQL stores a C0
    control character in the ``text`` columns and no current request may supply one. The
    insert runs on its own session, so the shared session has never loaded the row and the
    ``PATCH`` that follows reads the stored text from the table rather than from an identity
    map.
    """
    async with database.factory() as session:
        rule_id = await session.scalar(
            sa.text(
                "INSERT INTO alert_rules "
                "(name, metric, comparison, threshold, unit, target, severity) "
                "VALUES (:name, :metric, :comparison, :threshold, :unit, :target, 'critical') "
                "RETURNING id"
            ),
            {
                "name": name,
                "metric": metric,
                "comparison": comparison,
                "threshold": threshold,
                "unit": unit,
                "target": target,
            },
        )
        await session.commit()
    assert rule_id is not None, "the insert returned no id"
    return int(rule_id)


async def _stored_rule(database: _Database, rule_id: int) -> AlertRule:
    """Read one ``alert_rules`` row back through a fresh session, straight from the table."""
    async with database.factory() as session:
        row = await session.get(AlertRule, rule_id)
    assert row is not None, f"alert rule {rule_id} is missing"
    return row


@pytest.mark.parametrize(
    ("comparison", "metric", "threshold", "unit", "legacy_target"),
    [
        pytest.param("gt", "cpu.usage_total", 90.0, "%", "ngi\x07nx", id="metric-rule"),
        pytest.param("absent", "process.present", None, "", "ngi\x07nx.service", id="absent-rule"),
    ],
)
async def test_a_rule_stored_with_legacy_text_accepts_an_unrelated_patch(
    client: httpx.AsyncClient,
    database: _Database,
    admin_headers: dict[str, str],
    comparison: str,
    metric: str,
    threshold: float | None,
    unit: str,
    legacy_target: str,
) -> None:
    """A PATCH that leaves the legacy text alone answers 200 and stores it as it stands."""
    legacy_name = "cpu-\x07above-90"
    rule_id = await _store_legacy_rule(
        database,
        name=legacy_name,
        target=legacy_target,
        metric=metric,
        comparison=comparison,
        threshold=threshold,
        unit=unit,
    )

    response = await client.request(
        "PATCH",
        f"/api/v1/alert-rules/{rule_id}",
        headers=admin_headers,
        json={"severity": "warning", "enabled": False},
    )

    assert response.status_code == 200, response.text
    patched = response.json()["rule"]
    assert patched["severity"] == "warning"
    assert patched["enabled"] is False
    assert (patched["name"], patched["target"]) == (legacy_name, legacy_target)

    stored = await _stored_rule(database, rule_id)
    assert (stored.name, stored.target) == (legacy_name, legacy_target)
    assert (stored.severity, stored.enabled) == ("warning", False)


async def test_a_legacy_rule_is_still_judged_by_the_cross_field_rules(
    client: httpx.AsyncClient,
    database: _Database,
    admin_headers: dict[str, str],
) -> None:
    """The stored legacy text does not excuse a patch that leaves the rule invalid."""
    rule_id = await _store_legacy_rule(database, name="cpu-\x07above-90", target="ngi\x07nx")

    response = await client.request(
        "PATCH",
        f"/api/v1/alert-rules/{rule_id}",
        headers=admin_headers,
        json={"channels": ["email"]},
    )

    assert response.status_code == 422
    error = response.json()["error"]
    assert set(error) == {"code", "message", "details"}
    assert error["code"] == "validation_error"
    assert set(error["details"]["fields"]) == {"body"}
    assert "channel_config.recipients" in error["details"]["fields"]["body"]
    stored = await _stored_rule(database, rule_id)
    assert stored.channels == []
    assert (stored.name, stored.target) == ("cpu-\x07above-90", "ngi\x07nx")


async def test_a_patch_supplying_a_control_character_still_names_the_field(
    client: httpx.AsyncClient,
    database: _Database,
    admin_headers: dict[str, str],
) -> None:
    """A legacy row stays editable, but the patch's own control character is still refused."""
    rule_id = await _store_legacy_rule(database, name="cpu-\x07above-90", target="ngi\x07nx")

    for field, value in (("name", "cpu-\x07above-95"), ("target", "ngi\x07nx.service")):
        response = await client.request(
            "PATCH",
            f"/api/v1/alert-rules/{rule_id}",
            headers=admin_headers,
            json={field: value},
        )

        assert response.status_code == 422, response.text
        error = response.json()["error"]
        assert set(error) == {"code", "message", "details"}
        assert error["code"] == "validation_error"
        assert set(error["details"]["fields"]) == {field}

    stored = await _stored_rule(database, rule_id)
    assert (stored.name, stored.target) == ("cpu-\x07above-90", "ngi\x07nx")


# ---------------------------------------------------------------------------- overrides


async def test_an_override_upserts_and_answers_under_override(
    client: httpx.AsyncClient,
    database: _Database,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    rule = await _create_rule(client, admin_headers)
    admin = admin_headers
    path = f"/api/v1/alert-rules/{rule['id']}/overrides/{database.host_id}"

    created = await client.request(
        "PUT", path, headers=admin, json={"threshold": 70, "consecutive_breaches": 1}
    )

    assert created.status_code == 200
    body = created.json()
    assert set(body) == {"override"}
    assert body["override"] == {
        "rule_id": rule["id"],
        "host_id": database.host_id,
        "threshold": 70.0,
        "consecutive_breaches": 1,
        "target": None,
        "enabled": None,
    }

    # A second put that sets one member leaves the others as they stand.
    partial = await client.request("PUT", path, headers=admin, json={"enabled": False})
    assert partial.status_code == 200
    assert partial.json()["override"]["threshold"] == 70.0
    assert partial.json()["override"]["consecutive_breaches"] == 1
    assert partial.json()["override"]["enabled"] is False

    # An explicit null returns a member to the rule's own value.
    cleared = await client.request("PUT", path, headers=admin, json={"threshold": None})
    assert cleared.status_code == 200
    assert cleared.json()["override"]["threshold"] is None
    assert cleared.json()["override"]["enabled"] is False

    listed = await client.request("GET", "/api/v1/alert-rules", headers=viewer_headers)
    assert listed.json() == [
        {
            "rule": {**rule, "channel_config": {"recipient_count": 1}},
            "overrides": [cleared.json()["override"]],
        }
    ]


async def test_an_override_threshold_is_bounded_by_the_rules_metric(
    client: httpx.AsyncClient,
    database: _Database,
    admin_headers: dict[str, str],
) -> None:
    percent_rule = await _create_rule(client, admin_headers)
    absent_rule = await _create_rule(client, admin_headers, **_absent_payload(name="nginx-absent"))
    admin = admin_headers

    over_bound = await client.request(
        "PUT",
        f"/api/v1/alert-rules/{percent_rule['id']}/overrides/{database.host_id}",
        headers=admin,
        json={"threshold": 150},
    )
    assert over_bound.status_code == 422
    error = over_bound.json()["error"]
    assert error["code"] == "validation_error"
    assert set(error["details"]["fields"]) == {"threshold"}

    at_bound = await client.request(
        "PUT",
        f"/api/v1/alert-rules/{percent_rule['id']}/overrides/{database.host_id}",
        headers=admin,
        json={"threshold": 100},
    )
    assert at_bound.status_code == 200
    assert at_bound.json()["override"]["threshold"] == 100.0

    negative = await client.request(
        "PUT",
        f"/api/v1/alert-rules/{absent_rule['id']}/overrides/{database.host_id}",
        headers=admin,
        json={"threshold": -1},
    )
    assert negative.status_code == 422
    assert set(negative.json()["error"]["details"]["fields"]) == {"threshold"}


async def test_an_override_for_an_unknown_rule_or_host_is_not_found(
    client: httpx.AsyncClient,
    database: _Database,
    admin_headers: dict[str, str],
) -> None:
    rule = await _create_rule(client, admin_headers)
    admin = admin_headers

    unknown_rule = await client.request(
        "PUT",
        f"/api/v1/alert-rules/999999/overrides/{database.host_id}",
        headers=admin,
        json={"threshold": 70},
    )
    assert unknown_rule.status_code == 404
    assert unknown_rule.json()["error"]["details"] == {"rule_id": 999999}

    unknown_rule_without_threshold = await client.request(
        "PUT",
        f"/api/v1/alert-rules/999999/overrides/{database.host_id}",
        headers=admin,
        json={},
    )
    assert unknown_rule_without_threshold.status_code == 404

    unknown_host = await client.request(
        "PUT",
        f"/api/v1/alert-rules/{rule['id']}/overrides/{UNKNOWN_HOST_ID}",
        headers=admin,
        json={"threshold": 70},
    )
    assert unknown_host.status_code == 404
    assert unknown_host.json()["error"]["details"] == {"host_id": UNKNOWN_HOST_ID}


async def test_an_override_for_a_malformed_host_id_is_422_invalid_host_id(
    client: httpx.AsyncClient,
    database: _Database,
    admin_headers: dict[str, str],
) -> None:
    """A ``host_id`` that is not a 26-character uppercase ULID is ``422 invalid_host_id``.

    The gate runs before the rule is loaded (plan 0.7.2), so a malformed override host id
    answers the same fixed message a malformed ``host_ids`` query entry gives whatever rule
    id sits in the path: it echoes nothing and stores no override row.
    """
    rule = await _create_rule(client, admin_headers)
    malformed = "not-an-ulid"

    for rule_id, body in ((rule["id"], {"threshold": 70}), (999999, {})):
        response = await client.request(
            "PUT",
            f"/api/v1/alert-rules/{rule_id}/overrides/{malformed}",
            headers=admin_headers,
            json=body,
        )
        assert response.status_code == 422
        assert response.json() == {
            "error": {
                "code": "invalid_host_id",
                "message": "host_id must be a 26-character uppercase ULID",
                "details": {},
            }
        }
        assert malformed not in response.text

    stored = (
        (
            await database.session.execute(
                sa.select(AlertRuleOverride).execution_options(populate_existing=True)
            )
        )
        .scalars()
        .all()
    )
    assert list(stored) == []


# ------------------------------------------------------------------------------- roles


async def test_every_route_requires_a_token(
    client: httpx.AsyncClient,
    database: _Database,
) -> None:

    for method, path, body in (
        ("GET", "/api/v1/alert-rules", None),
        ("POST", "/api/v1/alert-rules", _rule_payload()),
        ("PATCH", "/api/v1/alert-rules/1", {"threshold": 50}),
        ("PUT", f"/api/v1/alert-rules/1/overrides/{database.host_id}", {"threshold": 50}),
        ("GET", "/api/v1/alerts", None),
        ("POST", "/api/v1/alerts/1/ack", {}),
        ("POST", "/api/v1/alerts/1/resolve", {}),
        (
            "POST",
            "/api/v1/alerts/1/silence",
            {"until": (NOW + timedelta(hours=1)).isoformat(), "reason": "maintenance"},
        ),
    ):
        response = await client.request(method, path, json=body)
        assert response.status_code == 401, (method, path, response.status_code)
        assert response.json()["error"]["code"] == "unauthorized"


async def test_the_role_gates_hold_on_every_route(
    client: httpx.AsyncClient,
    database: _Database,
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    rule = await _create_rule(client, admin_headers, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))
    listed = await client.request("GET", "/api/v1/alerts", headers=viewer_headers)
    alert_id = listed.json()[0]["instance"]["id"]

    viewer = viewer_headers
    operator = operator_headers
    admin = admin_headers

    # A viewer reads both lists and nothing else.
    assert (await client.request("GET", "/api/v1/alert-rules", headers=viewer)).status_code == 200
    assert (await client.request("GET", "/api/v1/alerts", headers=viewer)).status_code == 200
    for method, path, body in (
        ("POST", "/api/v1/alert-rules", _rule_payload(name="viewer-rule")),
        ("PATCH", f"/api/v1/alert-rules/{rule['id']}", {"threshold": 50}),
        (
            "PUT",
            f"/api/v1/alert-rules/{rule['id']}/overrides/{database.host_id}",
            {"threshold": 50},
        ),
        ("POST", f"/api/v1/alerts/{alert_id}/ack", {}),
        ("POST", f"/api/v1/alerts/{alert_id}/resolve", {}),
        (
            "POST",
            f"/api/v1/alerts/{alert_id}/silence",
            {"until": (NOW + timedelta(hours=1)).isoformat(), "reason": "maintenance"},
        ),
    ):
        response = await client.request(method, path, headers=viewer, json=body)
        assert response.status_code == 403, (method, path, response.status_code)
        assert response.json()["error"]["code"] == "forbidden"

    # An operator acts on alerts but writes no rule.
    assert (
        await client.request(
            "POST",
            f"/api/v1/alerts/{alert_id}/ack",
            headers=operator,
            json={"note": "looking at it"},
        )
    ).status_code == 200
    for method, path, body in (
        ("POST", "/api/v1/alert-rules", _rule_payload(name="operator-rule")),
        ("PATCH", f"/api/v1/alert-rules/{rule['id']}", {"threshold": 50}),
        (
            "PUT",
            f"/api/v1/alert-rules/{rule['id']}/overrides/{database.host_id}",
            {"threshold": 50},
        ),
    ):
        response = await client.request(method, path, headers=operator, json=body)
        assert response.status_code == 403, (method, path, response.status_code)

    # An admin may write rules.
    assert (
        await client.request(
            "PATCH",
            f"/api/v1/alert-rules/{rule['id']}",
            headers=admin,
            json={"threshold": 91},
        )
    ).status_code == 200


# ----------------------------------------------------------------------- alert listing


async def test_a_firing_instance_is_listed_with_its_rule_and_host(
    client: httpx.AsyncClient,
    database: _Database,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    rule = await _create_rule(client, admin_headers, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))

    response = await client.request("GET", "/api/v1/alerts", headers=viewer_headers)

    assert response.status_code == 200
    rows = response.json()
    assert len(rows) == 1
    row = rows[0]
    assert row["rule"] == {**rule, "channel_config": {"recipient_count": 1}}
    instance = row["instance"]
    assert instance["state"] == "firing"
    assert instance["host_id"] == database.host_id
    assert instance["rule_id"] == rule["id"]
    assert instance["target"] == ""
    assert instance["severity"] == "critical"
    assert instance["value"] == 95.0
    # The count the evaluator recorded for the two breaching reports.
    assert instance["breach_count"] == 2
    assert instance["resolved_at"] is None
    assert datetime.fromisoformat(instance["started_at"]) == NOW
    host = row["host"]
    assert host["id"] == database.host_id
    assert host["name"] == "sim-host-a"
    assert host["status"] == "up"
    assert host["open_alerts"] == 1
    assert host["clock_offset_ms"] is None
    assert host["labels"] == {}


async def test_a_pending_instance_is_listed_before_it_fires(
    database: _Database,
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    await _create_rule(client, admin_headers, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))

    response = await client.request("GET", "/api/v1/alerts", headers=viewer_headers)

    rows = response.json()
    assert [row["instance"]["state"] for row in rows] == ["pending"]
    assert rows[0]["instance"]["value"] == 95.0
    assert rows[0]["instance"]["breach_count"] == 1
    assert rows[0]["host"]["open_alerts"] == 1


async def test_a_recovered_instance_is_listed_without_a_breach_count(
    database: _Database,
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    """Recovery resets the state row to 0; the resolved instance reports ``None``, not 0."""
    await _create_rule(client, admin_headers, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))
    await _evaluate(database, _report(usage_idle=90.0, sequence=2), now=NOW + timedelta(seconds=60))

    # The count the instance had while open is gone from the state row.
    assert await _state_breach_count(database) == 0

    response = await client.request(
        "GET",
        "/api/v1/alerts",
        headers=viewer_headers,
        params={"state": "resolved"},
    )

    assert response.status_code == 200
    instance = response.json()[0]["instance"]
    assert instance["state"] == "resolved"
    assert instance["breach_count"] is None
    assert instance["value"] is None


async def test_an_open_instance_without_a_state_row_reports_no_breach_count(
    client: httpx.AsyncClient,
    database: _Database,
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    """A missing state row is reported as ``None``: the count is never fabricated as 0."""
    await _create_rule(client, admin_headers, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))
    await database.session.execute(sa.delete(AlertRuleState))
    await database.session.commit()

    listed = await client.request("GET", "/api/v1/alerts", headers=viewer_headers)
    assert listed.status_code == 200
    instance = listed.json()[0]["instance"]
    assert instance["state"] == "firing"
    assert instance["breach_count"] is None
    assert instance["value"] is None

    acked = await client.request(
        "POST",
        f"/api/v1/alerts/{instance['id']}/ack",
        headers=operator_headers,
    )
    assert acked.status_code == 200
    assert acked.json()["instance"]["breach_count"] is None
    assert acked.json()["instance"]["value"] is None


async def test_the_alert_list_filters_by_state_and_host(
    client: httpx.AsyncClient,
    database: _Database,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    await _create_rule(client, admin_headers, channels=[])
    await _create_rule(
        client,
        admin_headers,
        channels=[],
        name="mem-above-95",
        metric="mem.used_percent",
        threshold=95,
    )
    await _evaluate(database, _report(usage_idle=5.0, used_percent=97.0))
    await _evaluate(database, _report(usage_idle=5.0, used_percent=97.0, sequence=1))
    # CPU keeps breaching and its instance stays firing; memory recovers and resolves.
    await _evaluate(database, _report(usage_idle=5.0, used_percent=40.0, sequence=2))
    viewer = viewer_headers

    firing = await client.request(
        "GET", "/api/v1/alerts", headers=viewer, params={"state": "firing"}
    )
    assert [row["instance"]["state"] for row in firing.json()] == ["firing"]

    resolved = await client.request(
        "GET", "/api/v1/alerts", headers=viewer, params={"state": "resolved"}
    )
    assert [row["instance"]["state"] for row in resolved.json()] == ["resolved"]

    mine = await client.request(
        "GET",
        "/api/v1/alerts",
        headers=viewer,
        params={"host_id": database.host_id},
    )
    assert len(mine.json()) == 2

    nobody = await client.request(
        "GET", "/api/v1/alerts", headers=viewer, params={"host_id": UNKNOWN_HOST_ID}
    )
    assert nobody.status_code == 200
    assert nobody.json() == []

    # A blank filter is read as absent, exactly like an HTML form's empty field.
    blank = await client.request(
        "GET",
        "/api/v1/alerts",
        headers=viewer,
        params={"state": "  ", "host_id": ""},
    )
    assert blank.status_code == 200
    assert len(blank.json()) == 2

    refused = await client.request(
        "GET", "/api/v1/alerts", headers=viewer, params={"state": "exploded"}
    )
    assert refused.status_code == 422
    error = refused.json()["error"]
    assert error["code"] == "validation_error"
    assert set(error["details"]["fields"]) == {"state"}


async def test_the_alert_list_window_selects_the_instances_that_overlap_it(
    database: _Database,
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    await _create_rule(client, admin_headers, channels=[])
    await _create_rule(
        client,
        admin_headers,
        channels=[],
        name="mem-above-95",
        metric="mem.used_percent",
        threshold=95,
    )
    await _evaluate(database, _report(usage_idle=5.0, used_percent=97.0), now=NOW)
    await _evaluate(
        database,
        _report(usage_idle=5.0, used_percent=97.0, sequence=1),
        now=NOW + timedelta(minutes=30),
    )
    # The memory alert recovers an hour after it opened, so it is resolved inside the window
    # while the CPU alert stays open.
    await _evaluate(
        database,
        _report(usage_idle=5.0, used_percent=40.0, sequence=2),
        now=NOW + timedelta(hours=1),
    )
    viewer = viewer_headers

    before = (NOW - timedelta(hours=1)).isoformat()
    after_resolved = (NOW + timedelta(hours=2)).isoformat()
    later = (NOW + timedelta(hours=3)).isoformat()

    covering = await client.request(
        "GET", "/api/v1/alerts", headers=viewer, params={"from": before, "to": after_resolved}
    )
    assert covering.status_code == 200
    assert [row["instance"]["state"] for row in covering.json()] == ["resolved", "firing"]

    # An instance that opened before the window and is still open is part of it, while the
    # resolved one ended before that window opened and is outside it.
    late = await client.request(
        "GET",
        "/api/v1/alerts",
        headers=viewer,
        params={"from": after_resolved, "to": later},
    )
    assert late.status_code == 200
    assert [row["instance"]["state"] for row in late.json()] == ["firing"]

    ended = await client.request(
        "GET",
        "/api/v1/alerts",
        headers=viewer,
        params={"state": "resolved", "from": after_resolved, "to": later},
    )
    assert ended.status_code == 200
    assert ended.json() == []

    inverted = await client.request(
        "GET", "/api/v1/alerts", headers=viewer, params={"from": after_resolved, "to": before}
    )
    assert inverted.status_code == 422
    assert inverted.json()["error"]["code"] == "invalid_range"


async def test_a_relative_look_back_window_is_resolved_against_the_wall_clock(
    database: _Database,
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    await _create_rule(client, admin_headers, channels=[])
    recent = datetime.now(tz=UTC) - timedelta(minutes=5)
    await _evaluate(database, _report(usage_idle=5.0, collected_at=recent), now=recent)

    response = await client.request(
        "GET",
        "/api/v1/alerts",
        headers=viewer_headers,
        params={"from": "-1h"},
    )

    assert response.status_code == 200
    assert len(response.json()) == 1


async def test_alerts_are_ordered_newest_first(
    database: _Database,
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    await _create_rule(client, admin_headers, channels=[], name="cpu-above-90")
    await _evaluate(database, _report(usage_idle=5.0), now=NOW)
    await _create_rule(
        client,
        admin_headers,
        channels=[],
        name="mem-above-95",
        metric="mem.used_percent",
        threshold=95,
    )
    await _evaluate(
        database,
        _report(usage_idle=5.0, used_percent=97.0, sequence=1),
        now=NOW + timedelta(minutes=1),
    )

    response = await client.request("GET", "/api/v1/alerts", headers=viewer_headers)

    rows = response.json()
    assert [row["rule"]["name"] for row in rows] == ["mem-above-95", "cpu-above-90"]
    assert rows[0]["instance"]["started_at"] > rows[1]["instance"]["started_at"]


# ------------------------------------------------------------------ operator actions


async def test_acknowledge_records_the_actor_once(
    client: httpx.AsyncClient,
    database: _Database,
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    rule = await _create_rule(client, admin_headers, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))
    listed = await client.request("GET", "/api/v1/alerts", headers=viewer_headers)
    alert_id = listed.json()[0]["instance"]["id"]
    operator = operator_headers

    acknowledged = await client.request(
        "POST",
        f"/api/v1/alerts/{alert_id}/ack",
        headers=operator,
        json={"note": "investigating"},
    )

    assert acknowledged.status_code == 200
    body = acknowledged.json()
    assert set(body) == {"instance"}
    instance = body["instance"]
    assert instance["state"] == "acknowledged"
    assert instance["acknowledged_by"] == database.operator_id
    assert datetime.fromisoformat(instance["acknowledged_at"]) is not None
    assert instance["rule_id"] == rule["id"]
    assert instance["value"] == 95.0
    assert instance["breach_count"] == await _state_breach_count(database)

    again = await client.request("POST", f"/api/v1/alerts/{alert_id}/ack", headers=operator)
    assert again.status_code == 200
    assert again.json()["instance"]["acknowledged_at"] == instance["acknowledged_at"]

    events = await _events(database, alert_id)
    assert [event.event_type for event in events] == ["alert_firing", "alert_acknowledged"]
    assert events[-1].actor == database.operator_id
    assert events[0].actor is None


async def test_silence_suppresses_without_changing_the_state(
    client: httpx.AsyncClient,
    database: _Database,
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    await _create_rule(client, admin_headers, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))
    listed = await client.request("GET", "/api/v1/alerts", headers=viewer_headers)
    alert_id = listed.json()[0]["instance"]["id"]
    operator = operator_headers
    until = datetime.now(tz=UTC) + timedelta(hours=2)

    silenced = await client.request(
        "POST",
        f"/api/v1/alerts/{alert_id}/silence",
        headers=operator,
        json={"until": until.isoformat(), "reason": "planned maintenance"},
    )

    assert silenced.status_code == 200
    instance = silenced.json()["instance"]
    assert instance["state"] == "firing"
    assert instance["silence_reason"] == "planned maintenance"
    assert instance["breach_count"] == await _state_breach_count(database)
    assert abs((datetime.fromisoformat(instance["silenced_until"]) - until).total_seconds()) < 1.0

    events = await _events(database, alert_id)
    assert [event.event_type for event in events] == [
        "alert_firing",
        "alert_silenced",
    ]
    assert events[-1].actor == database.operator_id

    still_there = await client.request("GET", "/api/v1/alerts", headers=viewer_headers)
    assert still_there.json()[0]["instance"]["silenced_until"] == instance["silenced_until"]


async def test_silence_refuses_a_past_until_and_a_blank_reason(
    database: _Database,
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    await _create_rule(client, admin_headers, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))
    listed = await client.request("GET", "/api/v1/alerts", headers=viewer_headers)
    alert_id = listed.json()[0]["instance"]["id"]
    operator = operator_headers

    past = await client.request(
        "POST",
        f"/api/v1/alerts/{alert_id}/silence",
        headers=operator,
        json={
            "until": (datetime.now(tz=UTC) - timedelta(hours=1)).isoformat(),
            "reason": "late",
        },
    )
    assert past.status_code == 422
    assert "until" in past.json()["error"]["details"]["fields"]

    blank = await client.request(
        "POST",
        f"/api/v1/alerts/{alert_id}/silence",
        headers=operator,
        json={
            "until": (datetime.now(tz=UTC) + timedelta(hours=1)).isoformat(),
            "reason": "  ",
        },
    )
    assert blank.status_code == 422
    assert "reason" in blank.json()["error"]["details"]["fields"]


async def test_alert_free_text_fields_refuse_control_characters_naming_the_field(
    client: httpx.AsyncClient,
    database: _Database,
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    """A NUL byte or another C0 control in alert free text is refused at the field.

    Before the character rules, a NUL in a rule's ``unit``, an override's ``target`` or a
    silence ``reason`` reached the PostgreSQL driver and answered the field-less "the
    submitted value cannot be stored" envelope, and any other C0 control (BEL here) was
    accepted and stored verbatim. Each body now names the offending field and nothing is
    written.
    """
    rule = await _create_rule(client, admin_headers, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))
    listed = await client.request("GET", "/api/v1/alerts", headers=viewer_headers)
    alert_id = listed.json()[0]["instance"]["id"]

    for unit, target, reason in (
        ("%\x00", "redis\x00server", "maint\x00window"),
        ("%%\x07", "redis\x07server", "maint\x07bell"),
    ):
        created = await client.request(
            "POST",
            "/api/v1/alert-rules",
            headers=admin_headers,
            json=_rule_payload(name="bad-unit", unit=unit),
        )
        _assert_named_field_refusal(created, "unit", _UNIT_TEXT_RULE)

        patched = await client.request(
            "PATCH",
            f"/api/v1/alert-rules/{rule['id']}",
            headers=admin_headers,
            json={"unit": unit},
        )
        _assert_named_field_refusal(patched, "unit", _UNIT_TEXT_RULE)

        override = await client.request(
            "PUT",
            f"/api/v1/alert-rules/{rule['id']}/overrides/{database.host_id}",
            headers=admin_headers,
            json={"target": target},
        )
        _assert_named_field_refusal(override, "target", _TARGET_TEXT_RULE)

        silenced = await client.request(
            "POST",
            f"/api/v1/alerts/{alert_id}/silence",
            headers=operator_headers,
            json={"until": SILENCE_UNTIL.isoformat(), "reason": reason},
        )
        _assert_named_field_refusal(silenced, "reason", _REASON_TEXT_RULE)

    rules = await client.request("GET", "/api/v1/alert-rules", headers=admin_headers)
    assert rules.json() == [{"rule": rule, "overrides": []}]
    assert rules.json()[0]["rule"]["unit"] == "%"

    alerts = await client.request("GET", "/api/v1/alerts", headers=viewer_headers)
    instance = alerts.json()[0]["instance"]
    assert instance["silenced_until"] is None
    assert instance["silence_reason"] is None


async def test_resolve_closes_the_instance_and_later_actions_conflict(
    client: httpx.AsyncClient,
    database: _Database,
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    await _create_rule(client, admin_headers, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))
    listed = await client.request("GET", "/api/v1/alerts", headers=viewer_headers)
    alert_id = listed.json()[0]["instance"]["id"]
    operator = operator_headers

    resolved = await client.request(
        "POST",
        f"/api/v1/alerts/{alert_id}/resolve",
        headers=operator,
        json={"note": "fixed by hand"},
    )

    assert resolved.status_code == 200
    instance = resolved.json()["instance"]
    assert instance["state"] == "resolved"
    assert instance["resolved_at"] is not None
    assert instance["value"] is None
    assert instance["breach_count"] is None

    for action, body in (
        ("ack", {}),
        ("resolve", {}),
        (
            "silence",
            {"until": (datetime.now(tz=UTC) + timedelta(hours=1)).isoformat(), "reason": "late"},
        ),
    ):
        response = await client.request(
            "POST", f"/api/v1/alerts/{alert_id}/{action}", headers=operator, json=body
        )
        assert response.status_code == 409, (action, response.status_code, response.text)
        assert response.json()["error"]["code"] == "conflict"

    events = await _events(database, alert_id)
    assert [event.event_type for event in events] == ["alert_firing", "alert_resolved"]
    assert events[-1].actor == database.operator_id

    # A resolved instance stays listed as history with no open alert counted.
    after = await client.request("GET", "/api/v1/alerts", headers=viewer_headers)
    assert after.json()[0]["instance"]["state"] == "resolved"
    assert after.json()[0]["host"]["open_alerts"] == 0


async def test_operator_actions_on_an_unknown_instance_are_not_found(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
) -> None:
    operator = operator_headers

    for action, body in (
        ("ack", {}),
        ("resolve", {}),
        (
            "silence",
            {
                "until": (datetime.now(tz=UTC) + timedelta(hours=1)).isoformat(),
                "reason": "maintenance",
            },
        ),
    ):
        response = await client.request(
            "POST", f"/api/v1/alerts/999999/{action}", headers=operator, json=body
        )
        assert response.status_code == 404, (action, response.status_code)
        assert response.json()["error"]["details"] == {"alert_id": 999999}


async def test_the_optional_bodies_of_ack_and_resolve_may_be_omitted(
    database: _Database,
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    await _create_rule(client, admin_headers, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))
    listed = await client.request("GET", "/api/v1/alerts", headers=viewer_headers)
    alert_id = listed.json()[0]["instance"]["id"]
    operator = operator_headers

    acked = await client.request("POST", f"/api/v1/alerts/{alert_id}/ack", headers=operator)
    assert acked.status_code == 200
    assert acked.json()["instance"]["state"] == "acknowledged"

    resolved = await client.request("POST", f"/api/v1/alerts/{alert_id}/resolve", headers=operator)
    assert resolved.status_code == 200
    assert resolved.json()["instance"]["state"] == "resolved"


async def test_a_manual_resolve_of_a_pending_instance_closes_it_without_a_firing_event(
    database: _Database,
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    await _create_rule(client, admin_headers, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    listed = await client.request("GET", "/api/v1/alerts", headers=viewer_headers)
    instance = listed.json()[0]["instance"]
    assert instance["state"] == "pending"

    resolved = await client.request(
        "POST",
        f"/api/v1/alerts/{instance['id']}/resolve",
        headers=operator_headers,
    )

    assert resolved.status_code == 200
    assert resolved.json()["instance"]["state"] == "resolved"
    events = await _events(database, instance["id"])
    assert [event.event_type for event in events] == ["alert_resolved"]


async def test_the_rows_the_routes_write_are_the_ones_the_schema_holds(
    client: httpx.AsyncClient,
    database: _Database,
    admin_headers: dict[str, str],
) -> None:
    rule = await _create_rule(client, admin_headers, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))

    async with database.factory() as session:
        stored_rule = await session.get(AlertRule, rule["id"])
        assert stored_rule is not None
        assert stored_rule.metric == "cpu.usage_total"
        assert stored_rule.threshold == 90.0
        instances = (await session.execute(sa.select(AlertInstance))).scalars().all()
        assert [(row.state, row.target) for row in instances] == [("firing", "")]
        override_rows = (await session.execute(sa.select(AlertRuleOverride))).scalars().all()
        assert override_rows == []


# -------------------------------------------------------------------- path id bounds


@pytest.mark.parametrize("bad_id", [2**63, 0, -1])
async def test_an_out_of_range_path_id_is_refused_as_a_validation_error(
    client: httpx.AsyncClient,
    database: _Database,
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    bad_id: int,
) -> None:
    """A path id outside the signed 64-bit range answers ``422``, never a driver ``500``.

    Every id these five routes take is bound to a ``BIGINT`` column, and a value the driver
    refuses would answer ``500 internal_error`` for a caller's typo. The bound refuses it at
    the boundary instead, naming ``id`` in ``details["fields"]`` as any other rejected
    parameter is named.
    """
    admin = admin_headers
    operator = operator_headers
    silence = {
        "until": (datetime.now(tz=UTC) + timedelta(hours=1)).isoformat(),
        "reason": "maintenance",
    }

    for method, path, headers, body in (
        ("PATCH", f"/api/v1/alert-rules/{bad_id}", admin, {"threshold": 50}),
        ("PUT", f"/api/v1/alert-rules/{bad_id}/overrides/{database.host_id}", admin, {}),
        ("POST", f"/api/v1/alerts/{bad_id}/ack", operator, {}),
        ("POST", f"/api/v1/alerts/{bad_id}/resolve", operator, {}),
        ("POST", f"/api/v1/alerts/{bad_id}/silence", operator, silence),
    ):
        response = await client.request(method, path, headers=headers, json=body)
        assert response.status_code == 422, (method, path, response.status_code, response.text)
        error = response.json()["error"]
        assert error["code"] == "validation_error"
        assert error["message"] == "the request failed validation"
        assert "id" in error["details"]["fields"]
