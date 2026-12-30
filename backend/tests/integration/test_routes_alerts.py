"""Integration tests for ``app.api.routes_alerts`` against a real PostgreSQL 17 instance.

The eight alert routes of plan 0.7.3 are exercised over ASGI with the real schema, the
real ``app.services.alerting`` state machine and the real request models, so what is
asserted is what a browser receives: the wrapper each answer is published under
(``{rule}``, ``{override}``, ``{instance}``, ``[{rule, overrides}]``, ``[{instance, rule,
host}]``), the role each route requires, and the uniform error envelope for every
refusal. A firing instance is produced the way ingest produces one — two breaching
reports through ``alerting.evaluate_report`` — so the operator actions act on rows the
evaluator wrote, not on fixtures.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is unset,
so a unit-only run needs no database. Every test works in its own throwaway schema
holding the whole ORM metadata, dropped on the way out, and no transport is involved:
the notification workers are never started (rules here carry ``channels: []``) and no
InfluxDB is touched.

The harness follows ``tests/integration/test_routes_services.py``: a small FastAPI
application carrying the router under ``/api/v1``, the project's ``AppError`` handler and
a copy of its request-validation handler so both render the uniform envelope, a session
override over the test's schema, access tokens minted with the real
``create_access_token`` against a stubbed signing key, and requests issued through
``httpx.ASGITransport``.
"""

from __future__ import annotations

import os
import secrets
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
import sqlalchemy as sa
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

import app.settings as settings_module
from app.api import routes_alerts
from app.db.models import (
    AlertEvent,
    AlertInstance,
    AlertRule,
    AlertRuleOverride,
    AlertRuleState,
    Base,
    Host,
    User,
)
from app.db.session import get_session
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
from app.schemas.common import AppError
from app.security import jwt as jwt_module
from app.security.jwt import create_access_token
from app.services import alerting, notifications, realtime

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

NOW = datetime(2026, 5, 4, 10, 15, 0, tzinfo=UTC)
RECIPIENT = "ops@fleetview.local"
PUBLIC_URL = "http://127.0.0.1:20330"

# Assembled at run time so no credential-shaped literal sits in this file; this is a test
# signing key, never a deployed secret.
SECRET = "integration-alerts" + "-secret" * 8

# A host id in the canonical 26-character ULID shape that names no row in the test schema.
UNKNOWN_HOST_ID = "01BX5ZZKBKACTAV9WEVGEMMVRZ"

# The field names ``handle_validation_error`` of ``app.main`` would report for a model-level
# validator: pydantic locates one at the body root, so the name is the location itself.
_ROOT_FIELD = "body"


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the alerts route tests need a real PostgreSQL")
    scheme, separator, remainder = raw.partition("://")
    if separator == "" or remainder == "":
        pytest.skip(f"{DSN_ENV} is not a PostgreSQL DSN: cannot run the integration suite")
    if scheme == "postgresql+asyncpg":
        return raw
    if scheme in {"postgresql", "postgres"}:
        return f"postgresql+asyncpg://{remainder}"
    pytest.skip(f"{DSN_ENV} names another driver: the integration suite needs PostgreSQL")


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
def _process_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind the configuration the token, alert and notification helpers read to stubs.

    ``app.security.jwt`` and ``app.services.notifications`` bound ``get_settings`` at
    import, so both are patched on their own modules; the stub carries the signing key
    every token in this suite is minted under and no notification channel, because no
    rule here notifies.
    """
    jwt_stub = SimpleNamespace(jwt_secret=SECRET)
    service_stub = SimpleNamespace(
        email_channel_enabled=False,
        slack_channel_enabled=False,
        public_url=PUBLIC_URL,
    )
    monkeypatch.setattr(settings_module, "get_settings", lambda: jwt_stub)
    monkeypatch.setattr(jwt_module, "get_settings", lambda: jwt_stub)
    monkeypatch.setattr(notifications, "get_settings", lambda: service_stub)
    alerting.reset_alerting()
    notifications.reset_notifications()
    realtime.reset_hub()


@pytest.fixture
async def database() -> AsyncIterator[_Database]:
    """Yield a session in a private schema holding the whole ORM metadata."""
    dsn = _database_url()
    schema_name = f"routes_alerts_test_{secrets.token_hex(6)}"
    admin_engine: AsyncEngine = create_async_engine(dsn, poolclass=NullPool)
    realtime.reset_hub()
    engine: AsyncEngine | None = None
    try:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'CREATE SCHEMA "{schema_name}"'))
        engine = create_async_engine(
            dsn,
            poolclass=NullPool,
            connect_args={"server_settings": {"search_path": schema_name}},
        )
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        factory = async_sessionmaker(bind=engine, expire_on_commit=False)
        async with factory() as session:
            host = Host(
                name="sim-host-a",
                status="up",
                last_report_at=NOW,
                report_interval_seconds=30,
            )
            admin = User(
                email="admin@fleetview.test",
                password_hash="not-a-password-digest",
                role="admin",
            )
            operator = User(
                email="operator@fleetview.test",
                password_hash="not-a-password-digest",
                role="operator",
            )
            viewer = User(
                email="viewer@fleetview.test",
                password_hash="not-a-password-digest",
                role="viewer",
            )
            session.add_all([host, admin, operator, viewer])
            await session.commit()
            yield _Database(
                session=session,
                factory=factory,
                engine=engine,
                host_id=host.id,
                admin_id=admin.id,
                operator_id=operator.id,
                viewer_id=viewer.id,
            )
    finally:
        alerting.reset_alerting()
        notifications.reset_notifications()
        realtime.reset_hub()
        if engine is not None:
            await engine.dispose()
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
        await admin_engine.dispose()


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


# --------------------------------------------------------------------------- harness


async def _app_error_response(_request: Request, error: AppError) -> JSONResponse:
    """Render an ``AppError`` as the uniform envelope at its status code, as ``app.main`` does."""
    return JSONResponse(
        status_code=error.status_code,
        content=error.envelope().model_dump(mode="json"),
    )


async def _validation_error_response(
    _request: Request, error: RequestValidationError
) -> JSONResponse:
    """Render a rejected body or query parameter the way ``app.main`` does.

    Copied in shape from ``app.main.handle_validation_error``: only pydantic's message
    survives, keyed by the last string element of its location, so a test can assert both
    the status and the field name the dashboard reads from ``details["fields"]``.
    """
    fields: dict[str, str] = {}
    for entry in error.errors():
        parts = [part for part in entry.get("loc", ()) if isinstance(part, (str, int))]
        if (
            parts
            and isinstance(parts[0], str)
            and parts[0] in {"body", "query", "path", "header", "cookie"}
        ):
            parts = parts[1:]
        name = next((part for part in reversed(parts) if isinstance(part, str)), _ROOT_FIELD)
        fields.setdefault(name, str(entry.get("msg", "invalid value")))
    return JSONResponse(
        status_code=422,
        content={
            "error": {
                "code": "validation_error",
                "message": "the request failed validation",
                "details": {"fields": fields},
            }
        },
    )


def _build_app(session: AsyncSession) -> FastAPI:
    """Build a FastAPI app carrying the router, the error handlers and the session override."""
    app = FastAPI()
    app.include_router(routes_alerts.router, prefix="/api/v1")
    app.add_exception_handler(AppError, _app_error_response)
    app.add_exception_handler(RequestValidationError, _validation_error_response)
    app.dependency_overrides[get_session] = lambda: session
    return app


async def _request(
    app: FastAPI,
    method: str,
    path: str,
    *,
    headers: dict[str, str] | None = None,
    params: dict[str, str] | None = None,
    json_body: Any = None,
) -> httpx.Response:
    """Issue one request against the test app over ASGI, opening no socket."""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        return await client.request(method, path, headers=headers, params=params, json=json_body)


def _bearer(database: _Database, role: str) -> dict[str, str]:
    """Return the ``Authorization`` header carrying a live access token for ``role``."""
    user_id = {
        "admin": database.admin_id,
        "operator": database.operator_id,
        "viewer": database.viewer_id,
    }[role]
    token, _expires_in = create_access_token(user_id=user_id, role=role)
    return {"Authorization": f"Bearer {token}"}


async def _create_rule(app: FastAPI, database: _Database, **overrides: Any) -> dict[str, Any]:
    """Create one rule as the admin and return its ``rule`` member."""
    response = await _request(
        app,
        "POST",
        "/api/v1/alert-rules",
        headers=_bearer(database, "admin"),
        json_body=_rule_payload(**overrides),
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


# -------------------------------------------------------------------------- rule reads


async def test_the_rules_list_starts_empty(database: _Database) -> None:
    app = _build_app(database.session)

    response = await _request(
        app, "GET", "/api/v1/alert-rules", headers=_bearer(database, "viewer")
    )

    assert response.status_code == 200
    assert response.json() == []


async def test_an_admin_creates_a_rule_and_it_round_trips_under_rule(
    database: _Database,
) -> None:
    app = _build_app(database.session)

    created = await _request(
        app,
        "POST",
        "/api/v1/alert-rules",
        headers=_bearer(database, "admin"),
        json_body=_rule_payload(),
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

    listed = await _request(app, "GET", "/api/v1/alert-rules", headers=_bearer(database, "viewer"))
    assert listed.status_code == 200
    assert listed.json() == [{"rule": rule, "overrides": []}]


async def test_a_duplicate_rule_name_is_a_conflict(database: _Database) -> None:
    app = _build_app(database.session)
    await _create_rule(app, database)

    response = await _request(
        app,
        "POST",
        "/api/v1/alert-rules",
        headers=_bearer(database, "admin"),
        json_body=_rule_payload(),
    )

    assert response.status_code == 409
    error = response.json()["error"]
    assert error["code"] == "conflict"
    assert error["details"] == {"name": "cpu-above-90"}


async def test_rule_create_refuses_the_cross_field_violations(database: _Database) -> None:
    app = _build_app(database.session)
    admin = _bearer(database, "admin")

    absent_without_target = await _request(
        app,
        "POST",
        "/api/v1/alert-rules",
        headers=admin,
        json_body=_absent_payload(target=""),
    )
    assert absent_without_target.status_code == 422
    error = absent_without_target.json()["error"]
    assert error["code"] == "validation_error"
    assert any("target" in message for message in error["details"]["fields"].values())

    email_without_recipients = await _request(
        app,
        "POST",
        "/api/v1/alert-rules",
        headers=admin,
        json_body=_rule_payload(name="no-recipients", channel_config=None),
    )
    assert email_without_recipients.status_code == 422
    assert any(
        "recipients" in message
        for message in email_without_recipients.json()["error"]["details"]["fields"].values()
    )

    breach_count = await _request(
        app,
        "POST",
        "/api/v1/alert-rules",
        headers=admin,
        json_body=_rule_payload(name="too-many-breaches", consecutive_breaches=11),
    )
    assert breach_count.status_code == 422
    # A cross-field rule is a model-level validator, so pydantic locates it at the body root.
    assert any(
        "consecutive_breaches" in message
        for message in breach_count.json()["error"]["details"]["fields"].values()
    )

    repeat_interval = await _request(
        app,
        "POST",
        "/api/v1/alert-rules",
        headers=admin,
        json_body=_rule_payload(name="too-short-repeat", repeat_interval_seconds=30),
    )
    assert repeat_interval.status_code == 422
    assert any(
        "repeat_interval_seconds" in message
        for message in repeat_interval.json()["error"]["details"]["fields"].values()
    )

    percent_bound = await _request(
        app,
        "POST",
        "/api/v1/alert-rules",
        headers=admin,
        json_body=_rule_payload(name="over-100", threshold=101),
    )
    assert percent_bound.status_code == 422
    assert any(
        "threshold" in message
        for message in percent_bound.json()["error"]["details"]["fields"].values()
    )

    listed = await _request(app, "GET", "/api/v1/alert-rules", headers=_bearer(database, "viewer"))
    assert listed.json() == []


async def test_an_absent_rule_round_trips_with_a_null_threshold(database: _Database) -> None:
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        "/api/v1/alert-rules",
        headers=_bearer(database, "admin"),
        json_body=_absent_payload(),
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


async def test_a_patch_applies_only_the_supplied_members(database: _Database) -> None:
    app = _build_app(database.session)
    rule = await _create_rule(app, database)

    response = await _request(
        app,
        "PATCH",
        f"/api/v1/alert-rules/{rule['id']}",
        headers=_bearer(database, "admin"),
        json_body={"threshold": 88, "severity": "warning"},
    )

    assert response.status_code == 200
    patched = response.json()["rule"]
    assert patched["threshold"] == 88.0
    assert patched["severity"] == "warning"
    assert patched["name"] == rule["name"]
    assert patched["channels"] == ["email"]
    assert patched["channel_config"] == {"recipients": [RECIPIENT]}

    listed = await _request(app, "GET", "/api/v1/alert-rules", headers=_bearer(database, "viewer"))
    assert listed.json()[0]["rule"]["threshold"] == 88.0


async def test_a_patch_is_judged_on_the_merged_rule_and_stores_nothing_when_refused(
    database: _Database,
) -> None:
    app = _build_app(database.session)
    rule = await _create_rule(app, database)
    admin = _bearer(database, "admin")

    dropped_recipients = await _request(
        app,
        "PATCH",
        f"/api/v1/alert-rules/{rule['id']}",
        headers=admin,
        json_body={"channel_config": None},
    )
    assert dropped_recipients.status_code == 422
    assert dropped_recipients.json()["error"]["details"]["fields"], "the refused field is named"

    over_bound = await _request(
        app,
        "PATCH",
        f"/api/v1/alert-rules/{rule['id']}",
        headers=admin,
        json_body={"threshold": 101},
    )
    assert over_bound.status_code == 422

    absent_on_cpu = await _request(
        app,
        "PATCH",
        f"/api/v1/alert-rules/{rule['id']}",
        headers=admin,
        json_body={"comparison": "absent", "target": "nginx.service"},
    )
    assert absent_on_cpu.status_code == 422

    listed = await _request(app, "GET", "/api/v1/alert-rules", headers=_bearer(database, "viewer"))
    stored = listed.json()[0]["rule"]
    assert stored["threshold"] == 90.0
    assert stored["comparison"] == "gt"
    assert stored["channel_config"] == {"recipients": [RECIPIENT]}


async def test_a_patch_can_clear_the_recipients_of_a_slack_only_rule(
    database: _Database,
) -> None:
    app = _build_app(database.session)
    rule = await _create_rule(app, database, channels=["slack"], channel_config=None)

    response = await _request(
        app,
        "PATCH",
        f"/api/v1/alert-rules/{rule['id']}",
        headers=_bearer(database, "admin"),
        json_body={"threshold": 95, "channel_config": None},
    )

    assert response.status_code == 200
    assert response.json()["rule"]["threshold"] == 95.0


async def test_editing_an_unknown_rule_is_not_found(database: _Database) -> None:
    app = _build_app(database.session)

    response = await _request(
        app,
        "PATCH",
        "/api/v1/alert-rules/999999",
        headers=_bearer(database, "admin"),
        json_body={"threshold": 50},
    )

    assert response.status_code == 404
    error = response.json()["error"]
    assert error["code"] == "not_found"
    assert error["details"] == {"rule_id": 999999}


async def test_renaming_a_rule_onto_another_rules_name_is_a_conflict(
    database: _Database,
) -> None:
    app = _build_app(database.session)
    first = await _create_rule(app, database)
    await _create_rule(app, database, name="mem-above-95", metric="mem.used_percent", threshold=95)

    response = await _request(
        app,
        "PATCH",
        f"/api/v1/alert-rules/{first['id']}",
        headers=_bearer(database, "admin"),
        json_body={"name": "mem-above-95"},
    )

    assert response.status_code == 409
    assert response.json()["error"]["code"] == "conflict"


# ---------------------------------------------------------------------------- overrides


async def test_an_override_upserts_and_answers_under_override(database: _Database) -> None:
    app = _build_app(database.session)
    rule = await _create_rule(app, database)
    admin = _bearer(database, "admin")
    path = f"/api/v1/alert-rules/{rule['id']}/overrides/{database.host_id}"

    created = await _request(
        app, "PUT", path, headers=admin, json_body={"threshold": 70, "consecutive_breaches": 1}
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
    partial = await _request(app, "PUT", path, headers=admin, json_body={"enabled": False})
    assert partial.status_code == 200
    assert partial.json()["override"]["threshold"] == 70.0
    assert partial.json()["override"]["consecutive_breaches"] == 1
    assert partial.json()["override"]["enabled"] is False

    # An explicit null returns a member to the rule's own value.
    cleared = await _request(app, "PUT", path, headers=admin, json_body={"threshold": None})
    assert cleared.status_code == 200
    assert cleared.json()["override"]["threshold"] is None
    assert cleared.json()["override"]["enabled"] is False

    listed = await _request(app, "GET", "/api/v1/alert-rules", headers=_bearer(database, "viewer"))
    assert listed.json() == [{"rule": rule, "overrides": [cleared.json()["override"]]}]


async def test_an_override_threshold_is_bounded_by_the_rules_metric(
    database: _Database,
) -> None:
    app = _build_app(database.session)
    percent_rule = await _create_rule(app, database)
    absent_rule = await _create_rule(app, database, **_absent_payload(name="nginx-absent"))
    admin = _bearer(database, "admin")

    over_bound = await _request(
        app,
        "PUT",
        f"/api/v1/alert-rules/{percent_rule['id']}/overrides/{database.host_id}",
        headers=admin,
        json_body={"threshold": 150},
    )
    assert over_bound.status_code == 422
    error = over_bound.json()["error"]
    assert error["code"] == "validation_error"
    assert set(error["details"]["fields"]) == {"threshold"}

    at_bound = await _request(
        app,
        "PUT",
        f"/api/v1/alert-rules/{percent_rule['id']}/overrides/{database.host_id}",
        headers=admin,
        json_body={"threshold": 100},
    )
    assert at_bound.status_code == 200
    assert at_bound.json()["override"]["threshold"] == 100.0

    negative = await _request(
        app,
        "PUT",
        f"/api/v1/alert-rules/{absent_rule['id']}/overrides/{database.host_id}",
        headers=admin,
        json_body={"threshold": -1},
    )
    assert negative.status_code == 422
    assert set(negative.json()["error"]["details"]["fields"]) == {"threshold"}


async def test_an_override_for_an_unknown_rule_or_host_is_not_found(
    database: _Database,
) -> None:
    app = _build_app(database.session)
    rule = await _create_rule(app, database)
    admin = _bearer(database, "admin")

    unknown_rule = await _request(
        app,
        "PUT",
        f"/api/v1/alert-rules/999999/overrides/{database.host_id}",
        headers=admin,
        json_body={"threshold": 70},
    )
    assert unknown_rule.status_code == 404
    assert unknown_rule.json()["error"]["details"] == {"rule_id": 999999}

    unknown_rule_without_threshold = await _request(
        app,
        "PUT",
        f"/api/v1/alert-rules/999999/overrides/{database.host_id}",
        headers=admin,
        json_body={},
    )
    assert unknown_rule_without_threshold.status_code == 404

    unknown_host = await _request(
        app,
        "PUT",
        f"/api/v1/alert-rules/{rule['id']}/overrides/{UNKNOWN_HOST_ID}",
        headers=admin,
        json_body={"threshold": 70},
    )
    assert unknown_host.status_code == 404
    assert unknown_host.json()["error"]["details"] == {"host_id": UNKNOWN_HOST_ID}


# ------------------------------------------------------------------------------- roles


async def test_every_route_requires_a_token(database: _Database) -> None:
    app = _build_app(database.session)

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
        response = await _request(app, method, path, json_body=body)
        assert response.status_code == 401, (method, path, response.status_code)
        assert response.json()["error"]["code"] == "unauthorized"


async def test_the_role_gates_hold_on_every_route(database: _Database) -> None:
    app = _build_app(database.session)
    rule = await _create_rule(app, database, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))
    listed = await _request(app, "GET", "/api/v1/alerts", headers=_bearer(database, "viewer"))
    alert_id = listed.json()[0]["instance"]["id"]

    viewer = _bearer(database, "viewer")
    operator = _bearer(database, "operator")
    admin = _bearer(database, "admin")

    # A viewer reads both lists and nothing else.
    assert (await _request(app, "GET", "/api/v1/alert-rules", headers=viewer)).status_code == 200
    assert (await _request(app, "GET", "/api/v1/alerts", headers=viewer)).status_code == 200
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
        response = await _request(app, method, path, headers=viewer, json_body=body)
        assert response.status_code == 403, (method, path, response.status_code)
        assert response.json()["error"]["code"] == "forbidden"

    # An operator acts on alerts but writes no rule.
    assert (
        await _request(
            app,
            "POST",
            f"/api/v1/alerts/{alert_id}/ack",
            headers=operator,
            json_body={"note": "looking at it"},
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
        response = await _request(app, method, path, headers=operator, json_body=body)
        assert response.status_code == 403, (method, path, response.status_code)

    # An admin may write rules.
    assert (
        await _request(
            app,
            "PATCH",
            f"/api/v1/alert-rules/{rule['id']}",
            headers=admin,
            json_body={"threshold": 91},
        )
    ).status_code == 200


# ----------------------------------------------------------------------- alert listing


async def test_a_firing_instance_is_listed_with_its_rule_and_host(
    database: _Database,
) -> None:
    app = _build_app(database.session)
    rule = await _create_rule(app, database, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))

    response = await _request(app, "GET", "/api/v1/alerts", headers=_bearer(database, "viewer"))

    assert response.status_code == 200
    rows = response.json()
    assert len(rows) == 1
    row = rows[0]
    assert row["rule"] == rule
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


async def test_a_pending_instance_is_listed_before_it_fires(database: _Database) -> None:
    app = _build_app(database.session)
    await _create_rule(app, database, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))

    response = await _request(app, "GET", "/api/v1/alerts", headers=_bearer(database, "viewer"))

    rows = response.json()
    assert [row["instance"]["state"] for row in rows] == ["pending"]
    assert rows[0]["instance"]["value"] == 95.0
    assert rows[0]["instance"]["breach_count"] == 1
    assert rows[0]["host"]["open_alerts"] == 1


async def test_a_recovered_instance_is_listed_without_a_breach_count(
    database: _Database,
) -> None:
    """Recovery resets the state row to 0; the resolved instance reports ``None``, not 0."""
    app = _build_app(database.session)
    await _create_rule(app, database, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))
    await _evaluate(database, _report(usage_idle=90.0, sequence=2), now=NOW + timedelta(seconds=60))

    # The count the instance had while open is gone from the state row.
    assert await _state_breach_count(database) == 0

    response = await _request(
        app,
        "GET",
        "/api/v1/alerts",
        headers=_bearer(database, "viewer"),
        params={"state": "resolved"},
    )

    assert response.status_code == 200
    instance = response.json()[0]["instance"]
    assert instance["state"] == "resolved"
    assert instance["breach_count"] is None
    assert instance["value"] is None


async def test_an_open_instance_without_a_state_row_reports_no_breach_count(
    database: _Database,
) -> None:
    """A missing state row is reported as ``None``: the count is never fabricated as 0."""
    app = _build_app(database.session)
    await _create_rule(app, database, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))
    await database.session.execute(sa.delete(AlertRuleState))
    await database.session.commit()

    listed = await _request(app, "GET", "/api/v1/alerts", headers=_bearer(database, "viewer"))
    assert listed.status_code == 200
    instance = listed.json()[0]["instance"]
    assert instance["state"] == "firing"
    assert instance["breach_count"] is None
    assert instance["value"] is None

    acked = await _request(
        app,
        "POST",
        f"/api/v1/alerts/{instance['id']}/ack",
        headers=_bearer(database, "operator"),
    )
    assert acked.status_code == 200
    assert acked.json()["instance"]["breach_count"] is None
    assert acked.json()["instance"]["value"] is None


async def test_the_alert_list_filters_by_state_and_host(database: _Database) -> None:
    app = _build_app(database.session)
    await _create_rule(app, database, channels=[])
    await _create_rule(
        app,
        database,
        channels=[],
        name="mem-above-95",
        metric="mem.used_percent",
        threshold=95,
    )
    await _evaluate(database, _report(usage_idle=5.0, used_percent=97.0))
    await _evaluate(database, _report(usage_idle=5.0, used_percent=97.0, sequence=1))
    # CPU keeps breaching and its instance stays firing; memory recovers and resolves.
    await _evaluate(database, _report(usage_idle=5.0, used_percent=40.0, sequence=2))
    viewer = _bearer(database, "viewer")

    firing = await _request(
        app, "GET", "/api/v1/alerts", headers=viewer, params={"state": "firing"}
    )
    assert [row["instance"]["state"] for row in firing.json()] == ["firing"]

    resolved = await _request(
        app, "GET", "/api/v1/alerts", headers=viewer, params={"state": "resolved"}
    )
    assert [row["instance"]["state"] for row in resolved.json()] == ["resolved"]

    mine = await _request(
        app,
        "GET",
        "/api/v1/alerts",
        headers=viewer,
        params={"host_id": database.host_id},
    )
    assert len(mine.json()) == 2

    nobody = await _request(
        app, "GET", "/api/v1/alerts", headers=viewer, params={"host_id": UNKNOWN_HOST_ID}
    )
    assert nobody.status_code == 200
    assert nobody.json() == []

    # A blank filter is read as absent, exactly like an HTML form's empty field.
    blank = await _request(
        app,
        "GET",
        "/api/v1/alerts",
        headers=viewer,
        params={"state": "  ", "host_id": ""},
    )
    assert blank.status_code == 200
    assert len(blank.json()) == 2

    refused = await _request(
        app, "GET", "/api/v1/alerts", headers=viewer, params={"state": "exploded"}
    )
    assert refused.status_code == 422
    error = refused.json()["error"]
    assert error["code"] == "validation_error"
    assert set(error["details"]["fields"]) == {"state"}


async def test_the_alert_list_window_selects_the_instances_that_overlap_it(
    database: _Database,
) -> None:
    app = _build_app(database.session)
    await _create_rule(app, database, channels=[])
    await _create_rule(
        app,
        database,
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
    viewer = _bearer(database, "viewer")

    before = (NOW - timedelta(hours=1)).isoformat()
    after_resolved = (NOW + timedelta(hours=2)).isoformat()
    later = (NOW + timedelta(hours=3)).isoformat()

    covering = await _request(
        app, "GET", "/api/v1/alerts", headers=viewer, params={"from": before, "to": after_resolved}
    )
    assert covering.status_code == 200
    assert [row["instance"]["state"] for row in covering.json()] == ["resolved", "firing"]

    # An instance that opened before the window and is still open is part of it, while the
    # resolved one ended before that window opened and is outside it.
    late = await _request(
        app,
        "GET",
        "/api/v1/alerts",
        headers=viewer,
        params={"from": after_resolved, "to": later},
    )
    assert late.status_code == 200
    assert [row["instance"]["state"] for row in late.json()] == ["firing"]

    ended = await _request(
        app,
        "GET",
        "/api/v1/alerts",
        headers=viewer,
        params={"state": "resolved", "from": after_resolved, "to": later},
    )
    assert ended.status_code == 200
    assert ended.json() == []

    inverted = await _request(
        app, "GET", "/api/v1/alerts", headers=viewer, params={"from": after_resolved, "to": before}
    )
    assert inverted.status_code == 422
    assert inverted.json()["error"]["code"] == "invalid_range"


async def test_a_relative_look_back_window_is_resolved_against_the_wall_clock(
    database: _Database,
) -> None:
    app = _build_app(database.session)
    await _create_rule(app, database, channels=[])
    recent = datetime.now(tz=UTC) - timedelta(minutes=5)
    await _evaluate(database, _report(usage_idle=5.0, collected_at=recent), now=recent)

    response = await _request(
        app,
        "GET",
        "/api/v1/alerts",
        headers=_bearer(database, "viewer"),
        params={"from": "-1h"},
    )

    assert response.status_code == 200
    assert len(response.json()) == 1


async def test_alerts_are_ordered_newest_first(database: _Database) -> None:
    app = _build_app(database.session)
    await _create_rule(app, database, channels=[], name="cpu-above-90")
    await _evaluate(database, _report(usage_idle=5.0), now=NOW)
    await _create_rule(
        app,
        database,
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

    response = await _request(app, "GET", "/api/v1/alerts", headers=_bearer(database, "viewer"))

    rows = response.json()
    assert [row["rule"]["name"] for row in rows] == ["mem-above-95", "cpu-above-90"]
    assert rows[0]["instance"]["started_at"] > rows[1]["instance"]["started_at"]


# ------------------------------------------------------------------ operator actions


async def test_acknowledge_records_the_actor_once(database: _Database) -> None:
    app = _build_app(database.session)
    rule = await _create_rule(app, database, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))
    listed = await _request(app, "GET", "/api/v1/alerts", headers=_bearer(database, "viewer"))
    alert_id = listed.json()[0]["instance"]["id"]
    operator = _bearer(database, "operator")

    acknowledged = await _request(
        app,
        "POST",
        f"/api/v1/alerts/{alert_id}/ack",
        headers=operator,
        json_body={"note": "investigating"},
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

    again = await _request(app, "POST", f"/api/v1/alerts/{alert_id}/ack", headers=operator)
    assert again.status_code == 200
    assert again.json()["instance"]["acknowledged_at"] == instance["acknowledged_at"]

    events = await _events(database, alert_id)
    assert [event.event_type for event in events] == ["alert_firing", "alert_acknowledged"]
    assert events[-1].actor == database.operator_id
    assert events[0].actor is None


async def test_silence_suppresses_without_changing_the_state(database: _Database) -> None:
    app = _build_app(database.session)
    await _create_rule(app, database, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))
    listed = await _request(app, "GET", "/api/v1/alerts", headers=_bearer(database, "viewer"))
    alert_id = listed.json()[0]["instance"]["id"]
    operator = _bearer(database, "operator")
    until = datetime.now(tz=UTC) + timedelta(hours=2)

    silenced = await _request(
        app,
        "POST",
        f"/api/v1/alerts/{alert_id}/silence",
        headers=operator,
        json_body={"until": until.isoformat(), "reason": "planned maintenance"},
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

    still_there = await _request(app, "GET", "/api/v1/alerts", headers=_bearer(database, "viewer"))
    assert still_there.json()[0]["instance"]["silenced_until"] == instance["silenced_until"]


async def test_silence_refuses_a_past_until_and_a_blank_reason(database: _Database) -> None:
    app = _build_app(database.session)
    await _create_rule(app, database, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))
    listed = await _request(app, "GET", "/api/v1/alerts", headers=_bearer(database, "viewer"))
    alert_id = listed.json()[0]["instance"]["id"]
    operator = _bearer(database, "operator")

    past = await _request(
        app,
        "POST",
        f"/api/v1/alerts/{alert_id}/silence",
        headers=operator,
        json_body={
            "until": (datetime.now(tz=UTC) - timedelta(hours=1)).isoformat(),
            "reason": "late",
        },
    )
    assert past.status_code == 422
    assert "until" in past.json()["error"]["details"]["fields"]

    blank = await _request(
        app,
        "POST",
        f"/api/v1/alerts/{alert_id}/silence",
        headers=operator,
        json_body={
            "until": (datetime.now(tz=UTC) + timedelta(hours=1)).isoformat(),
            "reason": "  ",
        },
    )
    assert blank.status_code == 422
    assert "reason" in blank.json()["error"]["details"]["fields"]


async def test_resolve_closes_the_instance_and_later_actions_conflict(
    database: _Database,
) -> None:
    app = _build_app(database.session)
    await _create_rule(app, database, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))
    listed = await _request(app, "GET", "/api/v1/alerts", headers=_bearer(database, "viewer"))
    alert_id = listed.json()[0]["instance"]["id"]
    operator = _bearer(database, "operator")

    resolved = await _request(
        app,
        "POST",
        f"/api/v1/alerts/{alert_id}/resolve",
        headers=operator,
        json_body={"note": "fixed by hand"},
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
        response = await _request(
            app, "POST", f"/api/v1/alerts/{alert_id}/{action}", headers=operator, json_body=body
        )
        assert response.status_code == 409, (action, response.status_code, response.text)
        assert response.json()["error"]["code"] == "conflict"

    events = await _events(database, alert_id)
    assert [event.event_type for event in events] == ["alert_firing", "alert_resolved"]
    assert events[-1].actor == database.operator_id

    # A resolved instance stays listed as history with no open alert counted.
    after = await _request(app, "GET", "/api/v1/alerts", headers=_bearer(database, "viewer"))
    assert after.json()[0]["instance"]["state"] == "resolved"
    assert after.json()[0]["host"]["open_alerts"] == 0


async def test_operator_actions_on_an_unknown_instance_are_not_found(
    database: _Database,
) -> None:
    app = _build_app(database.session)
    operator = _bearer(database, "operator")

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
        response = await _request(
            app, "POST", f"/api/v1/alerts/999999/{action}", headers=operator, json_body=body
        )
        assert response.status_code == 404, (action, response.status_code)
        assert response.json()["error"]["details"] == {"alert_id": 999999}


async def test_the_optional_bodies_of_ack_and_resolve_may_be_omitted(
    database: _Database,
) -> None:
    app = _build_app(database.session)
    await _create_rule(app, database, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    await _evaluate(database, _report(usage_idle=5.0, sequence=1))
    listed = await _request(app, "GET", "/api/v1/alerts", headers=_bearer(database, "viewer"))
    alert_id = listed.json()[0]["instance"]["id"]
    operator = _bearer(database, "operator")

    acked = await _request(app, "POST", f"/api/v1/alerts/{alert_id}/ack", headers=operator)
    assert acked.status_code == 200
    assert acked.json()["instance"]["state"] == "acknowledged"

    resolved = await _request(app, "POST", f"/api/v1/alerts/{alert_id}/resolve", headers=operator)
    assert resolved.status_code == 200
    assert resolved.json()["instance"]["state"] == "resolved"


async def test_a_manual_resolve_of_a_pending_instance_closes_it_without_a_firing_event(
    database: _Database,
) -> None:
    app = _build_app(database.session)
    await _create_rule(app, database, channels=[])
    await _evaluate(database, _report(usage_idle=5.0))
    listed = await _request(app, "GET", "/api/v1/alerts", headers=_bearer(database, "viewer"))
    instance = listed.json()[0]["instance"]
    assert instance["state"] == "pending"

    resolved = await _request(
        app,
        "POST",
        f"/api/v1/alerts/{instance['id']}/resolve",
        headers=_bearer(database, "operator"),
    )

    assert resolved.status_code == 200
    assert resolved.json()["instance"]["state"] == "resolved"
    events = await _events(database, instance["id"])
    assert [event.event_type for event in events] == ["alert_resolved"]


async def test_the_rows_the_routes_write_are_the_ones_the_schema_holds(
    database: _Database,
) -> None:
    app = _build_app(database.session)
    rule = await _create_rule(app, database, channels=[])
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
    database: _Database, bad_id: int
) -> None:
    """A path id outside the signed 64-bit range answers ``422``, never a driver ``500``.

    Every id these five routes take is bound to a ``BIGINT`` column, and a value the driver
    refuses would answer ``500 internal_error`` for a caller's typo. The bound refuses it at
    the boundary instead, naming ``id`` in ``details["fields"]`` as any other rejected
    parameter is named.
    """
    app = _build_app(database.session)
    admin = _bearer(database, "admin")
    operator = _bearer(database, "operator")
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
        response = await _request(app, method, path, headers=headers, json_body=body)
        assert response.status_code == 422, (method, path, response.status_code, response.text)
        error = response.json()["error"]
        assert error["code"] == "validation_error"
        assert error["message"] == "the request failed validation"
        assert "id" in error["details"]["fields"]
