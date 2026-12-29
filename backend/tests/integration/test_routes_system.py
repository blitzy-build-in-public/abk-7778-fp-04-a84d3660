"""Integration tests for ``app.api.routes_system`` against a real PostgreSQL 17 instance.

``GET /api/v1/system/health`` reports the database component from a real probe, and
``POST /api/v1/stream/tickets`` mints into the process-wide store against callers loaded
from real ``users`` rows — neither can be proved with a fake session alone. What is asserted
here over a real schema: the health report answers 200 for a viewer with ``database.ok``
true from a real ``SELECT 1`` while a store that cannot be reached reports
``storage_unavailable`` and still answers 200; the channel status is exactly
``{email: {enabled, from}, slack: {enabled}}`` for an admin and ``403`` for a viewer; a
viewer's ``stream`` ticket is consumable exactly once and then refused; a viewer is refused
a ``logs`` ticket while an operator gets one bound to the host and source it names; and no
ticket value reaches a log record or a response header.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is unset, so
a unit-only run needs no database. Every test works in its own throwaway schema holding the
whole ORM metadata, dropped on the way out. No InfluxDB is touched: the store probe is
replaced with a fake that answers as an unreachable server, which is the degraded state the
report must render.

The harness follows ``tests/integration/test_routes_deployments.py``: a small FastAPI
application carrying the router under ``/api/v1``, the project's ``AppError`` handler
rendered as the uniform envelope at the error's status code, ``get_session`` overridden with
the test's session and ``get_settings_dep`` with a settings stub, access tokens minted with
the real ``create_access_token`` against a stubbed signing key, and requests issued through
``httpx.ASGITransport``.
"""

from __future__ import annotations

import logging
import os
import uuid
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
import sqlalchemy as sa
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

import app.settings as settings_module
from app.api import routes_system
from app.api.deps import get_settings_dep
from app.db import session as db_session
from app.db.models import Base, Host, User
from app.db.session import get_session
from app.influx import client as influx_client
from app.schemas.common import AppError, ErrorCode
from app.security import jwt as jwt_module
from app.security.jwt import create_access_token
from app.security.tickets import TicketResource, params_digest, reset_tickets, tickets
from app.services import notifications, realtime
from app.services.notifications import NotificationHealth
from app.workers.scheduler import JOB_NOTIFICATIONS

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

HOST_NAME = "sim-host-a"
SOURCE_ID = "1"
CONTAINER_ID = "b" * 12

# Assembled at run time so no credential-shaped literal sits in this file; this is a test
# signing key, never a deployed secret.
SECRET = "integration-system" + "-secret" * 8

# The channel configuration the status route reports: the sender it echoes and the two
# credentials it must never echo.
SENDER = "alerts@fleetview.local"
SMTP_PASSWORD = "integration-mailer-credential"
WEBHOOK_URL = "https://hooks.slack.invalid/services/T000/B000/integration-webhook"


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the system route tests need a real PostgreSQL")
    scheme, separator, remainder = raw.partition("://")
    if separator == "" or remainder == "":
        pytest.skip(f"{DSN_ENV} is not a PostgreSQL DSN: cannot run the integration suite")
    if scheme == "postgresql+asyncpg":
        return raw
    if scheme in {"postgresql", "postgres"}:
        return f"postgresql+asyncpg://{remainder}"
    pytest.skip(f"{DSN_ENV} names another driver: the integration suite needs PostgreSQL")


# ------------------------------------------------------------------------------- doubles


class _FakeInflux:
    """The time-series store as the health probe reaches it: unreachable, and nothing else."""

    bootstrap_error: str | None = None

    async def ping(self) -> bool:
        return False


def _settings_stub() -> SimpleNamespace:
    """Return the configuration the routes read, carrying the secrets they must not echo."""
    return SimpleNamespace(
        jwt_secret=SECRET,
        email_channel_enabled=True,
        slack_channel_enabled=True,
        smtp_from=SENDER,
        smtp_host="smtp.internal",
        smtp_username="mailer",
        smtp_password=SMTP_PASSWORD,
        slack_webhook_url=WEBHOOK_URL,
    )


# ------------------------------------------------------------------------------- fixtures


@dataclass
class _Database:
    """The session and the callers one test works with."""

    session: AsyncSession
    engine: AsyncEngine
    host_id: str
    admin_id: int
    operator_id: int
    viewer_id: int


@pytest.fixture(autouse=True)
def _process_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind the configuration the access-token helpers read to a stub, never the environment."""
    stub = _settings_stub()
    monkeypatch.setattr(settings_module, "get_settings", lambda: stub)
    monkeypatch.setattr(jwt_module, "get_settings", lambda: stub)


@pytest.fixture(autouse=True)
def _empty_ticket_store() -> Iterator[None]:
    """Empty the process-wide ticket store around every test."""
    reset_tickets()
    realtime.reset_hub()
    yield
    reset_tickets()
    realtime.reset_hub()


@pytest.fixture
async def database() -> AsyncIterator[_Database]:
    """Yield a session in a private schema holding the whole ORM metadata."""
    dsn = _database_url()
    schema_name = f"routes_system_test_{uuid.uuid4().hex[:12]}"
    admin_engine = create_async_engine(dsn, poolclass=NullPool)
    try:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'CREATE SCHEMA "{schema_name}"'))
        engine = create_async_engine(
            dsn,
            poolclass=NullPool,
            connect_args={"server_settings": {"search_path": schema_name}},
        )
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            factory = async_sessionmaker(bind=engine, expire_on_commit=False)
            async with factory() as session:
                host = Host(name=HOST_NAME)
                admin = User(
                    email="admin@fleetview.test",
                    password_hash="not-a-password-digest",
                    role="admin",
                    is_active=True,
                )
                operator = User(
                    email="operator@fleetview.test",
                    password_hash="not-a-password-digest",
                    role="operator",
                    is_active=True,
                )
                viewer = User(
                    email="viewer@fleetview.test",
                    password_hash="not-a-password-digest",
                    role="viewer",
                    is_active=True,
                )
                session.add_all([host, admin, operator, viewer])
                await session.commit()
                yield _Database(
                    session=session,
                    engine=engine,
                    host_id=host.id,
                    admin_id=int(admin.id),
                    operator_id=int(operator.id),
                    viewer_id=int(viewer.id),
                )
        finally:
            await engine.dispose()
    finally:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
        await admin_engine.dispose()


# --------------------------------------------------------------------------- harness


async def _app_error_response(_request: Request, error: AppError) -> JSONResponse:
    """Render an ``AppError`` as the uniform envelope at its status code, as ``app.main`` does."""
    return JSONResponse(
        status_code=error.status_code,
        content=error.envelope().model_dump(mode="json"),
    )


def _build_app(database: _Database, settings: SimpleNamespace | None = None) -> FastAPI:
    """Build a FastAPI app carrying the router, the error handler and both overrides."""
    app = FastAPI()
    app.include_router(routes_system.router, prefix="/api/v1")
    app.add_exception_handler(AppError, _app_error_response)
    stub = _settings_stub() if settings is None else settings
    app.dependency_overrides[get_session] = lambda: database.session
    app.dependency_overrides[get_settings_dep] = lambda: stub
    return app


async def _request(
    app: FastAPI,
    method: str,
    path: str,
    *,
    payload: dict[str, object] | None = None,
    headers: dict[str, str] | None = None,
) -> httpx.Response:
    """Issue one request against the test app over ASGI, opening no socket."""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        return await client.request(method, path, json=payload, headers=headers)


def _bearer(user_id: int, role: str) -> dict[str, str]:
    """Return the ``Authorization`` header carrying a live access token for ``role``."""
    token, _expires_in = create_access_token(user_id=user_id, role=role)
    return {"Authorization": f"Bearer {token}"}


# --- GET /api/v1/system/health ---------------------------------------------------


async def test_health_probes_the_real_database_and_reports_a_degraded_store(
    database: _Database,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A viewer reads all five components; PostgreSQL answers and the store is unavailable."""
    monkeypatch.setattr(db_session, "get_engine", lambda: database.engine)
    monkeypatch.setattr(influx_client, "get_influx", lambda: _FakeInflux())
    monkeypatch.setattr(
        notifications,
        "health",
        lambda: NotificationHealth(
            ok=True,
            detail="email notification dispatcher running",
            last_failure_at=None,
            last_error=None,
            channels={},
        ),
    )
    # Both bundle candidates are replaced through the seam, so the report does not depend
    # on whether the checkout holds a frontend/dist build.
    monkeypatch.setattr(routes_system, "_bundle_candidates", lambda: (tmp_path,))
    app = _build_app(database)

    response = await _request(
        app,
        "GET",
        "/api/v1/system/health",
        headers=_bearer(database.viewer_id, "viewer"),
    )

    assert response.status_code == 200
    body = response.json()
    assert set(body) == {"database", "influx", "agent_channels", "workers", "static_bundle"}
    assert body["database"] == {"ok": True, "detail": None}
    assert body["influx"] == {"ok": False, "detail": "storage_unavailable"}
    assert set(body["agent_channels"]) == {"ok", "detail"}
    assert body["agent_channels"]["ok"] is True
    assert body["agent_channels"]["detail"].endswith(" connected")
    assert set(body["workers"]) == {"ok", "detail", "jobs"}
    assert body["workers"]["ok"] is True
    assert body["workers"]["detail"] is None
    for job in body["workers"]["jobs"]:
        assert set(job) == {"job", "last_run_at", "last_error"}
    assert body["workers"]["jobs"][-1]["job"] == JOB_NOTIFICATIONS
    assert body["static_bundle"] == {"ok": True, "detail": None}


async def test_health_requires_a_bearer_token(database: _Database) -> None:
    """No token is 401 in the uniform envelope."""
    app = _build_app(database)

    response = await _request(app, "GET", "/api/v1/system/health")

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"


# --- GET /api/v1/settings/channels -----------------------------------------------


async def test_channel_status_serves_an_admin_and_refuses_a_viewer(database: _Database) -> None:
    """An admin reads the two flags and the sender; a viewer is refused 403."""
    app = _build_app(database)

    admin = await _request(
        app,
        "GET",
        "/api/v1/settings/channels",
        headers=_bearer(database.admin_id, "admin"),
    )
    viewer = await _request(
        app,
        "GET",
        "/api/v1/settings/channels",
        headers=_bearer(database.viewer_id, "viewer"),
    )

    assert admin.status_code == 200
    body = admin.json()
    assert set(body) == {"email", "slack"}
    assert set(body["email"]) == {"enabled", "from"}
    assert set(body["slack"]) == {"enabled"}
    assert body["email"] == {"enabled": True, "from": SENDER}
    assert body["slack"] == {"enabled": True}
    assert SMTP_PASSWORD not in admin.text
    assert WEBHOOK_URL not in admin.text
    assert viewer.status_code == 403
    assert viewer.json()["error"]["code"] == "forbidden"


# --- POST /api/v1/stream/tickets -------------------------------------------------


async def test_a_viewers_stream_ticket_is_consumable_exactly_once(
    database: _Database, caplog: pytest.LogCaptureFixture
) -> None:
    """The minted ticket is consumed once and the replay is refused; no log carries it."""
    app = _build_app(database)

    with caplog.at_level(logging.DEBUG, logger="app.api.routes_system"):
        response = await _request(
            app,
            "POST",
            "/api/v1/stream/tickets",
            payload={"resource": "stream"},
            headers=_bearer(database.viewer_id, "viewer"),
        )

    assert response.status_code == 201
    body = response.json()
    assert set(body) == {"ticket", "expires_at"}
    value = body["ticket"]
    assert all(value not in header for header in response.headers.values())
    assert value not in caplog.text

    consumed = await tickets.consume(
        value, user_id=database.viewer_id, resource=TicketResource.stream
    )
    assert consumed.user_id == database.viewer_id
    assert consumed.resource is TicketResource.stream

    with pytest.raises(AppError) as replay:
        await tickets.consume(value, user_id=database.viewer_id, resource=TicketResource.stream)
    assert replay.value.code is ErrorCode.unauthorized
    assert replay.value.message == "invalid or expired ticket"


async def test_a_viewer_is_refused_a_logs_ticket_that_an_operator_receives(
    database: _Database,
) -> None:
    """``logs`` needs ``operator+``, and the operator's ticket is bound to the host and source."""
    app = _build_app(database)
    params = {"host_id": database.host_id, "source_id": SOURCE_ID}
    payload: dict[str, object] = {"resource": "logs", "params": params}

    viewer = await _request(
        app,
        "POST",
        "/api/v1/stream/tickets",
        payload=payload,
        headers=_bearer(database.viewer_id, "viewer"),
    )
    operator = await _request(
        app,
        "POST",
        "/api/v1/stream/tickets",
        payload=payload,
        headers=_bearer(database.operator_id, "operator"),
    )

    assert viewer.status_code == 403
    assert viewer.json()["error"]["code"] == "forbidden"
    assert operator.status_code == 201
    consumed = await tickets.consume(
        operator.json()["ticket"],
        user_id=database.operator_id,
        resource=TicketResource.logs,
        params=params,
    )
    assert consumed.params_digest == params_digest(params)


async def test_an_operator_mints_a_containers_ticket_for_a_real_host(
    database: _Database,
) -> None:
    """``containers`` needs ``operator+`` and binds the ticket to the host and container."""
    app = _build_app(database)
    params = {"host_id": database.host_id, "container_id": CONTAINER_ID}

    response = await _request(
        app,
        "POST",
        "/api/v1/stream/tickets",
        payload={"resource": "containers", "params": params},
        headers=_bearer(database.operator_id, "operator"),
    )

    assert response.status_code == 201
    consumed = await tickets.consume(
        response.json()["ticket"],
        user_id=database.operator_id,
        resource=TicketResource.containers,
        params=params,
    )
    assert consumed.params_digest == params_digest(params)
