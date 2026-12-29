"""Integration tests for ``app.api.routes_services`` against a real PostgreSQL 17 instance.

The router's list read delegates to ``app.services.discovery.list_services``, which is the
only read path that can attach a service's listening ports: discovery remembers the ports
of each host's latest detection in process, so nothing but a real report through
``apply_inventory`` followed by a real HTTP request proves the field reaches the wire. What
is asserted here is that round trip over a real schema: nginx and redis discovered with
ports ``[80]`` and ``[6379]`` come back from ``GET /api/v1/services?host_id=...`` with their
status and ``last_check``; a report without redis turns that row ``down`` with ``ports: []``
and leaves an ``ok`` then ``down`` health history; an unknown service id is ``404
not_found``; a window wider than the hourly bucket's retention is ``422 invalid_range``; and
a request with no bearer token is ``401 unauthorized``.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is unset, so
a unit-only run needs no database. Every test works in its own throwaway schema holding the
whole ORM metadata, dropped on the way out, and no InfluxDB is touched: the window
parameter ``?from=-800d`` is refused by ``app.influx.queries.parse_window`` before any
store is reached.

The harness follows ``tests/unit/test_routes_metrics.py``: a small FastAPI application
carrying the router under ``/api/v1``, the project's ``AppError`` handler rendered as the
uniform envelope at the error's status code, ``get_session`` overridden with the test's
session, access tokens minted with the real ``create_access_token`` against a stubbed
signing key, and requests issued through ``httpx.ASGITransport``.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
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
from app.api import routes_services
from app.db.models import Base, Host, Service, User
from app.db.session import get_session
from app.schemas.agent import InventoryBlock, ListeningPort, ProcessInfo
from app.schemas.common import AppError
from app.security import jwt as jwt_module
from app.security.jwt import create_access_token
from app.services import discovery, realtime

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_NAME = "sim-host-a"

# Assembled at run time so no credential-shaped literal sits in this file; this is a test
# signing key, never a deployed secret.
SECRET = "integration-services" + "-secret" * 8

# A host id in the canonical 26-character ULID shape that names no row in the test schema.
UNKNOWN_HOST_ID = "01BX5ZZKBKACTAV9WEVGEMMVRZ"


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the services route tests need a real PostgreSQL")
    scheme, separator, remainder = raw.partition("://")
    if separator == "" or remainder == "":
        pytest.skip(f"{DSN_ENV} is not a PostgreSQL DSN: cannot run the integration suite")
    if scheme == "postgresql+asyncpg":
        return raw
    if scheme in {"postgresql", "postgres"}:
        return f"postgresql+asyncpg://{remainder}"
    pytest.skip(f"{DSN_ENV} names another driver: the integration suite needs PostgreSQL")


def _iso(moment: datetime) -> str:
    """Render a UTC instant as the ISO-8601 text a client sends in ``from`` or ``to``."""
    return moment.isoformat().replace("+00:00", "Z")


@dataclass
class _Database:
    """The session, host and viewer one test works with."""

    session: AsyncSession
    factory: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    host_id: str
    user_id: int


@pytest.fixture(autouse=True)
def _process_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind the configuration the access-token helpers read to a stub, never the environment.

    ``app.security.jwt`` binds ``get_settings`` at import, so it is patched on that module
    too; the stub carries only the signing key every token in this suite is minted under.
    """
    stub = SimpleNamespace(jwt_secret=SECRET)
    monkeypatch.setattr(settings_module, "get_settings", lambda: stub)
    monkeypatch.setattr(jwt_module, "get_settings", lambda: stub)


@pytest.fixture
async def database() -> AsyncIterator[_Database]:
    """Yield a session in a private schema holding the whole ORM metadata."""
    dsn = _database_url()
    schema_name = f"routes_services_test_{uuid.uuid4().hex[:12]}"
    realtime.reset_hub()
    admin_engine = create_async_engine(dsn, poolclass=NullPool)
    host_id = ""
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
                viewer = User(
                    email="viewer@fleetview.test",
                    password_hash="not-a-password-digest",
                    role="viewer",
                )
                session.add_all([host, viewer])
                await session.commit()
                host_id = host.id
                yield _Database(
                    session=session,
                    factory=factory,
                    engine=engine,
                    host_id=host_id,
                    user_id=viewer.id,
                )
        finally:
            if host_id:
                discovery.forget_host(host_id)
            await engine.dispose()
    finally:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
        await admin_engine.dispose()
        realtime.reset_hub()


# --------------------------------------------------------------------------- fixtures


def _port(port: int, process: str | None, pid: int | None = None) -> ListeningPort:
    return ListeningPort(protocol="tcp", address="127.0.0.1", port=port, pid=pid, process=process)


def _sim_inventory(*, redis: bool = True) -> InventoryBlock:
    """The simulated host's shape: nginx on 80, optionally redis on 6379."""
    processes = [ProcessInfo(pid=21, name="nginx")]
    ports = [_port(80, "nginx", 21)]
    if redis:
        processes.append(ProcessInfo(pid=55, name="redis-server"))
        ports.append(_port(6379, "redis-server", 55))
    return InventoryBlock(
        hostname=HOST_NAME,
        listening_ports=ports,
        processes=processes,
        units=[],
        systemd=False,
    )


async def _report(
    database: _Database,
    inventory: InventoryBlock,
    *,
    now: datetime = NOW,
) -> None:
    """Run one report the way ingest does: apply, commit, then drop the identity map."""
    host = await database.session.get(Host, database.host_id)
    assert host is not None
    await discovery.apply_inventory(database.session, host, inventory, now=now)
    await database.session.commit()
    database.session.expunge_all()


async def _service_id(database: _Database, signature: str) -> int:
    """Return the stored id of the one service with ``signature``."""
    found = await database.session.scalar(
        sa.select(Service.id).where(
            Service.host_id == database.host_id,
            Service.signature == signature,
        )
    )
    assert found is not None
    return int(found)


# --------------------------------------------------------------------------- harness


async def _app_error_response(_request: Request, error: AppError) -> JSONResponse:
    """Render an ``AppError`` as the uniform envelope at its status code, as ``app.main`` does."""
    return JSONResponse(
        status_code=error.status_code,
        content=error.envelope().model_dump(mode="json"),
    )


def _build_app(session: AsyncSession) -> FastAPI:
    """Build a FastAPI app carrying the router, the error handler and the session override."""
    app = FastAPI()
    app.include_router(routes_services.router, prefix="/api/v1")
    app.add_exception_handler(AppError, _app_error_response)
    app.dependency_overrides[get_session] = lambda: session
    return app


async def _get(
    app: FastAPI,
    path: str,
    *,
    params: dict[str, str] | None = None,
    headers: dict[str, str] | None = None,
) -> httpx.Response:
    """Issue one ``GET`` against the test app over ASGI, opening no socket."""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        return await client.get(path, params=params, headers=headers)


def _bearer(database: _Database) -> dict[str, str]:
    """Return the ``Authorization`` header carrying a live viewer access token."""
    token, _expires_in = create_access_token(user_id=database.user_id, role="viewer")
    return {"Authorization": f"Bearer {token}"}


# --------------------------------------------------------------------------- list route


async def test_list_returns_ports_status_and_last_check_for_discovered_services(
    database: _Database,
) -> None:
    """The reported ports reach the wire, and the filters keep their exact-match rules."""
    await _report(database, _sim_inventory(), now=NOW)
    app = _build_app(database.session)

    response = await _get(
        app,
        "/api/v1/services",
        params={"host_id": database.host_id},
        headers=_bearer(database),
    )

    assert response.status_code == 200
    rows = response.json()
    assert [row["service"]["signature"] for row in rows] == ["nginx", "redis"]
    nginx, redis = rows
    assert nginx["status"] == "ok"
    assert nginx["service"]["status"] == "ok"
    assert nginx["service"]["ports"] == [80]
    assert nginx["service"]["unit"] is None
    assert nginx["service"]["display_name"] == "nginx"
    assert datetime.fromisoformat(nginx["last_check"]) == NOW
    assert redis["status"] == "ok"
    assert redis["service"]["ports"] == [6379]
    assert redis["service"]["display_name"] == "Redis"
    assert datetime.fromisoformat(redis["last_check"]) == NOW

    blank_filter = await _get(
        app,
        "/api/v1/services",
        params={"host_id": "", "signature": "   "},
        headers=_bearer(database),
    )
    assert blank_filter.status_code == 200
    assert blank_filter.json() == rows

    exact_signature = await _get(
        app,
        "/api/v1/services",
        params={"host_id": database.host_id, "signature": "redis"},
        headers=_bearer(database),
    )
    assert exact_signature.status_code == 200
    assert [row["service"]["signature"] for row in exact_signature.json()] == ["redis"]

    unmatched = await _get(
        app,
        "/api/v1/services",
        params={"host_id": UNKNOWN_HOST_ID},
        headers=_bearer(database),
    )
    assert unmatched.status_code == 200
    assert unmatched.json() == []


async def test_stopping_redis_flips_its_status_and_clears_its_ports(database: _Database) -> None:
    """A report without redis leaves the row ``down`` with no ports and two events."""
    await _report(database, _sim_inventory(), now=NOW)
    redis_id = await _service_id(database, "redis")
    await _report(database, _sim_inventory(redis=False), now=NOW + timedelta(seconds=30))
    app = _build_app(database.session)

    listed = await _get(
        app,
        "/api/v1/services",
        params={"host_id": database.host_id},
        headers=_bearer(database),
    )

    assert listed.status_code == 200
    rows = {row["service"]["signature"]: row for row in listed.json()}
    assert rows["nginx"]["status"] == "ok"
    assert rows["nginx"]["service"]["ports"] == [80]
    assert rows["redis"]["status"] == "down"
    assert rows["redis"]["service"]["status"] == "down"
    assert rows["redis"]["service"]["ports"] == []
    assert datetime.fromisoformat(rows["redis"]["last_check"]) == NOW + timedelta(seconds=30)

    history = await _get(
        app,
        f"/api/v1/services/{redis_id}/health",
        params={"from": _iso(NOW - timedelta(minutes=1)), "to": _iso(NOW + timedelta(minutes=1))},
        headers=_bearer(database),
    )
    assert history.status_code == 200
    assert [event["status"] for event in history.json()["events"]] == ["ok", "down"]

    # Half-open on ``to``: the ``down`` transition at exactly NOW+30s is outside a window
    # that ends there, so only the transition at NOW comes back.
    bounded = await _get(
        app,
        f"/api/v1/services/{redis_id}/health",
        params={"from": _iso(NOW - timedelta(minutes=1)), "to": _iso(NOW + timedelta(seconds=30))},
        headers=_bearer(database),
    )
    assert bounded.status_code == 200
    assert [event["status"] for event in bounded.json()["events"]] == ["ok"]


# --------------------------------------------------------------------------- error paths


async def test_unknown_service_id_is_not_found(database: _Database) -> None:
    app = _build_app(database.session)

    response = await _get(app, "/api/v1/services/999999/health", headers=_bearer(database))

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"


async def test_window_wider_than_retention_is_invalid_range(database: _Database) -> None:
    await _report(database, _sim_inventory(), now=NOW)
    nginx_id = await _service_id(database, "nginx")
    app = _build_app(database.session)

    response = await _get(
        app,
        f"/api/v1/services/{nginx_id}/health",
        params={"from": "-800d"},
        headers=_bearer(database),
    )

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "invalid_range"


@pytest.mark.parametrize(
    ("path", "params"),
    [
        ("/api/v1/services", {"host_id": HOST_NAME}),
        ("/api/v1/services/1/health", None),
    ],
)
async def test_missing_bearer_token_is_unauthorized(
    database: _Database,
    path: str,
    params: dict[str, str] | None,
) -> None:
    app = _build_app(database.session)

    response = await _get(app, path, params=params)

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"
