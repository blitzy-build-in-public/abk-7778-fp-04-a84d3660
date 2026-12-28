"""Integration tests for ``app.api.routes_hosts`` against a real PostgreSQL 17 instance.

What is asserted here is the wire shape of the host's configuration routes, which two
contracts meet on: plan 0.7.3 publishes ``POST`` and ``PATCH`` on a host's log sources as
``{source}`` and the same two on its service checks as ``{check}``, the dashboard client
reads ``body.source`` and ``body.check``, and the two list routes and the ``DELETE`` stay
what the plan publishes for them — a flat array and an empty ``204``. A write answered flat
would leave the client reading nothing, so every write response is compared field by field
and its top level is held to its one wrapper key. The host edit is the same contract class:
plan 0.7.3 publishes ``PATCH /hosts/{id}`` as ``{host}`` and the dashboard client reads
``body.host``, so the route is held to its wrapper key and to the ``HostRead`` member list
the fleet list returns.

The second contract is ``last_seen_size``: it has no column, so the handler reads the size
the agent reported from the inventory cache ``app.services.topology`` holds, through the
module's public ``latest_inventory`` accessor. A source created, then reported in an
inventory with ``size_bytes`` 48213, comes back from ``PATCH`` with ``last_seen_size``
48213 — the one test here that exercises the accessor and the wrapped write route
together.

Role enforcement is unchanged by the wrapper: a viewer token is refused ``403`` on both
create routes and a request with no ``Authorization`` header is ``401``, and neither
refusal writes a row. A duplicate log source name is ``409 conflict`` with one row left.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is unset, so
a unit-only run needs no database. Every test works in its own throwaway schema holding the
whole ORM metadata, dropped on the way out, and nothing here reaches InfluxDB or a control
channel: ``push_config_sync`` answers ``False`` for a host with no agent connection, which
is the stored-but-not-yet-applied case plan 0.4.2 publishes.

The harness follows ``tests/integration/test_routes_services.py``: a small FastAPI
application carrying the router under ``/api/v1``, the project's ``AppError`` handler
rendered as the uniform envelope at the error's status code, ``get_session`` overridden
with the test's session, access tokens minted with the real ``create_access_token`` against
a stubbed signing key, and requests issued through ``httpx.ASGITransport``.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime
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
from app.api import routes_hosts
from app.db.models import Base, Host, User
from app.db.session import get_session
from app.schemas.agent import InventoryBlock, LogSourceInfo
from app.schemas.common import AppError
from app.security import jwt as jwt_module
from app.security.jwt import create_access_token
from app.services import topology

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_NAME = "sim-host-a"

# The size the agent's inventory reports for the configured source.
REPORTED_SIZE = 48_213

# Assembled at run time so no credential-shaped literal sits in this file; this is a test
# signing key, never a deployed secret.
SECRET = "integration-hosts" + "-secret" * 8


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the hosts route tests need a real PostgreSQL")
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
    """The session, host and two callers one test works with."""

    session: AsyncSession
    factory: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    host_id: str
    admin_id: int
    viewer_id: int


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
    schema_name = f"routes_hosts_test_{uuid.uuid4().hex[:12]}"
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
                admin = User(
                    email="admin@fleetview.test",
                    password_hash="not-a-password-digest",
                    role="admin",
                    is_active=True,
                )
                viewer = User(
                    email="viewer@fleetview.test",
                    password_hash="not-a-password-digest",
                    role="viewer",
                    is_active=True,
                )
                session.add_all([host, admin, viewer])
                await session.commit()
                host_id = host.id
                yield _Database(
                    session=session,
                    factory=factory,
                    engine=engine,
                    host_id=host_id,
                    admin_id=admin.id,
                    viewer_id=viewer.id,
                )
        finally:
            if host_id:
                topology.forget_host(host_id)
            topology.reset_topology()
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


def _build_app(session: AsyncSession) -> FastAPI:
    """Build a FastAPI app carrying the router, the error handler and the session override."""
    app = FastAPI()
    app.include_router(routes_hosts.router, prefix="/api/v1")
    app.add_exception_handler(AppError, _app_error_response)
    app.dependency_overrides[get_session] = lambda: session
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


def _admin(database: _Database) -> dict[str, str]:
    return _bearer(database.admin_id, "admin")


def _viewer(database: _Database) -> dict[str, str]:
    return _bearer(database.viewer_id, "viewer")


def _inventory(source_id: int, path: str) -> InventoryBlock:
    """The inventory a host reports once it follows one configured log source."""
    return InventoryBlock(
        hostname=HOST_NAME,
        interfaces=[],
        listening_ports=[],
        connections=[],
        processes=[],
        units=[],
        containers=[],
        log_sources=[LogSourceInfo(id=str(source_id), path=path, size_bytes=REPORTED_SIZE)],
        systemd=False,
    )


# ------------------------------------------------------------------------------ hosts


async def test_patch_host_answers_the_host_wrapper(database: _Database) -> None:
    """``PATCH /hosts/{id}`` answers ``{host}``, as plan 0.7.3 publishes the edit."""
    app = _build_app(database.session)

    patched = await _request(
        app,
        "PATCH",
        f"/api/v1/hosts/{database.host_id}",
        payload={"name": "sim-host-b", "labels": {"env": "prod"}, "disabled": True},
        headers=_admin(database),
    )

    assert patched.status_code == 200
    body = patched.json()
    assert list(body) == ["host"]
    host = body["host"]
    assert list(host) == [
        "id",
        "name",
        "status",
        "last_report_at",
        "report_interval_seconds",
        "clock_offset_ms",
        "agent_version",
        "open_alerts",
        "labels",
    ]
    assert host["id"] == database.host_id
    assert host["name"] == "sim-host-b"
    assert host["status"] == "disabled"
    assert host["labels"] == {"env": "prod"}
    assert host["last_report_at"] is None

    listed = await _request(app, "GET", "/api/v1/hosts", headers=_viewer(database))
    assert listed.status_code == 200
    assert [row["name"] for row in listed.json()] == ["sim-host-b"]


# ------------------------------------------------------------------------ log sources


async def test_post_log_source_answers_the_source_wrapper(database: _Database) -> None:
    """201 with ``{"source": {...}}`` and no flat member at the top level."""
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        f"/api/v1/hosts/{database.host_id}/log-sources",
        payload={
            "name": "nginx-error",
            "path": "/var/log/nginx/error.log",
            "allowed_root": "/var/log",
        },
        headers=_admin(database),
    )

    assert response.status_code == 201
    body = response.json()
    assert list(body) == ["source"]
    source = body["source"]
    assert list(source) == ["id", "name", "path", "allowed_root", "enabled", "last_seen_size"]
    assert isinstance(source["id"], int)
    assert {key: source[key] for key in source if key != "id"} == {
        "name": "nginx-error",
        "path": "/var/log/nginx/error.log",
        "allowed_root": "/var/log",
        "enabled": True,
        "last_seen_size": None,
    }


async def test_patch_log_source_answers_the_wrapper_with_the_reported_size(
    database: _Database,
) -> None:
    """The wrapper carries the agent-reported inventory size, read through the accessor."""
    app = _build_app(database.session)
    source_path = "/var/log/nginx/access.log"
    created = await _request(
        app,
        "POST",
        f"/api/v1/hosts/{database.host_id}/log-sources",
        payload={"name": "nginx-access", "path": source_path, "allowed_root": "/var/log"},
        headers=_admin(database),
    )
    assert created.status_code == 201
    source_id = created.json()["source"]["id"]

    topology.record_inventory(
        database.host_id,
        _inventory(source_id, source_path),
        host_name=HOST_NAME,
        host_status="up",
        last_report_at=NOW,
    )

    updated = await _request(
        app,
        "PATCH",
        f"/api/v1/hosts/{database.host_id}/log-sources/{source_id}",
        payload={"enabled": False},
        headers=_admin(database),
    )

    assert updated.status_code == 200
    assert updated.json() == {
        "source": {
            "id": source_id,
            "name": "nginx-access",
            "path": source_path,
            "allowed_root": "/var/log",
            "enabled": False,
            "last_seen_size": REPORTED_SIZE,
        }
    }


async def test_list_log_sources_answers_the_flat_array(database: _Database) -> None:
    """The list route is not wrapped: a viewer reads the rows of the flat array."""
    app = _build_app(database.session)
    created = await _request(
        app,
        "POST",
        f"/api/v1/hosts/{database.host_id}/log-sources",
        payload={
            "name": "nginx-error",
            "path": "/var/log/nginx/error.log",
            "allowed_root": "/var/log",
        },
        headers=_admin(database),
    )
    source_id = created.json()["source"]["id"]

    listed = await _request(
        app,
        "GET",
        f"/api/v1/hosts/{database.host_id}/log-sources",
        headers=_viewer(database),
    )

    assert listed.status_code == 200
    assert listed.json() == [
        {
            "id": source_id,
            "name": "nginx-error",
            "path": "/var/log/nginx/error.log",
            "allowed_root": "/var/log",
            "enabled": True,
            "last_seen_size": None,
        }
    ]


async def test_a_duplicate_log_source_name_is_a_conflict_and_leaves_one_row(
    database: _Database,
) -> None:
    app = _build_app(database.session)
    path = f"/api/v1/hosts/{database.host_id}/log-sources"
    payload = {
        "name": "nginx-error",
        "path": "/var/log/nginx/error.log",
        "allowed_root": "/var/log",
    }

    first = await _request(app, "POST", path, payload=payload, headers=_admin(database))
    second = await _request(app, "POST", path, payload=payload, headers=_admin(database))

    assert first.status_code == 201
    assert second.status_code == 409
    assert second.json()["error"]["code"] == "conflict"
    listed = await _request(app, "GET", path, headers=_admin(database))
    assert [row["name"] for row in listed.json()] == ["nginx-error"]


async def test_patching_a_log_source_that_does_not_exist_is_not_found(
    database: _Database,
) -> None:
    app = _build_app(database.session)

    response = await _request(
        app,
        "PATCH",
        f"/api/v1/hosts/{database.host_id}/log-sources/999999",
        payload={"enabled": False},
        headers=_admin(database),
    )

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"


# --------------------------------------------------------------------- service checks


async def test_service_checks_are_wrapped_on_write_and_flat_on_list(database: _Database) -> None:
    """POST and PATCH answer ``{check}``, GET answers the flat array and DELETE ``204``."""
    app = _build_app(database.session)
    path = f"/api/v1/hosts/{database.host_id}/service-checks"

    created = await _request(
        app,
        "POST",
        path,
        payload={
            "kind": "http",
            "target": "127.0.0.1",
            "port": 80,
            "path": "/health",
            "interval_seconds": 30,
        },
        headers=_admin(database),
    )

    assert created.status_code == 201
    body = created.json()
    assert list(body) == ["check"]
    check = body["check"]
    assert list(check) == ["id", "kind", "target", "port", "path", "interval_seconds"]
    assert isinstance(check["id"], int)
    assert {key: check[key] for key in check if key != "id"} == {
        "kind": "http",
        "target": "127.0.0.1",
        "port": 80,
        "path": "/health",
        "interval_seconds": 30,
    }
    check_id = check["id"]

    updated = await _request(
        app,
        "PATCH",
        f"{path}/{check_id}",
        payload={"interval_seconds": 120},
        headers=_admin(database),
    )

    assert updated.status_code == 200
    assert updated.json() == {"check": {**check, "interval_seconds": 120}}

    listed = await _request(app, "GET", path, headers=_viewer(database))
    assert listed.status_code == 200
    assert listed.json() == [{**check, "interval_seconds": 120}]

    deleted = await _request(app, "DELETE", f"{path}/{check_id}", headers=_admin(database))
    assert deleted.status_code == 204
    assert deleted.content == b""

    emptied = await _request(app, "GET", path, headers=_admin(database))
    assert emptied.status_code == 200
    assert emptied.json() == []


# -------------------------------------------------------------------------- role gates


@pytest.mark.parametrize(
    ("suffix", "payload"),
    [
        pytest.param(
            "log-sources",
            {"name": "app", "path": "/var/log/app.log", "allowed_root": "/var/log"},
            id="log-sources",
        ),
        pytest.param(
            "service-checks",
            {"kind": "tcp", "target": "10.0.0.5", "port": 5432},
            id="service-checks",
        ),
    ],
)
async def test_a_viewer_is_forbidden_on_a_host_config_write(
    database: _Database, suffix: str, payload: dict[str, object]
) -> None:
    """The admin-only role of both create routes is unchanged by the wrapper, and writes nothing."""
    app = _build_app(database.session)
    path = f"/api/v1/hosts/{database.host_id}/{suffix}"

    response = await _request(app, "POST", path, payload=payload, headers=_viewer(database))

    assert response.status_code == 403
    assert response.json()["error"]["code"] == "forbidden"
    listed = await _request(app, "GET", path, headers=_viewer(database))
    assert listed.json() == []


@pytest.mark.parametrize(
    ("suffix", "payload"),
    [
        pytest.param(
            "log-sources",
            {"name": "app", "path": "/var/log/app.log", "allowed_root": "/var/log"},
            id="log-sources",
        ),
        pytest.param(
            "service-checks",
            {"kind": "tcp", "target": "10.0.0.5", "port": 5432},
            id="service-checks",
        ),
    ],
)
async def test_a_host_config_write_without_a_bearer_token_is_unauthorized(
    database: _Database, suffix: str, payload: dict[str, object]
) -> None:
    app = _build_app(database.session)
    path = f"/api/v1/hosts/{database.host_id}/{suffix}"

    response = await _request(app, "POST", path, payload=payload)

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"
