"""Integration tests for ``app.api.routes_audit`` against a real PostgreSQL 17 instance.

The route's read delegates to ``app.services.audit.list_actions``, and
``app.services.audit.record`` is the only writer of ``host_actions`` rows, so nothing but real
rows written through the service, joined on a real schema and read back over real HTTP proves
the trail reaches the wire: the rows come back newest first with ``host_name`` and
``user_email`` joined beside the identifiers, each of the five published filters selects
exactly the rows it names, a half-open ``[from, to)`` window includes its start and excludes
its end, an inverted window is ``422 invalid_range``, a viewer and an operator are refused
``403 forbidden``, a request with no bearer token is ``401 unauthorized`` and an empty trail
is ``200`` with ``[]``.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is unset, so a
unit-only run needs no database. Every test works in its own throwaway schema holding the
whole ORM metadata, dropped on the way out, and no InfluxDB is touched.

The harness follows ``tests/unit/test_routes_metrics.py`` and
``tests/integration/test_routes_services.py``: a small FastAPI application carrying the router
under ``/api/v1``, the project's ``AppError`` handler rendered as the uniform envelope at the
error's status code, ``get_session`` overridden with the test's session, access tokens minted
with the real ``create_access_token`` against a stubbed signing key, and requests issued
through ``httpx.ASGITransport``.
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
from app.api import routes_audit
from app.db.models import Base, Host, User
from app.db.session import get_session
from app.schemas.common import AppError
from app.security import jwt as jwt_module
from app.security.jwt import create_access_token
from app.services import audit

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_NAME = "sim-host-a"
OTHER_HOST_NAME = "sim-host-b"

# Assembled at run time so no credential-shaped literal sits in this file; this is a test
# signing key, never a deployed secret.
SECRET = "integration-audit" + "-secret" * 8

# A host id in the canonical 26-character ULID shape that names no row in the test schema.
UNKNOWN_HOST_ID = "01BX5ZZKBKACTAV9WEVGEMMVRZ"

# The twelve members of the read contract, in one place so the field-set assertion reads once.
CONTRACT_FIELDS = {
    "id",
    "host_id",
    "host_name",
    "user_id",
    "user_email",
    "action",
    "args_summary",
    "args_digest",
    "result",
    "error",
    "started_at",
    "duration_ms",
}


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the audit route tests need a real PostgreSQL")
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
    """The session, hosts and users one test works with."""

    session: AsyncSession
    factory: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    host_id: str
    other_host_id: str
    admin_id: int
    operator_id: int
    viewer_id: int


@dataclass
class _Seeded:
    """The three audit rows a trail test starts from, named by their verb."""

    restart_id: int
    deploy_id: int
    pull_id: int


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
    schema_name = f"routes_audit_test_{uuid.uuid4().hex[:12]}"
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
                other_host = Host(name=OTHER_HOST_NAME)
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
                session.add_all([host, other_host, admin, operator, viewer])
                await session.commit()
                host_id = host.id
                yield _Database(
                    session=session,
                    factory=factory,
                    engine=engine,
                    host_id=host_id,
                    other_host_id=other_host.id,
                    admin_id=admin.id,
                    operator_id=operator.id,
                    viewer_id=viewer.id,
                )
        finally:
            await engine.dispose()
    finally:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
        await admin_engine.dispose()


# --------------------------------------------------------------------------- fixtures


async def _seed(database: _Database) -> _Seeded:
    """Write three audit rows through the service, the only writer, and commit them once.

    The rows span two hosts, two actors and the whole visible order: an earlier container
    restart by the administrator, a deploy in the middle by the operator, and a later
    platform-originated refusal on the other host with no user at all.
    """
    restart_id = await audit.record(
        database.session,
        actor=database.admin_id,
        host=database.host_id,
        action="container.restart",
        args={"container": "web-1"},
        result="ok",
        started_at=NOW - timedelta(minutes=10),
        duration_ms=1_250,
    )
    deploy_id = await audit.record(
        database.session,
        actor=database.operator_id,
        host=database.host_id,
        action="deploy.run",
        args={"target": "api"},
        result="ok",
        started_at=NOW,
        duration_ms=4_000,
    )
    pull_id = await audit.record(
        database.session,
        actor=None,
        host=database.other_host_id,
        action="image.pull",
        args={"reference": "nginx:1.27"},
        result="denied",
        error="image is not on the allowlist",
        started_at=NOW + timedelta(minutes=10),
        duration_ms=0,
    )
    await database.session.commit()
    return _Seeded(restart_id=restart_id, deploy_id=deploy_id, pull_id=pull_id)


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
    app.include_router(routes_audit.router, prefix="/api/v1")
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


def _bearer(database: _Database, role: str) -> dict[str, str]:
    """Return the ``Authorization`` header carrying a live access token for ``role``."""
    user_ids = {
        "admin": database.admin_id,
        "operator": database.operator_id,
        "viewer": database.viewer_id,
    }
    token, _expires_in = create_access_token(user_id=user_ids[role], role=role)
    return {"Authorization": f"Bearer {token}"}


# --------------------------------------------------------------------------- list route


async def test_admin_lists_the_trail_newest_first_with_joined_names(database: _Database) -> None:
    """The three rows come back newest first with host and user names joined for display."""
    seeded = await _seed(database)
    app = _build_app(database.session)

    response = await _get(app, "/api/v1/host-actions", headers=_bearer(database, "admin"))

    assert response.status_code == 200
    rows = response.json()
    assert [row["id"] for row in rows] == [seeded.pull_id, seeded.deploy_id, seeded.restart_id]
    assert all(set(row) == CONTRACT_FIELDS for row in rows)
    pull, deploy, restart = rows
    assert pull["host_id"] == database.other_host_id
    assert pull["host_name"] == OTHER_HOST_NAME
    assert pull["user_id"] is None
    assert pull["user_email"] is None
    assert pull["action"] == "image.pull"
    assert pull["args_summary"] == "reference=nginx:1.27"
    assert pull["args_digest"] == audit.args_digest({"reference": "nginx:1.27"})
    assert pull["result"] == "denied"
    assert pull["error"] == "image is not on the allowlist"
    assert datetime.fromisoformat(pull["started_at"]) == NOW + timedelta(minutes=10)
    assert pull["duration_ms"] == 0
    assert deploy["host_id"] == database.host_id
    assert deploy["host_name"] == HOST_NAME
    assert deploy["user_id"] == database.operator_id
    assert deploy["user_email"] == "operator@fleetview.test"
    assert deploy["action"] == "deploy.run"
    assert deploy["args_summary"] == "target=api"
    assert deploy["result"] == "ok"
    assert deploy["error"] is None
    assert datetime.fromisoformat(deploy["started_at"]) == NOW
    assert deploy["duration_ms"] == 4_000
    assert restart["user_id"] == database.admin_id
    assert restart["user_email"] == "admin@fleetview.test"
    assert restart["action"] == "container.restart"
    assert restart["args_summary"] == "container=web-1"
    assert datetime.fromisoformat(restart["started_at"]) == NOW - timedelta(minutes=10)
    assert restart["duration_ms"] == 1_250


@pytest.mark.parametrize(
    ("filters_key", "expected"),
    [
        pytest.param("host", ["pull"], id="host-id"),
        pytest.param("user", ["deploy"], id="user-id"),
        pytest.param("action", ["restart"], id="action"),
        pytest.param("both", ["deploy"], id="host-and-action-combined"),
        pytest.param("unknown-verb", [], id="unknown-verb-is-empty"),
        pytest.param("unknown-host", [], id="unknown-host-is-empty"),
    ],
)
async def test_the_filters_select_exactly_the_matching_rows(
    database: _Database, filters_key: str, expected: list[str]
) -> None:
    """Each exact-match filter keeps the rows it names; an unmatched filter is an empty 200."""
    seeded = await _seed(database)
    ids = {
        "restart": seeded.restart_id,
        "deploy": seeded.deploy_id,
        "pull": seeded.pull_id,
    }
    filters = {
        "host": {"host_id": database.other_host_id},
        "user": {"user_id": str(database.operator_id)},
        "action": {"action": "container.restart"},
        "both": {"host_id": database.host_id, "action": "deploy.run"},
        "unknown-verb": {"action": "never.written"},
        "unknown-host": {"host_id": UNKNOWN_HOST_ID},
    }[filters_key]
    app = _build_app(database.session)

    response = await _get(
        app, "/api/v1/host-actions", params=filters, headers=_bearer(database, "admin")
    )

    assert response.status_code == 200
    assert [row["id"] for row in response.json()] == [ids[name] for name in expected]


async def test_a_half_open_window_includes_its_start_and_excludes_its_end(
    database: _Database,
) -> None:
    """The window is ``[from, to)`` on ``started_at``: its start matches, its end does not."""
    seeded = await _seed(database)
    app = _build_app(database.session)
    headers = _bearer(database, "admin")

    spanning = await _get(
        app,
        "/api/v1/host-actions",
        params={
            "from": _iso(NOW - timedelta(minutes=10)),
            "to": _iso(NOW + timedelta(minutes=10)),
        },
        headers=headers,
    )
    assert spanning.status_code == 200
    assert [row["id"] for row in spanning.json()] == [seeded.deploy_id, seeded.restart_id]

    single = await _get(
        app,
        "/api/v1/host-actions",
        params={"from": _iso(NOW), "to": _iso(NOW + timedelta(seconds=1))},
        headers=headers,
    )
    assert single.status_code == 200
    assert [row["id"] for row in single.json()] == [seeded.deploy_id]


async def test_an_empty_trail_is_200_with_an_empty_list(database: _Database) -> None:
    """A schema with no audit row answers an empty list, never an error."""
    app = _build_app(database.session)

    response = await _get(app, "/api/v1/host-actions", headers=_bearer(database, "admin"))

    assert response.status_code == 200
    assert response.json() == []


# --------------------------------------------------------------------------- error paths


async def test_an_inverted_window_is_invalid_range(database: _Database) -> None:
    """A window that ends before it starts is refused ``422 invalid_range``."""
    await _seed(database)
    app = _build_app(database.session)

    response = await _get(
        app,
        "/api/v1/host-actions",
        params={"from": _iso(NOW), "to": _iso(NOW - timedelta(seconds=1))},
        headers=_bearer(database, "admin"),
    )

    assert response.status_code == 422
    body = response.json()
    assert set(body) == {"error"}
    assert body["error"]["code"] == "invalid_range"
    assert body["error"]["message"] == "the requested window ends before it starts"


@pytest.mark.parametrize("role", ["operator", "viewer"])
async def test_operator_and_viewer_are_forbidden(database: _Database, role: str) -> None:
    """Roles below admin are refused ``403 forbidden`` by the route's dependency."""
    await _seed(database)
    app = _build_app(database.session)

    response = await _get(app, "/api/v1/host-actions", headers=_bearer(database, role))

    assert response.status_code == 403
    assert response.json()["error"]["code"] == "forbidden"


async def test_missing_bearer_token_is_unauthorized(database: _Database) -> None:
    """A request with no bearer token is refused ``401 unauthorized``."""
    app = _build_app(database.session)

    response = await _get(app, "/api/v1/host-actions")

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"
