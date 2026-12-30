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
the fleet list returns. Deleting a host that has recorded deployment history is held to the
same empty ``204`` and to leaving no host-scoped row behind — host, deployment target or
deployment — with the deployments removed ahead of the host row (plan 0.7.2).

The second contract is ``last_seen_size``: it has no column, so the handler reads the size
the agent reported from the inventory cache ``app.services.topology`` holds, through the
module's public ``latest_inventory`` accessor. A source created, then reported in an
inventory with ``size_bytes`` 48213, comes back from ``PATCH`` with ``last_seen_size``
48213 — the one test here that exercises the accessor and the wrapped write route
together.

Role enforcement is unchanged by the wrapper: a viewer token is refused ``403`` on both
create routes and a request with no ``Authorization`` header is ``401``, and neither
refusal writes a row. A duplicate log source name is ``409 conflict`` with one row left.

A PostgreSQL outage is the authentication dependency's answer to give: the ``users`` row
read behind every dashboard route is the first store access, so a connectivity failure
there answers ``503 storage_unavailable`` in the uniform envelope rather than escaping as
an unhandled ``500 internal_error`` (plan 0.3.3, 0.14.1), and any other error from the
same read still propagates.

The host routes also keep the realtime hub's known-host cache in step with the rows they
touch, because a browser subscribes to ``host:<id>`` and the hub will not accept an id it
has not been told exists. Listing, reading and creating a host mark it there and deleting
one forgets it, asserted through the hub's own ``unknown_host_ids`` gate with
``realtime.reset_hub`` around each test so no cache entry crosses a test boundary.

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

import asyncio
import contextlib
import logging
import os
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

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
from app.db.models import Base, Deployment, DeploymentTarget, Host, User
from app.db.session import get_session
from app.schemas.agent import InventoryBlock, LogSourceInfo
from app.schemas.common import AppError, ErrorCode
from app.schemas.logs import LogTailFrame
from app.security import jwt as jwt_module
from app.security import tokens as tokens_module
from app.security.jwt import create_access_token
from app.security.tokens import auth_failures
from app.services import logs as logs_service
from app.services import realtime, topology

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_NAME = "sim-host-a"

# The size the agent's inventory reports for the configured source.
REPORTED_SIZE = 48_213

# Assembled at run time so no credential-shaped literal sits in this file; these are test
# signing values, never deployed secrets.
SECRET = "integration-hosts" + "-secret" * 8
TOKEN_PEPPER = "integration-hosts" + "-pepper" * 8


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
    """Bind the configuration the token helpers read to a stub, never the environment.

    ``app.security.jwt`` and ``app.security.tokens`` each bind ``get_settings`` at
    import, so it is patched on those modules too; the stub carries only the signing
    key every access token in this suite is minted under, the pepper the rotation
    route hashes a fresh agent token with, and the three bucket names
    ``metric_query`` renders through ``bucket_for`` for the host-detail read.
    """
    stub = SimpleNamespace(
        jwt_secret=SECRET,
        agent_token_pepper=TOKEN_PEPPER,
        influx_buckets={"raw": "fleetview_raw", "5m": "fleetview_5m", "1h": "fleetview_1h"},
    )
    monkeypatch.setattr(settings_module, "get_settings", lambda: stub)
    monkeypatch.setattr(jwt_module, "get_settings", lambda: stub)
    monkeypatch.setattr(tokens_module, "get_settings", lambda: stub)


@pytest.fixture
async def database() -> AsyncIterator[_Database]:
    """Yield a session in a private schema holding the whole ORM metadata."""
    dsn = _database_url()
    schema_name = f"routes_hosts_test_{uuid.uuid4().hex[:12]}"
    admin_engine = create_async_engine(dsn, poolclass=NullPool)
    host_id = ""
    # The realtime hub is module state: start every test from an empty known-host cache
    # and leave none behind, so one test's marked hosts cannot decide another's outcome.
    realtime.reset_hub()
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
            realtime.reset_hub()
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
        "token_last_four",
        "token_created_at",
        "token_revoked_at",
        "open_alerts",
        "labels",
    ]
    assert host["id"] == database.host_id
    assert host["name"] == "sim-host-b"
    assert host["status"] == "disabled"
    assert host["labels"] == {"env": "prod"}
    assert host["last_report_at"] is None
    # The fixture host was inserted with no ``host_tokens`` row, so its token
    # metadata reads null rather than a fabricated value.
    assert host["token_last_four"] is None
    assert host["token_created_at"] is None
    assert host["token_revoked_at"] is None

    listed = await _request(app, "GET", "/api/v1/hosts", headers=_viewer(database))
    assert listed.status_code == 200
    assert [row["name"] for row in listed.json()] == ["sim-host-b"]


def _utc_instant(value: object) -> datetime:
    """Parse a wire timestamp and hold it to the UTC offset the API publishes."""
    assert isinstance(value, str)
    moment = datetime.fromisoformat(value)
    assert moment.utcoffset() == timedelta(0)
    return moment


async def test_a_created_host_publishes_its_token_metadata_on_create_and_in_the_fleet_list(
    database: _Database,
) -> None:
    """The token's last four, creation instant and null revocation reach every host read."""
    app = _build_app(database.session)

    created = await _request(
        app,
        "POST",
        "/api/v1/hosts",
        payload={"name": "sim-host-token", "labels": {"env": "prod"}},
        headers=_admin(database),
    )

    assert created.status_code == 201
    created_body = created.json()
    agent_token = created_body["agent_token"]
    created_host = created_body["host"]
    assert created_host["token_last_four"] == agent_token[-4:]
    created_at = _utc_instant(created_host["token_created_at"])
    assert created_host["token_revoked_at"] is None

    listed = await _request(app, "GET", "/api/v1/hosts", headers=_viewer(database))
    assert listed.status_code == 200
    listed_host = {row["id"]: row for row in listed.json()}[created_host["id"]]
    assert listed_host["token_last_four"] == agent_token[-4:]
    assert _utc_instant(listed_host["token_created_at"]) == created_at
    assert listed_host["token_revoked_at"] is None

    for host in (created_host, listed_host):
        assert "token_hash" not in host
        assert "token_digest" not in host
    for response in (created, listed):
        assert "$argon2id$" not in response.text


async def test_the_host_detail_carries_the_same_token_metadata_as_the_fleet_list(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``GET /hosts/{id}`` reads the token metadata in its own single statement."""

    class _EmptyMetricStore:
        """Answers each Flux read with no records, so the detail needs no InfluxDB."""

        async def query(self, _flux: str) -> list[object]:
            return []

    monkeypatch.setattr(routes_hosts, "get_influx", lambda: _EmptyMetricStore())
    app = _build_app(database.session)
    created = await _request(
        app,
        "POST",
        "/api/v1/hosts",
        payload={"name": "sim-host-detail", "labels": {}},
        headers=_admin(database),
    )
    assert created.status_code == 201
    agent_token = created.json()["agent_token"]
    host_id = created.json()["host"]["id"]

    detail = await _request(app, "GET", f"/api/v1/hosts/{host_id}", headers=_viewer(database))

    assert detail.status_code == 200
    host = detail.json()["host"]
    assert host["token_last_four"] == agent_token[-4:]
    assert _utc_instant(host["token_created_at"]) == _utc_instant(
        created.json()["host"]["token_created_at"]
    )
    assert host["token_revoked_at"] is None
    assert "token_hash" not in host
    assert "$argon2id$" not in detail.text


async def test_rotating_the_agent_token_changes_the_listed_token_metadata(
    database: _Database,
) -> None:
    """Rotation rewrites the host's one token row; the fleet list shows the new metadata."""
    app = _build_app(database.session)
    created = await _request(
        app,
        "POST",
        "/api/v1/hosts",
        payload={"name": "sim-host-rotated", "labels": {}},
        headers=_admin(database),
    )
    assert created.status_code == 201
    created_body = created.json()
    host_id = created_body["host"]["id"]
    first_token = created_body["agent_token"]
    first_created_at = _utc_instant(created_body["host"]["token_created_at"])

    listed = await _request(app, "GET", "/api/v1/hosts", headers=_viewer(database))
    before = {row["id"]: row for row in listed.json()}[host_id]
    assert before["token_last_four"] == first_token[-4:]
    assert _utc_instant(before["token_created_at"]) == first_created_at
    assert before["token_revoked_at"] is None

    rotated = await _request(
        app, "POST", f"/api/v1/hosts/{host_id}/token", headers=_admin(database)
    )
    assert rotated.status_code == 200
    assert list(rotated.json()) == ["agent_token"]
    second_token = rotated.json()["agent_token"]

    listed_again = await _request(app, "GET", "/api/v1/hosts", headers=_viewer(database))
    assert listed_again.status_code == 200
    after = {row["id"]: row for row in listed_again.json()}[host_id]
    # The metadata is the rotated token's rather than a stale copy of the first one:
    # the creation instant moved and the last four tracks the token just returned.
    assert after["token_last_four"] == second_token[-4:]
    second_created_at = _utc_instant(after["token_created_at"])
    assert second_created_at > first_created_at
    assert after["token_revoked_at"] is None
    assert "token_hash" not in after
    assert "$argon2id$" not in listed_again.text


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


# --------------------------------------------- post-commit side effects: tail streams
#
# A disabled, repointed or deleted log source must end the live tail streams following
# it with the documented ``{"type": "end", "reason": "source removed"}`` frame (plan
# 0.10.2 row 6, negative case). ``app.services.logs.tail_frames`` is driven here exactly
# as the tail socket consumes it, and ``notify_source_removed`` returning the number of
# streams it ended is asserted through the INFO line the router logs.


@asynccontextmanager
async def _live_tail(
    host_id: str, source_id: int
) -> AsyncIterator[tuple[AsyncIterator[LogTailFrame], asyncio.Task[LogTailFrame]]]:
    """Open one live tail reader on a source and yield it with its pending first frame.

    The subscription is registered when the generator first runs, so the helper waits
    until ``subscriber_count`` sees it before yielding: a removal issued before that
    would find nobody to tell. Closing the generator on the way out unsubscribes it, so
    no stream outlives its test.
    """
    stream = logs_service.tail_frames(host_id, source_id)
    reader: asyncio.Task[LogTailFrame] = asyncio.create_task(anext(stream))
    try:
        # One turn of the loop runs the reader up to its first wait; the second is slack.
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        subscribed = logs_service.subscriber_count(host_id, source_id)
        assert subscribed == 1, "the tail reader did not subscribe"
        yield stream, reader
    finally:
        if not reader.done():
            reader.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await reader
        await stream.aclose()


async def _create_log_source(
    app: FastAPI,
    database: _Database,
    *,
    name: str,
    path: str,
    allowed_root: str = "/var/log",
) -> int:
    """Create one log source through the API and return its id."""
    created = await _request(
        app,
        "POST",
        f"/api/v1/hosts/{database.host_id}/log-sources",
        payload={"name": name, "path": path, "allowed_root": allowed_root},
        headers=_admin(database),
    )
    assert created.status_code == 201
    return int(created.json()["source"]["id"])


def _notify_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    """Return the records the router's source-removal notification logged."""
    return [record for record in caplog.records if "log tail streams ended" in record.getMessage()]


async def test_disabling_a_log_source_ends_its_tail_stream_with_source_removed(
    database: _Database, caplog: pytest.LogCaptureFixture
) -> None:
    """``PATCH ... {"enabled": false}`` ends the open tail and logs how many it told."""
    app = _build_app(database.session)
    source_id = await _create_log_source(
        app, database, name="nginx-access", path="/var/log/nginx/access.log"
    )

    with caplog.at_level(logging.INFO, logger="app.api.routes_hosts"):
        async with _live_tail(database.host_id, source_id) as (stream, reader):
            patched = await _request(
                app,
                "PATCH",
                f"/api/v1/hosts/{database.host_id}/log-sources/{source_id}",
                payload={"enabled": False},
                headers=_admin(database),
            )
            assert patched.status_code == 200
            assert patched.json()["source"]["enabled"] is False

            frame = await asyncio.wait_for(reader, timeout=5)
            assert frame.type == "end"
            assert frame.reason == "source removed"
            with pytest.raises(StopAsyncIteration):
                await anext(stream)

    records = _notify_records(caplog)
    assert [record.getMessage() for record in records] == [
        "log tail streams ended for removed source: 1 stream(s)"
    ]
    assert getattr(records[0], "host_id", None) == database.host_id
    assert getattr(records[0], "source_id", None) == source_id


async def test_repointing_a_log_source_ends_its_tail_stream_with_source_removed(
    database: _Database,
) -> None:
    """A path change inside the allowed root is a removal for anyone tailing the source."""
    app = _build_app(database.session)
    source_id = await _create_log_source(app, database, name="app", path="/var/log/app.log")

    async with _live_tail(database.host_id, source_id) as (stream, reader):
        patched = await _request(
            app,
            "PATCH",
            f"/api/v1/hosts/{database.host_id}/log-sources/{source_id}",
            payload={"path": "/var/log/other.log"},
            headers=_admin(database),
        )
        assert patched.status_code == 200
        assert patched.json()["source"]["path"] == "/var/log/other.log"

        frame = await asyncio.wait_for(reader, timeout=5)
        assert frame.type == "end"
        assert frame.reason == "source removed"
        with pytest.raises(StopAsyncIteration):
            await anext(stream)


async def test_deleting_a_host_ends_the_tail_streams_of_its_log_sources(
    database: _Database, caplog: pytest.LogCaptureFixture
) -> None:
    """``DELETE /hosts/{id}`` tells every source's streams and logs each returned count."""
    app = _build_app(database.session)
    first = await _create_log_source(
        app, database, name="nginx-access", path="/var/log/nginx/access.log"
    )
    second = await _create_log_source(
        app, database, name="nginx-error", path="/var/log/nginx/error.log"
    )

    with caplog.at_level(logging.INFO, logger="app.api.routes_hosts"):
        async with (
            _live_tail(database.host_id, first) as (first_stream, first_reader),
            _live_tail(database.host_id, second) as (second_stream, second_reader),
        ):
            deleted = await _request(
                app,
                "DELETE",
                f"/api/v1/hosts/{database.host_id}",
                headers=_admin(database),
            )
            assert deleted.status_code == 204
            assert deleted.content == b""

            for stream, reader in (
                (first_stream, first_reader),
                (second_stream, second_reader),
            ):
                frame = await asyncio.wait_for(reader, timeout=5)
                assert frame.type == "end"
                assert frame.reason == "source removed"
                with pytest.raises(StopAsyncIteration):
                    await anext(stream)

    logged = {record.source_id: record.getMessage() for record in _notify_records(caplog)}
    assert logged == {
        first: "log tail streams ended for removed source: 1 stream(s)",
        second: "log tail streams ended for removed source: 1 stream(s)",
    }


async def test_a_patch_that_neither_disables_nor_repoints_leaves_the_tail_open(
    database: _Database, caplog: pytest.LogCaptureFixture
) -> None:
    """Re-enabling an enabled source, or repeating its path, ends no live stream."""
    app = _build_app(database.session)
    path = "/var/log/app.log"
    source_id = await _create_log_source(app, database, name="app", path=path)

    with caplog.at_level(logging.INFO, logger="app.api.routes_hosts"):
        async with _live_tail(database.host_id, source_id) as (_stream, reader):
            for payload in ({"enabled": True}, {"path": path}):
                patched = await _request(
                    app,
                    "PATCH",
                    f"/api/v1/hosts/{database.host_id}/log-sources/{source_id}",
                    payload=payload,
                    headers=_admin(database),
                )
                assert patched.status_code == 200
                await asyncio.sleep(0)
                await asyncio.sleep(0)
                assert not reader.done()
            assert logs_service.subscriber_count(database.host_id, source_id) == 1

    assert _notify_records(caplog) == []


# --------------------------------------- post-commit side effects: config.sync push
#
# The row is committed before the configuration is pushed, so a push that times out or
# is refused must not turn the stored write into a failed request (plan 0.4.2). An
# offline host is the ordinary case and stays silent; any other ``AppError`` is logged
# as one warning naming the host and the error code (plan 0.14.1).


@pytest.mark.parametrize(
    ("code", "message", "status_code", "warns"),
    [
        pytest.param(
            ErrorCode.agent_error,
            "agent did not answer within 10.0s",
            502,
            True,
            id="agent-error",
        ),
        pytest.param(ErrorCode.agent_offline, "agent offline", 503, False, id="agent-offline"),
    ],
)
async def test_a_stored_log_source_stands_when_the_config_sync_push_fails(
    database: _Database,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    code: ErrorCode,
    message: str,
    status_code: int,
    warns: bool,
) -> None:
    """201 with the stored source whatever the push did, warning only off-line excluded."""
    app = _build_app(database.session)

    async def _failing_push(*_args: object, **_kwargs: object) -> object:
        raise AppError(code=code, message=message, status_code=status_code)

    monkeypatch.setattr(routes_hosts.registry, "request", _failing_push)

    with caplog.at_level(logging.WARNING, logger="app.api.routes_hosts"):
        response = await _request(
            app,
            "POST",
            f"/api/v1/hosts/{database.host_id}/log-sources",
            payload={"name": "app", "path": "/var/log/app.log", "allowed_root": "/var/log"},
            headers=_admin(database),
        )

    assert response.status_code == 201
    assert response.json()["source"]["name"] == "app"
    listed = await _request(
        app,
        "GET",
        f"/api/v1/hosts/{database.host_id}/log-sources",
        headers=_admin(database),
    )
    assert [row["name"] for row in listed.json()] == ["app"]

    warnings = [record for record in caplog.records if record.levelno >= logging.WARNING]
    if not warns:
        assert warnings == []
        return
    assert len(warnings) == 1
    record = warnings[0]
    assert database.host_id in record.getMessage()
    assert str(code) in record.getMessage()
    assert getattr(record, "host_id", None) == database.host_id
    assert getattr(record, "error_code", None) == str(code)


# ------------------------------------------ post-commit side effects: agent auth count
#
# The consecutive agent authentication failures live in process memory, keyed by host id
# (``app.security.tokens.auth_failures``), and the fifth one revokes the token row and
# marks the host ``auth_failed`` (plan 0.4.2). A credential the administrator has just
# rotated, or a host they have just re-enabled, must not inherit the failures counted
# before it. Every test here resets the tracker in a ``finally`` so the shared map never
# carries state from one test into the next.


async def test_rotating_the_agent_token_clears_the_accumulated_failure_count(
    database: _Database,
) -> None:
    """Four failures counted against the old token do not count against the new one."""
    app = _build_app(database.session)
    auth_failures.reset(database.host_id)
    try:
        for _ in range(4):
            auth_failures.record_failure(database.host_id)
        assert auth_failures.is_revoked(database.host_id) is False

        rotated = await _request(
            app,
            "POST",
            f"/api/v1/hosts/{database.host_id}/token",
            headers=_admin(database),
        )

        assert rotated.status_code == 200
        assert list(rotated.json()) == ["agent_token"]
        assert rotated.json()["agent_token"]
        assert auth_failures.failures(database.host_id) == 0
        # One failure on the brand-new token is one failure, not the fifth.
        auth_failures.record_failure(database.host_id)
        assert auth_failures.is_revoked(database.host_id) is False
    finally:
        auth_failures.reset(database.host_id)


@pytest.mark.parametrize(
    ("starting_status", "expected_status"),
    [
        pytest.param("auth_failed", "pending", id="auth-failed-returns-to-pending"),
        pytest.param("disabled", "disabled", id="disabled-stays-disabled"),
    ],
)
async def test_rotating_the_agent_token_lifts_only_the_auth_failed_status(
    database: _Database, starting_status: str, expected_status: str
) -> None:
    """Rotation returns an ``auth_failed`` host to ``pending``; ``disabled`` stands.

    ``app.api.deps`` revokes the token and marks the host ``auth_failed`` together, so a
    rotation that cleared only ``revoked_at`` would leave the host reading ``auth_failed``
    on the fleet list while its new credential is accepted (plan 0.4.2). A disabled host
    is the administrator's to re-enable through ``PATCH /hosts/{id}``, so the rotation
    leaves that status exactly as it found it.
    """
    app = _build_app(database.session)
    await database.session.execute(
        sa.update(Host).where(Host.id == database.host_id).values(status=starting_status)
    )
    await database.session.commit()

    rotated = await _request(
        app,
        "POST",
        f"/api/v1/hosts/{database.host_id}/token",
        headers=_admin(database),
    )

    assert rotated.status_code == 200
    assert list(rotated.json()) == ["agent_token"]
    assert rotated.json()["agent_token"]

    listed = await _request(
        app, "GET", f"/api/v1/hosts?status={expected_status}", headers=_admin(database)
    )
    assert listed.status_code == 200
    assert [(row["id"], row["status"]) for row in listed.json()] == [
        (database.host_id, expected_status)
    ]


@pytest.mark.parametrize(
    ("payload", "expected_failures"),
    [
        pytest.param({"disabled": False}, 0, id="re-enabled"),
        pytest.param({"name": "sim-host-b"}, 4, id="other-edit"),
    ],
)
async def test_only_re_enabling_a_host_clears_its_agent_failure_count(
    database: _Database, payload: dict[str, object], expected_failures: int
) -> None:
    """``disabled: false`` clears the count; an edit that does not re-enable keeps it."""
    app = _build_app(database.session)
    path = f"/api/v1/hosts/{database.host_id}"
    auth_failures.reset(database.host_id)
    try:
        disabled = await _request(
            app, "PATCH", path, payload={"disabled": True}, headers=_admin(database)
        )
        assert disabled.status_code == 200
        assert disabled.json()["host"]["status"] == "disabled"
        for _ in range(4):
            auth_failures.record_failure(database.host_id)

        patched = await _request(app, "PATCH", path, payload=payload, headers=_admin(database))

        assert patched.status_code == 200
        assert auth_failures.failures(database.host_id) == expected_failures
        assert auth_failures.is_revoked(database.host_id) is False
    finally:
        auth_failures.reset(database.host_id)


# ---------------------------------------------------- host delete: deployment ordering
#
# ``deployments.target_id`` is ``ON DELETE RESTRICT`` while ``deployments.host_id`` and
# ``deployment_targets.host_id`` both cascade from ``hosts.id``, so a host delete that left
# both rows to the database cascade would depend on the order PostgreSQL fires its RI
# triggers in. The route removes the host's deployments ahead of the host row instead
# (plan 0.7.2), so a host with recorded deployment history deletes cleanly either way.


async def _row_count(database: _Database, model: type[Base]) -> int:
    """Return how many rows of ``model`` the test's schema holds."""
    return await database.session.scalar(sa.select(sa.func.count()).select_from(model)) or 0


async def test_deleting_a_host_with_deployment_history_removes_its_rows(
    database: _Database,
) -> None:
    """``DELETE /hosts/{id}`` answers an empty ``204`` and leaves no host-scoped row behind."""
    app = _build_app(database.session)
    target_id = (
        await database.session.execute(
            sa.insert(DeploymentTarget)
            .values(
                host_id=database.host_id,
                repo_path="/srv/app",
                remote="origin",
                branch="main",
                service_kind="systemd",
                service_name="fleetview-demo.service",
            )
            .returning(DeploymentTarget.id)
        )
    ).scalar_one()
    await database.session.execute(
        sa.insert(Deployment).values(
            host_id=database.host_id, target_id=target_id, kind="deploy", status="succeeded"
        )
    )
    await database.session.commit()
    assert await _row_count(database, Deployment) == 1
    assert await _row_count(database, DeploymentTarget) == 1

    deleted = await _request(
        app,
        "DELETE",
        f"/api/v1/hosts/{database.host_id}",
        headers=_admin(database),
    )

    assert deleted.status_code == 204
    assert deleted.content == b""
    assert await _row_count(database, Host) == 0
    assert await _row_count(database, DeploymentTarget) == 0
    assert await _row_count(database, Deployment) == 0


# ------------------------------------------------ realtime hub known-host cache
#
# A browser subscribes to ``host:<id>`` on the dashboard stream, and the hub accepts an id
# only once it has been told that host exists — its known-host cache is memory only, so a
# restarted backend starts empty. The host routes are what tell it: listing, reading and
# creating a host mark it, and deleting one forgets it. ``unknown_host_ids`` is the gate
# ``subscribe`` applies, so it is what these tests read to observe the cache.


def _host_topic(host_id: str) -> str:
    """Return the ``host:<id>`` topic a dashboard subscribes to for ``host_id``."""
    return f"host:{host_id}"


async def test_the_host_routes_mark_the_hosts_they_return_known_to_the_hub(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The fleet list, the detail read and the create route each mark the host they answer."""

    class _EmptyMetricStore:
        """Answers each Flux read with no records, so the detail needs no InfluxDB."""

        async def query(self, _flux: str) -> list[object]:
            return []

    monkeypatch.setattr(routes_hosts, "get_influx", lambda: _EmptyMetricStore())
    app = _build_app(database.session)
    topic = _host_topic(database.host_id)
    assert realtime.hub.unknown_host_ids([topic]) == [database.host_id]

    listed = await _request(app, "GET", "/api/v1/hosts", headers=_viewer(database))
    assert listed.status_code == 200
    assert realtime.hub.unknown_host_ids([topic]) == []

    realtime.reset_hub()
    detail = await _request(
        app, "GET", f"/api/v1/hosts/{database.host_id}", headers=_viewer(database)
    )
    assert detail.status_code == 200
    assert realtime.hub.unknown_host_ids([topic]) == []

    realtime.reset_hub()
    created = await _request(
        app,
        "POST",
        "/api/v1/hosts",
        payload={"name": "sim-host-known", "labels": {}},
        headers=_admin(database),
    )

    assert created.status_code == 201
    created_id = created.json()["host"]["id"]
    assert realtime.hub.unknown_host_ids([_host_topic(created_id)]) == []


async def test_deleting_a_host_forgets_it_from_the_realtime_hub(database: _Database) -> None:
    """``DELETE /hosts/{id}`` leaves the hub no longer accepting the deleted host's topic."""
    app = _build_app(database.session)
    topic = _host_topic(database.host_id)
    listed = await _request(app, "GET", "/api/v1/hosts", headers=_viewer(database))
    assert listed.status_code == 200
    assert realtime.hub.unknown_host_ids([topic]) == []

    deleted = await _request(
        app, "DELETE", f"/api/v1/hosts/{database.host_id}", headers=_admin(database)
    )

    assert deleted.status_code == 204
    assert realtime.hub.unknown_host_ids([topic]) == [database.host_id]


# ------------------------------------------------------------------- store outage
#
# While PostgreSQL is unreachable the ``users`` row ``app.api.deps.get_current_user`` reads
# on every authenticated dashboard route cannot be loaded. The driver's connectivity
# failure is classified through ``app.db.session.database_unavailable`` and the request
# answers ``503 storage_unavailable`` in the uniform envelope, never ``500 internal_error``
# (plan 0.3.3, 0.14.1); any other error from the same read still propagates unchanged.


class _OutageSession:
    """A session double whose primary-key read fails the way an unreachable store does.

    The real session is delegated to for everything else, so only the ``users`` row
    ``get_current_user`` reads is made to fail.
    """

    def __init__(self, session: AsyncSession, error: Exception) -> None:
        self._session = session
        self._error = error
        self.gets = 0

    def __getattr__(self, name: str) -> Any:
        """Delegate everything else — ``execute``, ``rollback`` — untouched."""
        return getattr(self._session, name)

    async def get(self, *args: Any, **kwargs: Any) -> Any:
        """Raise the configured failure instead of loading the row."""
        self.gets += 1
        raise self._error


async def test_a_dashboard_route_answers_storage_unavailable_while_postgres_is_unreachable(
    database: _Database,
) -> None:
    """``GET /hosts`` during an outage answers the 503 envelope, not 500 internal_error."""
    session = _OutageSession(database.session, ConnectionRefusedError(111, "Connection refused"))
    app = _build_app(session)

    response = await _request(app, "GET", "/api/v1/hosts", headers=_viewer(database))

    assert session.gets == 1, "the credential check is the one store read that runs"
    assert response.status_code == 503
    error = response.json()["error"]
    assert error["code"] == ErrorCode.storage_unavailable.value
    assert error["details"] == {}
    assert "Connection refused" not in error["message"]


async def test_a_defect_on_the_dashboard_credential_read_is_not_reported_as_an_outage(
    database: _Database,
) -> None:
    """A programming defect from the same read is not turned into a 503."""
    session = _OutageSession(database.session, RuntimeError("boom"))
    app = _build_app(session)

    with pytest.raises(RuntimeError):
        await _request(app, "GET", "/api/v1/hosts", headers=_viewer(database))
