"""Integration tests for ``app.api.routes_deployments`` against a real PostgreSQL 17 instance.

What is asserted here is the wire contract of the six deployment routes plan 0.7.3
publishes: the two target routes, the history list with its four filters, the deploy and
rollback writes, and the progress socket's registration. The rows behind those answers are
written and read through a real database because the service the router delegates to —
``app.services.deployments`` — commits its deployment row, its audit row and its
``job_runs`` idempotency key inside the request's own transaction, so a fake session could
not tell an idempotent retry from a second row.

Three contracts shape the cases below:

* **Role enforcement is the dependency's.** A viewer reads the targets and the history and
  is refused ``403`` on every write; an operator deploys and rolls back but may not add a
  target, which is admin-only; a request with no bearer token is ``401``. Neither refusal
  leaves a row behind.
* **Filter validation is the API's.** A status outside the lifecycle vocabulary and an
  unparseable or inverted ``from``/``to`` window answer ``422`` in the uniform envelope,
  the rejected text is never echoed, and a naive timestamp is read as UTC. ``from`` also
  takes the relative look-backs (``-1h``) ``app.influx.queries.parse_window`` owns, resolved
  against the wall clock, so the suite proves the narrowing through the real store.
* **Idempotency and id resolution are the service's.** A repeated ``request_id`` returns
  the deployment the first call created and opens one stream; a rollback accepts an
  omitted body, ``{}`` or an explicit key, and the derived key collapses two bodyless
  clicks on one deployment into one rollback. An unknown host, an unknown target, a target
  of another host and an unknown deployment are each ``404 not_found``, while a deployment
  id outside the signed 64-bit range ``deployments.id`` holds is ``422 validation_error``
  from FastAPI's path validation before the handler runs. The deploy body's ``target_id``
  is bounded the same way by the request model, so an id ``deployment_targets.id`` cannot
  hold is ``422`` before the handler runs while the inclusive maximum reaches the handler
  and answers ``404 not_found``.

The harness follows ``tests/integration/test_routes_hosts.py``: a small FastAPI
application carrying the router under ``/api/v1``, the project's ``AppError`` handler
rendered as the uniform envelope at the error's status code, ``get_session`` overridden
with the test's session, access tokens minted with the real ``create_access_token``
against a stubbed signing key, and requests issued through ``httpx.ASGITransport``. The
agent is the fake registry ``tests/integration/test_deployments.py`` uses, so "the stream
was opened once" is an assertion about a list.

The progress socket is not driven here: a valid ticket cannot be produced without faking
the ticket store. What is asserted instead is that the socket is registered at the
documented path under ``/api/v1``. The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the
run is skipped when it is unset, so a unit-only run needs no database.
"""

from __future__ import annotations

import asyncio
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
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.routing import APIWebSocketRoute
from sqlalchemy import select
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

import app.api.deps as deps_module
import app.settings as settings_module
from app.agent_hub.protocol import Frame, FrameType
from app.api import routes_deployments, routes_hosts
from app.db.models import Base, Deployment, DeploymentTarget, Host, JobRun, User
from app.db.session import get_session
from app.schemas.common import AppError, ErrorCode, new_ulid
from app.security import jwt as jwt_module
from app.security.jwt import create_access_token
from app.security.ratelimit import Limiter
from app.services import deployments, realtime

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_NAME = "sim-host-a"
OTHER_HOST_NAME = "sim-host-b"

# The idempotency keys the deploy requests carry: a ULID and a UUID v4, the only two shapes
# ``app.schemas.deployments`` accepts.
REQUEST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7H"
OTHER_REQUEST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7J"
EXPLICIT_REQUEST_ID = "6f1a2b3c-4d5e-4f60-8a9b-0c1d2e3f4a5b"

COMMIT_ONE = "1" * 40
COMMIT_TWO = "2" * 40

# Assembled at run time so no credential-shaped literal sits in this file; this is a test
# signing key, never a deployed secret.
SECRET = "integration-deployments" + "-secret" * 8

# The field name a validation error with no string location element is reported under,
# matching ``app.main``'s handler.
_ROOT_FIELD = "body"


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the deployment route tests need a real PostgreSQL")
    scheme, separator, remainder = raw.partition("://")
    if separator == "" or remainder == "":
        pytest.skip(f"{DSN_ENV} is not a PostgreSQL DSN: cannot run the integration suite")
    if scheme == "postgresql+asyncpg":
        return raw
    if scheme in {"postgresql", "postgres"}:
        return f"postgresql+asyncpg://{remainder}"
    pytest.skip(f"{DSN_ENV} names another driver: the integration suite needs PostgreSQL")


# ------------------------------------------------------------------------------- fakes


class _FakeStream:
    """A stream handle with a scripted sequence of frames and a record of closes."""

    def __init__(self, *items: Any) -> None:
        self.items: list[Any] = list(items)
        self.closes: list[bool] = []

    async def recv(self) -> Frame | None:
        if not self.items:
            return None
        item = self.items.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item

    async def aclose(self, *, notify_agent: bool = True) -> None:
        self.closes.append(notify_agent)


class _FakeRegistry:
    """The agent registry the service reads a host's connection and stream from."""

    def __init__(self) -> None:
        self.connected: set[str] = set()
        self.streams_opened: list[tuple[str, Frame]] = []
        self.stream: _FakeStream | None = None

    def is_connected(self, host_id: str) -> bool:
        return host_id in self.connected

    def open_stream(self, host_id: str, frame: Frame) -> _FakeStream:
        self.streams_opened.append((host_id, frame))
        if host_id not in self.connected:
            raise AppError(
                code=ErrorCode.agent_offline,
                message="agent offline",
                status_code=503,
                details={"host_id": host_id},
            )
        if self.stream is None:
            self.stream = _FakeStream()
        return self.stream


def _stream_data(payload: dict[str, Any], *, seq: int = 1) -> Frame:
    """Return one stream-data frame carrying ``payload``."""
    return Frame(type=FrameType.STREAM_DATA, stream_id="stream-1", seq=seq, payload=payload)


def _result_frame(
    status: str,
    *,
    from_sha: str | None = None,
    to_sha: str | None = None,
) -> Frame:
    """Return the agent's terminal result frame for a run."""
    payload: dict[str, Any] = {"status": status}
    if from_sha is not None:
        payload["from_sha"] = from_sha
    if to_sha is not None:
        payload["to_sha"] = to_sha
    return _stream_data(payload)


# ------------------------------------------------------------------------------- fixtures


@dataclass
class _Database:
    """The session, hosts, targets and callers one test works with."""

    session: AsyncSession
    factory: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    host_id: str
    other_host_id: str
    target_id: int
    other_target_id: int
    admin_id: int
    operator_id: int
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


@pytest.fixture(autouse=True)
def _fresh_limiter(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give every test its own token buckets, so no test spends another's host actions.

    ``app.api.deps.rate_limit`` reads the module-level ``limiter`` of ``app.api.deps`` at
    call time, so replacing that name is what resets the budget for the routes under test.
    It matters here because each test's private schema restarts user ids at 1: a shared
    limiter would let one test's operator spend a later test's thirty host actions.
    """
    monkeypatch.setattr(deps_module, "limiter", Limiter())


@pytest.fixture
async def database() -> AsyncIterator[_Database]:
    """Yield a session in a private schema holding the whole ORM metadata."""
    dsn = _database_url()
    schema_name = f"routes_deployments_test_{uuid.uuid4().hex[:12]}"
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
                other_host = Host(name=OTHER_HOST_NAME)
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
                session.add_all([host, other_host, admin, operator, viewer])
                await session.flush()
                target = DeploymentTarget(
                    host_id=host.id,
                    repo_path="/srv/app",
                    remote="origin",
                    branch="main",
                    service_kind="compose",
                    service_name="app",
                    compose_file="/srv/app/docker-compose.yml",
                )
                other_target = DeploymentTarget(
                    host_id=other_host.id,
                    repo_path="/srv/other",
                    remote="origin",
                    branch="main",
                    service_kind="systemd",
                    service_name="fleetview-demo.service",
                )
                session.add_all([target, other_target])
                await session.commit()
                yield _Database(
                    session=session,
                    factory=factory,
                    engine=engine,
                    host_id=host.id,
                    other_host_id=other_host.id,
                    target_id=int(target.id),
                    other_target_id=int(other_target.id),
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


@pytest.fixture(autouse=True)
async def _deployment_process_state(
    monkeypatch: pytest.MonkeyPatch, database: _Database
) -> AsyncIterator[None]:
    """Point the run task's own session at the test schema and clear in-process state.

    A run's task opens its own session through ``app.db.session.session_scope``, which
    would otherwise reach the configured database rather than this test's throwaway
    schema. The agent registry is replaced with the fake so no test needs a live channel.
    """
    deployments.reset_deployments_state()
    realtime.reset_hub()

    @asynccontextmanager
    async def _scope() -> AsyncIterator[AsyncSession]:
        async with database.factory() as scoped:
            try:
                yield scoped
                await scoped.commit()
            except BaseException:
                await scoped.rollback()
                raise

    monkeypatch.setattr(deployments, "session_scope", lambda: _scope())
    monkeypatch.setattr(deployments, "registry", _FakeRegistry())
    yield
    deployments.reset_deployments_state()
    realtime.reset_hub()


@pytest.fixture
def fake_registry() -> _FakeRegistry:
    """Return the fake agent registry the autouse fixture installed for this test."""
    registry = deployments.registry
    assert isinstance(registry, _FakeRegistry)
    return registry


# --------------------------------------------------------------------------- harness


async def _app_error_response(_request: Request, error: AppError) -> JSONResponse:
    """Render an ``AppError`` as ``app.main`` does: the envelope plus any error headers.

    Both halves come from :meth:`AppError.http_response`, so a ``429``'s ``Retry-After``
    reaches the test client exactly as the application's own handler sends it.
    """
    rendered = error.http_response()
    return JSONResponse(
        status_code=rendered.status_code,
        content=rendered.body,
        headers=rendered.headers,
    )


async def _validation_error_response(
    _request: Request, error: RequestValidationError
) -> JSONResponse:
    """Render a rejected path, query or body value the way ``app.main`` does.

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
    app.include_router(routes_deployments.router, prefix="/api/v1")
    app.add_exception_handler(AppError, _app_error_response)
    app.add_exception_handler(RequestValidationError, _validation_error_response)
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


def _operator(database: _Database) -> dict[str, str]:
    return _bearer(database.operator_id, "operator")


def _viewer(database: _Database) -> dict[str, str]:
    return _bearer(database.viewer_id, "viewer")


def _deployment_write(database: _Database, kind: str) -> tuple[str, str, dict[str, object] | None]:
    """Return the method, path and body one deployment write of ``kind`` sends."""
    if kind == "post-target":
        return (
            "POST",
            f"/api/v1/hosts/{database.host_id}/deployment-targets",
            {
                "repo_path": "/srv/app",
                "remote": "origin",
                "branch": "main",
                "service_kind": "systemd",
                "service_name": "fleetview-demo.service",
            },
        )
    if kind == "post-deployment":
        return (
            "POST",
            "/api/v1/deployments",
            {
                "host_id": database.host_id,
                "target_id": database.target_id,
                "request_id": REQUEST_ID,
            },
        )
    return ("POST", "/api/v1/deployments/999999/rollback", None)


_WRITES = ("post-target", "post-deployment", "post-rollback")


def _deployment(
    database: _Database,
    *,
    host_id: str | None = None,
    target_id: int | None = None,
    status: str = "succeeded",
    started_at: datetime = NOW,
    from_sha: str | None = COMMIT_ONE,
    to_sha: str | None = COMMIT_TWO,
    kind: str = "deploy",
) -> Deployment:
    """Return a deployment row for ``database``'s host, ready to be added to a session."""
    return Deployment(
        host_id=host_id or database.host_id,
        target_id=target_id or database.target_id,
        requested_by=database.operator_id,
        kind=kind,
        from_sha=from_sha,
        to_sha=to_sha,
        status=status,
        started_at=started_at,
        finished_at=started_at,
        output_excerpt="fetch origin",
    )


async def _stored_deployments(database: _Database) -> list[Deployment]:
    """Read every deployment row through a fresh session, ordered by id."""
    async with database.factory() as check:
        result = await check.execute(select(Deployment).order_by(Deployment.id))
        return list(result.scalars())


async def _stored_run_keys(database: _Database) -> list[str]:
    """Read the idempotency keys the deployment runs claimed, ordered by id."""
    async with database.factory() as check:
        result = await check.execute(
            select(JobRun.run_key).where(JobRun.job == deployments.JOB_NAME).order_by(JobRun.id)
        )
        return list(result.scalars())


async def _drain_deployment_tasks() -> None:
    """Await every in-flight run task, so its outcome has landed."""
    for _ in range(100):
        pending = [task for task in deployments._tasks.values() if not task.done()]
        if not pending:
            return
        await asyncio.gather(*pending, return_exceptions=True)
    raise AssertionError("a deployment task never finished")


def _scripted_success(fake_registry: _FakeRegistry, database: _Database) -> None:
    """Connect ``database``'s host and script one successful run on its agent."""
    fake_registry.connected.add(database.host_id)
    fake_registry.stream = _FakeStream(
        _stream_data({"line": "fetch origin"}),
        _stream_data({"line": "reset --hard"}),
        _result_frame("succeeded", from_sha=COMMIT_ONE, to_sha=COMMIT_TWO),
    )


# ------------------------------------------------------------------ deployment targets


async def test_a_viewer_reads_the_hosts_deployment_targets(database: _Database) -> None:
    """``GET /hosts/{id}/deployment-targets`` answers the host's own targets, ordered by id."""
    app = _build_app(database.session)

    response = await _request(
        app,
        "GET",
        f"/api/v1/hosts/{database.host_id}/deployment-targets",
        headers=_viewer(database),
    )

    assert response.status_code == 200
    assert response.json() == [
        {
            "id": database.target_id,
            "repo_path": "/srv/app",
            "remote": "origin",
            "branch": "main",
            "service_kind": "compose",
            "service_name": "app",
            "compose_file": "/srv/app/docker-compose.yml",
        }
    ]


async def test_get_deployment_targets_for_an_unknown_host_is_not_found(
    database: _Database,
) -> None:
    """An id that names no host is ``404 not_found``, not an empty list."""
    app = _build_app(database.session)
    unknown = new_ulid()

    response = await _request(
        app,
        "GET",
        f"/api/v1/hosts/{unknown}/deployment-targets",
        headers=_viewer(database),
    )

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"
    assert response.json()["error"]["details"] == {"host_id": unknown}


async def test_an_admin_adds_a_deployment_target_and_it_reads_back(database: _Database) -> None:
    """``POST /hosts/{id}/deployment-targets`` answers ``201`` and stores the target.

    No agent is connected in this test, so the ``config.sync`` push answers ``False`` and
    the request still succeeds: the target is stored and the agent applies it on reconnect
    (plan 0.4.2).
    """
    app = _build_app(database.session)

    created = await _request(
        app,
        "POST",
        f"/api/v1/hosts/{database.host_id}/deployment-targets",
        payload={
            "repo_path": "/srv/app",
            "remote": "upstream",
            "branch": "release",
            "service_kind": "systemd",
            "service_name": "fleetview-demo.service",
        },
        headers=_admin(database),
    )

    assert created.status_code == 201
    body = created.json()
    assert list(body) == ["target"]
    target = body["target"]
    assert list(target) == [
        "id",
        "repo_path",
        "remote",
        "branch",
        "service_kind",
        "service_name",
        "compose_file",
    ]
    assert isinstance(target["id"], int)
    assert {key: value for key, value in target.items() if key != "id"} == {
        "repo_path": "/srv/app",
        "remote": "upstream",
        "branch": "release",
        "service_kind": "systemd",
        "service_name": "fleetview-demo.service",
        "compose_file": None,
    }

    listed = await _request(
        app,
        "GET",
        f"/api/v1/hosts/{database.host_id}/deployment-targets",
        headers=_viewer(database),
    )
    assert listed.status_code == 200
    assert [row["id"] for row in listed.json()] == [database.target_id, target["id"]]


# ------------------------------------------------------------------------- role matrix


@pytest.mark.parametrize("write", _WRITES)
async def test_a_viewer_is_forbidden_on_every_deployment_write(
    database: _Database, write: str
) -> None:
    """Every write route refuses a viewer ``403`` and leaves no row behind."""
    app = _build_app(database.session)
    method, path, payload = _deployment_write(database, write)

    response = await _request(app, method, path, payload=payload, headers=_viewer(database))

    assert response.status_code == 403
    assert response.json()["error"]["code"] == "forbidden"
    assert await _stored_deployments(database) == []
    listed = await _request(
        app,
        "GET",
        f"/api/v1/hosts/{database.host_id}/deployment-targets",
        headers=_viewer(database),
    )
    assert [row["id"] for row in listed.json()] == [database.target_id]


async def test_an_operator_may_not_add_a_deployment_target(database: _Database) -> None:
    """Adding a target is admin-only: an operator is refused ``403`` and nothing is stored."""
    app = _build_app(database.session)
    method, path, payload = _deployment_write(database, "post-target")

    response = await _request(app, method, path, payload=payload, headers=_operator(database))

    assert response.status_code == 403
    assert response.json()["error"]["code"] == "forbidden"
    listed = await _request(
        app,
        "GET",
        f"/api/v1/hosts/{database.host_id}/deployment-targets",
        headers=_viewer(database),
    )
    assert [row["id"] for row in listed.json()] == [database.target_id]


@pytest.mark.parametrize("write", _WRITES)
async def test_a_deployment_write_without_a_bearer_token_is_unauthorized(
    database: _Database, write: str
) -> None:
    """No credential is one ``401 unauthorized`` refusal, never a write."""
    app = _build_app(database.session)
    method, path, payload = _deployment_write(database, write)

    response = await _request(app, method, path, payload=payload)

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"


@pytest.mark.parametrize(
    "path",
    [
        pytest.param("/api/v1/deployments", id="history"),
        pytest.param("/api/v1/hosts/{host_id}/deployment-targets", id="targets"),
    ],
)
async def test_a_deployment_read_without_a_bearer_token_is_unauthorized(
    database: _Database, path: str
) -> None:
    """Both reads are authenticated: a caller with no token is refused ``401``."""
    app = _build_app(database.session)

    response = await _request(app, "GET", path.format(host_id=database.host_id))

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"


# -------------------------------------------------------------------------- history


async def test_a_viewer_reads_the_history_newest_first(database: _Database) -> None:
    """``GET /deployments`` answers every deployment, newest ``started_at`` first."""
    app = _build_app(database.session)
    older = _deployment(database, status="failed", started_at=NOW - timedelta(hours=2), to_sha=None)
    newer = _deployment(database, status="succeeded", started_at=NOW)
    database.session.add_all([older, newer])
    await database.session.commit()

    response = await _request(app, "GET", "/api/v1/deployments", headers=_viewer(database))

    assert response.status_code == 200
    rows = response.json()
    assert [row["id"] for row in rows] == [int(newer.id), int(older.id)]
    assert list(rows[0]) == [
        "id",
        "host_id",
        "target_id",
        "requested_by",
        "kind",
        "from_sha",
        "to_sha",
        "status",
        "started_at",
        "finished_at",
        "output_excerpt",
    ]
    assert rows[0]["status"] == "succeeded"
    assert rows[1]["status"] == "failed"


async def test_the_history_filters_by_status_and_refuses_an_unknown_one(
    database: _Database,
) -> None:
    """``?status=`` filters the page and a status outside the vocabulary is ``422``."""
    app = _build_app(database.session)
    database.session.add_all(
        [
            _deployment(database, status="succeeded"),
            _deployment(database, status="failed", to_sha=None),
            _deployment(database, status="running", to_sha=None),
        ]
    )
    await database.session.commit()

    filtered = await _request(
        app,
        "GET",
        "/api/v1/deployments?status=failed",
        headers=_viewer(database),
    )
    assert filtered.status_code == 200
    assert [row["status"] for row in filtered.json()] == ["failed"]

    refused = await _request(
        app,
        "GET",
        "/api/v1/deployments?status=bogus",
        headers=_viewer(database),
    )
    assert refused.status_code == 422
    assert refused.json()["error"]["code"] == "validation_error"
    assert "bogus" not in refused.text


async def test_the_history_filters_by_host_and_start_window(database: _Database) -> None:
    """``host_id`` and an ISO-8601 ``from``/``to`` window narrow the page inclusively."""
    app = _build_app(database.session)
    earlier = _deployment(database, started_at=NOW - timedelta(hours=3))
    inside = _deployment(database, started_at=NOW)
    later = _deployment(database, started_at=NOW + timedelta(hours=3))
    other_host = _deployment(
        database,
        host_id=database.other_host_id,
        target_id=database.other_target_id,
        started_at=NOW,
    )
    database.session.add_all([earlier, inside, later, other_host])
    await database.session.commit()

    by_host = await _request(
        app,
        "GET",
        f"/api/v1/deployments?host_id={database.other_host_id}",
        headers=_viewer(database),
    )
    assert by_host.status_code == 200
    assert [row["id"] for row in by_host.json()] == [int(other_host.id)]

    window = await _request(
        app,
        "GET",
        "/api/v1/deployments"
        f"?host_id={database.host_id}"
        "&from=2026-05-04T07:15:30Z&to=2026-05-04T05:15:30-05:00",
        headers=_viewer(database),
    )
    assert window.status_code == 200
    assert [row["id"] for row in window.json()] == [int(inside.id), int(earlier.id)]


async def test_a_relative_from_look_back_narrows_the_history(database: _Database) -> None:
    """``from=-1h`` bounds the window an hour before now, so only the recent row is returned."""
    app = _build_app(database.session)
    now = datetime.now(UTC)
    older = _deployment(database, started_at=now - timedelta(hours=3))
    recent = _deployment(database, started_at=now - timedelta(minutes=10))
    database.session.add_all([older, recent])
    await database.session.commit()

    response = await _request(
        app,
        "GET",
        "/api/v1/deployments?from=-1h",
        headers=_viewer(database),
    )

    assert response.status_code == 200
    assert [row["id"] for row in response.json()] == [int(recent.id)]


@pytest.mark.parametrize(
    ("rejected", "message", "details"),
    [
        pytest.param(
            "-731d",
            "the from look-back must be greater than zero and at most 730 days",
            {"parameter": "from", "max_days": 730},
            id="past-the-look-back-ceiling",
        ),
        pytest.param(
            "-0h",
            "the from look-back must be greater than zero and at most 730 days",
            {"parameter": "from", "max_days": 730},
            id="zero-look-back",
        ),
        pytest.param(
            "-1w",
            "the from parameter is not an ISO-8601 timestamp",
            {"parameter": "from"},
            id="unit-outside-the-look-back-vocabulary",
        ),
    ],
)
async def test_a_look_back_out_of_range_is_invalid_range(
    database: _Database, rejected: str, message: str, details: dict[str, object]
) -> None:
    """A look-back past the ceiling, zero, or in an unknown unit is ``422`` and never echoed."""
    app = _build_app(database.session)

    response = await _request(
        app,
        "GET",
        f"/api/v1/deployments?from={rejected}",
        headers=_viewer(database),
    )

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "invalid_range"
    assert error["message"] == message
    assert error["details"] == details
    assert rejected not in response.text


async def test_a_naive_window_timestamp_is_read_as_utc(database: _Database) -> None:
    """A bare local timestamp is UTC, the rule ``app.influx.queries.parse_window`` applies."""
    app = _build_app(database.session)
    row = _deployment(database, started_at=NOW)
    database.session.add(row)
    await database.session.commit()

    before = await _request(
        app,
        "GET",
        "/api/v1/deployments?from=2026-05-04T10:15:31",
        headers=_viewer(database),
    )
    assert before.status_code == 200
    assert before.json() == []

    exact = await _request(
        app,
        "GET",
        "/api/v1/deployments?from=2026-05-04T10:15:30&to=2026-05-04T10:15:30",
        headers=_viewer(database),
    )
    assert exact.status_code == 200
    assert [item["id"] for item in exact.json()] == [int(row.id)]


async def test_a_blank_filter_is_read_as_absent(database: _Database) -> None:
    """``?host_id=&status=&from=&to=`` names no filter, so the whole page is answered."""
    app = _build_app(database.session)
    row = _deployment(database, status="succeeded")
    database.session.add(row)
    await database.session.commit()

    response = await _request(
        app,
        "GET",
        "/api/v1/deployments?host_id=&status=&from=&to=",
        headers=_viewer(database),
    )

    assert response.status_code == 200
    assert [item["id"] for item in response.json()] == [int(row.id)]


@pytest.mark.parametrize("parameter", ["from", "to"])
async def test_an_unparseable_window_parameter_is_invalid_range(
    database: _Database, parameter: str
) -> None:
    """A window end that is not a timestamp is ``422 invalid_range`` and never echoed."""
    app = _build_app(database.session)
    rejected = "not-a-timestamp"

    response = await _request(
        app,
        "GET",
        f"/api/v1/deployments?{parameter}={rejected}",
        headers=_viewer(database),
    )

    assert response.status_code == 422
    body = response.json()
    assert body["error"]["code"] == "invalid_range"
    assert body["error"]["details"] == {"parameter": parameter}
    assert rejected not in response.text


async def test_an_inverted_window_is_invalid_range(database: _Database) -> None:
    """A window that ends before it starts is refused, not answered with an empty page."""
    app = _build_app(database.session)

    response = await _request(
        app,
        "GET",
        "/api/v1/deployments?from=2026-05-05T00:00:00Z&to=2026-05-04T00:00:00Z",
        headers=_viewer(database),
    )

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "invalid_range"
    assert response.json()["error"]["message"] == "the requested window ends before it starts"


# ---------------------------------------------------------------------------- deploys


async def test_an_operator_deploys_and_a_repeated_request_id_returns_one_row(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    """``POST /deployments`` answers ``202`` and a retry with the same key is idempotent."""
    app = _build_app(database.session)
    _scripted_success(fake_registry, database)
    payload = {
        "host_id": database.host_id,
        "target_id": database.target_id,
        "request_id": REQUEST_ID,
    }

    first = await _request(
        app, "POST", "/api/v1/deployments", payload=payload, headers=_operator(database)
    )
    assert first.status_code == 202
    accepted = first.json()
    assert list(accepted) == ["deployment_id", "status"]
    assert accepted["status"] == "running"
    await _drain_deployment_tasks()

    # A fresh request reads the row the run task settled, as a new session would.
    database.session.expire_all()
    retried = await _request(
        app,
        "POST",
        "/api/v1/deployments",
        payload=payload,
        headers=_operator(database),
    )
    assert retried.status_code == 202
    assert retried.json() == {"deployment_id": accepted["deployment_id"], "status": "succeeded"}

    rows = await _stored_deployments(database)
    assert [(row.id, row.kind, row.status) for row in rows] == [
        (accepted["deployment_id"], "deploy", "succeeded")
    ]
    # Both shas are the agent's: it resolves the checkout's starting commit and lands the
    # target revision (plan 0.4.8).
    assert (rows[0].from_sha, rows[0].to_sha) == (COMMIT_ONE, COMMIT_TWO)
    assert len(fake_registry.streams_opened) == 1


async def test_a_deploy_for_an_offline_host_is_agent_offline_and_records_the_attempt(
    database: _Database,
) -> None:
    """A host whose agent has no channel answers ``503`` and keeps a failed row."""
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        "/api/v1/deployments",
        payload={
            "host_id": database.host_id,
            "target_id": database.target_id,
            "request_id": REQUEST_ID,
        },
        headers=_operator(database),
    )

    assert response.status_code == 503
    assert response.json()["error"]["code"] == "agent_offline"
    rows = await _stored_deployments(database)
    assert [(row.status, row.output_excerpt) for row in rows] == [("failed", "agent offline")]


async def test_a_deploy_naming_an_unknown_target_is_not_found(database: _Database) -> None:
    """A target id that names no target is ``404 not_found`` with the id in the details."""
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        "/api/v1/deployments",
        payload={
            "host_id": database.host_id,
            "target_id": 9_999_999,
            "request_id": REQUEST_ID,
        },
        headers=_operator(database),
    )

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"
    assert response.json()["error"]["details"] == {"target_id": 9_999_999}


async def test_a_deploy_naming_an_unknown_host_is_not_found(database: _Database) -> None:
    """A host id that names no host is ``404 not_found`` with the id in the details."""
    app = _build_app(database.session)
    unknown = new_ulid()

    response = await _request(
        app,
        "POST",
        "/api/v1/deployments",
        payload={
            "host_id": unknown,
            "target_id": database.target_id,
            "request_id": REQUEST_ID,
        },
        headers=_operator(database),
    )

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"
    assert response.json()["error"]["details"] == {"host_id": unknown}


async def test_a_deploy_of_another_hosts_target_is_not_found(database: _Database) -> None:
    """A target of another host is refused ``404`` by the service and no run starts."""
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        "/api/v1/deployments",
        payload={
            "host_id": database.host_id,
            "target_id": database.other_target_id,
            "request_id": REQUEST_ID,
        },
        headers=_operator(database),
    )

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"
    assert response.json()["error"]["details"] == {"target_id": database.other_target_id}
    assert await _stored_deployments(database) == []


@pytest.mark.parametrize("target_id", [0, 1 << 63, 2**64])
async def test_a_deploy_target_id_outside_the_signed_64_bit_range_is_refused_422(
    database: _Database, target_id: int
) -> None:
    """A body id the ``deployment_targets.id`` bigint cannot hold is ``422 validation_error``.

    The bound belongs to the request model, so FastAPI refuses the body before the handler
    runs: the driver never sees a bind it would reject and the request answers ``422``
    rather than ``500``. No value names a row, none is echoed back, and no deployment row
    is written.
    """
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        "/api/v1/deployments",
        payload={
            "host_id": database.host_id,
            "target_id": target_id,
            "request_id": REQUEST_ID,
        },
        headers=_operator(database),
    )

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "validation_error"
    assert error["message"] == "the request failed validation"
    assert "target_id" in error["details"]["fields"]
    assert str(target_id) not in response.text
    assert await _stored_deployments(database) == []


async def test_a_deploy_target_id_at_the_signed_64_bit_maximum_reaches_the_handler(
    database: _Database,
) -> None:
    """The signed 64-bit maximum is inclusive: it is in range, so the handler answers ``404``.

    ``deployment_targets.id`` holds ``2**63 - 1``, so the body is accepted and the lookup
    runs; the id names no target — the identity sequence is far below it — and the route
    answers ``404 not_found`` carrying the id rather than refusing it ``422``.
    """
    app = _build_app(database.session)
    max_id = (1 << 63) - 1

    response = await _request(
        app,
        "POST",
        "/api/v1/deployments",
        payload={
            "host_id": database.host_id,
            "target_id": max_id,
            "request_id": REQUEST_ID,
        },
        headers=_operator(database),
    )

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"
    assert response.json()["error"]["details"] == {"target_id": max_id}
    assert await _stored_deployments(database) == []


# -------------------------------------------------------------------------- rollbacks


async def test_a_rollback_accepts_an_omitted_body_an_empty_object_and_an_explicit_key(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    """All three documented body shapes answer ``202`` with the new rollback row's id.

    A rollback is a new ``kind='rollback'`` row whose shas reverse the deployment it names;
    the deployment it reverses keeps its own record (plan 0.7.2). Two bodyless clicks on one
    deployment derive the same key, so the second answers the row the first created.
    """
    app = _build_app(database.session)
    rows = [
        _deployment(database, started_at=NOW - timedelta(minutes=3)),
        _deployment(database, started_at=NOW - timedelta(minutes=2)),
        _deployment(database, started_at=NOW - timedelta(minutes=1)),
    ]
    database.session.add_all(rows)
    await database.session.commit()
    omitted, empty_body, explicit = (int(row.id) for row in rows)
    fake_registry.connected.add(database.host_id)

    fake_registry.stream = _FakeStream(
        _result_frame("succeeded", from_sha=COMMIT_TWO, to_sha=COMMIT_ONE)
    )
    no_body = await _request(
        app, "POST", f"/api/v1/deployments/{omitted}/rollback", headers=_operator(database)
    )
    await _drain_deployment_tasks()
    assert no_body.status_code == 202
    rollback_id = no_body.json()["deployment_id"]
    assert list(no_body.json()) == ["deployment_id"]
    assert rollback_id not in {omitted, empty_body, explicit}

    fake_registry.stream = _FakeStream(
        _result_frame("succeeded", from_sha=COMMIT_TWO, to_sha=COMMIT_ONE)
    )
    first_empty = await _request(
        app,
        "POST",
        f"/api/v1/deployments/{empty_body}/rollback",
        payload={},
        headers=_operator(database),
    )
    await _drain_deployment_tasks()
    assert first_empty.status_code == 202
    repeated_empty = await _request(
        app,
        "POST",
        f"/api/v1/deployments/{empty_body}/rollback",
        payload={},
        headers=_operator(database),
    )
    assert repeated_empty.status_code == 202
    assert repeated_empty.json() == first_empty.json()

    fake_registry.stream = _FakeStream(
        _result_frame("succeeded", from_sha=COMMIT_TWO, to_sha=COMMIT_ONE)
    )
    first_explicit = await _request(
        app,
        "POST",
        f"/api/v1/deployments/{explicit}/rollback",
        payload={"request_id": EXPLICIT_REQUEST_ID},
        headers=_operator(database),
    )
    await _drain_deployment_tasks()
    assert first_explicit.status_code == 202
    repeated_explicit = await _request(
        app,
        "POST",
        f"/api/v1/deployments/{explicit}/rollback",
        payload={"request_id": EXPLICIT_REQUEST_ID},
        headers=_operator(database),
    )
    assert repeated_explicit.status_code == 202
    assert repeated_explicit.json() == first_explicit.json()

    stored = {int(row.id): row for row in await _stored_deployments(database)}
    created = stored[rollback_id]
    assert created.kind == "rollback"
    assert (created.from_sha, created.to_sha) == (COMMIT_TWO, COMMIT_ONE)
    assert created.status == "succeeded"
    reversed_row = stored[omitted]
    assert (reversed_row.kind, reversed_row.status) == ("deploy", "succeeded")
    assert (reversed_row.from_sha, reversed_row.to_sha) == (COMMIT_ONE, COMMIT_TWO)
    assert len(stored) == 6
    # The bodyless rollbacks claimed the derived key the docs publish, one per deployment.
    run_keys = await _stored_run_keys(database)
    assert f"rollback:{omitted}" in run_keys
    assert f"rollback:{empty_body}" in run_keys
    assert EXPLICIT_REQUEST_ID in run_keys


@pytest.mark.parametrize("deployment_id", [0, 1 << 63])
async def test_a_rollback_id_outside_the_signed_64_bit_range_is_refused_422(
    database: _Database, deployment_id: int
) -> None:
    """A path id the ``deployments.id`` bigint cannot hold is ``422 validation_error``.

    The bound belongs to the path parameter, so FastAPI refuses the id before the handler
    runs: the driver never sees a bind it would reject and the request answers ``422``
    rather than ``500``. Neither value names a row and none is echoed back.
    """
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        f"/api/v1/deployments/{deployment_id}/rollback",
        headers=_operator(database),
    )

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "validation_error"
    assert error["message"] == "the request failed validation"
    assert set(error["details"]["fields"]) == {"id"}
    assert str(deployment_id) not in response.text
    assert await _stored_deployments(database) == []


@pytest.mark.parametrize("deployment_id", [999999, (1 << 63) - 1])
async def test_rollback_of_an_unknown_deployment_is_not_found(
    database: _Database, deployment_id: int
) -> None:
    """A deployment id that names no row is ``404 not_found`` with the id in the details.

    The signed 64-bit maximum is inclusive: it is in range for ``deployments.id``, so the
    handler runs and answers ``404`` rather than FastAPI refusing it ``422``.
    """
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        f"/api/v1/deployments/{deployment_id}/rollback",
        headers=_operator(database),
    )

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"
    assert response.json()["error"]["details"] == {"deployment_id": deployment_id}


async def test_rollback_without_a_previous_revision_is_a_conflict(database: _Database) -> None:
    """A deployment whose ``from_sha`` is unknown has nothing to roll back to: ``409``."""
    app = _build_app(database.session)
    row = _deployment(database, from_sha=None, to_sha=COMMIT_TWO)
    database.session.add(row)
    await database.session.commit()

    response = await _request(
        app,
        "POST",
        f"/api/v1/deployments/{int(row.id)}/rollback",
        headers=_operator(database),
    )

    assert response.status_code == 409
    assert response.json()["error"]["code"] == "conflict"
    assert response.json()["error"]["details"] == {"deployment_id": int(row.id)}


# ---------------------------------------------------------------------------- openapi


async def test_openapi_lists_the_deployment_routes_and_the_socket(database: _Database) -> None:
    """The five HTTP operations and the progress socket are mounted under ``/api/v1``."""
    app = _build_app(database.session)

    paths = app.openapi()["paths"]
    expected = {
        "/api/v1/hosts/{id}/deployment-targets": {"get", "post"},
        "/api/v1/deployments": {"get", "post"},
        "/api/v1/deployments/{id}/rollback": {"post"},
    }
    for template, methods in expected.items():
        assert template in paths
        assert methods <= set(paths[template])

    sockets = [
        route for route in routes_deployments.router.routes if isinstance(route, APIWebSocketRoute)
    ]
    assert [route.path for route in sockets] == ["/deployments/{id}/stream"]
    assert app.url_path_for("stream_deployment", id=7) == "/api/v1/deployments/7/stream"


# ------------------------------------------------- push failures never fail a store


class _RefusingRegistry:
    """A registry whose agent refuses a ``config.sync`` push or never answers it."""

    def __init__(self) -> None:
        self.pushed: list[tuple[str, Frame]] = []

    async def request(
        self,
        host_id: str,
        frame: Frame,
        # The per-call deadline is part of the registry's contract, so the fake takes it
        # too: the push passes one and a fake that refused the argument would not stand
        # in for the real registry.
        timeout: float = 10.0,  # noqa: ASYNC109
    ) -> Frame:
        """Raise the ``agent_error`` a push timeout or an agent refusal produces."""
        self.pushed.append((host_id, frame))
        raise AppError(
            code=ErrorCode.agent_error,
            message="agent did not answer within 5.0s",
            status_code=502,
            details={"host_id": host_id},
        )


async def _stored_deployment_targets(database: _Database, host_id: str) -> list[DeploymentTarget]:
    """Read one host's deployment targets through a fresh session, ordered by id."""
    async with database.factory() as check:
        result = await check.execute(
            select(DeploymentTarget)
            .where(DeploymentTarget.host_id == host_id)
            .order_by(DeploymentTarget.id)
        )
        return list(result.scalars())


async def test_a_config_sync_push_failure_still_stores_the_target_once(
    database: _Database,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A push the agent refuses or never answers leaves ``201`` and exactly one row.

    The real ``app.api.routes_hosts.push_config_sync`` runs here; only the registry it
    pushes through is replaced, with one whose ``request`` raises the ``agent_error`` a
    push timeout or an agent refusal produces. The row is committed before the push, so
    the request answers ``201`` with the stored target: a caller is never handed a failed
    write for a target that exists, and a retry cannot insert a second identical row. The
    failure reaches the log as one warning naming the host and the code, carrying neither
    the pushed payload nor a token (plan 0.14.1, 0.4.2).
    """
    refusing = _RefusingRegistry()
    monkeypatch.setattr(routes_hosts, "registry", refusing)
    app = _build_app(database.session)

    with caplog.at_level(logging.WARNING):
        created = await _request(
            app,
            "POST",
            f"/api/v1/hosts/{database.host_id}/deployment-targets",
            payload={
                "repo_path": "/srv/app-release",
                "remote": "origin",
                "branch": "main",
                "service_kind": "systemd",
                "service_name": "fleetview-demo.service",
            },
            headers=_admin(database),
        )

    assert created.status_code == 201
    body = created.json()
    assert list(body) == ["target"]
    target = body["target"]
    assert list(target) == [
        "id",
        "repo_path",
        "remote",
        "branch",
        "service_kind",
        "service_name",
        "compose_file",
    ]
    assert {key: value for key, value in target.items() if key != "id"} == {
        "repo_path": "/srv/app-release",
        "remote": "origin",
        "branch": "main",
        "service_kind": "systemd",
        "service_name": "fleetview-demo.service",
        "compose_file": None,
    }
    assert [host_id for host_id, _frame in refusing.pushed] == [database.host_id]
    assert [frame.type for _host_id, frame in refusing.pushed] == [FrameType.CONFIG_SYNC]

    stored = await _stored_deployment_targets(database, database.host_id)
    assert [row.id for row in stored] == [database.target_id, target["id"]]
    assert len([row for row in stored if row.id != database.target_id]) == 1

    warnings = [
        record
        for record in caplog.records
        if record.levelno == logging.WARNING and record.name == routes_hosts.logger.name
    ]
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert database.host_id in message
    assert "agent_error" in message
    for pushed_value in ("/srv/app-release", "fleetview-demo.service", "repo_path"):
        assert pushed_value not in message
    assert "token" not in message.lower()
    assert SECRET not in message


# ------------------------------------------------- rollback host-action rate limit


async def test_a_rollback_under_the_host_action_limit_is_accepted(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    """An operator inside their 30-a-minute budget still rolls back and gets ``202``.

    The host-action limit plan 0.7.3 publishes is a dependency of the rollback route
    rather than a check in its body, so the rollback the contract describes — a new
    ``kind='rollback'`` row whose id is the answer — is unchanged for a caller who has
    spent none of their budget.
    """
    app = _build_app(database.session)
    row = _deployment(database, started_at=NOW - timedelta(minutes=1))
    database.session.add(row)
    await database.session.commit()
    reversed_id = int(row.id)
    fake_registry.connected.add(database.host_id)
    fake_registry.stream = _FakeStream(
        _result_frame("succeeded", from_sha=COMMIT_TWO, to_sha=COMMIT_ONE)
    )

    response = await _request(
        app, "POST", f"/api/v1/deployments/{reversed_id}/rollback", headers=_operator(database)
    )
    await _drain_deployment_tasks()

    assert response.status_code == 202
    rollback_id = response.json()["deployment_id"]
    stored = {int(stored_row.id): stored_row for stored_row in await _stored_deployments(database)}
    assert set(stored) == {reversed_id, rollback_id}
    assert stored[rollback_id].kind == "rollback"
    assert (stored[rollback_id].from_sha, stored[rollback_id].to_sha) == (COMMIT_TWO, COMMIT_ONE)
    assert stored[reversed_id].kind == "deploy"
    assert len(fake_registry.streams_opened) == 1


async def test_a_rollback_past_the_host_action_limit_is_rate_limited_before_any_row_is_read(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    """The thirty-first host action in a minute is ``429``; nothing is read or written.

    ``app.api.deps.rate_limit(key='user')`` spends the operator's host-action bucket,
    ``deps.rate_limit_key('user', database.operator_id, *HOST_ACTION_LIMIT)``, so thirty
    calls on that key are exactly the operator's own allowance. The refusal is the
    uniform envelope with ``rate_limited``, the whole-second wait in
    ``details['retry_after']`` and the same number in the ``Retry-After`` header; no
    rollback row is written and an id that names no row is refused the same way, which is
    what "before any row is read" means.
    """
    app = _build_app(database.session)
    row = _deployment(database, started_at=NOW - timedelta(minutes=1))
    database.session.add(row)
    await database.session.commit()
    reversed_id = int(row.id)
    fake_registry.connected.add(database.host_id)
    fake_registry.stream = _FakeStream(
        _result_frame("succeeded", from_sha=COMMIT_TWO, to_sha=COMMIT_ONE)
    )
    limit, window = deps_module.HOST_ACTION_LIMIT
    action_key = deps_module.rate_limit_key("user", database.operator_id, limit, window)
    for _ in range(limit):
        deps_module.limiter.check(action_key, limit, window)

    response = await _request(
        app, "POST", f"/api/v1/deployments/{reversed_id}/rollback", headers=_operator(database)
    )
    await _drain_deployment_tasks()

    assert response.status_code == 429
    error = response.json()["error"]
    assert error["code"] == "rate_limited"
    retry_after = error["details"]["retry_after"]
    assert isinstance(retry_after, int)
    assert retry_after >= 1
    assert response.headers["Retry-After"] == str(retry_after)
    assert [stored_row.id for stored_row in await _stored_deployments(database)] == [reversed_id]
    assert fake_registry.streams_opened == []

    unknown = await _request(
        app, "POST", "/api/v1/deployments/999999/rollback", headers=_operator(database)
    )
    assert unknown.status_code == 429
    assert unknown.json()["error"]["code"] == "rate_limited"
