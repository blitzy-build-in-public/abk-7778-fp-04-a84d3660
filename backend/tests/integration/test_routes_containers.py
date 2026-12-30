"""Integration tests for ``app.api.routes_containers`` against a real PostgreSQL 17 instance.

What is asserted here is the wire contract of the four container routes plan 0.7.3
publishes: the inventory list, the lifecycle action, the NDJSON image-pull stream and the
container-log socket. The rows behind those answers are written and read through a real
database because the audit trail is the proof an action happened — an action's row is
flushed by ``app.services.actions`` and committed by the route, a refused id leaves a
``denied`` row behind, and a pull's or a log stream's row is opened, committed and later
completed by an ``UPDATE`` from a transaction of its own.

Four contracts shape the cases below:

* **Role enforcement is the dependency's.** A viewer reads the inventory and is refused
  ``403`` on the action, the pull and the socket; an operator performs all three; a
  request carrying no bearer token is ``401``; the socket refuses a ticket of another
  container, of a caller since demoted, or a missing ticket with the documented
  ``4401``/``4403`` close codes before a single host frame exists.
* **The container id is the service's gate.** A malformed id is ``400`` and a ``denied``
  row, an id that is not on *that* host is ``404`` and a ``denied`` row, and neither
  opens a host stream; a verb outside the three is a ``422`` the body model rejects.
* **The pull answers newline-delimited JSON.** Every line is one ``ImagePullFrame``, the
  stream ends with exactly one terminal ``done`` or ``error`` frame, a malformed
  reference is a ``400 validation_error`` recorded ``denied`` that never reaches the host,
  and an offline agent is a ``503`` with the uniform envelope.
* **The log socket frames what the host sent and says how it ended.** ``log`` frames for
  each line, one ``log`` frame carrying ``dropped`` and no ``line`` whenever the host
  stream's bounded queue discarded lines, one ``end`` frame with ``line: null`` and a
  ``reason``, then close ``1000``; an agent that goes away closes ``1001``; a browser
  ``close`` frame ends the stream and completes the audit row with the operator's own
  reason.

The harness follows ``tests/integration/test_routes_deployments.py``: a small FastAPI
application carrying the router under ``/api/v1``, the project's ``AppError`` and
validation handlers rendering the uniform envelope, ``get_session`` overridden with the
test's session, access tokens minted with the real ``create_access_token`` against a
stubbed signing key, and HTTP requests issued through ``httpx.ASGITransport``. The socket
is driven the way ``tests/unit/test_deps_websocket.py`` drives one — raw ASGI messages —
so the handshake, every outbound frame and the close code are assertions about lists. The
agent is the fake registry ``tests/integration/test_actions.py`` uses. The DSN is read
from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is unset, so a unit-only
run needs no database.
"""

from __future__ import annotations

import asyncio
import json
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
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

import app.settings as settings_module
from app.agent_hub.protocol import Frame, FrameType
from app.api import deps as api_deps
from app.api import routes_containers
from app.db.models import Base, Host, HostAction, User
from app.db.models import Session as SessionRow
from app.db.session import get_session
from app.schemas.common import AppError, ErrorCode, ErrorDetail, ErrorEnvelope
from app.security import jwt as jwt_module
from app.security.jwt import create_access_token, format_refresh_cookie
from app.security.passwords import hash_password
from app.security.ratelimit import HOST_ACTIONS_PER_USER, reset_limiter
from app.security.tickets import TicketResource, reset_tickets, tickets
from app.services import actions, realtime

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

HOST_NAME = "sim-host-a"
CONTAINER_A = "a3f0" * 16
CONTAINER_B = "b4e1" * 16
DIGEST = "sha256:" + "b" * 64

# Assembled at run time so no credential-shaped literal sits in this file; these are test
# signing values, never deployed secrets.
SECRET = "integration-containers" + "-secret" * 8
REFRESH_SECRET = "refresh-secret-for-containers" + "-tests" * 2

_COOKIE_NAME = "fleetview_refresh"


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the container route tests need a real PostgreSQL")
    scheme, separator, remainder = raw.partition("://")
    if separator == "" or remainder == "":
        pytest.skip(f"{DSN_ENV} is not a PostgreSQL DSN: cannot run the integration suite")
    if scheme == "postgresql+asyncpg":
        return raw
    if scheme in {"postgresql", "postgres"}:
        return f"postgresql+asyncpg://{remainder}"
    pytest.skip(f"{DSN_ENV} names another driver: the integration suite needs PostgreSQL")


# ------------------------------------------------------------------------------- fakes


@dataclass(frozen=True, slots=True)
class _Gap:
    """A scripted queue overflow: ``dropped`` frames were discarded before the next item.

    A real :class:`app.agent_hub.registry.StreamHandle` counts every frame its bounded
    queue dropped while the consumer was not draining, so the count has grown by the time
    the next frame ``recv`` returns — or by the time it returns ``None`` at the stream's
    end.
    """

    dropped: int


class _FakeStream:
    """One stream handle: a scripted sequence of frames and a record of its closes."""

    def __init__(self, *items: Any) -> None:
        self.items: list[Any] = list(items)
        self.closes: list[bool] = []
        #: Frames the bounded queue discarded, as ``StreamHandle.dropped`` counts them.
        self.dropped = 0

    async def recv(self) -> Frame | None:
        while self.items:
            item = self.items.pop(0)
            if isinstance(item, _Gap):
                self.dropped += item.dropped
                continue
            if isinstance(item, BaseException):
                raise item
            return item
        return None

    async def aclose(self, *, notify_agent: bool = True) -> None:
        self.closes.append(notify_agent)


class _QuietStream:
    """A stream that never sends anything, so a browser frame decides the race."""

    def __init__(self) -> None:
        self.closes: list[bool] = []
        #: Frames the bounded queue discarded, as ``StreamHandle.dropped`` counts them.
        self.dropped = 0
        self._closed = asyncio.Event()

    async def recv(self) -> Frame | None:
        await self._closed.wait()
        return None

    async def aclose(self, *, notify_agent: bool = True) -> None:
        self.closes.append(notify_agent)
        self._closed.set()


def _offline(host_id: str) -> AppError:
    """The failure the registry raises when a host has no control channel."""
    return AppError(
        code=ErrorCode.agent_offline,
        message="agent offline",
        status_code=503,
        details={"host_id": host_id},
    )


def _stream_data(payload: dict[str, Any], *, seq: int = 1) -> Frame:
    """Return one stream-data frame carrying ``payload``."""
    return Frame(type=FrameType.STREAM_DATA, stream_id="stream-1", seq=seq, payload=payload)


class _FakeRegistry:
    """The agent registry: one container on the host, scripted answers and streams."""

    def __init__(self) -> None:
        self.ops: list[Any] = []
        self.requests: list[Frame] = []
        self.streams_opened: list[Frame] = []
        self.stream: Any = _FakeStream()
        self.offline: bool = False
        self.list_error: AppError | None = None
        self.action_answer: dict[str, Any] = {
            "id": CONTAINER_A,
            "name": "app",
            "image": "nginx:1.27",
            "state": "exited",
            "status": "Exited (0) 2 seconds ago",
        }
        self.stream_error: AppError | None = None

    def is_connected(self, host_id: str) -> bool:
        return not self.offline

    async def request(
        self,
        host_id: str,
        frame: Frame,
        # The registry's own contract carries a per-call deadline under this name
        # (see AgentRegistry.request), so the stand-in accepts it unchanged.
        timeout: float = 30.0,  # noqa: ASYNC109
    ) -> Frame:
        op = frame.payload.get("op")
        self.ops.append(op)
        self.requests.append(frame)
        if self.offline:
            raise _offline(host_id)
        if op == "docker.list":
            if self.list_error is not None:
                raise self.list_error
            return Frame(
                type=FrameType.RESPONSE,
                id="answer",
                payload={
                    "containers": [
                        {
                            "id": CONTAINER_A,
                            "name": "app",
                            "image": "nginx:1.27",
                            "state": "running",
                            "status": "Up 3 hours",
                            "ports": [
                                {
                                    "private_port": 80,
                                    "public_port": 8080,
                                    "type": "tcp",
                                    "ip": "127.0.0.1",
                                }
                            ],
                            "labels": {"fleetview.host": HOST_NAME},
                        }
                    ]
                },
            )
        return Frame(
            type=FrameType.RESPONSE,
            id="answer",
            payload={"container": dict(self.action_answer, state="exited")},
        )

    def open_stream(self, host_id: str, frame: Frame) -> Any:
        self.ops.append(frame.payload.get("op"))
        self.streams_opened.append(frame)
        if self.offline:
            raise _offline(host_id)
        if self.stream_error is not None:
            raise self.stream_error
        return self.stream


# ----------------------------------------------------------------------------- harness


@dataclass
class _Database:
    """The rows every test acts through, plus the session and factory that hold them."""

    session: AsyncSession
    factory: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    host_id: str
    admin_id: int
    operator_id: int
    viewer_id: int
    operator_refresh_id: int
    operator_cookie: str


def _app_error_response(_request: Request, error: AppError) -> JSONResponse:
    """Render an ``AppError`` as the uniform envelope at its status code, as ``app.main`` does."""
    rendered = error.http_response()
    return JSONResponse(
        status_code=rendered.status_code,
        content=rendered.body,
        headers=rendered.headers,
    )


def _validation_error_response(_request: Request, exc: RequestValidationError) -> JSONResponse:
    """Render a body validation failure as the uniform envelope, echoing nothing sent."""
    fields: dict[str, str] = {}
    for error in exc.errors():
        parts = [part for part in error.get("loc", ()) if isinstance(part, (str, int))]
        if parts and parts[0] in {"body", "query", "path", "header", "cookie"}:
            parts = parts[1:]
        name = next((part for part in reversed(parts) if isinstance(part, str)), "body")
        fields.setdefault(name, str(error.get("msg", "invalid value")))
    envelope = ErrorEnvelope(
        error=ErrorDetail(
            code=ErrorCode.validation_error,
            message="the request failed validation",
            details={"fields": fields},
        )
    )
    return JSONResponse(status_code=422, content=envelope.model_dump(mode="json"))


def _build_app(session: AsyncSession) -> FastAPI:
    """Build a FastAPI app carrying the router, the error handlers and the session override."""
    app = FastAPI()
    app.include_router(routes_containers.router, prefix="/api/v1")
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


def _envelope_violations(response: httpx.Response) -> tuple[str, dict[str, Any]]:
    """Return the ``code`` and ``details`` of the uniform error envelope on ``response``."""
    body: dict[str, Any] = response.json()
    error: dict[str, Any] = body["error"]
    return str(error["code"]), dict(error.get("details") or {})


async def _audit_rows(db: AsyncSession) -> list[HostAction]:
    """Return every ``host_actions`` row, oldest first."""
    result = await db.execute(sa.select(HostAction).order_by(HostAction.id))
    return list(result.scalars())


# --------------------------------------------------------------------------- WebSocket drive


def _socket_scope(path: str, query: str, cookie: str | None) -> dict[str, Any]:
    """Return the ASGI websocket scope one browser handshake arrives in."""
    headers = [
        (b"host", b"testserver"),
        (b"connection", b"upgrade"),
        (b"sec-websocket-version", b"13"),
    ]
    if cookie is not None:
        headers.append((b"cookie", f"{_COOKIE_NAME}={cookie}".encode()))
    return {
        "type": "websocket",
        "asgi": {"version": "3.0", "spec_version": "2.4"},
        "http_version": "1.1",
        "scheme": "ws",
        "path": path,
        "raw_path": path.encode("ascii"),
        "root_path": "",
        "query_string": query.encode("ascii"),
        "headers": headers,
        "client": ("127.0.0.1", 50000),
        "server": ("testserver", 80),
        "subprotocols": [],
        "state": {},
        "extensions": {},
    }


@dataclass(frozen=True, slots=True)
class _Marked:
    """A browser frame that drops a marker in the outbound log when it is read.

    The reader yields to the event loop a few times before delivering the frame, which is
    how a test observes what the route did while the browser had not answered yet.
    """

    name: str
    message: dict[str, Any]


async def _drive_socket(
    app: FastAPI,
    path: str,
    *,
    query: str = "",
    cookie: str | None,
    inbound: list[Any] | None = None,
) -> list[dict[str, Any]]:
    """Run one socket through ``app`` and return every ASGI message it sent.

    ``receive`` answers the handshake's ``websocket.connect``, then each browser message in
    ``inbound`` — a plain ASGI message, or a :class:`_Marked` frame that is delivered after
    a few event-loop turns — and then waits: a browser that has gone quiet keeps the socket
    open, so a route that finished has done so because of what the host sent, not because
    the test fed it a disconnect.
    """
    queue: list[Any] = [{"type": "websocket.connect"}, *(inbound or [])]
    sent: list[dict[str, Any]] = []
    quiet = asyncio.Event()

    async def receive() -> dict[str, Any]:
        if not queue:
            await quiet.wait()
            return {"type": "websocket.disconnect", "code": 1000}
        item = queue.pop(0)
        if isinstance(item, _Marked):
            for _ in range(3):
                await asyncio.sleep(0)
            sent.append({"type": "mark", "name": item.name})
            return item.message
        return item

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    await app(_socket_scope(path, query, cookie), receive, send)
    return sent


def _sent_frames(sent: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return the JSON frames a socket sent, in order, without the accept and the close."""
    return [json.loads(item["text"]) for item in sent if item["type"] == "websocket.send"]


def _closed_with(sent: list[dict[str, Any]]) -> tuple[int, str]:
    """Return the ``(code, reason)`` of the last close message a socket sent."""
    closes = [item for item in sent if item["type"] == "websocket.close"]
    assert closes, f"the socket sent no close message: {sent!r}"
    last = closes[-1]
    return int(last.get("code", 1000)), str(last.get("reason", ""))


# ---------------------------------------------------------------------------- fixtures


@pytest.fixture(autouse=True)
def _process_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind the configuration the token helpers read to a stub, never the environment."""
    stub = SimpleNamespace(jwt_secret=SECRET, agent_token_pepper=SECRET + "-pepper")
    monkeypatch.setattr(settings_module, "get_settings", lambda: stub)
    monkeypatch.setattr(jwt_module, "get_settings", lambda: stub)


@pytest.fixture(autouse=True)
def _module_state() -> None:
    """Forget tickets, rate-limit buckets, cached listings and hub state between tests."""
    reset_tickets()
    reset_limiter()
    realtime.reset_hub()
    actions.reset_actions_state()


@pytest.fixture
async def database() -> AsyncIterator[_Database]:
    """Yield a session in a private schema holding the whole ORM metadata."""
    dsn = _database_url()
    schema_name = f"routes_containers_test_{uuid.uuid4().hex[:12]}"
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
                await session.flush()
                refresh = SessionRow(
                    user_id=operator.id,
                    refresh_hash=hash_password(REFRESH_SECRET),
                    expires_at=datetime.now(UTC) + timedelta(days=1),
                    revoked_at=None,
                )
                session.add(refresh)
                await session.commit()
                yield _Database(
                    session=session,
                    factory=factory,
                    engine=engine,
                    host_id=host.id,
                    admin_id=admin.id,
                    operator_id=operator.id,
                    viewer_id=viewer.id,
                    operator_refresh_id=refresh.id,
                    operator_cookie=format_refresh_cookie(refresh.id, REFRESH_SECRET),
                )
        finally:
            await engine.dispose()
    finally:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
        await admin_engine.dispose()


@pytest.fixture
def fake_registry(monkeypatch: pytest.MonkeyPatch) -> _FakeRegistry:
    """Install a fake agent registry in the action service."""
    fake = _FakeRegistry()
    monkeypatch.setattr(actions, "registry", fake)
    return fake


@pytest.fixture
async def scoped(monkeypatch: pytest.MonkeyPatch, database: _Database) -> AsyncIterator[None]:
    """Let the routes' own transactions reach the throwaway schema.

    In production the socket route and a pull's completion each open a transaction of
    their own through ``app.db.session.session_scope``; here that factory is bound to the
    test's engine, so the schema the assertions read back through is the one they write.
    """

    @asynccontextmanager
    async def _scope() -> AsyncIterator[AsyncSession]:
        async with database.factory() as session:
            try:
                yield session
                await session.commit()
            except BaseException:
                await session.rollback()
                raise

    monkeypatch.setattr(actions, "session_scope", lambda: _scope())
    monkeypatch.setattr(routes_containers, "session_scope", lambda: _scope())
    # The ticket handshake opens its own session through ``app.api.deps.session_scope``
    # rather than the request-scoped one, so a socket would otherwise reach the process
    # engine instead of this schema.
    monkeypatch.setattr(api_deps, "session_scope", lambda: _scope())
    yield


@pytest.fixture
def published(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str, dict[str, Any]]]:
    """Record every realtime envelope the routes publish."""
    calls: list[tuple[str, str, dict[str, Any]]] = []

    def _record(topic: str, type_: str, data: dict[str, Any], **_kwargs: Any) -> int:
        calls.append((topic, type_, dict(data)))
        return 0

    monkeypatch.setattr(realtime, "publish", _record)
    return calls


# --------------------------------------------------------------------------- the inventory


async def test_a_viewer_reads_the_hosts_container_inventory(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    """The inventory is the host's own answer, shaped as the published container contract."""
    app = _build_app(database.session)

    response = await _request(
        app,
        "GET",
        f"/api/v1/hosts/{database.host_id}/containers",
        headers=_bearer(database.viewer_id, "viewer"),
    )

    assert response.status_code == 200
    body = response.json()
    assert body == [
        {
            "id": CONTAINER_A,
            "name": "app",
            "image": "nginx:1.27",
            "state": "running",
            "status": "Up 3 hours",
            "ports": [{"private_port": 80, "public_port": 8080, "type": "tcp", "ip": "127.0.0.1"}],
            "labels": {"fleetview.host": HOST_NAME},
        }
    ]
    # The default listing asks the host for stopped containers too (plan 0.1.2).
    assert fake_registry.requests[0].payload == {"op": "docker.list", "all": True}
    # A listing is read-only: no audit row is written (plan 0.4.3).
    assert await _audit_rows(database.session) == []


async def test_the_all_query_param_asks_the_host_for_running_containers_only(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    app = _build_app(database.session)

    response = await _request(
        app,
        "GET",
        f"/api/v1/hosts/{database.host_id}/containers?all=false",
        headers=_bearer(database.viewer_id, "viewer"),
    )

    assert response.status_code == 200
    assert fake_registry.requests[0].payload == {"op": "docker.list", "all": False}


async def test_an_unknown_host_is_404_and_names_no_agent_frame(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    app = _build_app(database.session)

    response = await _request(
        app,
        "GET",
        "/api/v1/hosts/01BX5ZZKBKACTAV9WEVGEMMVRZ/containers",
        headers=_bearer(database.viewer_id, "viewer"),
    )

    assert response.status_code == 404
    code, details = _envelope_violations(response)
    assert code == "not_found"
    assert details == {"host_id": "01BX5ZZKBKACTAV9WEVGEMMVRZ"}
    assert fake_registry.requests == []


async def test_an_offline_agent_answers_503_rather_than_an_empty_inventory(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    fake_registry.offline = True
    app = _build_app(database.session)

    response = await _request(
        app,
        "GET",
        f"/api/v1/hosts/{database.host_id}/containers",
        headers=_bearer(database.viewer_id, "viewer"),
    )

    assert response.status_code == 503
    assert _envelope_violations(response)[0] == "agent_offline"


async def test_a_host_whose_runtime_is_unavailable_says_so(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    fake_registry.list_error = AppError(
        code=ErrorCode.runtime_unavailable,
        message="the container runtime is unavailable",
        status_code=503,
    )
    app = _build_app(database.session)

    response = await _request(
        app,
        "GET",
        f"/api/v1/hosts/{database.host_id}/containers",
        headers=_bearer(database.viewer_id, "viewer"),
    )

    assert response.status_code == 503
    assert _envelope_violations(response)[0] == "runtime_unavailable"


async def test_the_inventory_requires_authentication(database: _Database) -> None:
    app = _build_app(database.session)

    response = await _request(app, "GET", f"/api/v1/hosts/{database.host_id}/containers")

    assert response.status_code == 401
    assert _envelope_violations(response)[0] == "unauthorized"


# ----------------------------------------------------------------------- lifecycle actions


def _logged(caplog: pytest.LogCaptureFixture, message: str) -> list[logging.LogRecord]:
    """Return the router's captured records whose message is exactly ``message``."""
    return [record for record in caplog.records if record.getMessage() == message]


async def test_an_operator_stops_a_container_and_its_audit_row_is_committed(
    database: _Database,
    fake_registry: _FakeRegistry,
    published: list[tuple[str, str, dict[str, Any]]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """One action answers the new state, commits its row, pushes the result and logs it."""
    app = _build_app(database.session)

    with caplog.at_level(logging.INFO, logger="app.api.routes_containers"):
        response = await _request(
            app,
            "POST",
            f"/api/v1/hosts/{database.host_id}/containers/{CONTAINER_A}/actions",
            payload={"action": "stop"},
            headers=_bearer(database.operator_id, "operator"),
        )

    assert response.status_code == 200
    body = response.json()
    assert body["container"]["id"] == CONTAINER_A
    assert body["container"]["state"] == "exited"
    assert isinstance(body["audit_id"], int) and body["audit_id"] > 0

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    row = rows[0]
    assert row.id == body["audit_id"]
    assert row.action == "container.stop"
    assert row.result == "ok"
    assert row.duration_ms is not None
    assert row.user_id == database.operator_id
    assert row.host_id == database.host_id
    assert f"container_id={CONTAINER_A}" in (row.args_summary or "")

    assert fake_registry.ops == ["docker.list", "docker.stop"]
    assert published == [
        (
            f"host:{database.host_id}",
            "action.result",
            {
                "host_id": database.host_id,
                "action": "container.stop",
                "audit_id": body["audit_id"],
                "result": "ok",
            },
        )
    ]

    answered = _logged(caplog, "container action answered")
    assert len(answered) == 1
    assert getattr(answered[0], "host_id", None) == database.host_id
    assert getattr(answered[0], "action", None) == "stop"
    assert getattr(answered[0], "audit_id", None) == body["audit_id"]


async def test_a_viewer_is_refused_the_container_action(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        f"/api/v1/hosts/{database.host_id}/containers/{CONTAINER_A}/actions",
        payload={"action": "stop"},
        headers=_bearer(database.viewer_id, "viewer"),
    )

    assert response.status_code == 403
    assert _envelope_violations(response)[0] == "forbidden"
    assert fake_registry.ops == []
    assert await _audit_rows(database.session) == []


async def test_a_verb_outside_the_three_is_422_and_reaches_no_host(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        f"/api/v1/hosts/{database.host_id}/containers/{CONTAINER_A}/actions",
        payload={"action": "exec"},
        headers=_bearer(database.operator_id, "operator"),
    )

    assert response.status_code == 422
    code, details = _envelope_violations(response)
    assert code == "validation_error"
    assert "action" in details["fields"]
    assert fake_registry.ops == []
    assert await _audit_rows(database.session) == []


async def test_a_malformed_container_id_is_audited_denied_before_any_frame(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        f"/api/v1/hosts/{database.host_id}/containers/not-a-container-id/actions",
        payload={"action": "stop"},
        headers=_bearer(database.operator_id, "operator"),
    )

    assert response.status_code == 400
    assert _envelope_violations(response)[0] == "validation_error"
    assert fake_registry.ops == []

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    assert rows[0].result == "denied"
    assert rows[0].error == "invalid_container_id"
    assert rows[0].action == "container.stop"


async def test_a_container_that_is_not_on_the_host_is_404_and_audited_denied(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        f"/api/v1/hosts/{database.host_id}/containers/{CONTAINER_B}/actions",
        payload={"action": "restart"},
        headers=_bearer(database.operator_id, "operator"),
    )

    assert response.status_code == 404
    code, details = _envelope_violations(response)
    assert code == "not_found"
    assert details == {"host_id": database.host_id}
    # The listing was read to confirm the id, and no verb frame was sent.
    assert fake_registry.ops == ["docker.list"]

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    assert rows[0].result == "denied"
    assert rows[0].error == "container_not_on_host"


async def test_an_offline_agent_on_an_action_is_503_and_audited_error(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    fake_registry.offline = True
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        f"/api/v1/hosts/{database.host_id}/containers/{CONTAINER_A}/actions",
        payload={"action": "start"},
        headers=_bearer(database.operator_id, "operator"),
    )

    assert response.status_code == 503
    assert _envelope_violations(response)[0] == "agent_offline"
    rows = await _audit_rows(database.session)
    assert [row.result for row in rows] == ["error"]


async def test_the_action_rate_limit_answers_429_with_retry_after(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    """Thirty host actions a minute per user (plan 0.7.3); the thirty-first is refused."""
    app = _build_app(database.session)
    headers = _bearer(database.operator_id, "operator")
    path = f"/api/v1/hosts/{database.host_id}/containers/{CONTAINER_A}/actions"

    for _ in range(HOST_ACTIONS_PER_USER[0]):
        allowed = await _request(app, "POST", path, payload={"action": "start"}, headers=headers)
        assert allowed.status_code == 200

    refused = await _request(app, "POST", path, payload={"action": "start"}, headers=headers)

    assert refused.status_code == 429
    code, details = _envelope_violations(refused)
    assert code == "rate_limited"
    assert int(refused.headers["Retry-After"]) >= 1
    assert details["retry_after"] >= 1


# ------------------------------------------------------------------------- the image pull


def _ndjson_frames(response: httpx.Response) -> list[dict[str, Any]]:
    """Return the frames of an NDJSON body, one per line."""
    body = response.text
    assert body.endswith("\n"), "an NDJSON body ends every frame with a newline"
    return [json.loads(line) for line in body.splitlines() if line.strip()]


async def test_an_operator_pulls_an_image_and_reads_ndjson_progress_frames(
    database: _Database,
    fake_registry: _FakeRegistry,
    scoped: None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Progress frames then one terminal ``done``, and the audit row completed with the digest."""
    fake_registry.stream = _FakeStream(
        _stream_data({"id": "layer-1", "status": "Pulling fs layer"}, seq=1),
        _stream_data({"id": "layer-1", "status": "Downloading", "progress": "[==>  ]"}, seq=2),
        _stream_data({"digest": DIGEST}, seq=3),
    )
    app = _build_app(database.session)

    with caplog.at_level(logging.INFO, logger="app.api.routes_containers"):
        response = await _request(
            app,
            "POST",
            f"/api/v1/hosts/{database.host_id}/images/pull",
            payload={"reference": "nginx:1.27"},
            headers=_bearer(database.operator_id, "operator"),
        )

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/x-ndjson")
    assert _ndjson_frames(response) == [
        {"type": "progress", "id": "layer-1", "status": "Pulling fs layer"},
        {"type": "progress", "id": "layer-1", "status": "Downloading", "progress": "[==>  ]"},
        {"type": "done", "digest": DIGEST},
    ]
    opened = fake_registry.streams_opened
    assert len(opened) == 1
    assert opened[0].payload == {"op": "docker.pull", "reference": "nginx:1.27"}

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    row = rows[0]
    assert row.action == "image.pull"
    assert row.result == "ok"
    assert row.duration_ms is not None
    assert row.user_id == database.operator_id
    assert "reference=nginx:1.27" in (row.args_summary or "")
    # The summary caps each rendered value at 64 characters, so the digest is abbreviated.
    assert "digest=sha256:" in (row.args_summary or "")

    records = _logged(caplog, "image pull stream opened")
    assert len(records) == 1
    assert getattr(records[0], "host_id", None) == database.host_id
    assert getattr(records[0], "audit_id", None) == row.id


async def test_a_pull_that_fails_mid_stream_ends_with_one_error_frame(
    database: _Database, fake_registry: _FakeRegistry, scoped: None
) -> None:
    fake_registry.stream = _FakeStream(
        _stream_data({"id": "layer-1", "status": "Pulling fs layer"}, seq=1),
        AppError(
            code=ErrorCode.agent_error,
            message="daemon refused the pull: manifest unknown",
            status_code=502,
        ),
    )
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        f"/api/v1/hosts/{database.host_id}/images/pull",
        payload={"reference": "nginx:1.27"},
        headers=_bearer(database.operator_id, "operator"),
    )

    assert response.status_code == 200
    frames = _ndjson_frames(response)
    assert frames[0] == {"type": "progress", "id": "layer-1", "status": "Pulling fs layer"}
    assert frames[-1]["type"] == "error"
    assert "manifest unknown" in frames[-1]["error"]
    # Exactly one terminal frame: nothing follows the error frame.
    assert [frame["type"] for frame in frames] == ["progress", "error"]

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    assert rows[0].result == "error"
    assert rows[0].duration_ms is not None
    assert "manifest unknown" in (rows[0].error or "")


async def test_a_malformed_image_reference_is_refused_audited_denied_and_never_reaches_the_host(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    """The grammar gate is the pull service's, so the refusal leaves a ``denied`` row.

    docs/api.md: a malformed reference is refused with ``validation_error`` and the action
    is audited ``denied`` before any frame is sent; AAP 0.10.2 feature 3's negative case
    requires an image reference carrying shell text to be rejected *and* audited denied.
    A validator on ``ImagePullRequest`` would refuse it inside request validation, where
    no audit row can be written.
    """
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        f"/api/v1/hosts/{database.host_id}/images/pull",
        payload={"reference": "nginx; rm -rf /"},
        headers=_bearer(database.operator_id, "operator"),
    )

    assert response.status_code == 400
    code, details = _envelope_violations(response)
    assert code == "validation_error"
    assert details == {}
    # The rejected text is never echoed back (plan 0.14.1, the allowlist rule).
    assert "rm -rf" not in response.text
    assert fake_registry.streams_opened == []

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    assert rows[0].action == "image.pull"
    assert rows[0].result == "denied"
    assert rows[0].error == "invalid_image_reference"
    assert rows[0].user_id == database.operator_id
    assert rows[0].host_id == database.host_id
    assert rows[0].duration_ms == 0
    assert "reference=nginx" in (rows[0].args_summary or "")


async def test_a_pull_body_naming_no_reference_is_422_and_audits_nothing(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    """A body with no reference is not a pull attempt: request validation refuses it.

    Only a reference the operator actually sent reaches the grammar gate, so the two
    shape failures — no ``reference`` member, or a member that is not a string — are the
    ``422`` the uniform envelope renders with the offending field named.
    """
    app = _build_app(database.session)

    for payload in ({}, {"reference": 7}):
        response = await _request(
            app,
            "POST",
            f"/api/v1/hosts/{database.host_id}/images/pull",
            payload=payload,
            headers=_bearer(database.operator_id, "operator"),
        )

        assert response.status_code == 422
        code, details = _envelope_violations(response)
        assert code == "validation_error"
        assert "reference" in details["fields"]

    assert fake_registry.streams_opened == []
    assert await _audit_rows(database.session) == []


async def test_a_viewer_is_refused_the_pull(database: _Database) -> None:
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        f"/api/v1/hosts/{database.host_id}/images/pull",
        payload={"reference": "nginx:1.27"},
        headers=_bearer(database.viewer_id, "viewer"),
    )

    assert response.status_code == 403
    assert _envelope_violations(response)[0] == "forbidden"


async def test_a_pull_on_an_offline_agent_is_503_and_audited_error(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    fake_registry.offline = True
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        f"/api/v1/hosts/{database.host_id}/images/pull",
        payload={"reference": "nginx:1.27"},
        headers=_bearer(database.operator_id, "operator"),
    )

    assert response.status_code == 503
    assert _envelope_violations(response)[0] == "agent_offline"
    rows = await _audit_rows(database.session)
    assert [row.result for row in rows] == ["error"]


# ------------------------------------------------------------------ the container-log socket


def _logs_path(host_id: str, container_id: str) -> str:
    return f"/api/v1/hosts/{host_id}/containers/{container_id}/logs"


async def _mint_container_ticket(
    database: _Database, container_id: str, *, role: str = "operator"
) -> str:
    """Mint a single-use ``containers`` ticket bound to the host and the container."""
    ticket = await tickets.mint(
        database.operator_id,
        TicketResource.containers,
        role=role,
        params={"host_id": database.host_id, "container_id": container_id},
    )
    return ticket.value


async def test_a_minted_ticket_relays_log_frames_and_ends_with_an_end_frame(
    database: _Database,
    fake_registry: _FakeRegistry,
    scoped: None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Each host line becomes one ``log`` frame, then one ``end`` frame and close ``1000``."""
    fake_registry.stream = _FakeStream(
        _stream_data({"line": "GET / 200"}, seq=1),
        _stream_data({"line": ""}, seq=2),
    )
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    app = _build_app(database.session)

    with caplog.at_level(logging.INFO, logger="app.api.routes_containers"):
        sent = await _drive_socket(
            app,
            _logs_path(database.host_id, CONTAINER_A),
            query=f"tail=50&follow=true&ticket={ticket}",
            cookie=database.operator_cookie,
        )

    assert sent[0]["type"] == "websocket.accept"
    assert _sent_frames(sent) == [
        {"type": "log", "line": "GET / 200"},
        {"type": "log", "line": ""},
        {"type": "end", "line": None, "reason": "stream_ended"},
    ]
    assert _closed_with(sent)[0] == 1000
    opened = fake_registry.streams_opened
    assert len(opened) == 1
    assert opened[0].payload == {
        "op": "docker.logs",
        "container_id": CONTAINER_A,
        "tail": 50,
        "follow": True,
    }

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    row = rows[0]
    assert row.action == "container.logs"
    assert row.result == "ok"
    assert row.duration_ms is not None
    assert row.user_id == database.operator_id
    assert f"container_id={CONTAINER_A}" in (row.args_summary or "")
    assert "reason=stream_ended" in (row.args_summary or "")

    ended = _logged(caplog, "container log stream ended")
    assert len(ended) == 1
    assert getattr(ended[0], "host_id", None) == database.host_id
    assert getattr(ended[0], "container_id", None) == CONTAINER_A
    assert getattr(ended[0], "reason", None) == "stream_ended"
    assert getattr(ended[0], "audit_id", None) == row.id


async def test_a_missing_ticket_is_refused_with_4401(
    database: _Database, fake_registry: _FakeRegistry, scoped: None
) -> None:
    app = _build_app(database.session)

    sent = await _drive_socket(
        app,
        _logs_path(database.host_id, CONTAINER_A),
        cookie=database.operator_cookie,
    )

    assert _closed_with(sent)[0] == 4401
    assert fake_registry.streams_opened == []
    assert await _audit_rows(database.session) == []


async def test_a_ticket_minted_for_another_container_is_refused_with_4403(
    database: _Database, fake_registry: _FakeRegistry, scoped: None
) -> None:
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    app = _build_app(database.session)

    sent = await _drive_socket(
        app,
        _logs_path(database.host_id, CONTAINER_B),
        query=f"ticket={ticket}",
        cookie=database.operator_cookie,
    )

    assert _closed_with(sent)[0] == 4403
    assert fake_registry.streams_opened == []
    assert await _audit_rows(database.session) == []


async def test_a_caller_demoted_below_operator_is_refused_with_4403(
    database: _Database, fake_registry: _FakeRegistry, scoped: None
) -> None:
    """The role is re-checked at connect against the row, not trusted from the mint."""
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    operator = await database.session.get(User, database.operator_id)
    assert operator is not None
    operator.role = "viewer"
    await database.session.commit()
    app = _build_app(database.session)

    sent = await _drive_socket(
        app,
        _logs_path(database.host_id, CONTAINER_A),
        query=f"ticket={ticket}",
        cookie=database.operator_cookie,
    )

    assert _closed_with(sent)[0] == 4403
    assert fake_registry.streams_opened == []


async def test_a_container_that_is_not_on_the_host_ends_the_stream_with_a_reason(
    database: _Database, fake_registry: _FakeRegistry, scoped: None
) -> None:
    ticket = await _mint_container_ticket(database, CONTAINER_B)
    app = _build_app(database.session)

    sent = await _drive_socket(
        app,
        _logs_path(database.host_id, CONTAINER_B),
        query=f"ticket={ticket}",
        cookie=database.operator_cookie,
    )

    assert _sent_frames(sent) == [{"type": "end", "line": None, "reason": "container_not_found"}]
    assert _closed_with(sent)[0] == 1000
    assert fake_registry.streams_opened == []
    rows = await _audit_rows(database.session)
    assert [row.result for row in rows] == ["denied"]


async def test_a_malformed_container_id_cannot_hold_a_valid_ticket(
    database: _Database, fake_registry: _FakeRegistry, scoped: None
) -> None:
    """A ticket bound to the container it was minted for cannot open another path."""
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    app = _build_app(database.session)

    sent = await _drive_socket(
        app,
        _logs_path(database.host_id, "not-hex"),
        query=f"ticket={ticket}",
        cookie=database.operator_cookie,
    )

    assert _closed_with(sent)[0] == 4403
    assert fake_registry.streams_opened == []
    assert await _audit_rows(database.session) == []


async def test_the_browser_close_frame_ends_the_stream_and_completes_the_row(
    database: _Database, fake_registry: _FakeRegistry, scoped: None
) -> None:
    """The operator's ``close`` ends the relay before the host sends anything."""
    quiet = _QuietStream()
    fake_registry.stream = quiet
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    app = _build_app(database.session)

    sent = await _drive_socket(
        app,
        _logs_path(database.host_id, CONTAINER_A),
        query=f"ticket={ticket}",
        cookie=database.operator_cookie,
        inbound=[{"type": "websocket.receive", "text": json.dumps({"type": "close"})}],
    )

    assert _sent_frames(sent) == []
    assert _closed_with(sent)[0] == 1000
    assert quiet.closes, "the host stream was not closed"

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    assert rows[0].result == "ok"
    assert rows[0].duration_ms is not None
    assert "reason=closed_by_operator" in (rows[0].args_summary or "")


async def test_a_pause_frame_holds_the_socket_until_a_resume_arrives(
    database: _Database, fake_registry: _FakeRegistry, scoped: None
) -> None:
    """A paused stream sends nothing until the browser resumes it, then drains and ends."""
    fake_registry.stream = _FakeStream(_stream_data({"line": "after pause"}, seq=1))
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    app = _build_app(database.session)

    sent = await _drive_socket(
        app,
        _logs_path(database.host_id, CONTAINER_A),
        query=f"ticket={ticket}",
        cookie=database.operator_cookie,
        inbound=[
            {"type": "websocket.receive", "text": json.dumps({"type": "pause"})},
            _Marked(
                "resume",
                {"type": "websocket.receive", "text": json.dumps({"type": "resume"})},
            ),
        ],
    )

    # Nothing was sent while the stream was paused: the resume mark is the first entry,
    # so a pump that ignored the pause would have put its log frame ahead of it.
    timeline = [
        ("mark", item["name"]) if item["type"] == "mark" else ("frame", json.loads(item["text"]))
        for item in sent
        if item["type"] in {"mark", "websocket.send"}
    ]
    assert timeline == [
        ("mark", "resume"),
        ("frame", {"type": "log", "line": "after pause"}),
        ("frame", {"type": "end", "line": None, "reason": "stream_ended"}),
    ]
    assert _closed_with(sent)[0] == 1000


async def test_drops_are_reported_once_before_the_line_that_follows_the_gap(
    database: _Database, fake_registry: _FakeRegistry, scoped: None
) -> None:
    """The handle's counted drops become one notice, ahead of the next line and only once."""
    fake_registry.stream = _FakeStream(
        _stream_data({"line": "before"}, seq=1),
        _Gap(3),
        _stream_data({"line": "after"}, seq=2),
        _stream_data({"line": "later"}, seq=3),
    )
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    app = _build_app(database.session)

    sent = await _drive_socket(
        app,
        _logs_path(database.host_id, CONTAINER_A),
        query=f"ticket={ticket}",
        cookie=database.operator_cookie,
    )

    assert _sent_frames(sent) == [
        {"type": "log", "line": "before"},
        {"type": "log", "dropped": 3},
        {"type": "log", "line": "after"},
        {"type": "log", "line": "later"},
        {"type": "end", "line": None, "reason": "stream_ended"},
    ]
    assert _closed_with(sent)[0] == 1000


async def test_drops_that_accumulated_while_paused_are_reported_on_resume(
    database: _Database, fake_registry: _FakeRegistry, scoped: None
) -> None:
    """The overflow a paused stream accumulates is reported when the pump drains again."""
    fake_registry.stream = _FakeStream(_Gap(4), _stream_data({"line": "after pause"}, seq=1))
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    app = _build_app(database.session)

    sent = await _drive_socket(
        app,
        _logs_path(database.host_id, CONTAINER_A),
        query=f"ticket={ticket}",
        cookie=database.operator_cookie,
        inbound=[
            {"type": "websocket.receive", "text": json.dumps({"type": "pause"})},
            _Marked(
                "resume",
                {"type": "websocket.receive", "text": json.dumps({"type": "resume"})},
            ),
        ],
    )

    timeline = [
        ("mark", item["name"]) if item["type"] == "mark" else ("frame", json.loads(item["text"]))
        for item in sent
        if item["type"] in {"mark", "websocket.send"}
    ]
    assert timeline == [
        ("mark", "resume"),
        ("frame", {"type": "log", "dropped": 4}),
        ("frame", {"type": "log", "line": "after pause"}),
        ("frame", {"type": "end", "line": None, "reason": "stream_ended"}),
    ]
    assert _closed_with(sent)[0] == 1000


async def test_drops_pending_when_the_stream_ends_are_reported_before_the_end_frame(
    database: _Database, fake_registry: _FakeRegistry, scoped: None
) -> None:
    """A stream that ends with drops outstanding reports the count ahead of the ``end``."""
    fake_registry.stream = _FakeStream(_stream_data({"line": "last"}, seq=1), _Gap(2))
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    app = _build_app(database.session)

    sent = await _drive_socket(
        app,
        _logs_path(database.host_id, CONTAINER_A),
        query=f"ticket={ticket}",
        cookie=database.operator_cookie,
    )

    assert _sent_frames(sent) == [
        {"type": "log", "line": "last"},
        {"type": "log", "dropped": 2},
        {"type": "end", "line": None, "reason": "stream_ended"},
    ]
    assert _closed_with(sent)[0] == 1000


async def test_an_agent_that_goes_away_mid_stream_closes_with_1001(
    database: _Database, fake_registry: _FakeRegistry, scoped: None
) -> None:
    fake_registry.stream = _FakeStream(_offline(database.host_id))
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    app = _build_app(database.session)

    sent = await _drive_socket(
        app,
        _logs_path(database.host_id, CONTAINER_A),
        query=f"ticket={ticket}",
        cookie=database.operator_cookie,
    )

    assert _sent_frames(sent) == []
    assert _closed_with(sent)[0] == 1001

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    assert rows[0].result == "ok"
    assert "reason=agent_offline" in (rows[0].args_summary or "")


async def test_a_frame_with_no_line_is_skipped_and_a_relay_failure_logs_its_class(
    database: _Database,
    fake_registry: _FakeRegistry,
    scoped: None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A host frame carrying no line is dropped, and an unexpected relay failure is logged."""
    fake_registry.stream = _FakeStream(
        _stream_data({"status": "no line in this frame"}, seq=1),
        RuntimeError("stream handle exploded"),
    )
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    app = _build_app(database.session)

    with caplog.at_level(logging.DEBUG, logger="app.api.routes_containers"):
        sent = await _drive_socket(
            app,
            _logs_path(database.host_id, CONTAINER_A),
            query=f"ticket={ticket}",
            cookie=database.operator_cookie,
        )

    assert _sent_frames(sent) == [], "a frame with no line is never relayed as a line"
    assert _closed_with(sent)[0] == 1011

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    skipped = _logged(caplog, "container log stream frame carried no line; skipped")
    assert len(skipped) == 1
    assert getattr(skipped[0], "audit_id", None) == rows[0].id
    assert getattr(skipped[0], "container_id", None) == CONTAINER_A
    failed = _logged(caplog, "container log relay failed")
    assert len(failed) == 1
    assert getattr(failed[0], "audit_id", None) == rows[0].id
    assert getattr(failed[0], "container_id", None) == CONTAINER_A
    assert getattr(failed[0], "error", None) == "RuntimeError"
    assert "stream handle exploded" not in caplog.text


async def test_an_unexpected_socket_failure_is_logged_with_its_identifiers(
    database: _Database,
    fake_registry: _FakeRegistry,
    scoped: None,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failure escaping the relay is logged with the host, the container and the class."""
    fake_registry.stream = _FakeStream()
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    app = _build_app(database.session)

    async def _explode(websocket: Any, log_session: actions.ContainerLogSession) -> Any:
        raise RuntimeError("relay exploded")

    monkeypatch.setattr(routes_containers, "_relay_container_log", _explode)

    with caplog.at_level(logging.WARNING, logger="app.api.routes_containers"):
        sent = await _drive_socket(
            app,
            _logs_path(database.host_id, CONTAINER_A),
            query=f"ticket={ticket}",
            cookie=database.operator_cookie,
        )

    assert _closed_with(sent)[0] == 1011

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    failed = _logged(caplog, "container log socket ended unexpectedly")
    assert len(failed) == 1
    assert getattr(failed[0], "host_id", None) == database.host_id
    assert getattr(failed[0], "container_id", None) == CONTAINER_A
    assert getattr(failed[0], "audit_id", None) == rows[0].id
    assert getattr(failed[0], "error", None) == "RuntimeError"
    assert "relay exploded" not in caplog.text
    assert "reason=backend_error" in (rows[0].args_summary or "")


# ------------------------------------------------------------------------- route contracts


def test_the_router_publishes_the_four_container_routes() -> None:
    """The three HTTP routes and the one socket are registered at the plan's paths."""
    app = FastAPI()
    app.include_router(routes_containers.router, prefix="/api/v1")

    paths = app.openapi()["paths"]
    assert set(paths) == {
        "/api/v1/hosts/{id}/containers",
        "/api/v1/hosts/{id}/containers/{cid}/actions",
        "/api/v1/hosts/{id}/images/pull",
    }
    assert set(paths["/api/v1/hosts/{id}/containers"]) == {"get"}
    assert set(paths["/api/v1/hosts/{id}/containers/{cid}/actions"]) == {"post"}
    assert set(paths["/api/v1/hosts/{id}/images/pull"]) == {"post"}

    sockets = [
        route for route in routes_containers.router.routes if isinstance(route, APIWebSocketRoute)
    ]
    assert [route.path for route in sockets] == ["/hosts/{id}/containers/{cid}/logs"]
