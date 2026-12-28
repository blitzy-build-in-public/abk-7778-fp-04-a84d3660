"""Integration tests for ``app.api.routes_terminals`` against a real PostgreSQL 17 instance.

What is asserted here is the database side of the terminal contract plan 0.7.3 publishes:
that opening a session answers ``201`` with the four documented members and leaves exactly
one ``host_actions`` row opened with ``result='ok'``, ``duration_ms`` NULL and the session
id in its summary; that the two-sessions-per-host ceiling refuses the third with ``409``
and that closing one frees the slot; that a viewer's ``403`` and an unknown host's ``404``
write nothing; and that a socket round trip consumes the creation ticket, puts an
``input`` frame on the fake agent as one ``pty.input`` operation and completes the audit
row with a ``duration_ms`` and the reason ``closed_by_operator``.

The harness follows ``tests/integration/test_routes_deployments.py``: a small FastAPI
application carrying the router under ``/api/v1``, the project's ``AppError`` handler
rendered as the uniform envelope at the error's status code, ``get_session`` overridden
with the test's session, access tokens minted with the real ``create_access_token``
against a stubbed signing key, and a private schema built from ``Base.metadata`` and
dropped afterwards. The agent is a fake registry whose stream records the control
operations the service sends, and ``app.services.actions.session_scope`` is pointed at
the test schema so the deferred audit completion of ``close_terminal`` lands there. The
socket is driven over ASGI directly — ``httpx`` cannot open a WebSocket and
``starlette.testclient.TestClient`` raises a deprecation warning this project's
``filterwarnings = error`` turns into a failure — with a refresh cookie minted against a
real ``sessions`` row of the test schema, so the whole two-hop authorisation runs.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is unset,
so a unit-only run needs no database.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import uuid
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from urllib.parse import quote

import httpx
import pytest
import sqlalchemy as sa
from fastapi import FastAPI, Request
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

import app.settings as settings_module
from app.agent_hub.protocol import OP_PTY_INPUT, Frame
from app.api import deps as deps_module
from app.api import routes_terminals
from app.api.deps import REFRESH_COOKIE_NAME
from app.db.models import Base, Host, HostAction, User
from app.db.models import Session as SessionRow
from app.db.session import get_session
from app.schemas.common import AppError, ErrorCode
from app.security import jwt as jwt_module
from app.security.jwt import create_access_token, format_refresh_cookie
from app.security.passwords import hash_password
from app.security.tickets import reset_tickets
from app.services import actions

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

HOST_NAME = "sim-host-a"

# Assembled at run time so no credential-shaped literal sits in this file; these are
# test secrets, never deployed ones.
SECRET = "integration-terminals" + "-secret" * 8
REFRESH_SECRET = "integration-terminal" + "-secret" * 4

# Text an operator types: it must reach the agent's stream and no audit row.
TYPED_TEXT = "unit keystrokes that must never be stored"


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the terminal route tests need a real PostgreSQL")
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
    """The session's agent-side stream: queued frames, controls sent and end payload."""

    def __init__(self, stream_id: str) -> None:
        self.stream_id = stream_id
        self.op = "pty.open"
        self.queue: asyncio.Queue[Any] = asyncio.Queue()
        self.controls: list[tuple[str, dict[str, Any]]] = []
        self.closes: list[bool] = []
        self.end_payload: dict[str, Any] | None = None
        self.closed = False

    def feed(self, *items: Any) -> None:
        for item in items:
            self.queue.put_nowait(item)

    async def recv(self) -> Frame | None:
        item = await self.queue.get()
        if isinstance(item, BaseException):
            raise item
        return item

    async def send_control(self, op: str, payload: Mapping[str, Any] | None = None) -> None:
        self.controls.append((op, dict(payload or {})))

    async def aclose(self, *, notify_agent: bool = True) -> None:
        self.closes.append(notify_agent)
        self.closed = True


class _FakeRegistry:
    """The agent registry the service checks the channel on and opens a stream through."""

    def __init__(self) -> None:
        self.connected: set[str] = set()
        self.streams: list[_FakeStream] = []
        self.opened: list[tuple[str, Frame]] = []

    def is_connected(self, host_id: str) -> bool:
        return host_id in self.connected

    def open_stream(self, host_id: str, frame: Frame) -> _FakeStream:
        if host_id not in self.connected:
            raise AppError(
                code=ErrorCode.agent_offline,
                message="agent offline",
                status_code=503,
                details={"host_id": host_id},
            )
        self.opened.append((host_id, frame))
        stream = _FakeStream(stream_id=f"stream-{len(self.streams) + 1}")
        self.streams.append(stream)
        return stream

    @property
    def stream(self) -> _FakeStream:
        """The stream the last opened session is reading from."""
        assert self.streams, "no terminal stream was opened"
        return self.streams[-1]


# ---------------------------------------------------------------------------- fixtures


@dataclass
class _Database:
    """The session, the schema's rows and the caller credentials one test works with."""

    session: AsyncSession
    factory: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    host_id: str
    operator_id: int
    viewer_id: int
    cookie: str


@pytest.fixture(autouse=True)
def _process_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind the configuration the access-token helpers read to a stub, never the environment."""
    stub = SimpleNamespace(jwt_secret=SECRET)
    monkeypatch.setattr(settings_module, "get_settings", lambda: stub)
    monkeypatch.setattr(jwt_module, "get_settings", lambda: stub)


@pytest.fixture
async def database() -> AsyncIterator[_Database]:
    """Yield a session in a private schema holding the whole ORM metadata."""
    dsn = _database_url()
    schema_name = f"routes_terminals_test_{uuid.uuid4().hex[:12]}"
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
                session.add_all([host, operator, viewer])
                await session.flush()
                now = datetime.now(UTC)
                refresh = SessionRow(
                    user_id=int(operator.id),
                    refresh_hash=hash_password(REFRESH_SECRET),
                    issued_at=now - timedelta(minutes=5),
                    expires_at=now + timedelta(days=1),
                    revoked_at=None,
                    user_agent="pytest",
                    ip="127.0.0.1",
                )
                session.add(refresh)
                await session.commit()
                yield _Database(
                    session=session,
                    factory=factory,
                    engine=engine,
                    host_id=str(host.id),
                    operator_id=int(operator.id),
                    viewer_id=int(viewer.id),
                    cookie=format_refresh_cookie(int(refresh.id), REFRESH_SECRET),
                )
        finally:
            await engine.dispose()
    finally:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
        await admin_engine.dispose()


@pytest.fixture(autouse=True)
def _actions_state(monkeypatch: pytest.MonkeyPatch, database: _Database) -> Iterator[None]:
    """Point the socket handshake and deferred audit completions at the test schema.

    ``app.api.deps.ticket_dependency`` opens a short session of its own for the socket's
    cookie lookup and ``app.services.actions`` opens one to complete a session's audit row
    when ``close_terminal`` runs, so both module-level ``session_scope`` seams are pointed
    at the throwaway schema; the in-process session table, ticket store and agent registry
    are cleared or replaced for the test.
    """
    actions.reset_actions_state()
    reset_tickets()

    @asynccontextmanager
    async def _scope() -> AsyncIterator[AsyncSession]:
        async with database.factory() as scoped:
            try:
                yield scoped
                await scoped.commit()
            except BaseException:
                await scoped.rollback()
                raise

    monkeypatch.setattr(actions, "session_scope", lambda: _scope())
    monkeypatch.setattr(deps_module, "session_scope", lambda: _scope())
    monkeypatch.setattr(actions, "registry", _FakeRegistry())
    yield
    actions.reset_actions_state()
    reset_tickets()


@pytest.fixture
def fake_registry() -> _FakeRegistry:
    """Return the fake agent registry the autouse fixture installed for this test."""
    registry = actions.registry
    assert isinstance(registry, _FakeRegistry)
    return registry


# --------------------------------------------------------------------------- harness


async def _app_error_response(_request: Request, error: AppError) -> JSONResponse:
    """Render an ``AppError`` as the uniform envelope, headers included, as ``app.main`` does."""
    rendered = error.http_response()
    return JSONResponse(
        status_code=rendered.status_code,
        content=rendered.body,
        headers=rendered.headers,
    )


def _build_app(session: AsyncSession) -> FastAPI:
    """Build a FastAPI app carrying the router, the error handler and the session override."""
    app = FastAPI()
    app.include_router(routes_terminals.router, prefix="/api/v1")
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


def _operator(database: _Database) -> dict[str, str]:
    return _bearer(database.operator_id, "operator")


def _viewer(database: _Database) -> dict[str, str]:
    return _bearer(database.viewer_id, "viewer")


async def _open_session(
    app: FastAPI, database: _Database, *, cols: int = 80, rows: int = 24
) -> httpx.Response:
    """Issue one terminal session creation as the operator."""
    return await _request(
        app,
        "POST",
        f"/api/v1/hosts/{database.host_id}/terminal/sessions",
        payload={"cols": cols, "rows": rows},
        headers=_operator(database),
    )


async def _stored_rows(database: _Database) -> list[HostAction]:
    """Read every ``host_actions`` row through a fresh session, oldest first."""
    async with database.factory() as check:
        result = await check.execute(select(HostAction).order_by(HostAction.id))
        return list(result.scalars())


def _ws_scope(path: str, query: str, cookie: str) -> dict[str, Any]:
    """Return the ASGI websocket scope one socket handshake arrives in."""
    return {
        "type": "websocket",
        "asgi": {"version": "3.0", "spec_version": "2.4"},
        "http_version": "1.1",
        "scheme": "ws",
        "path": path,
        "raw_path": path.encode("ascii"),
        "root_path": "",
        "query_string": query.encode("ascii"),
        "headers": [
            (b"host", b"testserver"),
            (b"connection", b"upgrade"),
            (b"sec-websocket-version", b"13"),
            (b"cookie", f"{REFRESH_COOKIE_NAME}={cookie}".encode()),
        ],
        "client": ("127.0.0.1", 50000),
        "server": ("testserver", 80),
        "subprotocols": [],
        "state": {},
        "extensions": {},
    }


class _Peer:
    """The browser side of one ASGI socket: queued inbound messages and recorded sends."""

    def __init__(self) -> None:
        self.inbox: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.sent: list[dict[str, Any]] = []
        self.delivered = 0
        self._connected = False

    def feed_json(self, payload: Mapping[str, Any]) -> None:
        self.inbox.put_nowait({"type": "websocket.receive", "text": json.dumps(payload)})

    async def receive(self) -> dict[str, Any]:
        if not self._connected:
            self._connected = True
            return {"type": "websocket.connect"}
        message = await self.inbox.get()
        self.delivered += 1
        return message

    async def send(self, message: dict[str, Any]) -> None:
        self.sent.append(message)

    @property
    def close_message(self) -> dict[str, Any] | None:
        closes = [m for m in self.sent if m["type"] == "websocket.close"]
        return closes[-1] if closes else None


def _open_socket(
    app: FastAPI, session_id: str, *, ticket: str, cookie: str
) -> tuple[asyncio.Task[None], _Peer]:
    """Start one terminal socket handshake against ``app`` and return its task and peer."""
    peer = _Peer()
    query = f"ticket={quote(ticket, safe='')}"
    scope = _ws_scope(f"/api/v1/terminals/{session_id}", query, cookie)
    task = asyncio.create_task(app(scope, peer.receive, peer.send))
    return task, peer


async def _settle(seconds: float = 0.05) -> None:
    """Give the relay and its database round trips time to run to their next await."""
    await asyncio.sleep(seconds)


async def _until(predicate: Callable[[], bool], *, turns: int = 200, delay: float = 0.01) -> None:
    """Wait for ``predicate``, yielding real time for the query round trips it waits on."""
    for _ in range(turns):
        if predicate():
            return
        await asyncio.sleep(delay)
    assert predicate(), "condition was not reached in the turns allowed"


# ------------------------------------------------------------------ session creation


async def test_an_operator_opens_a_session_and_one_open_audit_row_is_stored(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    """A ``201`` with the four members, and one ``terminal.session`` row with NULL duration."""
    fake_registry.connected.add(database.host_id)
    app = _build_app(database.session)

    response = await _open_session(app, database)

    assert response.status_code == 201
    body = response.json()
    assert set(body) == {"session_id", "ws_url", "ticket", "expires_at"}
    assert body["ws_url"] == f"/api/v1/terminals/{body['session_id']}"
    assert body["ticket"] != ""
    assert datetime.fromisoformat(body["expires_at"].replace("Z", "+00:00")) > datetime.now(UTC)
    assert fake_registry.opened[0][1].payload == {
        "op": "pty.open",
        "session_id": body["session_id"],
        "cols": 80,
        "rows": 24,
    }

    rows = await _stored_rows(database)
    assert len(rows) == 1
    row = rows[0]
    assert row.action == "terminal.session"
    assert row.result == "ok"
    assert row.duration_ms is None
    assert row.host_id == database.host_id
    assert row.user_id == database.operator_id
    assert f"session_id={body['session_id']}" in (row.args_summary or "")
    assert TYPED_TEXT not in (row.args_summary or "")


async def test_two_sessions_are_allowed_and_a_third_conflicts_until_one_closes(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    fake_registry.connected.add(database.host_id)
    app = _build_app(database.session)

    first = await _open_session(app, database)
    second = await _open_session(app, database)
    assert first.status_code == 201
    assert second.status_code == 201

    third = await _open_session(app, database)

    assert third.status_code == 409
    assert third.json() == {
        "error": {
            "code": "conflict",
            "message": "terminal session limit reached",
            "details": {"max_sessions": actions.PTY_MAX_SESSIONS_PER_HOST},
        }
    }
    rows = await _stored_rows(database)
    assert [row.result for row in rows] == ["ok", "ok", "denied"]
    assert rows[-1].error == "session_limit_reached"
    assert len(fake_registry.streams) == 2

    await actions.close_terminal(first.json()["session_id"], "closed_by_operator")
    replacement = await _open_session(app, database)

    assert replacement.status_code == 201
    assert len(actions.sessions_for_host(database.host_id)) == 2
    rows = await _stored_rows(database)
    first_row = next(
        row
        for row in rows
        if f"session_id={first.json()['session_id']}" in (row.args_summary or "")
    )
    assert first_row.duration_ms is not None
    assert "reason=closed_by_operator" in (first_row.args_summary or "")


async def test_a_viewer_is_forbidden_and_writes_no_row(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    fake_registry.connected.add(database.host_id)
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        f"/api/v1/hosts/{database.host_id}/terminal/sessions",
        payload={"cols": 80, "rows": 24},
        headers=_viewer(database),
    )

    assert response.status_code == 403
    assert response.json()["error"]["code"] == "forbidden"
    assert await _stored_rows(database) == []
    assert fake_registry.opened == []


async def test_opening_a_session_on_an_unknown_host_is_not_found(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    fake_registry.connected.add(database.host_id)
    app = _build_app(database.session)
    unknown = "01ARZ3NDEKTSV4RRFFQ69G5FAV"

    response = await _request(
        app,
        "POST",
        f"/api/v1/hosts/{unknown}/terminal/sessions",
        payload={"cols": 80, "rows": 24},
        headers=_operator(database),
    )

    assert response.status_code == 404
    assert response.json() == {
        "error": {"code": "not_found", "message": "host not found", "details": {"host_id": unknown}}
    }
    assert await _stored_rows(database) == []


# ------------------------------------------------------------------------ socket relay


async def test_a_socket_round_trip_sends_input_and_completes_the_audit_row(
    database: _Database, fake_registry: _FakeRegistry
) -> None:
    """The creation ticket opens the socket, input reaches the agent, close completes the row."""
    fake_registry.connected.add(database.host_id)
    app = _build_app(database.session)
    created = await _open_session(app, database)
    assert created.status_code == 201
    body = created.json()
    stream = fake_registry.stream

    task, peer = _open_socket(
        app, body["session_id"], ticket=body["ticket"], cookie=database.cookie
    )
    try:
        await _until(lambda: len(peer.sent) >= 1)
        peer.feed_json({"type": "input", "data": TYPED_TEXT})
        await _until(lambda: peer.delivered == 1)
        await _settle()
        assert stream.controls == [(OP_PTY_INPUT, {"data": TYPED_TEXT})]

        peer.feed_json({"type": "close"})
        await asyncio.wait_for(task, timeout=10.0)
    finally:
        if not task.done():
            task.cancel()
            with contextlib.suppress(BaseException):
                await task

    assert peer.close_message is not None
    assert peer.close_message["code"] == 1000
    assert stream.closes == [True]
    rows = await _stored_rows(database)
    assert len(rows) == 1
    row = rows[0]
    assert row.action == "terminal.session"
    assert row.result == "ok"
    assert row.duration_ms is not None
    assert row.duration_ms >= 0
    assert "reason=closed_by_operator" in (row.args_summary or "")
    assert f"session_id={body['session_id']}" in (row.args_summary or "")
    assert TYPED_TEXT not in (row.args_summary or "")


async def test_the_terminal_route_and_socket_are_registered_under_the_api_prefix(
    database: _Database,
) -> None:
    app = _build_app(database.session)

    paths = app.openapi()["paths"]
    assert "post" in paths["/api/v1/hosts/{id}/terminal/sessions"]
    sockets = [
        route for route in routes_terminals.router.routes if isinstance(route, APIWebSocketRoute)
    ]
    assert [route.path for route in sockets] == ["/terminals/{session_id}"]
    assert (
        app.url_path_for("terminal_socket", session_id="01BX5ZZKBKACTAV9WEVGEMMVRZ")
        == "/api/v1/terminals/01BX5ZZKBKACTAV9WEVGEMMVRZ"
    )
