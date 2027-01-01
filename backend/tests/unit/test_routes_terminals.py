"""Unit tests for ``app.api.routes_terminals``: the terminal session and its socket.

``POST /api/v1/hosts/{id}/terminal/sessions`` opens an interactive shell and
``WS /api/v1/terminals/{session_id}`` relays it (plan 0.7.3). This suite drives the real
router, the real ``app.api.deps`` authentication, role, rate-limit and ticket
dependencies and the real ``app.services.actions`` session table over ASGI, replacing
only the two stores a request reaches: the PostgreSQL session (a recorded fake) and the
agent registry (a fake whose single stream records the control operations the router
sends and yields the frames a test feeds it).

What the suite pins:

* **The published surface.** OpenAPI lists the session route with the seven documented
  error responses and the ``Retry-After`` header on ``429``, and the socket is
  registered at ``/api/v1/terminals/{session_id}``.
* **Session creation.** An operator's ``POST`` delegates to
  ``app.services.actions.open_terminal``, commits the audit row the service opened and
  answers ``201`` with the four documented members; a viewer is ``403``, a request with
  no bearer token is ``401``, an unknown host is ``404`` and the eleventh call in a
  minute is ``429`` with ``Retry-After``.
* **The two-hop socket authorisation.** A missing cookie or ticket and a spent ticket
  are ``4401``; a ticket minted for another session, a generic ``stream`` ticket whose
  ``session_id`` is ``None``, a viewer ticket and a session owned by another user are
  ``4403``; each refusal accepts the socket and sends exactly one close frame.
* **The relay.** ``input`` becomes one ``pty.input`` operation, ``resize`` one
  ``pty.resize``, PTY output reaches the browser as ``data`` frames carrying their
  ``seq`` (a frame without one takes a local counter), ``pause`` sends ``pty.pause`` to
  the host and holds output until ``resume`` sends ``pty.resume`` and releases it,
  ``close`` closes ``1000`` as ``closed_by_operator``, a ``stream.end``
  payload maps onto ``exit``/``closed`` with the documented code and audit reason, a
  dropped channel is ``host_restarted`` at ``1001``, a stream error is ``agent_error``
  at ``1011``, a malformed text frame or a binary frame is ignored without ending the
  relay, a paste larger than one ``pty.input`` chunk is relayed in ordered bounded
  chunks, an input frame over ``MAX_TERMINAL_INPUT_CHARS`` is rejected while the relay
  continues, an idle or expired session is closed over the socket by the watchdog, and
  ``close_terminal`` is called once with the reason for every session that ran.
* **Log hygiene.** No log record, and nothing sent to the browser, carries the ticket
  value, the operator's keystrokes or the PTY's output; a refused handshake is a debug
  record carrying the socket's path, close code and reason, never an INFO line, and a
  rejected frame is a debug record carrying the session id, the error's ``loc`` and its
  ``frame_type``.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from urllib.parse import quote

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.routing import APIWebSocketRoute
from pydantic import ValidationError
from sqlalchemy import Select

import app.settings as settings_module
from app.agent_hub.protocol import (
    MAX_FRAME_BYTES,
    OP_PTY_INPUT,
    OP_PTY_PAUSE,
    OP_PTY_RESIZE,
    OP_PTY_RESUME,
    Frame,
    FrameType,
    stream_control_frame,
)
from app.api import deps as deps_module
from app.api import routes_terminals
from app.api.deps import REFRESH_COOKIE_NAME, TERMINAL_CREATE_LIMIT
from app.db.models import Host, User
from app.db.session import get_session
from app.schemas.common import AppError, ErrorCode
from app.schemas.terminals import (
    MAX_TERMINAL_INPUT_CHARS,
    TERMINAL_INPUT_CHUNK_CHARS,
    TerminalClientFrame,
    TerminalSessionResponse,
)
from app.security import jwt as jwt_module
from app.security.jwt import create_access_token, format_refresh_cookie
from app.security.passwords import hash_password
from app.security.ratelimit import Limiter
from app.security.tickets import TicketResource, reset_tickets, tickets
from app.services import actions

# The signed-in caller the fake session answers with, and the second account a session
# is opened by when the suite checks the owner comparison.
USER_ID = 7
OTHER_USER_ID = 8
SESSION_ROW_ID = 1

# One canonical 26-character ULID for the host and one for a session id that names no
# live session.
HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
OTHER_SESSION_ID = "01BX5ZZKBKACTAV9WEVGEMMVRZ"

# Assembled at run time so no credential-shaped literal sits in this file; these are
# unit-test secrets, never deployed ones.
REFRESH_SECRET = "unit-terminal" + "-secret" * 4
REFRESH_HASH = hash_password(REFRESH_SECRET)
REFRESH_COOKIE = format_refresh_cookie(SESSION_ROW_ID, REFRESH_SECRET)
SECRET = "unit-terminals" + "-secret" * 8

# The cookie's session row is live a day from now, so the fixture stays live whenever
# the suite runs.
LIVE_EXPIRY = datetime.now(UTC) + timedelta(days=1)

# Text an operator types and text a PTY prints: neither may reach a log record.
TYPED_TEXT = "unit keystrokes that must never be logged"
OUTPUT_TEXT = "unit pty output that must never be logged"

# The ticket value the POST test's stubbed service answers with.
STUB_TICKET = "unit-ticket" + "-value" * 3

# The fake session the app built for the running test answers the socket handshake from.
# ``app.api.deps.ticket_dependency`` opens a short session of its own for the cookie lookup
# (a socket lives until it closes, so no request-scoped session is held for it), and the
# autouse ``_handshake_scope`` fixture yields this one from ``deps.session_scope``.
_handshake_session: _FakeSession | None = None


# ------------------------------------------------------------------------------- fakes


def _row(
    *,
    user_id: int = USER_ID,
    role: str = "operator",
) -> tuple[SimpleNamespace, SimpleNamespace]:
    """Return the ``(session, user)`` row ``_socket_user`` loads, live and active."""
    return (
        SimpleNamespace(
            id=SESSION_ROW_ID,
            revoked_at=None,
            expires_at=LIVE_EXPIRY,
            refresh_hash=REFRESH_HASH,
        ),
        SimpleNamespace(id=user_id, role=role, is_active=True),
    )


class _Result:
    """The result of one fake statement: it answers the accessor its statement is read by."""

    def __init__(self, row: object | None, *, scalar: object | None = None) -> None:
        self._row = row
        self._scalar = scalar

    def first(self) -> object | None:
        return self._row

    def scalar_one_or_none(self) -> object | None:
        return self._scalar


class _FakeSession:
    """The request-scoped session as the auth dependency, the route and audit use it.

    ``get`` answers the user row ``get_current_user`` loads and the host row the route
    looks up; ``execute`` answers the ``(session, user)`` join the socket cookie check
    runs, the host-row claim ``app.services.actions`` takes before every audit write,
    and records every statement, so a test can see the audit completion ``close_terminal``
    issues.
    """

    def __init__(
        self,
        *,
        host: Host | None = None,
        role: str = "operator",
        user_id: int = USER_ID,
    ) -> None:
        self.host = host
        # A real ORM row: ``open_terminal`` hands the actor to the audit writer, which
        # reads ``User.id`` off an instance of the mapped class and not off a stand-in.
        self.user = User(
            id=user_id,
            email="operator@fleetview.local",
            role=role,
            password_hash="stub",
            is_active=True,
        )
        self.row = _row(user_id=user_id, role=role)
        # The host id the claim ``SELECT ... FOR UPDATE`` finds; ``None`` is a host whose
        # delete committed first, which ``app.services.actions`` refuses ``404``.
        self.claimed_host_id: str | None = HOST_ID
        self.added: list[Any] = []
        self.executed: list[object] = []
        self.commits = 0

    async def get(self, entity: object, ident: object) -> object:
        if entity is Host:
            return self.host
        return self.user

    async def execute(self, statement: object) -> _Result:
        self.executed.append(statement)
        if isinstance(statement, Select) and statement.column_descriptions[0]["expr"] is Host.id:
            # ``app.services.actions._claim_host_for_audit``: the host row is still there
            # to lock, so the claim answers its id as PostgreSQL would.
            return _Result(None, scalar=self.claimed_host_id)
        return _Result(self.row)

    def add(self, row: Any) -> None:
        row.id = len(self.added) + 1
        self.added.append(row)

    async def flush(self) -> None:
        return None

    async def commit(self) -> None:
        self.commits += 1


class _FakeStream:
    """The session's agent-side stream: queued frames, controls sent and end payload."""

    def __init__(self) -> None:
        self.stream_id = "stream-1"
        self.op = "pty.open"
        self.queue: asyncio.Queue[Any] = asyncio.Queue()
        self.controls: list[tuple[str, dict[str, Any]]] = []
        self.closes: list[bool] = []
        self.end_payload: dict[str, Any] | None = None
        self.closed = False

    def feed(self, *items: Any) -> None:
        """Queue frames (or exceptions) for the next ``recv`` calls."""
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
    """The agent registry as ``app.services.actions`` reaches it."""

    def __init__(self) -> None:
        self.stream = _FakeStream()
        self.connected: set[str] = set()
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
        return self.stream


def _data_frame(data: object, *, seq: int | None = 1) -> Frame:
    """Return one ``stream.data`` frame carrying ``data`` as its payload's ``data``."""
    return Frame(
        type=FrameType.STREAM_DATA,
        stream_id="stream-1",
        seq=seq,
        payload={"data": data},
    )


def _offline() -> AppError:
    """The failure ``recv`` raises when the host's control channel dropped."""
    return AppError(
        code=ErrorCode.agent_offline,
        message="agent offline",
        status_code=503,
        details={"host_id": HOST_ID},
    )


def _stream_failed() -> AppError:
    """The failure ``recv`` raises when the agent sent ``stream.error``."""
    return AppError(
        code=ErrorCode.agent_error,
        message="stream failed",
        status_code=502,
        details={"host_id": HOST_ID},
    )


# --------------------------------------------------------------------------- fixtures


@pytest.fixture(autouse=True)
def _process_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind the configuration the access-token helpers read to a stub, never the environment."""
    stub = SimpleNamespace(jwt_secret=SECRET)
    monkeypatch.setattr(settings_module, "get_settings", lambda: stub)
    monkeypatch.setattr(jwt_module, "get_settings", lambda: stub)


@pytest.fixture(autouse=True)
def _clean_module_state(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Give every test an empty session table, ticket store and rate-limit bucket."""
    actions.reset_actions_state()
    reset_tickets()
    monkeypatch.setattr(deps_module, "limiter", Limiter())
    yield
    actions.reset_actions_state()
    reset_tickets()


@pytest.fixture(autouse=True)
def _handshake_scope(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Replace ``app.api.deps.session_scope`` with a scope over the test's fake session.

    ``app.api.deps.ticket_dependency`` opens its own session for the handshake's cookie
    lookup and releases it as soon as the lookup returns, because a dashboard socket
    lives until it closes (plan 0.4.5). The seam it reads is therefore the module-level
    ``session_scope`` and no longer the request-scoped ``get_session`` dependency, so
    this fixture yields the session ``_build_app`` recorded. The fake scope commits
    nothing, so the session's own records stay exactly what the routes and the dependency
    put there.
    """
    global _handshake_session

    @asynccontextmanager
    async def scope() -> AsyncIterator[_FakeSession]:
        assert _handshake_session is not None, "_build_app was not called for this test"
        yield _handshake_session

    monkeypatch.setattr(deps_module, "session_scope", scope)
    yield
    _handshake_session = None


@pytest.fixture
def fake_registry(monkeypatch: pytest.MonkeyPatch) -> _FakeRegistry:
    """Install a fake agent registry in place of the process-wide one."""
    fake = _FakeRegistry()
    monkeypatch.setattr(actions, "registry", fake)
    return fake


@pytest.fixture
def completion_session(monkeypatch: pytest.MonkeyPatch) -> _FakeSession:
    """Point the deferred audit completion at a recording session of its own."""
    session = _FakeSession()

    @asynccontextmanager
    async def _scope() -> AsyncIterator[_FakeSession]:
        yield session

    monkeypatch.setattr(actions, "session_scope", lambda: _scope())
    return session


@pytest.fixture
def closed_sessions(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    """Record every ``close_terminal`` call while still running the real close."""
    calls: list[tuple[str, str]] = []
    original = actions.close_terminal

    async def _record(session_id: str, reason: str = "client_closed", **kwargs: Any) -> None:
        calls.append((session_id, reason))
        await original(session_id, reason, **kwargs)

    monkeypatch.setattr(actions, "close_terminal", _record)
    return calls


# ---------------------------------------------------------------------------- harness


async def _app_error_response(_request: Request, error: AppError) -> JSONResponse:
    """Render an ``AppError`` as the uniform envelope, headers included, as ``app.main`` does."""
    rendered = error.http_response()
    return JSONResponse(
        status_code=rendered.status_code,
        content=rendered.body,
        headers=rendered.headers,
    )


def _build_app(session: _FakeSession) -> FastAPI:
    """Build a FastAPI app carrying the router, the error handler and the session override.

    The session is recorded for the autouse ``_handshake_scope`` fixture to yield from
    ``app.api.deps.session_scope``: ``ticket_dependency`` opens its own short session for
    the cookie lookup, so that module-level seam and not the request-scoped dependency is
    what answers the handshake.
    """
    global _handshake_session
    _handshake_session = session
    app = FastAPI()
    app.include_router(routes_terminals.router, prefix="/api/v1")
    app.add_exception_handler(AppError, _app_error_response)
    app.dependency_overrides[get_session] = lambda: session
    return app


def _bearer(user_id: int = USER_ID, role: str = "operator") -> dict[str, str]:
    """Return the ``Authorization`` header carrying a live access token for ``role``."""
    token, _expires_in = create_access_token(user_id=user_id, role=role)
    return {"Authorization": f"Bearer {token}"}


async def _post_session(
    app: FastAPI,
    host_id: str = HOST_ID,
    *,
    payload: dict[str, object] | None = None,
    headers: dict[str, str] | None = None,
) -> httpx.Response:
    """Issue one ``POST /api/v1/hosts/{id}/terminal/sessions`` over ASGI."""
    body = {"cols": 80, "rows": 24} if payload is None else payload
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        return await client.post(
            f"/api/v1/hosts/{host_id}/terminal/sessions", json=body, headers=headers
        )


def _ws_scope(path: str, query: str, cookie: str | None) -> dict[str, Any]:
    """Return the ASGI websocket scope one socket handshake arrives in."""
    headers = [
        (b"host", b"testserver"),
        (b"connection", b"upgrade"),
        (b"sec-websocket-version", b"13"),
    ]
    if cookie is not None:
        headers.append((b"cookie", f"{REFRESH_COOKIE_NAME}={cookie}".encode()))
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


class _Peer:
    """The browser side of one ASGI socket: queued inbound messages and recorded sends."""

    def __init__(self) -> None:
        self.inbox: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.sent: list[dict[str, Any]] = []
        self.delivered = 0
        self._connected = False

    def feed(self, text: str) -> None:
        """Queue one raw text frame for the application to receive."""
        self.inbox.put_nowait({"type": "websocket.receive", "text": text})

    def feed_bytes(self, payload: bytes) -> None:
        """Queue one raw binary frame for the application to receive."""
        self.inbox.put_nowait({"type": "websocket.receive", "bytes": payload})

    def feed_json(self, payload: Mapping[str, Any]) -> None:
        """Queue one browser frame as the JSON text the socket carries."""
        self.feed(json.dumps(payload))

    def disconnect(self) -> None:
        """Queue a peer disconnect, as a browser closing its tab sends."""
        self.inbox.put_nowait({"type": "websocket.disconnect", "code": 1000})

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
    def frames(self) -> list[dict[str, Any]]:
        """Every JSON frame the application sent, in order."""
        return [json.loads(m["text"]) for m in self.sent if m["type"] == "websocket.send"]

    @property
    def close_message(self) -> dict[str, Any] | None:
        """The last close message the application sent, if any."""
        closes = [m for m in self.sent if m["type"] == "websocket.close"]
        return closes[-1] if closes else None


async def _settle(turns: int = 8, *, delay: float = 0.002) -> None:
    """Let the relay tasks advance, giving real time for the off-loop password check.

    The socket handshake awaits the browser's password check on a worker thread, so
    yielding bare loop turns never lets it finish; each turn sleeps a short, real
    interval instead and the loop settles as soon as its condition holds.
    """
    for _ in range(turns):
        await asyncio.sleep(delay)


async def _until(
    predicate: Callable[[], bool],
    *,
    turns: int = 500,
    delay: float = 0.002,
) -> None:
    """Yield real time until ``predicate`` holds, failing loudly if it never does."""
    for _ in range(turns):
        if predicate():
            return
        await asyncio.sleep(delay)
    assert predicate(), "condition was not reached in the turns allowed"


def _open_socket(
    app: FastAPI,
    session_id: str,
    *,
    ticket: str | None,
    cookie: str | None = REFRESH_COOKIE,
) -> tuple[asyncio.Task[None], _Peer]:
    """Start one terminal socket handshake against ``app`` and return its task and peer."""
    peer = _Peer()
    query = "" if ticket is None else f"ticket={quote(ticket, safe='')}"
    scope = _ws_scope(f"/api/v1/terminals/{session_id}", query, cookie)
    task = asyncio.create_task(app(scope, peer.receive, peer.send))
    return task, peer


def _refusal(peer: _Peer) -> dict[str, Any]:
    """Return the close frame of a refused handshake, asserting the whole sequence."""
    assert [message["type"] for message in peer.sent] == ["websocket.accept", "websocket.close"]
    return peer.sent[-1]


async def _start_session(
    fake_registry: _FakeRegistry,
    session: _FakeSession,
    *,
    user_id: int = USER_ID,
    role: str = "operator",
) -> TerminalSessionResponse:
    """Open one real shell session through ``app.services.actions.open_terminal``."""
    fake_registry.connected.add(HOST_ID)
    actor = User(id=user_id, email="operator@fleetview.local", role=role, password_hash="stub")
    host = Host(id=HOST_ID, name="web-1")
    return await actions.open_terminal(session, host, actor, 80, 24)


# ------------------------------------------------------------------- published surface


def test_the_module_exports_only_its_router() -> None:
    assert routes_terminals.__all__ == ["router"]


def test_openapi_lists_the_session_route_and_the_socket_is_registered() -> None:
    app = _build_app(_FakeSession(host=Host(id=HOST_ID, name="web-1")))

    operation = app.openapi()["paths"]["/api/v1/hosts/{id}/terminal/sessions"]["post"]
    assert operation["summary"] == "Open an interactive shell on a host"
    documented = set(operation["responses"])
    assert {"201", "401", "403", "404", "409", "422", "429", "503"} <= documented
    retry_header = operation["responses"]["429"]["headers"]["Retry-After"]
    assert retry_header["schema"] == {"type": "integer"}

    sockets = [
        route for route in routes_terminals.router.routes if isinstance(route, APIWebSocketRoute)
    ]
    assert [route.path for route in sockets] == ["/terminals/{session_id}"]
    assert (
        app.url_path_for("terminal_socket", session_id=OTHER_SESSION_ID)
        == f"/api/v1/terminals/{OTHER_SESSION_ID}"
    )


# ------------------------------------------------------------------ session creation


async def test_an_operator_opens_a_session_and_the_route_commits_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = _FakeSession(host=Host(id=HOST_ID, name="web-1"))
    captured: list[dict[str, Any]] = []
    opened = TerminalSessionResponse(
        session_id=OTHER_SESSION_ID,
        ws_url=f"/api/v1/terminals/{OTHER_SESSION_ID}",
        ticket=STUB_TICKET,
        expires_at=datetime.now(UTC) + timedelta(hours=8),
    )

    async def _open(
        db_session: Any, host: Host, *, actor: User, cols: int, rows: int
    ) -> TerminalSessionResponse:
        captured.append(
            {
                "host_id": host.id,
                "actor_id": actor.id,
                "role": actor.role,
                "cols": cols,
                "rows": rows,
                # The host lookup's read-only transaction is already committed, so no
                # pooled connection is held across the agent handshake that follows.
                "commits": session.commits,
            }
        )
        return opened

    monkeypatch.setattr(actions, "open_terminal", _open)
    app = _build_app(session)

    response = await _post_session(app, HOST_ID, headers=_bearer())

    assert response.status_code == 201
    body = response.json()
    assert set(body) == {"session_id", "ws_url", "ticket", "expires_at"}
    assert body["session_id"] == OTHER_SESSION_ID
    assert body["ws_url"] == f"/api/v1/terminals/{OTHER_SESSION_ID}"
    assert body["ticket"] == STUB_TICKET
    assert datetime.fromisoformat(body["expires_at"].replace("Z", "+00:00")) == opened.expires_at
    assert captured == [
        {
            "host_id": HOST_ID,
            "actor_id": USER_ID,
            "role": "operator",
            "cols": 80,
            "rows": 24,
            "commits": 1,
        }
    ]
    assert session.commits == 2, (
        "the route commits the host lookup's read-only transaction before the service runs, "
        "then the audit row the service opened"
    )


async def test_a_viewer_is_forbidden_from_opening_a_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    called: list[bool] = []

    async def _open(*args: Any, **kwargs: Any) -> TerminalSessionResponse:
        called.append(True)
        raise AssertionError("open_terminal must not be called for a viewer")

    monkeypatch.setattr(actions, "open_terminal", _open)
    session = _FakeSession(host=Host(id=HOST_ID, name="web-1"), role="viewer")
    app = _build_app(session)

    response = await _post_session(app, HOST_ID, headers=_bearer(role="viewer"))

    assert response.status_code == 403
    assert response.json() == {
        "error": {
            "code": "forbidden",
            "message": "this action requires the operator role",
            "details": {},
        }
    }
    assert called == []
    assert session.commits == 0


async def test_a_session_creation_without_a_bearer_token_is_unauthorized() -> None:
    app = _build_app(_FakeSession(host=Host(id=HOST_ID, name="web-1")))

    response = await _post_session(app, HOST_ID)

    assert response.status_code == 401
    assert response.json() == {
        "error": {
            "code": "unauthorized",
            "message": "a bearer access token is required",
            "details": {},
        }
    }


async def test_opening_a_session_on_an_unknown_host_is_not_found(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    called: list[bool] = []

    async def _open(*args: Any, **kwargs: Any) -> TerminalSessionResponse:
        called.append(True)
        raise AssertionError("open_terminal must not be called for an unknown host")

    monkeypatch.setattr(actions, "open_terminal", _open)
    app = _build_app(_FakeSession(host=None))

    response = await _post_session(app, HOST_ID, headers=_bearer())

    assert response.status_code == 404
    assert response.json() == {
        "error": {"code": "not_found", "message": "host not found", "details": {"host_id": HOST_ID}}
    }
    assert called == []


async def test_the_eleventh_session_creation_in_a_minute_carries_retry_after(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _open(
        session: Any, host: Host, *, actor: User, cols: int, rows: int
    ) -> TerminalSessionResponse:
        return TerminalSessionResponse(
            session_id=OTHER_SESSION_ID,
            ws_url=f"/api/v1/terminals/{OTHER_SESSION_ID}",
            ticket=STUB_TICKET,
            expires_at=datetime.now(UTC) + timedelta(hours=8),
        )

    monkeypatch.setattr(actions, "open_terminal", _open)
    app = _build_app(_FakeSession(host=Host(id=HOST_ID, name="web-1")))
    headers = _bearer()

    for _ in range(TERMINAL_CREATE_LIMIT[0]):
        allowed = await _post_session(app, HOST_ID, headers=headers)
        assert allowed.status_code == 201

    refused = await _post_session(app, HOST_ID, headers=headers)

    assert refused.status_code == 429
    assert refused.json()["error"]["code"] == "rate_limited"
    retry_after = refused.headers["Retry-After"]
    window = int(TERMINAL_CREATE_LIMIT[1].total_seconds())
    assert retry_after.isdigit()
    assert 1 <= int(retry_after) <= window


# ------------------------------------------------------------------- socket refusals


@pytest.mark.parametrize(
    ("cookie", "send_ticket"),
    [
        pytest.param(None, True, id="missing-cookie"),
        pytest.param(REFRESH_COOKIE, False, id="missing-ticket"),
    ],
)
async def test_a_socket_without_a_cookie_or_ticket_is_refused_with_4401(
    cookie: str | None,
    send_ticket: bool,
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    session = _FakeSession()
    app = _build_app(session)
    live = await _start_session(fake_registry, session)

    task, peer = _open_socket(
        app,
        live.session_id,
        ticket=live.ticket if send_ticket else None,
        cookie=cookie,
    )
    await task

    close = _refusal(peer)
    assert close["code"] == 4401
    assert closed_sessions == []
    assert live.ticket not in json.dumps(peer.sent)


async def test_a_spent_ticket_is_refused_with_4401(
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    session = _FakeSession()
    app = _build_app(session)
    live = await _start_session(fake_registry, session)

    first_task, first_peer = _open_socket(app, live.session_id, ticket=live.ticket)
    await _until(lambda: len(first_peer.sent) >= 1)
    first_peer.feed_json({"type": "close"})
    await first_task
    assert first_peer.close_message is not None
    assert first_peer.close_message["code"] == 1000
    assert closed_sessions == [(live.session_id, "closed_by_operator")]

    replay_task, replay_peer = _open_socket(app, live.session_id, ticket=live.ticket)
    await replay_task

    close = _refusal(replay_peer)
    assert close["code"] == 4401
    assert close["reason"] == "invalid or expired ticket"
    assert live.ticket not in json.dumps(replay_peer.sent)
    assert len(closed_sessions) == 1, "a refused replay must not close the session again"


@pytest.mark.parametrize(
    "bound_to",
    [pytest.param(OTHER_SESSION_ID, id="another-session"), pytest.param(None, id="generic-stream")],
)
async def test_a_ticket_bound_to_another_session_is_refused_with_4403(
    bound_to: str | None,
    caplog: pytest.LogCaptureFixture,
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    session = _FakeSession()
    app = _build_app(session)
    live = await _start_session(fake_registry, session)
    stray = await tickets.mint(USER_ID, TicketResource.stream, role="operator", session_id=bound_to)

    with caplog.at_level(logging.DEBUG):
        task, peer = _open_socket(app, live.session_id, ticket=stray.value)
        await task

    close = _refusal(peer)
    assert close["code"] == 4403
    assert close["reason"] == "ticket is not bound to this session"
    assert stray.value not in json.dumps(peer.sent)
    assert stray.value not in caplog.text
    refused = [
        record for record in caplog.records if record.getMessage() == "terminal socket refused"
    ]
    assert refused, "the refusal is logged as its own record"
    # A refused handshake is caller-driven and nothing rate-limits socket connects, so
    # the record is written at debug: an INFO record per refusal would let an
    # unauthenticated client drive unbounded log volume.
    assert all(record.levelno == logging.DEBUG for record in refused)
    assert getattr(refused[0], "path", None) == f"/api/v1/terminals/{live.session_id}"
    assert getattr(refused[0], "close_code", None) == 4403
    assert getattr(refused[0], "reason", None) == "ticket is not bound to this session"
    assert stray.value not in str(refused[0].__dict__)
    assert closed_sessions == []
    assert actions.session(live.session_id).session_id == live.session_id


async def test_a_viewer_ticket_is_refused_with_4403(
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    session = _FakeSession(role="viewer")
    app = _build_app(session)
    live = await _start_session(fake_registry, session)
    viewer_ticket = await tickets.mint(
        USER_ID, TicketResource.stream, role="viewer", session_id=live.session_id
    )

    task, peer = _open_socket(app, live.session_id, ticket=viewer_ticket.value)
    await task

    close = _refusal(peer)
    assert close["code"] == 4403
    assert close["reason"] == "this surface requires a higher role"
    assert closed_sessions == []


async def test_a_session_owned_by_another_user_is_refused_with_4403(
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    session = _FakeSession()
    app = _build_app(session)
    live = await _start_session(fake_registry, session, user_id=OTHER_USER_ID)
    # A valid ticket of the caller's own, bound to that session: the store accepts it, and
    # the session's owner comparison is what refuses the join.
    own_ticket = await tickets.mint(
        USER_ID, TicketResource.stream, role="operator", session_id=live.session_id
    )

    task, peer = _open_socket(app, live.session_id, ticket=own_ticket.value)
    await task

    close = _refusal(peer)
    assert close["code"] == 4403
    assert close["reason"] == "this terminal session belongs to another user"
    assert closed_sessions == []
    # The owner's session is untouched by the attempt.
    assert actions.session(live.session_id).user_id == OTHER_USER_ID


async def test_an_unknown_session_answers_closed_session_expired_and_4408(
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    app = _build_app(_FakeSession())
    ticket = await tickets.mint(
        USER_ID, TicketResource.stream, role="operator", session_id=OTHER_SESSION_ID
    )

    task, peer = _open_socket(app, OTHER_SESSION_ID, ticket=ticket.value)
    await task

    assert peer.sent[0]["type"] == "websocket.accept"
    assert peer.frames == [{"type": "closed", "reason": "session_expired"}]
    assert peer.close_message is not None
    assert peer.close_message["code"] == 4408
    assert closed_sessions == []


@pytest.mark.parametrize(
    ("reason", "code"),
    [
        pytest.param("session_expired", 4408, id="hard-maximum-reached"),
        pytest.param("idle_timeout", 1000, id="idle-timeout-reached"),
    ],
)
async def test_a_session_already_idle_at_connect_closes_before_the_relay_starts(
    reason: str,
    code: int,
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    session = _FakeSession()
    app = _build_app(session)
    live = await _start_session(fake_registry, session)
    term = actions.session(live.session_id)
    now = datetime.now(UTC)
    if reason == "session_expired":
        term.expires_at = now - timedelta(seconds=1)
    else:
        term.last_activity_at = now - timedelta(seconds=actions.PTY_IDLE_TIMEOUT_SECONDS + 1)

    task, peer = _open_socket(app, live.session_id, ticket=live.ticket)
    await task

    assert peer.frames == [{"type": "closed", "reason": reason}]
    assert peer.close_message is not None
    assert peer.close_message["code"] == code
    assert closed_sessions == [(live.session_id, reason)]
    assert fake_registry.stream.closes == [True]


# -------------------------------------------------------------------------- relay


@pytest.mark.parametrize(
    ("frame", "expected"),
    [
        pytest.param(
            {"type": "input", "data": TYPED_TEXT},
            (OP_PTY_INPUT, {"data": TYPED_TEXT}),
            id="input",
        ),
        pytest.param(
            {"type": "resize", "cols": 120, "rows": 40},
            (OP_PTY_RESIZE, {"cols": 120, "rows": 40}),
            id="resize",
        ),
    ],
)
async def test_a_browser_frame_becomes_one_stream_control_operation(
    frame: dict[str, Any],
    expected: tuple[str, dict[str, Any]],
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    session = _FakeSession()
    app = _build_app(session)
    live = await _start_session(fake_registry, session)
    stream = fake_registry.stream

    task, peer = _open_socket(app, live.session_id, ticket=live.ticket)
    await _until(lambda: len(peer.sent) >= 1)
    peer.feed_json(frame)
    peer.feed_json({"type": "close"})
    await task

    assert stream.controls == [expected]
    assert peer.frames == []
    assert peer.close_message is not None
    assert peer.close_message["code"] == 1000
    assert closed_sessions == [(live.session_id, "closed_by_operator")]
    assert stream.closes == [True]


async def test_agent_output_reaches_the_browser_with_its_sequence_number(
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    session = _FakeSession()
    app = _build_app(session)
    live = await _start_session(fake_registry, session)
    stream = fake_registry.stream
    stream.feed(
        _data_frame(OUTPUT_TEXT, seq=4),
        _data_frame(123, seq=9),
        _data_frame(OUTPUT_TEXT + " again", seq=None),
    )

    task, peer = _open_socket(app, live.session_id, ticket=live.ticket)
    await _until(lambda: len(peer.frames) == 2)
    peer.feed_json({"type": "close"})
    await task

    assert peer.frames == [
        {"type": "data", "seq": 4, "data": OUTPUT_TEXT},
        {"type": "data", "seq": 5, "data": OUTPUT_TEXT + " again"},
    ]
    assert closed_sessions == [(live.session_id, "closed_by_operator")]


async def test_pause_holds_output_until_resume(
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    session = _FakeSession()
    app = _build_app(session)
    live = await _start_session(fake_registry, session)
    stream = fake_registry.stream

    task, peer = _open_socket(app, live.session_id, ticket=live.ticket)
    await _until(lambda: len(peer.sent) >= 1)
    peer.feed_json({"type": "pause"})
    await _until(lambda: peer.delivered == 1)
    await _settle()

    stream.feed(_data_frame(OUTPUT_TEXT, seq=1))
    await _settle(30)
    assert peer.frames == [], "a paused browser receives nothing while the relay holds output"

    peer.feed_json({"type": "resume"})
    await _until(lambda: len(peer.frames) == 1)
    assert peer.frames == [{"type": "data", "seq": 1, "data": OUTPUT_TEXT}]
    assert stream.controls == [(OP_PTY_PAUSE, {}), (OP_PTY_RESUME, {})]

    peer.feed_json({"type": "close"})
    await task
    assert closed_sessions == [(live.session_id, "closed_by_operator")]


@pytest.mark.parametrize(
    "frame",
    [pytest.param({"type": "pause"}, id="pause"), pytest.param({"type": "resume"}, id="resume")],
)
async def test_a_flow_control_frame_on_a_gone_channel_ends_the_session_as_host_restarted(
    frame: dict[str, Any],
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    """A ``pty.pause`` or ``pty.resume`` that cannot reach the stream ends the relay.

    Both travel like the input and resize control frames do, so a closed stream or a
    dropped connection is reported to the browser as ``host_restarted`` at ``1001``.
    """
    session = _FakeSession()
    app = _build_app(session)
    live = await _start_session(fake_registry, session)
    stream = fake_registry.stream

    async def _gone(op: str, payload: Mapping[str, Any] | None = None) -> None:
        raise _offline()

    stream.send_control = _gone  # type: ignore[method-assign]

    task, peer = _open_socket(app, live.session_id, ticket=live.ticket)
    await _until(lambda: len(peer.sent) >= 1)
    peer.feed_json(frame)
    await task

    assert peer.frames == [{"type": "closed", "reason": "host_restarted"}]
    assert peer.close_message is not None
    assert peer.close_message["code"] == 1001
    assert closed_sessions == [(live.session_id, "host_restarted")]


async def test_a_closing_browser_tab_ends_the_session_as_client_closed(
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    session = _FakeSession()
    app = _build_app(session)
    live = await _start_session(fake_registry, session)

    task, peer = _open_socket(app, live.session_id, ticket=live.ticket)
    await _until(lambda: len(peer.sent) >= 1)
    peer.disconnect()
    await task

    assert peer.frames == []
    assert peer.close_message is not None
    assert peer.close_message["code"] == 1000
    assert closed_sessions == [(live.session_id, "client_closed")]
    assert len(completion_session.executed) == 1, "the audit row is completed once"


@pytest.mark.parametrize(
    ("payload", "expected_frame", "expected_code", "expected_reason"),
    [
        pytest.param(
            {"reason": "shell_exit", "exit_code": 7},
            {"type": "exit", "exit_code": 7},
            1000,
            "shell_exit",
            id="shell-exit",
        ),
        pytest.param(
            {"reason": "shell_exit"},
            {"type": "exit", "exit_code": -1},
            1000,
            "shell_exit",
            id="shell-exit-without-a-code",
        ),
        pytest.param(
            {"exit_code": 3},
            {"type": "exit", "exit_code": 3},
            1000,
            "shell_exit",
            id="exit-code-without-a-reason",
        ),
        pytest.param(
            {"reason": "peer_close"},
            {"type": "closed", "reason": "closed_by_operator"},
            1000,
            "closed_by_operator",
            id="peer-close",
        ),
        pytest.param(
            {"reason": "idle_timeout"},
            {"type": "closed", "reason": "idle_timeout"},
            1000,
            "idle_timeout",
            id="idle-timeout",
        ),
        pytest.param(
            {"reason": "canceled"},
            {"type": "closed", "reason": "agent_restarted"},
            1001,
            "agent_restarted",
            id="canceled",
        ),
        pytest.param(
            {"reason": "peer_silent"},
            {"type": "closed", "reason": "peer_silent"},
            1000,
            "peer_silent",
            id="peer-silent",
        ),
        pytest.param(
            {"reason": "r" * 80},
            {"type": "closed", "reason": "r" * 64},
            1000,
            "r" * 64,
            id="verbatim-clipped",
        ),
        pytest.param(
            None,
            {"type": "closed", "reason": "agent_restarted"},
            1001,
            "agent_restarted",
            id="no-payload",
        ),
        pytest.param(
            {},
            {"type": "closed", "reason": "agent_restarted"},
            1001,
            "agent_restarted",
            id="empty-payload",
        ),
        pytest.param(
            {"exit_code": "seven"},
            {"type": "closed", "reason": "agent_restarted"},
            1001,
            "agent_restarted",
            id="non-integer-exit-code",
        ),
    ],
)
async def test_an_agent_stream_end_maps_to_the_documented_outcome(
    payload: dict[str, Any] | None,
    expected_frame: dict[str, Any],
    expected_code: int,
    expected_reason: str,
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    session = _FakeSession()
    app = _build_app(session)
    live = await _start_session(fake_registry, session)
    stream = fake_registry.stream
    stream.end_payload = payload
    stream.feed(None)

    task, peer = _open_socket(app, live.session_id, ticket=live.ticket)
    await task

    assert peer.frames == [expected_frame]
    assert peer.close_message is not None
    assert peer.close_message["code"] == expected_code
    assert closed_sessions == [(live.session_id, expected_reason)]


@pytest.mark.parametrize(
    ("failure", "expected_frame", "expected_code", "expected_reason"),
    [
        pytest.param(
            _offline,
            {"type": "closed", "reason": "host_restarted"},
            1001,
            "host_restarted",
            id="channel-dropped",
        ),
        pytest.param(
            _stream_failed,
            {"type": "closed", "reason": "agent_error"},
            1011,
            "agent_error",
            id="agent-stream-error",
        ),
    ],
)
async def test_a_broken_agent_stream_closes_the_browser_socket(
    failure: Callable[[], AppError],
    expected_frame: dict[str, Any],
    expected_code: int,
    expected_reason: str,
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    session = _FakeSession()
    app = _build_app(session)
    live = await _start_session(fake_registry, session)
    fake_registry.stream.feed(failure())

    task, peer = _open_socket(app, live.session_id, ticket=live.ticket)
    await task

    assert peer.frames == [expected_frame]
    assert peer.close_message is not None
    assert peer.close_message["code"] == expected_code
    assert closed_sessions == [(live.session_id, expected_reason)]


async def test_a_control_frame_on_a_gone_channel_ends_the_session_as_host_restarted(
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    session = _FakeSession()
    app = _build_app(session)
    live = await _start_session(fake_registry, session)
    stream = fake_registry.stream

    async def _gone(op: str, payload: Mapping[str, Any] | None = None) -> None:
        raise _offline()

    stream.send_control = _gone  # type: ignore[method-assign]

    task, peer = _open_socket(app, live.session_id, ticket=live.ticket)
    await _until(lambda: len(peer.sent) >= 1)
    peer.feed_json({"type": "input", "data": TYPED_TEXT})
    await task

    assert peer.frames == [{"type": "closed", "reason": "host_restarted"}]
    assert peer.close_message is not None
    assert peer.close_message["code"] == 1001
    assert closed_sessions == [(live.session_id, "host_restarted")]


@pytest.mark.parametrize(
    ("reason", "code"),
    [
        pytest.param("idle_timeout", 1000, id="idle-timeout"),
        pytest.param("session_expired", 4408, id="hard-maximum-reached"),
    ],
)
async def test_the_watchdog_closes_an_idle_or_expired_session_over_the_socket(
    reason: str,
    code: int,
    monkeypatch: pytest.MonkeyPatch,
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    monkeypatch.setattr(routes_terminals, "_WATCHDOG_INTERVAL_SECONDS", 0.01)
    session = _FakeSession()
    app = _build_app(session)
    live = await _start_session(fake_registry, session)

    task, peer = _open_socket(app, live.session_id, ticket=live.ticket)
    await _until(lambda: len(peer.sent) >= 1)
    term = actions.session(live.session_id)
    now = datetime.now(UTC)
    if reason == "session_expired":
        term.expires_at = now - timedelta(seconds=1)
    else:
        term.last_activity_at = now - timedelta(seconds=actions.PTY_IDLE_TIMEOUT_SECONDS + 1)

    await asyncio.wait_for(task, timeout=5.0)

    assert peer.frames == [{"type": "closed", "reason": reason}]
    assert peer.close_message is not None
    assert peer.close_message["code"] == code
    assert closed_sessions == [(live.session_id, reason)]


# A paste larger than one ``pty.input`` chunk, and one whose every character JSON-escapes
# to six bytes — the worst case the chunk size exists to keep under the channel bound.
LONG_PASTE = "".join(
    chr(ord("a") + index % 26) for index in range(TERMINAL_INPUT_CHUNK_CHARS * 2 + 5)
)
ESCAPED_PASTE = "\x01" * (TERMINAL_INPUT_CHUNK_CHARS * 2)


@pytest.mark.parametrize(
    ("pasted", "expected_lengths"),
    [
        pytest.param(
            LONG_PASTE,
            [TERMINAL_INPUT_CHUNK_CHARS, TERMINAL_INPUT_CHUNK_CHARS, 5],
            id="letters",
        ),
        pytest.param(
            ESCAPED_PASTE,
            [TERMINAL_INPUT_CHUNK_CHARS, TERMINAL_INPUT_CHUNK_CHARS],
            id="control-characters",
        ),
    ],
)
async def test_a_large_paste_is_relayed_as_ordered_pty_input_chunks(
    pasted: str,
    expected_lengths: list[int],
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    """A paste larger than one chunk reaches the PTY whole, one bounded frame at a time.

    A ``pty.input`` frame over the agent channel's 262,144-byte bound would trip the
    agent's read limit and drop the host's channel, so the relay splits the text at
    ``TERMINAL_INPUT_CHUNK_CHARS``: the chunks go out in order, concatenate back to
    exactly what was pasted, and every frame built from one stays inside the bound.
    """
    session = _FakeSession()
    app = _build_app(session)
    live = await _start_session(fake_registry, session)
    stream = fake_registry.stream

    task, peer = _open_socket(app, live.session_id, ticket=live.ticket)
    await _until(lambda: len(peer.sent) >= 1)
    peer.feed_json({"type": "input", "data": pasted})
    await _until(lambda: len(stream.controls) >= len(expected_lengths))
    peer.feed_json({"type": "close"})
    await task

    assert [op for op, _payload in stream.controls] == [OP_PTY_INPUT] * len(expected_lengths)
    chunks = [payload["data"] for _op, payload in stream.controls]
    assert [len(chunk) for chunk in chunks] == expected_lengths
    assert "".join(chunks) == pasted
    for chunk in chunks:
        frame = stream_control_frame(OP_PTY_INPUT, stream.stream_id, {"data": chunk})
        assert len(frame.encode().encode("utf-8")) < MAX_FRAME_BYTES
    assert closed_sessions == [(live.session_id, "closed_by_operator")]


async def test_an_over_long_input_frame_is_rejected_and_the_relay_continues(
    caplog: pytest.LogCaptureFixture,
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    """A paste above ``MAX_TERMINAL_INPUT_CHARS`` is refused by the schema, not relayed.

    The bound is the frame model's, so the over-long frame is dropped like any other
    malformed one: a debug record carrying the structured fields and never the text, no
    control operation, and the next input frame still reaches the PTY.
    """
    session = _FakeSession()
    app = _build_app(session)
    live = await _start_session(fake_registry, session)
    stream = fake_registry.stream
    oversized = "z" * (MAX_TERMINAL_INPUT_CHARS + 1)

    with caplog.at_level(logging.DEBUG):
        task, peer = _open_socket(app, live.session_id, ticket=live.ticket)
        await _until(lambda: len(peer.sent) >= 1)
        peer.feed_json({"type": "input", "data": oversized})
        await _until(lambda: peer.delivered == 1)
        await _settle()
        assert not task.done(), "a rejected frame does not end the relay"
        assert stream.controls == []
        peer.feed_json({"type": "input", "data": TYPED_TEXT})
        await _until(lambda: peer.delivered == 2)
        await _settle()
        assert stream.controls == [(OP_PTY_INPUT, {"data": TYPED_TEXT})]
        peer.feed_json({"type": "close"})
        await task

    assert closed_sessions == [(live.session_id, "closed_by_operator")]
    rejected = [
        record for record in caplog.records if record.getMessage() == "terminal frame rejected"
    ]
    assert rejected, "the over-long frame is logged as a rejected frame"
    assert rejected[0].levelno == logging.DEBUG
    assert getattr(rejected[0], "session_id", None) == live.session_id
    assert getattr(rejected[0], "frame_type", None) == "string_too_long"
    assert getattr(rejected[0], "loc", None) == ("data",)
    assert oversized not in caplog.text
    assert oversized[:64] not in json.dumps(peer.sent)


def test_the_browser_input_bound_is_inclusive_and_a_chunk_fits_the_channel_bound() -> None:
    """The schema bound is inclusive and one worst-case chunk stays inside 262,144 bytes."""
    at_bound = TerminalClientFrame.model_validate(
        {"type": "input", "data": "x" * MAX_TERMINAL_INPUT_CHARS}
    )
    assert at_bound.data is not None
    assert len(at_bound.data) == MAX_TERMINAL_INPUT_CHARS
    with pytest.raises(ValidationError):
        TerminalClientFrame.model_validate(
            {"type": "input", "data": "x" * (MAX_TERMINAL_INPUT_CHARS + 1)}
        )

    worst_chunk = stream_control_frame(
        OP_PTY_INPUT, "s" * 26, {"data": "\x01" * TERMINAL_INPUT_CHUNK_CHARS}
    )
    assert len(worst_chunk.encode().encode("utf-8")) < MAX_FRAME_BYTES


# --------------------------------------------------------------------- log hygiene


async def test_an_invalid_browser_frame_is_ignored_and_its_text_is_never_logged(
    caplog: pytest.LogCaptureFixture,
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    session = _FakeSession()
    app = _build_app(session)
    live = await _start_session(fake_registry, session)
    stream = fake_registry.stream
    # An input frame carrying cols is refused by the schema; its text is keystrokes.
    malformed = json.dumps({"type": "input", "data": TYPED_TEXT, "cols": 80})

    with caplog.at_level(logging.DEBUG):
        task, peer = _open_socket(app, live.session_id, ticket=live.ticket)
        await _until(lambda: len(peer.sent) >= 1)
        peer.feed(malformed)
        await _until(lambda: peer.delivered == 1)
        await _settle()
        peer.feed_json({"type": "close"})
        await task

    assert stream.controls == [], "a rejected frame never becomes a control operation"
    assert TYPED_TEXT not in caplog.text
    assert all(TYPED_TEXT not in str(record.__dict__) for record in caplog.records)
    assert TYPED_TEXT not in json.dumps(peer.sent)
    assert any("terminal frame rejected" in record.getMessage() for record in caplog.records)
    rejected = [
        record for record in caplog.records if record.getMessage() == "terminal frame rejected"
    ]
    assert rejected[0].levelno == logging.DEBUG
    assert getattr(rejected[0], "session_id", None) == live.session_id
    # ``frame_type`` carries the first pydantic error's ``type``; this frame is refused by
    # the model validator, which reports the error type ``value_error``. Neither it nor
    # ``loc`` carries any of the frame's text.
    assert getattr(rejected[0], "frame_type", None) == "value_error"
    assert TYPED_TEXT not in str(rejected[0].__dict__)


async def test_a_binary_browser_frame_is_ignored_and_the_relay_keeps_running(
    caplog: pytest.LogCaptureFixture,
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    """A binary frame is dropped like a malformed text frame and the relay stays open.

    ``WebSocket.receive_text`` indexes ``message["text"]``, which a binary frame does not
    carry, so reading a text frame directly raises ``KeyError`` out of the browser pump
    and ends the session as ``agent_error`` at ``1011``. Taking the ASGI message itself
    and dropping anything that is not text keeps the relay open, and the frame's bytes
    reach neither a log record nor the browser.
    """
    session = _FakeSession()
    app = _build_app(session)
    live = await _start_session(fake_registry, session)
    stream = fake_registry.stream
    payload = b"\x00\x01binary frame bytes that must never be logged"

    with caplog.at_level(logging.DEBUG):
        task, peer = _open_socket(app, live.session_id, ticket=live.ticket)
        await _until(lambda: len(peer.sent) >= 1)
        peer.feed_bytes(payload)
        await _until(lambda: peer.delivered == 1)
        await _settle()
        assert not task.done(), "a binary frame does not end the relay"
        peer.feed_json({"type": "input", "data": TYPED_TEXT})
        await _until(lambda: peer.delivered == 2)
        await _settle()
        assert stream.controls == [(OP_PTY_INPUT, {"data": TYPED_TEXT})]
        peer.feed_json({"type": "close"})
        await task

    assert peer.frames == [], "a binary frame is answered with nothing"
    assert peer.close_message is not None
    assert peer.close_message["code"] == 1000
    assert closed_sessions == [(live.session_id, "closed_by_operator")]
    assert "binary frame bytes" not in caplog.text
    assert "binary frame bytes" not in json.dumps(peer.sent)
    assert "terminal relay task failed" not in caplog.text
    assert any("terminal frame rejected" in record.getMessage() for record in caplog.records)
    rejected = [
        record for record in caplog.records if record.getMessage() == "terminal frame rejected"
    ]
    assert getattr(rejected[0], "session_id", None) == live.session_id
    assert getattr(rejected[0], "frame_type", None) == "binary"
    assert getattr(rejected[0], "loc", "unset") is None


async def test_no_log_record_carries_the_ticket_the_typing_or_the_output(
    caplog: pytest.LogCaptureFixture,
    fake_registry: _FakeRegistry,
    completion_session: _FakeSession,
    closed_sessions: list[tuple[str, str]],
) -> None:
    fake_registry.connected.add(HOST_ID)
    session = _FakeSession(host=Host(id=HOST_ID, name="web-1"))
    app = _build_app(session)

    with caplog.at_level(logging.DEBUG):
        created = await _post_session(app, HOST_ID, headers=_bearer())
        assert created.status_code == 201
        body = created.json()
        session_id = body["session_id"]
        ticket_value = body["ticket"]
        stream = fake_registry.stream

        task, peer = _open_socket(app, session_id, ticket=ticket_value)
        await _until(lambda: len(peer.sent) >= 1)
        peer.feed_json({"type": "input", "data": TYPED_TEXT})
        await _until(lambda: peer.delivered == 1)
        await _settle()
        stream.feed(_data_frame(OUTPUT_TEXT, seq=1))
        await _until(lambda: len(peer.frames) == 1)
        peer.feed_json({"type": "close"})
        await task

    assert stream.controls == [(OP_PTY_INPUT, {"data": TYPED_TEXT})]
    assert peer.frames == [{"type": "data", "seq": 1, "data": OUTPUT_TEXT}]
    assert closed_sessions == [(session_id, "closed_by_operator")]
    # The lookup's read-only transaction and then the audit row the service opened.
    assert session.commits == 2
    assert len(completion_session.executed) == 1

    text = caplog.text
    assert ticket_value not in text
    assert TYPED_TEXT not in text
    assert OUTPUT_TEXT not in text
    for record in caplog.records:
        dumped = str(record.__dict__)
        assert ticket_value not in dumped
        assert TYPED_TEXT not in dumped
        assert OUTPUT_TEXT not in dumped
    assert ticket_value not in json.dumps(peer.sent)
    assert TYPED_TEXT not in json.dumps(peer.sent)


async def test_a_relay_task_that_raised_is_logged_with_its_session_and_class(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A task that raised is logged as structured session id and exception class alone."""
    payload = "pty payload that must never be logged"

    async def _explode() -> routes_terminals._Ending:
        raise RuntimeError(payload)

    task = asyncio.create_task(_explode())
    done, _pending = await asyncio.wait({task})

    with caplog.at_level(logging.WARNING, logger="app.api.routes_terminals"):
        ending = routes_terminals._settle_ending(done, "01SESSION0000000000000000000A")

    assert ending.code == 1011
    assert ending.reason == "agent_error"
    records = [
        record for record in caplog.records if record.getMessage() == "terminal relay task failed"
    ]
    assert len(records) == 1
    assert getattr(records[0], "session_id", None) == "01SESSION0000000000000000000A"
    assert getattr(records[0], "error", None) == "RuntimeError"
    assert payload not in caplog.text
