"""Unit tests for the browser-socket gate in ``app.api.deps``.

``ticket_dependency`` is the whole of the browser socket handshake's credential check
(plan 0.4.5): it identifies the caller from the refresh cookie on the handshake,
consumes the single-use ``?ticket=`` value for that user, surface and parameter set, and
re-checks the surface's role. It refuses with close code ``4401`` (a missing or invalid
session cookie; a missing, spent or expired ticket) and ``4403`` (a ticket minted for
another user, another surface or another parameter set; a role below the surface's
requirement), and the refusal has to reach the browser as that close code. A browser is
told an application close code only on an established socket, so ``_deny`` accepts the
handshake first and lets Starlette's exception middleware send the one close frame; a
close raised while the socket is still connecting is answered by uvicorn as an HTTP
``403`` that the browser reports as ``1006``.

This suite drives the real dependency over ASGI through a small FastAPI application
whose handshake session is a recorded fake scope and whose ticket store is the module-level
one, emptied around every test. Most tests run the application's ASGI callable directly,
so the message sequence itself is asserted — ``websocket.accept`` followed by exactly one
``websocket.close`` carrying the code — and one states what a connecting browser
observes from that sequence: a completed handshake and the documented close code,
never a failed handshake reported as ``1006``.

What the suite pins:

* every refusal completes the handshake and then sends exactly one close frame with the
  documented code and a fixed reason: never a denial before accept, never a second close
  frame;
* the dependency's documented order: the session cookie is checked before any database
  statement runs or the ticket is read, the socket parameters are validated before the
  ticket is consumed, and a refused parameter set burns no ticket;
* the code each failure maps to: ``4401`` for the absent or malformed cookie, the dead
  session and the missing, unknown or spent ticket; ``4403`` for another user, another
  surface, another parameter set and a role below the surface's requirement; and any
  code a caller passes, such as the terminal's ``4408``;
* the success path is unchanged: the dependency stashes the user and the ticket on
  ``websocket.state`` and leaves ``accept()`` to the route;
* the refusal log record is written at debug with the path, the code and the reason as
  structured fields, and never the ticket value.

No database, no network and no sleep is touched: the session is a fake, the ticket store
is in memory and the clock is only read through the store's own default.
"""

from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator, Iterator, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import Depends, FastAPI, WebSocket

from app.api import deps
from app.api.deps import (
    REFRESH_COOKIE_NAME,
    container_log_params,
    log_tail_params,
    ticket_dependency,
)
from app.security.jwt import format_refresh_cookie
from app.security.passwords import hash_password
from app.security.tickets import Ticket, TicketResource, reset_tickets, tickets

# The signed-in caller the fake session answers with, and the second account a ticket
# is minted for when the suite checks the "another user" refusal.
USER_ID = 7
OTHER_USER_ID = 8
SESSION_ID = 1

# One canonical 26-character ULID for `hosts.id` and one lower-case hex container id,
# the two parameter shapes a log-tail or container-log ticket is bound to.
HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
SOURCE_ID = "1"
CONTAINER_ID = "a" * 12

# Assembled at run time so no credential-shaped literal sits in this file; this is a
# unit-test refresh secret, never a deployed one.
REFRESH_SECRET = "unit-socket" + "-secret" * 4
REFRESH_HASH = hash_password(REFRESH_SECRET)
REFRESH_COOKIE = format_refresh_cookie(SESSION_ID, REFRESH_SECRET)

# The wall clock anchors the session rows: a live session expires a day from now and an
# expired one lapsed a second ago, so the fixture stays live whenever the suite runs.
# ``REVOKED_AT`` only needs to be a non-``None`` instant.
REVOKED_AT = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
LIVE_EXPIRY = datetime.now(UTC) + timedelta(days=1)
EXPIRED_AT = datetime.now(UTC) - timedelta(seconds=1)


# --- Doubles for the session and the ticket store ---------------------------------


class _Result:
    """The result of one fake statement: ``first()`` answers the prepared row."""

    def __init__(self, row: object | None) -> None:
        self._row = row

    def first(self) -> object | None:
        return self._row


class FakeSession:
    """The request-scoped session as ``_socket_user`` uses it.

    ``execute`` answers the ``(session, user)`` join with the row a test prepared and
    records every statement, so a test can prove that a refusal happened before any
    query reached the database.
    """

    def __init__(self, row: object | None = None) -> None:
        self.row = row
        self.statements: list[object] = []

    async def execute(self, statement: object) -> _Result:
        self.statements.append(statement)
        return _Result(self.row)


# The FakeSession the app built for the current test hands to the handshake: ``_build_app``
# stores the session it was given here and the autouse ``_session_scope`` fixture yields it
# from ``app.api.deps.session_scope``.
_handshake_session: FakeSession | None = None


def _row(
    *,
    user_id: int = USER_ID,
    role: str = "viewer",
    active: bool = True,
    revoked_at: datetime | None = None,
    expires_at: datetime | None = None,
    refresh_hash: str = REFRESH_HASH,
) -> tuple[SimpleNamespace, SimpleNamespace]:
    """Return the ``(session, user)`` row ``_socket_user`` loads, live by default."""
    return (
        SimpleNamespace(
            id=SESSION_ID,
            revoked_at=revoked_at,
            expires_at=expires_at if expires_at is not None else LIVE_EXPIRY,
            refresh_hash=refresh_hash,
        ),
        SimpleNamespace(id=user_id, role=role, is_active=active),
    )


# --- The application under test ---------------------------------------------------


async def _expired_session(websocket: WebSocket) -> None:
    """Refuse a socket with the terminal's session-expiry code (plan 0.7.3).

    The terminal router passes ``4408`` to the same :func:`app.api.deps._deny` helper
    this dependency calls, so the shared refusal path is exercised for a code other
    than the ticket codes.
    """
    await deps._deny(websocket, 4408, "terminal session expired")


def _build_app(session: FakeSession) -> FastAPI:
    """Build a FastAPI app mounting one browser socket route per surface.

    The session is recorded for the autouse ``_session_scope`` fixture to yield from
    ``app.api.deps.session_scope``: ``ticket_dependency`` opens its own short session for
    the handshake lookup and releases it before the socket outlives it, so the seam it
    reads is the module-level ``session_scope`` and no longer the request-scoped
    ``get_session`` dependency.
    """
    global _handshake_session
    _handshake_session = session
    app = FastAPI()

    stream_dependency = ticket_dependency(TicketResource.stream)
    logs_dependency = ticket_dependency(
        TicketResource.logs, params_builder=log_tail_params, required_role="operator"
    )
    containers_dependency = ticket_dependency(
        TicketResource.containers, params_builder=container_log_params, required_role="operator"
    )

    @app.websocket("/api/v1/stream")
    async def stream(websocket: WebSocket, ticket: Ticket = Depends(stream_dependency)) -> None:
        await websocket.accept()
        await websocket.send_json(
            {
                "user_id": websocket.state.user.id,
                "ticket_user_id": ticket.user_id,
                "ticket_resource": ticket.resource.value,
            }
        )
        await websocket.close(code=1000)

    @app.websocket("/api/v1/logs/tail")
    async def log_tail(websocket: WebSocket, ticket: Ticket = Depends(logs_dependency)) -> None:
        await websocket.accept()
        await websocket.close(code=1000)

    @app.websocket("/api/v1/hosts/{host_id}/containers/{container_id}/logs")
    async def container_logs(
        websocket: WebSocket, ticket: Ticket = Depends(containers_dependency)
    ) -> None:
        await websocket.accept()
        await websocket.close(code=1000)

    @app.websocket("/api/v1/terminals/{session_id}")
    async def terminal(websocket: WebSocket, _expired: None = Depends(_expired_session)) -> None:
        await websocket.accept()
        await websocket.close(code=1000)

    return app


def _scope(path: str, query: str, cookie: str | None) -> dict[str, Any]:
    """Return the ASGI websocket scope one handshake arrives in."""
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


async def _drive(
    app: FastAPI,
    path: str,
    *,
    query: str = "",
    cookie: str | None = REFRESH_COOKIE,
) -> list[dict[str, Any]]:
    """Run one handshake through ``app`` and return every ASGI message it sent.

    ``receive`` answers the handshake's ``websocket.connect`` once and then a peer
    disconnect, so a route that reads further would see the peer go away instead of
    blocking; a refusal never reads a second message.
    """
    sent: list[dict[str, Any]] = []
    connected = False

    async def receive() -> dict[str, Any]:
        nonlocal connected
        if not connected:
            connected = True
            return {"type": "websocket.connect"}
        return {"type": "websocket.disconnect", "code": 1000}

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    await app(_scope(path, query, cookie), receive, send)
    return sent


def _refusal(sent: list[dict[str, Any]]) -> dict[str, Any]:
    """Return the close frame of a refused handshake, asserting the whole sequence.

    A refusal must be an accepted handshake followed by exactly one close frame: a
    ``websocket.close`` before ``websocket.accept`` is what uvicorn turns into an HTTP
    ``403`` that the browser reports as ``1006``, and a second close frame is what the
    ASGI server rejects with ``RuntimeError``.
    """
    assert [message["type"] for message in sent] == ["websocket.accept", "websocket.close"]
    return sent[-1]


async def _mint(
    *,
    user_id: int = USER_ID,
    resource: TicketResource = TicketResource.stream,
    role: str = "viewer",
    params: Mapping[str, str] | None = None,
) -> Ticket:
    """Mint one ticket in the module-level store the dependency consumes from."""
    return await tickets.mint(user_id, resource, role=role, params=params)


@pytest.fixture(autouse=True)
def _empty_ticket_store() -> Iterator[None]:
    """Empty the process-wide ticket table around every test."""
    reset_tickets()
    yield
    reset_tickets()


@pytest.fixture(autouse=True)
def _session_scope(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Replace ``app.api.deps.session_scope`` with a scope over the test's FakeSession.

    ``ticket_dependency`` opens its own session for the handshake lookup and releases it
    as soon as that lookup returns, because a dashboard socket lives until it closes
    (plan 0.4.5); the seam it reads is therefore the module-level ``session_scope`` and
    no longer the request-scoped ``get_session`` dependency. The fake scope commits
    nothing and records nothing, so every assertion on ``FakeSession.statements`` still
    describes exactly the statements the handshake ran.
    """
    global _handshake_session

    @asynccontextmanager
    async def scope() -> AsyncIterator[FakeSession]:
        assert _handshake_session is not None, "_build_app was not called for this test"
        yield _handshake_session

    monkeypatch.setattr(deps, "session_scope", scope)
    yield
    _handshake_session = None


# --- The refusal reaches the wire with its documented code ------------------------


@pytest.mark.parametrize(
    ("path", "query", "cookie", "code"),
    [
        pytest.param("/api/v1/stream", "ticket=unused", None, 4401, id="missing-cookie-4401"),
        pytest.param(
            "/api/v1/logs/tail",
            "ticket=unused",
            REFRESH_COOKIE,
            4403,
            id="invalid-params-4403",
        ),
        pytest.param(
            "/api/v1/terminals/01ARZ3NDEKTSV4RRFFQ69G5FAX",
            "",
            REFRESH_COOKIE,
            4408,
            id="expired-session-4408",
        ),
    ],
)
async def test_every_refusal_accepts_the_socket_and_sends_one_close_frame(
    path: str, query: str, cookie: str | None, code: int
) -> None:
    app = _build_app(FakeSession(row=_row()))

    sent = await _drive(app, path, query=query, cookie=cookie)

    close = _refusal(sent)
    assert close["code"] == code
    # The route never ran: nothing but the accept and the close frame was sent.
    assert not any(message["type"] == "websocket.send" for message in sent)


@pytest.mark.parametrize(
    "cookie",
    [
        pytest.param(None, id="no-cookie"),
        pytest.param("", id="empty-cookie"),
        pytest.param("not-a-cookie", id="no-separator"),
        pytest.param("zero.secret", id="non-numeric-id"),
        pytest.param("0.secret", id="zero-id"),
        pytest.param("1.", id="empty-secret"),
        pytest.param("1.se.cret", id="extra-separator"),
    ],
)
async def test_a_missing_or_malformed_refresh_cookie_is_refused_with_4401(
    cookie: str | None,
) -> None:
    session = FakeSession(row=_row())
    app = _build_app(session)

    sent = await _drive(app, "/api/v1/stream", query="ticket=unused", cookie=cookie)

    close = _refusal(sent)
    assert close["code"] == 4401
    assert close["reason"] == "socket session is not valid"
    assert session.statements == [], "the cookie is refused before the session is queried"


@pytest.mark.parametrize(
    "row",
    [
        pytest.param(None, id="no-session-row"),
        pytest.param(_row(revoked_at=REVOKED_AT), id="revoked-session"),
        pytest.param(_row(expires_at=EXPIRED_AT), id="expired-session"),
        pytest.param(_row(refresh_hash="not-an-argon2-hash"), id="wrong-refresh-secret"),
        pytest.param(_row(active=False), id="deactivated-user"),
    ],
)
async def test_a_cookie_naming_no_live_user_is_refused_with_4401(
    row: tuple[SimpleNamespace, SimpleNamespace] | None,
) -> None:
    session = FakeSession(row=row)
    app = _build_app(session)

    sent = await _drive(app, "/api/v1/stream", query="ticket=unused")

    close = _refusal(sent)
    assert close["code"] == 4401
    assert close["reason"] == "socket session is not valid"
    assert len(session.statements) == 1


async def test_a_missing_ticket_is_refused_with_4401() -> None:
    session = FakeSession(row=_row())
    app = _build_app(session)

    sent = await _drive(app, "/api/v1/stream")

    close = _refusal(sent)
    assert close["code"] == 4401
    assert close["reason"] == "a ticket is required"
    assert len(session.statements) == 1, "the session is checked before the ticket is read"


async def test_an_unknown_ticket_is_refused_with_4401() -> None:
    app = _build_app(FakeSession(row=_row()))

    sent = await _drive(app, "/api/v1/stream", query="ticket=never-minted")

    close = _refusal(sent)
    assert close["code"] == 4401
    assert close["reason"] == "invalid or expired ticket"
    assert "never-minted" not in str(sent)


async def test_a_spent_ticket_is_refused_with_4401() -> None:
    app = _build_app(FakeSession(row=_row()))
    ticket = await _mint()

    first = await _drive(app, "/api/v1/stream", query=f"ticket={ticket.value}")
    assert [message["type"] for message in first] == [
        "websocket.accept",
        "websocket.send",
        "websocket.close",
    ]

    replay = await _drive(app, "/api/v1/stream", query=f"ticket={ticket.value}")

    close = _refusal(replay)
    assert close["code"] == 4401
    assert close["reason"] == "invalid or expired ticket"
    assert ticket.value not in json.dumps(replay)


async def test_a_ticket_minted_for_another_user_is_refused_with_4403() -> None:
    app = _build_app(FakeSession(row=_row()))
    ticket = await _mint(user_id=OTHER_USER_ID)

    sent = await _drive(app, "/api/v1/stream", query=f"ticket={ticket.value}")

    close = _refusal(sent)
    assert close["code"] == 4403
    assert close["reason"] == "ticket not valid for this resource"


async def test_a_ticket_minted_for_another_surface_is_refused_with_4403() -> None:
    app = _build_app(FakeSession(row=_row()))
    ticket = await _mint(resource=TicketResource.stream)

    sent = await _drive(
        app,
        "/api/v1/logs/tail",
        query=f"host_id={HOST_ID}&source_id={SOURCE_ID}&ticket={ticket.value}",
    )

    close = _refusal(sent)
    assert close["code"] == 4403
    assert close["reason"] == "ticket not valid for this resource"


async def test_a_ticket_minted_for_another_parameter_set_is_refused_with_4403() -> None:
    app = _build_app(FakeSession(row=_row()))
    ticket = await _mint(
        resource=TicketResource.logs,
        role="operator",
        params={"host_id": HOST_ID, "source_id": SOURCE_ID},
    )

    sent = await _drive(
        app,
        "/api/v1/logs/tail",
        query=f"host_id={HOST_ID}&source_id=2&ticket={ticket.value}",
    )

    close = _refusal(sent)
    assert close["code"] == 4403
    assert close["reason"] == "ticket not valid for this resource"


@pytest.mark.parametrize(
    ("path", "query"),
    [
        pytest.param("/api/v1/logs/tail", "", id="no-params"),
        pytest.param(
            "/api/v1/logs/tail",
            f"host_id={HOST_ID}&source_id=not-a-number",
            id="malformed-source-id",
        ),
        pytest.param(
            "/api/v1/hosts/01ARZ3NDEKTSV4RRFFQ69G5FAV/containers/not-hex/logs",
            "host_id=short&container_id=zzzzzzzzzzzz",
            id="malformed-container-params",
        ),
    ],
)
async def test_invalid_socket_parameters_are_refused_with_4403_and_burn_no_ticket(
    path: str, query: str
) -> None:
    app = _build_app(FakeSession(row=_row()))
    resource = TicketResource.containers if "containers" in path else TicketResource.logs
    params = (
        {"host_id": HOST_ID, "container_id": CONTAINER_ID}
        if resource is TicketResource.containers
        else {"host_id": HOST_ID, "source_id": SOURCE_ID}
    )
    ticket = await _mint(resource=resource, role="operator", params=params)
    separator = f"{query}&" if query else ""

    sent = await _drive(app, path, query=f"{separator}ticket={ticket.value}")

    close = _refusal(sent)
    assert close["code"] == 4403
    assert close["reason"] == "socket parameters are not valid"
    # The parameter set is validated before the ticket is consumed, so the ticket is
    # still live for the handshake that presents the parameters it was minted for.
    consumed = await tickets.consume(
        ticket.value, user_id=USER_ID, resource=resource, params=params
    )
    assert consumed.value == ticket.value


async def test_a_role_below_the_surface_requirement_is_refused_with_4403() -> None:
    # The ticket was minted while the caller was an operator; the row read at connect
    # time says viewer, so the surface's role is re-checked against the current row.
    app = _build_app(FakeSession(row=_row(role="viewer")))
    ticket = await _mint(
        resource=TicketResource.logs,
        role="operator",
        params={"host_id": HOST_ID, "source_id": SOURCE_ID},
    )

    sent = await _drive(
        app,
        "/api/v1/logs/tail",
        query=f"host_id={HOST_ID}&source_id={SOURCE_ID}&ticket={ticket.value}",
    )

    close = _refusal(sent)
    assert close["code"] == 4403
    assert close["reason"] == "this surface requires a higher role"


async def test_the_refusal_log_names_the_path_code_and_reason_without_the_ticket(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="app.api.deps")
    app = _build_app(FakeSession(row=_row()))
    ticket = await _mint()

    close = _refusal(
        await _drive(app, "/api/v1/stream", query=f"ticket={ticket.value}", cookie=None)
    )

    assert close["code"] == 4401
    records = [record for record in caplog.records if record.name == "app.api.deps"]
    assert len(records) == 1
    record = records[0]
    # A refused handshake is caller-driven and nothing rate-limits socket connects, so
    # the record is written at debug: an info record per refusal would let an
    # unauthenticated client drive unbounded log volume on every ticket-authenticated
    # socket. The fields are structured, not interpolated into the prose.
    assert record.levelno == logging.DEBUG
    assert record.getMessage() == "browser socket handshake refused"
    assert getattr(record, "path", None) == "/api/v1/stream"
    assert getattr(record, "close_code", None) == 4401
    assert getattr(record, "reason", None) == "socket session is not valid"
    assert ticket.value not in str(record.__dict__)
    assert "ticket=" not in str(record.__dict__)


# --- The success path is unchanged ------------------------------------------------


async def test_a_valid_ticket_leaves_accept_to_the_route_and_stashes_the_caller() -> None:
    session = FakeSession(row=_row())
    app = _build_app(session)
    ticket = await _mint()

    sent = await _drive(app, "/api/v1/stream", query=f"ticket={ticket.value}")

    assert [message["type"] for message in sent] == [
        "websocket.accept",
        "websocket.send",
        "websocket.close",
    ]
    assert json.loads(sent[1]["text"]) == {
        "user_id": USER_ID,
        "ticket_user_id": USER_ID,
        "ticket_resource": "stream",
    }
    assert sent[2] == {"type": "websocket.close", "code": 1000, "reason": ""}
    assert len(session.statements) == 1


# --- What a connecting browser observes -------------------------------------------


@pytest.mark.parametrize(
    ("path", "query", "cookie", "code", "reason"),
    [
        pytest.param(
            "/api/v1/stream",
            "ticket=unused",
            None,
            4401,
            "socket session is not valid",
            id="invalid-session-4401",
        ),
        pytest.param(
            "/api/v1/logs/tail",
            "ticket=unused",
            REFRESH_COOKIE,
            4403,
            "socket parameters are not valid",
            id="invalid-parameters-4403",
        ),
    ],
)
async def test_a_browser_observes_a_close_code_rather_than_a_failed_handshake(
    path: str, query: str, cookie: str | None, code: int, reason: str
) -> None:
    """The handshake completes (HTTP 101), so the browser sees the documented code.

    A server that closed before ``websocket.accept`` would have the ASGI server answer
    the upgrade with HTTP ``403``, and the browser's WebSocket API reports that as close
    code ``1006`` — indistinguishable from a dropped network connection.
    """
    app = _build_app(FakeSession(row=_row()))

    sent = await _drive(app, path, query=query, cookie=cookie)

    assert sent[0]["type"] == "websocket.accept", "the handshake must be accepted first"
    assert sent[-1]["type"] == "websocket.close"
    assert sent[-1]["code"] == code
    assert sent[-1]["reason"] == reason
