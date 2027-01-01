"""Integration proof of ``PATCH /api/v1/users/{id}``'s live-credential revocation.

Plan 0.7.3 publishes ``PATCH /users/{id}`` as the admin route that changes an account's role,
active flag or password, and plans 0.7.2 and 0.4.5 make the consequence of the last two a
teardown rather than a column write: every live credential the account holds ends with it.
What is asserted here over the real schema, the real routers and the real ticket store and
realtime hub:

* a password change revokes the account's ``sessions`` rows, so the refresh cookie captured
  before the reset answers ``401``, and voids its outstanding tickets and closes its open
  dashboard sockets, while a bystander account's session, ticket and socket are untouched,
  and the new password signs in;
* a deactivation does the same teardown with the ``"account deactivated"`` close reason and
  leaves the account unable to sign in;
* a role-only change leaves sessions, tickets and sockets intact, because
  :func:`app.api.deps.get_current_user` reads the role from the row on every request.

The harness is the shared one in ``tests/conftest.py``: the schema is truncated around every
test, the application is ``app.main.create_app`` driven through ``httpx.ASGITransport``
inside its own lifespan, the accounts come from ``make_user``, sockets are the
``FakeWebSocket`` double registered on the real ``realtime.hub``, and the session rows are
re-read from PostgreSQL with ``populate_existing`` so a route's revocation is what the
assertion sees.
"""

from __future__ import annotations

from typing import Any

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api import deps
from app.db.models import Session as SessionRow
from app.schemas.common import AppError, ErrorCode
from app.security.tickets import TicketResource, tickets
from app.services import realtime
from tests.conftest import login, refresh_cookie

pytestmark = pytest.mark.integration

#: The password the accounts in this module are created with; unmistakably a test value.
PASSWORD = "test-user-password-not-a-real-one-2026"

#: The password a reset case rotates the account to.
NEW_PASSWORD = "test-rotated-password-not-a-real-one"


def _bearer(token: str) -> dict[str, str]:
    """Return the ``Authorization`` header a dashboard client sends."""
    return {"Authorization": f"Bearer {token}"}


def _refresh_headers(cookie_value: str) -> dict[str, str]:
    """Return the ``Cookie`` header presenting exactly ``cookie_value`` as the refresh cookie.

    Stated per request rather than left to the HTTP client's cookie jar: the tests present a
    specific cookie, and a jar that accumulated earlier responses would silently replace it.
    """
    return {"Cookie": f"{deps.REFRESH_COOKIE_NAME}={cookie_value}"}


def assert_error(response: httpx.Response, status: int, code: str) -> dict[str, Any]:
    """Assert ``response`` is ``status`` in the uniform envelope, and return its error."""
    assert response.status_code == status, (
        f"expected HTTP {status}, got {response.status_code}: {response.text}"
    )
    body = response.json()
    assert set(body) == {"error"}, f"the error body carries one envelope key: {body}"
    error = body["error"]
    assert set(error) == {"code", "message", "details"}, f"unexpected envelope shape: {error}"
    assert error["code"] == code, f"expected code {code!r}, got {error['code']!r}"
    return error


async def _sign_in(client: httpx.AsyncClient, email: str, password: str) -> tuple[str, str]:
    """Sign in through the login route and return its access token and refresh cookie value.

    The client's cookie jar is cleared afterwards, so every later refresh request states the
    cookie it presents instead of letting the jar replay one.
    """
    response = await login(client, email, password)
    client.cookies.clear()
    assert response.status_code == 200, response.text
    cookie_value = refresh_cookie(response)
    assert cookie_value is not None, "a successful login sets the refresh cookie"
    return str(response.json()["access_token"]), cookie_value


async def _refresh(client: httpx.AsyncClient, cookie_value: str) -> httpx.Response:
    """Post the refresh route presenting exactly ``cookie_value``."""
    response = await client.post("/api/v1/auth/refresh", headers=_refresh_headers(cookie_value))
    client.cookies.clear()
    return response


async def _login_response(client: httpx.AsyncClient, email: str, password: str) -> httpx.Response:
    """Post the login route and leave the client's cookie jar empty."""
    response = await login(client, email, password)
    client.cookies.clear()
    return response


async def _session_rows(session: AsyncSession, user_id: int) -> list[SessionRow]:
    """Return every ``sessions`` row of ``user_id``, oldest first, re-read from the database."""
    statement = (
        select(SessionRow)
        .where(SessionRow.user_id == user_id)
        .order_by(SessionRow.id)
        .execution_options(populate_existing=True)
    )
    return list((await session.execute(statement)).scalars().all())


async def test_a_password_reset_ends_every_live_credential_of_the_account(
    client: httpx.AsyncClient,
    make_user: Any,
    admin_headers: dict[str, str],
    db_session: AsyncSession,
    fake_websocket: Any,
    mint_ticket: Any,
) -> None:
    """A password change revokes the account's sessions, tickets and sockets, and nobody else's."""
    account = await make_user("operator", email="reset-target@example.test", password=PASSWORD)
    bystander = await make_user("viewer", email="reset-bystander@example.test", password=PASSWORD)
    access_token, cookie = await _sign_in(client, account.email, PASSWORD)
    bystander_token, bystander_cookie = await _sign_in(client, bystander.email, PASSWORD)
    ticket_value = await mint_ticket("stream", headers=_bearer(access_token))
    bystander_ticket = await mint_ticket("stream", headers=_bearer(bystander_token))

    closing = fake_websocket(path="/api/v1/stream")
    staying = fake_websocket(path="/api/v1/stream")
    realtime.hub.register(closing, account.id, account.role)
    realtime.hub.register(staying, bystander.id, bystander.role)
    assert realtime.hub.stats()["connections"] == 2

    response = await client.patch(
        f"/api/v1/users/{account.id}",
        json={"password": NEW_PASSWORD},
        headers=admin_headers,
    )
    assert response.status_code == 200, response.text
    assert response.json()["user"]["id"] == account.id
    assert NEW_PASSWORD not in response.text

    rows = await _session_rows(db_session, account.id)
    assert rows, "the signed-in account holds a session row"
    assert all(row.revoked_at is not None for row in rows), (
        "every live session row is revoked in the change's transaction"
    )
    assert all(row.revoked_at is None for row in await _session_rows(db_session, bystander.id))

    refused = await _refresh(client, cookie)
    assert_error(refused, 401, ErrorCode.unauthorized)

    with pytest.raises(AppError) as spent:
        await tickets.consume(ticket_value, user_id=account.id, resource=TicketResource.stream)
    assert spent.value.code == ErrorCode.unauthorized
    assert spent.value.status_code == 4401, (
        "the refusal carries the close code the socket dependency refuses with"
    )
    survivor = await tickets.consume(
        bystander_ticket, user_id=bystander.id, resource=TicketResource.stream
    )
    assert survivor.user_id == bystander.id, "the bystander's ticket is untouched"

    assert realtime.hub.stats()["connections"] == 1, "only the account's socket is closed"
    assert closing.close_code == realtime.CLOSE_NORMAL
    assert closing.close_reason == "credentials changed"
    assert staying.close_code is None, "the bystander's socket is untouched"

    rotated = await _refresh(client, bystander_cookie)
    assert rotated.status_code == 200, rotated.text

    assert_error(
        await _login_response(client, account.email, PASSWORD), 401, ErrorCode.unauthorized
    )
    signed_in = await _login_response(client, account.email, NEW_PASSWORD)
    assert signed_in.status_code == 200, signed_in.text


async def test_a_deactivation_ends_every_live_credential_of_the_account(
    client: httpx.AsyncClient,
    make_user: Any,
    admin_headers: dict[str, str],
    db_session: AsyncSession,
    fake_websocket: Any,
    mint_ticket: Any,
) -> None:
    """Deactivating the account tears down its sessions, tickets and sockets as a reset does."""
    account = await make_user("operator", email="deactivate-target@example.test", password=PASSWORD)
    bystander = await make_user(
        "viewer", email="deactivate-bystander@example.test", password=PASSWORD
    )
    access_token, cookie = await _sign_in(client, account.email, PASSWORD)
    ticket_value = await mint_ticket("stream", headers=_bearer(access_token))

    closing = fake_websocket(path="/api/v1/stream")
    staying = fake_websocket(path="/api/v1/stream")
    realtime.hub.register(closing, account.id, account.role)
    realtime.hub.register(staying, bystander.id, bystander.role)

    response = await client.patch(
        f"/api/v1/users/{account.id}",
        json={"is_active": False},
        headers=admin_headers,
    )
    assert response.status_code == 200, response.text
    assert response.json()["user"]["is_active"] is False

    rows = await _session_rows(db_session, account.id)
    assert rows
    assert all(row.revoked_at is not None for row in rows)

    assert_error(await _refresh(client, cookie), 401, ErrorCode.unauthorized)

    with pytest.raises(AppError) as spent:
        await tickets.consume(ticket_value, user_id=account.id, resource=TicketResource.stream)
    assert spent.value.code == ErrorCode.unauthorized
    assert spent.value.status_code == 4401

    assert realtime.hub.stats()["connections"] == 1
    assert closing.close_code == realtime.CLOSE_NORMAL
    assert closing.close_reason == "account deactivated"
    assert staying.close_code is None

    assert_error(
        await _login_response(client, account.email, PASSWORD), 401, ErrorCode.unauthorized
    )


async def test_a_role_only_change_leaves_sessions_tickets_and_sockets_intact(
    client: httpx.AsyncClient,
    make_user: Any,
    admin_headers: dict[str, str],
    db_session: AsyncSession,
    fake_websocket: Any,
    mint_ticket: Any,
) -> None:
    """Demoting an account revokes nothing: the role is read from the row per request."""
    account = await make_user("operator", email="demote-target@example.test", password=PASSWORD)
    access_token, cookie = await _sign_in(client, account.email, PASSWORD)
    ticket_value = await mint_ticket("stream", headers=_bearer(access_token))

    open_socket = fake_websocket(path="/api/v1/stream")
    realtime.hub.register(open_socket, account.id, account.role)

    response = await client.patch(
        f"/api/v1/users/{account.id}",
        json={"role": "viewer"},
        headers=admin_headers,
    )
    assert response.status_code == 200, response.text
    assert response.json()["user"]["role"] == "viewer"

    rows = await _session_rows(db_session, account.id)
    assert rows
    assert all(row.revoked_at is None for row in rows), "a role change revokes no session"

    consumed = await tickets.consume(
        ticket_value, user_id=account.id, resource=TicketResource.stream
    )
    assert consumed.user_id == account.id

    assert realtime.hub.stats()["connections"] == 1
    assert open_socket.close_code is None, "a role change closes no socket"

    rotated = await _refresh(client, cookie)
    assert rotated.status_code == 200, rotated.text
