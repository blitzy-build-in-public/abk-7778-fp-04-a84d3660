"""Integration tests for ``app.api.routes_auth`` over the shared fixture layer.

Three contracts meet on these routes and are held here, each against a live database:

* **One refresh cookie, one successor.** Plan 0.7.2 makes ``sessions`` one row per refresh
  token: ``/auth/refresh`` rotates by inserting a row and setting ``revoked_at`` on the
  presented one, and "a revoked or expired row fails verification". A rotation therefore
  leaves the presented row revoked, exactly one live successor carrying the same user agent
  and address, and a cookie whose secret verifies against that successor's ``refresh_hash``;
  presenting the old cookie again is refused ``401`` and inserts nothing.
* **Replay detection holds under concurrency.** The same cookie presented by two requests
  at once must mint exactly one successor: one request answers ``200`` and the other ``401``,
  because the claim on the presented row is conditional on ``revoked_at IS NULL`` and the
  loser's claim matches no row. A lock-free read followed by an unconditional revoke lets
  both requests mint a successor and both answer ``200``, which is the defect this case
  catches.
* **Login and logout.** ``POST /auth/login`` answers ``{access_token, expires_in}``
  with the refresh cookie set ``HttpOnly``, ``Secure``, ``SameSite=Lax``,
  ``path=/`` and the seven-day lifetime, persists the session and stamps
  ``users.last_login_at``. ``POST /auth/logout`` revokes the presented row, clears the
  cookie and answers ``204`` again on a second call and with no cookie at all — idempotent,
  as plan 0.7.3's ``session`` role for the route requires.

The harness is the shared one in ``tests/conftest.py``: the schema is the one the Alembic
migrations build (the session table, its unique ``refresh_hash`` index and every constraint
are production's), it is truncated around every test, the application is
``app.main.create_app`` driven through ``httpx.ASGITransport`` over its own lifespan, and
every access token is minted by the real ``create_access_token`` against the conftest
environment. The two network peers the fixture layer doubles — InfluxDB and the agent
control channel — are not reached by these routes at all.

The concurrency case is the one exception to the shared per-request session override: it
opens one session per request from the test engine, so the two requests hold their own
connections and transactions exactly as two uvicorn requests do.
"""

from __future__ import annotations

import asyncio
import secrets
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta
from http.cookies import SimpleCookie
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

import app.db.session as db_session_module
from app.db.models import Session as SessionRow
from app.db.models import User
from app.security.jwt import (
    REFRESH_COOKIE_NAME,
    REFRESH_TTL,
    decode_token,
    format_refresh_cookie,
    parse_refresh_cookie,
)
from app.security.passwords import hash_password, verify_password

pytestmark = pytest.mark.integration

EMAIL = "operator@fleetview.test"
# The account's password and the one every test logs in with; a fixture, not a secret.
PASSWORD = "correct horse battery staple"
USER_AGENT = "fleetview-integration-test/1.0"
# The address the seeded session rows carry, so the rotation's copy is observable.
SESSION_IP = "203.0.113.7"
# What ASGITransport reports as the peer address of every in-process request.
TRANSPORT_IP = "127.0.0.1"

# The 15-minute access token and 7-day refresh lifetime plan 0.3.2 fixes.
ACCESS_LIFETIME_SECONDS = 15 * 60
REFRESH_LIFETIME_SECONDS = int(REFRESH_TTL.total_seconds())

# The one sentence a refused refresh gets; ``parse_refresh_cookie`` keeps its own wording
# for a malformed cookie value and is not exercised here.
INVALID_SESSION_MESSAGE = "the refresh session is not valid"


def _cookie_header(cookie_value: str) -> dict[str, str]:
    """Return the ``Cookie`` header presenting ``cookie_value`` as the refresh cookie.

    Stated per request rather than left to the client's cookie jar: these tests present a
    specific cookie, and a jar that kept an earlier ``Set-Cookie`` would replace it.
    """
    return {"cookie": f"{REFRESH_COOKIE_NAME}={cookie_value}"}


async def _post_login(
    client: httpx.AsyncClient,
    *,
    email: str = EMAIL,
    password: str = PASSWORD,
) -> httpx.Response:
    """Issue one ``POST /api/v1/auth/login`` and leave the client's cookie jar empty."""
    response = await client.post(
        "/api/v1/auth/login",
        json={"email": email, "password": password},
        headers={"user-agent": USER_AGENT},
    )
    client.cookies.clear()
    return response


async def _post_refresh(client: httpx.AsyncClient, cookie_value: str | None) -> httpx.Response:
    """Issue one ``POST /api/v1/auth/refresh`` presenting ``cookie_value``, if any."""
    headers: dict[str, str] = {"user-agent": USER_AGENT}
    if cookie_value is not None:
        headers.update(_cookie_header(cookie_value))
    response = await client.post("/api/v1/auth/refresh", headers=headers)
    client.cookies.clear()
    return response


async def _post_logout(
    client: httpx.AsyncClient,
    *,
    access_token: str | None,
    cookie_value: str | None,
) -> httpx.Response:
    """Issue one ``POST /api/v1/auth/logout`` with the supplied bearer token and cookie."""
    headers: dict[str, str] = {"user-agent": USER_AGENT}
    if access_token is not None:
        headers["authorization"] = f"Bearer {access_token}"
    if cookie_value is not None:
        headers.update(_cookie_header(cookie_value))
    response = await client.post("/api/v1/auth/logout", headers=headers)
    client.cookies.clear()
    return response


def _refresh_cookie_morsel(response: httpx.Response) -> SimpleCookie[str].Morsel:
    """Return the parsed ``Set-Cookie`` morsel the auth route set for the refresh cookie.

    Parsed from the header itself rather than from a client's cookie jar: the attributes
    (``HttpOnly``, ``Secure``, ``SameSite``, ``Path``, ``Max-Age``) are the contract this
    suite asserts, and a jar discards them.
    """
    headers = [
        value
        for value in response.headers.get_list("set-cookie")
        if value.startswith(f"{REFRESH_COOKIE_NAME}=")
    ]
    assert len(headers) == 1, f"expected one refresh Set-Cookie header, got {headers!r}"
    parsed: SimpleCookie[str] = SimpleCookie()
    parsed.load(headers[0])
    return parsed[REFRESH_COOKIE_NAME]


def _assert_cookie_attributes(morsel: SimpleCookie[str].Morsel) -> None:
    """Hold the refresh cookie to the attributes plan 0.3.2 and the browser sockets require."""
    assert morsel["httponly"] is True
    assert morsel["secure"] is True
    assert morsel["samesite"] == "lax"
    # ``/`` rather than ``/api/v1/auth``: every browser socket handshake reads this cookie.
    assert morsel["path"] == "/"
    assert morsel["max-age"] == str(REFRESH_LIFETIME_SECONDS)


async def _open_session(
    session: AsyncSession,
    user_id: int,
    *,
    user_agent: str | None = USER_AGENT,
    ip: str | None = SESSION_IP,
) -> tuple[int, str]:
    """Insert one live ``sessions`` row and return its id with the cookie that presents it."""
    secret = secrets.token_urlsafe(32)
    now = datetime.now(tz=UTC)
    row = SessionRow(
        user_id=user_id,
        refresh_hash=hash_password(secret),
        issued_at=now,
        expires_at=now + REFRESH_TTL,
        user_agent=user_agent,
        ip=ip,
    )
    session.add(row)
    await session.commit()
    return row.id, format_refresh_cookie(row.id, secret)


async def _sessions(session: AsyncSession, user_id: int) -> list[SessionRow]:
    """Return every session row of the test account, oldest first, re-read from the database.

    ``populate_existing`` makes the statement overwrite whatever the shared session holds
    in its identity map, so a rotation's revoke written by a route is what the assertion
    reads rather than the snapshot the test loaded a moment earlier.
    """
    statement = (
        select(SessionRow)
        .where(SessionRow.user_id == user_id)
        .order_by(SessionRow.id)
        .execution_options(populate_existing=True)
    )
    return list((await session.execute(statement)).scalars().all())


async def _stored_user(session: AsyncSession, user_id: int) -> User:
    """Return the ``users`` row of ``user_id`` re-read from the database."""
    statement = select(User).where(User.id == user_id).execution_options(populate_existing=True)
    found: User = (await session.execute(statement)).scalar_one()
    return found


# ------------------------------------------------------------------------- rotation


async def test_refresh_rotation_revokes_the_presented_row_and_mints_one_successor(
    client: httpx.AsyncClient, db_session: AsyncSession, make_user: Callable[..., Any]
) -> None:
    """A rotation revokes the presented row, mints one live successor and refuses a replay."""
    user = await make_user("operator", email=EMAIL, password=PASSWORD)
    presented_id, cookie = await _open_session(db_session, user.id)

    rotated = await _post_refresh(client, cookie)

    assert rotated.status_code == 200
    body = rotated.json()
    assert list(body) == ["access_token", "expires_in"]
    assert body["expires_in"] == ACCESS_LIFETIME_SECONDS
    claims = decode_token(body["access_token"])
    assert (claims.user_id, claims.role) == (user.id, "operator")

    morsel = _refresh_cookie_morsel(rotated)
    _assert_cookie_attributes(morsel)
    successor_id, successor_secret = parse_refresh_cookie(morsel.value)
    assert successor_id != presented_id

    rows = await _sessions(db_session, user.id)
    assert [row.id for row in rows] == [presented_id, successor_id]
    presented, successor = rows
    assert presented.revoked_at is not None
    assert successor.revoked_at is None
    assert successor.user_id == user.id
    assert successor.user_agent == USER_AGENT
    assert successor.ip == SESSION_IP
    assert successor.expires_at - successor.issued_at == REFRESH_TTL
    assert verify_password(successor_secret, successor.refresh_hash) is True

    replayed = await _post_refresh(client, cookie)
    assert replayed.status_code == 401
    assert replayed.json() == {
        "error": {
            "code": "unauthorized",
            "message": INVALID_SESSION_MESSAGE,
            "details": {},
        }
    }
    assert [row.id for row in await _sessions(db_session, user.id)] == [presented_id, successor_id]

    # The refusal left the successor untouched: its own cookie still rotates.
    again = await _post_refresh(client, morsel.value)
    assert again.status_code == 200
    rows = await _sessions(db_session, user.id)
    assert len(rows) == 3
    assert rows[1].revoked_at is not None
    assert rows[2].revoked_at is None


async def test_refresh_with_a_wrong_secret_is_refused_without_revoking(
    client: httpx.AsyncClient, db_session: AsyncSession, make_user: Callable[..., Any]
) -> None:
    """A cookie naming a live row with the wrong secret answers 401 and mints nothing."""
    user = await make_user("operator", email=EMAIL, password=PASSWORD)
    session_id, cookie = await _open_session(db_session, user.id)
    cookie_session_id, _secret = parse_refresh_cookie(cookie)
    assert cookie_session_id == session_id

    refused = await _post_refresh(
        client, format_refresh_cookie(session_id, secrets.token_urlsafe(32))
    )

    assert refused.status_code == 401
    assert refused.json()["error"]["code"] == "unauthorized"
    assert refused.json()["error"]["message"] == INVALID_SESSION_MESSAGE
    rows = await _sessions(db_session, user.id)
    assert [row.id for row in rows] == [session_id]
    assert rows[0].revoked_at is None


async def test_two_concurrent_refreshes_of_one_cookie_mint_exactly_one_successor(
    app_instance: FastAPI,
    db_engine: AsyncEngine,
    db_session: AsyncSession,
    make_user: Callable[..., Any],
) -> None:
    """The same cookie presented twice at once: one 200, one 401, one successor row.

    Both requests are in flight on the one event loop before either has written anything —
    each has its own database session and connection — so a rotation whose claim on the
    presented row is not conditional on ``revoked_at IS NULL`` lets both read a live row,
    both insert a successor and both answer 200.

    The shared application points its request-scoped session at the test's single session;
    this case replaces that override with one session per request, opened from the test
    engine, which is what puts the two requests on separate connections.
    """
    user = await make_user("operator", email=EMAIL, password=PASSWORD)
    presented_id, cookie = await _open_session(db_session, user.id)

    factory = async_sessionmaker(bind=db_engine, expire_on_commit=False)

    async def _per_request_session() -> AsyncIterator[AsyncSession]:
        """Yield one session per request, rolled back on any exception as ``get_session``."""
        async with factory() as session:
            try:
                yield session
            except BaseException:
                await session.rollback()
                raise

    app_instance.dependency_overrides[db_session_module.get_session] = _per_request_session
    transport = httpx.ASGITransport(app=app_instance)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http_client:
        first, second = await asyncio.gather(
            http_client.post("/api/v1/auth/refresh", headers=_cookie_header(cookie)),
            http_client.post("/api/v1/auth/refresh", headers=_cookie_header(cookie)),
        )

    statuses = sorted([first.status_code, second.status_code])
    assert statuses == [200, 401], (
        f"expected one rotation and one refusal, got {statuses}: "
        f"{[response.text for response in (first, second)]}"
    )
    refused = second if first.status_code == 200 else first
    assert refused.json()["error"]["code"] == "unauthorized"
    assert refused.json()["error"]["message"] == INVALID_SESSION_MESSAGE

    rows = await _sessions(db_session, user.id)
    assert len(rows) == 2, f"expected the presented row and one successor, got {len(rows)}"
    presented, successor = rows
    assert presented.id == presented_id
    assert presented.revoked_at is not None
    assert successor.revoked_at is None
    winner = first if first.status_code == 200 else second
    winner_session_id, winner_secret = parse_refresh_cookie(_refresh_cookie_morsel(winner).value)
    assert winner_session_id == successor.id
    assert verify_password(winner_secret, successor.refresh_hash) is True


# -------------------------------------------------------------------- login / logout


async def test_login_issues_an_access_token_and_a_refresh_cookie(
    client: httpx.AsyncClient, db_session: AsyncSession, make_user: Callable[..., Any]
) -> None:
    """Login returns the token pair, persists one session and stamps ``last_login_at``."""
    user = await make_user("operator", email=EMAIL, password=PASSWORD)
    before = datetime.now(tz=UTC)

    response = await _post_login(client)

    assert response.status_code == 200
    body = response.json()
    assert list(body) == ["access_token", "expires_in"]
    assert body["expires_in"] == ACCESS_LIFETIME_SECONDS
    claims = decode_token(body["access_token"])
    assert (claims.user_id, claims.role) == (user.id, "operator")

    morsel = _refresh_cookie_morsel(response)
    _assert_cookie_attributes(morsel)
    session_id, secret = parse_refresh_cookie(morsel.value)

    rows = await _sessions(db_session, user.id)
    assert [row.id for row in rows] == [session_id]
    row = rows[0]
    assert row.revoked_at is None
    assert row.user_agent == USER_AGENT
    assert row.ip == TRANSPORT_IP
    assert row.expires_at - row.issued_at == REFRESH_TTL
    assert verify_password(secret, row.refresh_hash) is True

    stored = await _stored_user(db_session, user.id)
    assert stored.last_login_at is not None
    assert before - timedelta(seconds=1) <= stored.last_login_at <= datetime.now(tz=UTC)


async def test_logout_revokes_the_presented_session_and_is_idempotent(
    client: httpx.AsyncClient, db_session: AsyncSession, make_user: Callable[..., Any]
) -> None:
    """Logout revokes the row, clears the cookie and answers 204 on every later call."""
    user = await make_user("operator", email=EMAIL, password=PASSWORD)
    signed_in = await _post_login(client)
    access_token = signed_in.json()["access_token"]
    cookie = _refresh_cookie_morsel(signed_in).value
    session_id, _secret = parse_refresh_cookie(cookie)

    first = await _post_logout(client, access_token=access_token, cookie_value=cookie)

    assert first.status_code == 204
    assert first.content == b""
    cleared = _refresh_cookie_morsel(first)
    assert cleared.value == ""
    assert cleared["max-age"] == "0"
    rows = await _sessions(db_session, user.id)
    assert [row.id for row in rows] == [session_id]
    assert rows[0].revoked_at is not None

    # A second logout with the same (now revoked) cookie and a third with no cookie at all
    # both answer 204: the route is idempotent in the cookie's state.
    second = await _post_logout(client, access_token=access_token, cookie_value=cookie)
    assert second.status_code == 204
    third = await _post_logout(client, access_token=access_token, cookie_value=None)
    assert third.status_code == 204
    assert [row.id for row in await _sessions(db_session, user.id)] == [session_id]

    # The revoked session no longer rotates, and logout without a bearer token is refused.
    refused = await _post_refresh(client, cookie)
    assert refused.status_code == 401
    assert refused.json()["error"]["message"] == INVALID_SESSION_MESSAGE
    unauthenticated = await _post_logout(client, access_token=None, cookie_value=cookie)
    assert unauthenticated.status_code == 401
    assert unauthenticated.json()["error"]["code"] == "unauthorized"
