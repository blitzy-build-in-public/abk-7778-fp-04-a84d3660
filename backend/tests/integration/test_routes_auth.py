"""Integration tests for ``app.api.routes_auth`` against a real PostgreSQL 17 instance.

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
* **Login and logout.** ``POST /auth/login`` answers ``{access_token, expires_in,
  token_type}`` with the refresh cookie set ``HttpOnly``, ``Secure``, ``SameSite=Lax``,
  ``path=/`` and the seven-day lifetime, persists the session and stamps
  ``users.last_login_at``. ``POST /auth/logout`` revokes the presented row, clears the
  cookie and answers ``204`` again on a second call and with no cookie at all — idempotent,
  as plan 0.7.3's ``session`` role for the route requires.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is unset, so
a unit-only run needs no database. Every test works in its own throwaway schema holding the
whole ORM metadata, dropped on the way out, and nothing here reaches InfluxDB or a control
channel.

The harness follows ``tests/integration/test_routes_hosts.py``: a small FastAPI application
carrying the router under ``/api/v1``, the project's ``AppError`` handler rendered as the
uniform envelope at the error's status code, access tokens minted with the real
``create_access_token`` against a stubbed signing key, and requests issued through
``httpx.ASGITransport``. ``get_session`` is overridden with a dependency that opens one
session per request from the test's own sessionmaker, so the two requests of the concurrency
case each hold their own connection and transaction, exactly as two uvicorn requests do.
"""

from __future__ import annotations

import asyncio
import os
import secrets
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from http.cookies import SimpleCookie
from types import SimpleNamespace

import httpx
import pytest
import sqlalchemy as sa
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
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
from app.api import routes_auth
from app.db.models import Base, User
from app.db.models import Session as SessionRow
from app.db.session import get_session
from app.schemas.common import AppError
from app.security import jwt as jwt_module
from app.security.jwt import (
    REFRESH_COOKIE_NAME,
    REFRESH_TTL,
    decode_token,
    format_refresh_cookie,
    parse_refresh_cookie,
)
from app.security.passwords import hash_password, verify_password
from app.security.ratelimit import Limiter
from app.services import realtime

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

# Assembled at run time so no credential-shaped literal sits in this file; this is a test
# signing key, never a deployed secret.
SECRET = "integration-auth" + "-secret" * 8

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


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the auth route tests need a real PostgreSQL")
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
    """The sessionmaker and the one account every test signs in as."""

    factory: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    user_id: int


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
def _fresh_login_limiter(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give every test its own login bucket, so one test cannot spend another's 5/min.

    ``rate_limit`` reads the module-level ``limiter`` from ``app.api.deps`` at call time,
    so replacing that name is what resets the budget for the route under test.
    """
    monkeypatch.setattr(deps_module, "limiter", Limiter())


@pytest.fixture(autouse=True)
def _fresh_realtime_hub() -> AsyncIterator[None]:
    """Start and leave each test with an empty realtime hub, as logout closes its sockets."""
    realtime.reset_hub()
    yield
    realtime.reset_hub()


@pytest.fixture
async def database() -> AsyncIterator[_Database]:
    """Yield a sessionmaker in a private schema holding the whole ORM metadata."""
    dsn = _database_url()
    schema_name = f"routes_auth_test_{uuid.uuid4().hex[:12]}"
    admin_engine = create_async_engine(dsn, poolclass=NullPool)
    digest = hash_password(PASSWORD)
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
                user = User(
                    email=EMAIL,
                    password_hash=digest,
                    role="operator",
                    is_active=True,
                )
                session.add(user)
                await session.commit()
                user_id = user.id
            yield _Database(factory=factory, engine=engine, user_id=user_id)
        finally:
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


def _build_app(factory: async_sessionmaker[AsyncSession]) -> FastAPI:
    """Build a FastAPI app carrying the router, the error handler and a per-request session."""
    app = FastAPI()
    app.include_router(routes_auth.router, prefix="/api/v1")
    app.add_exception_handler(AppError, _app_error_response)

    async def _session() -> AsyncIterator[AsyncSession]:
        """Yield one session per request, rolled back on any exception as ``get_session`` does."""
        async with factory() as session:
            try:
                yield session
            except BaseException:
                await session.rollback()
                raise

    app.dependency_overrides[get_session] = _session
    return app


async def _post_login(
    app: FastAPI,
    *,
    email: str = EMAIL,
    password: str = PASSWORD,
) -> httpx.Response:
    """Issue one ``POST /api/v1/auth/login`` over ASGI, opening no socket."""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="https://testserver") as client:
        return await client.post(
            "/api/v1/auth/login",
            json={"email": email, "password": password},
            headers={"user-agent": USER_AGENT},
        )


async def _post_refresh(app: FastAPI, cookie_value: str | None) -> httpx.Response:
    """Issue one ``POST /api/v1/auth/refresh`` presenting ``cookie_value``, if any."""
    transport = httpx.ASGITransport(app=app)
    headers = {"user-agent": USER_AGENT}
    if cookie_value is not None:
        headers["cookie"] = f"{REFRESH_COOKIE_NAME}={cookie_value}"
    async with httpx.AsyncClient(transport=transport, base_url="https://testserver") as client:
        return await client.post("/api/v1/auth/refresh", headers=headers)


async def _post_logout(
    app: FastAPI,
    *,
    access_token: str | None,
    cookie_value: str | None,
) -> httpx.Response:
    """Issue one ``POST /api/v1/auth/logout`` with the supplied bearer token and cookie."""
    transport = httpx.ASGITransport(app=app)
    headers: dict[str, str] = {"user-agent": USER_AGENT}
    if access_token is not None:
        headers["authorization"] = f"Bearer {access_token}"
    if cookie_value is not None:
        headers["cookie"] = f"{REFRESH_COOKIE_NAME}={cookie_value}"
    async with httpx.AsyncClient(transport=transport, base_url="https://testserver") as client:
        return await client.post("/api/v1/auth/logout", headers=headers)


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
    database: _Database,
    *,
    user_agent: str | None = USER_AGENT,
    ip: str | None = SESSION_IP,
) -> tuple[int, str]:
    """Insert one live ``sessions`` row and return its id with the cookie that presents it."""
    secret = secrets.token_urlsafe(32)
    now = datetime.now(tz=UTC)
    async with database.factory() as session:
        row = SessionRow(
            user_id=database.user_id,
            refresh_hash=hash_password(secret),
            issued_at=now,
            expires_at=now + REFRESH_TTL,
            user_agent=user_agent,
            ip=ip,
        )
        session.add(row)
        await session.commit()
        return row.id, format_refresh_cookie(row.id, secret)


async def _sessions(database: _Database) -> list[SessionRow]:
    """Return every session row of the test account, oldest first."""
    async with database.factory() as session:
        rows = await session.execute(
            select(SessionRow).where(SessionRow.user_id == database.user_id).order_by(SessionRow.id)
        )
        return list(rows.scalars().all())


# ------------------------------------------------------------------------- rotation


async def test_refresh_rotation_revokes_the_presented_row_and_mints_one_successor(
    database: _Database,
) -> None:
    """A rotation revokes the presented row, mints one live successor and refuses a replay."""
    app = _build_app(database.factory)
    presented_id, cookie = await _open_session(database)

    rotated = await _post_refresh(app, cookie)

    assert rotated.status_code == 200
    body = rotated.json()
    assert list(body) == ["access_token", "expires_in", "token_type"]
    assert body["expires_in"] == ACCESS_LIFETIME_SECONDS
    assert body["token_type"] == "bearer"
    claims = decode_token(body["access_token"])
    assert (claims.user_id, claims.role) == (database.user_id, "operator")

    morsel = _refresh_cookie_morsel(rotated)
    _assert_cookie_attributes(morsel)
    successor_id, successor_secret = parse_refresh_cookie(morsel.value)
    assert successor_id != presented_id

    rows = await _sessions(database)
    assert [row.id for row in rows] == [presented_id, successor_id]
    presented, successor = rows
    assert presented.revoked_at is not None
    assert successor.revoked_at is None
    assert successor.user_id == database.user_id
    assert successor.user_agent == USER_AGENT
    assert successor.ip == SESSION_IP
    assert successor.expires_at - successor.issued_at == REFRESH_TTL
    assert verify_password(successor_secret, successor.refresh_hash) is True

    replayed = await _post_refresh(app, cookie)
    assert replayed.status_code == 401
    assert replayed.json() == {
        "error": {
            "code": "unauthorized",
            "message": INVALID_SESSION_MESSAGE,
            "details": {},
        }
    }
    assert [row.id for row in await _sessions(database)] == [presented_id, successor_id]

    # The refusal left the successor untouched: its own cookie still rotates.
    again = await _post_refresh(app, morsel.value)
    assert again.status_code == 200
    rows = await _sessions(database)
    assert len(rows) == 3
    assert rows[1].revoked_at is not None
    assert rows[2].revoked_at is None


async def test_refresh_with_a_wrong_secret_is_refused_without_revoking(
    database: _Database,
) -> None:
    """A cookie naming a live row with the wrong secret answers 401 and mints nothing."""
    app = _build_app(database.factory)
    session_id, cookie = await _open_session(database)
    cookie_session_id, _secret = parse_refresh_cookie(cookie)
    assert cookie_session_id == session_id

    refused = await _post_refresh(app, format_refresh_cookie(session_id, secrets.token_urlsafe(32)))

    assert refused.status_code == 401
    assert refused.json()["error"]["code"] == "unauthorized"
    assert refused.json()["error"]["message"] == INVALID_SESSION_MESSAGE
    rows = await _sessions(database)
    assert [row.id for row in rows] == [session_id]
    assert rows[0].revoked_at is None


async def test_two_concurrent_refreshes_of_one_cookie_mint_exactly_one_successor(
    database: _Database,
) -> None:
    """The same cookie presented twice at once: one 200, one 401, one successor row.

    Both requests are in flight on the one event loop before either has written anything —
    each has its own database session and connection — so a rotation whose claim on the
    presented row is not conditional on ``revoked_at IS NULL`` lets both read a live row,
    both insert a successor and both answer 200.
    """
    app = _build_app(database.factory)
    presented_id, cookie = await _open_session(database)

    first, second = await asyncio.gather(
        _post_refresh(app, cookie),
        _post_refresh(app, cookie),
    )

    statuses = sorted([first.status_code, second.status_code])
    assert statuses == [200, 401], (
        f"expected one rotation and one refusal, got {statuses}: "
        f"{[response.text for response in (first, second)]}"
    )
    refused = second if first.status_code == 200 else first
    assert refused.json()["error"]["code"] == "unauthorized"
    assert refused.json()["error"]["message"] == INVALID_SESSION_MESSAGE

    rows = await _sessions(database)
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
    database: _Database,
) -> None:
    """Login returns the token pair, persists one session and stamps ``last_login_at``."""
    app = _build_app(database.factory)
    before = datetime.now(tz=UTC)

    response = await _post_login(app)

    assert response.status_code == 200
    body = response.json()
    assert list(body) == ["access_token", "expires_in", "token_type"]
    assert body["expires_in"] == ACCESS_LIFETIME_SECONDS
    assert body["token_type"] == "bearer"
    claims = decode_token(body["access_token"])
    assert (claims.user_id, claims.role) == (database.user_id, "operator")

    morsel = _refresh_cookie_morsel(response)
    _assert_cookie_attributes(morsel)
    session_id, secret = parse_refresh_cookie(morsel.value)

    rows = await _sessions(database)
    assert [row.id for row in rows] == [session_id]
    row = rows[0]
    assert row.revoked_at is None
    assert row.user_agent == USER_AGENT
    assert row.ip == TRANSPORT_IP
    assert row.expires_at - row.issued_at == REFRESH_TTL
    assert verify_password(secret, row.refresh_hash) is True

    async with database.factory() as session:
        user = await session.get(User, database.user_id)
        assert user is not None
        assert user.last_login_at is not None
        assert before - timedelta(seconds=1) <= user.last_login_at <= datetime.now(tz=UTC)


async def test_logout_revokes_the_presented_session_and_is_idempotent(
    database: _Database,
) -> None:
    """Logout revokes the row, clears the cookie and answers 204 on every later call."""
    app = _build_app(database.factory)
    login = await _post_login(app)
    access_token = login.json()["access_token"]
    cookie = _refresh_cookie_morsel(login).value
    session_id, _secret = parse_refresh_cookie(cookie)

    first = await _post_logout(app, access_token=access_token, cookie_value=cookie)

    assert first.status_code == 204
    assert first.content == b""
    cleared = _refresh_cookie_morsel(first)
    assert cleared.value == ""
    assert cleared["max-age"] == "0"
    rows = await _sessions(database)
    assert [row.id for row in rows] == [session_id]
    assert rows[0].revoked_at is not None

    # A second logout with the same (now revoked) cookie and a third with no cookie at all
    # both answer 204: the route is idempotent in the cookie's state.
    second = await _post_logout(app, access_token=access_token, cookie_value=cookie)
    assert second.status_code == 204
    third = await _post_logout(app, access_token=access_token, cookie_value=None)
    assert third.status_code == 204
    assert [row.id for row in await _sessions(database)] == [session_id]

    # The revoked session no longer rotates, and logout without a bearer token is refused.
    refused = await _post_refresh(app, cookie)
    assert refused.status_code == 401
    assert refused.json()["error"]["message"] == INVALID_SESSION_MESSAGE
    unauthenticated = await _post_logout(app, access_token=None, cookie_value=cookie)
    assert unauthenticated.status_code == 401
    assert unauthenticated.json()["error"]["code"] == "unauthorized"
