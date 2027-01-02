"""Unit tests for ``app.api.routes_auth``: refresh refusal, replay claim and password off the loop.

The auth router owns its own reads and writes, so these tests drive the real router, the
real ``app.api.deps`` session dependency and the real ``app.security`` helpers over ASGI,
replacing only the database: ``get_session`` is overridden with a stub session that answers
the two statement shapes ``refresh`` issues (its one SELECT and its guarded UPDATE) and
records every statement it is handed. That is what lets each refusal be held to its whole
contract without a database:

* **Every unusable cookie answers the same 401 and writes nothing.** A missing cookie, a
  malformed one, a cookie naming no row, a revoked row, an expired row, a wrong secret and a
  deactivated account each answer ``401`` with code ``unauthorized`` and the fixed wording
  the contract publishes, and none of them reaches the rotation's UPDATE, inserts a session
  row or commits (plan 0.7.2: "a revoked or expired row fails verification").
* **The rotation claims the presented row before minting its successor.** A rotation issues
  exactly two statements — the SELECT and ``UPDATE sessions SET revoked_at=:now WHERE
  sessions.id = :id AND sessions.revoked_at IS NULL RETURNING sessions.id`` — in that order,
  and only a claim that returned the row lets the successor be inserted. A claim that
  matched no row (two concurrent rotations of one cookie: the loser) is refused with
  ``replayed session``, inserts nothing and commits nothing.
* **A refusal logs the reason and the session id and nothing else** — never the cookie
  value, the secret or the stored hash (plan 0.14.2).

The suite also holds the argon2id work to plan 0.14.1's "no blocking calls on the event
loop": every request-path hash and verify is wrapped, records the thread it ran on, and
proves the event loop kept running while it did — the wrapper hands a coroutine to the loop
from its worker thread and waits for it, which can only succeed when the hash is not on the
loop's own thread.

The argon2id digest the live rows carry is built once for the module: each verification
costs tens of milliseconds of real argon2 work, so it is shared rather than rebuilt per test.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from sqlalchemy import Select, Update

import app.api.deps as deps_module
import app.settings as settings_module
from app.api import routes_auth
from app.db.models import Session as SessionRow
from app.db.models import User
from app.db.session import get_session
from app.schemas.common import AppError
from app.security import jwt as jwt_module
from app.security.jwt import (
    REFRESH_COOKIE_NAME,
    decode_token,
    format_refresh_cookie,
    parse_refresh_cookie,
)
from app.security.passwords import hash_password, verify_password
from app.security.ratelimit import Limiter

# Assembled at run time so no credential-shaped literal sits in this file; this is a test
# signing key, never a deployed secret.
SECRET = "unit-auth" + "-secret" * 8

# The one sentence a refused refresh gets, and the one a malformed cookie gets.
INVALID_SESSION_MESSAGE = "the refresh session is not valid"
INVALID_COOKIE_MESSAGE = "refresh cookie is not valid"
INVALID_CREDENTIALS_MESSAGE = "invalid email or password"

USER_ID = 7
SESSION_ID = 41
UNKNOWN_SESSION_ID = 999
# A session id past CPython's 4300-digit integer-string conversion limit: the parser must refuse
# the cookie as unauthorized rather than let ``int()`` raise an unhandled 500 out of the route.
OVERSIZED_SESSION_ID = "9" * 4301
EMAIL = "operator@fleetview.test"
USER_AGENT = "fleetview-unit-test/1.0"
CLIENT_IP = "203.0.113.7"

# The secret the presented cookie carries and the argon2id digest the live rows store.
VALID_SECRET = "the-refresh-secret-from-the-cookie"
WRONG_SECRET = "a-secret-that-was-never-issued"
ACCOUNT_PASSWORD = "correct horse battery staple"


# --------------------------------------------------------------------------- harness


async def _app_error_response(_request: Request, error: AppError) -> JSONResponse:
    """Render an ``AppError`` as the uniform envelope at its status code, as ``app.main`` does."""
    return JSONResponse(
        status_code=error.status_code,
        content=error.envelope().model_dump(mode="json"),
    )


class _Result:
    """The reads ``routes_auth`` takes from a statement's result."""

    def __init__(
        self,
        *,
        first: Any = None,
        scalar: Any = None,
    ) -> None:
        self._first = first
        self._scalar = scalar

    def first(self) -> Any:
        return self._first

    def scalars(self) -> _Result:
        """Return itself: the login lookup falls back to ``scalars().first()``."""
        return self

    def scalar_one_or_none(self) -> Any:
        return self._scalar


class _StubSession:
    """Answers the statements ``routes_auth`` issues from prepared values, and records them.

    ``found`` is what refresh's SELECT returns (a ``(session_row, user)`` pair, or ``None``
    for a row no session holds), ``user`` is what login's account lookup finds and
    ``claimed`` is what refresh's guarded UPDATE returns (the id it claimed, or ``None``
    when the guard matched no row). Any other statement shape is a defect the test wants to
    see.
    """

    def __init__(
        self,
        *,
        found: tuple[SessionRow, User] | None = None,
        user: User | None = None,
        claimed: int | None = None,
    ) -> None:
        self._found = found
        self._user = user
        self._claimed = claimed
        self.executed: list[Any] = []
        self.added: list[SessionRow] = []
        self.commits = 0
        self.rollbacks = 0

    async def execute(self, statement: Any) -> _Result:
        self.executed.append(statement)
        if isinstance(statement, Update):
            return _Result(scalar=self._claimed)
        if isinstance(statement, Select):
            return _Result(first=self._found, scalar=self._user)
        raise AssertionError(f"unexpected statement: {statement!r}")

    def add(self, row: SessionRow) -> None:
        self.added.append(row)

    async def flush(self) -> None:
        """Give each added row the identity PostgreSQL would assign it."""
        for index, row in enumerate(self.added, start=1):
            if row.id is None:
                row.id = index

    async def commit(self) -> None:
        self.commits += 1

    async def rollback(self) -> None:
        self.rollbacks += 1


def _build_app(session: _StubSession) -> FastAPI:
    """Build a FastAPI app carrying the auth router, the error handler and the stub session."""
    app = FastAPI()
    app.include_router(routes_auth.router, prefix="/api/v1")
    app.add_exception_handler(AppError, _app_error_response)
    app.dependency_overrides[get_session] = lambda: session
    return app


async def _post_refresh(app: FastAPI, cookie_value: str | None) -> httpx.Response:
    """Issue one ``POST /api/v1/auth/refresh`` presenting ``cookie_value``, if any."""
    transport = httpx.ASGITransport(app=app)
    headers = {"user-agent": USER_AGENT}
    if cookie_value is not None:
        headers["cookie"] = f"{REFRESH_COOKIE_NAME}={cookie_value}"
    async with httpx.AsyncClient(transport=transport, base_url="https://testserver") as client:
        return await client.post("/api/v1/auth/refresh", headers=headers)


async def _post_login(
    app: FastAPI,
    *,
    password: str = ACCOUNT_PASSWORD,
) -> httpx.Response:
    """Issue one ``POST /api/v1/auth/login`` for the module's account over ASGI."""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="https://testserver") as client:
        return await client.post(
            "/api/v1/auth/login",
            json={"email": EMAIL, "password": password},
            headers={"user-agent": USER_AGENT},
        )


@pytest.fixture(scope="module")
def digest() -> str:
    """The stored argon2id digest every live session row in this module carries."""
    return hash_password(VALID_SECRET)


@pytest.fixture(scope="module")
def account_digest() -> str:
    """The stored argon2id digest of the test account's password."""
    return hash_password(ACCOUNT_PASSWORD)


@pytest.fixture(autouse=True)
def _process_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind the configuration the access-token helpers read to a stub, never the environment."""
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


def _live_session(digest: str) -> tuple[SessionRow, User]:
    """Return a live session row and its active account, built for one test."""
    now = datetime.now(tz=UTC)
    user = User(
        id=USER_ID,
        email=EMAIL,
        password_hash="the-account-password-digest",
        role="operator",
        is_active=True,
    )
    row = SessionRow(
        id=SESSION_ID,
        user_id=USER_ID,
        refresh_hash=digest,
        issued_at=now - timedelta(days=1),
        expires_at=now + timedelta(days=1),
        revoked_at=None,
        user_agent=USER_AGENT,
        ip=CLIENT_IP,
    )
    return row, user


# ------------------------------------------------------------------ refresh refusals


def _refresh_case(case: str, digest: str) -> tuple[str | None, tuple[SessionRow, User] | None]:
    """Return the cookie and the row pair ``refresh`` will read for one refusal case."""
    row, user = _live_session(digest)
    now = datetime.now(tz=UTC)
    if case == "no-cookie":
        return None, None
    if case == "malformed-cookie":
        return "not-a-refresh-cookie", None
    if case == "oversized-cookie-id":
        return f"{OVERSIZED_SESSION_ID}.{VALID_SECRET}", None
    if case == "unknown-session":
        return format_refresh_cookie(UNKNOWN_SESSION_ID, VALID_SECRET), None
    if case == "revoked-session":
        row.revoked_at = now - timedelta(minutes=1)
        return format_refresh_cookie(row.id, VALID_SECRET), (row, user)
    if case == "expired-session":
        row.expires_at = now - timedelta(seconds=1)
        return format_refresh_cookie(row.id, VALID_SECRET), (row, user)
    if case == "wrong-secret":
        return format_refresh_cookie(row.id, WRONG_SECRET), (row, user)
    if case == "deactivated-account":
        user.is_active = False
        return format_refresh_cookie(row.id, VALID_SECRET), (row, user)
    raise AssertionError(f"unknown case {case!r}")


@pytest.mark.parametrize(
    ("case", "message"),
    [
        ("no-cookie", INVALID_SESSION_MESSAGE),
        ("malformed-cookie", INVALID_COOKIE_MESSAGE),
        ("oversized-cookie-id", INVALID_COOKIE_MESSAGE),
        ("unknown-session", INVALID_SESSION_MESSAGE),
        ("revoked-session", INVALID_SESSION_MESSAGE),
        ("expired-session", INVALID_SESSION_MESSAGE),
        ("wrong-secret", INVALID_SESSION_MESSAGE),
        ("deactivated-account", INVALID_SESSION_MESSAGE),
    ],
)
async def test_refresh_refuses_every_unusable_cookie_and_writes_nothing(
    case: str, message: str, digest: str
) -> None:
    """Each unusable cookie answers 401 ``unauthorized`` and reaches no write."""
    cookie, found = _refresh_case(case, digest)
    revoked_before = None if found is None else found[0].revoked_at
    stub = _StubSession(found=found)
    app = _build_app(stub)

    response = await _post_refresh(app, cookie)

    assert response.status_code == 401
    assert response.json() == {"error": {"code": "unauthorized", "message": message, "details": {}}}
    # No cookie and a malformed or oversized-id one are refused before any statement runs;
    # every other case reads the row once and stops. None of them issues the rotation's UPDATE
    # or an INSERT, and the row is left exactly as it was found.
    expected_statements = (
        0 if case in {"no-cookie", "malformed-cookie", "oversized-cookie-id"} else 1
    )
    assert len(stub.executed) == expected_statements
    assert all(isinstance(statement, Select) for statement in stub.executed)
    assert stub.added == []
    assert stub.commits == 0
    if found is not None:
        assert found[0].revoked_at == revoked_before


async def test_refresh_claims_the_presented_row_before_inserting_its_successor(
    digest: str,
) -> None:
    """A live cookie rotates through one guarded UPDATE, and only then inserts a successor."""
    row, user = _live_session(digest)
    stub = _StubSession(found=(row, user), claimed=row.id)
    app = _build_app(stub)

    response = await _post_refresh(app, format_refresh_cookie(row.id, VALID_SECRET))

    assert response.status_code == 200
    assert [type(statement) for statement in stub.executed] == [Select, Update]
    assert str(stub.executed[1]) == (
        "UPDATE sessions SET revoked_at=:revoked_at "
        "WHERE sessions.id = :id_1 AND sessions.revoked_at IS NULL "
        "RETURNING sessions.id"
    )
    assert len(stub.added) == 1
    successor = stub.added[0]
    assert successor.id is not None
    assert successor.user_id == USER_ID
    assert successor.user_agent == USER_AGENT
    assert successor.ip == CLIENT_IP
    assert stub.commits == 1

    body = response.json()
    claims = decode_token(body["access_token"])
    assert (claims.user_id, claims.role) == (USER_ID, "operator")
    cookie = response.headers["set-cookie"]
    assert cookie.startswith(f"{REFRESH_COOKIE_NAME}=")
    value = cookie.split(";", 1)[0].split("=", 1)[1]
    successor_id, successor_secret = parse_refresh_cookie(value)
    assert successor_id == successor.id
    assert successor.refresh_hash is not None
    assert successor.refresh_hash != successor_secret
    assert verify_password(successor_secret, successor.refresh_hash) is True


async def test_refresh_refuses_a_cookie_whose_guarded_claim_matched_no_row(
    digest: str, caplog: pytest.LogCaptureFixture
) -> None:
    """The loser of two concurrent rotations claims nothing, is refused and inserts nothing."""
    row, user = _live_session(digest)
    stub = _StubSession(found=(row, user), claimed=None)
    app = _build_app(stub)

    with caplog.at_level(logging.INFO, logger=routes_auth.__name__):
        response = await _post_refresh(app, format_refresh_cookie(row.id, VALID_SECRET))

    assert response.status_code == 401
    assert response.json() == {
        "error": {
            "code": "unauthorized",
            "message": INVALID_SESSION_MESSAGE,
            "details": {},
        }
    }
    assert [type(statement) for statement in stub.executed] == [Select, Update]
    assert stub.added == []
    assert stub.commits == 0
    assert row.revoked_at is None
    assert any(
        record.getMessage() == f"refresh refused: reason=replayed session session_id={row.id}"
        for record in caplog.records
    )


async def test_a_refused_refresh_logs_only_the_reason_and_the_session_id(
    digest: str, caplog: pytest.LogCaptureFixture
) -> None:
    """The refusal log names the reason and the session id, never the cookie, secret or hash."""
    row, user = _live_session(digest)
    stub = _StubSession(found=(row, user))
    app = _build_app(stub)
    cookie = format_refresh_cookie(row.id, WRONG_SECRET)

    with caplog.at_level(logging.INFO, logger=routes_auth.__name__):
        response = await _post_refresh(app, cookie)

    assert response.status_code == 401
    messages = [record.getMessage() for record in caplog.records]
    assert f"refresh refused: reason=cookie does not match session_id={row.id}" in messages
    joined = " ".join(messages)
    assert WRONG_SECRET not in joined
    assert VALID_SECRET not in joined
    assert cookie not in joined
    assert digest not in joined


# ------------------------------------------------------ argon2id off the event loop


async def _tick(ticks: list[int]) -> None:
    """Run on the event loop: proof that the loop was free while argon2 worked."""
    ticks.append(len(ticks) + 1)


def _record_off_loop(
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    recorded: list[tuple[str, int, tuple[Any, ...]]],
    ticks: list[int],
) -> None:
    """Wrap ``routes_auth.<name>`` so each call records its thread and proves the loop ran.

    The wrapper runs on whichever thread the route invokes the function on. It records that
    thread's identity, then hands a coroutine to the event loop and waits for the loop to run
    it: the handshake can only complete while the argon2id call is off the loop's own thread,
    because a loop blocked inside the call could never run the coroutine being waited on. The
    wait is bounded so a regression that put the call back on the loop fails the test instead
    of hanging the run.
    """
    loop = asyncio.get_running_loop()
    loop_thread = threading.get_ident()
    original = getattr(routes_auth, name)

    def wrapper(*args: Any) -> Any:
        recorded.append((name, threading.get_ident(), args))
        if threading.get_ident() == loop_thread:
            raise AssertionError(f"{name} was called on the event-loop thread")
        asyncio.run_coroutine_threadsafe(_tick(ticks), loop).result(timeout=5)
        return original(*args)

    monkeypatch.setattr(routes_auth, name, wrapper)


async def test_login_hands_both_argon2_calls_to_a_worker_thread(
    account_digest: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Login verifies the password and hashes the new secret off the event-loop thread."""
    loop_thread = threading.get_ident()
    recorded: list[tuple[str, int, tuple[Any, ...]]] = []
    ticks: list[int] = []
    _record_off_loop(monkeypatch, "verify_password", recorded, ticks)
    _record_off_loop(monkeypatch, "hash_password", recorded, ticks)
    user = User(
        id=USER_ID,
        email=EMAIL,
        password_hash=account_digest,
        role="operator",
        is_active=True,
    )
    stub = _StubSession(user=user)
    app = _build_app(stub)

    response = await _post_login(app)

    assert response.status_code == 200
    assert [name for name, _ident, _args in recorded] == ["verify_password", "hash_password"]
    assert all(ident != loop_thread for _name, ident, _args in recorded)
    assert recorded[0][2] == (ACCOUNT_PASSWORD, account_digest)
    # Each argon2id call let the loop run a coroutine while it worked, in call order.
    assert ticks == [1, 2]
    assert len(stub.added) == 1
    assert user.last_login_at is not None
    _successor_id, successor_secret = parse_refresh_cookie(
        response.headers["set-cookie"].split(";", 1)[0].split("=", 1)[1]
    )
    assert verify_password(successor_secret, stub.added[0].refresh_hash) is True


async def test_login_spends_the_argon2_work_for_an_unknown_address_off_the_event_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The timing-equalising verification for an unknown address also runs in a thread."""
    loop_thread = threading.get_ident()
    recorded: list[tuple[str, int, tuple[Any, ...]]] = []
    ticks: list[int] = []
    _record_off_loop(monkeypatch, "verify_password", recorded, ticks)
    stub = _StubSession(user=None)
    app = _build_app(stub)

    response = await _post_login(app)

    assert response.status_code == 401
    assert response.json()["error"] == {
        "code": "unauthorized",
        "message": INVALID_CREDENTIALS_MESSAGE,
        "details": {},
    }
    assert [name for name, _ident, _args in recorded] == ["verify_password"]
    assert all(ident != loop_thread for _name, ident, _args in recorded)
    assert recorded[0][2] == (ACCOUNT_PASSWORD, routes_auth._ABSENT_ACCOUNT_DIGEST)
    assert ticks == [1]
    assert stub.added == []
    assert stub.commits == 0


async def test_refresh_hands_both_argon2_calls_to_a_worker_thread(
    digest: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refresh verifies the presented secret and hashes the successor's off the event loop."""
    loop_thread = threading.get_ident()
    recorded: list[tuple[str, int, tuple[Any, ...]]] = []
    ticks: list[int] = []
    _record_off_loop(monkeypatch, "verify_password", recorded, ticks)
    _record_off_loop(monkeypatch, "hash_password", recorded, ticks)
    row, user = _live_session(digest)
    stub = _StubSession(found=(row, user), claimed=row.id)
    app = _build_app(stub)

    response = await _post_refresh(app, format_refresh_cookie(row.id, VALID_SECRET))

    assert response.status_code == 200
    assert [name for name, _ident, _args in recorded] == ["verify_password", "hash_password"]
    assert all(ident != loop_thread for _name, ident, _args in recorded)
    assert recorded[0][2] == (VALID_SECRET, digest)
    assert ticks == [1, 2]
