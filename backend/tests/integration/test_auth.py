"""Integration proof of the authentication surface: sessions, roles and the users API.

What is asserted here is the HTTP surface of plan 0.7.3's authentication and account
routes, against the application's own routers, dependencies, schemas and SQL over a real
PostgreSQL 17 built by the real migrations:

* **0.7.3 endpoints.** ``POST /api/v1/auth/login``, ``POST /api/v1/auth/refresh``,
  ``POST /api/v1/auth/logout``, ``GET /api/v1/auth/me``, ``GET /api/v1/users``,
  ``POST /api/v1/users``, ``PATCH /api/v1/users/{id}`` — plus the role column of every
  other dashboard route, asserted over the application's published route table so a route
  added without a role dependency fails this module.
* **0.4.5 session rules.** A 15-minute access token (``expires_in == 900``), a 7-day
  refresh credential as an ``HttpOnly``, ``SameSite=Lax``, ``Secure`` cookie, one
  ``sessions`` row per refresh credential hashed with argon2id, rotation that revokes the
  presented row and mints its successor, a replayed cookie refused without disturbing the
  live session, and logout that revokes the row, clears the cookie, voids the caller's
  outstanding single-use tickets and closes their dashboard sockets.
* **0.4.7 exposure rule.** No password hash, plaintext password, refresh secret, access
  token or agent token can reach a response body: the response models are the only
  serialisation path, and every test that reads one asserts its key set exactly.
* **0.7.3 rate limits.** Five login attempts per minute per client address pass and the
  sixth answers ``429 rate_limited`` with a ``Retry-After`` header, driven by the injected
  ``clock`` fixture so the window is never a function of wall time.
* **0.3.3/0.14.1 store outage.** While PostgreSQL is unreachable, ``POST /auth/login`` and
  ``POST /auth/refresh`` answer ``503 storage_unavailable`` in the uniform envelope rather
  than ``500 internal_error``; a non-connectivity defect from the same session still
  propagates unchanged, and a wrong password still answers ``401 unauthorized``.
* **0.14.2 quality gates.** ``app/security`` and ``app/api``: this module exercises the
  cookie attributes, the rotation persistence, the ``403``-versus-``401`` distinction and
  the ``429`` that the unit suite cannot reach.

**How the HTTP is exercised.** Every request goes through FastAPI's own transport:
``httpx.AsyncClient(transport=ASGITransport(app=...))`` from the ``client`` fixture, inside
the application's lifespan, so the real routers, dependencies (including the rate-limit
bucket), error handlers and the uniform envelope all run. **No store other than PostgreSQL
is contacted**: no InfluxDB, no SMTP relay, no Slack receiver and no agent control channel
is needed or reached by any test here. The only rows this module reads directly are
``users`` and ``sessions``, through the same session the application's request dependency
is pointed at by ``tests/conftest.py``.

**Determinism.** Nothing waits on the wall clock: the access-token expiry case signs an
already-expired token with ``create_access_token(..., now=<past>)``, and the rate-limit
window advances the ``clock`` fixture through the ``Limiter``'s documented injectable
clock. No test depends on another test's rows — ``db_clean`` truncates every application
table before each database-backed test.

**Three documented divergences from the brief this module was written against**, each
recorded where the product's own contract says otherwise. None of them is edited here:
the routes use the response models and the refusal the plan publishes.

1. *A deactivated account's login is ``401 unauthorized``, not ``403 forbidden``.*
   ``app/api/routes_auth.py`` gives an unknown address, a wrong password and a deactivated
   account one answer with one message so the form is not an account-enumeration oracle;
   the refusal is asserted as implemented, and its message is compared against the
   wrong-password message. A deactivated account's *existing* access token is ``403
   forbidden``, which is ``app.api.deps.get_current_user``'s answer for a real identity
   whose account is not allowed to act.
2. *``GET /api/v1/users`` rows carry six keys, not five.* ``UserRead`` publishes
   ``id, email, role, is_active, created_at, last_login_at`` — ``created_at`` is a
   ``users`` column of plan 0.7.2 that the response model declares, so the exact key set
   asserted here is the model's.
3. *A duplicate email answers ``409`` with ``error.code == "conflict"``*, which is the
   code ``app/schemas/common.py`` publishes for a collision with existing state.

No user rules govern this folder (plan 0.12 records that none were provided).
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import httpx
import jwt as pyjwt
import pytest
import sqlalchemy as sa
from fastapi import FastAPI
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api import deps, routes_auth
from app.db.models import Session as SessionRow
from app.db.models import User
from app.db.session import get_session
from app.schemas.common import AppError, ErrorCode
from app.security import jwt as jwt_security
from app.security.passwords import verify_password
from app.security.ratelimit import Limiter
from app.security.tickets import TicketResource, tickets
from app.services import realtime
from tests.conftest import FakeWebSocket, login, refresh_cookie

pytestmark = pytest.mark.integration

# --------------------------------------------------------------------------------------
# Fixed values. Every credential-shaped string is unmistakably a test value: it carries
# the ``test-`` prefix and the words ``not-a-real``, so a reviewer and a secret scanner
# can both tell it from a deployment credential.
# --------------------------------------------------------------------------------------

#: The password every account this module signs in as is created with.
PASSWORD = "test-user-password-not-a-real-one-2026"

#: The password a ``PATCH /users/{id}`` case rotates an account to.
NEW_PASSWORD = "test-rotated-password-not-a-real-one"

#: A password that matches no account here: the refusal every login case compares against.
WRONG_PASSWORD = "test-wrong-password-not-a-real-one"

#: A password one character short of the schema's twelve-character floor.
SHORT_PASSWORD = "too-short"

#: A signing key this process does not hold: a token signed with it must be refused.
FOREIGN_SECRET = "test-foreign-signing-key-not-a-real-value"

#: A host id of the shape plan 0.7.2 fixes (26 Crockford characters). No test here creates
#: a host: the role matrix only needs an id the routes accept, and ``404`` is the answer a
#: well-formed id naming no row gets, which is what proves the role gate ran first.
HOST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7F"

#: A Docker container id of the 12 lower-case hexadecimal characters the allowlist accepts.
CONTAINER_ID = "a" * 12

#: The header a dashboard client presents its access token in.
_BEARER = "Authorization"


def _bearer(token: str) -> dict[str, str]:
    """Return the ``Authorization`` header a dashboard client sends."""
    return {_BEARER: f"Bearer {token}"}


def _refresh_headers(cookie_value: str) -> dict[str, str]:
    """Return the ``Cookie`` header presenting ``cookie_value`` as the refresh cookie.

    Stated per request rather than left to the HTTP client's cookie jar: these tests
    present a *specific* cookie (the rotated one, the replayed one) and a jar that
    accumulated earlier responses would silently replace it.
    """
    return {"Cookie": f"{deps.REFRESH_COOKIE_NAME}={cookie_value}"}


def assert_error(response: httpx.Response, status: int, code: str) -> dict[str, Any]:
    """Assert ``response`` is ``status`` in the uniform envelope, and return its error.

    The envelope of plan 0.7.3 is ``{"error": {"code", "message", "details"}}``: the code
    is one of the machine-readable members of :class:`app.schemas.common.ErrorCode`, the
    message is non-empty fixed text and ``details`` is always an object. Every refusal
    this module asserts goes through here, so no test accepts a bare status code.
    """
    assert response.status_code == status, (
        f"expected HTTP {status}, got {response.status_code}: {response.text}"
    )
    body = response.json()
    assert set(body) == {"error"}, f"the error body carries one envelope key: {body}"
    error = body["error"]
    assert set(error) == {"code", "message", "details"}, f"unexpected envelope shape: {error}"
    assert error["code"] == code, f"expected code {code!r}, got {error['code']!r}"
    assert isinstance(error["message"], str) and error["message"], "message must be non-empty"
    assert isinstance(error["details"], dict), "details must be an object"
    return error


def _refresh_set_cookie(response: httpx.Response) -> str:
    """Return the raw ``Set-Cookie`` header that carries the refresh cookie."""
    name = deps.REFRESH_COOKIE_NAME
    matches = [
        value for value in response.headers.get_list("set-cookie") if value.startswith(f"{name}=")
    ]
    assert len(matches) == 1, f"expected exactly one {name} Set-Cookie header, got {matches!r}"
    return matches[0]


def _refresh_secret(cookie_value: str) -> str:
    """Return the secret half of a refresh cookie, read by the product's own parser."""
    _session_id, secret = jwt_security.parse_refresh_cookie(cookie_value)
    return secret


async def _login(client: httpx.AsyncClient, email: str, password: str) -> httpx.Response:
    """Post the login route and leave the client's cookie jar empty.

    The conftest :func:`tests.conftest.login` issues the request; the jar is then cleared
    because every case here states the cookie it presents (see :func:`_refresh_headers`),
    and a Secure cookie stored from an earlier response would otherwise ride along on
    the next request without the test saying so.
    """
    response = await login(client, email, password)
    client.cookies.clear()
    return response


async def _refresh(client: httpx.AsyncClient, cookie_value: str) -> httpx.Response:
    """Post the refresh route presenting exactly ``cookie_value``."""
    response = await client.post("/api/v1/auth/refresh", headers=_refresh_headers(cookie_value))
    client.cookies.clear()
    return response


async def _session_rows(session: AsyncSession, user: User) -> list[SessionRow]:
    """Return every ``sessions`` row of ``user``, oldest first, read from the database.

    ``populate_existing`` makes the statement overwrite whatever the shared session holds
    in its identity map, so a rotation's revoke written by a route is what the assertion
    reads rather than the snapshot the test loaded a moment earlier.
    """
    statement = (
        select(SessionRow)
        .where(SessionRow.user_id == user.id)
        .order_by(SessionRow.id)
        .execution_options(populate_existing=True)
    )
    return list((await session.execute(statement)).scalars().all())


async def _stored_user(session: AsyncSession, user_id: int) -> User:
    """Return the ``users`` row of ``user_id`` re-read from the database."""
    statement = select(User).where(User.id == user_id).execution_options(populate_existing=True)
    found = (await session.execute(statement)).scalar_one()
    return found


# --------------------------------------------------------------------------------------
# The role matrix: every dashboard route the application publishes, with the minimum role
# it requires. The templates are the OpenAPI path templates, so the completeness case
# below compares this table against ``app.openapi()`` directly.
# --------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class RoleCase:
    """One dashboard route and the minimum role its dependency admits.

    ``template`` is the path exactly as the application publishes it; ``role`` is the
    minimum of :data:`app.api.deps.ROLE_RANK`, so ``admin`` admits only an admin,
    ``operator`` an operator or an admin, and ``viewer`` any authenticated caller.
    """

    method: str
    template: str
    role: str


ADMIN_CASES: tuple[RoleCase, ...] = (
    RoleCase("GET", "/api/v1/users", "admin"),
    RoleCase("POST", "/api/v1/users", "admin"),
    RoleCase("PATCH", "/api/v1/users/{id}", "admin"),
    RoleCase("POST", "/api/v1/hosts", "admin"),
    RoleCase("PATCH", "/api/v1/hosts/{id}", "admin"),
    RoleCase("DELETE", "/api/v1/hosts/{id}", "admin"),
    RoleCase("POST", "/api/v1/hosts/{id}/token", "admin"),
    RoleCase("POST", "/api/v1/hosts/{id}/log-sources", "admin"),
    RoleCase("PATCH", "/api/v1/hosts/{id}/log-sources/{sid}", "admin"),
    RoleCase("POST", "/api/v1/hosts/{id}/service-checks", "admin"),
    RoleCase("PATCH", "/api/v1/hosts/{id}/service-checks/{cid}", "admin"),
    RoleCase("DELETE", "/api/v1/hosts/{id}/service-checks/{cid}", "admin"),
    RoleCase("POST", "/api/v1/hosts/{id}/deployment-targets", "admin"),
    RoleCase("POST", "/api/v1/alert-rules", "admin"),
    RoleCase("PATCH", "/api/v1/alert-rules/{id}", "admin"),
    RoleCase("PUT", "/api/v1/alert-rules/{id}/overrides/{host_id}", "admin"),
    RoleCase("GET", "/api/v1/host-actions", "admin"),
    RoleCase("GET", "/api/v1/settings/channels", "admin"),
)

OPERATOR_CASES: tuple[RoleCase, ...] = (
    RoleCase("POST", "/api/v1/hosts/{id}/containers/{cid}/actions", "operator"),
    RoleCase("POST", "/api/v1/hosts/{id}/images/pull", "operator"),
    RoleCase("POST", "/api/v1/hosts/{id}/terminal/sessions", "operator"),
    RoleCase("POST", "/api/v1/hosts/{id}/probe", "operator"),
    RoleCase("POST", "/api/v1/hosts/{id}/log-sources/{sid}/read", "operator"),
    RoleCase("POST", "/api/v1/alerts/{id}/ack", "operator"),
    RoleCase("POST", "/api/v1/alerts/{id}/resolve", "operator"),
    RoleCase("POST", "/api/v1/alerts/{id}/silence", "operator"),
    RoleCase("POST", "/api/v1/deployments", "operator"),
    RoleCase("POST", "/api/v1/deployments/{id}/rollback", "operator"),
)

VIEWER_CASES: tuple[RoleCase, ...] = (
    RoleCase("GET", "/api/v1/hosts", "viewer"),
    RoleCase("GET", "/api/v1/hosts/{id}", "viewer"),
    RoleCase("GET", "/api/v1/hosts/{id}/containers", "viewer"),
    RoleCase("GET", "/api/v1/hosts/{id}/deployment-targets", "viewer"),
    RoleCase("GET", "/api/v1/hosts/{id}/log-sources", "viewer"),
    RoleCase("GET", "/api/v1/hosts/{id}/service-checks", "viewer"),
    RoleCase("GET", "/api/v1/hosts/{id}/metrics", "viewer"),
    RoleCase("GET", "/api/v1/deployments", "viewer"),
    RoleCase("GET", "/api/v1/alert-rules", "viewer"),
    RoleCase("GET", "/api/v1/alerts", "viewer"),
    RoleCase("GET", "/api/v1/incidents", "viewer"),
    RoleCase("GET", "/api/v1/logs", "viewer"),
    RoleCase("GET", "/api/v1/reports/sla", "viewer"),
    RoleCase("GET", "/api/v1/services", "viewer"),
    RoleCase("GET", "/api/v1/services/{service_id}/health", "viewer"),
    RoleCase("GET", "/api/v1/system/health", "viewer"),
    RoleCase("GET", "/api/v1/topology", "viewer"),
    RoleCase("GET", "/api/v1/uptime", "viewer"),
)

#: Every role-gated dashboard route.
ROLE_MATRIX: tuple[RoleCase, ...] = ADMIN_CASES + OPERATOR_CASES + VIEWER_CASES

#: Routes that require a signed-in caller but name no minimum role (plan 0.7.3's
#: ``session`` and ``any`` rows): the caller's own identity, the sign-out call, and the
#: ticket mint, whose role check depends on the surface named in its body.
AUTHENTICATED_ONLY: tuple[tuple[str, str], ...] = (
    ("GET", "/api/v1/auth/me"),
    ("POST", "/api/v1/auth/logout"),
    ("POST", "/api/v1/stream/tickets"),
)

#: The two routes a caller with no credential at all may reach.
PUBLIC: tuple[tuple[str, str], ...] = (
    ("POST", "/api/v1/auth/login"),
    ("POST", "/api/v1/auth/refresh"),
)

#: The role each route's minimum falls below, in rank order.
_ROLES_BELOW: dict[str, tuple[str, ...]] = {
    "admin": ("operator", "viewer"),
    "operator": ("viewer",),
    "viewer": (),
}

_ROLES: tuple[str, ...] = ("admin", "operator", "viewer")


def _request_path(template: str) -> str:
    """Return the path to request for an OpenAPI template, placeholders filled in.

    ``{id}`` names a host on the ``/hosts`` collection and a row id on ``/users``,
    ``/alerts`` and ``/deployments``; the other placeholders are row ids. Every value is
    well formed for its route and names no row, so a role check that admits the caller
    ends in the route's own ``404`` (or its ``422`` for a missing body) rather than in a
    validation refusal that would say nothing about the role gate.
    """
    segments = template.split("/")
    filled: list[str] = []
    for index, segment in enumerate(segments):
        if segment == "{id}":
            owner = segments[index - 1] if index else ""
            filled.append(HOST_ID if owner == "hosts" else "1")
        elif segment == "{host_id}":
            filled.append(HOST_ID)
        elif segment == "{cid}":
            filled.append(CONTAINER_ID)
        elif segment in {"{sid}", "{service_id}"}:
            filled.append("1")
        else:
            filled.append(segment)
    return "/".join(filled)


async def _send(
    client: httpx.AsyncClient,
    method: str,
    template: str,
    *,
    headers: dict[str, str] | None = None,
) -> httpx.Response:
    """Issue one request for ``template``, with an empty JSON body where one is read.

    An empty object is the cheapest body that names no field: a route whose dependency
    admits the caller answers its own ``422`` for the missing fields, and no request in
    the matrix can write a row.
    """
    payload: dict[str, Any] | None = {} if method in {"POST", "PATCH", "PUT"} else None
    return await client.request(
        method, _request_path(template), headers=headers or {}, json=payload
    )


# --------------------------------------------------------------------------------------
# Login, refresh, logout and the caller's own identity (plan 0.7.3, plan 0.4.5)
# --------------------------------------------------------------------------------------


async def test_login_answers_a_fifteen_minute_access_token_for_the_caller(
    client: httpx.AsyncClient, make_user: Any
) -> None:
    """A valid password answers ``{access_token, expires_in}`` for the account it names."""
    user = await make_user("operator", email="signed-in@example.test", password=PASSWORD)

    response = await _login(client, user.email, PASSWORD)

    assert response.status_code == 200, response.text
    body = response.json()
    assert set(body) == {"access_token", "expires_in"}, "the body publishes exactly two keys"
    assert body["expires_in"] == 900, "plan 0.4.5 fixes the access lifetime at 15 minutes"
    assert body["expires_in"] == int(jwt_security.ACCESS_TTL.total_seconds())

    claims = jwt_security.decode_token(body["access_token"])
    assert claims.user_id == user.id
    assert claims.role == "operator"
    assert claims.expires_at - claims.issued_at == jwt_security.ACCESS_TTL
    assert user.password_hash not in response.text, "no digest may reach a response body"


async def test_login_sets_an_httponly_lax_secure_refresh_cookie_outside_the_body(
    client: httpx.AsyncClient, make_user: Any
) -> None:
    """The refresh credential travels only in a hardened cookie, never in the JSON body."""
    user = await make_user("operator", email="cookie-check@example.test", password=PASSWORD)

    response = await _login(client, user.email, PASSWORD)
    assert response.status_code == 200, response.text

    cookie = _refresh_set_cookie(response)
    attributes = cookie.lower()
    assert "httponly" in attributes, f"the refresh cookie must be HttpOnly: {cookie}"
    assert "samesite=lax" in attributes, f"the refresh cookie must be SameSite=Lax: {cookie}"
    assert "secure" in attributes, f"the refresh cookie must be Secure: {cookie}"
    assert "path=/" in attributes, f"the cookie must reach every browser socket: {cookie}"

    value = refresh_cookie(response)
    assert value is not None, f"no {deps.REFRESH_COOKIE_NAME} cookie was set"
    assert value not in response.text, "the cookie value must not appear in the body"
    assert _refresh_secret(value) not in response.text
    assert set(response.json()) == {"access_token", "expires_in"}


async def test_a_wrong_password_and_an_unknown_address_read_identically(
    client: httpx.AsyncClient, make_user: Any
) -> None:
    """The login form is not an account-enumeration oracle: one status, one message."""
    user = await make_user("operator", email="known@example.test", password=PASSWORD)

    wrong_password = await _login(client, user.email, WRONG_PASSWORD)
    unknown_address = await _login(client, "nobody@example.test", PASSWORD)

    wrong_error = assert_error(wrong_password, 401, ErrorCode.unauthorized)
    unknown_error = assert_error(unknown_address, 401, ErrorCode.unauthorized)
    assert wrong_error["message"] == unknown_error["message"], (
        "a wrong password and an unknown address must answer with the same sentence"
    )
    assert wrong_error["details"] == unknown_error["details"]


async def test_login_persists_a_session_row_holding_an_argon2id_digest(
    client: httpx.AsyncClient, make_user: Any, db_session: AsyncSession
) -> None:
    """One ``sessions`` row, live, seven days long, holding only a digest of the secret."""
    user = await make_user("operator", email="session-row@example.test", password=PASSWORD)

    response = await _login(client, user.email, PASSWORD)
    assert response.status_code == 200, response.text
    cookie_value = refresh_cookie(response)
    assert cookie_value is not None
    secret = _refresh_secret(cookie_value)

    rows = await _session_rows(db_session, user)
    assert len(rows) == 1, f"a login opens exactly one session row: {rows}"
    row = rows[0]
    assert row.revoked_at is None, "a freshly opened session is live"
    assert row.expires_at - row.issued_at == jwt_security.REFRESH_TTL
    assert row.expires_at - row.issued_at == timedelta(days=7)
    assert row.refresh_hash.startswith("$argon2id$"), (
        "sessions.refresh_hash holds an argon2id encoding of the refresh secret"
    )
    assert secret not in row.refresh_hash, "the plaintext secret must not be stored"
    for column in (row.refresh_hash, row.user_agent, row.ip):
        assert column is None or secret not in column, "the secret appears in the row"


async def test_refresh_rotates_the_session_row_and_mints_a_new_cookie(
    client: httpx.AsyncClient, make_user: Any, db_session: AsyncSession
) -> None:
    """A rotation revokes the presented row, inserts its successor and re-cookies."""
    user = await make_user("operator", email="rotation@example.test", password=PASSWORD)
    signed_in = await _login(client, user.email, PASSWORD)
    assert signed_in.status_code == 200, signed_in.text
    presented = refresh_cookie(signed_in)
    assert presented is not None
    presented_secret = _refresh_secret(presented)

    rotated = await _refresh(client, presented)

    assert rotated.status_code == 200, rotated.text
    assert set(rotated.json()) == {"access_token", "expires_in"}
    successor = refresh_cookie(rotated)
    assert successor is not None and successor != presented, "a rotation sets a new cookie"
    assert _refresh_secret(successor) != presented_secret
    assert presented_secret not in rotated.text

    rows = await _session_rows(db_session, user)
    assert len(rows) == 2, f"a rotation inserts a successor beside the presented row: {rows}"
    old_row, new_row = rows
    assert old_row.revoked_at is not None, "the presented row is revoked by the rotation"
    assert new_row.revoked_at is None, "the successor row is live"
    assert new_row.refresh_hash != old_row.refresh_hash
    assert new_row.expires_at - new_row.issued_at == jwt_security.REFRESH_TTL

    claims = jwt_security.decode_token(rotated.json()["access_token"])
    assert claims.user_id == user.id and claims.role == "operator"


async def test_replaying_a_rotated_cookie_is_refused_and_leaves_the_live_session_alone(
    client: httpx.AsyncClient, make_user: Any, db_session: AsyncSession
) -> None:
    """A spent cookie cannot be replayed, and the attempt does not end the live session."""
    user = await make_user("operator", email="replay@example.test", password=PASSWORD)
    signed_in = await _login(client, user.email, PASSWORD)
    assert signed_in.status_code == 200, signed_in.text
    original = refresh_cookie(signed_in)
    assert original is not None
    rotated = await _refresh(client, original)
    assert rotated.status_code == 200, rotated.text
    successor = refresh_cookie(rotated)
    assert successor is not None

    replayed = await _refresh(client, original)

    assert_error(replayed, 401, ErrorCode.unauthorized)
    assert refresh_cookie(replayed) is None, "a refused rotation sets no cookie"

    rows = await _session_rows(db_session, user)
    assert len(rows) == 2, "a refused replay inserts nothing"
    live = [row for row in rows if row.revoked_at is None]
    assert len(live) == 1, "the successor of the legitimate rotation must stay live"
    assert live[0].refresh_hash == rows[-1].refresh_hash


# --------------------------------------------------------------------------------------
# Store outage (plan 0.3.3, plan 0.14.1)
#
# login and refresh run their store work before any credential dependency, so a driver
# connectivity failure -- ConnectionRefusedError from asyncpg's connect attempt, or
# sqlalchemy.exc.OperationalError from a connection lost mid-session -- would reach the
# unhandled-error handler as ``500 internal_error`` unless classified. Both hand it to
# ``app.db.session.database_unavailable`` through ``routes_auth._database_outage`` and
# answer ``503 storage_unavailable`` in the uniform envelope; any other error from the same
# session still propagates unchanged, and every refusal the handlers chose is untouched.
# --------------------------------------------------------------------------------------


class _OutageSession:
    """A session double whose PostgreSQL access fails the way an unreachable store does.

    The real session is wrapped rather than replaced, so the rows a test creates through
    ``make_user`` and the assertions after the request still see the database.
    ``allow_executes`` is how many ``execute`` calls reach PostgreSQL before every later
    one raises ``error``: ``0`` fails the handler's first statement -- login's account
    lookup or refresh's session read -- and ``1`` lets refresh's session read pass and
    fails its guarded claim instead. ``fail_commit`` lets every statement through and
    raises ``error`` from ``commit``, after rolling the real transaction back as
    ``app.db.session.get_session`` does in production when a handler raises.
    """

    def __init__(
        self,
        session: AsyncSession,
        error: Exception,
        *,
        allow_executes: int = 0,
        fail_commit: bool = False,
    ) -> None:
        self._session = session
        self._error = error
        self._allow_executes = allow_executes
        self._fail_commit = fail_commit
        self.executes = 0

    def __getattr__(self, name: str) -> Any:
        """Delegate everything else -- ``add``, ``flush``, ``rollback`` -- untouched."""
        return getattr(self._session, name)

    async def execute(self, *args: Any, **kwargs: Any) -> Any:
        """Run the statement while the allowance lasts, then raise the configured error."""
        if self._fail_commit:
            return await self._session.execute(*args, **kwargs)
        if self.executes >= self._allow_executes:
            raise self._error
        self.executes += 1
        return await self._session.execute(*args, **kwargs)

    async def commit(self) -> None:
        """Commit normally, or roll back and raise the configured error as a dead link does."""
        if not self._fail_commit:
            await self._session.commit()
            return
        await self._session.rollback()
        raise self._error


def _connection_refused() -> OSError:
    """Return what an asyncpg connect attempt raises while PostgreSQL is down."""
    return ConnectionRefusedError(111, "Connection refused")


def _connection_lost(statement: str) -> sa.exc.OperationalError:
    """Return what SQLAlchemy raises when the connection drops mid-session."""
    return sa.exc.OperationalError(statement, {}, _connection_refused())


@contextmanager
def _unreachable_store(app_instance: FastAPI, session: _OutageSession) -> Iterator[None]:
    """Answer every request from ``session`` for the duration, as a dead store would.

    The shared application hands each request the test's one session through
    ``get_session``, so overriding that dependency is the seam that puts the failing
    double in its place; the override the application installed is back on the way out.
    """
    healthy = app_instance.dependency_overrides[get_session]

    async def _dependency() -> AsyncIterator[AsyncSession]:
        yield session

    app_instance.dependency_overrides[get_session] = _dependency
    try:
        yield
    finally:
        app_instance.dependency_overrides[get_session] = healthy


def _assert_storage_unavailable(
    response: httpx.Response, *, driver_text: str = "Connection refused"
) -> None:
    """Assert the one ``503`` envelope a relational-store outage answers."""
    error = assert_error(response, 503, ErrorCode.storage_unavailable)
    assert error["message"] == "the relational store is unavailable"
    assert error["details"] == {}
    assert driver_text not in response.text, "no driver text may reach the response body"


async def _store_state(db_session: AsyncSession, user_id: int) -> tuple[User, list[SessionRow]]:
    """Return the account re-read from the database and every one of its session rows."""
    stored = await _stored_user(db_session, user_id)
    return stored, await _session_rows(db_session, stored)


@pytest.mark.parametrize(
    "error",
    [
        _connection_lost("SELECT users.id FROM users WHERE users.email = $1"),
        _connection_refused(),
    ],
    ids=["operational-error", "connection-refused"],
)
async def test_login_answers_storage_unavailable_while_postgres_is_unreachable(
    client: httpx.AsyncClient,
    make_user: Any,
    db_session: AsyncSession,
    app_instance: FastAPI,
    caplog: pytest.LogCaptureFixture,
    error: Exception,
) -> None:
    """An unreachable store at the account lookup answers ``503``, never ``500``."""
    user = await make_user("operator", email="outage-login@example.test", password=PASSWORD)
    user_id = user.id
    session = _OutageSession(db_session, error)

    with (
        _unreachable_store(app_instance, session),
        caplog.at_level(logging.WARNING, logger=routes_auth.__name__),
    ):
        response = await _login(client, user.email, PASSWORD)

    _assert_storage_unavailable(response)
    assert session.executes == 0, "the account lookup is the first store touch and it failed"
    stored, rows = await _store_state(db_session, user_id)
    assert stored.last_login_at is None, "a failed login stamps no timestamp"
    assert rows == [], "a failed login opens no session row"
    warnings = [
        record.getMessage() for record in caplog.records if record.levelno == logging.WARNING
    ]
    assert warnings == [
        f"dashboard login could not reach PostgreSQL ({type(error).__name__}); "
        "answering storage_unavailable"
    ]
    assert "Connection refused" not in " ".join(warnings), "the driver's text is never logged"


async def test_login_answers_storage_unavailable_when_the_commit_cannot_reach_postgres(
    client: httpx.AsyncClient,
    make_user: Any,
    db_session: AsyncSession,
    app_instance: FastAPI,
) -> None:
    """The session insert ran inside the transaction; the dead link at commit answers ``503``."""
    user = await make_user("operator", email="outage-login-commit@example.test", password=PASSWORD)
    user_id = user.id
    session = _OutageSession(db_session, _connection_lost("COMMIT"), fail_commit=True)

    with _unreachable_store(app_instance, session):
        response = await _login(client, user.email, PASSWORD)

    _assert_storage_unavailable(response)
    stored, rows = await _store_state(db_session, user_id)
    assert stored.last_login_at is None, "a rolled-back login stamps no timestamp"
    assert rows == [], "a rolled-back login leaves no session row"


@pytest.mark.parametrize(
    ("error", "allow_executes"),
    [
        (_connection_lost("SELECT sessions.id, users.id FROM sessions JOIN users"), 0),
        (_connection_refused(), 1),
    ],
    ids=["session-read", "guarded-claim"],
)
async def test_refresh_answers_storage_unavailable_while_postgres_is_unreachable(
    client: httpx.AsyncClient,
    make_user: Any,
    db_session: AsyncSession,
    app_instance: FastAPI,
    error: Exception,
    allow_executes: int,
) -> None:
    """A live cookie presented during an outage answers ``503`` for either store call."""
    user = await make_user("operator", email="outage-refresh@example.test", password=PASSWORD)
    user_id = user.id
    signed_in = await _login(client, user.email, PASSWORD)
    assert signed_in.status_code == 200, signed_in.text
    presented = refresh_cookie(signed_in)
    assert presented is not None
    session = _OutageSession(db_session, error, allow_executes=allow_executes)

    with _unreachable_store(app_instance, session):
        response = await _refresh(client, presented)

    _assert_storage_unavailable(response)
    assert session.executes == allow_executes
    _stored, rows = await _store_state(db_session, user_id)
    assert len(rows) == 1, "a refused rotation inserts no successor"
    assert rows[0].revoked_at is None, "the presented row stays live"


async def test_refresh_answers_storage_unavailable_when_the_commit_cannot_reach_postgres(
    client: httpx.AsyncClient,
    make_user: Any,
    db_session: AsyncSession,
    app_instance: FastAPI,
) -> None:
    """The claim and successor insert ran; the dead link at commit answers ``503``."""
    user = await make_user(
        "operator", email="outage-refresh-commit@example.test", password=PASSWORD
    )
    user_id = user.id
    signed_in = await _login(client, user.email, PASSWORD)
    assert signed_in.status_code == 200, signed_in.text
    presented = refresh_cookie(signed_in)
    assert presented is not None
    session = _OutageSession(db_session, _connection_lost("COMMIT"), fail_commit=True)

    with _unreachable_store(app_instance, session):
        response = await _refresh(client, presented)

    _assert_storage_unavailable(response)
    assert refresh_cookie(response) is None, "a refused rotation sets no cookie"
    _stored, rows = await _store_state(db_session, user_id)
    assert len(rows) == 1, "the rolled-back rotation leaves no successor"
    assert rows[0].revoked_at is None, "the presented row is not revoked by a failed commit"


@pytest.mark.parametrize("route", ["login", "refresh"])
async def test_a_non_connectivity_error_from_the_store_is_not_reported_as_an_outage(
    client: httpx.AsyncClient,
    make_user: Any,
    db_session: AsyncSession,
    app_instance: FastAPI,
    route: str,
) -> None:
    """A programming defect from the same session propagates unchanged, never as a 503."""
    user = await make_user(
        "operator", email=f"outage-defect-{route}@example.test", password=PASSWORD
    )
    user_id = user.id
    presented: str | None = None
    if route == "refresh":
        signed_in = await _login(client, user.email, PASSWORD)
        assert signed_in.status_code == 200, signed_in.text
        presented = refresh_cookie(signed_in)
        assert presented is not None
    session = _OutageSession(db_session, RuntimeError("bad statement"))

    with (
        _unreachable_store(app_instance, session),
        pytest.raises(RuntimeError, match="bad statement"),
    ):
        if route == "login":
            await _login(client, user.email, PASSWORD)
        else:
            assert presented is not None
            await _refresh(client, presented)

    assert session.executes == 0
    stored, rows = await _store_state(db_session, user_id)
    if route == "login":
        assert stored.last_login_at is None
        assert rows == []
    else:
        assert len(rows) == 1
        assert rows[0].revoked_at is None


async def test_logout_revokes_the_presented_session_row_and_clears_the_cookie(
    client: httpx.AsyncClient, make_user: Any, db_session: AsyncSession
) -> None:
    """``POST /auth/logout`` answers ``204``, revokes the row and expires the cookie."""
    user = await make_user("operator", email="logout@example.test", password=PASSWORD)
    signed_in = await _login(client, user.email, PASSWORD)
    assert signed_in.status_code == 200, signed_in.text
    cookie_value = refresh_cookie(signed_in)
    assert cookie_value is not None
    access_token = signed_in.json()["access_token"]

    response = await client.post(
        "/api/v1/auth/logout",
        headers={**_bearer(access_token), **_refresh_headers(cookie_value)},
    )
    client.cookies.clear()

    assert response.status_code == 204, response.text
    assert response.content == b"", "a 204 carries no body"
    cleared = _refresh_set_cookie(response)
    assert "max-age=0" in cleared.lower(), f"logout must expire the cookie: {cleared}"

    rows = await _session_rows(db_session, user)
    assert len(rows) == 1
    assert rows[0].revoked_at is not None, "logout revokes the presented session row"

    after = await _refresh(client, cookie_value)
    assert_error(after, 401, ErrorCode.unauthorized)


async def test_logout_voids_the_callers_outstanding_stream_tickets(
    client: httpx.AsyncClient, make_user: Any
) -> None:
    """A ticket minted before logout cannot be consumed afterwards.

    One ticket is consumed before the sign-out so the case proves the revocation rather
    than an already-spent credential; the second is offered to the real ticket store
    after logout, which is the consumer every browser socket handshake reaches. The
    ``unauthorized`` refusal carries the ``4401`` the socket dependency closes with.
    """
    user = await make_user("operator", email="tickets@example.test", password=PASSWORD)
    signed_in = await _login(client, user.email, PASSWORD)
    assert signed_in.status_code == 200, signed_in.text
    headers = _bearer(signed_in.json()["access_token"])

    def _mint_response(response: httpx.Response) -> str:
        assert response.status_code == 201, response.text
        body = response.json()
        assert set(body) == {"ticket", "expires_at"}
        return str(body["ticket"])

    spent_at_mint = _mint_response(
        await client.post("/api/v1/stream/tickets", json={"resource": "stream"}, headers=headers)
    )
    survivor = _mint_response(
        await client.post("/api/v1/stream/tickets", json={"resource": "stream"}, headers=headers)
    )
    consumed = await tickets.consume(spent_at_mint, user_id=user.id, resource=TicketResource.stream)
    assert consumed.user_id == user.id

    logout = await client.post("/api/v1/auth/logout", headers=headers)
    assert logout.status_code == 204, logout.text

    with pytest.raises(AppError) as refused:
        await tickets.consume(survivor, user_id=user.id, resource=TicketResource.stream)
    assert refused.value.code == ErrorCode.unauthorized
    assert refused.value.status_code == 4401, (
        "the refusal carries the close code the socket dependency refuses with"
    )


async def test_logout_closes_the_callers_dashboard_sockets_and_leaves_others_open(
    client: httpx.AsyncClient,
    make_user: Any,
    fake_websocket: Any,
) -> None:
    """Signing out closes the caller's stream connections and nobody else's."""
    signing_out = await make_user("operator", email="sockets@example.test", password=PASSWORD)
    bystander = await make_user("viewer", email="bystander@example.test", password=PASSWORD)
    signed_in = await _login(client, signing_out.email, PASSWORD)
    assert signed_in.status_code == 200, signed_in.text

    closing: FakeWebSocket = fake_websocket(path="/api/v1/stream")
    staying: FakeWebSocket = fake_websocket(path="/api/v1/stream")
    realtime.hub.register(closing, signing_out.id, signing_out.role)
    realtime.hub.register(staying, bystander.id, bystander.role)
    assert realtime.hub.stats()["connections"] == 2

    logout = await client.post(
        "/api/v1/auth/logout", headers=_bearer(signed_in.json()["access_token"])
    )
    assert logout.status_code == 204, logout.text

    assert realtime.hub.stats()["connections"] == 1, "the caller's socket must be closed"
    assert closing.close_code == realtime.CLOSE_NORMAL
    assert closing.close_reason == "logout"
    assert staying.close_code is None, "another account's connection must be untouched"


@pytest.mark.parametrize("role", _ROLES)
async def test_me_answers_exactly_the_callers_identity_for_each_role(
    client: httpx.AsyncClient,
    users: Any,
    auth_headers: Any,
    role: str,
) -> None:
    """``GET /auth/me`` publishes ``id``, ``email`` and ``role`` and nothing else."""
    user = await users.get(role)
    headers = await auth_headers(user)

    response = await client.get("/api/v1/auth/me", headers=headers)

    assert response.status_code == 200, response.text
    body = response.json()
    assert set(body) == {"id", "email", "role"}, "the identity body carries three keys"
    assert body["id"] == user.id
    assert body["email"] == user.email
    assert body["role"] == role
    assert user.password_hash not in response.text


async def test_an_expired_access_token_is_refused_401(
    client: httpx.AsyncClient, make_user: Any, clock: Any
) -> None:
    """A token whose lifetime has already ended is no credential.

    Expiry is verified inside PyJWT against its own clock, so the deterministic way to
    reach it is to *sign* a token that lapsed before it arrived: the real
    ``create_access_token`` takes the instant it issues at, and the injected ``clock``
    supplies one an hour past a full lifetime. Nothing about the verifier is replaced.
    """
    user = await make_user("operator", email="expired@example.test", password=PASSWORD)
    issued_at = clock.now - jwt_security.ACCESS_TTL - timedelta(hours=1)
    expired, expires_in = jwt_security.create_access_token(user.id, user.role, now=issued_at)
    assert expires_in == int(jwt_security.ACCESS_TTL.total_seconds())

    response = await client.get("/api/v1/auth/me", headers=_bearer(expired))

    assert_error(response, 401, ErrorCode.unauthorized)


def _token_signed_elsewhere(user: User, issued_at: Any) -> str:
    """Return a well-formed access token signed under a key this process does not hold.

    Same claims, same algorithm and the same lifetime the product mints, so the only thing
    wrong with it is the signature. A verifier that trusted a token on its claims alone —
    or on an unverified decode — would accept it.
    """
    payload = {
        "sub": str(user.id),
        "role": "operator",
        "iat": int(issued_at.timestamp()),
        "exp": int((issued_at + jwt_security.ACCESS_TTL).timestamp()),
    }
    return pyjwt.encode(payload, FOREIGN_SECRET, algorithm=jwt_security.ALGORITHM)


@pytest.mark.parametrize("credential", ["no-header", "not-a-jwt", "foreign-secret"])
async def test_a_missing_garbage_or_foreignly_signed_token_is_refused_401(
    client: httpx.AsyncClient,
    make_user: Any,
    clock: Any,
    credential: str,
) -> None:
    """Every credential the verifier cannot accept answers the same ``401`` envelope."""
    user = await make_user("operator", email="forged@example.test", password=PASSWORD)
    headers: dict[str, str]
    if credential == "no-header":
        headers = {}
    elif credential == "not-a-jwt":
        headers = _bearer("not-a-jwt")
    else:
        headers = _bearer(_token_signed_elsewhere(user, clock.now))

    response = await client.get("/api/v1/auth/me", headers=headers)

    assert_error(response, 401, ErrorCode.unauthorized)


# --------------------------------------------------------------------------------------
# The login rate limit and deactivated accounts (plan 0.7.3)
# --------------------------------------------------------------------------------------


@pytest.fixture
def clock_driven_limiter(clock: Any, monkeypatch: pytest.MonkeyPatch) -> Limiter:
    """Install a real :class:`Limiter` whose clock is the injected ``clock`` fixture.

    ``app.api.deps.rate_limit`` reads the module-global ``limiter`` on every request, so
    replacing that name is what gives this case a deterministic window. The object itself
    is the production limiter class, handed the clock injection its own constructor
    documents for tests — nothing about the bucket arithmetic is doubled.
    """
    origin = clock.now
    injected = Limiter(clock=lambda: (clock.now - origin).total_seconds())
    monkeypatch.setattr(deps, "limiter", injected)
    return injected


async def test_a_sixth_login_attempt_in_a_minute_is_rate_limited_with_retry_after(
    client: httpx.AsyncClient,
    make_user: Any,
    clock: Any,
    clock_driven_limiter: Limiter,
) -> None:
    """Five attempts per minute per address pass; the sixth is ``429`` with ``Retry-After``.

    The window is the injected clock's, not the wall clock's: after the minute elapses the
    bucket has refilled and five more attempts pass before the limit closes again.
    """
    user = await make_user("operator", email="throttled@example.test", password=PASSWORD)
    limit, window = deps.LOGIN_LIMIT
    assert limit == 5 and window == timedelta(minutes=1), "plan 0.7.3 publishes 5/min"

    for _ in range(limit):
        allowed = await _login(client, user.email, WRONG_PASSWORD)
        assert_error(allowed, 401, ErrorCode.unauthorized)
    assert clock_driven_limiter.size() == 1, (
        "one client address spends one bucket, keyed on that address and the limit"
    )

    throttled = await _login(client, user.email, PASSWORD)

    error = assert_error(throttled, 429, ErrorCode.rate_limited)
    retry_after = throttled.headers.get("retry-after")
    assert retry_after is not None, "a 429 carries Retry-After (plan 0.7.3)"
    assert retry_after.isdigit(), f"Retry-After must be a whole number of seconds: {retry_after}"
    assert int(retry_after) > 0, "a wait of zero would invite the immediate retry it refuses"
    assert error["details"]["retry_after"] == int(retry_after)

    clock.advance(window.total_seconds())
    recovered = await _login(client, user.email, PASSWORD)
    assert recovered.status_code == 200, (
        f"the bucket refills once the minute has passed: {recovered.status_code} {recovered.text}"
    )


async def test_the_login_bucket_closes_again_after_it_refills(
    client: httpx.AsyncClient,
    make_user: Any,
    clock: Any,
    clock_driven_limiter: Limiter,
) -> None:
    """A refilled bucket holds exactly one window's allowance again, and no more."""
    user = await make_user("operator", email="refilled@example.test", password=PASSWORD)
    limit, window = deps.LOGIN_LIMIT
    assert clock_driven_limiter.size() == 0, "no bucket exists before the first attempt"
    for _ in range(limit):
        assert_error(
            await _login(client, user.email, WRONG_PASSWORD),
            401,
            ErrorCode.unauthorized,
        )
    assert_error(await _login(client, user.email, PASSWORD), 429, ErrorCode.rate_limited)

    clock.advance(window.total_seconds())
    for _ in range(limit):
        assert_error(
            await _login(client, user.email, WRONG_PASSWORD),
            401,
            ErrorCode.unauthorized,
        )
    closed_again = await _login(client, user.email, PASSWORD)

    assert_error(closed_again, 429, ErrorCode.rate_limited)


async def test_a_deactivated_account_cannot_log_in(
    client: httpx.AsyncClient, make_user: Any
) -> None:
    """A deactivated account is refused with the same answer a bad password gets.

    ``app/api/routes_auth.py`` gives an unknown address, a wrong password and a
    deactivated account one status, one code and one message so the form cannot be used to
    ask whether an address is registered. That is why the refusal here is ``401`` and not
    the ``403`` the brief sketched: the caller is not yet authenticated, and a distinct
    code would be the oracle the route avoids.
    """
    deactivated = await make_user(
        "operator", email="deactivated@example.test", password=PASSWORD, is_active=False
    )
    active = await make_user("operator", email="still-active@example.test", password=PASSWORD)

    refused = await _login(client, deactivated.email, PASSWORD)
    wrong_password = await _login(client, active.email, WRONG_PASSWORD)

    error = assert_error(refused, 401, ErrorCode.unauthorized)
    baseline = assert_error(wrong_password, 401, ErrorCode.unauthorized)
    assert error["message"] == baseline["message"], (
        "a deactivated account must be indistinguishable from a wrong password"
    )
    assert refresh_cookie(refused) is None, "a refused login opens no session"


async def test_a_deactivated_accounts_existing_access_token_is_refused_403(
    client: httpx.AsyncClient,
    make_user: Any,
    db_session: AsyncSession,
) -> None:
    """A live token whose account is deactivated is ``403``, not ``401``.

    The identity is real and the account may not act: that is the refusal
    ``app.api.deps.get_current_user`` publishes, and it is what makes deactivating an
    account take effect at the next request rather than at token expiry.
    """
    user = await make_user("operator", email="revoked-access@example.test", password=PASSWORD)
    token, _expires_in = jwt_security.create_access_token(user.id, user.role)
    headers = _bearer(token)
    accepted = await client.get("/api/v1/auth/me", headers=headers)
    assert accepted.status_code == 200, accepted.text

    stored = await _stored_user(db_session, user.id)
    stored.is_active = False
    await db_session.commit()

    refused = await client.get("/api/v1/auth/me", headers=headers)

    assert_error(refused, 403, ErrorCode.forbidden)


# --------------------------------------------------------------------------------------
# The role matrix over the application's published route table (plan 0.7.3)
# --------------------------------------------------------------------------------------


def _published_dashboard_routes(application: FastAPI) -> set[tuple[str, str]]:
    """Return every HTTP method/path the application publishes for dashboard callers.

    Read from the OpenAPI document, which is the application's own declaration of its
    route table. The ``/api/v1/agent/*`` routes are left out: they are the agent
    credential scheme (plan 0.4.2), they accept no access token and their authentication
    is proved in ``tests/integration/test_routes_agent.py``.
    """
    spec = application.openapi()
    published: set[tuple[str, str]] = set()
    for path, operations in spec["paths"].items():
        if not path.startswith("/api/v1/") or path.startswith("/api/v1/agent/"):
            continue
        for method in operations:
            if method.upper() in {"GET", "POST", "PUT", "PATCH", "DELETE"}:
                published.add((method.upper(), path))
    return published


def test_the_role_matrix_covers_every_published_dashboard_route(
    app_instance: FastAPI,
) -> None:
    """Every dashboard route the application publishes is in this module's matrix.

    This is the guard the brief asks for: a route added later without a role dependency
    lands in the OpenAPI document and fails here until it is declared with the role it
    requires, so no surface can reach production unclassified.
    """
    declared = (
        {(case.method, case.template) for case in ROLE_MATRIX}
        | set(AUTHENTICATED_ONLY)
        | set(PUBLIC)
    )
    published = _published_dashboard_routes(app_instance)

    undeclared = sorted(published - declared)
    stale = sorted(declared - published)
    assert not undeclared, f"routes published but absent from the role matrix: {undeclared}"
    assert not stale, f"the role matrix names routes the application does not publish: {stale}"


_BELOW_ROLE_PARAMS = [
    pytest.param(case, role, id=f"{case.method} {case.template} as {role}")
    for case in ROLE_MATRIX
    for role in _ROLES_BELOW[case.role]
]

_ROLE_PARAMS = [
    pytest.param(case, id=f"{case.method} {case.template} as {case.role}") for case in ROLE_MATRIX
]

_UNAUTHENTICATED_PARAMS = [
    pytest.param(case.method, case.template, id=f"{case.method} {case.template}")
    for case in ROLE_MATRIX
] + [
    pytest.param(method, template, id=f"{method} {template}")
    for method, template in AUTHENTICATED_ONLY
]


@pytest.mark.parametrize(("case", "role"), _BELOW_ROLE_PARAMS)
async def test_a_role_below_the_requirement_is_refused_403(
    client: httpx.AsyncClient, auth_headers: Any, case: RoleCase, role: str
) -> None:
    """An authenticated caller whose role does not reach the route's minimum gets ``403``."""
    headers = await auth_headers(role)

    response = await _send(client, case.method, case.template, headers=headers)

    assert_error(response, 403, ErrorCode.forbidden)


@pytest.mark.parametrize("case", _ROLE_PARAMS)
async def test_the_required_role_passes_the_role_gate(
    client: httpx.AsyncClient, auth_headers: Any, case: RoleCase
) -> None:
    """The route's minimum role is admitted: the answer is the route's own, not a refusal.

    A request with an empty body and placeholders naming no row ends in the route's own
    ``422``, ``404``, ``200`` or ``204``; what it must never be is ``401`` or ``403``,
    which would mean the declared role is not the one the route demands.
    """
    headers = await auth_headers(case.role)

    response = await _send(client, case.method, case.template, headers=headers)

    assert response.status_code not in {401, 403}, (
        f"{case.method} {case.template} refused a {case.role} with "
        f"{response.status_code}: {response.text}"
    )


@pytest.mark.parametrize(("method", "template"), _UNAUTHENTICATED_PARAMS)
async def test_an_unauthenticated_caller_is_refused_401_not_403(
    client: httpx.AsyncClient, method: str, template: str
) -> None:
    """No credential is ``401`` on every route that requires one.

    A ``403`` here would mean the role gate ran before the caller was identified, or that
    authorization had moved into a handler; a ``422`` would mean a body refusal had
    replaced the credential's. The two public routes are excluded by design: the login
    route's credential is its own body, and the refresh route's is its cookie, asserted
    separately below.
    """
    response = await _send(client, method, template)

    assert_error(response, 401, ErrorCode.unauthorized)


async def test_a_refresh_with_no_cookie_is_refused_401(client: httpx.AsyncClient) -> None:
    """The refresh route's credential is the cookie alone, so its absence is ``401``."""
    response = await client.post("/api/v1/auth/refresh")
    client.cookies.clear()

    assert_error(response, 401, ErrorCode.unauthorized)


async def test_a_viewer_cannot_mint_a_ticket_for_an_operator_surface(
    client: httpx.AsyncClient, auth_headers: Any
) -> None:
    """The ticket mint checks the role of the surface it is minting for (plan 0.7.3).

    ``stream`` is a viewer surface and mints for every role; ``logs`` and ``containers``
    need ``operator``, so a viewer cannot obtain a ticket for a surface they could not
    open directly, whatever the socket would later check.
    """
    viewer = await auth_headers("viewer")
    operator = await auth_headers("operator")
    params = {"host_id": HOST_ID, "source_id": "1"}
    container_params = {"host_id": HOST_ID, "container_id": CONTAINER_ID}

    stream = await client.post(
        "/api/v1/stream/tickets", json={"resource": "stream"}, headers=viewer
    )
    assert stream.status_code == 201, stream.text

    for resource, surface_params in (("logs", params), ("containers", container_params)):
        refused = await client.post(
            "/api/v1/stream/tickets",
            json={"resource": resource, "params": surface_params},
            headers=viewer,
        )
        assert_error(refused, 403, ErrorCode.forbidden)

        minted = await client.post(
            "/api/v1/stream/tickets",
            json={"resource": resource, "params": surface_params},
            headers=operator,
        )
        assert minted.status_code == 201, f"{resource}: {minted.status_code} {minted.text}"
        assert set(minted.json()) == {"ticket", "expires_at"}


# --------------------------------------------------------------------------------------
# The users API (plan 0.7.3): the response-model exposure rule made executable
# --------------------------------------------------------------------------------------

#: The keys a listing row of ``GET /api/v1/users`` publishes: the whole of
#: :class:`app.schemas.users.UserRead`, which declares no field a digest could land in.
USER_READ_KEYS: frozenset[str] = frozenset(
    {"id", "email", "role", "is_active", "created_at", "last_login_at"}
)


def _user_rows(response: httpx.Response) -> list[dict[str, Any]]:
    """Return the listing body as a list of mappings, asserting the envelope shape."""
    body = response.json()
    assert isinstance(body, list), f"GET /users answers a flat array: {body}"
    return body


def _row_for(rows: list[dict[str, Any]], email: str) -> dict[str, Any]:
    """Return the one listing row whose address is ``email``."""
    matches = [row for row in rows if row["email"] == email]
    assert len(matches) == 1, f"expected one row for {email!r}, got {matches}"
    return matches[0]


async def test_listing_users_publishes_six_keys_and_never_a_credential(
    client: httpx.AsyncClient, admin_headers: dict[str, str], users: Any
) -> None:
    """Every listing row is a ``UserRead`` and the body carries no digest or password."""
    admin = await users.admin()

    response = await client.get("/api/v1/users", headers=admin_headers)

    assert response.status_code == 200, response.text
    rows = _user_rows(response)
    assert [row["email"] for row in rows] == [admin.email]
    for row in rows:
        assert set(row) == USER_READ_KEYS, f"unexpected listing keys: {sorted(row)}"
    assert "password_hash" not in response.text
    assert "$argon2id$" not in response.text, "no digest may reach the response body"
    assert admin.password_hash not in response.text


async def test_creating_a_user_answers_the_account_and_no_credential(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    db_session: AsyncSession,
) -> None:
    """``POST /users`` answers ``201`` with ``{user}`` and stores only an argon2id digest."""
    email = "created-by-admin@example.test"

    response = await client.post(
        "/api/v1/users",
        json={"email": email, "role": "operator", "password": PASSWORD},
        headers=admin_headers,
    )

    assert response.status_code == 201, response.text
    body = response.json()
    assert set(body) == {"user"}, f"the create response carries one wrapper key: {body}"
    user_body = body["user"]
    assert set(user_body) == USER_READ_KEYS
    assert user_body["email"] == email
    assert user_body["role"] == "operator"
    assert user_body["is_active"] is True
    assert user_body["last_login_at"] is None, "the account has never signed in"
    assert PASSWORD not in response.text, "the plaintext password never comes back"
    assert "$argon2id$" not in response.text
    assert "password_hash" not in response.text

    statement = select(User).where(User.email == email)
    stored = (await db_session.execute(statement)).scalar_one()
    assert stored.password_hash.startswith("$argon2id$")
    assert verify_password(PASSWORD, stored.password_hash)
    assert stored.id == user_body["id"]


async def test_a_duplicate_email_is_refused_409_conflict(
    client: httpx.AsyncClient, admin_headers: dict[str, str], users: Any
) -> None:
    """An address already registered answers ``409`` with code ``conflict``, once only."""
    admin = await users.admin()
    before = _user_rows(await client.get("/api/v1/users", headers=admin_headers))

    duplicate = await client.post(
        "/api/v1/users",
        json={"email": admin.email, "role": "viewer", "password": PASSWORD},
        headers=admin_headers,
    )

    assert_error(duplicate, 409, ErrorCode.conflict)
    after = _user_rows(await client.get("/api/v1/users", headers=admin_headers))
    assert len(after) == len(before), "a refused creation writes no row"


async def test_a_password_shorter_than_twelve_characters_is_refused_validation_error(
    client: httpx.AsyncClient, admin_headers: dict[str, str]
) -> None:
    """The twelve-character floor of ``schemas/users.py`` is enforced at the schema."""
    assert len(SHORT_PASSWORD) < 12

    response = await client.post(
        "/api/v1/users",
        json={
            "email": "short-password@example.test",
            "role": "viewer",
            "password": SHORT_PASSWORD,
        },
        headers=admin_headers,
    )

    error = assert_error(response, 422, ErrorCode.validation_error)
    assert "password" in error["details"]["fields"], (
        "the validation envelope names the field it refused"
    )
    assert SHORT_PASSWORD not in response.text


async def test_patching_a_user_changes_role_active_flag_and_password(
    client: httpx.AsyncClient, admin_headers: dict[str, str]
) -> None:
    """``PATCH /users/{id}`` applies each field it is given, and a new password signs in."""
    email = "patch-target@example.test"
    created = await client.post(
        "/api/v1/users",
        json={"email": email, "role": "operator", "password": PASSWORD},
        headers=admin_headers,
    )
    assert created.status_code == 201, created.text
    user_id = created.json()["user"]["id"]
    path = f"/api/v1/users/{user_id}"

    demoted = await client.patch(path, json={"role": "viewer"}, headers=admin_headers)
    assert demoted.status_code == 200, demoted.text
    assert set(demoted.json()) == {"user"}
    assert demoted.json()["user"]["role"] == "viewer"

    deactivated = await client.patch(path, json={"is_active": False}, headers=admin_headers)
    assert deactivated.status_code == 200, deactivated.text
    assert deactivated.json()["user"]["is_active"] is False
    assert deactivated.json()["user"]["role"] == "viewer", "an absent field is left alone"
    assert_error(await _login(client, email, PASSWORD), 401, ErrorCode.unauthorized)

    reactivated = await client.patch(path, json={"is_active": True}, headers=admin_headers)
    assert reactivated.status_code == 200, reactivated.text
    assert reactivated.json()["user"]["is_active"] is True

    rotated = await client.patch(path, json={"password": NEW_PASSWORD}, headers=admin_headers)
    assert rotated.status_code == 200, rotated.text
    assert NEW_PASSWORD not in rotated.text
    assert "$argon2id$" not in rotated.text

    assert_error(await _login(client, email, PASSWORD), 401, ErrorCode.unauthorized)
    signed_in = await _login(client, email, NEW_PASSWORD)
    assert signed_in.status_code == 200, signed_in.text
    assert set(signed_in.json()) == {"access_token", "expires_in"}


async def test_last_login_at_is_stamped_by_a_successful_login_and_untouched_by_a_failure(
    client: httpx.AsyncClient, admin_headers: dict[str, str], make_user: Any
) -> None:
    """Only a completed login moves ``last_login_at``; a refused one leaves it as it was."""
    user = await make_user("operator", email="last-login@example.test", password=PASSWORD)

    async def _listing_row() -> dict[str, Any]:
        response = await client.get("/api/v1/users", headers=admin_headers)
        assert response.status_code == 200, response.text
        return _row_for(_user_rows(response), user.email)

    fresh = await _listing_row()
    assert fresh["last_login_at"] is None, "the account has never signed in"

    assert_error(
        await _login(client, user.email, WRONG_PASSWORD),
        401,
        ErrorCode.unauthorized,
    )
    still_unset = await _listing_row()
    assert still_unset["last_login_at"] is None, "a refused login stamps nothing"

    signed_in = await _login(client, user.email, PASSWORD)
    assert signed_in.status_code == 200, signed_in.text
    stamped = await _listing_row()
    assert stamped["last_login_at"] is not None, "a completed login stamps last_login_at"

    assert_error(
        await _login(client, user.email, WRONG_PASSWORD),
        401,
        ErrorCode.unauthorized,
    )
    unchanged = await _listing_row()
    assert unchanged["last_login_at"] == stamped["last_login_at"], (
        "a later refused login must not move the timestamp"
    )
