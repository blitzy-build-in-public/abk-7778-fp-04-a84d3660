"""Authentication routes: login, refresh, logout and the caller's own identity.

``app.main`` mounts this router under ``/api/v1``, so the four paths are
``/api/v1/auth/login``, ``/api/v1/auth/refresh``, ``/api/v1/auth/logout`` and
``/api/v1/auth/me`` (plan 0.7.3).

The credential pair these routes hand out is the one plan 0.3.2 fixes: a 15-minute
HS256 access token in the JSON body, and a 7-day refresh credential in an
``HttpOnly`` cookie. A refresh token is not a token at all: ``sessions.refresh_hash``
is an argon2id digest salted per row and therefore cannot be looked up by value, so
the cookie carries ``<session_id>.<secret>`` and the secret is what authenticates the
row (plan 0.7.2). :mod:`app.security.jwt` owns both lifetimes and the cookie value's
encoding, :mod:`app.security.passwords` owns hashing and verification, and nothing
here restates any of them.

This is one of the few routers that owns its own writes. Plan 0.7.1 defines no
session or auth service module, so a handler here does its whole job: schema
validation, the row reads and writes of its own session change (one insert for a login,
a guarded revoke plus one insert for a rotation, a revoke for a logout), one JWT call,
the argon2id calls it needs handed to a worker thread, the cookie, and the two service
calls
logout makes (the user's outstanding WebSocket tickets are revoked and their sockets
closed, plan 0.4.5). No rule about roles, hosts or alerts lives in this file.

The argon2id work a handler needs is handed to the default thread pool
(``asyncio.to_thread``) rather than run on the loop: one digest holds a thread for tens
of milliseconds and 64 MiB of memory, and no other request, browser socket or agent
report should wait behind it (plan 0.14.1, "no blocking calls on the event loop").

Five decisions a reader would otherwise reasonably take the other way:

* **The refresh cookie's path is ``/``, not ``/api/v1/auth``.** The cookie is also
  what identifies the caller of every browser socket: ``app.api.deps._socket_user``
  reads it on the handshake of ``/api/v1/stream``, ``/api/v1/logs/tail``, the
  container-log socket and the terminal socket, and a browser never sends a cookie
  whose path excludes the URL it is calling. A path of ``/api/v1/auth`` would refuse
  every browser socket with close code ``4401``. The cookie remains unusable as a
  bearer credential for an HTTP route at any path, because
  :func:`app.api.deps.get_current_user` reads only the ``Authorization`` header.
* **``Secure`` is set unconditionally, including on the local stack's plain-HTTP
  origin.** Plan 0.3.2 asks for it, and browsers treat ``http://localhost`` and
  ``http://127.0.0.1`` as secure contexts, so the flag neither breaks the local stack
  nor needs an environment switch that production could ship turned off.
* **A failed login is one answer for three causes.** An unknown address, a wrong
  password and a deactivated account produce the same status, code and message, and
  an unknown address spends the same argon2id work, so neither the body nor the
  response time makes the form an account-enumeration oracle (plan 0.7.3).
* **Logout is authenticated but still idempotent.** It requires a live access token
  (the ``session`` role of plan 0.7.3), and answers ``204`` whatever the state of the
  cookie: absent, malformed, already revoked or another user's. The SPA refreshes an
  expired access token transparently and treats a failed logout as a logout
  (``useAuth.ts``), so a dead session still ends cleanly in the browser.
* **An unreachable PostgreSQL is the stated ``503 storage_unavailable``.** Login and
  refresh run their store work before any credential dependency, so each classifies a
  connectivity failure the way :mod:`app.api.deps` and :mod:`app.api.routes_agent` already
  do -- through :func:`app.db.session.database_unavailable` -- instead of letting the
  driver exception answer ``500 internal_error``. The warning names the operation and the
  exception class only: a driver's message can carry the target and the DSN holds the
  password (plan 0.3.3, 0.14.1).

No user rules govern this file (plan 0.12 records that none were provided).
"""

from __future__ import annotations

import asyncio
import logging
import secrets
from datetime import UTC, datetime
from typing import Any, Final

from fastapi import APIRouter, Depends, Request, Response
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import (
    LOGIN_LIMIT,
    REFRESH_COOKIE_NAME,
    CurrentUser,
    SessionDep,
    rate_limit,
)
from app.db.models import Session as SessionRow
from app.db.models import User
from app.db.session import database_unavailable
from app.schemas.auth import LoginRequest, MeResponse, TokenResponse
from app.schemas.common import AppError, ErrorCode, ErrorEnvelope
from app.security import tickets
from app.security.jwt import (
    REFRESH_TTL,
    create_access_token,
    create_refresh_token,
    format_refresh_cookie,
    parse_refresh_cookie,
)
from app.security.passwords import hash_password, verify_password
from app.services import realtime
from app.services.realtime import CLOSE_NORMAL

__all__ = ["router"]

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/auth", tags=["auth"])

# The cookie's path. It has to cover every browser socket handshake, whose caller
# ``app.api.deps._socket_user`` identifies from this cookie (see the module docstring).
_COOKIE_PATH: Final[str] = "/"

# ``sessions.user_agent`` is a ``varchar(512)`` and ``sessions.ip`` a ``varchar(45)``.
# A client writes both headers itself, so both are truncated at the column width rather
# than allowed to fail the insert: a long user agent must not stop an operator signing
# in. 45 characters is an IPv6 address in its longest text form.
_USER_AGENT_MAX: Final[int] = 512
_CLIENT_IP_MAX: Final[int] = 45

# The one sentence a failed login gets. It names neither the address nor the reason, so
# an unknown account, a wrong password and a deactivated account read identically.
_INVALID_CREDENTIALS_MESSAGE: Final[str] = "invalid email or password"

# The one sentence a refused refresh gets. ``parse_refresh_cookie`` keeps its own fixed
# wording for a malformed cookie value; both are ``unauthorized`` at 401.
_INVALID_SESSION_MESSAGE: Final[str] = "the refresh session is not valid"

# A digest of a random string nobody holds. Verifying a submitted password against it
# spends the same argon2id work as verifying a real account, so the response time of a
# missing address matches the response time of a wrong password. It is computed once per
# process rather than stored as a literal, so the file holds no hash an operator could
# mistake for a credential.
_ABSENT_ACCOUNT_DIGEST: Final[str] = hash_password(secrets.token_urlsafe(32))

# What each documented failure status means, for the OpenAPI operation object.
_ERROR_DESCRIPTIONS: Final[dict[int, str]] = {
    401: (
        "The credential was refused: the login did not match an active account, the "
        "access token is missing, invalid or expired, or the refresh session is gone."
    ),
    422: (
        "The request body failed validation. The uniform error envelope carries the "
        "per-field messages in `details`."
    ),
    429: (
        f"The login limit of {LOGIN_LIMIT[0]} requests per "
        f"{int(LOGIN_LIMIT[1].total_seconds())} seconds per client address is exhausted. "
        "`Retry-After` carries the number of seconds to wait."
    ),
    503: (
        "The relational store is unavailable: PostgreSQL could not be reached for the "
        "account or session read or write. The request may be retried once PostgreSQL "
        "answers again."
    ),
}


def _error_responses(*codes: int) -> dict[int | str, dict[str, Any]]:
    """Return the ``responses`` map documenting the uniform envelope for ``codes``.

    Built per route rather than shared as a module constant because FastAPI updates the
    mapping it is handed in place, so one dict reused across routes would accumulate
    another route's entries.
    """
    responses: dict[int | str, dict[str, Any]] = {}
    for code in codes:
        entry: dict[str, Any] = {
            "model": ErrorEnvelope,
            "description": _ERROR_DESCRIPTIONS[code],
        }
        if code == 429:
            entry["headers"] = {
                "Retry-After": {
                    "description": "Seconds to wait before the next login attempt.",
                    "schema": {"type": "integer"},
                }
            }
        responses[code] = entry
    return responses


def _utcnow() -> datetime:
    """Return the current UTC time.

    A function rather than a direct ``datetime.now`` call so a test can drive session
    expiry without waiting seven days; every timestamp this file writes comes from here.
    """
    return datetime.now(tz=UTC)


def _as_utc(moment: datetime) -> datetime:
    """Return ``moment`` in UTC, reading a zone-less value as UTC rather than raising.

    ``sessions.expires_at`` is a ``timestamptz`` column and always arrives timezone-aware
    from PostgreSQL; a zone-less value can only come from a hand-built row, and comparing
    it with an aware datetime would raise rather than refuse the session.
    """
    if moment.tzinfo is None or moment.utcoffset() is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def _invalid_credentials() -> AppError:
    """Return the single refusal a failed login gets: ``401 unauthorized``.

    The message is fixed text that repeats nothing from the request, so the three causes
    of a failed login are indistinguishable in the response body.
    """
    return AppError(
        code=ErrorCode.unauthorized,
        message=_INVALID_CREDENTIALS_MESSAGE,
        status_code=401,
    )


def _database_outage(error: Exception, *, operation: str) -> AppError | None:
    """Return the ``503 storage_unavailable`` refusal for a PostgreSQL connectivity failure.

    The single place these routes classify a store failure, so both handlers answer an
    unreachable PostgreSQL the way :func:`app.api.deps._store_outage` and
    :func:`app.api.routes_agent._database_outage` do: the classification and the fixed
    sentence are :func:`app.db.session.database_unavailable`'s, and every other error — an
    :class:`~app.schemas.common.AppError` the handler already chose, or an ordinary defect —
    returns ``None`` so the caller re-raises it unchanged. The warning names the operation and
    the exception class only: a driver's message can carry the target, and the DSN holds the
    password (plan 0.14.1, 0.14.2).
    """
    unavailable = database_unavailable(error)
    if unavailable is None:
        return None
    logger.warning(
        "%s could not reach PostgreSQL (%s); answering storage_unavailable",
        operation,
        type(error).__name__,
    )
    return unavailable


def _refresh_refused(reason: str, *, session_id: int | None = None) -> AppError:
    """Log why a refresh was refused and return the one answer the caller gets.

    The log line names the reason and the session id and nothing else. A session id is a
    sequential integer and not a credential -- the argon2id verification of the secret is
    what authenticates the row -- and naming it is what makes a replayed cookie visible
    to an operator as the theft signal plan 0.7.2's rotation provides. The secret, the
    cookie value and the hash are never logged (plan 0.14.2).
    """
    logger.info(
        "refresh refused: reason=%s session_id=%s",
        reason,
        session_id,
        extra={"reason": reason, "session_id": session_id},
    )
    return AppError(
        code=ErrorCode.unauthorized,
        message=_INVALID_SESSION_MESSAGE,
        status_code=401,
    )


def _client_ip(request: Request) -> str | None:
    """Return the peer address recorded on the session row, or ``None``.

    Only ``request.client`` is read: this code parses no header itself, because an
    ``X-Forwarded-For`` value read here would be free text any caller could write.

    That address is ``scope["client"]`` as the ASGI server set it, and the server is the
    only thing that rewrites it. The image's command line runs uvicorn with
    ``--proxy-headers`` (``backend/Dockerfile``), whose ``forwarded_allow_ips`` defaults
    to the loopback addresses ``127.0.0.1, ::1``: for a peer in that list -- the
    TLS-terminating proxy plan 0.9.2 puts outside this stack -- the server itself takes
    the right-most address in ``X-Forwarded-For`` that is not a trusted proxy (the
    left-most when every hop in the header is trusted) and replaces ``scope["client"]``
    with it, so the ``sessions.ip`` value written here is that header's client address
    rather than a socket address. The local stack runs no reverse proxy, and a header
    from any other peer, the compose network's gateway included, is ignored by the
    server before this code sees the request.
    """
    client = request.client
    if client is None:
        return None
    return client.host[:_CLIENT_IP_MAX]


def _user_agent(request: Request) -> str | None:
    """Return the request's ``User-Agent`` header truncated to the column width."""
    value = request.headers.get("user-agent")
    if not value:
        return None
    return value[:_USER_AGENT_MAX]


async def _lookup_user(session: AsyncSession, email: str) -> User | None:
    """Return the account whose address matches ``email``, or ``None``.

    ``users.email`` is stored verbatim and is unique case-sensitively (plan 0.7.2), so
    the exact spelling is tried first on the unique index. A miss falls back to a
    case-insensitive match: a mobile keyboard capitalises the first letter of an address
    an administrator created in lower case, and refusing that login would be a usability
    defect rather than a security control. If two accounts differ only by case the exact
    spelling still wins, and the fallback takes the lowest id so it is deterministic.
    """
    row = (await session.execute(select(User).where(User.email == email))).scalar_one_or_none()
    if row is not None:
        return row
    folded = await session.execute(
        select(User).where(func.lower(User.email) == email.lower()).order_by(User.id).limit(1)
    )
    return folded.scalars().first()


async def _issue_session(
    session: AsyncSession,
    *,
    user: User,
    user_agent: str | None,
    ip: str | None,
    now: datetime,
) -> tuple[SessionRow, str]:
    """Insert one ``sessions`` row for ``user`` and return it with its refresh secret.

    The secret half of the cookie is minted by
    :func:`app.security.jwt.create_refresh_token`, which takes the session id the cookie
    will pair it with. ``sessions.id`` is a database identity, so that id only exists
    once the INSERT has returned it; the row is therefore inserted with a fresh random
    placeholder and the real argon2id digest is written over it a moment later, still
    inside the caller's transaction, which no other statement can observe. That digest is
    computed in the default thread pool, so the insert does not hold the event loop while
    argon2 runs. A placeholder that is not an argon2id encoding also verifies as nothing,
    so even a hypothetical reader holding it could not authenticate with it.

    The caller commits: login writes the account's ``last_login_at`` in the same
    transaction, and refresh revokes the presented row in it, so a rotation is atomic.
    """
    row = SessionRow(
        user_id=user.id,
        refresh_hash=secrets.token_hex(32),
        issued_at=now,
        expires_at=now + REFRESH_TTL,
        user_agent=user_agent,
        ip=ip,
    )
    session.add(row)
    await session.flush()
    secret = create_refresh_token(row.id)
    # The digest is argon2id over the secret, handed to the default thread pool so minting
    # a session does not hold the event loop for the tens of milliseconds it costs.
    row.refresh_hash = await asyncio.to_thread(hash_password, secret)
    return row, secret


def _set_refresh_cookie(response: Response, session_id: int, secret: str) -> None:
    """Attach the refresh cookie for the session ``session_id`` and ``secret``.

    ``HttpOnly`` keeps the credential out of the SPA, ``SameSite=Lax`` withholds it from
    cross-site posts while sending it on the same-origin refresh call, ``Secure`` is plan
    0.3.2's requirement and is honoured on the local stack's ``http://localhost`` origin
    because browsers treat loopback as a secure context, and the path is the one the
    browser sockets depend on (see the module docstring).
    """
    response.set_cookie(
        key=REFRESH_COOKIE_NAME,
        value=format_refresh_cookie(session_id, secret),
        max_age=int(REFRESH_TTL.total_seconds()),
        path=_COOKIE_PATH,
        secure=True,
        httponly=True,
        samesite="lax",
    )


def _clear_refresh_cookie(response: Response) -> None:
    """Expire the refresh cookie, matching the path and attributes it was set with."""
    response.delete_cookie(
        key=REFRESH_COOKIE_NAME,
        path=_COOKIE_PATH,
        secure=True,
        httponly=True,
        samesite="lax",
    )


def _cookie_session_id(raw_cookie: str) -> int | None:
    """Return the session id a refresh cookie names, or ``None`` when it names none.

    Logout never refuses on the cookie: a malformed value is treated as "no cookie", so
    the caller is still signed out of everything the access token authenticates.
    """
    try:
        session_id, _secret = parse_refresh_cookie(raw_cookie)
    except AppError:
        return None
    return session_id


@router.post(
    "/login",
    response_model=TokenResponse,
    status_code=200,
    summary="Sign in and open a dashboard session",
    responses=_error_responses(401, 422, 429, 503),
)
async def login(
    payload: LoginRequest,
    request: Request,
    response: Response,
    session: SessionDep,
    _: None = Depends(rate_limit(*LOGIN_LIMIT, key="ip")),
) -> TokenResponse:
    """Verify an account's password and return an access token with a refresh cookie.

    The rate limit is the dependency and not a check in this body: five attempts per
    minute per client address (plan 0.7.3), refused as ``429`` with ``Retry-After``
    before any database read or argon2id verification runs.

    The session row and the account's ``last_login_at`` are one transaction, committed
    before the access token is minted, so a token is never issued for a session that
    failed to persist.

    An unreachable PostgreSQL answers ``503 storage_unavailable`` in the uniform envelope
    rather than escaping as ``500 internal_error``: a lookup, session insert or commit that
    cannot reach the store is classified through :func:`_database_outage`, the same answer
    :func:`app.api.deps.get_current_user` gives every other dashboard route (plan 0.3.3,
    0.14.1). The refusal this handler chose (``401`` for bad credentials) and every
    non-connectivity error pass through untouched.

    The password verification and the new session's digest both run in the default thread
    pool, so a login spends its argon2id work without holding the event loop every other
    request and socket shares (plan 0.14.1).
    """
    now = _utcnow()
    try:
        user = await _lookup_user(session, payload.email)
        if user is None:
            # Spend the argon2id work a real account would before refusing, so the response
            # time does not tell the caller that the address is unknown.
            await asyncio.to_thread(verify_password, payload.password, _ABSENT_ACCOUNT_DIGEST)
            raise _invalid_credentials()
        if not await asyncio.to_thread(verify_password, payload.password, user.password_hash):
            raise _invalid_credentials()
        # Checked after the password so that a deactivated account costs what a wrong
        # password costs and answers identically.
        if not user.is_active:
            raise _invalid_credentials()

        session_row, secret = await _issue_session(
            session,
            user=user,
            user_agent=_user_agent(request),
            ip=_client_ip(request),
            now=now,
        )
        user.last_login_at = now
        await session.commit()
    except Exception as error:
        unavailable = _database_outage(error, operation="dashboard login")
        if unavailable is None:
            raise
        raise unavailable from error

    access_token, expires_in = create_access_token(user.id, user.role)
    _set_refresh_cookie(response, session_row.id, secret)
    return TokenResponse(access_token=access_token, expires_in=expires_in)


@router.post(
    "/refresh",
    response_model=TokenResponse,
    status_code=200,
    summary="Rotate the refresh session and mint a new access token",
    responses=_error_responses(401, 503),
)
async def refresh(
    request: Request,
    response: Response,
    session: SessionDep,
) -> TokenResponse:
    """Rotate the presented refresh session and return a fresh access token.

    This route is authenticated by the cookie alone: the SPA calls it precisely when its
    access token has expired, so requiring a bearer token here would make the rotation
    unreachable.

    Each cookie is good for exactly one rotation, and the revoke is a claim rather than a
    plain write. The presented row is revoked by a guarded ``UPDATE sessions SET revoked_at
    = :now WHERE id = :id AND revoked_at IS NULL RETURNING id``: two refreshes presenting
    the same cookie at once both pass the ``revoked_at`` check on the snapshot they read,
    and PostgreSQL then admits exactly one of them through the guard -- the other matches no
    row once the winner commits and is refused. The successor is inserted in the same
    transaction as that claim, so a rotation either revokes and mints together or does
    neither, and presenting the same cookie twice fails the second time: that refusal is the
    theft signal plan 0.7.2's design provides, logged with the session id and the reason a
    cookie was refused.

    An unreachable PostgreSQL answers ``503 storage_unavailable`` for the session read, the
    guarded claim, the successor insert or the commit, classified the way :func:`login`
    classifies it, so a rotation during an outage reports the store rather than an internal
    defect (plan 0.3.3, 0.14.1); a refusal this route chose passes through untouched.

    The secret is verified against the stored digest and the successor's digest is minted
    in the default thread pool, so the argon2id work a rotation costs never holds the event
    loop (plan 0.14.1).
    """
    raw_cookie = request.cookies.get(REFRESH_COOKIE_NAME)
    if not raw_cookie:
        raise _refresh_refused("no cookie")
    # ``parse_refresh_cookie`` raises ``unauthorized`` itself for a malformed value; the
    # session id it returns is the only part of the cookie that may be logged.
    session_id, secret = parse_refresh_cookie(raw_cookie)

    now = _utcnow()
    try:
        found = (
            await session.execute(
                select(SessionRow, User)
                .join(User, User.id == SessionRow.user_id)
                .where(SessionRow.id == session_id)
            )
        ).first()
        if found is None:
            raise _refresh_refused("unknown session", session_id=session_id)
        session_row: SessionRow = found[0]
        user: User = found[1]

        if session_row.revoked_at is not None:
            raise _refresh_refused("revoked session", session_id=session_id)
        if _as_utc(session_row.expires_at) <= now:
            raise _refresh_refused("expired session", session_id=session_id)
        if not await asyncio.to_thread(verify_password, secret, session_row.refresh_hash):
            raise _refresh_refused("cookie does not match", session_id=session_id)
        if not user.is_active:
            raise _refresh_refused("deactivated account", session_id=session_id)

        # The row read above is a snapshot, so two requests presenting one cookie can both
        # find ``revoked_at`` null. The guarded claim is what decides between them: under
        # READ COMMITTED the loser waits on the winner's row lock, re-checks the predicate
        # once the winner commits, matches nothing and is refused before a successor is
        # minted.
        claimed = await session.execute(
            update(SessionRow)
            .where(SessionRow.id == session_id, SessionRow.revoked_at.is_(None))
            .values(revoked_at=now)
            .returning(SessionRow.id)
        )
        if claimed.scalar_one_or_none() is None:
            raise _refresh_refused("replayed session", session_id=session_id)

        rotated, rotated_secret = await _issue_session(
            session,
            user=user,
            user_agent=session_row.user_agent,
            ip=session_row.ip,
            now=now,
        )
        await session.commit()
    except Exception as error:
        unavailable = _database_outage(error, operation="dashboard refresh")
        if unavailable is None:
            raise
        raise unavailable from error

    access_token, expires_in = create_access_token(user.id, user.role)
    _set_refresh_cookie(response, rotated.id, rotated_secret)
    return TokenResponse(access_token=access_token, expires_in=expires_in)


@router.post(
    "/logout",
    status_code=204,
    response_model=None,
    summary="End the session, close the caller's sockets and clear the cookie",
    responses=_error_responses(401),
)
async def logout(
    request: Request,
    response: Response,
    session: SessionDep,
    current_user: CurrentUser,
) -> None:
    """End the caller's session and close everything it still holds open.

    Answering ``204`` whatever the cookie's state is what makes logout idempotent: no
    cookie, a malformed value, an unknown session, a revoked row and a cookie belonging
    to another user all end here with the caller's own session revoked where one was
    found, the caller's tickets and sockets torn down and the cookie expired.

    Three steps, in the order that leaves no window open: the session row is revoked
    (when the cookie names a live row of this caller), then the caller's outstanding
    single-use tickets are revoked, and only then are their sockets closed. Revoking the
    tickets first is what closes the race the other order would open -- a ticket
    presented between a socket close and a ticket revocation could open a socket that
    nothing afterwards closes.
    """
    now = _utcnow()
    raw_cookie = request.cookies.get(REFRESH_COOKIE_NAME)
    if raw_cookie:
        session_id = _cookie_session_id(raw_cookie)
        if session_id is not None:
            row = await session.get(SessionRow, session_id)
            # Only the caller's own row is revoked: a valid access token for one account
            # must not let its holder end another account's session by presenting that
            # account's cookie.
            if row is not None and row.user_id == current_user.id and row.revoked_at is None:
                row.revoked_at = now
                await session.commit()

    await tickets.tickets.revoke_for_user(current_user.id)
    # The module-level hop through ``realtime`` rather than a bound import of its ``hub``
    # is deliberate: ``realtime.reset_hub`` rebinds that name, and a bound import would
    # leave this route closing sockets on a hub the process no longer publishes to.
    await realtime.hub.close_user(current_user.id, code=CLOSE_NORMAL, reason="logout")
    _clear_refresh_cookie(response)
    return None


@router.get(
    "/me",
    response_model=MeResponse,
    status_code=200,
    summary="Return the signed-in caller's identity",
    responses=_error_responses(401),
)
async def read_me(current_user: CurrentUser) -> MeResponse:
    """Return the three fields the dashboard needs about its own caller.

    ``MeResponse`` declares only ``id``, ``email`` and ``role`` with ``extra="forbid"``,
    so validating the row through it is what keeps the password hash on that row from
    having any path into a response (plan 0.4.7).
    """
    return MeResponse.model_validate(current_user)
