"""The API's dependency seam: who is calling, what they may do and how fast.

Every router in ``app.api`` resolves its caller, its role, its rate limit, its agent
credential and its socket ticket from this module; no handler re-implements any of them
(plan 0.14.1, "authorization checked in a dependency, not inside handlers"). The plan's
security contracts are stated once here:

* **0.3.2 — three separate authentication schemes.** A dashboard user trades an
  argon2id-verified password for a 15-minute access JWT and a 7-day refresh token in an
  ``HttpOnly`` cookie (:func:`get_current_user`, and :func:`_socket_user` for a browser
  socket); an agent presents a per-host 32-byte token stored only as
  ``argon2id(pepper + token)`` (:func:`get_agent_host`); and every route names the
  minimum role it needs (:func:`require_role`).
* **0.4.2 — agent authentication is its own scheme, keyed on the host.** The host id
  travels in ``X-Fleetview-Host-Id`` beside the token, the host's single
  ``host_tokens`` row is the credential, and five consecutive failures revoke that
  token durably and mark the host ``auth_failed``. A host an administrator disabled has
  its agent refused too — the same ``401`` on ingest and ``1008`` close on the channel —
  before the token is verified and without a failure being counted, so disabling a host
  is an enforced decision rather than a display state.
* **0.4.5 — browser sockets authenticate with a single-use ticket.** A browser cannot
  set request headers on a WebSocket handshake, so a ticket is minted over HTTP and
  presented as a query parameter; :func:`ticket_dependency` consumes it before
  ``accept()`` and refuses the handshake with close code ``4401`` when it is missing,
  spent or expired and ``4403`` when it was minted for another user, another surface or
  another parameter set.
* **0.7.3 — the published limits and the scheme separation.** :func:`rate_limit`
  applies the six limits plan 0.7.3 publishes, each fixed in
  :mod:`app.security.ratelimit`; the seventh tuple declared there, the ticket-mint
  limit, is applied by its own route in ``app.api.routes_system``. The two schemes never
  accept each other's credentials: agent routes carry agent tokens only and dashboard
  routes carry access JWTs only, because neither verifier can authenticate the other's
  credential.
* **0.14.2 — secrets only from the environment, redacted by filter.** No token, cookie
  value, header value or ticket value appears in a log record, an exception message or
  ``details``. Ticket values are the ones to watch: they are bearer credentials for
  their 60-second life, so the only place a value is touched is the call into
  :meth:`app.security.tickets.TicketStore.consume`, and the refusals repeat nothing but
  the store's own fixed wording.
* **0.3.3, 0.14.1 — a store outage during authentication is a stated answer, not a
  defect.** Both HTTP credential gates read a row from PostgreSQL, so while the store is
  unreachable each classifies the failure through
  :func:`app.db.session.database_unavailable` and answers ``503 storage_unavailable`` in
  the uniform envelope: :func:`get_current_user` for every authenticated dashboard route
  and :func:`get_agent_host` for the agent ingest routes. Without it the driver's own
  exception would reach the unhandled-error handler as ``500 internal_error``, reporting
  an outage as a defect and giving the dashboard no distinct state to render. Credential
  verification still comes first: the token is verified before the store is read, so a
  missing, malformed, expired or forged credential is the same ``401`` whatever state
  the store is in, and an :class:`~app.schemas.common.AppError` is never reclassified.

Four implementation decisions are recorded here because a reader would otherwise
reasonably expect the opposite:

* The refresh cookie's name is declared once, in :mod:`app.security.jwt`, and
  re-exported here as :data:`REFRESH_COOKIE_NAME`; the browser socket paths therefore
  depend on that cookie being sent to ``/api/v1`` (see :func:`_socket_user`).
* :func:`_deny` accepts the handshake before it raises :class:`WebSocketException` and
  never calls ``websocket.close()`` itself. A browser is told an application close code
  only on an established socket: a close sent while the socket is still connecting is
  the server's refusal of the upgrade, which uvicorn answers with an HTTP ``403`` that
  the browser reports as ``1006``. Accepting first lets Starlette's exception middleware
  send the one close frame carrying the documented ``4401``, ``4403`` or ``4408``; a
  manual close would leave that handler sending a second one, which the ASGI server
  refuses with ``RuntimeError``.
* A rate-limited request answers ``429`` with the wait in ``details["retry_after"]``.
  The dependency raises the limiter's :class:`~app.schemas.common.AppError` unchanged
  and the application's single ``AppError`` handler maps that detail onto the
  ``Retry-After`` header; a header set on an injected ``Response`` would be discarded,
  because FastAPI builds the error response from the exception handler and not from the
  injected response object.
* Both argon2id verifications — the agent token's in :func:`_verify_agent_host` and the
  refresh cookie's secret in :func:`_socket_user` — are handed to a worker thread with
  :func:`asyncio.to_thread` rather than run on the loop: one digest holds a thread for
  tens of milliseconds and 64 MiB of memory, and no other request, browser socket or
  agent report should wait behind it (plan 0.14.1, "no blocking calls on the event
  loop").

No user rules govern this file (plan 0.12 records that none were provided).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Annotated, Final, Literal, NoReturn

from fastapi import Depends, Request, WebSocket
from pydantic import TypeAdapter, ValidationError
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.exceptions import WebSocketException
from starlette.websockets import WebSocketState

from app.db.models import Host, HostStatus, HostToken, User
from app.db.models import Session as SessionRow
from app.db.session import database_unavailable, get_session, session_scope
from app.schemas.auth import TicketRequest
from app.schemas.auth import TicketResource as RequestTicketResource
from app.schemas.common import ULID, AppError, ErrorCode
from app.schemas.users import ROLE_RANK, Role, role_satisfies
from app.security.jwt import (
    REFRESH_COOKIE_NAME as _JWT_REFRESH_COOKIE_NAME,
)
from app.security.jwt import TokenClaims, decode_token, parse_refresh_cookie
from app.security.passwords import verify_password
from app.security.ratelimit import (
    HOST_ACTIONS_PER_USER,
    LOGIN_PER_IP,
    LOGS_BATCHES_PER_HOST,
    REPORTS_PER_HOST,
    SEARCH_PER_USER,
    TERMINAL_SESSIONS_PER_USER,
    limiter,
)
from app.security.tickets import RESOURCE_REQUIRED_ROLE, Ticket, TicketResource, tickets
from app.security.tokens import auth_failures, verify_agent_token
from app.settings import Settings, get_settings

__all__ = [
    "AGENT_HOST_HEADER",
    "AGENT_LOGS_LIMIT",
    "AGENT_REPORTS_LIMIT",
    "HOST_ACTION_LIMIT",
    "LOGIN_LIMIT",
    "REFRESH_COOKIE_NAME",
    "ROLE_RANK",
    "SEARCH_LIMIT",
    "SURFACE_ROLE",
    "TERMINAL_CREATE_LIMIT",
    "AdminDep",
    "AgentHost",
    "CurrentUser",
    "OperatorDep",
    "RateLimitKey",
    "SessionDep",
    "SettingsDep",
    "ViewerDep",
    "agent_host_from_websocket",
    "container_log_params",
    "get_agent_host",
    "get_current_user",
    "get_session",
    "get_settings_dep",
    "log_tail_params",
    "rate_limit",
    "rate_limit_key",
    "require_role",
    "require_ticket_surface",
    "role_satisfies",
    "ticket_dependency",
]

logger = logging.getLogger(__name__)

# The header the agent names its own host id in, beside its bearer token (plan 0.4.2).
# Exported so a route, an audit record and a test all spell it once.
AGENT_HOST_HEADER: Final[str] = "X-Fleetview-Host-Id"

# The refresh cookie is set by ``routes_auth`` and read by ``_socket_user``; the name
# lives in ``app.security.jwt`` and is re-exported rather than restated, so the route
# that sets the cookie and the socket that reads it cannot drift apart.
REFRESH_COOKIE_NAME: Final[str] = _JWT_REFRESH_COOKIE_NAME

# The dashboard role ladder (plan 0.7.2) is declared once, in ``app.schemas.users`` beside
# the role vocabulary, and re-exported here as :data:`ROLE_RANK` and :func:`role_satisfies`:
# a route writes ``require_role(...)`` against this seam, and the ticket mint, the terminal
# gate and the stream topic fan-out call the same function, so the route gate, the ticket
# check and the topic fan-out cannot disagree about who may see or do what.

# The minimum role each socket surface requires (plan 0.7.3). Derived from the map
# ``app.security.tickets`` enforces at mint time, so the mint and this connect-time
# re-check can never disagree about which surface needs which role.
SURFACE_ROLE: Final[dict[TicketResource, str]] = dict(RESOURCE_REQUIRED_ROLE)

# The six limits plan 0.7.3 publishes, named here so no router invents a number: a
# route writes ``Depends(rate_limit(*LOGIN_LIMIT, key="ip"))`` and nothing else. Each
# aliases the tuple ``app.security.ratelimit`` declares, so the budget has one home.
# The seventh tuple there (``TICKETS_PER_USER``) is the ticket-mint limit, applied by
# ``app.api.routes_system`` on a bucket key of its own; the plan publishes no
# ticket-mint limit for this module to alias.
LOGIN_LIMIT: Final[tuple[int, timedelta]] = LOGIN_PER_IP
AGENT_REPORTS_LIMIT: Final[tuple[int, timedelta]] = REPORTS_PER_HOST
AGENT_LOGS_LIMIT: Final[tuple[int, timedelta]] = LOGS_BATCHES_PER_HOST
HOST_ACTION_LIMIT: Final[tuple[int, timedelta]] = HOST_ACTIONS_PER_USER
TERMINAL_CREATE_LIMIT: Final[tuple[int, timedelta]] = TERMINAL_SESSIONS_PER_USER
SEARCH_LIMIT: Final[tuple[int, timedelta]] = SEARCH_PER_USER

# The two close codes a refused browser handshake carries (plan 0.4.5, 0.7.3): 4401 when
# the ticket is missing, spent or expired, 4403 when it was minted for another user,
# another surface or another parameter set. They lie outside the HTTP range and are
# carried in the close frame, so they are spelled here rather than taken from a status
# enum.
_CLOSE_UNAUTHORIZED: Final[int] = 4401
_CLOSE_FORBIDDEN: Final[int] = 4403

# One shared adapter for the host-id check, so validating a header does not rebuild the
# ``ULID`` schema on every agent request. A malformed host id is a refused credential
# (401), never a query that reaches PostgreSQL and returns 500.
_HOST_ID_ADAPTER: Final[TypeAdapter[str]] = TypeAdapter(ULID)

# The parameters each parameterised surface is opened with, in the shape
# ``app.schemas.auth.TicketRequest`` validates. Kept beside the two builders below so a
# new surface cannot be opened without its parameters being re-digested on connect.
_SURFACE_PARAMS: Final[dict[RequestTicketResource, tuple[str, ...]]] = {
    RequestTicketResource.logs: ("host_id", "source_id"),
    RequestTicketResource.containers: ("host_id", "container_id"),
}


def _unauthorized(message: str) -> AppError:
    """Return the one refusal an unauthenticated caller gets: ``401 unauthorized``.

    ``message`` is fixed text written here. It never repeats the ``Authorization``
    header, the credential or anything else the caller sent, so a refusal tells an
    attacker nothing about which check failed.
    """
    return AppError(code=ErrorCode.unauthorized, message=message, status_code=401)


def _forbidden(message: str) -> AppError:
    """Return the refusal for an authenticated caller the action is not allowed to.

    Raised for a role that does not reach the route's requirement and for a deactivated
    account (plan 0.7.3: the caller is known, and the answer is ``403``, not ``401``).
    """
    return AppError(code=ErrorCode.forbidden, message=message, status_code=403)


def _store_outage(error: Exception, *, operation: str) -> AppError | None:
    """Return the ``503 storage_unavailable`` refusal when ``error`` is a store outage.

    The single place the two HTTP credential gates classify a PostgreSQL connectivity
    failure, so both treat an unreachable store the same way
    :func:`app.api.routes_agent._database_outage` does: the classification and the fixed
    sentence are :func:`app.db.session.database_unavailable`'s, and every other error —
    an :class:`~app.schemas.common.AppError` a gate already chose, or an ordinary defect —
    returns ``None`` so the caller re-raises it unchanged.

    ``operation`` names the gate in the one WARNING line. Only the operation and the
    exception class are recorded: a driver's message can carry the target, and the DSN
    holds the password (plan 0.14.1, 0.14.2).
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


# The request-scoped session, re-exported so a router imports one symbol per concern.
# ``app.db.session.get_session`` owns the engine, the pool and the transaction policy:
# it never commits and rolls back on any exception, so a service commits at its own
# transaction boundary (plan 0.14.1). Nothing here builds a sessionmaker.
SessionDep = Annotated[AsyncSession, Depends(get_session)]


async def get_settings_dep() -> Settings:
    """Return the process configuration through a dependency.

    A coroutine rather than a module constant so a test can replace configuration with
    ``app.dependency_overrides[get_settings_dep]`` without the process environment
    having to change, and so the value is read per request from the cache rather than
    frozen at import.
    """
    return get_settings()


SettingsDep = Annotated[Settings, Depends(get_settings_dep)]


def _bearer_credential(header: str | None) -> str | None:
    """Return the credential of an ``Authorization: Bearer`` header, or ``None``.

    ``None`` covers a missing header, another scheme, a scheme without a credential and
    an empty credential — the four shapes a caller without a token can produce, all of
    which are one refusal. The scheme name is compared case-insensitively, because
    HTTP authentication schemes are case-insensitive (RFC 9110 §11.1) and a client that
    sends ``bearer`` is presenting a valid credential.
    """
    if not header:
        return None
    scheme, separator, credential = header.partition(" ")
    if not separator or scheme.lower() != "bearer":
        return None
    token = credential.strip()
    return token or None


async def get_current_user(request: Request, session: SessionDep) -> User:
    """Return the dashboard user the request's access token names.

    The access token is the 15-minute HS256 JWT of plan 0.3.2, read only from
    ``Authorization: Bearer``. :func:`app.security.jwt.decode_token` verifies the
    signature, the expiry and the claim shape and raises ``unauthorized`` for every
    failure of those, so a malformed, expired, forged or foreign token all arrive here
    as the same :class:`~app.schemas.common.AppError`.

    The row is then read once, by primary key: a token whose user has been deleted is
    refused with the same ``unauthorized`` as a bad token (a distinct answer would let
    a caller probe which ids exist), while a token for a deactivated account is
    ``forbidden``, because the identity is real and the account is not allowed to act.

    An unreachable PostgreSQL answers ``503 storage_unavailable`` rather than escaping as
    an unhandled error. This row read is the first store access on every authenticated
    dashboard route, so during an outage the credential check would otherwise answer ``500
    internal_error`` — a status that reports the outage as a defect and gives the
    dashboard no distinct state to render (plan 0.3.3, 0.14.1). The classification is
    :func:`app.db.session.database_unavailable` through :func:`_store_outage`, which
    echoes nothing the driver said; the token is still verified first, so a missing,
    malformed, expired or forged credential is the same ``401`` whatever state the store
    is in.

    The returned row is authoritative for the role: :func:`require_role` reads
    ``user.role`` from the database rather than from the token's ``role`` claim, so a
    demoted user loses the higher-privilege routes at their next request instead of
    when the token expires. The identity is also stashed on ``request.state.user`` for
    a downstream dependency that needs the actor without re-declaring the dependency.
    """
    token = _bearer_credential(request.headers.get("authorization"))
    if token is None:
        raise _unauthorized("a bearer access token is required")

    claims: TokenClaims = decode_token(token)

    try:
        user = await session.get(User, claims.user_id)
    except Exception as error:
        unavailable = _store_outage(error, operation="dashboard authentication")
        if unavailable is None:
            raise
        raise unavailable from error
    if user is None:
        raise _unauthorized("access token is not valid")
    if not user.is_active:
        raise _forbidden("this account is deactivated")

    request.state.user = user
    return user


# The authenticated dashboard caller. Routers write ``user: CurrentUser`` where they need
# no particular role and one of the three ``*Dep`` aliases below where they do.
CurrentUser = Annotated[User, Depends(get_current_user)]


def require_role(*roles: Role) -> Callable[[User], Awaitable[User]]:
    """Return the dependency that admits a caller holding one of ``roles``.

    The effective requirement is the minimum rank among the requested roles, so
    ``require_role("operator")`` admits an operator and an admin, ``require_role("viewer")``
    admits every authenticated caller and ``require_role("admin")`` admits an admin only.
    This is the only place a role is checked: a handler never re-checks one, and adding
    the dependency to a route is the whole of its authorization.

    A role outside :data:`ROLE_RANK` is refused at route-definition time with
    :class:`ValueError` rather than at request time, so a mistyped ``require_role("opertor")``
    fails the import that built the route instead of silently denying production traffic.
    """
    if not roles:
        raise ValueError("require_role requires at least one role")
    unknown = sorted({role for role in roles if role not in ROLE_RANK})
    if unknown:
        raise ValueError(f"require_role received unknown role(s): {', '.join(unknown)}")
    required = min(roles, key=lambda role: ROLE_RANK[role])

    async def dependency(user: CurrentUser) -> User:
        if not role_satisfies(user.role, required):
            raise _forbidden(f"this action requires the {required} role")
        return user

    return dependency


# The three role aliases routers use instead of repeating ``Depends(require_role(...))``.
ViewerDep = Annotated[User, Depends(require_role("viewer"))]
OperatorDep = Annotated[User, Depends(require_role("operator"))]
AdminDep = Annotated[User, Depends(require_role("admin"))]


def _agent_unauthorized() -> AppError:
    """Return the single refusal every failed agent authentication gets.

    Unknown host, missing token row, revoked token, disabled host and wrong token are
    one answer with one message (plan 0.4.2): an agent has no reason to distinguish
    them, and neither has anyone probing the endpoint.
    """
    return _unauthorized("agent authentication failed")


def _valid_host_id(value: str | None) -> str | None:
    """Return ``value`` when it is a host ULID, else ``None``.

    The header is attacker-controlled text. Validating it against
    :data:`app.schemas.common.ULID` before it reaches a query keeps a malformed id a
    refused credential (401) instead of a driver or validation error (500), even though
    the query would bind it as a parameter.
    """
    if not value:
        return None
    try:
        return _HOST_ID_ADAPTER.validate_python(value)
    except ValidationError:
        return None


async def _revoke_agent_token(session: AsyncSession, host: Host) -> None:
    """Apply plan 0.4.2's durable revocation after the failure threshold.

    Both halves are written together and committed here, not left to the request's
    teardown: the caller raises a 401 immediately afterwards, and ``get_session`` rolls
    the transaction back on that exception, so an uncommitted revocation would be lost
    and the fifth failure would have to be repeated after every restart. ``revoked_at``
    stops the token being accepted at all and ``hosts.status = 'auth_failed'`` is what
    the dashboard shows, so an operator sees why the host went silent.

    Both halves are statements rather than attribute writes on the rows
    :func:`_verify_agent_host` loaded, because those two rows are read without a row lock
    and the argon2id verification between that read and this write runs on a worker thread
    for tens of milliseconds while the loop keeps serving other requests: a
    ``DELETE /api/v1/hosts/{id}`` that commits inside that window takes both rows with it
    (``hosts.id`` cascades to ``host_tokens``, plan 0.7.2), and an attribute write would
    then flush an ``UPDATE`` matching no row — SQLAlchemy's ``StaleDataError``, which the
    API answers ``500 internal_error`` instead of the refusal's ``401``. A statement that
    matches no row is simply done: a deleted host has no credential left to revoke, and
    the request still answers the uniform ``401`` (plan 0.4.2). The host row is written
    first and the token row second, the order ``delete_host`` claims them in, so the two
    transactions cannot deadlock.
    """
    await session.execute(
        update(Host).where(Host.id == host.id).values(status=HostStatus.auth_failed.value)
    )
    # ``revoked_at IS NULL`` keeps the first revocation's instant when two requests revoke
    # one credential at once, the guard ``delete_host``'s own revocation carries.
    await session.execute(
        update(HostToken)
        .where(HostToken.host_id == host.id, HostToken.revoked_at.is_(None))
        .values(revoked_at=datetime.now(UTC))
    )
    await session.commit()
    # The host id is not a secret and the failure count is the whole message; the token,
    # its hash and the header it arrived in are never logged (plan 0.14.2). The host and
    # the count ride as structured fields so a collector filters on ``host_id`` without
    # parsing the message (plan 0.14.1).
    failures = auth_failures.failures(host.id)
    logger.warning(
        "agent token revoked after %d consecutive authentication failures: host_id=%s",
        failures,
        host.id,
        extra={"host_id": host.id, "auth_failures": failures},
    )


async def _verify_agent_host(
    session: AsyncSession, *, host_id: str | None, authorization: str | None
) -> Host:
    """Authenticate an agent from its host id and bearer token; return the host row.

    The one implementation behind :func:`get_agent_host` and
    :func:`agent_host_from_websocket`, so the HTTP and WebSocket entry points cannot
    drift apart in what they accept, what they count and what they revoke.

    Every failure path raises the same ``401`` :func:`_agent_unauthorized`. The one
    side effect is plan 0.4.2's escalation: a wrong token counts a failure for the host
    in :data:`app.security.tokens.auth_failures`, and the fifth consecutive failure
    revokes the token row and marks the host ``auth_failed`` before the refusal is
    raised. A success after fewer than five failures clears the count, so the threshold
    measures consecutive failures rather than lifetime ones.

    A host whose status an administrator set to ``disabled`` is refused that same
    ``401`` before the presented token is verified, and the refusal is not counted: the
    disable leaves the token row intact so ``disabled: false`` resumes the same
    credential, and counting every refused report would revoke it after five reports —
    about two and a half minutes at the 30-second cadence — with
    ``POST /hosts/{id}/token`` the only path that clears ``revoked_at`` again. The check
    covers every request and every handshake that reaches this function, so a request or
    a channel handshake arriving while the host is disabled is refused; a control channel
    already open when the host was disabled is not re-authenticated and stays up.

    A dashboard access JWT presented here is refused like any other wrong token: it is
    not a 32-byte agent token, so ``argon2id(pepper + presented)`` cannot match the
    stored hash. That is the whole of the scheme separation on this side (plan 0.7.3).
    """
    token = _bearer_credential(authorization)
    valid_host_id = _valid_host_id(host_id)
    if token is None or valid_host_id is None:
        raise _agent_unauthorized()

    row = (
        await session.execute(
            select(Host, HostToken)
            .join(HostToken, HostToken.host_id == Host.id)
            .where(Host.id == valid_host_id)
        )
    ).first()
    if row is None:
        # An unknown host and a host with no token row are one case: the inner join
        # returns nothing for either.
        raise _agent_unauthorized()
    host: Host = row[0]
    token_row: HostToken = row[1]
    # Both refusals answer before argon2id, so neither spends a digest. A revoked token is
    # dead, and a disabled host's credential is not accepted either: disabling a host is an
    # administrator's decision that only PATCH /hosts/{id} reverses, so its agent's reports,
    # log batches and channel handshakes are refused while the host stands disabled. The
    # refusal is the uniform one _agent_unauthorized gives, so a probe cannot tell a valid
    # token on a disabled host from a wrong token (plan 0.4.2). Neither is counted: five
    # counted refusals would revoke the token after about two and a half minutes of
    # 30-second reports, and ``disabled: false`` could then never resume the same token,
    # because POST /hosts/{id}/token is the only path that clears ``revoked_at``.
    if token_row.revoked_at is not None or host.status == HostStatus.disabled.value:
        raise _agent_unauthorized()

    if await asyncio.to_thread(verify_agent_token, token, token_row.token_hash):
        auth_failures.reset(valid_host_id)
        return host

    auth_failures.record_failure(valid_host_id)
    if auth_failures.is_revoked(valid_host_id):
        await _revoke_agent_token(session, host)
    raise _agent_unauthorized()


async def get_agent_host(request: Request, session: SessionDep) -> Host:
    """Return the host whose agent is calling an ``/api/v1/agent/*`` route.

    The second authentication scheme of plan 0.3.2: a per-host 32-byte token presented
    as ``Authorization: Bearer`` beside the host id in ``X-Fleetview-Host-Id``, verified
    against the host's single ``host_tokens`` row. The returned :class:`Host` is the
    host record the route may touch, so a route can never be talked into naming another
    host: the identity comes from the credential, not from the payload.

    An unreachable PostgreSQL answers ``503 storage_unavailable`` rather than escaping as
    an unhandled error. This lookup is the first store access on both agent ingest routes,
    so during an outage the credential check would otherwise answer ``500 internal_error``
    — a status that sends the agent neither back to its spool nor to a stated cause (plan
    0.3.3, 0.14.1). The classification is :func:`app.db.session.database_unavailable`
    through :func:`_store_outage`, and of the two agent entry points only this HTTP one
    wraps it: :func:`agent_host_from_websocket` does not, because
    :func:`app.api.routes_agent.agent_channel` turns every ``AppError`` from this verifier
    into the ``1008`` close, which the agent treats as a terminal authentication failure
    and never reconnects from; a store outage must leave the channel reconnecting with
    its own backoff.
    """
    try:
        return await _verify_agent_host(
            session,
            host_id=request.headers.get(AGENT_HOST_HEADER),
            authorization=request.headers.get("authorization"),
        )
    except Exception as error:
        unavailable = _store_outage(error, operation="agent authentication")
        if unavailable is None:
            raise
        raise unavailable from error


async def agent_host_from_websocket(websocket: WebSocket, session: SessionDep) -> Host:
    """Return the host whose agent is opening ``/api/v1/agent/channel``.

    The same check as :func:`get_agent_host` reading the handshake's own headers: an
    agent is a program and sets headers on its upgrade request, which is why the agent
    channel needs no ticket and a browser socket cannot use this path (plan 0.4.5).

    The refusal is raised as the same ``401`` an ingest request gets. Because the
    socket is refused before it is accepted, the ASGI server answers the upgrade
    request with that status: no control channel is ever established for a host whose
    token is wrong or revoked.
    """
    return await _verify_agent_host(
        session,
        host_id=websocket.headers.get(AGENT_HOST_HEADER),
        authorization=websocket.headers.get("authorization"),
    )


# The agent caller of an ``/api/v1/agent/*`` route. Kept separate from the dashboard
# aliases: an agent route naming ``CurrentUser`` would let a JWT through the one verifier
# that refuses it, which is exactly the confusion plan 0.7.3 forbids.
AgentHost = Annotated[Host, Depends(get_agent_host)]


# The principal kinds a published limit can be keyed on: a client address for the
# unauthenticated login route, an authenticated user and an authenticated host.
RateLimitKey = Literal["ip", "user", "host"]


def _client_ip(request: Request) -> str:
    """Return the peer address the ASGI server reports, or ``"unknown"``.

    The address is ``scope["client"]`` as the server set it. The image's command line
    runs uvicorn with ``--proxy-headers`` (``backend/Dockerfile``), whose
    ``forwarded_allow_ips`` defaults to the loopback addresses ``127.0.0.1, ::1``: the
    server rewrites ``scope["client"]`` from ``X-Forwarded-For`` only when the peer that
    connected is in that list — a proxy on the same host, which is where plan 0.9.2
    puts the TLS-terminating proxy outside this stack — and then takes the right-most
    address in the header that is not itself a trusted proxy. A header from any other
    peer, the compose network's gateway included, is ignored by the server before this
    code sees the request.

    This handler parses no header itself. A value read here would be free text any
    caller could write, and keying the login bucket on it would let one client claim
    unlimited identities; what the bucket is keyed on is the address the ASGI server
    vouched for.
    """
    client = request.client
    return client.host if client is not None else "unknown"


def rate_limit_key(kind: RateLimitKey, principal: str | int, limit: int, window: timedelta) -> str:
    """Return the limiter key for one published limit held against one principal.

    :class:`~app.security.ratelimit.Limiter` keeps one bucket per key string and never
    looks inside the ``(limit, window)`` it is handed, so a key naming only the
    principal would put every limit that principal is subject to into one bucket:
    reports and log batches would drain each other's allowance for a host, and a
    user's host actions, terminal creation and search would share one budget sized by
    whichever of them ran first. Carrying the principal kind, the principal, the limit
    and the whole window seconds keeps each published limit an independent budget
    (plan 0.7.3, "rate limits: ... per host / per user").
    """
    return f"{kind}:{principal}:{limit}:{int(window.total_seconds())}"


def rate_limit(
    limit: int, window: timedelta, *, key: RateLimitKey
) -> Callable[..., Awaitable[None]]:
    """Return the dependency enforcing ``limit`` requests per ``window`` for one principal.

    ``key`` chooses the principal: ``"ip"`` keys the client address from the socket for
    the unauthenticated ``POST /auth/login``; ``"user"`` depends on :data:`CurrentUser`
    and keys the user id; ``"host"`` depends on :data:`AgentHost` and keys the host id,
    for agent ingest. FastAPI caches ``get_current_user`` per request, so declaring it
    inside a ``"user"`` limit does not verify the token a second time.

    The bucket is keyed on the principal and on the published limit itself through
    :func:`rate_limit_key`, so each limit a principal is held to is its own budget: a
    host that has spent its ten reports in a minute can still send its sixty log
    batches, and one user's host actions do not draw on their search allowance.

    The refusal is the :class:`~app.schemas.common.AppError` the limiter raises,
    unchanged: code ``rate_limited`` at ``429`` with the wait in
    ``details["retry_after"]``. The application's ``AppError`` handler is what puts that
    detail on the wire as ``Retry-After`` (see the module docstring), and nothing here
    catches the error or turns it into another status: a throttled caller must retry,
    not believe it is unauthorised.

    A non-positive limit or window is a mistake in a route's declaration and raises
    :class:`ValueError` here, at route-definition time, rather than answering a client
    429 for the server's bug.
    """
    if limit <= 0 or window <= timedelta(0):
        raise ValueError("rate_limit requires a positive limit and a positive window")

    if key == "ip":

        async def _by_ip(request: Request) -> None:
            limiter.check(rate_limit_key("ip", _client_ip(request), limit, window), limit, window)

        return _by_ip

    if key == "user":

        async def _by_user(user: CurrentUser) -> None:
            limiter.check(rate_limit_key("user", user.id, limit, window), limit, window)

        return _by_user

    if key == "host":

        async def _by_host(host: AgentHost) -> None:
            limiter.check(rate_limit_key("host", host.id, limit, window), limit, window)

        return _by_host

    raise ValueError(f"rate_limit key must be 'ip', 'user' or 'host', not {key!r}")


async def _deny(websocket: WebSocket, code: int, reason: str) -> NoReturn:
    """Refuse a browser socket handshake with the documented close ``code``.

    The handshake is accepted before the refusal is raised. A browser receives an
    application close code only on an established WebSocket: a ``websocket.close`` sent
    while the socket is still connecting is how the ASGI server refuses the upgrade, so
    uvicorn answers the handshake with HTTP ``403`` and the browser reports a failed
    connection (close code ``1006``) instead of the ``4401``, ``4403`` or ``4408`` that
    plan 0.7.3 documents. Accepting the socket first puts it past that point, so the
    close frame carrying ``code`` and ``reason`` reaches the client and a browser can
    tell a refused ticket from a dropped connection.

    The close frame itself is left to Starlette: the refusal is raised as
    :class:`starlette.exceptions.WebSocketException`, and the exception middleware
    answers it with exactly one ``websocket.close`` carrying this code and reason.
    Sending ``await websocket.close(...)`` here instead would make the framework's
    handler send a second close on top of a refusal that had already gone through, and
    the ASGI server raises ``RuntimeError`` for a second close message. A client that
    vanished mid-handshake makes the accept raise, which the server treats as a
    disconnected connection.

    ``reason`` is fixed text written by the caller, never a ticket value, a cookie or a
    header: it is logged and carried on the close frame. The socket's own path is
    logged for the same purpose, and ``websocket.url.path`` holds no query string, so
    the ticket in ``?ticket=`` never reaches a log record.

    The record is written at debug, not info: a refused handshake is caller-driven and
    unmetered — the sixty-a-minute ticket-mint limit on ``POST /api/v1/stream/tickets``
    bounds how many tickets one user can mint, not how often a handshake is attempted,
    and the ten-a-minute limit on terminal session creation covers only the terminal
    ticket — so an info record per refusal on this shared helper would let an
    unauthenticated client drive unbounded log volume on every ticket-authenticated
    socket. Its structured fields are ``path`` (the socket's path only, never its query
    string, which carries ``?ticket=``), ``close_code`` and ``reason``, matching the
    terminal router's own refusal record.
    """
    logger.debug(
        "browser socket handshake refused",
        extra={"path": websocket.url.path, "close_code": code, "reason": reason},
    )
    if websocket.client_state is WebSocketState.CONNECTING:
        await websocket.accept()
    raise WebSocketException(code=code, reason=reason)


def _close_code_for(error: AppError) -> int:
    """Return the close code for a refusal the ticket store raised.

    :meth:`app.security.tickets.TicketStore.consume` refuses a ticket that is missing,
    spent or expired with ``unauthorized`` and one minted for another user, another
    surface or another parameter set with ``forbidden``; those become the ``4401`` and
    ``4403`` close codes of plan 0.4.5. Any other code is treated as ``4401``: an
    unexpected refusal never opens the socket and never tells the caller which check
    failed.
    """
    return _CLOSE_FORBIDDEN if error.code == ErrorCode.forbidden else _CLOSE_UNAUTHORIZED


async def _socket_user(websocket: WebSocket, session: AsyncSession) -> User | None:
    """Return the signed-in user a browser socket belongs to, or ``None``.

    A browser cannot set request headers on a WebSocket handshake, so the ticket it
    presents proves *which surface* it may open while the ``HttpOnly`` refresh cookie
    sent with the same handshake proves *who* is opening it. That second proof is what
    makes "a ticket minted for another user" detectable on a socket: the ticket value
    alone carries no identity a caller could be checked against, so the caller comes
    from the session cookie and the ticket's ``user_id`` is compared with it inside
    :meth:`app.security.tickets.TicketStore.consume`.

    ``None`` covers every way the cookie can fail to identify an active, signed-in
    user: no cookie, a malformed value, a session id with no row, a revoked session, an
    expired one, a secret that does not match ``sessions.refresh_hash`` (the hash is
    what authenticates the cookie — a session id is a sequential integer and must not
    be a credential on its own) and a deactivated account. All of them are one
    ``4401`` refusal, so nothing here tells a caller which part it got wrong.

    **The cookie has to reach the socket.** This reads the refresh cookie from the
    handshake, which browsers only send to a path the cookie covers, so the cookie
    ``routes_auth`` sets must be valid for ``/api/v1`` and not only for
    ``/api/v1/auth``.

    The argon2id verification of the cookie's secret is handed to a worker thread with
    :func:`asyncio.to_thread`, because :mod:`app.security.passwords` documents the digest
    as deliberate CPU work (64 MiB, tens of milliseconds) rather than a coroutine: the
    loop keeps serving other requests, sockets and agent ingest while it runs, whichever
    socket surface the handshake is for (plan 0.14.1, "no blocking calls on the event
    loop").
    """
    cookie = websocket.cookies.get(REFRESH_COOKIE_NAME)
    if not cookie:
        return None
    try:
        session_id, secret = parse_refresh_cookie(cookie)
    except AppError:
        return None

    row = (
        await session.execute(
            select(SessionRow, User)
            .join(User, User.id == SessionRow.user_id)
            .where(SessionRow.id == session_id)
        )
    ).first()
    if row is None:
        return None
    session_row: SessionRow = row[0]
    user: User = row[1]

    if session_row.revoked_at is not None:
        return None
    expires_at = session_row.expires_at
    if expires_at.tzinfo is None:
        # A ``timestamptz`` column always arrives timezone-aware; a zone-less value (a
        # hand-built row in a test) is read as UTC rather than raising a comparison
        # error that would turn a refused handshake into a server error.
        expires_at = expires_at.replace(tzinfo=UTC)
    if expires_at <= datetime.now(UTC):
        return None
    if not await asyncio.to_thread(verify_password, secret, session_row.refresh_hash):
        return None
    if not user.is_active:
        return None
    return user


def _socket_ticket_params(websocket: WebSocket, resource: RequestTicketResource) -> dict[str, str]:
    """Return the canonical parameters a parameterised socket presents.

    The values are taken from the handshake's query string and validated through
    :class:`app.schemas.auth.TicketRequest` — the model the minting route parses — so
    the two ends of a ticket agree on spelling: a ``source_id`` sent as ``007`` digests
    as ``7``, which is what the mint stored. A missing or malformed parameter raises
    :class:`ValueError` (pydantic's ``ValidationError`` is one), which
    :func:`ticket_dependency` turns into a ``4403`` refusal because a parameter set the
    schema would not accept cannot equal the digest the ticket was minted with.
    """
    raw = {key: websocket.query_params.get(key, "") for key in _SURFACE_PARAMS[resource]}
    request = TicketRequest(resource=resource, params=raw)
    return dict(request.params)


def log_tail_params(websocket: WebSocket) -> dict[str, str]:
    """Return the ``host_id``/``source_id`` pair a ``WS /api/v1/logs/tail`` socket names.

    Pass it as ``params_builder`` to :func:`ticket_dependency` for
    :data:`app.security.tickets.TicketResource.logs`; the ticket is then bound to the
    host and source it was minted for and a socket presenting a different pair is
    refused with ``4403``.
    """
    return _socket_ticket_params(websocket, RequestTicketResource.logs)


def container_log_params(websocket: WebSocket) -> dict[str, str]:
    """Return the ``host_id``/``container_id`` pair a container-log socket names.

    The ``params_builder`` for
    :data:`app.security.tickets.TicketResource.containers`, on the same terms as
    :func:`log_tail_params`.
    """
    return _socket_ticket_params(websocket, RequestTicketResource.containers)


def ticket_dependency(
    resource: TicketResource,
    *,
    params_builder: Callable[[WebSocket], dict[str, str]] | None = None,
    required_role: str = "viewer",
) -> Callable[..., Awaitable[Ticket]]:
    """Return the dependency authenticating a browser socket by its single-use ticket.

    The returned dependency runs before the route's ``accept()``. On any refusal it
    accepts the handshake and closes the socket with the documented code, so the browser
    receives ``4401``, ``4403`` or ``4408`` rather than a failed upgrade (see
    :func:`_deny`); on success the socket is still connecting when the route accepts it.
    In order:

    1. The caller is identified from the refresh cookie on the handshake
       (:func:`_socket_user`); a missing or invalid cookie is ``4401``.
    2. The ``?ticket=`` value is consumed for that user, for ``resource`` and for the
       parameters ``params_builder`` reads from the socket. The store removes the entry
       before it compares anything, so an attempted replay burns the ticket, and its
       refusals become ``4401`` (missing, spent, expired) and ``4403`` (another user,
       another surface, another parameter set).
    3. The role of the target surface is re-checked against the row read a moment ago,
       so a user demoted between minting the ticket and opening the socket does not keep
       a surface they may no longer open. ``required_role`` is ``"viewer"`` for the
       dashboard stream, the log tail, container logs and the deployment stream when
       their roles are enforced at connect time.

    ``params_builder`` is ``None`` for the terminal socket, whose ticket is bound to a
    session id that its router compares against the session id in the path; passing
    ``None`` skips the parameter digest comparison.

    The handshake's single lookup opens its own session and releases it as soon as that
    lookup returns, rather than taking the request-scoped session: a dashboard socket
    lives until it is closed or the user logs out (plan 0.4.5), so a request-scoped
    session would pin a pooled connection for the socket's lifetime.

    On success the dependency returns the :class:`~app.security.tickets.Ticket` and
    stashes the user and the ticket on ``websocket.state`` for the route that follows.
    """
    if required_role not in ROLE_RANK:
        raise ValueError(f"ticket_dependency received unknown role: {required_role!r}")

    async def dependency(websocket: WebSocket) -> Ticket:
        async with session_scope() as session:
            user = await _socket_user(websocket, session)
        if user is None:
            await _deny(websocket, _CLOSE_UNAUTHORIZED, "socket session is not valid")

        value = websocket.query_params.get("ticket")
        if not value:
            await _deny(websocket, _CLOSE_UNAUTHORIZED, "a ticket is required")

        params: dict[str, str] | None = None
        if params_builder is not None:
            try:
                params = params_builder(websocket)
            except ValueError:
                await _deny(websocket, _CLOSE_FORBIDDEN, "socket parameters are not valid")

        try:
            ticket = await tickets.consume(
                value,
                user_id=user.id,
                resource=resource,
                params=params,
            )
        except AppError as error:
            # The store's messages are fixed text that never repeats the value or the
            # parameters, so they are safe to carry on the close frame and into the log
            # line _deny writes.
            await _deny(websocket, _close_code_for(error), error.message)

        if not role_satisfies(user.role, required_role):
            await _deny(websocket, _CLOSE_FORBIDDEN, "this surface requires a higher role")

        websocket.state.user = user
        websocket.state.ticket = ticket
        return ticket

    return dependency


async def require_ticket_surface(request: Request, body: TicketRequest, user: CurrentUser) -> User:
    """Return the caller of ``POST /api/v1/stream/tickets``, refusing a surface they cannot open.

    The ticket is minted over HTTP, so the role check belongs to the minting surface and
    not to the handler (plan 0.14.1). The required role is the role of the **target**
    surface from :data:`SURFACE_ROLE` — ``stream`` needs ``viewer``, ``logs`` and
    ``containers`` need ``operator`` — which is what makes a ticket impossible to mint
    for a surface the caller could not have opened directly, whatever the handler does
    with the request afterwards. The mapping comes from the same table
    :meth:`app.security.tickets.TicketStore.mint` enforces, so the two gates agree.

    The role the surface was checked against is stashed on
    ``request.state.ticket_surface_role`` so the handler can record what it authorised
    without re-deriving it.
    """
    surface = TicketResource(body.resource)
    required = SURFACE_ROLE[surface]
    if not role_satisfies(user.role, required):
        raise _forbidden(f"minting a {surface.value} ticket requires the {required} role")
    request.state.ticket_surface_role = required
    return user
