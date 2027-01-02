"""Component health, channel status, stream tickets and the dashboard stream socket.

``app.main`` mounts this router under ``/api/v1``, so the four routes below are the ones
plan 0.7.3 publishes for the control plane's own state and for the dashboard's push
channel:

* ``GET /api/v1/system/health`` (viewer+) reports each dependency and each background job
  separately — ``database``, ``influx``, ``agent_channels``, ``workers`` and
  ``static_bundle`` — and answers ``200`` whenever the request itself succeeds;
* ``GET /api/v1/settings/channels`` (admin+) reports whether the email and Slack channels
  are configured: the two flags and the envelope sender, never a credential;
* ``POST /api/v1/stream/tickets`` mints the single-use 60-second ticket a browser socket
  presents as ``?ticket=`` (plan 0.4.5, plan 0.7.3), for the surface the caller names;
* ``WS /api/v1/stream`` is the dashboard's push socket: a ticket-authenticated subscription
  to the ``fleet``, ``alerts``, ``host:<id>`` and ``deploy:<id>`` topics, carrying the
  ``StreamEnvelope`` frames ``app.services.realtime`` builds.

The decisions a reader would otherwise reasonably take the other way:

* **The ticket mint's role check is the role of the surface, not of the route.** Every
  authenticated caller may reach the mint — a viewer opens the dashboard stream — so the
  dependency is :func:`app.api.deps.require_ticket_surface`, which resolves the role of the
  *target* surface from ``app.security.tickets.RESOURCE_REQUIRED_ROLE`` (``viewer+`` for
  ``stream``, ``operator+`` for ``logs`` and ``containers``) and refuses a caller below it
  with ``403``. The handler inspects no role itself (plan 0.14.1), and
  :meth:`app.security.tickets.TicketStore.mint` enforces the same map a second time, so a
  ticket can never open a surface the caller could not have opened directly.
* **The ticket-mint limit is this route's own dependency, on its own bucket.** The mint
  carries :data:`app.security.ratelimit.TICKETS_PER_USER` — 60 mints a minute for the
  authenticated caller — so an exhausted allowance is answered ``429 rate_limited`` with
  ``Retry-After`` before a ticket is minted: the ticket table holds at most 10,000 entries
  and evicts the soonest-to-expire, so an unmetered mint loop could evict other users'
  pending tickets. The six limits plan 0.7.3 names are aliased in ``app.api.deps``; the
  plan names no ticket-mint limit, so the tuple's only home is
  :mod:`app.security.ratelimit` and the dependency is declared here. It names the limit in
  its bucket key because the published limit has the same 60-a-minute-per-user shape as
  the log-search limit and :func:`app.api.deps.rate_limit_key` keys a bucket by the
  principal, the limit and the window alone — sixty searches would otherwise refuse a
  stream ticket, and sixty mints a search.
* **A ticket value is never logged, echoed or recorded.** It is a bearer credential for its
  60-second life (plan 0.4.5), so the value exists in this process only in the response
  body that answers the mint. The one debug line written here names the resource and the
  caller's id and nothing else — not the value, not the params, not the request body — and
  the socket's reader logs a rejected message with fixed text, never the text a client
  sent.
* **Health is one composition shared with ``GET /healthz``, and its behaviour during a
  PostgreSQL outage differs because this route authenticates.** Both surfaces build the
  same five components — the database check, the InfluxDB ping plus bootstrap state, the
  agent registry's connection count and channel sweep, the job outcomes
  :func:`app.workers.scheduler.status` reports for the scheduled loops, the two ingest
  stages (``ingest_evaluation`` and ``ingest_discovery``) and the ``notifications``
  dispatcher job, and the dashboard bundle directory — through
  :func:`app.services.health.compose_health_report`, the one module both import. The
  bundle root that composition reports is the one the application cached on its state at
  startup, so this route reuses the resolution the SPA catch-all serves from instead of
  searching the candidate directories again on every request, and the two surfaces cannot
  disagree about whether a bundle exists (plan 0.4.1). The readiness rule is
  ``/healthz``'s alone: it needs no sign-in and answers ``503`` when PostgreSQL is
  unreachable because it gates the container, and it omits the per-job list because it is
  unauthenticated. Its handler never answers ``503``; when it is reached and its own
  database probe finds the store unreachable it answers ``200`` with
  ``database.ok = False``, so the dashboard renders that component's state instead of an
  error page. A PostgreSQL outage that stops the caller's user row from being read never
  reaches the handler — the authentication dependency
  (:func:`app.api.deps.get_current_user`) fails first and the request answers ``503`` with
  the uniform error envelope's ``storage_unavailable``.
* **The stream socket sends no application-level ping frame.** The 25-second heartbeat of
  plan 0.7.3 is the ASGI server's protocol-level ping, which uvicorn sends without this
  handler doing anything; ``SERVER_PING_INTERVAL_SECONDS`` bounds only the writer's idle
  wait for a queued envelope, so the writer wakes periodically to notice a connection the
  hub has closed. An inbound ``{"action": "ping"}`` is consumed and answered with nothing:
  the published outbound message on this socket is the envelope and nothing else.

A subscribe message the hub refuses — an unknown topic spelling, a host id that names no
host row, a connection already at the 50-topic cap — leaves the connection **open** with
nothing applied. A ``host:<id>`` the hub's known-host cache has not been told about is
resolved against the ``hosts`` table first (:func:`_remember_known_hosts`), because a cache
emptied by a restart must not refuse a host that exists. The refusal is logged with the
hub's own fixed code and message and the socket stays usable for the next message, because
the documented close codes for this socket are only ``1000`` (logout), ``1012`` (backend
restart), ``4401`` (missing, spent or expired ticket) and ``4403`` (a ticket minted for
another user, surface or parameter set); a subscription mistake is not one of them. This
route never closes the socket itself: on the normal disconnect path the client is already
gone, and on a server-side close the hub has sent the frame.

Nothing here reads configuration, builds an engine or touches a store at import time, so
``app.api.routes_system`` imports with an empty environment; the settings the channel status
reports arrive through ``SettingsDep``, so a test replaces them through
``app.dependency_overrides`` rather than through the process environment. The health
composition lives in :mod:`app.services.health`, which resolves the bundle root once per
app through :func:`app.services.health.static_root` and computes the candidate directories
when it resolves them, never at import.

No user rules govern this file (plan 0.12 records that none were provided).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence
from typing import Annotated, Any, Final, cast

from fastapi import APIRouter, Depends, Request, WebSocket
from pydantic import ValidationError
from sqlalchemy import select
from starlette.websockets import WebSocketDisconnect

from app.api.deps import (
    AdminDep,
    SettingsDep,
    ViewerDep,
    require_ticket_surface,
    ticket_dependency,
)
from app.db.models import Host, User
from app.db.session import session_scope
from app.schemas.auth import SubscribeMessage, TicketRequest, TicketResponse
from app.schemas.common import AppError, ErrorEnvelope
from app.schemas.system import (
    ChannelStatus,
    EmailChannelStatus,
    HealthReport,
    SlackChannelStatus,
)
from app.schemas.users import Role
from app.security.ratelimit import TICKETS_PER_USER, limiter
from app.security.tickets import Ticket, TicketResource, tickets
from app.services import health, realtime
from app.settings import redact

__all__ = ["router"]

logger = logging.getLogger(__name__)

router = APIRouter(tags=["system"])

# What each documented failure status means, for the OpenAPI operation objects.
_ERROR_DESCRIPTIONS: Final[dict[int, str]] = {
    401: "No valid access token was presented for the request.",
    403: "The caller's role does not allow this action, or the account is deactivated.",
    422: (
        "The request body failed validation. The uniform error envelope carries the "
        "detail in `details`."
    ),
    429: (
        f"The limit of {TICKETS_PER_USER[0]} ticket mints per "
        f"{int(TICKETS_PER_USER[1].total_seconds())} seconds per user is exhausted. "
        "`Retry-After` carries the number of seconds to wait."
    ),
}


def _error_responses(*codes: int) -> dict[int | str, dict[str, Any]]:
    """Return the ``responses`` map documenting the uniform envelope for ``codes``.

    Built per route rather than shared as a module constant because FastAPI updates the
    mapping it is handed in place, so one dict reused across routes would accumulate
    another route's entries. A ``429`` also documents the ``Retry-After`` header the
    application's ``AppError`` handler puts on the wire.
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
                    "description": "Seconds to wait before the next ticket-mint request.",
                    "schema": {"type": "integer"},
                }
            }
        responses[code] = entry
    return responses


# ------------------------------------------------------------------ health and channels


@router.get(
    "/system/health",
    response_model=HealthReport,
    summary="Report component health",
    responses=_error_responses(401, 403),
)
async def system_health(request: Request, _user: ViewerDep) -> HealthReport:
    """Report every dependency and background job separately, answering ``200`` when reached.

    This is the report ``GET /healthz`` builds, for a signed-in caller: the same five
    components from the same probes, assembled by
    :func:`app.services.health.compose_health_report` — the one composition both surfaces
    import, so neither can drift from the other. The readiness rule belongs to ``/healthz``
    alone — it needs no sign-in and answers ``503`` when PostgreSQL is unreachable, which is
    what fails the container's healthcheck. This handler never answers ``503``: when it is
    reached and its own database probe reports the store unreachable it answers ``200`` with
    ``database.ok = False``, so the dashboard renders that component's state instead of an
    error page. A PostgreSQL outage that stops the caller's user row from being read never
    reaches this handler, because the authentication dependency fails first and the request
    answers ``503`` with the uniform error envelope's ``storage_unavailable``.

    The two store probes are independent and each bounded at two seconds, so they run
    together: one stalled store costs the answer two seconds rather than four. The worker
    component is ``ok`` only when no job's ``last_error`` is set, and its ``detail`` names
    the failing jobs (plan 0.7.4); its ``jobs`` list holds the scheduler's loops, the two
    ingest stages (``ingest_evaluation`` and ``ingest_discovery``) and the ``notifications``
    dispatcher job, composed by :func:`app.workers.scheduler.status` from the dispatcher's
    own health report and the ingest stages' failure report. This is the surface that
    carries the per-job list: ``GET /healthz`` is unauthenticated and sends the workers
    component without it. The bundle root is the application's cached resolution —
    :func:`app.services.health.static_root` resolves the candidate directories once per app
    — so this report names the bundle the SPA catch-all actually serves. No detail carries
    a DSN, a URL or a token: the fixed strings in :mod:`app.services.health` and the
    redacted job errors are the whole vocabulary.
    """
    report, _database_ok = await health.compose_health_report(request.app, include_jobs=True)
    return report


@router.get(
    "/settings/channels",
    response_model=ChannelStatus,
    summary="Report the notification channels' configured state",
    responses=_error_responses(401, 403),
)
async def channel_status(_user: AdminDep, settings: SettingsDep) -> ChannelStatus:
    """Report whether the email and Slack channels are configured, and never their secrets.

    Plan 0.4.7 fixes the body at ``{email: {enabled, from}, slack: {enabled}}``: the SMTP
    host, port, username and password stay in the environment and the webhook URL is
    itself the credential, so neither reaches the wire. ``ChannelStatus`` is a closed model
    with no field that could carry one, and the response model is the only serialisation
    path (plan 0.14.1).

    The flags are read from the injected settings rather than from
    :func:`app.settings.get_settings` directly, so a test can override
    ``app.api.deps.get_settings_dep`` without changing the process environment.
    """
    return ChannelStatus(
        email=EmailChannelStatus(
            enabled=settings.email_channel_enabled,
            from_=settings.smtp_from,
        ),
        slack=SlackChannelStatus(enabled=settings.slack_channel_enabled),
    )


# ------------------------------------------------------------------------- stream ticket

# The name the ticket-mint limit's bucket carries. ``app.api.deps.rate_limit_key`` names a
# bucket after the principal kind, the principal, the limit and the window alone, and the
# six limits it applies share no shape; the ticket-mint limit is 60 a minute per user, the
# shape the log-search limit already has, so a key from that helper alone would put one
# user's searches and their ticket mints in one bucket. Naming the limit keeps each
# published limit its own budget without changing ``app.api.deps``.
_TICKET_MINT_BUCKET: Final[str] = "stream-ticket-mint"


def _ticket_mint_key(user_id: int) -> str:
    """Return the limiter key of one user's ticket-mint allowance."""
    limit, window = TICKETS_PER_USER
    return f"user:{user_id}:{_TICKET_MINT_BUCKET}:{limit}:{int(window.total_seconds())}"


async def _limit_ticket_mint(user: Annotated[User, Depends(require_ticket_surface)]) -> None:
    """Spend one of the caller's ticket-mint tokens, or answer ``429`` before any mint.

    :data:`app.security.ratelimit.TICKETS_PER_USER` is the published limit — 60 mints a
    minute for one authenticated user. It is a dependency rather than a check inside the
    handler, so an exhausted allowance is refused before the handler runs and no ticket is
    minted (plan 0.14.1). The caller arrives through
    :func:`app.api.deps.require_ticket_surface` first, so a request the caller's role does
    not allow is answered ``403`` and spends nothing of the allowance.

    The refusal is the limiter's own :class:`~app.schemas.common.AppError` — code
    ``rate_limited`` at ``429``, with the wait in ``details["retry_after"]``, which
    ``app.main``'s handler renders as ``Retry-After`` — and nothing here catches or
    rewrites it.
    """
    limiter.check(_ticket_mint_key(user.id), *TICKETS_PER_USER)


@router.post(
    "/stream/tickets",
    response_model=TicketResponse,
    status_code=201,
    summary="Mint a single-use WebSocket ticket",
    responses=_error_responses(401, 403, 422, 429),
)
async def mint_stream_ticket(
    body: TicketRequest,
    user: Annotated[User, Depends(require_ticket_surface)],
    _rate_limit: None = Depends(_limit_ticket_mint),
) -> TicketResponse:
    """Mint one single-use 60-second ticket for the socket surface ``body.resource`` names.

    The caller arrives through :func:`app.api.deps.require_ticket_surface`, which checks the
    role of the *target* surface — ``viewer+`` for ``stream``, ``operator+`` for ``logs``
    and ``containers`` — and refuses a caller below it with ``403`` before this handler
    runs; no role is inspected here (plan 0.14.1). :meth:`app.security.tickets.TicketStore.mint`
    enforces the same map again, so neither gate alone decides who may open a surface.

    The mint is limited to 60 requests a minute for one authenticated user
    (:data:`app.security.ratelimit.TICKETS_PER_USER`): the table holds at most 10,000
    tickets and evicts the soonest-to-expire when it is full, so an unmetered loop could
    evict every other user's pending ticket. The allowance is spent by
    :func:`_limit_ticket_mint` before this handler runs, so the sixty-first mint in a
    minute is answered ``429 rate_limited`` with ``Retry-After`` and mints nothing.

    ``TicketRequest`` validates the parameter set for the resource and canonicalises the
    source id it carries, so the digest the ticket is bound to is the text the socket's
    handshake will present; a mismatched or malformed parameter set is a ``422`` from the
    request validation the application renders as the uniform envelope. The ticket is
    stored in the process-local table only: it lives there until it is consumed or expires,
    and the response body is the one place its value ever appears. The debug line names the
    resource and the caller and nothing else.
    """
    ticket = await tickets.mint(
        user.id,
        TicketResource(body.resource),
        role=user.role,
        params=dict(body.params),
    )
    logger.debug(
        "stream ticket minted: resource=%s user_id=%d",
        body.resource.value,
        user.id,
        extra={"resource": body.resource.value, "user_id": user.id},
    )
    return TicketResponse(ticket=ticket.value, expires_at=ticket.expires_at)


# -------------------------------------------------------------------- dashboard stream


async def _remember_known_hosts(topics: Sequence[str]) -> None:
    """Mark the hosts ``topics`` names that exist, so the hub accepts their subscriptions.

    ``app.services.realtime`` keeps the known host ids in memory only and touches no
    store, so a hub whose cache was emptied by a restart would refuse ``host:<id>`` for a
    host that exists in the ``hosts`` table — and a browser, which sends only the topics
    it has not subscribed yet, would never ask again until its socket reconnected. The
    ids the hub reports missing are therefore resolved here against that table, the
    authority on whether a host exists (plan 0.4.5), and the rows it returns are marked
    before :meth:`app.services.realtime.RealtimeHub.subscribe` decides.

    The lookup opens a session of its own and releases it as soon as the statement
    returns, rather than taking the request-scoped session: a dashboard socket outlives
    any request, and a request-scoped session would pin a pooled connection for the
    socket's life. A store failure is logged and answered with nothing — the hub's
    ``unknown host`` refusal then stands and the socket stays open, so a database outage
    can neither close the stream nor turn a subscribe into a crash.
    """
    unknown = realtime.hub.unknown_host_ids(topics)
    if not unknown:
        return
    # ``SubscribeMessage`` already bounds a frame at ``realtime.MAX_TOPICS`` topics, so a
    # message reaching here cannot exceed the cap. The guard stays as a backstop for this
    # lookup rather than for the hub: were a caller ever to pass more ids, they could not
    # be applied whatever the table answers, so the query is skipped instead of spent on a
    # result that cannot change the outcome.
    if len(unknown) > realtime.MAX_TOPICS:
        return
    try:
        async with session_scope() as session:
            found = await session.scalars(select(Host.id).where(Host.id.in_(unknown)))
            host_ids = list(found.all())
    except Exception as error:
        logger.warning("stream host lookup failed: %s", redact(str(error)))
        return
    for host_id in host_ids:
        realtime.hub.mark_host_known(host_id)


async def _read_stream(websocket: WebSocket, subscriber: realtime.Subscriber) -> None:
    """Read subscription messages from one browser socket until the client disconnects.

    Each text frame is parsed as :class:`app.schemas.auth.SubscribeMessage`. A frame that
    is not that shape — malformed JSON, an unknown action, a ``ping`` carrying topics, or a
    binary frame the client sent instead of text — is logged with fixed text and dropped,
    never echoed: the text is attacker-supplied and naming it in a log record would put a
    caller's bytes in the operator's log. The socket stays open, because none of the
    published close codes of this socket reports a bad message.

    A ``subscribe`` first resolves the ``host:<id>`` topics the hub has not been told
    about against the ``hosts`` table (:func:`_remember_known_hosts`), so a host that
    exists is accepted even before it has reported since the process started. A subscribe
    the hub still refuses — an unknown topic spelling, a host id that names no host row, a
    connection at the topic cap — raises :class:`app.schemas.common.AppError`, and the
    refusal is logged with the hub's fixed code and message while the connection stays
    open with nothing applied: the hub applies every topic of a message or none of them.
    ``ping`` is consumed and answered with nothing (the keepalive is the ASGI server's
    protocol-level ping), and ``unsubscribe`` drops the named topics without a reply.
    """
    while True:
        try:
            frame = await websocket.receive()
        except (WebSocketDisconnect, RuntimeError):
            return
        if frame["type"] == "websocket.disconnect":
            return
        text = frame.get("text")
        if not isinstance(text, str):
            # A binary frame arrives as ``websocket.receive`` carrying ``bytes`` and no
            # ``text`` member, and ``WebSocket.receive_text`` indexes ``message["text"]``
            # directly: using it here would raise ``KeyError`` out of this task and drop
            # the socket with no close frame at all. A non-text frame is one more message
            # that is not the shape this surface accepts, so it is dropped like a
            # malformed one and the socket stays open.
            logger.warning("stream message rejected: not a text frame")
            continue
        try:
            message = SubscribeMessage.model_validate_json(text)
        except ValidationError:
            logger.warning("stream message rejected: not a valid subscription message")
            continue
        if message.action == "subscribe":
            await _remember_known_hosts(message.topics)
            try:
                await realtime.hub.subscribe(subscriber, message.topics)
            except AppError as error:
                logger.warning(
                    "stream subscribe refused: code=%s message=%s",
                    error.code.value,
                    error.message,
                )
        elif message.action == "unsubscribe":
            realtime.hub.unsubscribe(subscriber, message.topics)


async def _write_stream(websocket: WebSocket, subscriber: realtime.Subscriber) -> None:
    """Drain one subscriber's bounded queue onto its socket until either end closes.

    The wait for the next envelope is bounded by
    :data:`app.services.realtime.SERVER_PING_INTERVAL_SECONDS`
    purely as a wake-up cadence: the 25-second heartbeat of plan 0.7.3 is the ASGI server's
    protocol-level ping, so a timeout sends no frame and only returns to the loop to notice
    that the hub closed this connection (``subscriber.closed``, set when logout or shutdown
    closes it). Each envelope is written in the JSON encoding
    :class:`app.schemas.auth.StreamEnvelope` defines, exactly as the hub built it.

    A socket that closed underneath a send — the browser went away, or the hub sent the
    close frame while an envelope was queued — raises ``WebSocketDisconnect`` or, from
    Starlette's own state check, ``RuntimeError``; both end the loop quietly, because there
    is nobody left to tell.
    """
    while True:
        if subscriber.closed:
            return
        try:
            envelope = await asyncio.wait_for(
                subscriber.queue.get(), timeout=realtime.SERVER_PING_INTERVAL_SECONDS
            )
        except TimeoutError:
            continue
        try:
            await websocket.send_text(envelope.model_dump_json())
        except (WebSocketDisconnect, RuntimeError):
            return


def _log_task_failure(task: asyncio.Task[None]) -> None:
    """Log an unexpected stream-task failure by exception class only.

    A task's exception text can carry a frame payload or a socket detail a log line has no
    business holding, so the class name is the whole record. Cancellation is how the
    handler ends the task that outlived the other one and is not a failure.
    """
    if task.cancelled():
        return
    error = task.exception()
    if error is not None:
        logger.warning("stream task ended with %s", type(error).__name__)


@router.websocket("/stream")
async def dashboard_stream(
    websocket: WebSocket,
    _ticket: Annotated[
        Ticket,
        Depends(ticket_dependency(TicketResource.stream, required_role="viewer")),
    ],
) -> None:
    """Serve the dashboard's push socket: subscribe to topics and receive their envelopes.

    The ticket dependency runs before the handshake is accepted: it identifies the caller
    from the refresh cookie, consumes the single-use ``stream`` ticket and refuses a
    missing, spent or expired ticket with ``4401`` and a ticket minted for another user,
    another surface or a parameter set with ``4403`` (plan 0.4.5). No ``params_builder`` is
    passed: ``app.schemas.auth.TicketRequest`` allows no parameters for the ``stream``
    resource and ``POST /api/v1/stream/tickets`` refuses them, so a params-bound consume
    would refuse every real ticket. On success the dependency stashes the user on
    ``websocket.state.user``.

    The connection is registered on the process-wide hub and then driven by two tasks: a
    reader that applies subscription messages and a writer that drains this subscriber's
    bounded queue. They run until either ends — the client disconnects, or the hub closes
    the socket on logout (``1000``) or shutdown (``1012``) — at which point the other task
    is cancelled, both outcomes are retrieved so no exception is left unretrieved, and the
    subscriber is unregistered in the ``finally`` so a closed socket never holds a queue or
    receives a fan-out.

    The route calls ``websocket.close()`` on no path: the client that disconnected is
    already gone, and a server-side close was sent by :mod:`app.services.realtime` before
    it unregistered the subscriber.
    """
    await websocket.accept()
    user: User = websocket.state.user
    # ``users.role`` is a checked VARCHAR whose constraint holds the three members of the
    # role vocabulary, so the stored text is one of the literals the hub ranks; the cast
    # records that invariant rather than re-validating a value the database already holds.
    subscriber = realtime.hub.register(websocket, user.id, cast(Role, user.role))
    tasks: set[asyncio.Task[None]] = {
        asyncio.create_task(_read_stream(websocket, subscriber)),
        asyncio.create_task(_write_stream(websocket, subscriber)),
    }
    try:
        done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in pending:
            task.cancel()
        for task in done:
            _log_task_failure(task)
        await asyncio.gather(*pending, return_exceptions=True)
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        realtime.hub.unregister(subscriber)
