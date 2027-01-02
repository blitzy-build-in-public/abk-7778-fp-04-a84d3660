"""The agent-facing API: report ingest, log ingest and the control channel.

``app.main`` mounts this router under ``/api/v1``, so the three routes are the ones
plan 0.7.3 and plan 0.4.2 publish for a managed host's agent:

* ``POST /api/v1/agent/reports`` accepts one metrics-and-inventory report and answers
  ``202 Accepted`` with :class:`~app.schemas.agent.ReportAck`;
* ``POST /api/v1/agent/logs`` accepts one batch of log lines for a configured source
  and answers ``202 Accepted``;
* ``WSS /api/v1/agent/channel`` holds one host's control channel open.

Agent credentials only
----------------------
The three routes authenticate with the agent scheme and nothing else: a per-host
32-byte token presented as ``Authorization: Bearer`` beside the host id in
``X-Fleetview-Host-Id``, verified by :func:`app.api.deps.get_agent_host` on the HTTP
routes and :func:`app.api.deps.agent_host_from_websocket` on the channel. That verifier
reads ``host_tokens``, a different table and a different hash from the dashboard's
users, so a dashboard access JWT presented here is refused exactly like a wrong token
(plan 0.7.3's scheme separation). Both ingest routes refuse with the one ``401``
``app.api.deps`` raises and the channel closes with ``1008`` — plan 0.7.3's close code
for an authentication failure on that surface — and either way five consecutive
failures revoke the token and mark the host ``auth_failed``.

The authenticated host is the only host a request may touch. The payloads carry a
``host_id`` of their own (``AgentReport.host_id``, ``AgentLogBatch.host_id``) because
each report and batch crosses the wire with the host's own identity on it, and a body
naming a different host is refused ``403 forbidden`` rather than silently attributed
to the host that presented the token: an agent cannot write into another host's
records by editing a field.

Rate limits
-----------
Both ingest routes carry the published per-host limits as a dependency, not as a check
inside the handler (plan 0.7.3, "limits are enforced by an in-process token bucket keyed
on the authenticated principal"): reports 10 per minute per host and log batches 60 per
minute per host. Each limit's bucket is keyed on the authenticated host id and on the
published limit itself (:func:`app.api.deps.rate_limit_key`), so a host's reports and
log batches draw on separate budgets and exhausting one limit leaves the other intact.
The refusal is the limiter's own ``429 rate_limited`` and ``app.main``'s ``AppError``
handler renders the wait as ``Retry-After`` before any body is read or any store is
touched.

What the handlers do, and what they deliberately do not
-------------------------------------------------------
``POST /reports`` hands the validated :class:`~app.schemas.agent.AgentReport` straight to
:func:`app.services.ingest.ingest_report`, which owns sequence deduplication, evaluation
of the report in hand, service discovery, the InfluxDB batch write and the host's
last-seen update (plan 0.7.1, 0.8.2). ``POST /logs`` resolves the source and inserts the
batch through :func:`app.services.logs.store` and commits, exactly as the file-decisions
record for this router requires: the service derives the full-text vector through the
migration's trigger and parses levels, so nothing here re-parses a line.

Nothing here validates a metric range, a log level or a path: the pydantic body models
are the wire contract shared with the Go agent (``app.schemas.agent``) and they refuse
what cannot be read before a handler runs. Nothing here matches a service signature,
writes an alert row or names a host from a query parameter either.

``POST /api/v1/agent/logs`` answers ``202 Accepted`` with no body. The API reference
publishes no response shape for that batch, and the agent's tailer only requires a
successful status (a ``4xx`` drops the batch, a ``5xx`` keeps it in the ring for retry),
so inventing a body would publish a contract nothing reads. The stored line count and
the agent's own ``dropped`` accounting are logged instead, so an operator can see both
halves of the ring's fidelity.

The control channel
-------------------
``WSS /api/v1/agent/channel`` accepts the handshake and then authenticates it with
:func:`app.api.deps.agent_host_from_websocket` — the same verifier the ingest routes go
through, reading the same two headers and counting the same failures — and refuses a
host whose token is wrong or revoked with close code ``1008`` (``CLOSE_AUTH_FAILED``).
That is plan 0.7.3's fixed close code for an authentication failure on this surface: a
close code reaches the peer only on an established WebSocket, and ``1008`` is what tells
the agent to stop and log instead of reconnecting in a storm. The refusal is raised as
:class:`~starlette.exceptions.WebSocketException`, which Starlette's exception
middleware turns into that one close frame, the same way
:func:`app.api.deps._deny` refuses a browser socket. Nothing is registered for a
refused host, so no control channel is ever established for it. No ticket is involved —
an agent is a program and sets headers on its upgrade request, which is why the channel
needs no single-use ticket and a browser socket cannot use this path (plan 0.4.5).

Once authenticated, the socket is handed to :mod:`app.agent_hub.registry` and the router
does nothing else with it. The registry owns the connection: it starts the one read
loop, dispatches the inbound vocabulary (``hello``, ``ping``, ``response``,
``stream.data``, ``stream.end``, ``stream.error``), answers the agent's application-level
``ping`` with a ``pong``, tracks per-stream sequence gaps, reaps a silent connection and
publishes the connect and disconnect to whatever :class:`~app.agent_hub.registry.PresenceListener`
``app.main`` installed. This handler awaits the connection's read task so it lives
exactly as long as the socket: uvicorn closes a WebSocket whose ASGI callable has
returned, so a handler that registered and returned would drop every channel the moment
it opened.

The handshake's own database transaction is ended before the socket is held. Resolving
the token runs one ``SELECT`` through the request-scoped session, which leaves a
transaction open on a pooled connection; a control channel lives for as long as the host
is up, so leaving it open would pin one of the pool's thirty connections per host for
days — two hundred hosts would starve the dashboard of connections. The rollback hands
that connection back to the pool and the socket pins nothing; the host id the channel
needs is read before it runs.

No presence bookkeeping is done here: a channel that opens does not itself mark the host
up (the accepted report does, through ``app.services.uptime.mark_up``) and a channel
that closes does not mark it down — the registry reports both to the presence listener
``app.main`` installs, which is the one place that can turn them into interval writes.

Errors
------
Every failure is an :class:`app.schemas.common.AppError` and never a
:class:`fastapi.HTTPException`: ``unauthorized`` at ``401`` for the agent credential on
the two ingest routes and the channel's ``1008`` close for the same refusal there,
``forbidden`` at ``403`` for a body naming another host, ``not_found`` at ``404`` for a
log source that is unknown or disabled, ``validation_error`` at ``422`` for a body the
schema refuses and for the store's permanent rejection of a sample batch,
``rate_limited`` at ``429`` with ``Retry-After``, and ``storage_unavailable`` at ``503``
when a store cannot take the work: the relational store when PostgreSQL cannot be reached
for the credential lookup, the source lookup, the insert or the commit, and InfluxDB when
it cannot take the samples — the answer that sends the agent back to its spool or its log
ring to retry rather than letting a driver error answer ``500 internal_error`` (plan 0.3.3,
0.14.1). Roles are irrelevant here: an agent has no dashboard role, and no handler inspects
one.

No user rules govern this file (plan 0.12 records that none were provided).
"""

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta
from typing import Any, Final

from fastapi import APIRouter, Depends, Response, WebSocket, status
from starlette.exceptions import WebSocketException

from app.agent_hub import registry as hub_registry
from app.agent_hub.protocol import CLOSE_AUTH_FAILED
from app.api.deps import (
    AGENT_LOGS_LIMIT,
    AGENT_REPORTS_LIMIT,
    AgentHost,
    SessionDep,
    agent_host_from_websocket,
    rate_limit,
)
from app.db.session import database_unavailable
from app.schemas.agent import AgentLogBatch, AgentReport, ReportAck
from app.schemas.common import AppError, ErrorCode, ErrorEnvelope
from app.services import ingest, logs

__all__ = ["router"]

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/agent", tags=["agent"])

# The one sentence a report or a batch naming another host is refused with. It names
# neither the host the token authenticates nor the one the body claimed: the caller is
# told what the rule is and nothing about which ids exist (plan 0.14.1).
_HOST_MISMATCH_MESSAGE: Final[str] = "the body names a host other than the authenticated agent"

# What each documented failure status means, for the OpenAPI operation object. ``429`` is
# described per route, because the two limits differ and the description carries the
# numbers; ``401`` covers every agent authentication failure with one sentence because
# the API answers them all identically (plan 0.4.2).
_ERROR_DESCRIPTIONS: Final[dict[int, str]] = {
    401: (
        "The agent credential was refused: a missing header, an unknown host, a revoked "
        "token, a host an administrator disabled, or a token that does not match the "
        "host's stored hash."
    ),
    403: "The body names a host other than the one the agent token authenticates.",
    404: "The batch names a log source this host does not have, or one that is disabled.",
    422: (
        "The request body failed validation, or the time-series store rejected the "
        "samples permanently. The uniform error envelope carries the detail in `details`."
    ),
    503: (
        "A store could not take the work: PostgreSQL could not be reached for the credential "
        "lookup, the source lookup, the insert or the commit, or the time-series store could "
        "not take a report's samples. The agent keeps the report or batch and retries; "
        "samples are written at their original `collected_at`."
    ),
}


def _database_outage(error: Exception, *, operation: str) -> AppError | None:
    """Return the ``503`` refusal for a PostgreSQL connectivity failure, else ``None``.

    The single place these routes classify a store failure, so both ingest handlers treat a
    dead connection exactly as :func:`app.api.deps.get_agent_host` does: an ``AppError``
    the services already chose — the log store's missing-partition ``503``, the ``404`` for
    an unknown source — and every non-connectivity error are left to propagate unchanged
    (:func:`app.db.session.database_unavailable`). The warning names the operation and the
    exception class only: a driver's message can carry the target, and the DSN holds the
    password.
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


def _error_responses(
    *codes: int, limit: tuple[int, timedelta] | None = None
) -> dict[int | str, dict[str, Any]]:
    """Return the ``responses`` map documenting the uniform envelope for ``codes``.

    Built per route rather than shared as a module constant because FastAPI updates the
    mapping it is handed in place, so one dict reused across routes would accumulate
    another route's entries. ``429`` takes its description and its ``Retry-After``
    header schema from the route's own limit, so the documented budget is the one the
    dependency enforces.
    """
    responses: dict[int | str, dict[str, Any]] = {}
    for code in codes:
        if code == 429:
            if limit is None:
                raise ValueError("a 429 response needs the route's rate limit to describe it")
            entry: dict[str, Any] = {
                "model": ErrorEnvelope,
                "description": (
                    f"The limit of {limit[0]} requests per "
                    f"{int(limit[1].total_seconds())} seconds per host is exhausted. "
                    "`Retry-After` carries the number of seconds to wait."
                ),
                "headers": {
                    "Retry-After": {
                        "description": "Seconds to wait before the next request.",
                        "schema": {"type": "integer"},
                    }
                },
            }
        else:
            entry = {"model": ErrorEnvelope, "description": _ERROR_DESCRIPTIONS[code]}
        responses[code] = entry
    return responses


def _refuse_host_mismatch(claimed: str, authenticated: str) -> None:
    """Raise the one refusal a report or batch naming another host gets.

    ``claimed`` and ``authenticated`` are both ``hosts.id`` ULIDs the caller had in hand;
    neither is echoed, so the error text cannot be used to test whether an id exists.
    """
    if claimed == authenticated:
        return
    raise AppError(
        code=ErrorCode.forbidden,
        message=_HOST_MISMATCH_MESSAGE,
        status_code=403,
    )


@router.post(
    "/reports",
    response_model=ReportAck,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Accept one agent report",
    responses=_error_responses(401, 403, 422, 429, 503, limit=AGENT_REPORTS_LIMIT),
)
async def submit_report(
    report: AgentReport,
    session: SessionDep,
    host: AgentHost,
    _rate_limit: None = Depends(rate_limit(*AGENT_REPORTS_LIMIT, key="host")),
) -> ReportAck:
    """Ingest one report from an authenticated host's agent.

    The dependency has already proved the token, and the limit has been charged against
    the authenticated host id. The report is handed to
    :func:`app.services.ingest.ingest_report`, which refuses a body naming another host,
    recognises a retried sequence, evaluates the report in hand before writing it and
    answers ``{"accepted": true, "duplicate": <bool>}``: ``duplicate`` is ``true`` when
    the sequence had already been evaluated, which skips evaluation only — the samples
    are still written at their original ``collected_at``.

    A store outage — InfluxDB taking no samples, or PostgreSQL unreachable for the
    claim, the evaluation, the host row or the commit — answers ``503
    storage_unavailable`` and the agent spools; a sample the store rejects permanently
    answers ``422 validation_error``, which the agent does not retry. The InfluxDB and
    ``422`` refusals are raised by the service; the relational outage is classified here
    through :func:`app.db.session.database_unavailable`, and every other error is
    re-raised unchanged for the application's single unhandled-error handler.
    """
    try:
        return await ingest.ingest_report(report, host, session=session)
    except Exception as error:
        unavailable = _database_outage(error, operation="agent report ingest")
        if unavailable is None:
            raise
        raise unavailable from error


@router.post(
    "/logs",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Accept one batch of agent-shipped log lines",
    responses=_error_responses(401, 403, 404, 422, 429, 503, limit=AGENT_LOGS_LIMIT),
)
async def submit_log_batch(
    batch: AgentLogBatch,
    session: SessionDep,
    host: AgentHost,
    _rate_limit: None = Depends(rate_limit(*AGENT_LOGS_LIMIT, key="host")),
) -> Response:
    """Store one batch of lines an authenticated host's agent shipped.

    The batch is validated by its pydantic model and handed whole to
    :func:`app.services.logs.store`, which resolves the source by ``(id, host_id)`` and
    refuses one that is unknown or disabled for this host with ``404 not_found`` — an
    agent may write only for a source its own host has configured. The handler commits
    at its own boundary: the store never commits, and the live tail subscribers of the
    source receive the batch only once the commit lands, so a browser never shows a line
    a search cannot return.

    The answer is ``202 Accepted`` with no body, as the agent's tailer requires only a
    successful status. The number of lines stored and the batch's ``dropped`` count — the
    lines the agent's bounded ring discarded since its last accepted batch — ride as
    structured fields on one DEBUG record, and a non-zero ``dropped`` count raises a WARN
    record of its own, so an operator can see what the ring lost without the control plane
    inventing a response contract nothing reads. A missing day partition surfaces from
    the store as ``503 storage_unavailable`` rather than a silently dropped batch: the
    agent keeps the batch and retries. A PostgreSQL outage anywhere in the source lookup,
    the insert or the commit answers the same ``503 storage_unavailable`` — an
    unreachable store is a stated cause, never an unhandled ``500`` — and the
    request-scoped session dependency rolls the transaction back; nothing is rolled back
    a second time here.
    """
    _refuse_host_mismatch(batch.host_id, host.id)
    try:
        inserted = await logs.store(session, host, batch.source_id, batch.lines)
        await session.commit()
    except Exception as error:
        unavailable = _database_outage(error, operation="agent log batch ingest")
        if unavailable is None:
            raise
        raise unavailable from error
    # One outcome record per accepted batch, at DEBUG: the published limit is sixty
    # batches a minute per host (plan 0.7.3), and at INFO those records would bury the
    # WARN/ERROR records an operator reads a log for — the reason
    # ``app.services.ingest`` logs its per-report outcome at DEBUG as well. The host, the
    # source and the outcome ride as structured fields (plan 0.14.1), so a collector
    # filters on them without parsing the message.
    logger.debug(
        "log batch stored: host_id=%s source_id=%d inserted=%d dropped=%d",
        host.id,
        batch.source_id,
        inserted,
        batch.dropped,
        extra={
            "host_id": host.id,
            "source_id": batch.source_id,
            "inserted": inserted,
            "dropped": batch.dropped,
        },
    )
    # The lines the agent's bounded ring discarded since its last accepted batch are what
    # an operator has to act on (plan 0.4.2), so a non-zero count is the one record this
    # path raises at WARN, carrying the host, the source and the count as structured
    # fields (plan 0.14.1).
    if batch.dropped > 0:
        logger.warning(
            "agent log batch dropped %d line(s)",
            batch.dropped,
            extra={
                "host_id": host.id,
                "source_id": batch.source_id,
                "dropped": batch.dropped,
            },
        )
    return Response(status_code=status.HTTP_202_ACCEPTED)


@router.websocket("/channel")
async def agent_channel(websocket: WebSocket, session: SessionDep) -> None:
    """Hold one host's agent control channel open for as long as the socket lives.

    The handshake is accepted before the credential is checked, because the ``1008``
    close code plan 0.7.3 fixes for an authentication failure on this surface can only
    be sent on an established WebSocket. The upgrade request's own headers are then
    verified by :func:`app.api.deps.agent_host_from_websocket`; a wrong or revoked
    credential raises the same ``401`` :class:`~app.schemas.common.AppError` an ingest
    request gets, which is re-raised here as
    :class:`~starlette.exceptions.WebSocketException` so Starlette's exception middleware
    answers the socket with exactly one close frame carrying ``1008``. Nothing is
    registered and the handler returns, so a refused host gets no control channel and no
    entry in the registry.

    An authenticated socket is bookkeeping the registry owns: hand it to
    :func:`app.agent_hub.registry.AgentRegistry.register` — which starts the single read
    loop and reports the connect to the presence listener — and await that connection's
    read task so the handler outlives the socket and no longer.

    The token lookup's transaction is ended before the socket is held: it ran one
    ``SELECT`` through the request-scoped session, and a channel that lives for days must
    not pin a pooled PostgreSQL connection for the life of the host. The host id is read
    into a local before the rollback, because a rollback expires the loaded row.
    """
    await websocket.accept()
    try:
        host = await agent_host_from_websocket(websocket, session)
    except AppError as refusal:
        await session.rollback()
        logger.info(
            "agent channel refused: close_code=%d error_code=%s",
            CLOSE_AUTH_FAILED,
            refusal.code,
        )
        raise WebSocketException(code=CLOSE_AUTH_FAILED, reason=refusal.message) from refusal
    host_id = host.id
    await session.rollback()
    connection = hub_registry.registry.register(host_id, websocket)
    read_task = connection.take_read_task()
    if read_task is not None:
        await asyncio.wait({read_task})
