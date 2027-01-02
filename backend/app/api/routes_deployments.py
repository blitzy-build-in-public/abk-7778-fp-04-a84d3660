"""Deployment targets, deploys, rollbacks and the deployment progress socket.

``app.main`` mounts this router under ``/api/v1``, so the six routes are the ones plan
0.7.3 publishes for deployment automation:

* ``GET /api/v1/hosts/{id}/deployment-targets`` (viewer+) lists one host's targets;
* ``POST /api/v1/hosts/{id}/deployment-targets`` (admin+) adds a target and pushes the
  host's configuration to its agent;
* ``GET /api/v1/deployments`` (viewer+) reads the deployment history, filtered by
  ``host_id``, ``status``, ``from`` and ``to``;
* ``POST /api/v1/deployments`` (operator+) starts a deploy of a configured target;
* ``POST /api/v1/deployments/{id}/rollback`` (operator+) rolls one deployment back;
* ``WS /api/v1/deployments/{id}/stream`` (operator+) streams a run's output and status.

Why the handlers are thin
-------------------------
Every handler resolves the rows it names and delegates. A deploy, a rollback, a history
page and the progress stream are all ``app.services.deployments``: that module owns the
idempotency record in ``job_runs``, the audit rows, the typed frames on the host's control
channel, the ``agent_offline`` refusal and the closure of a run nothing is driving,
because each of those is a rule about a deployment rather than about HTTP (plan 0.7.1).
Nothing here resolves a ``ref``, builds a ``git`` argument list or starts a process: what
reaches a host is a target id, a revision and a request id in a frame the service mints,
and the agent re-validates every value against its own configuration (plan 0.4.3).

Adding a target is the one write this router owns, because plan 0.7.1 defines no
configuration service for it. The row is inserted, committed and then pushed to the
host's agent as one ``config.sync`` frame through ``app.api.routes_hosts.push_config_sync``
— the path a log source and a service check already take — and the push follows the
commit so the configuration the agent receives already carries the new target. The push
is best-effort for every push failure, not only an offline host: an offline agent, a
frame the agent refuses and a push that times out each answer ``False``, so the stored
target stands and the request answers ``201`` with it — a stored target is never
reported as a failed write, and a retry of the request cannot find the write
half-applied. A refusal or a timeout is logged as a warning naming the host and the
error code and never the frame's payload or a token (plan 0.14.1); an offline agent is
answered ``False`` without a warning and applies the configuration on reconnect or its
next sync (plan 0.4.2).

The progress socket
-------------------
``WS /api/v1/deployments/{id}/stream`` authenticates with the single-use ``stream``
ticket of plan 0.4.5 and re-checks the ``operator`` role plan 0.7.3 gives the socket at
the handshake, so a ticket a viewer was allowed to mint is refused ``4403`` before the
socket is accepted. The ticket is deliberately **not** bound to the deployment id:
``app.schemas.auth.TicketRequest`` allows no parameters for the ``stream`` resource, so
no valid ticket can carry a deployment digest and a params-bound consume would refuse
every real ticket. The id is bounded to the signed 64-bit range ``deployments.id`` holds,
so a value outside it fails FastAPI's path validation before the handler runs and the
socket is closed ``1008`` before the accept — uvicorn answers that handshake ``403``, as it
already does for a non-numeric id. An in-range id is resolved against the database after
the accept instead, and one that names no row closes the accepted socket with ``4404``.

The socket relays ``app.services.deployments.stream`` unchanged: frames in the
``DeploymentStreamFrame`` shapes plan 0.7.3 fixes (``output`` with ``line`` and
``stream``, ``status`` with ``status`` and ``to_sha``), read from a session of the
stream's own rather than from the handshake's, closing ``1000`` after the terminal
``status`` frame. A late subscriber is shown the stored excerpt and then the live frames,
a run the control plane inherited as ``running`` is closed as ``failed`` with its
terminal frame, and the subscriber's queue is bounded — all of that lives in the service
and the router buffers nothing of its own. No heartbeat frame is invented here: uvicorn
sends the protocol-level ping every 20 s and the ``output``/``status`` union is the whole
contract of the socket. A client that goes away raises ``WebSocketDisconnect``, which
ends the handler quietly.

The rollback body and its idempotency key
-----------------------------------------
Plan 0.7.3 publishes ``POST /api/v1/deployments/{id}/rollback`` with no body at all, and
a client may also send ``{}`` or an explicit ``request_id``: all three reach the same
handler, and a supplied key is used verbatim. A call without one would otherwise have no
idempotency protection, so the handler presents the key the service derives for the
deployment being reversed — :func:`app.services.deployments.rollback_request_id`,
``rollback:<id>`` — which is what makes two clicks on one deployment a single rollback
(plan 0.4.2).

Filter inputs
-------------
A blank or whitespace-only query value is read as an absent filter, the convention
``app.api.routes_services`` sets, because ``?host_id=`` is what a form or an HTTP client
emits for a field left unset. A window bound is a timestamp: a trailing ``Z`` or a numeric
offset is honoured and a naive value is read as UTC rather than as the server's local
time, the rule :func:`app.influx.queries.parse_window` applies to the same two parameter
names. ``to`` is an instant only, because a relative end would anchor the window where no
operator could predict it. ``from`` is an instant or one of the plan's relative look-backs
(``-30m``, ``-1h``, ``-24h``, ``-7d``), resolved through
``app.influx.queries.parse_window`` so that function's grammar, unit table and 730-day
ceiling stay the only statement of them; neither bound supplied leaves that end open,
because this route applies no default window width. A value that is neither an instant nor
a look-back is ``422 invalid_range`` naming the parameter and never echoing the rejected
text, and a window that ends before it starts is refused the same way. ``status`` is held
to the three lifecycle values before the service is called, so a typo answers ``422``
rather than an empty page that reads like "no deployments". No ``limit`` is passed: the
service's own default page bound (100 rows) applies, because plan 0.7.3 publishes no
``limit`` for this read, and that bound is a refusal rather than a clamp — a page size
outside 1-500 is ``validation_error`` at the service, the rule ``GET /api/v1/logs``
applies at its declared ``limit`` query parameter.

Errors
------
Every failure a handler raises is an :class:`app.schemas.common.AppError` and none is a
:class:`fastapi.HTTPException`: ``invalid_host_id`` at ``422`` for a host id that is not
a 26-character uppercase ULID, ``not_found`` at ``404`` for a host, a target or a
deployment id that names no row, ``validation_error`` at ``422`` for a ``status`` filter
outside the vocabulary, ``invalid_range`` at ``422`` for an unparseable or inverted
window, and whatever ``app.services.deployments`` raises — ``conflict`` at ``409`` for a
rollback with no previous revision, ``agent_offline`` at ``503`` for a host whose agent
has no control channel — passes through unchanged. FastAPI's own path validation is the
one refusal no handler sees: a deployment id outside the signed 64-bit range the column
holds answers ``422 validation_error`` over HTTP, and closes the progress socket ``1008``
before the accept. ``POST /api/v1/deployments`` and
``POST /api/v1/deployments/{id}/rollback`` carry the plan's 30-host-actions-per-minute
limit per user and answer ``429`` before any row is read. Roles are enforced only by the
dependencies of ``app.api.deps``; no handler inspects a role.

No user rules govern this file (plan 0.12 records that none were provided).
"""

from __future__ import annotations

import logging
from collections.abc import AsyncGenerator
from contextlib import aclosing
from datetime import UTC, datetime
from typing import Annotated, Any, Final, cast

from fastapi import APIRouter, Depends, Path, Query, WebSocket
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.websockets import WebSocketDisconnect

from app.api.deps import (
    HOST_ACTION_LIMIT,
    AdminDep,
    OperatorDep,
    SessionDep,
    ViewerDep,
    rate_limit,
    ticket_dependency,
)
from app.api.routes_hosts import push_config_sync
from app.db.models import Deployment, DeploymentStatus, DeploymentTarget, Host
from app.db.session import session_scope
from app.influx.queries import parse_window
from app.schemas.common import AppError, ErrorCode, ErrorEnvelope, validated_host_id
from app.schemas.deployments import (
    DeploymentAccepted,
    DeploymentCreate,
    DeploymentRead,
    DeploymentStreamFrame,
    DeploymentTargetCreate,
    DeploymentTargetRead,
    DeploymentTargetResponse,
    RollbackRequest,
    RollbackResponse,
)
from app.security.tickets import Ticket, TicketResource
from app.services import config_sync, deployments

__all__ = ["router"]

logger = logging.getLogger(__name__)

router = APIRouter(tags=["deployments"])

# The three lifecycle values of a deployment, read from the enum the ``deployments.status``
# CHECK constraint mirrors, so a status filter nothing can match is refused before the query.
_ALLOWED_STATUSES: Final[frozenset[str]] = frozenset(member.value for member in DeploymentStatus)

# The largest id ``deployments.id`` can hold: the column is a signed 64-bit bigint, and a
# larger number cannot be bound for a comparison without a driver error.
_MAX_DEPLOYMENT_ID: Final[int] = (1 << 63) - 1

# Browser socket close codes. ``1000`` is the normal close after the terminal status frame,
# ``1011`` an unexpected failure the client cannot act on, and ``4404`` an accepted socket
# whose deployment id names no row — outside the WebSocket range, like the ``4401``/``4403``
# refusals ``app.api.deps`` sends, because the ticket was valid and only the resource is gone.
_CLOSE_NORMAL: Final[int] = 1000
_CLOSE_UNEXPECTED: Final[int] = 1011
_CLOSE_DEPLOYMENT_NOT_FOUND: Final[int] = 4404

# Rule statements. None of them interpolates a caller's value: a rejected filter is request
# text, and the API never echoes one (plan 0.14.1, the allowlist rule).
_HOST_NOT_FOUND: Final[str] = "host not found"
_TARGET_NOT_FOUND: Final[str] = "deployment target not found"
_DEPLOYMENT_NOT_FOUND: Final[str] = "deployment not found"
_STATUS_FILTER_RULE: Final[str] = (
    f"status filter must be one of: {', '.join(sorted(_ALLOWED_STATUSES))}"
)
_RANGE_RULE: Final[str] = "the requested window ends before it starts"

# What each documented failure status means, for the OpenAPI operation object.
_ERROR_DESCRIPTIONS: Final[dict[int, str]] = {
    404: "The id names no row: the host, the deployment target or the deployment does not exist.",
    409: "The deployment has no recorded previous revision to roll back to.",
    422: (
        "A path parameter, a query parameter or the request body failed validation. The "
        "uniform error envelope carries the detail in `details`."
    ),
    429: (
        f"The limit of {HOST_ACTION_LIMIT[0]} host actions per "
        f"{int(HOST_ACTION_LIMIT[1].total_seconds())} seconds per user is exhausted. "
        "`Retry-After` carries the number of seconds to wait."
    ),
    503: "The host's agent has no control channel, so nothing can run on it.",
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
                    "description": "Seconds to wait before the next deployment request.",
                    "schema": {"type": "integer"},
                }
            }
        responses[code] = entry
    return responses


# ------------------------------------------------------------------------------- helpers


def _filter_value(raw: str | None) -> str | None:
    """Return ``raw`` as a filter value, or ``None`` when the parameter carries nothing.

    An empty or whitespace-only value is read as an absent filter rather than as a value
    to match: ``?host_id=`` is what an HTML form and several HTTP clients emit for a field
    left unset, and answering it with an empty page would tell an operator that nothing
    was ever deployed when the query simply named nothing.
    """
    if raw is None:
        return None
    value = raw.strip()
    return value or None


def _validated_status_filter(raw: str | None) -> str | None:
    """Return the ``status`` filter when it is a lifecycle value, else refuse it ``422``.

    The service checks the same vocabulary for callers that reach it directly; checking it
    here as well keeps a query-parameter typo a ``422 validation_error`` of the API contract
    instead of the service's ``400``, matching the status filter of ``GET /api/v1/hosts``.
    """
    value = _filter_value(raw)
    if value is None:
        return None
    if value not in _ALLOWED_STATUSES:
        raise AppError(
            code=ErrorCode.validation_error,
            message=_STATUS_FILTER_RULE,
            status_code=422,
        )
    return value


def _parse_moment(raw: str | None, parameter: str) -> datetime | None:
    """Parse one ``from``/``to`` filter as an aware UTC instant, or ``None`` when absent.

    The accepted spelling is the ISO-8601 one the API itself emits: a trailing ``Z`` or a
    numeric offset is honoured and a naive value is read as UTC rather than as the server's
    local time, the rule :func:`app.influx.queries.parse_window` applies to the same two
    parameter names. A blank value is read as an absent bound. Anything else is
    ``invalid_range`` at ``422`` naming the parameter; the rejected text is never echoed,
    because it is attacker-supplied and its only other destination would be a log line.
    """
    text = None if raw is None else raw.strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as error:
        raise AppError(
            code=ErrorCode.invalid_range,
            message=f"the {parameter} parameter is not an ISO-8601 timestamp",
            status_code=422,
            details={"parameter": parameter},
        ) from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _parse_lower_bound(raw: str | None) -> datetime | None:
    """Parse the ``from`` filter: an ISO-8601 instant or one of the plan's relative forms.

    "What was deployed in the last hour" is the question a deployment history is read to
    answer, so ``from`` takes the relative look-backs the rest of the API takes (``-30m``,
    ``-1h``, ``-24h``, ``-7d``) as well as an instant. :func:`app.influx.queries.parse_window`
    owns that vocabulary — its grammar, its unit table and its 730-day ceiling — for every
    other ``from`` parameter, so a look-back is resolved through that function instead of a
    second copy of the table here, and the two cannot drift apart.

    The ISO attempt runs first so that an instant keeps its own reading, and a value that is
    neither an instant nor a look-back is refused with the ``invalid_range`` the ISO attempt
    raised — or, when the look-back itself is out of range, with ``parse_window``'s refusal,
    which names the ceiling. A blank value is an absent bound, leaving that end of the window
    open; this route applies no default window width, unlike the chart reads. ``to`` stays an
    instant: a relative end would anchor the window where no operator could predict it.
    """
    text = _filter_value(raw)
    if text is None:
        return None
    try:
        return _parse_moment(text, "from")
    except AppError:
        # ``parse_window`` resolves the look-back against its reference instant and also owns
        # the ceiling; the pair it answers is not this route's window, which leaves the end
        # the caller did not name open, so only its start is taken.
        reference = datetime.now(UTC)
        start, _stop = parse_window(text, reference.isoformat(), now=reference)
        return start


def _host_not_found(host_id: str) -> AppError:
    """The refusal for a host id that names no host."""
    return AppError(
        code=ErrorCode.not_found,
        message=_HOST_NOT_FOUND,
        status_code=404,
        details={"host_id": host_id},
    )


def _target_not_found(target_id: int) -> AppError:
    """The refusal for a target id that names no deployment target."""
    return AppError(
        code=ErrorCode.not_found,
        message=_TARGET_NOT_FOUND,
        status_code=404,
        details={"target_id": target_id},
    )


def _deployment_not_found(deployment_id: int) -> AppError:
    """The refusal for a deployment id that names no deployment row."""
    return AppError(
        code=ErrorCode.not_found,
        message=_DEPLOYMENT_NOT_FOUND,
        status_code=404,
        details={"deployment_id": deployment_id},
    )


async def _get_host(session: AsyncSession, host_id: str, *, for_update: bool = False) -> Host:
    """Return the host row ``host_id`` names, or refuse with ``404 not_found``.

    ``host_id`` passes :func:`app.schemas.common.validated_host_id` first, so a value that
    is not a 26-character uppercase ULID answers ``422 invalid_host_id`` with a fixed
    message rather than reaching a column comparison; a well-formed id naming no row stays
    ``404 not_found``.

    ``for_update`` claims the row for the rest of the transaction, the claim
    ``app.api.routes_hosts.delete_host`` and the host-subresource writers there make.
    ``create_deployment_target`` takes it because the ``deployment_targets`` row it inserts
    carries an ``ON DELETE CASCADE`` foreign key to ``hosts.id``, ``create_deployment``
    takes it because ``app.services.deployments.start_deploy`` inserts the ``deployments``
    row and the ``host_actions`` audit row for the run — as do the refusal paths that record
    a denied attempt — and ``rollback_deployment`` takes it because
    ``app.services.deployments.rollback`` inserts the rollback ``deployments`` row and its
    ``host_actions`` audit row for the host of the deployment it reverses — both children of
    the same host row by the cascade and committed inside the claim this read takes: a
    request that claims the same row while the handler is still working waits here, and once
    the delete commits a row it removed leaves nothing to lock — the same ``404 not_found``
    a request that came too late answers, where an insert meeting a host row the cascade has
    removed would raise an integrity error and answer ``500 internal_error`` (plan 0.7.3,
    0.14.1). Every read-only caller reads the row without a lock, so a delete never blocks
    a read past the statement itself.
    """
    host_id = validated_host_id(host_id)
    statement = select(Host).where(Host.id == host_id)
    if for_update:
        statement = statement.with_for_update(of=Host)
    host = (await session.execute(statement)).scalar_one_or_none()
    if host is None:
        raise _host_not_found(host_id)
    return host


async def _close_quietly(websocket: WebSocket, code: int) -> None:
    """Close an accepted socket with ``code``, tolerating a peer that is already gone.

    A browser that disappeared raises ``WebSocketDisconnect`` from the close itself, and
    that is not a failure worth a traceback: the socket is gone either way.
    """
    try:
        await websocket.close(code=code)
    except WebSocketDisconnect:
        return


# ------------------------------------------------------------- deployment target routes


@router.get(
    "/hosts/{id}/deployment-targets",
    response_model=list[DeploymentTargetRead],
    summary="List one host's deployment targets",
    responses=_error_responses(404),
)
async def list_deployment_targets(
    id: str,
    session: SessionDep,
    _viewer: ViewerDep,
) -> list[DeploymentTargetRead]:
    """Return the deployment targets an administrator configured for one host.

    Ordered by id, so the list does not move between reads and the table the Deployments
    tab renders keeps its order across refreshes. A host with no target answers ``200``
    with an empty list — an operator who has not configured a target yet sees that,
    not a failure — while an id that names no host is ``404 not_found``: asking about a
    host that does not exist should not read like a host with no targets.

    Each row's ``rejection_reason`` is the agent's refusal text from the host's last
    ``config.sync`` push when that push refused the target — its ``repo_path`` or
    ``compose_file`` lies outside the deployable paths the host's local ``agent.yaml``
    grants — and ``None`` when it did not (plan 0.4.3). It is filled here from the
    process-local record ``app.services.config_sync`` holds, keyed by the target id as
    decimal text.
    """
    host = await _get_host(session, id)
    rows = (
        await session.execute(
            select(DeploymentTarget)
            .where(DeploymentTarget.host_id == host.id)
            .order_by(DeploymentTarget.id)
        )
    ).scalars()
    refusals = config_sync.rejections_for(host.id, config_sync.LIST_DEPLOYMENT_TARGETS)
    return [
        DeploymentTargetRead.model_validate(row).model_copy(
            update={"rejection_reason": refusals.get(str(row.id))}
        )
        for row in rows
    ]


@router.post(
    "/hosts/{id}/deployment-targets",
    response_model=DeploymentTargetResponse,
    status_code=201,
    summary="Add a deployment target to a host",
    responses=_error_responses(404, 422),
)
async def create_deployment_target(
    id: str,
    body: DeploymentTargetCreate,
    session: SessionDep,
    _actor: AdminDep,
) -> DeploymentTargetResponse:
    """Store one deployment target for a host and push it to the host's agent.

    ``DeploymentTargetCreate`` has already validated the checkout path, the unit name and
    the compose-file rule through ``app.security.allowlist``, so the row holds normalised
    configuration and never raw request text. Whether the directory exists on the host is
    the agent's check, because the control plane cannot see a managed host's filesystem
    (plan 0.4.3).

    The row is committed before the push, and the push through
    ``app.api.routes_hosts.push_config_sync`` is best-effort for every push failure: an
    offline agent, a refusal and a timeout each answer ``False`` and leave the committed
    target standing, so a stored target is never reported as a failed write and a retry
    of the request cannot find the write half-applied. A refusal or a timeout is logged
    as a warning naming the host and the error code, never the frame's payload or a
    token (plan 0.14.1); an offline agent is answered ``False`` without a warning and
    applies the configuration when it next connects (plan 0.4.2). The created target is
    answered under ``target``, the wrapper plan 0.7.3 publishes for this create and the
    API's other single-object write responses use, at ``201``, with the agent's refusal
    text on ``rejection_reason`` when the push that followed the write refused the
    target: the agent deploys only checkouts inside the paths the host's local
    ``agent.yaml`` grants (plan 0.4.3), so a stored target the host refused says so
    instead of reading like one it has not received yet.

    The host row is claimed ``FOR UPDATE`` before the target is inserted, the claim
    ``app.api.routes_hosts.delete_host`` makes, so a target write that overlaps a delete of
    the same host runs either before it or after it: a delete that commits first leaves this
    handler's locked read with no row, which answers ``404 not_found`` rather than the ``500
    internal_error`` an insert meeting a host row the ``ON DELETE CASCADE`` foreign key has
    removed would raise (plan 0.7.3, 0.14.1).
    """
    host = await _get_host(session, id, for_update=True)
    target = DeploymentTarget(
        host_id=host.id,
        repo_path=body.repo_path,
        remote=body.remote,
        branch=body.branch,
        service_kind=body.service_kind,
        service_name=body.service_name,
        compose_file=body.compose_file,
    )
    session.add(target)
    await session.commit()
    await push_config_sync(session, host)
    refusals = config_sync.rejections_for(host.id, config_sync.LIST_DEPLOYMENT_TARGETS)
    return DeploymentTargetResponse(
        target=DeploymentTargetRead.model_validate(target).model_copy(
            update={"rejection_reason": refusals.get(str(target.id))}
        )
    )


# ------------------------------------------------------------------ deployment routes


@router.get(
    "/deployments",
    response_model=list[DeploymentRead],
    summary="List deployment history",
    responses=_error_responses(422),
)
async def list_deployments(
    session: SessionDep,
    _viewer: ViewerDep,
    host_id: Annotated[
        str | None,
        Query(description="Restrict the history to one host (a host ULID)."),
    ] = None,
    status: Annotated[
        str | None,
        Query(description="Restrict the history to one lifecycle status."),
    ] = None,
    from_: Annotated[
        str | None,
        Query(
            alias="from",
            description=(
                "Oldest start of the window, as an ISO-8601 timestamp or a relative look-back "
                "such as -1h or -24h."
            ),
        ),
    ] = None,
    to: Annotated[
        str | None,
        Query(description="Newest start of the window, as an ISO-8601 timestamp."),
    ] = None,
) -> list[DeploymentRead]:
    """Return deployment history newest first, filtered by host, status and start window.

    The page itself is ``app.services.deployments.list_deployments``: ordering
    (``started_at DESC, id DESC``), the row bound and the inclusive window on
    ``started_at`` are that function's, and this handler passes no ``limit`` — the contract
    publishes none — so its 100-row default applies. That bound is a refusal rather than a
    clamp: the service answers a page size outside 1-500 with ``validation_error``. A blank
    filter value is read as absent, ``from`` as an ISO-8601 instant or a relative look-back
    such as ``-1h``, ``to`` as an ISO-8601 instant, and a window that ends before it starts
    or a status outside the lifecycle vocabulary is refused ``422`` rather than answered
    with an empty page.
    """
    lower = _parse_lower_bound(from_)
    upper = _parse_moment(to, "to")
    if lower is not None and upper is not None and lower > upper:
        # The same refusal ``app.influx.queries.parse_window`` gives an inverted window: one
        # spelling and one message for the rule wherever a client meets it.
        raise AppError(
            code=ErrorCode.invalid_range,
            message=_RANGE_RULE,
            status_code=422,
        )
    return await deployments.list_deployments(
        session,
        host_id=_filter_value(host_id),
        status=_validated_status_filter(status),
        start=lower,
        stop=upper,
    )


@router.post(
    "/deployments",
    response_model=DeploymentAccepted,
    status_code=202,
    summary="Start a deployment of one host's target",
    responses=_error_responses(404, 422, 429, 503),
)
async def create_deployment(
    body: DeploymentCreate,
    session: SessionDep,
    user: OperatorDep,
    _rate_limit: None = Depends(rate_limit(*HOST_ACTION_LIMIT, key="user")),
) -> DeploymentAccepted:
    """Start a deployment of a configured target and answer ``202`` with its id.

    The host named by ``body.host_id`` and the target named by ``body.target_id`` are
    resolved here, each ``404 not_found`` when it names no row; a target that belongs to
    another host is refused by ``app.services.deployments.start_deploy`` itself, which
    records that refusal in the audit trail before raising ``404``. Everything else — the
    idempotency lookup, the allowlist check on ``ref``, the typed frame on the control
    channel, the deployment row and the ``agent_offline`` refusal for a host with no
    channel — is the service's (plan 0.7.1).

    The host row is claimed ``FOR UPDATE`` before the target is resolved and stays claimed
    until ``app.services.deployments.start_deploy`` commits the ``deployments`` row and the
    ``host_actions`` audit row it writes, the claim ``app.api.routes_hosts.delete_host``
    makes: a host deleted underneath this request leaves the locked read with no row, which
    answers the uniform ``404 not_found`` envelope rather than the ``500 internal_error`` an
    insert meeting a host row the ``ON DELETE CASCADE`` foreign key has removed would raise
    (plan 0.7.3, 0.14.1).

    The rate limit is the dependency and not a check in this body: thirty host actions a
    minute per user (plan 0.7.3), refused ``429`` with ``Retry-After`` before any row is
    read.
    """
    host = await _get_host(session, body.host_id, for_update=True)
    target = await session.get(DeploymentTarget, body.target_id)
    if target is None:
        raise _target_not_found(body.target_id)
    return await deployments.start_deploy(
        session,
        host,
        target,
        ref=body.ref,
        actor=user,
        request_id=body.request_id,
    )


@router.post(
    "/deployments/{id}/rollback",
    response_model=RollbackResponse,
    status_code=202,
    summary="Roll one deployment back to the commit it replaced",
    responses=_error_responses(404, 409, 422, 429, 503),
)
async def rollback_deployment(
    id: Annotated[int, Path(ge=1, le=_MAX_DEPLOYMENT_ID)],
    session: SessionDep,
    user: OperatorDep,
    body: RollbackRequest | None = None,
    _rate_limit: None = Depends(rate_limit(*HOST_ACTION_LIMIT, key="user")),
) -> RollbackResponse:
    """Roll one deployment back and answer ``202`` with the new rollback row's id.

    Plan 0.7.3 publishes the endpoint with no body, so the body is optional here: a client
    may omit it, send ``{}`` or send an explicit ``request_id``. A supplied key is passed
    to ``app.services.deployments.rollback`` verbatim; when it is absent the handler
    presents the key the service derives for the deployment being reversed
    (:func:`app.services.deployments.rollback_request_id`, ``rollback:<id>``), so two
    bodyless clicks on one deployment produce one rollback (plan 0.4.2).

    The rollback is a new ``deployments`` row with ``kind='rollback'``; the deployment it
    reverses is never rewritten, and the id answered is the new row's (plan 0.7.2). A
    deployment that has no recorded previous revision is the service's ``409 conflict``,
    and an offline agent its ``503 agent_offline``. The path id is bounded to the signed
    64-bit range ``deployments.id`` holds, so a larger number is refused ``422`` by
    FastAPI before this handler runs, while an in-range id that names no row is the
    ``404 not_found`` above.

    The deployment row is read unlocked, only to find its host, and the host row is then
    claimed ``FOR UPDATE`` for the rest of the transaction — the claim
    ``app.api.routes_hosts.delete_host`` makes — until ``app.services.deployments.rollback``
    commits the rollback ``deployments`` row and its ``host_actions`` audit row. A rollback
    of one of a host's deployments and a delete of that host therefore run one after the
    other: the delete either commits first, leaving the claim nothing to lock and this
    request answering the uniform ``404 not_found`` envelope, or the rollback commits first
    and the delete removes the host and its cascade; without the claim the rollback row and
    its audit row would meet a host row the cascade had removed and answer ``500
    internal_error`` (plan 0.7.3, 0.14.1). The deployment row itself takes no lock: the
    delete claims the host first and then deletes its deployments, so locking the deployment
    here would invert that order.

    The rate limit is the dependency and not a check in this body: thirty host actions a
    minute per user (plan 0.7.3), refused ``429`` with ``Retry-After`` before any row is
    read.
    """
    deployment = await session.get(Deployment, id)
    if deployment is None:
        raise _deployment_not_found(id)
    await _get_host(session, deployment.host_id, for_update=True)
    supplied = None if body is None else body.request_id
    key = deployments.rollback_request_id(id) if supplied is None else supplied
    return await deployments.rollback(
        session,
        deployment,
        actor=user,
        request_id=key,
    )


# ------------------------------------------------------------- deployment progress socket


@router.websocket("/deployments/{id}/stream")
async def stream_deployment(
    websocket: WebSocket,
    id: Annotated[int, Path(ge=1, le=_MAX_DEPLOYMENT_ID)],
    _ticket: Annotated[
        Ticket,
        Depends(ticket_dependency(TicketResource.stream, required_role="operator")),
    ],
) -> None:
    """Relay one deployment's output and status frames over the progress socket.

    The ticket dependency runs before the handshake is accepted and refuses a missing,
    spent or expired ticket with ``4401`` and a ticket of another user, surface or role
    with ``4403``; the role re-checked there is the ``operator`` plan 0.7.3 gives this
    socket, so a ``stream`` ticket a viewer was allowed to mint is refused here.

    No ``params_builder`` is passed to :func:`app.api.deps.ticket_dependency`, deliberately:
    ``app.schemas.auth.TicketRequest`` allows no parameters for the ``stream`` resource and
    ``POST /api/v1/stream/tickets`` refuses them, so no valid ticket can carry a
    deployment digest and a params-bound consume would refuse every real ticket. The path
    id is bounded to the signed 64-bit range ``deployments.id`` holds, so a value outside
    it — like a non-numeric one — fails FastAPI's path validation and closes the socket
    ``1008`` before the accept, never reaching this handler. An in-range id is resolved
    after the accept instead, and one that names no deployment closes the accepted socket
    with ``4404``.

    Frames come from ``app.services.deployments.stream`` over the session opened around
    this relay, and that session carries only the deployment lookup and the service's
    single row read: the service closes it as soon as the read completes, and the ticket
    dependency releases its own handshake lookup session as soon as that lookup returns,
    so the connected socket pins no pooled connection while it waits on a live run — a
    dashboard socket lives until it is closed (plan 0.4.5). The service replays a stored
    excerpt to a late subscriber, closes a ``running`` deployment nothing is driving as
    ``failed`` with its terminal frame, and bounds this reader's queue; the router adds no
    buffering. The socket stops after the terminal ``status`` frame and closes ``1000``.
    There is no application-level heartbeat: uvicorn sends the protocol-level ping every
    20 s, and the published frame union is ``output`` and ``status`` only. A client that
    disconnects raises ``WebSocketDisconnect``, which ends the handler quietly.
    """
    await websocket.accept()
    close_code = _CLOSE_NORMAL
    try:
        async with session_scope() as session:
            if await session.get(Deployment, id) is None:
                close_code = _CLOSE_DEPLOYMENT_NOT_FOUND
            else:
                # ``stream`` is an async generator function whose declared return type is
                # the iterator interface; the cast names the ``aclose`` the ``aclosing``
                # block calls, so a client that disconnects while the run is still going
                # unsubscribes its queue at once instead of at garbage collection.
                frames = cast(
                    AsyncGenerator[DeploymentStreamFrame, None],
                    deployments.stream(session, id),
                )
                async with aclosing(frames) as relay:
                    async for frame in relay:
                        await websocket.send_json(frame.model_dump(mode="json", exclude_none=True))
    except WebSocketDisconnect:
        return
    except AppError as error:
        close_code = (
            _CLOSE_DEPLOYMENT_NOT_FOUND if error.code is ErrorCode.not_found else _CLOSE_UNEXPECTED
        )
        if close_code == _CLOSE_UNEXPECTED:
            # The id and the code ride as structured fields beside the readable message, so
            # a collector filters on them without parsing prose (plan 0.14.1).
            logger.warning(
                "deployment stream %s could not continue: %s",
                id,
                error.code.value,
                extra={"deployment_id": id, "error_code": str(error.code)},
            )
    await _close_quietly(websocket, close_code)
