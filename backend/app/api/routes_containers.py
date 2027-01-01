"""Container inventory, lifecycle actions, image pulls and the container-log socket.

``app.main`` mounts this router under ``/api/v1``, so the four routes are the ones plan
0.7.3 publishes for Docker container management (feature 3):

* ``GET /api/v1/hosts/{id}/containers`` (viewer+) lists one host's containers, running
  and stopped, from the inventory that host's agent answers with;
* ``POST /api/v1/hosts/{id}/containers/{cid}/actions`` (operator+) starts, stops or
  restarts one container and answers the container as the host now reports it plus the
  audit row's id;
* ``POST /api/v1/hosts/{id}/images/pull`` (operator+) pulls an image and answers a
  newline-delimited JSON stream of progress frames;
* ``WS /api/v1/hosts/{id}/containers/{cid}/logs`` (operator+) streams one container's
  log output over a ticket-authenticated browser socket.

Why the handlers are thin
-------------------------
Every rule about a container operation lives in ``app.services.actions``: it validates
the container id against the allowlist and confirms it against *that* host's listing, it
opens and completes the ``host_actions`` row, it holds the three verified verbs and it
turns an agent frame into the answer a client sees. Nothing here builds a frame, starts
a process or reaches a host: the control plane has no host credential and opens no
connection to a managed host (plan 0.4.3), so what this router does is resolve the host
row, release the lookup's read-only transaction before the agent is asked (``_get_host``),
delegate, commit the handler's own writes and shape the response.

Two consequences of that delegation are easy to get wrong and are pinned below:

* **The service flushes its audit row; the request commits it.** ``app.services.audit``
  never commits and ``app.db.session.get_session`` rolls back on the way out, so a
  successful ``container_action`` or ``pull_image`` is committed here before the
  response is sent — the row has to be durable before the pull's own completion update
  or a client's next read looks for it.
* **An operator action is pushed, not only polled.** Plan 0.4.5 gives the container
  surface a 15-second poll *and* an immediate push on an action result, so a successful
  lifecycle action publishes the ``action.result`` envelope on the host's topic
  (``host:<host_id>``) after the commit, which is what makes the dashboard refetch
  against committed state.

The image pull
--------------
Plan 0.7.3 answers ``POST /api/v1/hosts/{id}/images/pull`` with a stream of progress
frames, and this router writes them as newline-delimited JSON (``application/x-ndjson``)
— the shape ``frontend/src/api/client.ts`` reads with ``streamNdjson`` and
``docs/api.md`` publishes. Each line is one :class:`~app.schemas.containers.ImagePullFrame`:
``progress`` frames while the daemon pulls, then exactly one terminal ``done`` (carrying
the resolved digest) or ``error`` frame, because ``ImagePullSession`` hands out no frame
after the terminal one. A failure the host answers before a frame exists — an offline
agent, an invalid reference, a full rate limit — is an ordinary HTTP error with the
uniform envelope, so the browser can tell "the pull could not start" from "the pull
failed after it started".

The pull's audit row is opened, committed and then completed by the response's
background task rather than by the generator: Starlette runs a background task after
the body has been sent *or* the browser has gone away, outside the task group it
cancels on disconnect, so a pull the browser abandoned mid-flight is still closed and
its row still completed with its duration.

The container-log socket
------------------------
``WS /api/v1/hosts/{id}/containers/{cid}/logs`` authenticates with the single-use
``containers`` ticket of plan 0.4.5 (minted by ``POST /api/v1/stream/tickets`` with
``params`` ``{host_id, container_id}``) and re-checks the ``operator`` role plan 0.7.3
gives the socket at the handshake, so a ticket minted for the dashboard stream or for a
caller since demoted is refused ``4403`` before the route runs.

The ticket's parameter digest is computed over the **path** — the host id and the
container id this route actually opens — rather than over caller-supplied query
parameters. A digest over query values would bind the ticket to a pair that need not
match the resource the socket addresses, while the path is the resource itself; the
values are validated through :class:`app.schemas.auth.TicketRequest`, the model the
minting route parses, so the two ends spell one ticket's parameters the same way.

The socket then relays the ``docker.logs`` stream the agent opened for it
(``app.services.actions.open_container_logs``) as :class:`ContainerLogFrame` frames:
``{"type": "log", "line": ...}`` for each line the daemon emitted, one
``{"type": "log", "dropped": N}`` notice whenever the host's bounded queue discarded
lines, and one ``{"type": "end", "line": null, "reason": ...}`` when the stream ends,
after which the socket closes ``1000`` (plan 0.7.3). A host or agent that goes away
mid-stream closes the socket ``1001``, which the dashboard renders as the host or agent
restarting rather than as a quiet end; a failure the browser cannot act on closes
``1011``.

The browser sends exactly three frames on this socket (plan 0.4.5): ``pause``,
``resume`` and ``close``. A paused stream stops draining the host's handle, so the
bounded queue on :class:`app.agent_hub.registry.StreamHandle` drops the oldest frames
instead of growing this process's memory; the excess is coalesced into a
``{"type": "log", "dropped": N}`` notice the browser renders as "N lines dropped"
rather than queued (plan 0.4.5). Anything else the browser sends is ignored rather than
refused, so a malformed frame leaves the stream as it was. No application heartbeat is
invented: uvicorn sends the protocol-level WebSocket ping every 20 s, which is the
heartbeat plan 0.7.3 gives this surface.

The audit row and the connection
--------------------------------
The socket looks the host up, opens the log stream and commits that work in a session of
its own — a short one, closed before the relay starts — so the connected socket pins
nothing beyond the ticket dependency's own session. The row is completed by
``ContainerLogSession.aclose`` with the reason the stream ended, in a transaction of its
own, which is what makes one ``host_actions`` row carry the container, the tail and the
duration the operator watched (plan 0.4.3).

Errors
------
Every HTTP failure is an :class:`app.schemas.common.AppError` and none is a
:class:`fastapi.HTTPException`: ``invalid_host_id`` at ``422`` for a host id that is not
a 26-character uppercase ULID, ``not_found`` at ``404`` for a host id that names no
row, ``validation_error`` at ``422`` for a body that fails its model and at ``400`` for
a container id outside Docker's alphabet or an image reference outside the grammar
plan 0.4.3 fixes (both refused and audited ``denied``), ``not_found`` at ``404`` for an
id that is not on *that* host, ``rate_limited`` at ``429`` once the plan's 30 host
actions a minute are spent, and ``agent_offline`` (``503``),
``runtime_unavailable`` (``503``) and ``agent_error`` (``502``) straight from the
service. Roles are enforced only by the dependencies of ``app.api.deps``; no handler
inspects a role.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Mapping
from contextlib import suppress
from dataclasses import dataclass
from typing import Annotated, Any, Final

from fastapi import APIRouter, Depends, Query, WebSocket
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.background import BackgroundTask
from starlette.websockets import WebSocketDisconnect, WebSocketDisconnected

from app.api.deps import (
    HOST_ACTION_LIMIT,
    OperatorDep,
    SessionDep,
    ViewerDep,
    rate_limit,
    ticket_dependency,
)
from app.db.models import ActionResult, Host, User
from app.db.session import session_scope
from app.schemas.auth import TicketRequest
from app.schemas.auth import TicketResource as RequestTicketResource
from app.schemas.common import AppError, ErrorCode, ErrorEnvelope, validated_host_id
from app.schemas.containers import (
    ContainerActionRequest,
    ContainerActionResponse,
    ContainerLogFrame,
    ContainerRead,
    ImagePullFrame,
    ImagePullRequest,
)
from app.security.tickets import Ticket
from app.security.tickets import TicketResource as SocketTicketResource
from app.services import actions, realtime

__all__ = ["router"]

logger = logging.getLogger(__name__)

router = APIRouter(tags=["containers"])

# The published rate limit's window, in seconds, for the 429 responses documented on the two
# operator write routes. Taken from the limit table so the prose cannot drift from the value.
_RATE_WINDOW_SECONDS: Final[int] = int(HOST_ACTION_LIMIT[1].total_seconds())

# Browser socket close codes for the container-log socket (plan 0.7.3, 0.4.5). ``1000`` is
# the documented close after an ``end`` frame and on a client close, ``1001`` the host or its
# agent going away mid-stream — the dashboard renders it as the host or agent restarting —
# and ``1011`` a failure the client cannot act on.
_CLOSE_NORMAL: Final[int] = 1000
_CLOSE_HOST_RESTART: Final[int] = 1001
_CLOSE_UNEXPECTED: Final[int] = 1011

# The fixed identifiers a container-log stream can end with. Each is the ``reason`` member of
# the ``end`` frame the browser reads and the reason recorded in the stream's audit row. They
# are identifiers rather than messages because neither destination is a place to repeat what a
# daemon or an agent said: the message belongs to the HTTP surfaces, where the uniform error
# envelope already carries it.
_REASON_STREAM_ENDED: Final[str] = "stream_ended"
_REASON_CLOSED_BY_OPERATOR: Final[str] = "closed_by_operator"
_REASON_CLIENT_DISCONNECTED: Final[str] = "client_disconnected"
_REASON_AGENT_OFFLINE: Final[str] = "agent_offline"
_REASON_BACKEND_ERROR: Final[str] = "backend_error"
_REASON_HOST_NOT_FOUND: Final[str] = "host_not_found"
_REASON_CONTAINER_NOT_FOUND: Final[str] = "container_not_found"
_REASON_INVALID_CONTAINER_ID: Final[str] = "invalid_container_id"
_REASON_SERVICE_SHUTDOWN: Final[str] = "service_shutdown"

# The three flow-control frames a browser may send on the container-log socket (plan 0.4.5).
# One spelling per verb: a frame naming anything else is ignored, not interpreted.
_CLIENT_FLOW_COMMANDS: Final[frozenset[str]] = frozenset({"pause", "resume", "close"})

# Rule statements. None of them interpolates a caller's value: a rejected id is request text,
# and the API never echoes one (plan 0.14.1, the allowlist rule).
_HOST_NOT_FOUND: Final[str] = "host not found"

# What each documented failure status means, for the OpenAPI operation object.
_ERROR_DESCRIPTIONS: Final[dict[int, str]] = {
    400: (
        "The container id is not 12 to 64 lower-case hexadecimal characters, or the image "
        "reference is outside the published grammar."
    ),
    404: "The id names no row: the host does not exist, or the container is not on that host.",
    422: (
        "The request body or a query parameter failed validation. The uniform error "
        "envelope carries the detail in `details`."
    ),
    429: (
        f"The limit of {HOST_ACTION_LIMIT[0]} host actions per {_RATE_WINDOW_SECONDS} "
        "seconds per user is exhausted. `Retry-After` carries the number of seconds to wait."
    ),
    502: "The host's agent refused the operation or answered with something unusable.",
    503: "The host's agent has no control channel, or its container runtime is unavailable.",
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
                    "description": "Seconds to wait before the next host action.",
                    "schema": {"type": "integer"},
                }
            }
        responses[code] = entry
    return responses


class _NdjsonResponse(StreamingResponse):
    """An NDJSON body: one JSON frame per line, ``application/x-ndjson``.

    Subclassed rather than constructed directly so the route can name the response class
    and FastAPI documents the 200 response under the media type the body really carries.
    """

    media_type = "application/x-ndjson"


# ------------------------------------------------------------------------------- helpers


def _host_not_found(host_id: str) -> AppError:
    """The refusal for a host id that names no host."""
    return AppError(
        code=ErrorCode.not_found,
        message=_HOST_NOT_FOUND,
        status_code=404,
        details={"host_id": host_id},
    )


async def _get_host(session: AsyncSession, host_id: str) -> Host:
    """Return the host row ``host_id`` names, or refuse with ``404 not_found``.

    ``host_id`` passes :func:`app.schemas.common.validated_host_id` first: a value that is
    not a 26-character uppercase ULID answers ``422 invalid_host_id`` with a fixed message
    rather than reaching a column comparison, while a well-formed id naming no row is the
    ``404 not_found`` below.

    The lookup's read-only transaction is committed before the handler reaches the host's
    agent. The pool is ten connections plus twenty overflow slots with a ten-second checkout
    timeout (``app.db.session``), while the work that follows waits on the agent: a container
    listing up to ``app.services.actions.LIST_TIMEOUT`` (30 s) and a lifecycle action a
    listing plus its verb at ``app.services.actions.CONTAINER_REQUEST_TIMEOUT`` (60 s). A
    transaction left open here would hold a pooled connection idle-in-transaction across that
    wait, and thirty concurrent slow round-trips would exhaust the pool and fail every other
    request after its checkout wait.

    The sessionmaker commits with ``expire_on_commit=False``, so the returned row keeps its
    loaded attributes and the handler's own writes open the next transaction.
    """
    host_id = validated_host_id(host_id)
    host = await session.get(Host, host_id)
    if host is None:
        raise _host_not_found(host_id)
    await session.commit()
    return host


# ------------------------------------------------------------------------- container routes


@router.get(
    "/hosts/{id}/containers",
    response_model=list[ContainerRead],
    summary="List one host's containers",
    responses=_error_responses(404, 502, 503),
)
async def list_host_containers(
    id: str,
    session: SessionDep,
    _viewer: ViewerDep,
    all_: Annotated[
        bool,
        Query(
            alias="all",
            description=(
                "Include stopped containers (`true`, the default) or list running ones only."
            ),
        ),
    ] = True,
) -> list[ContainerRead]:
    """Return the containers on one host, running and stopped.

    The answer is the host's own, read over its control channel by
    ``app.services.actions.list_containers``: nothing is stored and no snapshot is served,
    because container state is stale by the time a snapshot would render (plan 0.4.4).
    ``?all=false`` asks the host for running containers only; the default includes the
    stopped ones, because the inventory view is where an operator looks for what stopped
    (plan 0.1.2). A host whose container runtime cannot be reached is never an empty
    list: ``runtime_unavailable`` (503), ``agent_offline`` (503) and ``agent_error`` (502)
    propagate unchanged, so the container surface reports the failure while the rest of
    the host keeps working (plan 0.3.3). No audit row is written — a listing is read-only
    and every open container panel polls it (plan 0.4.3).
    """
    host = await _get_host(session, id)
    return await actions.list_containers(session, host, all_containers=all_)


@router.post(
    "/hosts/{id}/containers/{cid}/actions",
    response_model=ContainerActionResponse,
    summary="Start, stop or restart one container",
    responses=_error_responses(400, 404, 422, 429, 502, 503),
)
async def act_on_container(
    id: str,
    cid: str,
    body: ContainerActionRequest,
    session: SessionDep,
    user: OperatorDep,
    _rate_limit: None = Depends(rate_limit(*HOST_ACTION_LIMIT, key="user")),
) -> ContainerActionResponse:
    """Start, stop or restart one container on a host and answer its new state.

    ``ContainerActionRequest`` admits exactly the three verbs plan 0.7.3 publishes, so a
    request naming anything else is a ``422`` before this body runs. The container id is
    then validated and confirmed by ``app.services.actions.container_action``: it passes
    ``app.security.allowlist.validate_container_id`` (12-64 lower-case hex, else ``400``
    audited ``denied``) and must appear in the listing *that host* answered with (else
    ``404`` audited ``denied``), so an operator cannot reach another host's container by
    guessing its id and no frame exists for a malformed one (plan 0.4.3).

    The action's audit row is committed here before the response is sent, and the
    ``action.result`` envelope is published on the host's topic afterwards so the
    dashboard refetches the container list immediately (plan 0.4.5) — after the commit,
    so what it refetches is the state the action produced.
    """
    host = await _get_host(session, id)
    response = await actions.container_action(session, host, cid, body.action, user)
    await session.commit()
    realtime.publish(
        f"host:{host.id}",
        "action.result",
        {
            "host_id": host.id,
            "action": f"container.{body.action}",
            "audit_id": response.audit_id,
            "result": ActionResult.ok.value,
        },
    )
    logger.info(
        "container action answered",
        extra={"host_id": host.id, "action": body.action, "audit_id": response.audit_id},
    )
    return response


@router.post(
    "/hosts/{id}/images/pull",
    response_class=_NdjsonResponse,
    response_model=None,
    summary="Pull one image on a host",
    responses={
        200: {
            "description": (
                "Newline-delimited JSON (`application/x-ndjson`): one `ImagePullFrame` per "
                "line, ending with exactly one terminal `done` or `error` frame."
            ),
            "content": {
                "application/x-ndjson": {"schema": ImagePullFrame.model_json_schema()},
            },
        },
        **_error_responses(400, 404, 422, 429, 502, 503),
    },
)
async def pull_host_image(
    id: str,
    body: ImagePullRequest,
    session: SessionDep,
    user: OperatorDep,
    _rate_limit: None = Depends(rate_limit(*HOST_ACTION_LIMIT, key="user")),
) -> _NdjsonResponse:
    """Pull an image on a host and answer a stream of progress frames.

    ``ImagePullRequest`` carries the reference as the operator typed it and
    ``app.services.actions.pull_image`` holds the only grammar gate, so a reference
    carrying shell text is refused with ``validation_error`` at ``400``, never becomes a
    frame on the host's channel, and is recorded ``denied`` in ``host_actions`` before
    the stream exists — a model-level check would refuse it inside request validation,
    where no audit row can be written. A body naming no reference at all is a ``422``
    from request validation: there is no action to audit. Whether the registry the
    reference names may be pulled is the *host's* ``docker.registry_allowlist`` (agent
    configuration, plan 0.4.2), so the agent refuses one that is not on that list before
    touching the daemon, and that refusal reaches the browser as the stream's terminal
    ``error`` frame carrying the agent's stable code while the pull's audit row is
    completed with result ``error``.

    The audit row ``app.services.actions.pull_image`` opens is committed here before the
    first byte of the body, because the stream's own completion update runs in a
    transaction of its own once the request has committed.

    The 200 response's schema is written inline rather than through a response model
    because FastAPI builds the success content type of a streaming route from its
    response class, and a ``$ref`` beside that generated placeholder would document a
    type no NDJSON line can satisfy; the inline schema is the model's own.
    """
    host = await _get_host(session, id)
    pull = await actions.pull_image(session, host, body.reference, user)
    await session.commit()
    logger.info(
        "image pull stream opened",
        extra={"host_id": host.id, "audit_id": pull.audit_id},
    )
    return _NdjsonResponse(
        _pull_lines(pull),
        background=BackgroundTask(_complete_pull, pull),
    )


async def _pull_lines(pull: actions.ImagePullSession) -> AsyncIterator[bytes]:
    """Yield the pull's frames as newline-delimited JSON lines.

    One :class:`ImagePullFrame` per line, with a member left out when the frame did not
    set it: ``ImagePullFrame`` defaults every member but ``type``, so an omitted member
    and an explicit null read the same to the browser's parser. The loop ends after the
    terminal ``done`` or ``error`` frame, because the session hands out no frame after it.
    """
    async for frame in pull:
        yield (frame.model_dump_json(exclude_none=True) + "\n").encode("utf-8")


async def _complete_pull(pull: actions.ImagePullSession) -> None:
    """Complete the pull's audit row when the response ends, however it ends.

    Attached as the response's background task, which Starlette runs after the body has
    been sent or the browser has gone away. ``ImagePullSession.aclose`` is idempotent, so
    a pull that already produced its terminal frame is left untouched, while one the
    browser abandoned mid-flight is closed and its row completed with its duration.
    """
    await pull.aclose()


# --------------------------------------------------------------- container-log socket


@dataclass(frozen=True, slots=True)
class _SocketOutcome:
    """How a container-log socket ended: its close code, its reason and its ``end`` frame.

    ``end_frame`` is whether an ``end`` frame carrying ``reason`` is sent before the
    close: the documented terminal frame for a stream that ended (plan 0.7.3), and not
    for a browser that closed the socket or a host whose agent went away, where the
    close code alone is what the dashboard renders.
    """

    close_code: int
    reason: str
    end_frame: bool


def _outcome_for_failure(error: AppError) -> _SocketOutcome:
    """Return the socket outcome for an ``AppError`` the stream could not start or continue.

    ``agent_offline`` is the host or its agent going away, which closes ``1001`` so the
    dashboard says the host or agent restarted. Every other failure is terminal and its
    stable error code travels as the ``end`` frame's reason: ``host_not_found`` for a host
    deleted while the stream was opening, ``container_not_found`` for a container that is not
    on the host, ``validation_error`` for an id outside Docker's alphabet, and whatever the
    host itself refused (``runtime_unavailable``, ``agent_error``) so the operator reads why
    the stream will not deliver rather than a generic close.
    """
    if error.code is ErrorCode.agent_offline:
        return _SocketOutcome(_CLOSE_HOST_RESTART, _REASON_AGENT_OFFLINE, end_frame=False)
    if error.code is ErrorCode.not_found:
        if error.message == _HOST_NOT_FOUND:
            return _SocketOutcome(_CLOSE_NORMAL, _REASON_HOST_NOT_FOUND, end_frame=True)
        return _SocketOutcome(_CLOSE_NORMAL, _REASON_CONTAINER_NOT_FOUND, end_frame=True)
    if error.code is ErrorCode.validation_error:
        return _SocketOutcome(_CLOSE_NORMAL, _REASON_INVALID_CONTAINER_ID, end_frame=True)
    return _SocketOutcome(_CLOSE_NORMAL, error.code.value, end_frame=True)


def _container_log_ticket_params(websocket: WebSocket) -> dict[str, str]:
    """Return the ``host_id``/``container_id`` pair this socket addresses.

    The ticket ``POST /api/v1/stream/tickets`` mints for a container log is bound to the
    host and the container whose log is read, and the socket presents that same pair for
    :meth:`app.security.tickets.TicketStore.consume` to accept it. The pair comes from
    the path — ``/hosts/{id}/containers/{cid}/logs`` — rather than from query parameters,
    because the path is what this route actually opens: a digest over caller-supplied
    query values would let a ticket minted for one container be presented on another
    container's path.

    Validating through :class:`app.schemas.auth.TicketRequest` is what makes the spelling
    match the mint's, the canonicalisation :func:`app.api.deps.container_log_params`
    applies to the query-string form. A malformed id raises ``ValueError``, which
    :func:`app.api.deps.ticket_dependency` turns into a ``4403`` refusal before the ticket
    is consumed.
    """
    raw = {
        "host_id": str(websocket.path_params.get("id", "")),
        "container_id": str(websocket.path_params.get("cid", "")),
    }
    request = TicketRequest(resource=RequestTicketResource.containers, params=raw)
    return dict(request.params)


def _payload_line(payload: Mapping[str, Any]) -> str | None:
    """Return the log line a ``docker.logs`` stream frame carries, or ``None``.

    The agent sends one line per ``stream.data`` frame under ``line``; an empty string is
    a real (blank) line and is relayed. A frame carrying no string under that key is not
    a log line this socket can render and is skipped rather than invented, so a frame
    shape a newer agent adds cannot become a fabricated line in the operator's view.
    """
    value = payload.get("line")
    if not isinstance(value, str):
        return None
    return value


def _client_flow_command(raw: object) -> str | None:
    """Return the verb of one browser frame when it is one this socket acts on.

    The browser sends exactly three frames on this socket (plan 0.4.5): ``pause``,
    ``resume`` and ``close``. A frame that is not a JSON object, names no verb, or names
    one this socket does not declare is ignored rather than refused, so a malformed
    frame leaves the stream as it was instead of ending it.
    """
    if not isinstance(raw, str):
        return None
    try:
        parsed = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(parsed, dict):
        return None
    kind = parsed.get("type")
    if isinstance(kind, str) and kind in _CLIENT_FLOW_COMMANDS:
        return kind
    return None


def _log_frame(line: str) -> dict[str, Any]:
    """Serialise one ``log`` frame as the browser reads it."""
    return ContainerLogFrame(type="log", line=line).model_dump(mode="json", exclude_none=True)


def _dropped_frame(dropped: int) -> dict[str, Any]:
    """Serialise the "N lines dropped" notice as a ``log`` frame carrying no line.

    Plan 0.4.5 coalesces a container-log overflow into a notice rather than queueing the
    excess: the frame names how many lines the host's bounded queue discarded, and the
    browser renders that count in place of the missing lines. Both this notice and the
    line frames go through :class:`ContainerLogFrame`, the one response model of the
    socket (plan 0.14.1).
    """
    return ContainerLogFrame(type="log", dropped=dropped).model_dump(mode="json", exclude_none=True)


def _end_frame(reason: str) -> dict[str, Any]:
    """Serialise the terminal ``end`` frame, with ``line`` present as ``null``.

    ``docs/api.md`` publishes the frame as ``{type: "end", line: null, reason}``, so the
    null member is kept here rather than dropped the way a ``log`` frame's absent members
    are. ``dropped`` is the one member excluded, because a notice count belongs on the
    coalesced ``log`` frame alone and a null there would claim one an ``end`` frame never
    carries.
    """
    return ContainerLogFrame(type="end", reason=reason).model_dump(mode="json", exclude={"dropped"})


async def _send_frame(websocket: WebSocket, frame: Mapping[str, Any]) -> bool:
    """Send one JSON frame; return ``False`` when the browser has already gone."""
    try:
        await websocket.send_json(frame)
    except (WebSocketDisconnect, WebSocketDisconnected):
        return False
    return True


async def _close_quietly(websocket: WebSocket, code: int) -> None:
    """Close an accepted socket with ``code``, tolerating a peer that is already gone.

    A browser that disappeared raises ``WebSocketDisconnect`` from a send and
    ``WebSocketDisconnected`` from everything after its disconnect message; neither is a
    failure worth a traceback, because the socket is gone either way.
    """
    try:
        await websocket.close(code=code)
    except (WebSocketDisconnect, WebSocketDisconnected):
        return


async def _open_container_log_session(
    actor: User, host_id: str, container_id: str, *, tail: int, follow: bool
) -> tuple[actions.ContainerLogSession | None, _SocketOutcome]:
    """Resolve the host and open its container log stream, or say why it could not.

    The transaction is opened, committed and closed here — before the relay starts — so
    a connected socket holds no pooled connection for the life of the stream beyond the
    one its ticket dependency keeps. The ``host_actions`` row
    ``app.services.actions.open_container_logs`` opens is durable before the first frame
    is relayed, which is what lets the stream's completion update find it later; a
    refusal or a failure the service recorded is committed by the service itself before
    its error is raised, and is mapped to the socket's outcome here.
    """
    async with session_scope() as session:
        host = await session.get(Host, host_id)
        if host is None:
            return None, _SocketOutcome(_CLOSE_NORMAL, _REASON_HOST_NOT_FOUND, end_frame=True)
        try:
            log_session = await actions.open_container_logs(
                session, host, container_id, tail=tail, follow=follow, actor=actor
            )
        except AppError as error:
            return None, _outcome_for_failure(error)
    return log_session, _SocketOutcome(_CLOSE_NORMAL, _REASON_STREAM_ENDED, end_frame=True)


async def _relay_container_log(
    websocket: WebSocket, log_session: actions.ContainerLogSession
) -> _SocketOutcome:
    """Relay the host's log frames to the browser, honouring pause, resume and close.

    Two tasks race: the browser reader turns ``pause``, ``resume`` and ``close`` into a
    flow-control event and an end, and the pump reads the host's stream and sends one
    ``log`` frame per line. Whichever finishes first decides the outcome and the other is
    cancelled. While paused the pump stops draining the host's :class:`StreamHandle`, so
    its bounded queue drops the oldest frames instead of growing this process's memory
    (plan 0.4.5); the pump reports what the handle discarded as one
    ``{"type": "log", "dropped": N}`` notice ahead of the next frame it relays, or ahead
    of the ``end`` frame when the stream ends with drops outstanding, so the operator sees
    how many lines the gap stands for. A browser that disconnects is noticed by the reader
    whether or not the host is sending anything.
    """
    resumed = asyncio.Event()
    resumed.set()

    async def read_browser() -> _SocketOutcome:
        while True:
            message = await websocket.receive()
            kind = message.get("type")
            if kind == "websocket.disconnect":
                return _SocketOutcome(_CLOSE_NORMAL, _REASON_CLIENT_DISCONNECTED, end_frame=False)
            if kind != "websocket.receive":
                continue
            command = _client_flow_command(message.get("text"))
            if command == "pause":
                resumed.clear()
            elif command == "resume":
                resumed.set()
            elif command == "close":
                return _SocketOutcome(_CLOSE_NORMAL, _REASON_CLOSED_BY_OPERATOR, end_frame=False)

    async def pump() -> _SocketOutcome:
        reported_dropped = 0
        while True:
            await resumed.wait()
            try:
                frame = await log_session.stream.recv()
            except AppError as error:
                return _outcome_for_failure(error)
            # The handle counts every frame its bounded queue discarded and never resets
            # the count, so only the growth since the last notice is reported; the notice
            # goes out before the frame that follows the gap (plan 0.4.5).
            dropped = log_session.stream.dropped
            if dropped > reported_dropped:
                notice = _dropped_frame(dropped - reported_dropped)
                if not await _send_frame(websocket, notice):
                    return _SocketOutcome(
                        _CLOSE_NORMAL, _REASON_CLIENT_DISCONNECTED, end_frame=False
                    )
                reported_dropped = dropped
            if frame is None:
                return _SocketOutcome(_CLOSE_NORMAL, _REASON_STREAM_ENDED, end_frame=True)
            line = _payload_line(frame.payload)
            if line is None:
                logger.debug(
                    "container log stream frame carried no line; skipped",
                    extra={
                        "audit_id": log_session.audit_id,
                        "container_id": log_session.container_id,
                    },
                )
                continue
            if not await _send_frame(websocket, _log_frame(line)):
                return _SocketOutcome(_CLOSE_NORMAL, _REASON_CLIENT_DISCONNECTED, end_frame=False)

    tasks: tuple[asyncio.Task[_SocketOutcome], ...] = (
        asyncio.create_task(read_browser()),
        asyncio.create_task(pump()),
    )
    try:
        done, _pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        # Whatever raced ahead, nothing of ours is left running once the relay returns:
        # a reader still waiting on the browser or a pump still waiting on the host would
        # otherwise outlive the socket.
        for task in tasks:
            if not task.done():
                task.cancel()
        for task in tasks:
            with suppress(asyncio.CancelledError, Exception):
                await task
    finished = next(iter(done))
    try:
        return finished.result()
    except asyncio.CancelledError:
        raise
    except (WebSocketDisconnect, WebSocketDisconnected):
        return _SocketOutcome(_CLOSE_NORMAL, _REASON_CLIENT_DISCONNECTED, end_frame=False)
    except Exception as error:
        logger.warning(
            "container log relay failed",
            extra={
                "audit_id": log_session.audit_id,
                "container_id": log_session.container_id,
                "error": type(error).__name__,
            },
        )
        return _SocketOutcome(_CLOSE_UNEXPECTED, _REASON_BACKEND_ERROR, end_frame=False)


@router.websocket("/hosts/{id}/containers/{cid}/logs")
async def stream_container_log(
    websocket: WebSocket,
    id: str,
    cid: str,
    _ticket: Annotated[
        Ticket,
        Depends(
            ticket_dependency(
                SocketTicketResource.containers,
                params_builder=_container_log_ticket_params,
                required_role="operator",
            )
        ),
    ],
    tail: Annotated[
        int,
        Query(description="Lines of backlog to request before following the container."),
    ] = actions.CONTAINER_LOG_TAIL_DEFAULT,
    follow: Annotated[
        bool,
        Query(description="Keep streaming as the container logs, rather than returning the tail."),
    ] = True,
) -> None:
    """Stream one container's log output over a ticket-authenticated browser socket.

    The ticket dependency runs before this handler does and refuses a missing, spent or
    expired ticket with ``4401`` and a ticket of another user, surface, parameter set or
    role with ``4403`` — accepting the handshake only so the documented close code can
    reach the browser (``app.api.deps._deny``). The parameter set is the host and the
    container this path names, and the role re-checked there is the ``operator`` plan
    0.7.3 gives this socket, so a ``containers`` ticket a caller was allowed to mint is
    still refused if the caller's role has since dropped.

    After the accept, the host is resolved, the agent's ``docker.logs`` stream is opened
    through ``app.services.actions.open_container_logs`` — which validates the container
    id, confirms it is on that host and audits the read — and the frames are relayed as
    the ``ContainerLogFrame`` union: a ``log`` frame per line, a ``log`` frame carrying
    ``dropped`` when the host's bounded queue discarded lines, and one ``end`` frame when
    the stream ends, then close ``1000``. An agent that goes away closes ``1001`` and a
    failure the browser cannot act on closes ``1011``. The socket keeps no heartbeat of
    its own: uvicorn sends the protocol-level ping every 20 s, which is the heartbeat
    plan 0.7.3 gives this surface.

    The stream and the read's ``host_actions`` row are closed in a ``finally``, so a
    socket the server cancels on shutdown still ends the agent's tail reader and records
    the row's duration, with ``service_shutdown`` as the row's reason.
    """
    await websocket.accept()
    actor: User = websocket.state.user
    log_session: actions.ContainerLogSession | None = None
    # The reason the read's audit row records, for the exits that reach the ``finally``
    # before an outcome sets one: a browser that went away closes the socket with the
    # default, and the branches below name the rest.
    reason: str = _REASON_CLIENT_DISCONNECTED
    try:
        log_session, outcome = await _open_container_log_session(
            actor, id, cid, tail=tail, follow=follow
        )
        if log_session is not None:
            outcome = await _relay_container_log(websocket, log_session)
            reason = outcome.reason
        if outcome.end_frame and not await _send_frame(websocket, _end_frame(outcome.reason)):
            outcome = _SocketOutcome(_CLOSE_NORMAL, outcome.reason, end_frame=False)
        logger.info(
            "container log stream ended",
            extra={
                "host_id": id,
                "container_id": cid,
                "reason": outcome.reason,
                "audit_id": None if log_session is None else log_session.audit_id,
            },
        )
        await _close_quietly(websocket, outcome.close_code)
    except (WebSocketDisconnect, WebSocketDisconnected):
        return
    except asyncio.CancelledError:
        # The server cancels this task when it shuts down and the browser is gone with it,
        # so there is no socket left to close — but the stream and the audit row are still
        # completed, and the cancellation itself keeps propagating.
        reason = _REASON_SERVICE_SHUTDOWN
        raise
    except Exception as error:
        reason = _REASON_BACKEND_ERROR
        logger.warning(
            "container log socket ended unexpectedly",
            extra={
                "host_id": id,
                "container_id": cid,
                "error": type(error).__name__,
                "audit_id": None if log_session is None else log_session.audit_id,
            },
        )
        await _close_quietly(websocket, _CLOSE_UNEXPECTED)
    finally:
        # In a ``finally`` so the agent's stream is closed and the ``host_actions`` row
        # is completed with its duration on every exit path, including a task the
        # server cancels on shutdown (plan 0.4.3).
        if log_session is not None:
            await log_session.aclose(reason)
