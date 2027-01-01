"""Typed agent frames for every operator action on a host (plan 0.7.1, plan 0.4.3).

This is the one module where an authenticated operator's request becomes a frame
on a host's control channel. Nothing here contacts a host and nothing here runs a
process: the control plane holds no host credential and opens no connection to a
managed host (plan 0.4.3), so every operation is a typed frame the agent executes
locally and this side only relays. Four rules follow from that boundary, and every
function below obeys them.

**Validated values, never text.** A container action names an id that passed
``validate_container_id`` and is confirmed against the listing the host itself just
answered with; an image pull names a reference that passed the plan's grammar, and
whether the registry it names may be pulled is the host's own
``docker.registry_allowlist`` — agent configuration, which the plan names the
configuration source for the pull restrictions (plan 0.4.2) and which the agent
checks before it touches the daemon; a terminal names a session id this module
minted. No path, command, unit name or free-form string reaches a frame, and the
three verbs ``docker.start``, ``docker.stop`` and ``docker.restart`` are the whole
lifecycle vocabulary — there is no code path to ``exec``, ``create`` or ``remove``
(plan 0.4.3, plan 0.9.2).

**Capability before frame.** Role is enforced by the routers that call in and
re-checked here before a shell is opened; capacity (the two-sessions-per-host
ceiling, the geometry a PTY accepts) and object existence (the id is on *that* host)
are enforced here, before a frame is built. A host that fails either check receives
nothing.

**One audit row per action.** ``host_actions`` records who, where, which verb, a
digest of the arguments, the outcome and the duration. The row is opened through
``app.services.audit.record``; an action that outlives its request — a terminal
session, a streamed pull, a container log stream — is opened with ``duration_ms``
NULL and completed here when it ends. ``app.services.audit`` has no completion
entry point, and the end of a session happens long after the request that started
it has committed, so the update is issued from here against ``host_actions``
directly, in the caller's transaction when one is supplied and in a transaction of
its own otherwise. A refusal writes ``denied`` and raises: the row is committed
before the error propagates — ``get_session`` rolls the request's transaction back
on it — and the router renders the uniform error envelope from the same
``AppError``. What an operator types into a terminal is never recorded — its row
carries the session, the geometry, the duration and the reason it ended (plan
0.4.3).

**A missing agent is an answer, not an error page.** ``agent_offline`` (503)
propagates untouched, so a container surface reports "runtime unavailable" while
the rest of the host keeps working (plan 0.3.3), and the failure is audited and
committed before it propagates.

The session map and the container-listing cache are module state, single-process by
design (plan 0.9.2): the agent control channel, the realtime hub and this map are
the stateful pieces of one control plane, and a second backend replica is out of
scope rather than half-solved. Nothing here reaches for a shared store either — a
terminal whose session this process does not know is simply unknown, and the agent
reaps its PTY within ``PTY_REAP_SECONDS`` (plan 0.4.5).

Closing a terminal follows the plan's terminal termination path: the close travels as
the enumerated ``pty.close`` *operation* on a request frame bound to the terminal's
stream — which is what ``StreamHandle.aclose()`` sends, best effort — and the agent
answers it by sending SIGHUP to the shell's process group. The channel has no
stream-close frame *type* and no generic close operation, because plan 0.4.3
enumerates the host action surface and any other stream ends at the agent's 30-second
orphan reaper once its keepalives stop. The reason the session ended is recorded in
its audit row.
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Final

from pydantic import ValidationError
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.agent_hub.protocol import (
    OP_DOCKER_LIST,
    OP_DOCKER_LOGS,
    OP_DOCKER_PULL,
    OP_DOCKER_RESTART,
    OP_DOCKER_START,
    OP_DOCKER_STOP,
    OP_LOGS_READ,
    OP_PROBE_RUN,
    OP_PTY_INPUT,
    OP_PTY_OPEN,
    OP_PTY_RESIZE,
    FrameType,
    request_frame,
    stream_open_frame,
)
from app.agent_hub.registry import StreamHandle, registry
from app.db.models import ActionResult, Host, HostAction, LogSource, ServiceCheck, User
from app.db.session import session_scope
from app.schemas.agent import ContainerInfo
from app.schemas.common import AppError, ErrorCode, new_ulid
from app.schemas.containers import (
    ContainerActionResponse,
    ContainerPort,
    ContainerRead,
    ImagePullFrame,
)
from app.schemas.logs import LogBackfillLine, LogBackfillResponse
from app.schemas.services import ServiceProbeResult
from app.schemas.terminals import TerminalSessionResponse
from app.schemas.users import role_satisfies
from app.security.allowlist import (
    validate_container_id,
    validate_image_reference,
)
from app.security.tickets import TicketResource, tickets
from app.services.audit import args_summary, record, record_denied
from app.settings import get_settings, redact

__all__ = [
    "ACTION_VERBS",
    "CONTAINER_LOG_TAIL_DEFAULT",
    "CONTAINER_LOG_TAIL_MAX",
    "CONTAINER_REQUEST_TIMEOUT",
    "LISTING_TTL_SECONDS",
    "LIST_TIMEOUT",
    "LOG_BACKFILL_MAX_LINES",
    "LOG_BACKFILL_TIMEOUT",
    "PROBE_TIMEOUT",
    "PTY_IDLE_TIMEOUT_SECONDS",
    "PTY_MAX_COLS",
    "PTY_MAX_ROWS",
    "PTY_MAX_SESSIONS_PER_HOST",
    "PTY_MAX_SESSION_SECONDS",
    "PTY_MIN_COLS",
    "PTY_MIN_ROWS",
    "PTY_REAP_SECONDS",
    "ContainerLogSession",
    "ImagePullSession",
    "TerminalSession",
    "close_all_terminals",
    "close_terminal",
    "container_action",
    "is_idle",
    "list_containers",
    "open_container_logs",
    "open_terminal",
    "probe_host",
    "pull_image",
    "read_log_backfill",
    "reap_idle_terminals",
    "reset_actions_state",
    "session",
    "sessions_for_host",
    "terminal_input",
    "terminal_resize",
    "touch",
]

logger = logging.getLogger(__name__)

# ------------------------------------------------------------------------ limits
#
# Every number below is the plan's (plan 0.4.3, 0.4.5) or its direct consequence.
# They are module constants rather than settings because they are part of the
# privilege boundary the agent enforces too, and a configuration value that could
# silently widen them would be a security change dressed as an operator preference.
# The one ceiling the plan makes configurable is the terminal hard maximum: its
# default is PTY_MAX_SESSION_SECONDS below, and the value a session actually gets
# is the validated ``pty_max_session_seconds`` setting
# (``FLEETVIEW_PTY_MAX_SESSION_SECONDS``), whose bounds keep it from being
# switched off or from ending a shell before it can be used.

# At most two shells per host: a browser tab that was closed and one the operator is
# using, and no more. The third session is refused (plan 0.4.3).
PTY_MAX_SESSIONS_PER_HOST: Final[int] = 2

# Fifteen minutes without a frame in either direction closes a session (plan 0.4.3).
PTY_IDLE_TIMEOUT_SECONDS: Final[int] = 900

# The default hard ceiling on a session's life, whatever the operator is doing in it
# (plan 0.4.3: "a configurable hard maximum"): eight hours, the figure the product
# publishes. The effective ceiling is ``settings.pty_max_session_seconds``, read
# through :func:`_pty_max_session_seconds`; this constant is the documented default
# a deployment inherits and what the published limits are written against.
PTY_MAX_SESSION_SECONDS: Final[int] = 28_800

# How long the agent answers after the control plane disappears: its orphaned-PTY
# reaper closes any stream whose pings have stopped within this window, which is why
# a backend restart loses its sessions rather than leaving shells behind (plan 0.4.5).
PTY_REAP_SECONDS: Final[int] = 30

# The geometry a PTY is opened with. The bounds mirror the request schema's
# `TerminalSessionRequest` (cols 20-500, rows 5-200) so a caller that bypasses the
# model still cannot hand the agent a window-size ioctl it would refuse.
PTY_MIN_COLS: Final[int] = 20
PTY_MAX_COLS: Final[int] = 500
PTY_MIN_ROWS: Final[int] = 5
PTY_MAX_ROWS: Final[int] = 200

# A container lifecycle call starts, stops or restarts a process, which can take
# far longer than a listing; the listing itself answers in well under a second.
CONTAINER_REQUEST_TIMEOUT: Final[float] = 60.0
LIST_TIMEOUT: Final[float] = 30.0

# How long a listing confirms that a container id is on the host before it is read
# again. Five seconds covers the confirm-then-act sequence of one operator click
# without letting a stale cache hide a container that has since been removed.
LISTING_TTL_SECONDS: Final[int] = 5

# The three allowlisted container verbs (plan 0.4.3, plan 0.7.3). The map is the
# closed vocabulary: a request naming anything else is refused by container_action
# before a frame exists, so `exec`, `create` and `remove` have no entry to reach.
ACTION_VERBS: Final[dict[str, str]] = {
    "start": OP_DOCKER_START,
    "stop": OP_DOCKER_STOP,
    "restart": OP_DOCKER_RESTART,
}

# Container logs default to the daemon's last 200 lines and are bounded well below
# the per-stream buffer budget, so one drawer cannot ask the agent to serialise a
# whole log file into a single answer.
CONTAINER_LOG_TAIL_DEFAULT: Final[int] = 200
CONTAINER_LOG_TAIL_MAX: Final[int] = 5_000

# How long one on-demand probe (plan 0.4.3, 0.7.5) waits for the host's answer. A
# check's own default timeout is 2 s and the agent runs up to 32 concurrently, so a
# full sweep of a host with every check timing out still answers inside this budget;
# the 30 s listing deadline is not enough for it.
PROBE_TIMEOUT: Final[float] = 60.0

# The most lines one ``logs.read`` backfill asks for. It mirrors the agent's own
# ceiling (``MaxBackfillLines``, agent/internal/channel/logs.go): a larger page is
# clamped to it rather than refused, exactly as the agent clamps every bound it is
# sent.
LOG_BACKFILL_MAX_LINES: Final[int] = 2_000

# How long a whole log backfill may take. The agent reads the window from the host's
# disk and streams one frame per line — at most ``LOG_BACKFILL_MAX_LINES`` of them —
# so this is a disk-bound read rather than a network round trip; past it the stream
# is abandoned, the failure is audited and the operator is told.
LOG_BACKFILL_TIMEOUT: Final[float] = 30.0

# The filter arguments of one denied or failed action are digested, not stored, but
# they are clipped before they are digested so a 100 KB path cannot make the digest
# depend on its tail. The audit trail caps each rendered value at the same 64
# characters (app.services.audit).
_MAX_ARG_CHARS: Final[int] = 64

# An error text from an agent or a daemon becomes an operator-facing message and a
# column value; it is cut to the same length the registry uses for its own messages.
_MAX_ERROR_CHARS: Final[int] = 300

# A resolved digest is the daemon's own string; it is bounded so a hostile or broken
# agent cannot crowd the audit summary with it.
_MAX_DIGEST_CHARS: Final[int] = 100

# The shape of a sha256 digest, the one shape the agent's Docker client reports
# (`imageDigest` in `agent/internal/docker/client.go` returns a manifest digest or the
# image id only when each matches this pattern). A container read folds the digest
# into its `image` as `repo:tag@sha256:...` for the dashboard, which parses that
# shape; a value outside it is never appended, so a published reference stays one
# the image-reference grammar accepts (plan 0.4.3) instead of carrying a malformed
# digest.
_IMAGE_DIGEST_RE: Final[re.Pattern[str]] = re.compile(r"^sha256:[a-f0-9]{64}$")

# ``host_actions.duration_ms`` is an INTEGER column, so a duration past this cannot be
# stored at all: a container log drawer left open for more than 24.8 days would
# otherwise fail its own completion write. The value is clamped rather than lost.
_MAX_DURATION_MS: Final[int] = 2_147_483_647

# The listing cache keeps one entry per host. A fleet is sized at 200 hosts
# (plan 0.3.3) and the bound is generous; the eviction exists so a long-running
# process cannot grow without limit as hosts are created and deleted.
_MAX_CACHED_LISTINGS: Final[int] = 512

# ------------------------------------------------------------------------ messages
#
# Rule statements, never formatted values: an action name, a container id or an
# image reference can itself carry a secret-shaped string, and these messages reach
# both the response and the log. Each names the rule that failed and interpolates
# nothing the caller sent.

_ACTION_RULE: Final[str] = "action must be one of start, stop or restart"
_GEOMETRY_RULE: Final[str] = "cols must be an integer 20-500 and rows an integer 5-200"
_INPUT_RULE: Final[str] = "terminal input data must be a string"
_TAIL_RULE: Final[str] = "tail must be an integer"
_OPERATOR_RULE: Final[str] = "opening a terminal requires the operator role"
_LIMIT_RULE: Final[str] = "terminal session limit reached"
_AGENT_OFFLINE_RULE: Final[str] = "agent offline"
_NOT_ON_HOST_RULE: Final[str] = "container is not on this host"
_NO_LIST_RULE: Final[str] = "agent returned no container list"
_MALFORMED_CONTAINER_RULE: Final[str] = "agent returned a malformed container entry"
_MISSING_SESSION_RULE: Final[str] = "terminal session not found"
_CHECK_NOT_FOUND_RULE: Final[str] = "service check not found"
_HOST_NOT_FOUND_RULE: Final[str] = "host not found"
_LOG_SOURCE_NOT_FOUND_RULE: Final[str] = "log source not found"
_MALFORMED_PROBE_RULE: Final[str] = "agent returned a malformed probe result"
_MALFORMED_BACKFILL_RULE: Final[str] = "agent returned a malformed log line"
_BACKFILL_TIMEOUT_RULE: Final[str] = "the agent did not finish the log backfill before the deadline"

# The verb ``app.services.audit`` reserves for a backfill read (plan 0.4.3: a
# ``logs.read`` backfill is audited, and the probe beside it is not). It is written
# here as the audit vocabulary's own spelling rather than reused from the agent
# protocol's ``OP_LOGS_READ``: the op names a frame, the verb names an audit row,
# and a change to either must not silently rename the other.
_LOG_READ_ACTION: Final[str] = "logs.read"

# ------------------------------------------------------------------- module state
#
# Single-process by design (plan 0.9.2): the same assumption the agent channel
# registry and the realtime hub make. A second replica would hold its own sessions
# and its own listings, and a terminal opened on one would be unknown to the other;
# making this shared starts with making the channel registry shared, which the plan
# puts out of scope rather than half-solving.

# The last listing each host answered with, stamped with the moment it arrived.
# Replaced on every list call and read only to confirm that a container id is on
# the host the operator named (plan 0.4.3).
_listings: dict[str, tuple[datetime, list[ContainerRead]]] = {}

# Every open interactive shell, keyed by the session id its socket path names.
_sessions: dict[str, TerminalSession] = {}

# One lock per running event loop. A module-level asyncio.Lock binds itself to the
# first loop that awaited it and then refuses a second one, which would make the
# session table unusable from a test suite that gives each test its own loop.
_lock: asyncio.Lock | None = None
_lock_loop: asyncio.AbstractEventLoop | None = None


def _sessions_lock() -> asyncio.Lock:
    """Return the terminal-session lock for the running event loop, building it once."""
    global _lock, _lock_loop
    loop = asyncio.get_running_loop()
    if _lock is None or _lock_loop is not loop:
        _lock = asyncio.Lock()
        _lock_loop = loop
    return _lock


def reset_actions_state() -> None:
    """Forget every cached listing and every terminal session. For tests only.

    Synchronous on purpose: tests call it from a fixture outside any request. It
    neither closes the streams it drops nor completes their audit rows, because a
    test that opened one owes that close itself; a production process never calls
    it (``close_all_terminals`` is the shutdown path).
    """
    _listings.clear()
    _sessions.clear()


# ------------------------------------------------------------------ small helpers


def _now(moment: datetime | None) -> datetime:
    """Return ``moment`` or the current time, normalised to UTC.

    A naive datetime is refused rather than read as local time, the rule every
    timestamp in the control plane follows (plan 0.7.2).
    """
    value = datetime.now(UTC) if moment is None else moment
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("datetime must be timezone-aware (UTC)")
    return value.astimezone(UTC)


def _monotonic() -> float:
    """Return the process's monotonic clock, in seconds.

    Durations are measured on this clock rather than on wall time: a backward
    clock step cannot shorten a session's recorded life, and an action's duration
    never mixes the instant a caller injected with the instant the process read.
    Tests patch this to make a duration exact.
    """
    return time.monotonic()


def _elapsed_ms(started_monotonic: float) -> int:
    """Return the whole milliseconds since ``started_monotonic``, floored and clamped.

    The floor keeps a monotonic reading that somehow moved backwards at zero; the
    ceiling is ``host_actions.duration_ms``'s own INTEGER range, which a stream
    left open for weeks would otherwise exceed.
    """
    elapsed = int((_monotonic() - started_monotonic) * 1000)
    return min(_MAX_DURATION_MS, max(0, elapsed))


def _clip(value: str) -> str:
    """Bound a value before it is digested into the audit trail."""
    return value[:_MAX_ARG_CHARS]


def _agent_error(message: str) -> AppError:
    """Return the failure for an answer an agent should never have sent."""
    return AppError(code=ErrorCode.agent_error, message=message, status_code=502)


def _payload_text(payload: Mapping[str, Any], key: str) -> str | None:
    """Return the non-empty string ``payload[key]``, or ``None`` when it is absent.

    A blank string is treated as absent: the agent omits a field it has no value
    for, and an empty one means the same thing to every caller here.
    """
    value = payload.get(key)
    if not isinstance(value, str) or not value.strip():
        return None
    return value


def _image_with_digest(image: str, digest: str | None) -> str:
    """Return the image reference a :class:`ContainerRead` publishes.

    The agent reports a container's image and its digest as two members
    (``ContainerInfo.image`` and ``ContainerInfo.image_digest``, plan 0.4.2),
    while the published container has one ``image`` member (plan 0.7.3) and the
    dashboard parses the digest out of it as ``repo:tag@sha256:<64 hex>``
    (``frontend/src/api/types.ts``, ``ContainerList.tsx``). The digest is
    appended when the agent sent a well-formed one and the reference carries no
    digest already; an empty image, a missing digest and one outside the sha256
    shape leave the reference exactly as the daemon reported it, so the read
    neither invents an unusable reference nor spells a digest twice.
    """
    if not image or "@" in image:
        return image
    if digest is None or not _IMAGE_DIGEST_RE.fullmatch(digest):
        return image
    return f"{image}@{digest}"


def _container_read(entry: object) -> ContainerRead:
    """Build a :class:`ContainerRead` from one container the agent reported.

    The agent's own contract for a container is :class:`app.schemas.agent.ContainerInfo`
    — the shape its periodic report's inventory carries — and this is the same
    conversion, so a listing, an action's answer and a report agree about one
    container. ``status`` is coalesced to the daemon state when the agent sent
    none, because a listed container always renders a status and ``ContainerInfo``
    makes it optional. The image digest the agent collected is folded into
    ``image`` by :func:`_image_with_digest`, because the published container
    carries no separate digest member and the dashboard reads it from the
    reference.

    ``ContainerInfo`` leaves ``ports`` a list of loose mappings, so each port
    object is validated into :class:`ContainerPort` here: a port the agent sent
    under a key this product does not read is a malformed entry like any other,
    and answers the same ``agent_error`` instead of reaching the dashboard with
    its port list silently empty.
    """
    try:
        info = ContainerInfo.model_validate(entry)
        ports = [ContainerPort.model_validate(port) for port in info.ports]
    except ValidationError as error:
        raise _agent_error(_MALFORMED_CONTAINER_RULE) from error
    return ContainerRead(
        id=info.id,
        name=info.name,
        image=_image_with_digest(info.image, info.image_digest),
        state=info.state,
        status=info.status or info.state,
        ports=ports,
        labels=dict(info.labels),
    )


def _parse_container_list(payload: Mapping[str, Any]) -> list[ContainerRead]:
    """Return the containers of a ``docker.list`` answer.

    One malformed entry fails the whole answer instead of vanishing from the list:
    an operator's container view that silently omits a container is worse than a
    surface that says the host answered something unusable.
    """
    entries = payload.get("containers")
    if not isinstance(entries, list):
        raise _agent_error(_NO_LIST_RULE)
    return [_container_read(entry) for entry in entries]


def _container_from_response(payload: Mapping[str, Any], fallback: ContainerRead) -> ContainerRead:
    """Return the container a lifecycle action's answer describes.

    The agent answers a start, stop or restart with the container as it now stands,
    under ``container``; the payload itself is accepted when it is the container.
    An answer carrying no readable container leaves the listing's view in place
    rather than failing an action the host has already performed — the caller's
    next listing reports the truth, and the action is audited either way.
    """
    candidate: object = payload.get("container")
    if candidate is None and "id" in payload:
        candidate = payload
    if candidate is None:
        return fallback
    try:
        return _container_read(candidate)
    except AppError:
        logger.debug("lifecycle action answer carried no readable container")
        return fallback


def _remember_listing(host_id: str, containers: list[ContainerRead], moment: datetime) -> None:
    """Replace the cached listing for ``host_id``, evicting the oldest past the bound.

    Re-inserting an existing host moves it to the most recent end, so the eviction
    order is recency rather than first-seen.
    """
    _listings.pop(host_id, None)
    _listings[host_id] = (moment, containers)
    while len(_listings) > _MAX_CACHED_LISTINGS:
        _listings.pop(next(iter(_listings)))


def _cached_listing(host_id: str, moment: datetime) -> list[ContainerRead] | None:
    """Return the cached listing for ``host_id`` when it is still fresh.

    At exactly ``LISTING_TTL_SECONDS`` the listing is read again: the cache exists
    to collapse the confirm-then-act pair of one click, not to answer for a host.
    """
    entry = _listings.get(host_id)
    if entry is None:
        return None
    stamped, containers = entry
    if moment - stamped >= timedelta(seconds=LISTING_TTL_SECONDS):
        return None
    return containers


def _match_container(containers: list[ContainerRead], container_id: str) -> ContainerRead | None:
    """Return the one container of ``containers`` that ``container_id`` names.

    Docker's own short-id convention applies: a full id matches exactly, and
    anything shorter matches by prefix — ``validate_container_id`` has already
    required at least twelve characters. An id that matches nothing, and one that
    prefixes two containers, both answer ``None``: an ambiguous short id is refused
    here the way the daemon refuses it, and the operator can send more characters.
    """
    for container in containers:
        if container.id == container_id:
            return container
    matches = [container for container in containers if container.id.startswith(container_id)]
    if len(matches) == 1:
        return matches[0]
    return None


def _geometry(value: object, *, low: int, high: int) -> int:
    """Return ``value`` as an integer inside ``low``-``high``, else raise.

    ``bool`` is refused explicitly: it is an ``int`` in Python, so ``True`` would
    otherwise arrive as a one-column terminal.
    """
    if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
        raise AppError(code=ErrorCode.validation_error, message=_GEOMETRY_RULE, status_code=400)
    return value


def _bounded_tail(tail: object) -> int:
    """Return the log tail ``tail`` as a count inside the accepted range.

    A caller asking for more lines than the bound gets the bound: the daemon has
    no upper limit of its own, and refusing the whole drawer over a large number is
    worse than serving the last ``CONTAINER_LOG_TAIL_MAX`` lines.
    """
    if isinstance(tail, bool) or not isinstance(tail, int):
        raise AppError(code=ErrorCode.validation_error, message=_TAIL_RULE, status_code=400)
    return max(1, min(CONTAINER_LOG_TAIL_MAX, tail))


def _may_open_terminal(actor: User) -> bool:
    """Whether ``actor``'s role may open a shell on a host (plan 0.4.3: operator+).

    The role is ranked by :func:`app.schemas.users.role_satisfies`, the one declaration
    of the dashboard ladder, so "operator or above" is the same set of roles here as at
    the terminal route's dependency and no fourth copy of the hierarchy has to be kept
    in step with it.
    """
    return role_satisfies(getattr(actor, "role", ""), "operator")


@asynccontextmanager
async def _completion_session(caller: AsyncSession | None) -> AsyncIterator[AsyncSession]:
    """Yield a session for a deferred audit update.

    A caller that still holds its transaction supplies it, so the completion
    commits with whatever else it is doing. Nothing holds one by the time a
    terminal closes or a pull finishes — the request that opened it has committed
    and its session is closed — so a transaction of the completion's own is opened
    instead.
    """
    if caller is not None:
        yield caller
        return
    async with session_scope() as scoped:
        yield scoped


async def _finish_audit(
    audit_id: int,
    *,
    result: str,
    duration_ms: int,
    error: str | None = None,
    summary: str | None = None,
    session: AsyncSession | None = None,
) -> None:
    """Complete an audit row that was opened when a long-running action started.

    ``result``, ``duration_ms`` and the redacted ``error`` are written, and
    ``summary`` replaces ``args_summary`` when the action's outcome added detail to
    it (a pull's resolved digest, the reason a session ended). ``args_digest`` is
    left alone: it covers the arguments the action was opened with, which is what
    correlates two executions of one action.

    A failure to write is logged and swallowed. The row stays open, with
    ``duration_ms`` NULL, which is how the trail shows an action whose end was
    never recorded; failing the caller instead would mean a browser closing a
    terminal could not close its shell. Only the exception class is logged, because
    a driver message can carry the DSN.
    """
    values: dict[str, Any] = {"result": result, "duration_ms": max(0, int(duration_ms))}
    if error is not None:
        values["error"] = redact(error)[:_MAX_ERROR_CHARS]
    if summary is not None:
        values["args_summary"] = summary
    try:
        async with _completion_session(session) as scope:
            await scope.execute(
                update(HostAction).where(HostAction.id == audit_id).values(**values)
            )
    except Exception as failure:
        logger.warning("audit row %s could not be completed (%s)", audit_id, type(failure).__name__)


async def _claim_host_for_audit(session: AsyncSession, host: Host) -> None:
    """Claim ``host``'s row for the audit row about to be written, or refuse ``404``.

    A ``host_actions`` row names its host through an ``ON DELETE CASCADE`` foreign
    key, so an audit insert that reaches the table after a host delete has committed
    meets no parent row: PostgreSQL raises a foreign-key violation, which the API
    answers ``500 internal_error`` where a host that is gone answers ``404
    not_found``. Callers release the transaction that read the host before an agent
    round trip — a backfill can stream longer than the pool's ten-second checkout —
    so the row is claimed again here, in the transaction that carries the audit
    insert and nowhere earlier: a delete either commits first, leaving no row to
    lock and this refusal to raise, or waits for the audit transaction to commit and
    then removes the host and its audit row through the cascade. Holding the claim
    across the agent round trip instead would keep a pooled connection
    idle-in-transaction for the whole wait the released lookup exists to avoid.
    """
    claimed = (
        await session.execute(select(Host.id).where(Host.id == host.id).with_for_update())
    ).scalar_one_or_none()
    if claimed is None:
        raise AppError(
            code=ErrorCode.not_found,
            message=_HOST_NOT_FOUND_RULE,
            status_code=404,
            details={"host_id": host.id},
        )


async def _deny(
    session: AsyncSession,
    *,
    actor: User,
    host: Host,
    action: str,
    args: Mapping[str, Any],
    reason: str,
    moment: datetime,
) -> None:
    """Record a refusal as ``denied`` and commit it before the refusal is raised.

    The commit is deliberate: ``app.db.session.get_session`` rolls the request's
    transaction back on the way out, so a denial left uncommitted would vanish and
    the audit trail would show no evidence the gate held. Nothing else is pending
    in the request's transaction on a refusal path — the refusal is the whole of
    what the request did — so the commit preserves exactly the row that records the
    refusal the operator experienced.
    """
    await record_denied(
        session,
        actor=actor,
        host=host,
        action=action,
        args=args,
        reason=reason,
        now=moment,
    )
    await session.commit()


async def _record_failure(
    session: AsyncSession,
    *,
    actor: User,
    host: Host,
    action: str,
    args: Mapping[str, Any],
    error: str,
    moment: datetime,
    started_monotonic: float,
) -> None:
    """Record a failed action as ``error`` and commit it before the error is raised.

    The commit is here for the same reason as on the refusal path:
    ``app.db.session.get_session`` rolls the request's transaction back on any
    exception, so an ``error`` row written before the raise would otherwise vanish
    and the audit trail would show no evidence the action was attempted. Nothing
    else is pending in the request's transaction when an action fails before it
    starts — the failure row is the whole of what the request did — so the commit
    preserves exactly the row that records the failure the operator experienced.
    """
    await record(
        session,
        actor=actor,
        host=host,
        action=action,
        args=args,
        result=ActionResult.error.value,
        error=error,
        started_at=moment,
        duration_ms=_elapsed_ms(started_monotonic),
        now=moment,
    )
    await session.commit()


# --------------------------------------------------------------------- containers


async def list_containers(
    session: AsyncSession,
    host: Host,
    *,
    all_containers: bool = True,
    now: datetime | None = None,
) -> list[ContainerRead]:
    """Return the containers on ``host``, running and stopped.

    The answer is the host's own, read over its control channel: nothing is stored
    and no snapshot is served, because container state is stale by the time a
    snapshot would render (plan 0.4.4). Every call replaces the cached listing that
    lifecycle actions confirm against (plan 0.4.3), which is why the cache is not
    consulted here — a caller asking for a listing gets the host's current answer.

    ``agent_offline`` and ``runtime_unavailable`` propagate unchanged, so a
    container surface reports that the host's runtime is unavailable while the rest
    of the host keeps working (plan 0.3.3). No audit row is written: a listing is
    read-only and every open container panel polls it (plan 0.4.3). ``session`` is
    the caller's transaction, accepted for the uniform service signature; a listing
    reads nothing from PostgreSQL.
    """
    moment = _now(now)
    response = await registry.request(
        host.id,
        request_frame(OP_DOCKER_LIST, {"all": bool(all_containers)}),
        timeout=LIST_TIMEOUT,
    )
    containers = _parse_container_list(response.payload)
    _remember_listing(host.id, containers, moment)
    return containers


async def _listed_container(
    session: AsyncSession, host: Host, container_id: str, *, now: datetime
) -> ContainerRead | None:
    """Return the container ``container_id`` names on ``host``, or ``None``.

    The cached listing answers while it is fresh; otherwise the host is asked
    again. Either way the id is matched against *that host's* containers, which is
    what keeps an operator from naming another host's container (plan 0.4.3).
    """
    listing = _cached_listing(host.id, now)
    if listing is None:
        listing = await list_containers(session, host, all_containers=True, now=now)
    return _match_container(listing, container_id)


async def container_action(
    session: AsyncSession,
    host: Host,
    container_id: str,
    action: str,
    actor: User,
    *,
    now: datetime | None = None,
) -> ContainerActionResponse:
    """Start, stop or restart one container on ``host``, audited (plan 0.4.3).

    The order below is the privilege boundary and is not interchangeable:

    1. The verb is looked up in :data:`ACTION_VERBS` first, so a request naming
       anything else — ``exec``, ``create``, ``remove`` — is refused before an
       audit row, a listing or a frame exists.
    2. The id must have Docker's own alphabet and length; the refusal is recorded
       as ``denied``, committed and raises.
    3. The id must name a container *that host* just listed. A miss is recorded as
       ``denied``, committed and answers ``not_found``, and no frame is sent, so an
       operator cannot reach a container on another host by guessing its id.
    4. Only then is the verb sent, carrying the full id the listing returned rather
       than the operator's spelling of it.

    An agent that is offline, refuses, or does not answer within
    ``CONTAINER_REQUEST_TIMEOUT`` is audited as ``error`` with the redacted
    message, and the row is committed; the failure is re-raised unchanged, so the
    router answers exactly what a listing on that host would answer. The host row
    is claimed again in the transaction that writes that row: a ``host_actions``
    row names its host through an ``ON DELETE CASCADE`` foreign key, so a host
    deleted while the agent is answering answers ``404 not_found`` for the host
    instead of writing an audit row that has no host to name. The response carries
    the container as the agent now reports it plus the id of the ``host_actions``
    row that records the action.
    """
    verb = ACTION_VERBS.get(action) if isinstance(action, str) else None
    if verb is None:
        raise AppError(
            code=ErrorCode.validation_error,
            message=_ACTION_RULE,
            status_code=400,
            details={"allowed": sorted(ACTION_VERBS)},
        )
    moment = _now(now)
    started_monotonic = _monotonic()
    audit_action = f"container.{action}"
    candidate = container_id if isinstance(container_id, str) else ""
    try:
        validated_id = validate_container_id(candidate)
    except AppError:
        await _claim_host_for_audit(session, host)
        await _deny(
            session,
            actor=actor,
            host=host,
            action=audit_action,
            args={"container_id": _clip(candidate)},
            reason="invalid_container_id",
            moment=moment,
        )
        raise

    try:
        container = await _listed_container(session, host, validated_id, now=moment)
    except AppError as failure:
        # The listing itself could not be read — the agent is gone or its runtime
        # is unavailable. The action never reached the host, and the operator learns
        # why from the same error a listing would have raised.
        await _claim_host_for_audit(session, host)
        await _record_failure(
            session,
            actor=actor,
            host=host,
            action=audit_action,
            args={"action": action, "container_id": validated_id},
            error=failure.message,
            moment=moment,
            started_monotonic=started_monotonic,
        )
        raise
    if container is None:
        await _claim_host_for_audit(session, host)
        await _deny(
            session,
            actor=actor,
            host=host,
            action=audit_action,
            args={"action": action, "container_id": validated_id},
            reason="container_not_on_host",
            moment=moment,
        )
        raise AppError(
            code=ErrorCode.not_found,
            message=_NOT_ON_HOST_RULE,
            status_code=404,
            details={"host_id": host.id},
        )

    args = {"action": action, "container_id": container.id}
    try:
        response = await registry.request(
            host.id,
            request_frame(verb, {"container_id": container.id}),
            timeout=CONTAINER_REQUEST_TIMEOUT,
        )
    except AppError as failure:
        await _claim_host_for_audit(session, host)
        await _record_failure(
            session,
            actor=actor,
            host=host,
            action=audit_action,
            args=args,
            error=failure.message,
            moment=moment,
            started_monotonic=started_monotonic,
        )
        raise

    await _claim_host_for_audit(session, host)
    audit_id = await record(
        session,
        actor=actor,
        host=host,
        action=audit_action,
        args=args,
        result=ActionResult.ok.value,
        started_at=moment,
        duration_ms=_elapsed_ms(started_monotonic),
        now=moment,
    )
    logger.info(
        "container action performed",
        extra={
            "host_id": host.id,
            "container_id": container.id,
            "action": action,
            "audit_id": audit_id,
        },
    )
    return ContainerActionResponse(
        container=_container_from_response(response.payload, container),
        audit_id=audit_id,
    )


class ImagePullSession:
    """One image pull in flight: its progress frames and the audit row it owns.

    :func:`pull_image` opens the ``docker.pull`` stream and returns this wrapper,
    which the router iterates to answer ``POST /api/v1/hosts/{id}/images/pull``
    with a stream of :class:`ImagePullFrame`. Iteration never raises: a stream that
    fails mid-flight yields one terminal ``error`` frame, and a pull that ends
    without the daemon reporting a digest yields one terminal ``done`` frame with
    ``digest`` unset — the contract is exactly one ``done`` or ``error`` per
    stream, so a client always renders an end rather than a dropped connection.

    The wrapper owns the pull's single audit row: opened by :func:`pull_image` and
    completed once — with the resolved digest in its summary and the outcome — by
    whichever of these happens first: the terminal frame, the stream ending, or
    :meth:`aclose` when the browser goes away. The completion writes in a
    transaction of its own, because the request that opened the row has committed
    and closed its session before the last progress frame arrives.
    """

    __slots__ = (
        "_audit_id",
        "_digest",
        "_exhausted",
        "_finished",
        "_reference",
        "_started_monotonic",
        "_stream",
    )

    def __init__(
        self,
        *,
        stream: StreamHandle,
        reference: str,
        audit_id: int,
        started_monotonic: float,
    ) -> None:
        self._stream = stream
        self._reference = reference
        self._audit_id = audit_id
        self._started_monotonic = started_monotonic
        self._digest: str | None = None
        self._finished = False
        self._exhausted = False

    @property
    def audit_id(self) -> int:
        """The ``host_actions`` row this pull is recorded in."""
        return self._audit_id

    @property
    def reference(self) -> str:
        """The validated image reference being pulled."""
        return self._reference

    @property
    def digest(self) -> str | None:
        """The digest the daemon resolved the reference to, once it reported one."""
        return self._digest

    @property
    def stream(self) -> StreamHandle:
        """The stream handle the progress frames arrive on."""
        return self._stream

    def __aiter__(self) -> ImagePullSession:
        """Iterate this session's own frame stream."""
        return self

    async def __anext__(self) -> ImagePullFrame:
        """Return the next progress frame, or the one terminal frame that ends it.

        Raised exceptions from the stream become an ``error`` frame: by the time
        the router is iterating, the HTTP response has already begun, so a failure
        can only be told to the client as a frame. The audit row records the same
        outcome.
        """
        if self._exhausted:
            raise StopAsyncIteration
        try:
            frame = await self._stream.recv()
        except AppError as error:
            return await self._end_with_error(error.message)
        if frame is None:
            return await self._end_with_digest(self._digest)
        failure = _payload_text(frame.payload, "error")
        if failure is not None:
            return await self._end_with_error(failure)
        digest = _payload_text(frame.payload, "digest")
        if digest is not None:
            self._digest = digest[:_MAX_DIGEST_CHARS]
            return await self._end_with_digest(self._digest)
        return ImagePullFrame(
            type="progress",
            id=_payload_text(frame.payload, "id"),
            status=_payload_text(frame.payload, "status"),
            progress=_payload_text(frame.payload, "progress"),
        )

    async def aclose(self, reason: str = "client_closed") -> None:
        """Stop the pull and complete its audit row if it has not finished.

        Called by the router when the browser goes away, and safe to call after
        the stream has already ended: the audit row is completed once and the
        handle close is idempotent. A pull that never reported a digest is
        recorded as an ``error`` — the operator asked for an image and the control
        plane cannot say it arrived.
        """
        self._exhausted = True
        await self._complete(
            result=ActionResult.error.value,
            error=f"pull stream closed before the daemon reported a digest: {reason}",
            digest=self._digest,
            notify_agent=True,
        )

    async def _end_with_digest(self, digest: str | None) -> ImagePullFrame:
        """Finish the stream as a completed pull and return its terminal frame."""
        self._exhausted = True
        await self._complete(result=ActionResult.ok.value, digest=digest)
        return ImagePullFrame(type="done", digest=digest)

    async def _end_with_error(self, message: str) -> ImagePullFrame:
        """Finish the stream as a failed pull and return its terminal frame."""
        self._exhausted = True
        text = redact(message)[:_MAX_ERROR_CHARS]
        await self._complete(result=ActionResult.error.value, error=text)
        return ImagePullFrame(type="error", error=text)

    async def _complete(
        self,
        *,
        result: str,
        error: str | None = None,
        digest: str | None = None,
        notify_agent: bool = False,
    ) -> None:
        """Complete the audit row and close the handle, exactly once."""
        if self._finished:
            return
        self._finished = True
        summary: dict[str, Any] = {"reference": self._reference}
        if digest:
            summary["digest"] = digest
        await _finish_audit(
            self._audit_id,
            result=result,
            error=error,
            duration_ms=_elapsed_ms(self._started_monotonic),
            summary=args_summary(summary),
        )
        # `notify_agent` is false for an outcome the agent already knows (its own
        # done, error or stream end) and true only when the pull is abandoned from
        # this side, where the agent still holds the stream open.
        await self._stream.aclose(notify_agent=notify_agent)


async def pull_image(
    session: AsyncSession,
    host: Host,
    reference: str,
    actor: User,
    *,
    now: datetime | None = None,
) -> ImagePullSession:
    """Pull an image on ``host`` and return the stream of progress frames.

    One gate runs before the frame exists: the reference must match the plan's
    grammar (:func:`app.security.allowlist.validate_image_reference`, which also
    refuses whitespace, ``;``, ``$`` and a backtick). A reference the grammar
    rejects is recorded as ``denied``, committed and raises, so an image reference
    carrying shell text is refused here *and* audited as denied rather than
    reaching the host (plan 0.4.8 feature 3).

    The registry allowlist is not a gate of this module. It is the host's
    ``docker.registry_allowlist`` in the agent's configuration, which the plan names
    the configuration source for the pull restrictions and which an administrator
    widens per host (plan 0.4.2); the control plane holds no copy of it, so a check
    here could only apply the default and would refuse a registry the host allows.
    The agent refuses a reference naming a registry that is not on that list before
    any daemon call (``agent/internal/channel/docker.go``), and the refusal reaches
    the browser as the stream's terminal ``error`` frame carrying the agent's stable
    code (``invalid_reference``); the audit row opened here is then completed with
    result ``error``.

    The audit row is opened here, with ``duration_ms`` NULL, and completed by the
    returned session when the pull ends: one row per pull, ending with the digest
    the daemon resolved the reference to (plan 0.4.3). An agent that is offline is
    recorded as ``error``, committed, and answers ``agent_offline``. The host row
    is claimed again in the transaction that writes that row: a ``host_actions``
    row names its host through an ``ON DELETE CASCADE`` foreign key, so a host
    deleted while the agent is answering answers ``404 not_found`` for the host
    instead of writing an audit row that has no host to name.
    """
    moment = _now(now)
    candidate = reference if isinstance(reference, str) else ""
    try:
        validated = validate_image_reference(candidate)
    except AppError:
        await _claim_host_for_audit(session, host)
        await _deny(
            session,
            actor=actor,
            host=host,
            action="image.pull",
            args={"reference": _clip(candidate)},
            reason="invalid_image_reference",
            moment=moment,
        )
        raise

    started_monotonic = _monotonic()
    args = {"reference": validated}
    try:
        stream = registry.open_stream(
            host.id, stream_open_frame(OP_DOCKER_PULL, {"reference": validated})
        )
    except AppError as failure:
        await _claim_host_for_audit(session, host)
        await _record_failure(
            session,
            actor=actor,
            host=host,
            action="image.pull",
            args=args,
            error=failure.message,
            moment=moment,
            started_monotonic=started_monotonic,
        )
        raise

    await _claim_host_for_audit(session, host)
    audit_id = await record(
        session,
        actor=actor,
        host=host,
        action="image.pull",
        args=args,
        result=ActionResult.ok.value,
        started_at=moment,
        duration_ms=None,
        now=moment,
    )
    logger.info(
        "image pull started",
        extra={"host_id": host.id, "reference": validated, "audit_id": audit_id},
    )
    return ImagePullSession(
        stream=stream,
        reference=validated,
        audit_id=audit_id,
        started_monotonic=started_monotonic,
    )


@dataclass(slots=True)
class ContainerLogSession:
    """One container log stream and the audit row that owns it.

    :func:`open_container_logs` opens ``docker.logs`` and returns this wrapper so
    the router can relay the handle's frames to the browser socket; the service
    never owns the socket. :meth:`aclose` closes the handle — which tells the agent
    to reap the tail reader — and completes the audit row with the duration, so
    one row covers the whole time the operator watched the container (plan 0.4.3).
    """

    stream: StreamHandle
    container_id: str
    audit_id: int
    tail: int
    follow: bool
    started_monotonic: float
    completed: bool = False

    async def aclose(
        self, reason: str = "client_closed", *, session: AsyncSession | None = None
    ) -> None:
        """Close the stream and complete the audit row, idempotently.

        ``reason`` records how the read ended — the operator closed the drawer, the
        container stopped, the agent went away — and is summarised in the row; the
        outcome stays ``ok``, because the read was authorised and served for as
        long as it lasted. A stream that ends on agent error is described by its
        reason rather than by an ``error`` outcome, which the vocabulary reserves
        for an action that failed.
        """
        await self.stream.aclose()
        if self.completed:
            return
        self.completed = True
        await _finish_audit(
            self.audit_id,
            result=ActionResult.ok.value,
            duration_ms=_elapsed_ms(self.started_monotonic),
            summary=args_summary(
                {
                    "container_id": self.container_id,
                    "follow": self.follow,
                    "reason": reason,
                    "tail": self.tail,
                }
            ),
            session=session,
        )


async def open_container_logs(
    session: AsyncSession,
    host: Host,
    container_id: str,
    *,
    tail: int = CONTAINER_LOG_TAIL_DEFAULT,
    follow: bool = True,
    actor: User,
    now: datetime | None = None,
) -> ContainerLogSession:
    """Open a container's log stream on ``host`` and audit the read.

    The container id goes through the same two gates a lifecycle action does — the
    allowlist's alphabet and length, then presence in *that host's* listing — before
    the ``docker.logs`` frame exists, and a refusal at either gate is recorded as
    ``denied`` and committed before it is raised. ``tail`` is bounded to
    ``CONTAINER_LOG_TAIL_DEFAULT``-``CONTAINER_LOG_TAIL_MAX`` lines so a drawer
    cannot ask the agent to serialise a whole log file, and ``follow`` is a plain
    boolean. A listing or a stream the host cannot answer is recorded as ``error``
    and committed before the error propagates.

    The audit row is opened here, with ``duration_ms`` NULL and the container id,
    tail and follow arguments, and completed by :meth:`ContainerLogSession.aclose`
    when the socket closes: one row per log stream, carrying its duration and no
    path, since the daemon reads the container's log and the control plane names no
    file (plan 0.4.3). The host row is claimed again in the transaction that writes
    that row: a ``host_actions`` row names its host through an ``ON DELETE CASCADE``
    foreign key, so a host deleted while the agent is answering answers
    ``404 not_found`` for the host instead of writing an audit row that has no host
    to name.
    """
    moment = _now(now)
    started_monotonic = _monotonic()
    candidate = container_id if isinstance(container_id, str) else ""
    try:
        validated_id = validate_container_id(candidate)
    except AppError:
        await _claim_host_for_audit(session, host)
        await _deny(
            session,
            actor=actor,
            host=host,
            action="container.logs",
            args={"container_id": _clip(candidate)},
            reason="invalid_container_id",
            moment=moment,
        )
        raise
    bounded_tail = _bounded_tail(tail)
    following = bool(follow)

    try:
        container = await _listed_container(session, host, validated_id, now=moment)
    except AppError as failure:
        await _claim_host_for_audit(session, host)
        await _record_failure(
            session,
            actor=actor,
            host=host,
            action="container.logs",
            args={"container_id": validated_id, "follow": following, "tail": bounded_tail},
            error=failure.message,
            moment=moment,
            started_monotonic=started_monotonic,
        )
        raise
    if container is None:
        await _claim_host_for_audit(session, host)
        await _deny(
            session,
            actor=actor,
            host=host,
            action="container.logs",
            args={"container_id": validated_id, "follow": following, "tail": bounded_tail},
            reason="container_not_on_host",
            moment=moment,
        )
        raise AppError(
            code=ErrorCode.not_found,
            message=_NOT_ON_HOST_RULE,
            status_code=404,
            details={"host_id": host.id},
        )

    args = {"container_id": container.id, "follow": following, "tail": bounded_tail}
    try:
        stream = registry.open_stream(
            host.id,
            stream_open_frame(
                OP_DOCKER_LOGS,
                {"container_id": container.id, "tail": bounded_tail, "follow": following},
            ),
        )
    except AppError as failure:
        await _claim_host_for_audit(session, host)
        await _record_failure(
            session,
            actor=actor,
            host=host,
            action="container.logs",
            args=args,
            error=failure.message,
            moment=moment,
            started_monotonic=started_monotonic,
        )
        raise

    await _claim_host_for_audit(session, host)
    audit_id = await record(
        session,
        actor=actor,
        host=host,
        action="container.logs",
        args=args,
        result=ActionResult.ok.value,
        started_at=moment,
        duration_ms=None,
        now=moment,
    )
    return ContainerLogSession(
        stream=stream,
        container_id=container.id,
        audit_id=audit_id,
        tail=bounded_tail,
        follow=following,
        started_monotonic=started_monotonic,
    )


# ----------------------------------------------------------------------- terminal


@dataclass(slots=True)
class TerminalSession:
    """One open interactive shell on one host (plan 0.4.3, plan 0.4.5).

    ``session_id`` is the ULID the socket path and the ticket both name, so the
    socket at ``/api/v1/terminals/{session_id}`` can be joined by exactly the
    operator the ticket was minted for. ``stream`` is the live PTY stream on the
    host's control channel, and ``audit_id`` is the ``host_actions`` row that is
    completed when the session ends.

    ``ticket`` is the single-use value the creation response carried. It is the one
    bearer credential this module holds, so the field is excluded from the repr and
    nothing here ever logs, serialises or returns it except the creation response
    itself. What an operator types is never stored anywhere on this object: a
    session's record is who, where, how long and why it ended (plan 0.4.3).
    """

    session_id: str
    host_id: str
    user_id: int
    ws_url: str
    ticket: str = field(repr=False)
    expires_at: datetime
    stream: StreamHandle
    started_at: datetime
    last_activity_at: datetime
    cols: int
    rows: int
    audit_id: int
    started_monotonic: float


def _host_session_count(host_id: str) -> int:
    """How many shells ``host_id`` currently has open."""
    return sum(1 for term in _sessions.values() if term.host_id == host_id)


def _pty_max_session_seconds() -> int:
    """The configured hard ceiling on a terminal session's life, in seconds.

    ``PTY_MAX_SESSION_SECONDS`` is only the documented default (8 hours, plan 0.4.3);
    the validated ``settings.pty_max_session_seconds``
    (``FLEETVIEW_PTY_MAX_SESSION_SECONDS``) is what a new session's ``expires_at``
    is computed from, so an operator who lowers or raises the ceiling gets it
    without a code change.
    """
    return get_settings().pty_max_session_seconds


async def open_terminal(
    session: AsyncSession,
    host: Host,
    actor: User,
    cols: int,
    rows: int,
    *,
    now: datetime | None = None,
) -> TerminalSessionResponse:
    """Open an interactive shell on ``host`` and return how to join it.

    Two capabilities are checked before any frame exists. The operator role is
    enforced by the route that calls in (plan 0.4.3 makes a shell an operator
    action) and again here, because this is the module that builds the frame; the
    per-host ceiling is enforced here alone, and the third concurrent session on
    one host is refused with ``conflict`` carrying ``max_sessions``. Each of those
    refusals is recorded as ``denied`` and committed before it is raised, and an
    offline agent or a shell that cannot open is recorded as ``error`` and
    committed the same way.

    The ticket minted for the session is bound to the session id (plan 0.4.5), so
    ``/api/v1/terminals/{session_id}`` cannot be joined by another user who holds
    a valid ticket of their own. The audit row is opened here with the geometry and
    the session id and no keystroke content — nothing an operator types is ever
    recorded — and completed by :func:`close_terminal` with the duration and the
    reason the session ended.

    Both the capacity check and the registration happen under one lock: two
    operators opening a third and fourth session at the same moment must not both
    find a free slot. The lock is held across the ticket mint and the audit write,
    which are short, and no other host's terminal waits on an unrelated host's
    database round trip for longer than that write.

    The host row is claimed again in the transaction that writes the audit row: a
    ``host_actions`` row names its host through an ``ON DELETE CASCADE`` foreign
    key, so a host deleted while the agent is answering answers ``404 not_found``
    for the host instead of writing an audit row that has no host to name.
    """
    moment = _now(now)
    started_monotonic = _monotonic()
    if not _may_open_terminal(actor):
        await _claim_host_for_audit(session, host)
        await _deny(
            session,
            actor=actor,
            host=host,
            action="terminal.session",
            args={"cols": cols, "rows": rows},
            reason="insufficient_role",
            moment=moment,
        )
        raise AppError(code=ErrorCode.forbidden, message=_OPERATOR_RULE, status_code=403)
    cols_value = _geometry(cols, low=PTY_MIN_COLS, high=PTY_MAX_COLS)
    rows_value = _geometry(rows, low=PTY_MIN_ROWS, high=PTY_MAX_ROWS)

    async with _sessions_lock():
        if _host_session_count(host.id) >= PTY_MAX_SESSIONS_PER_HOST:
            await _claim_host_for_audit(session, host)
            await _deny(
                session,
                actor=actor,
                host=host,
                action="terminal.session",
                args={"cols": cols_value, "rows": rows_value},
                reason="session_limit_reached",
                moment=moment,
            )
            raise AppError(
                code=ErrorCode.conflict,
                message=_LIMIT_RULE,
                status_code=409,
                details={"max_sessions": PTY_MAX_SESSIONS_PER_HOST},
            )
        if not registry.is_connected(host.id):
            await _claim_host_for_audit(session, host)
            await _record_failure(
                session,
                actor=actor,
                host=host,
                action="terminal.session",
                args={"cols": cols_value, "rows": rows_value},
                error=_AGENT_OFFLINE_RULE,
                moment=moment,
                started_monotonic=started_monotonic,
            )
            raise AppError(
                code=ErrorCode.agent_offline,
                message=_AGENT_OFFLINE_RULE,
                status_code=503,
                details={"host_id": host.id},
            )

        session_id = new_ulid(now=moment)
        # The resource is `stream` (the dashboard socket vocabulary has no
        # terminal-specific member); the session binding below is what keeps
        # another user's ticket from joining this shell, and the operator role
        # gate above is what keeps a viewer from opening one at all.
        ticket = await tickets.mint(
            actor.id,
            TicketResource.stream,
            role=actor.role,
            params={"session_id": session_id},
            session_id=session_id,
            now=moment,
        )
        ws_url = f"/api/v1/terminals/{session_id}"
        expires_at = moment + timedelta(seconds=_pty_max_session_seconds())
        args = {"cols": cols_value, "rows": rows_value, "session_id": session_id}
        try:
            stream = registry.open_stream(
                host.id,
                stream_open_frame(
                    OP_PTY_OPEN,
                    {"session_id": session_id, "cols": cols_value, "rows": rows_value},
                ),
            )
        except AppError as failure:
            # The ticket is worth nothing once the shell it was minted for never
            # opened, so it is dropped rather than left to expire on its own.
            await tickets.revoke_for_session(session_id)
            await _claim_host_for_audit(session, host)
            await _record_failure(
                session,
                actor=actor,
                host=host,
                action="terminal.session",
                args=args,
                error=failure.message,
                moment=moment,
                started_monotonic=started_monotonic,
            )
            raise

        await _claim_host_for_audit(session, host)
        audit_id = await record(
            session,
            actor=actor,
            host=host,
            action="terminal.session",
            args=args,
            result=ActionResult.ok.value,
            started_at=moment,
            duration_ms=None,
            now=moment,
        )
        _sessions[session_id] = TerminalSession(
            session_id=session_id,
            host_id=host.id,
            user_id=actor.id,
            ws_url=ws_url,
            ticket=ticket.value,
            expires_at=expires_at,
            stream=stream,
            started_at=moment,
            last_activity_at=moment,
            cols=cols_value,
            rows=rows_value,
            audit_id=audit_id,
            started_monotonic=started_monotonic,
        )

    logger.info(
        "terminal session opened",
        extra={
            "session_id": session_id,
            "host_id": host.id,
            "user_id": actor.id,
            "audit_id": audit_id,
        },
    )
    return TerminalSessionResponse(
        session_id=session_id,
        ws_url=ws_url,
        ticket=ticket.value,
        expires_at=expires_at,
    )


async def terminal_input(session_id: str, data: str) -> None:
    """Send one chunk of an operator's keystrokes to a session's PTY.

    The text travels as a ``pty.input`` operation on the session's own stream and goes
    only into the PTY's stdin: it never becomes a command line, a file path or a shell
    argument, and it is never logged or stored anywhere (plan 0.4.3). The session lookup
    raises ``not_found`` for an unknown id, so a frame racing a close is a refusal here
    rather than a frame addressed to a stream the agent no longer holds; a stream that
    has closed raises ``agent_offline`` from the handle. ``data`` must be text: any
    other type is refused ``400 validation_error`` before a frame exists.
    """
    term = session(session_id)
    if not isinstance(data, str):
        raise AppError(code=ErrorCode.validation_error, message=_INPUT_RULE, status_code=400)
    await term.stream.send_control(OP_PTY_INPUT, {"data": data})


async def terminal_resize(session_id: str, cols: int, rows: int) -> None:
    """Send a new terminal geometry to a session's PTY as one ``pty.resize`` operation.

    Both dimensions pass through the same range check the PTY is opened with (cols
    20-500, rows 5-200), so a resize frame cannot hand the agent a window-size ioctl it
    would refuse; an out-of-range or non-integer value is ``400 validation_error`` and
    nothing is sent. An unknown session is ``not_found``.
    """
    term = session(session_id)
    cols_value = _geometry(cols, low=PTY_MIN_COLS, high=PTY_MAX_COLS)
    rows_value = _geometry(rows, low=PTY_MIN_ROWS, high=PTY_MAX_ROWS)
    await term.stream.send_control(OP_PTY_RESIZE, {"cols": cols_value, "rows": rows_value})


def touch(session_id: str, *, now: datetime | None = None) -> None:
    """Record activity on a terminal session so the idle reaper leaves it alone.

    Called by the terminal socket's loop for every frame in either direction. An
    unknown session is a no-op rather than an error: an input frame racing a close
    is normal, and it has nothing to touch.
    """
    term = _sessions.get(session_id)
    if term is None:
        return
    term.last_activity_at = _now(now)


def is_idle(session_id: str, *, now: datetime | None = None) -> bool:
    """Whether the session has reached its idle timeout or its hard maximum.

    True once the session has been silent for ``PTY_IDLE_TIMEOUT_SECONDS`` or has
    arrived at its ``expires_at``, whichever comes first — the two limits the
    reaper and the socket loop both act on. An unknown session is not idle: it is
    gone, and :func:`close_terminal` on it is a no-op anyway.
    """
    term = _sessions.get(session_id)
    if term is None:
        return False
    moment = _now(now)
    return moment >= term.expires_at or moment - term.last_activity_at >= timedelta(
        seconds=PTY_IDLE_TIMEOUT_SECONDS
    )


def session(session_id: str) -> TerminalSession:
    """Return the open terminal session ``session_id``, or raise ``not_found``."""
    term = _sessions.get(session_id)
    if term is None:
        raise AppError(
            code=ErrorCode.not_found,
            message=_MISSING_SESSION_RULE,
            status_code=404,
        )
    return term


def sessions_for_host(host_id: str) -> list[TerminalSession]:
    """Every open terminal session on ``host_id``, oldest first."""
    return sorted(
        (term for term in _sessions.values() if term.host_id == host_id),
        key=lambda term: (term.started_at, term.session_id),
    )


async def close_terminal(
    session_id: str,
    reason: str = "client_closed",
    *,
    now: datetime | None = None,
    session: AsyncSession | None = None,
) -> None:
    """Close one terminal session and complete its audit row (plan 0.4.3, 0.4.5).

    The session leaves :data:`_sessions` before anything is awaited, so the second
    close of one session — a browser closing its socket twice, or the idle reaper
    racing the client — is a no-op rather than a second stream close and a second
    audit write.

    The agent is told to close the shell by the enumerated ``pty.close`` operation,
    which :meth:`app.agent_hub.registry.StreamHandle.aclose` sends on the PTY's stream
    id and which the agent answers by sending SIGHUP to the shell's process group. The
    close travels on a request frame, because the channel has no stream-close frame
    type and no generic close operation — plan 0.4.3 enumerates the host action
    surface — and it carries no free text: the reason travels in the audit row.

    ``session`` is the caller's transaction when it still has one; without it the
    audit row is completed in a transaction of this call's own. ``now`` is accepted
    for symmetry with the other entry points and is validated; the closing instant
    is not stored, and the duration is measured on the monotonic clock.
    """
    term = _sessions.pop(session_id, None)
    if term is None:
        return
    _now(now)
    logger.info(
        "terminal session closed",
        extra={
            "session_id": term.session_id,
            "host_id": term.host_id,
            "user_id": term.user_id,
            "reason": reason,
        },
    )
    await term.stream.aclose()
    await _finish_audit(
        term.audit_id,
        result=ActionResult.ok.value,
        duration_ms=_elapsed_ms(term.started_monotonic),
        summary=args_summary(
            {
                "cols": term.cols,
                "reason": reason,
                "rows": term.rows,
                "session_id": term.session_id,
            }
        ),
        session=session,
    )


async def reap_idle_terminals(
    *, now: datetime | None = None, session: AsyncSession | None = None
) -> list[str]:
    """Close every idle or expired terminal session; return the ids closed.

    Wire this to the scheduler's tick or to the terminal socket loop — it is never
    started at import, and nothing depends on it running: when this process
    restarts, its sessions are gone and the agent reaps each orphaned PTY within
    ``PTY_REAP_SECONDS`` on its own (plan 0.4.5). This is the courtesy that ends
    the shell, and writes the audit row, while the process is still alive.

    A session past its hard maximum is closed as ``session_expired`` and one that
    merely went quiet as ``idle_timeout``, so the trail says which limit applied.
    """
    moment = _now(now)
    closed: list[str] = []
    for term in list(_sessions.values()):
        if not is_idle(term.session_id, now=moment):
            continue
        reason = "session_expired" if moment >= term.expires_at else "idle_timeout"
        await close_terminal(term.session_id, reason, now=moment, session=session)
        closed.append(term.session_id)
    return closed


async def close_all_terminals(
    *, now: datetime | None = None, session: AsyncSession | None = None
) -> int:
    """Close every terminal session, as the lifespan shutdown does; return the count.

    Each session is closed with ``backend_restarted`` so its audit row says why the
    shell ended, and every open stream is released before the process stops. A
    session whose row cannot be completed is logged and skipped rather than
    allowed to hold the shutdown.
    """
    moment = _now(now)
    doomed = list(_sessions)
    for session_id in doomed:
        await close_terminal(session_id, "backend_restarted", now=moment, session=session)
    return len(doomed)


# ------------------------------------------------------------------- on-demand probe


async def _host_check_ids(session: AsyncSession, host: Host, requested: Sequence[int]) -> list[int]:
    """Return ``requested`` once every id is confirmed to name a check on ``host``.

    The agent answers ``probe.run`` over the checks the control plane pushed to it
    in its last ``config.sync`` — the ids are ``str(service_checks.id)`` — and
    refuses a request whose ids match none of them with ``invalid_payload``. An id
    naming another host's check, or no check at all, is the operator's mistake to
    be told about here as ``404`` before any frame exists, not the agent's error to
    relay. Duplicates are collapsed keeping the first occurrence, so a check is
    never run twice by one request.
    """
    wanted = list(dict.fromkeys(requested))
    if not wanted:
        return []
    found = set(
        (
            await session.execute(
                select(ServiceCheck.id).where(
                    ServiceCheck.host_id == host.id,
                    ServiceCheck.id.in_(wanted),
                )
            )
        )
        .scalars()
        .all()
    )
    missing = [check_id for check_id in wanted if check_id not in found]
    if missing:
        raise AppError(
            code=ErrorCode.not_found,
            message=_CHECK_NOT_FOUND_RULE,
            status_code=404,
            details={"host_id": host.id, "check_ids": missing},
        )
    return wanted


def _probe_results(payload: Mapping[str, Any]) -> list[ServiceProbeResult]:
    """Return the probe results of a ``probe.run`` answer, refusing anything malformed.

    One unreadable entry fails the whole answer rather than being dropped: a probe
    list that silently omits the check that is down is worse than a surface that
    says the host answered something unusable — the rule :func:`_parse_container_list`
    follows for a container listing.
    """
    entries = payload.get("results")
    if not isinstance(entries, list):
        raise _agent_error(_MALFORMED_PROBE_RULE)
    results: list[ServiceProbeResult] = []
    for entry in entries:
        if not isinstance(entry, Mapping):
            raise _agent_error(_MALFORMED_PROBE_RULE)
        try:
            results.append(ServiceProbeResult.model_validate(dict(entry)))
        except ValidationError as error:
            raise _agent_error(_MALFORMED_PROBE_RULE) from error
    return results


async def probe_host(
    session: AsyncSession,
    host: Host,
    *,
    check_ids: Sequence[int] = (),
) -> list[ServiceProbeResult]:
    """Run ``host``'s configured service checks now and answer what each found.

    The on-demand ``probe.run`` plan 0.4.3 gives the agent and plan 0.7.5 gives the
    host Services screen. ``check_ids`` names administrator-defined checks of this
    host; an empty sequence asks for every check the host is configured with, which
    the agent reads from an empty ``check_ids`` in the payload. Every requested id
    is confirmed against the host's own ``service_checks`` rows first, so another
    host's check never travels to this host and an unknown one is ``404`` before a
    frame exists.

    The lookup is the only store work this call does, and its transaction is
    released before the request frame is sent: the probe can wait up to
    ``PROBE_TIMEOUT`` on a host whose checks are slow, and the connection pool is
    small enough (plan 0.7.1) that one request holding a connection
    idle-in-transaction across that wait would starve others.

    No ``host_actions`` row is written: plan 0.4.3 gives the probe "no per-probe
    audit row". ``agent_offline`` (503) and an agent's own refusal (``agent_error``
    502) propagate from the registry unchanged, and an answer whose ``results`` is
    not a list of valid :class:`ServiceProbeResult` entries is answered as a
    malformed answer (``agent_error`` 502) rather than an empty result list.
    """
    requested = await _host_check_ids(session, host, check_ids)
    if requested:
        # Release the read-only lookup transaction before the agent round trip: the
        # connection pool's checkout timeout is ten seconds (app.db.session) and this
        # wait can last PROBE_TIMEOUT, so a held connection would stall the pool.
        await session.commit()
    frame = request_frame(OP_PROBE_RUN, {"check_ids": [str(check_id) for check_id in requested]})
    answer = await registry.request(host.id, frame, timeout=PROBE_TIMEOUT)
    return _probe_results(answer.payload)


# ---------------------------------------------------------------- log backfill read


def _backfill_window(from_offset: int, limit_lines: int | None) -> tuple[int, int]:
    """Return the effective ``(from_offset, limit_lines)`` of one backfill request.

    ``from_offset`` is floored at 0 and ``limit_lines`` clamped to
    ``LOG_BACKFILL_MAX_LINES`` — the agent's own ceiling — with 0 meaning the window
    is bounded by that ceiling rather than by the caller. Nothing here is refused: a
    caller that asked for more lines than the bound gets the bound, which is what the
    agent itself does with the bounds it receives (agent/internal/channel/logs.go).

    ``limit_lines`` is an ``int`` rather than an optional one because 0 is exactly
    what the wire and the audit row mean by "the agent's ceiling": the payload omits
    the key and the audit summary reads ``limit_lines=0``.
    """
    offset = max(0, from_offset)
    if limit_lines is None or limit_lines <= 0:
        return offset, 0
    return offset, min(LOG_BACKFILL_MAX_LINES, int(limit_lines))


def _backfill_line(payload: Mapping[str, Any]) -> LogBackfillLine:
    """Return one backfill line validated from a ``stream.data`` frame's payload.

    The agent streams the tailer's own line JSON — ``seq``, ``ts``, ``level``,
    ``message`` — one frame per line. A frame that does not validate is a malformed
    answer rather than a line to invent: a line the product cannot read is refused
    the same way a malformed probe result is, so a caller never receives a
    half-decoded window and believes it complete.
    """
    try:
        return LogBackfillLine.model_validate(dict(payload))
    except ValidationError as error:
        raise _agent_error(_MALFORMED_BACKFILL_RULE) from error


async def read_log_backfill(
    session: AsyncSession,
    host: Host,
    *,
    source_id: int,
    actor: User,
    from_offset: int = 0,
    limit_lines: int | None = None,
    now: datetime | None = None,
) -> LogBackfillResponse:
    """Read one window of a configured log source's file through the agent's ``logs.read``.

    The operator-initiated backfill plan 0.4.3 names and plan 0.7.5 gives the host
    Logs screen as "backfill a window". The source must be one this host configured
    and enabled: the agent knows only the sources the last ``config.sync`` pushed,
    and an enabled one is exactly what that push carries, so a source belonging to
    another host or a disabled one is ``404`` here — audited ``denied`` — before any
    frame exists. A source id never becomes a path: the payload carries the decimal
    id, the byte offset and the line bound alone, and the agent re-checks the
    stored path against the host's own ``allowed_roots`` before opening the file.

    The lookup is released before the stream is opened — the read can take up to
    ``LOG_BACKFILL_TIMEOUT`` and the pool is small — and every outcome writes one
    ``host_actions`` row with the ``logs.read`` verb plan 0.4.3 reserves for backfill
    reads. The host row is claimed again in the transaction that writes that row: a
    ``host_actions`` row names its host through an ``ON DELETE CASCADE`` foreign key,
    so a host deleted while the agent is answering answers ``404 not_found`` for the
    host instead of writing an audit row that has no host to name.

    * a source this host does not have, or has disabled, records ``denied`` and
      raises ``404 not_found`` (committed before the error, like every other refusal
      in this module);
    * an offline host, a stream ``stream.error`` the agent sent (for example
      ``unknown_source``), a malformed line frame and a stream that outlives
      ``LOG_BACKFILL_TIMEOUT`` each record ``error`` with the duration so far and
      commit it before the failure propagates;
    * a complete read records ``ok`` with the duration, in the caller's transaction —
      the router commits it, as the container routes commit theirs.

    The audit arguments are the source id, the effective offset and the effective
    line bound: no path and no line content ever reaches the trail. The lines are
    returned to the caller and not inserted into ``log_entries`` — the table has no
    dedupe key, so re-inserting a window the tailer already shipped would duplicate
    it, and ``logs.read`` is a read.
    """
    moment = _now(now)
    started_monotonic = _monotonic()
    offset, limit = _backfill_window(from_offset, limit_lines)
    args: dict[str, Any] = {
        "source_id": source_id,
        "from_offset": offset,
        "limit_lines": limit,
    }
    source = (
        await session.execute(
            select(LogSource.id).where(
                LogSource.id == source_id,
                LogSource.host_id == host.id,
                LogSource.enabled.is_(True),
            )
        )
    ).scalar_one_or_none()
    if source is None:
        await _claim_host_for_audit(session, host)
        await _deny(
            session,
            actor=actor,
            host=host,
            action=_LOG_READ_ACTION,
            args=args,
            reason=_LOG_SOURCE_NOT_FOUND_RULE,
            moment=moment,
        )
        raise AppError(
            code=ErrorCode.not_found,
            message=_LOG_SOURCE_NOT_FOUND_RULE,
            status_code=404,
            details={"host_id": host.id, "source_id": source_id},
        )
    # Release the read-only lookup transaction before the agent round trip: the
    # stream can take up to LOG_BACKFILL_TIMEOUT and the pool's checkout timeout is
    # ten seconds, so the lookup must not hold a connection idle-in-transaction
    # across it.
    await session.commit()

    payload: dict[str, Any] = {"source_id": str(source_id), "from_offset": offset}
    if limit:
        payload["limit_lines"] = limit
    try:
        handle = registry.open_stream(host.id, stream_open_frame(OP_LOGS_READ, payload))
    except AppError as error:
        await _claim_host_for_audit(session, host)
        await _record_failure(
            session,
            actor=actor,
            host=host,
            action=_LOG_READ_ACTION,
            args=args,
            error=error.message,
            moment=moment,
            started_monotonic=started_monotonic,
        )
        raise

    lines: list[LogBackfillLine] = []
    try:
        async with asyncio.timeout(LOG_BACKFILL_TIMEOUT):
            while True:
                frame = await handle.recv()
                if frame is None:
                    break
                # One ``stream.data`` frame is one line; any other frame the stream
                # carries is not a line and is skipped rather than invented into one,
                # the rule the container-log relay applies.
                if frame.type is not FrameType.STREAM_DATA:
                    continue
                lines.append(_backfill_line(frame.payload))
    except TimeoutError as error:
        await _claim_host_for_audit(session, host)
        await _record_failure(
            session,
            actor=actor,
            host=host,
            action=_LOG_READ_ACTION,
            args=args,
            error=_BACKFILL_TIMEOUT_RULE,
            moment=moment,
            started_monotonic=started_monotonic,
        )
        raise _agent_error(_BACKFILL_TIMEOUT_RULE) from error
    except AppError as error:
        await _claim_host_for_audit(session, host)
        await _record_failure(
            session,
            actor=actor,
            host=host,
            action=_LOG_READ_ACTION,
            args=args,
            error=error.message,
            moment=moment,
            started_monotonic=started_monotonic,
        )
        raise
    finally:
        # A stream that ended cleanly has already released its handle; one that was
        # abandoned (a timeout, an agent error, a malformed frame) is closed here so
        # the agent stops reading the file and the handle leaves the connection.
        await handle.aclose()

    await _claim_host_for_audit(session, host)
    await record(
        session,
        actor=actor,
        host=host,
        action=_LOG_READ_ACTION,
        args=args,
        result=ActionResult.ok.value,
        started_at=moment,
        duration_ms=_elapsed_ms(started_monotonic),
        now=moment,
    )
    return LogBackfillResponse(
        source_id=source_id,
        lines=lines,
        count=len(lines),
        dropped=handle.dropped,
    )
