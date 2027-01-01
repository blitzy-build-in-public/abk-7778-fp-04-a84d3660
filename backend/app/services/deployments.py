"""Deploy and rollback orchestration over a host's control channel (plan 0.7.1).

A deployment moves a host's checkout to a commit and restarts the service that runs
from it (plan 0.4.3). This module is the control plane's whole part in that: it
validates the request, records the ``deployments`` row, sends one typed frame to the
host's agent, relays the agent's streamed output to whoever is watching, and records
the outcome. **It never runs anything on a host.** There is no subprocess, no shell,
no ``git`` and no path in any frame: a request names a configured
``deployment_targets`` row and a revision that passed the allowlist, and the agent
resolves the repository path, the unit and the argv from its own configuration and
re-validates every value against it (plan 0.4.3). A later change that "helpfully"
adds a ``git pull`` here would move host privilege into the control plane and break
the trust boundary the plan draws.

Three decisions shape everything below.

*Idempotency lives in* ``job_runs``. ``deployments`` has no request-id column
(plan 0.7.2), so a request id is recorded as ``job_runs(job='deployment',
run_key=<request_id>)`` whose ``result`` is the decimal id of the deployment it
created. Repeating a request returns the deployment already recorded and sends no
second frame, which is what makes a retried click unable to restart a service twice
(plan 0.4.2). The key is claimed inside a savepoint so a concurrent duplicate fails
on the unique constraint and takes the same existing-deployment path.

*A rollback is a new row.* It names the commits it reverses — its ``from_sha`` is
the reversed deployment's ``to_sha`` — and the deployment it reverses keeps its own
record untouched (plan 0.7.2, plan 0.4.8). The record of what ran where stays
append-only, and a failed run leaves its previous commit as the rollback target.

*The work outlives the request.* The HTTP path creates the row, commits it and
returns; the run itself is one asyncio task with its own session
(``app.db.session.session_scope``), because a deployment takes seconds to minutes
and the request that started it is long gone by the time it ends. Progress is pushed
over the realtime hub on ``deploy:<deployment_id>`` (the lifecycle
``deployment.status`` transitions) and over the in-process broadcast ``stream()``
reads (the streamed lines and the terminal frame), with the plan's 10-second poll as
the client's fallback (plan 0.4.5). That broadcast opens with the run rather than
with its first reader and keeps a bounded tail of the lines the run has printed, so
a progress socket that attaches mid-run is replayed what it missed before the live
frames follow.

Both rows this module commits are committed deliberately: the deployment before its
task is created, and the failed row an offline host leaves behind before the
``agent_offline`` refusal is raised. The request-scoped session
(``app.db.session.get_session``) never commits on its own and rolls back on an
exception, so a row a background task or an operator after a refusal must still see
has to be durable here — the same boundary ``app.api.deps`` commits the agent-token
revocation at. A refusal's ``denied`` audit row is committed for the same reason: a
trail that rolled back with the request would show no evidence the gate held.

One envelope type is published to the realtime hub on ``deploy:<deployment_id>``:
``deployment.status`` for the lifecycle transitions the plan names — one of the eight
types the dashboard stream carries (plan 0.4.5). A streamed line is not one of those
eight and never reaches the hub: it travels to its reader only over the deployment
progress socket ``WS /api/v1/deployments/{id}/stream``, which reads the same
in-process broadcast :func:`stream` does (plan 0.7.3).

State in this module is single-process by design (plan 0.9.2): the running tasks
and the per-deployment broadcast live in this process's memory, the same assumption
the agent channel registry and the realtime hub make. A second backend replica would
hold its own runs and its own subscribers; making this shared starts with making the
channel registry shared, which the plan puts out of scope rather than half-solving.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import re
import time
from collections import OrderedDict, deque
from collections.abc import AsyncIterator, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final, Literal, NoReturn

from pydantic import ValidationError
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.agent_hub.protocol import (
    OP_DEPLOY_ROLLBACK,
    OP_DEPLOY_RUN,
    Frame,
    stream_open_frame,
)
from app.agent_hub.registry import registry
from app.db.models import (
    ActionResult,
    Deployment,
    DeploymentKind,
    DeploymentStatus,
    DeploymentTarget,
    Host,
    HostAction,
    JobRun,
    User,
)
from app.db.session import session_scope
from app.schemas.common import AppError, ErrorCode
from app.schemas.deployments import (
    DeploymentAccepted,
    DeploymentCreate,
    DeploymentRead,
    DeploymentStreamFrame,
    RollbackResponse,
)
from app.schemas.deployments import DeploymentStatus as DeploymentStatusText
from app.security.allowlist import validate_revision
from app.services import realtime
from app.services.audit import record, record_denied
from app.settings import redact

__all__ = [
    "DEPLOY_ROLLBACK",
    "DEPLOY_RUN",
    "JOB_NAME",
    "MAX_EXCERPT_CHARS",
    "STREAM_QUEUE_MAX",
    "cancel_all",
    "list_deployments",
    "reset_deployments_state",
    "rollback",
    "rollback_request_id",
    "rollback_target",
    "running_deployments",
    "start_deploy",
    "stream",
]

logger = logging.getLogger(__name__)

# --------------------------------------------------------------------------- frames
#
# The two operations this module puts on a host's control channel (plan 0.4.3),
# named from the protocol's own allowlist so the two cannot drift apart. A deploy and
# a rollback open a stream the agent feeds with output lines and ends with a result.
# When the control plane gives up on one early it sends nothing generic, because the
# host action surface plan 0.4.3 enumerates has no such operation: the stream's
# keepalive stops and the agent's 30-second orphan reaper ends it (plan 0.4.5). The
# payloads carry a target id, a revision and a request id and nothing else — never
# the repository path, the unit, the compose file or any text a shell could read.
DEPLOY_RUN: Final[str] = OP_DEPLOY_RUN
DEPLOY_ROLLBACK: Final[str] = OP_DEPLOY_ROLLBACK

# --------------------------------------------------------------------------- limits
#
# The deployment's full output is not stored (plan 0.4.2, plan 0.7.2): what the row
# keeps is this many characters of the *tail*, because the interesting line of a
# failed build is the last one. The bound is the read contract's own
# (``app.schemas.deployments.MAX_OUTPUT_EXCERPT_LENGTH``), so a stored excerpt always
# validates back through ``DeploymentRead``.
MAX_EXCERPT_CHARS: Final[int] = 8192

# The idempotency record's job name (plan 0.7.2): ``job_runs.job='deployment'`` with
# ``run_key`` the request id and ``result`` the deployment id it created.
JOB_NAME: Final[str] = "deployment"

# How many frames one attached ``stream()`` may hold unread (plan 0.4.5's bounded
# buffering). A slow browser loses its oldest frames, is told how many, and the
# process's memory does not follow its reading speed.
STREAM_QUEUE_MAX: Final[int] = 1_000

# One published output line is cut here. A frame is at most 256 KB on the wire (the
# protocol's own cap), and a thousand of those per subscriber would be a quarter of a
# gigabyte; 4 096 characters is more than any single line of build output an operator
# reads and keeps a full queue at a few megabytes.
_MAX_LINE_CHARS: Final[int] = 4_096

# An agent's or an exception's error text becomes an operator-facing message and a
# column value; it is cut to the same length the registry and the action service use.
_MAX_ERROR_CHARS: Final[int] = 300

# An argument is clipped before it is digested into the audit trail, so a 100 KB
# string cannot make the digest depend on its tail (app.services.audit caps the
# rendered value at 64 characters as well).
_MAX_ARG_CHARS: Final[int] = 64

# Page bounds of :func:`list_deployments`: an unbounded page would let one request pull the
# 180-day history, and a zero or negative limit has no meaning. A page size outside this
# window is refused rather than resized to the nearest bound, the rule ``GET /api/v1/logs``
# applies at its ``limit`` query parameter: a caller that asked for 1,000 rows must not be
# handed 500 as if it had asked for them.
_MIN_LIMIT: Final[int] = 1
_MAX_LIMIT: Final[int] = 500
_DEFAULT_LIMIT: Final[int] = 100

# At most this many per-deployment broadcasts are kept. A closed one holds its output
# tail and its terminal frame, and evicting it is harmless: a late subscriber reads
# both from the deployment row. The cap exists so a long-running process that starts
# deployments forever cannot grow its memory without limit.
_MAX_CHANNELS: Final[int] = 512

# The largest value a PostgreSQL bigint column holds, used to read the deployment id
# back out of ``job_runs.result`` without letting a long digit string reach the
# interpreter's int-string conversion limit.
_MAX_BIGINT: Final[int] = 2**63 - 1
_MAX_BIGINT_DIGITS: Final[int] = len(str(_MAX_BIGINT))

# A resolved commit sha in the spelling ``deployments.from_sha_hex`` and
# ``to_sha_hex`` require: 40 lower-case hex characters. An agent answer carrying
# anything else is a malformed answer, not a sha.
_SHA_HEX_RE: Final[re.Pattern[str]] = re.compile(r"^[0-9a-f]{40}$")

# The three statuses of the read contract, as a set for membership tests.
_STATUSES: Final[frozenset[str]] = frozenset(member.value for member in DeploymentStatus)

# The status a deployment row holds once nothing is running it any more.
_TERMINAL_STATUSES: Final[tuple[str, ...]] = (
    DeploymentStatus.succeeded.value,
    DeploymentStatus.failed.value,
)

# The audit verbs this module records (both are in ``app.services.audit.KNOWN_ACTIONS``).
_ACTION_DEPLOY: Final[str] = "deploy.run"
_ACTION_ROLLBACK: Final[str] = "deploy.rollback"

# The refusal reasons recorded as the audit row's redacted error text. They are rule
# statements rather than formatted values: a rejected request may itself carry a
# secret-shaped string, and these travel into the response and the trail.
_REASON_INVALID_REVISION: Final[str] = "invalid_revision"
_REASON_INVALID_REQUEST: Final[str] = "invalid_request"
_REASON_TARGET_NOT_ON_HOST: Final[str] = "target_not_on_host"
_REASON_AGENT_OFFLINE: Final[str] = "agent_offline"
_REASON_NO_PREVIOUS_REVISION: Final[str] = "no_previous_revision"

# The rule statements this module raises. Each names the rule that failed and
# interpolates nothing the caller sent.
_REF_RULE: Final[str] = "a deployment request needs a valid host, target, revision and request id"

# The prefix of the idempotency key the service derives for a bodyless rollback
# (:func:`rollback_request_id`), and the stand-in key used only to validate the ids of
# such a call: a value the request-id rule accepts, standing where the derived key sits.
_ROLLBACK_KEY_PREFIX: Final[str] = "rollback:"
_STAND_IN_KEY: Final[str] = "0" * 26
_TARGET_NOT_ON_HOST_RULE: Final[str] = "deployment target does not belong to this host"
_NO_PREVIOUS_REVISION_RULE: Final[str] = "no previous revision recorded"
_AGENT_OFFLINE_RULE: Final[str] = "agent offline"
_RUN_KEY_CONFLICT_RULE: Final[str] = "request_id is already recorded against another deployment"
_MALFORMED_SHA_RULE: Final[str] = "agent reported a malformed commit sha"
_NO_TERMINAL_RULE: Final[str] = "agent ended the deployment stream without a result"
_FAILED_RULE: Final[str] = "the deployment failed"
_UNEXPECTED_RULE: Final[str] = "the deployment could not be completed"
_INTERRUPTED_RULE: Final[str] = (
    "deployment interrupted: the control plane restarted while the run was in flight"
)
_SHUTDOWN_RULE: Final[str] = "deployment cancelled on shutdown"
_STATUS_RULE: Final[str] = "status must be one of running, succeeded or failed"
_LIMIT_RULE: Final[str] = "limit must be an integer"
_LIMIT_RANGE_RULE: Final[str] = "limit must be between 1 and 500"
_RANGE_RULE: Final[str] = "start must not be after stop"
_MOMENT_RULE: Final[str] = "timestamps must be timezone-aware"
_NOT_FOUND_RULE: Final[str] = "deployment not found"


# ------------------------------------------------------------------- module state
#
# Single-process by design (plan 0.9.2), like the agent channel registry and the
# realtime hub: a run is a task on this process's loop and its progress stream is a
# broadcast in this process's memory.

# Every deployment whose run is in flight, keyed by the deployment id, so a shutdown
# hook can see and cancel it and a late ``stream()`` can tell a live run from one this
# process inherited after a restart (plan 0.7.4, plan 0.4.5).
_tasks: dict[int, asyncio.Task[None]] = {}

# The per-deployment frame broadcasts of the runs this process is driving, each with
# the bounded tail of the lines it has published, plus the closed ones a subscriber
# still has to be told about. Bounded, and closed entries are evicted first: a late
# subscriber reads the excerpt and the terminal state from the row.
_channels: OrderedDict[int, _Channel] = OrderedDict()


# ------------------------------------------------------------------ small helpers


def _utc_now() -> datetime:
    """Return the current time in UTC.

    A seam rather than a call: the execution task is not handed a clock, and a test
    that asserts on ``finished_at`` patches this instead of sleeping.
    """
    return datetime.now(tz=UTC)


def _now(moment: datetime | None) -> datetime:
    """Return ``moment`` or the current time, normalised to UTC.

    A naive datetime is refused rather than read as local time, the rule every
    timestamp in the control plane follows (plan 0.7.2): the columns are
    ``TIMESTAMP WITH TIME ZONE`` and a naive value would land hours away from the
    instant the caller meant.
    """
    value = _utc_now() if moment is None else moment
    if value.tzinfo is None or value.utcoffset() is None:
        raise AppError(code=ErrorCode.validation_error, message=_MOMENT_RULE, status_code=400)
    return value.astimezone(UTC)


def _monotonic() -> float:
    """Return the process's monotonic clock, in seconds.

    Durations are measured on this clock rather than on wall time: a backward clock
    step cannot shorten a run's recorded duration. Tests patch this to make a duration
    exact.
    """
    return time.monotonic()


def _elapsed_ms(started_monotonic: float | None) -> int:
    """Return whole milliseconds since ``started_monotonic``, floored at zero.

    ``None`` means the run's start was not recorded, which happens only for a task
    started by a caller that passed no clock; the audit row is then completed with a
    zero duration rather than with the age of a clock that was never read.
    """
    if started_monotonic is None:
        return 0
    return max(0, int((_monotonic() - started_monotonic) * 1000))


def _clip(value: str) -> str:
    """Bound a value before it is digested into the audit trail."""
    return value[:_MAX_ARG_CHARS]


def _tail(text: str, limit: int = MAX_EXCERPT_CHARS) -> str:
    """Return the last ``limit`` characters of ``text``."""
    if len(text) <= limit:
        return text
    return text[-limit:]


def _excerpt_lines(excerpt: str | None) -> Iterator[str]:
    """Yield the stored excerpt's lines, and nothing for a run that stored none."""
    if not excerpt:
        return
    yield from excerpt.split("\n")


def _status_text(value: str) -> DeploymentStatusText:
    """Return ``value`` as the read contract's status literal, else raise.

    The status is a ``str`` column in Python; the response models take a ``Literal``,
    so the narrowing happens once here — at construction, through an explicit check —
    instead of at every call site with a cast.
    """
    if value == DeploymentStatus.running.value:
        return "running"
    if value == DeploymentStatus.succeeded.value:
        return "succeeded"
    if value == DeploymentStatus.failed.value:
        return "failed"
    raise AppError(
        code=ErrorCode.internal_error,
        message=_STATUS_RULE,
        status_code=500,
        details={"status": value},
    )


def _deploy_topic(deployment_id: int) -> str:
    """Return the realtime topic one deployment's progress is published on."""
    return f"{realtime.DEPLOY_TOPIC_PREFIX}{deployment_id}"


def _dropped_notice(dropped: int) -> str:
    """Return the output line that tells a reader how many frames it never saw."""
    return f"[fleetview] {dropped} output lines dropped: this stream fell behind"


def _non_empty_text(value: object) -> str | None:
    """Return ``value`` when it is a string with something in it, else ``None``.

    A blank string is treated as absent: the agent omits a field it has no value for,
    and an empty one means the same thing to every caller here.
    """
    if not isinstance(value, str) or not value.strip():
        return None
    return value


def _payload_text(payload: Mapping[str, Any], key: str) -> str | None:
    """Return the non-empty string ``payload[key]``, or ``None`` when it is absent."""
    return _non_empty_text(payload.get(key))


def _payload_line(payload: Mapping[str, Any]) -> str | None:
    """Return one output line of the agent's stream, preserving its whitespace.

    Unlike every other field here a line is *not* stripped and an empty one is
    still a line: a build's output is the operator's evidence and indentation is part
    of it.
    """
    value = payload.get("line")
    if not isinstance(value, str):
        return None
    return value


def _stream_kind(payload: Mapping[str, Any]) -> Literal["stdout", "stderr"]:
    """Return which of the run's two output streams a line came from.

    The agent names ``stderr`` for the error stream; anything else, including an
    absent field, is the run's ordinary output.
    """
    return "stderr" if payload.get("stream") == "stderr" else "stdout"


def _commit_sha(value: object) -> tuple[str | None, bool]:
    """Return ``(sha, valid)`` for a commit the agent reported.

    Absent and blank both mean "the agent did not report one" and are valid: a
    deployment that never landed on a commit has no ``to_sha``, and the ref a failed
    run started from is already on the row. A value that is present but is not 40
    lower-case hex characters is the malformed answer the agent's contract does not
    allow, and is reported as invalid rather than stored — the column's CHECK
    constraint would refuse it anyway.
    """
    if value is None:
        return None, True
    if not isinstance(value, str):
        return None, False
    if not value.strip():
        return None, True
    if _SHA_HEX_RE.fullmatch(value):
        return value, True
    return None, False


def _run_result_id(result: str | None) -> int | None:
    """Return the deployment id ``job_runs.result`` names, or ``None``.

    The id is written as its canonical decimal spelling. Anything else — an empty
    column, another job's format, a value outside the bigint range — names no
    deployment this request can be answered with, and is refused before a long digit
    string can reach ``int()``.
    """
    if result is None:
        return None
    text = result.strip()
    if not text or not (text.isascii() and text.isdigit()):
        return None
    digits = text.lstrip("0")
    if not digits or len(digits) > _MAX_BIGINT_DIGITS or int(digits) > _MAX_BIGINT:
        return None
    return int(digits)


# --------------------------------------------------------------- output excerpt


class _Excerpt:
    """The tail of a run's output, held to :data:`MAX_EXCERPT_CHARS` characters.

    A deployment can print megabytes, and the ``deployments`` row is read on every
    history page, so only a bounded tail is kept (plan 0.7.2). The accumulator keeps
    the last lines that fit: appending a line costs one list append and dropping the
    oldest costs one ``popleft``, so a chatty run cannot make the bookkeeping
    quadratic the way re-joining the whole text on every line would.
    """

    __slots__ = ("_limit", "_lines", "_size")

    def __init__(self, *, limit: int = MAX_EXCERPT_CHARS) -> None:
        self._limit = limit
        self._lines: deque[str] = deque()
        # Character length of "\n".join(self._lines), maintained incrementally.
        self._size = 0

    def add(self, line: str) -> None:
        """Append one output line, dropping the oldest lines past the bound."""
        self._lines.append(line)
        self._size += len(line) + (1 if len(self._lines) > 1 else 0)
        while len(self._lines) > 1 and self._size > self._limit:
            head = self._lines.popleft()
            self._size -= len(head) + 1

    def text(self, error: str | None = None) -> str | None:
        """Return the excerpt, with ``error`` as its last line, or ``None`` when empty.

        A single line longer than the whole bound is returned as its own tail rather
        than dropped: the end of a long line is where its message is, and a run whose
        only output is that line must not store an empty excerpt.
        """
        lines = list(self._lines)
        if error is not None:
            lines.append(error)
        if not lines:
            return None
        return _tail("\n".join(lines), self._limit)


# ----------------------------------------------------------------------- outcome


@dataclass(frozen=True, slots=True)
class _Outcome:
    """How one run ended: what the row records and what every reader is told."""

    status: DeploymentStatusText
    from_sha: str | None = None
    to_sha: str | None = None
    error: str | None = None


def _failed(error: str) -> _Outcome:
    """Return a failed outcome carrying ``error`` as its reason."""
    return _Outcome(status="failed", error=error)


# --------------------------------------------------------------------- broadcast


class _SubscriberQueue(asyncio.Queue[DeploymentStreamFrame]):
    """One attached reader's bounded queue of frames and its drop count.

    ``dropped`` counts the frames this reader never saw because its queue was full;
    :func:`stream` reads and resets it whenever it builds the notice that tells the
    browser how many lines it lost (the ``app.services.logs`` tail does the same).
    """

    def __init__(self, maxsize: int = STREAM_QUEUE_MAX) -> None:
        super().__init__(maxsize=maxsize)
        self.dropped: int = 0


def _offer(queue: _SubscriberQueue, frame: DeploymentStreamFrame) -> None:
    """Put ``frame`` on ``queue``, dropping the oldest frame when it is full.

    A full queue means the reader is behind: the oldest frame goes, the drop is
    counted, and the new one is taken, so a slow browser converges on the present
    instead of on a backlog that grows faster than it drains. Nothing here awaits, so
    the execution task is never delayed by a consumer.
    """
    try:
        queue.put_nowait(frame)
        return
    except asyncio.QueueFull:
        pass
    # A full queue is non-empty, so the pop cannot fail; the guard is belt and braces.
    with contextlib.suppress(asyncio.QueueEmpty):
        queue.get_nowait()
    queue.dropped += 1
    try:
        queue.put_nowait(frame)
    except asyncio.QueueFull:  # pragma: no cover - one slot was just freed
        queue.dropped += 1


class _Channel:
    """The in-process broadcast of one deployment's frames.

    The deployment progress socket is the only audience for these frames: each
    ``stream()`` generator attaches here to read a run's output lines and its terminal
    status. The realtime hub is not fed from this object — it carries only the
    ``deployment.status`` envelope on ``deploy:<id>`` (plan 0.4.5), never a line — and a
    generator reading the hub's fan-out would have to be a hub subscriber with a role
    and a ticket.

    The broadcast is created when its run starts, not when the first reader attaches,
    and it accumulates the output lines it is given in a bounded tail of its own: the
    deployment row's ``output_excerpt`` is written only once the run ends, so without
    this buffer a socket that opens mid-run has nothing to replay and the lines printed
    before it attached are lost to it. The tail is held to the same
    :data:`MAX_EXCERPT_CHARS` bound the stored excerpt uses, so a run printing megabytes
    cannot grow this process's memory however few readers are attached.

    Once the terminal ``status`` frame has been broadcast the channel is closed: the
    frame is remembered so a reader that attaches a moment later still receives it
    (the row's status answers for a later one), and no further frame is offered.
    """

    __slots__ = ("_excerpt", "_subscribers", "closed", "terminal")

    def __init__(self) -> None:
        self._subscribers: set[_SubscriberQueue] = set()
        self._excerpt = _Excerpt()
        self.closed = False
        self.terminal: DeploymentStreamFrame | None = None

    @property
    def subscriber_count(self) -> int:
        """How many ``stream()`` readers are attached right now."""
        return len(self._subscribers)

    def subscribe(self) -> _SubscriberQueue:
        """Return a fresh bounded queue that receives every frame from now on."""
        queue = _SubscriberQueue()
        self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: _SubscriberQueue) -> None:
        """Forget one reader; idempotent, and safe from a generator's ``finally``."""
        self._subscribers.discard(queue)

    def publish(self, frame: DeploymentStreamFrame) -> None:
        """Offer ``frame`` to every attached reader and close on a terminal status.

        An output frame also joins the bounded replay tail, so a reader that attaches
        after it was published is shown the line before the live frames follow. Nothing
        is accumulated once the channel is closed: the row's stored excerpt is then the
        authoritative record of the run.
        """
        if self.closed:
            return
        if frame.type == "output" and frame.line is not None:
            self._excerpt.add(frame.line)
        if frame.type == "status" and frame.status in _TERMINAL_STATUSES:
            self.closed = True
            self.terminal = frame
        # A snapshot: closing a reader removes its queue, and this loop holds no lock.
        for queue in tuple(self._subscribers):
            _offer(queue, frame)

    def excerpt_text(self) -> str | None:
        """Return the output lines published so far as one excerpt, or ``None`` if empty.

        The result is bounded to the same tail :data:`MAX_EXCERPT_CHARS` gives the
        stored excerpt, and :func:`stream` replays it to a reader attaching to a live run.
        """
        return self._excerpt.text()


def _channel_for(deployment_id: int) -> _Channel:
    """Return the broadcast for ``deployment_id``, creating it when absent."""
    channel = _channels.get(deployment_id)
    if channel is not None:
        _channels.move_to_end(deployment_id)
        return channel
    channel = _Channel()
    _channels[deployment_id] = channel
    _prune_channels()
    return channel


def _prune_channels() -> None:
    """Evict closed broadcasts beyond :data:`_MAX_CHANNELS`.

    Only a channel that is closed and has no reader left is dropped: an open one is a
    run in flight, and one with a reader is a socket that is waiting for its terminal
    frame. Evicting a closed channel costs nothing but a lookup on the next attach,
    which then reads the terminal state from the deployment row.
    """
    if len(_channels) <= _MAX_CHANNELS:
        return
    for deployment_id in list(_channels):
        if len(_channels) <= _MAX_CHANNELS:
            return
        channel = _channels[deployment_id]
        if channel.closed and channel.subscriber_count == 0:
            del _channels[deployment_id]


def _publish_output(
    deployment_id: int, line: str, stream_kind: Literal["stdout", "stderr"]
) -> DeploymentStreamFrame:
    """Broadcast one output line to the :func:`stream` readers attached to the run.

    Only the in-process broadcast is written: per-line output belongs to the deployment
    progress socket (plan 0.7.3), not to the dashboard stream. The line joins the
    broadcast's bounded replay tail as well, so a reader that attaches later still sees
    it; the broadcast exists for the whole run (:func:`_execute` opens it before the run
    prints anything).
    """
    text = line[:_MAX_LINE_CHARS]
    frame = DeploymentStreamFrame(type="output", line=text, stream=stream_kind)
    channel = _channels.get(deployment_id)
    if channel is not None:
        channel.publish(frame)
    # No realtime.publish here: the hub carries exactly the eight envelope types plan
    # 0.4.5 fixes, and an output line is not one of them — the browser would drop a
    # ninth type as unknown, losing every line.
    return frame


def _publish_terminal(deployment_id: int, host_id: str, outcome: _Outcome) -> DeploymentStreamFrame:
    """Close the broadcast with the terminal status frame and tell the hub.

    ``to_sha`` is published unconditionally, as JSON ``null`` when no commit landed: the
    dashboard's ``deployment.status`` payload declares it a required member, so a
    consumer must read ``null`` there rather than ``undefined``.
    """
    frame = DeploymentStreamFrame(
        type="status",
        status=outcome.status,
        to_sha=outcome.to_sha,
    )
    channel = _channels.get(deployment_id)
    if channel is not None:
        channel.publish(frame)
    realtime.publish(
        _deploy_topic(deployment_id),
        "deployment.status",
        {
            "deployment_id": deployment_id,
            "status": outcome.status,
            "host_id": host_id,
            "to_sha": outcome.to_sha,
        },
    )
    return frame


def _runner_present(deployment_id: int) -> bool:
    """Whether anything in this process is still driving ``deployment_id``.

    A run is driven by its task, and its broadcast stays open for as long as that task
    can still publish. Neither being present means the run outlived the process that
    started it — a backend restart loses in-flight work by design (plan 0.4.5) — and
    nothing will ever finish it.
    """
    task = _tasks.get(deployment_id)
    if task is not None and not task.done():
        return True
    channel = _channels.get(deployment_id)
    return channel is not None and not channel.closed


def running_deployments() -> list[int]:
    """Return the ids of the deployments whose task is still in flight.

    Diagnostics for ``GET /system/health`` and for tests: the list is the module's own
    task table, so it describes exactly what a shutdown would cancel.
    """
    return sorted(deployment_id for deployment_id, task in _tasks.items() if not task.done())


def reset_deployments_state() -> None:
    """Forget every task record and every broadcast. For tests only.

    Synchronous on purpose: a test calls it from a fixture outside any request. The
    production process never calls it — a lifespan shutdown goes through
    :func:`cancel_all`, which records the runs it cancels — and it neither cancels nor
    closes anything it drops, because a test that started a run owes its task the
    cleanup.
    """
    _tasks.clear()
    _channels.clear()


# ----------------------------------------------------------------- request plumbing


def _run_payload(target_id: int, revision: str | None, request_id: str) -> dict[str, Any]:
    """Return the deploy or rollback frame payload: ids and a validated revision.

    Exactly three keys, and that is the point: the repository path, the unit, the
    compose file and the service name stay on the target row and in the agent's own
    configuration, which is what keeps a request from naming anything the host did not
    already have configured (plan 0.4.3).
    """
    return {"target_id": target_id, "revision": revision, "request_id": request_id}


def _audit_args(target_id: int, revision: str, *, rollback_of: int | None = None) -> dict[str, Any]:
    """Return the arguments the audit trail digests and renders.

    ``target_id`` and the revision are the whole of what an operator needs to tell two
    runs apart; no path and no remote is ever an argument (plan 0.7.2). A rollback
    additionally names the deployment it reverses.
    """
    args: dict[str, Any] = {"target_id": target_id, "revision": revision}
    if rollback_of is not None:
        args["rollback_of"] = rollback_of
    return args


async def _deny(
    session: AsyncSession,
    *,
    actor: User,
    host: Host | str,
    action: str,
    args: Mapping[str, Any],
    reason: str,
    moment: datetime,
) -> None:
    """Record a refusal as ``denied`` in the audit trail (plan 0.4.3).

    A refused deploy is proof the gate held, so it is a row in ``host_actions`` like
    any accepted one. The row is added to the caller's transaction; :func:`_refuse`
    is what makes it durable before the refusal is raised.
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


async def _refuse(
    session: AsyncSession,
    *,
    actor: User,
    host: Host | str,
    action: str,
    args: Mapping[str, Any],
    reason: str,
    moment: datetime,
    error: AppError,
) -> NoReturn:
    """Record a refusal, make it durable, and raise ``error``.

    The commit before the raise is deliberate: ``app.db.session.get_session`` rolls the
    request's transaction back on the way out, so a denial left uncommitted would
    vanish and the audit trail would show no evidence the gate held. Nothing else is
    pending in the caller's transaction when a request is refused — the refusal is the
    whole of what it did.
    """
    await _deny(
        session,
        actor=actor,
        host=host,
        action=action,
        args=args,
        reason=reason,
        moment=moment,
    )
    await session.commit()
    raise error


def _validate_request(
    host_id: str,
    target_id: int,
    validated_ref: str | None,
    request_id: str,
    *,
    server_derived: bool = False,
) -> None:
    """Validate the request id and the ids it names through the request contract.

    ``DeploymentCreate`` is the published shape of a deploy request and carries the
    one definition of the idempotency key for a key a caller sent: a 26-character ULID
    or a UUID v4, nothing else. Reusing it here means the service cannot accept a key
    the API would refuse — and a free-form request id can reach neither
    ``job_runs.run_key`` nor a frame. The revision has already been validated, so the
    only field left that can fail is the request id (or an id that is not an id at
    all).

    ``server_derived`` marks the one key the service builds itself:
    :func:`rollback_request_id` for a bodyless rollback. Nobody sent it, so the
    caller's key rule does not apply to it — the rollback path has already checked
    that it is the derived key of the deployment being reversed — and the ids are
    validated under a stand-in key the rule accepts.
    """
    try:
        DeploymentCreate(
            host_id=host_id,
            target_id=target_id,
            ref=validated_ref,
            request_id=_STAND_IN_KEY if server_derived else request_id,
        )
    except ValidationError as error:
        raise AppError(
            code=ErrorCode.validation_error, message=_REF_RULE, status_code=400
        ) from error


def rollback_request_id(deployment_id: int) -> str:
    """Return the idempotency key a bodyless rollback of ``deployment_id`` carries.

    Plan 0.7.3 publishes ``POST /api/v1/deployments/{id}/rollback`` with no body at
    all, while plan 0.4.2 makes a rollback idempotent per request id: the API derives
    the key from the deployment it reverses, ``rollback:<deployment_id>``, so two
    clicks on one deployment claim one ``job_runs`` row and the second answers the
    rollback the first created. This is the single definition of that key; the route
    hands it to :func:`rollback` when a client sends none, and :func:`rollback` accepts
    it for the deployment it names and for no other.
    """
    return f"{_ROLLBACK_KEY_PREFIX}{deployment_id}"


# --------------------------------------------------------------------- idempotency


async def _deployment_for_request(session: AsyncSession, request_id: str) -> Deployment | None:
    """Return the deployment ``request_id`` already created, or ``None``.

    The idempotency record is a ``job_runs`` row, because ``deployments`` has no
    request-id column (plan 0.7.2): the row's ``result`` is the decimal id of the
    deployment the first call created. A row whose result resolves to no deployment —
    its host was deleted, which cascaded its deployments — answers nothing, so it is
    treated as absent here and the unique constraint decides the rest.
    """
    statement = select(JobRun).where(JobRun.job == JOB_NAME, JobRun.run_key == request_id)
    run = (await session.execute(statement)).scalar_one_or_none()
    if run is None:
        return None
    deployment_id = _run_result_id(run.result)
    if deployment_id is None:
        return None
    return await session.get(Deployment, deployment_id)


async def _claim_run_key(session: AsyncSession, request_id: str, moment: datetime) -> JobRun | None:
    """Claim ``request_id`` for this run, or return ``None`` when it is already taken.

    The insert runs inside a savepoint: a concurrent duplicate of the same request
    fails on ``uq_job_runs_job_run_key``, and rolling the savepoint back leaves the
    caller's transaction usable so it can re-select the winner's deployment and answer
    with it instead of creating a second row. Because the winner writes its deployment
    and this run key in one transaction, the conflict is visible only after that
    transaction has committed — so the re-select that follows always finds the row.
    """
    run = JobRun(job=JOB_NAME, run_key=request_id, started_at=moment)
    try:
        async with session.begin_nested():
            session.add(run)
            await session.flush()
    except IntegrityError:
        return None
    return run


async def _insert_failed_attempt(
    session: AsyncSession,
    *,
    host_id: str,
    target_id: int,
    actor: User,
    moment: datetime,
    kind: str,
    from_sha: str | None,
    to_sha: str | None,
    excerpt: str,
) -> Deployment:
    """Record a deployment row for a run that never started (plan 0.4.8).

    A host whose agent is offline cannot run a deploy, and the refusal is raised as
    ``agent_offline`` (503). Without this row the operator would see a failed request
    and nothing else, so the attempt is recorded as ``failed`` with the reason as its
    excerpt and no idempotency key: the run never claimed one, so a retry with the
    same request id after the agent reconnects is free to start a real run.
    """
    row = Deployment(
        host_id=host_id,
        target_id=target_id,
        requested_by=actor.id,
        kind=kind,
        from_sha=from_sha,
        to_sha=to_sha,
        status=DeploymentStatus.failed.value,
        started_at=moment,
        finished_at=moment,
        output_excerpt=excerpt,
    )
    session.add(row)
    await session.flush()
    return row


def _start_run(
    deployment_id: int,
    host_id: str,
    target_id: int,
    payload: Mapping[str, Any],
    *,
    op: str,
    audit_id: int,
    started_monotonic: float,
) -> asyncio.Task[None]:
    """Create the execution task and remember it so a shutdown can cancel it."""
    task: asyncio.Task[None] = asyncio.create_task(
        _execute(
            deployment_id,
            host_id,
            target_id,
            payload,
            op=op,
            audit_id=audit_id,
            started_monotonic=started_monotonic,
        ),
        name=f"deployment-{deployment_id}",
    )
    _tasks[deployment_id] = task
    task.add_done_callback(functools.partial(_forget_task, deployment_id))
    return task


def _forget_task(deployment_id: int, task: asyncio.Task[None]) -> None:
    """Drop a finished task from the table and log an unexpected failure."""
    if _tasks.get(deployment_id) is task:
        del _tasks[deployment_id]
    if task.cancelled():
        return
    error = task.exception()
    if error is not None:  # pragma: no cover - _execute records every failure itself
        logger.error("deployment task %s failed (%s)", deployment_id, type(error).__name__)


# ------------------------------------------------------------------------- deploy


async def start_deploy(
    session: AsyncSession,
    host: Host,
    target: DeploymentTarget,
    ref: str | None,
    actor: User,
    request_id: str,
    *,
    now: datetime | None = None,
) -> DeploymentAccepted:
    """Record a deployment of ``target`` on ``host`` and hand it to the agent.

    ``ref`` is what the operator asked for: ``None`` for the target's configured branch
    head, a 40-hex commit sha, or a branch name the agent resolves against the remote
    before it passes a resolved sha to ``git`` (plan 0.4.3). ``request_id`` is the
    idempotency key (plan 0.4.2): repeating it returns the deployment the first call
    created, with its current status, and sends no second frame — a retried click
    cannot restart the service twice.

    The order of the gates matters and is the plan's. Idempotency is answered first, so
    a retry gets its answer without re-running any check. Then the target must belong
    to this host, then the revision must pass the allowlist, then the request id must
    be an id: every refusal is recorded as ``denied`` and raises before a frame exists.
    An offline agent is answered with ``agent_offline`` (503) after recording the
    attempt as a ``failed`` deployment, so the operator sees why nothing ran.

    The deployment row and its audit row are committed before the run's task is
    created: the task works in a session of its own and would otherwise race the
    request's commit, and a row that a raised ``agent_offline`` would roll back is a
    row the operator never sees.
    """
    moment = _now(now)
    started_monotonic = _monotonic()

    existing = await _deployment_for_request(session, request_id)
    if existing is not None:
        return DeploymentAccepted(
            deployment_id=int(existing.id),
            status=_status_text(existing.status),
        )

    if target.host_id != host.id:
        await _refuse(
            session,
            actor=actor,
            host=host,
            action=_ACTION_DEPLOY,
            args=_audit_args(target.id, _clip(ref) if ref is not None else target.branch),
            reason=_REASON_TARGET_NOT_ON_HOST,
            moment=moment,
            error=AppError(
                code=ErrorCode.not_found,
                message=_TARGET_NOT_ON_HOST_RULE,
                status_code=404,
                details={"target_id": target.id},
            ),
        )

    audited_ref = _clip(ref) if ref is not None else target.branch
    try:
        validated_ref = None if ref is None else validate_revision(ref)
    except AppError as error:
        await _refuse(
            session,
            actor=actor,
            host=host,
            action=_ACTION_DEPLOY,
            args=_audit_args(target.id, audited_ref),
            reason=_REASON_INVALID_REVISION,
            moment=moment,
            error=error,
        )
    try:
        _validate_request(host.id, target.id, validated_ref, request_id)
    except AppError as error:
        await _refuse(
            session,
            actor=actor,
            host=host,
            action=_ACTION_DEPLOY,
            args=_audit_args(target.id, audited_ref),
            reason=_REASON_INVALID_REQUEST,
            moment=moment,
            error=error,
        )

    args = _audit_args(target.id, validated_ref or target.branch)
    payload = _run_payload(target.id, validated_ref, request_id)

    if not registry.is_connected(host.id):
        await _insert_failed_attempt(
            session,
            host_id=host.id,
            target_id=target.id,
            actor=actor,
            moment=moment,
            kind=DeploymentKind.deploy.value,
            from_sha=await rollback_target(session, host.id, target.id),
            to_sha=None,
            excerpt=_AGENT_OFFLINE_RULE,
        )
        await _deny(
            session,
            actor=actor,
            host=host,
            action=_ACTION_DEPLOY,
            args=args,
            reason=_REASON_AGENT_OFFLINE,
            moment=moment,
        )
        await session.commit()
        raise AppError(
            code=ErrorCode.agent_offline,
            message=_AGENT_OFFLINE_RULE,
            status_code=503,
            details={"host_id": host.id, "target_id": target.id},
        )

    run = await _claim_run_key(session, request_id, moment)
    if run is None:
        existing = await _deployment_for_request(session, request_id)
        if existing is not None:
            return DeploymentAccepted(
                deployment_id=int(existing.id),
                status=_status_text(existing.status),
            )
        raise AppError(
            code=ErrorCode.conflict,
            message=_RUN_KEY_CONFLICT_RULE,
            status_code=409,
            details={"request_id": request_id},
        )

    # Ids are read once, before the commit: a session configured to expire its
    # objects on commit would otherwise make the reads below lazy loads that cannot
    # run in an async context.
    host_id = host.id
    target_id = target.id
    deployment = Deployment(
        host_id=host_id,
        target_id=target_id,
        requested_by=actor.id,
        kind=DeploymentKind.deploy.value,
        from_sha=await rollback_target(session, host_id, target_id),
        to_sha=None,
        status=DeploymentStatus.running.value,
        started_at=moment,
        finished_at=None,
        output_excerpt=None,
    )
    session.add(deployment)
    await session.flush()
    deployment_id = int(deployment.id)
    run.result = str(deployment_id)
    audit_id = await record(
        session,
        actor=actor,
        host=host,
        action=_ACTION_DEPLOY,
        args=args,
        result=ActionResult.ok.value,
        started_at=moment,
        # The row is opened when the host accepts the work and completed when the run
        # ends, like a terminal session: the operator's question is how long the
        # deploy took, which is not known yet.
        duration_ms=None,
        now=moment,
    )
    await session.commit()

    _start_run(
        deployment_id,
        host_id,
        target_id,
        payload,
        op=DEPLOY_RUN,
        audit_id=audit_id,
        started_monotonic=started_monotonic,
    )
    realtime.hub.mark_deployment_known(deployment_id)
    realtime.publish(
        _deploy_topic(deployment_id),
        "deployment.status",
        {
            "deployment_id": deployment_id,
            "status": DeploymentStatus.running.value,
            "host_id": host_id,
            # No commit has landed yet; the key stays present because the dashboard's
            # payload declares it a required member.
            "to_sha": None,
        },
    )
    logger.info(
        "deployment started: deployment_id=%s host_id=%s target_id=%s",
        deployment_id,
        host_id,
        target_id,
        extra={
            "deployment_id": deployment_id,
            "host_id": host_id,
            "target_id": target_id,
        },
    )
    return DeploymentAccepted(deployment_id=deployment_id, status="running")


# ---------------------------------------------------------------- execution task


async def _execute(
    deployment_id: int,
    host_id: str,
    target_id: int,
    payload: Mapping[str, Any],
    *,
    op: str = DEPLOY_RUN,
    audit_id: int | None = None,
    started_monotonic: float | None = None,
) -> None:
    """Run one deployment on its host and record how it ended.

    This is the task :func:`start_deploy` and :func:`rollback` create. It opens the
    run's broadcast, opens the stream on the host's control channel, publishes each
    output line to that broadcast — every attached :func:`stream` reader and its bounded
    replay tail (the realtime hub carries only ``deployment.status``) — and stops at the
    agent's terminal frame, or at the end of the stream, an agent failure, or this
    process shutting down, each of which is recorded as a failure rather than left to hang.

    It never lets an exception escape: a task nobody awaits must not fail silently and
    must not hold a deployment in ``running`` forever. The one exception it re-raises
    is ``CancelledError``, after recording the run as failed with the shutdown marker
    — a cancelled task is expected to end cancelled, and :func:`cancel_all` awaits it.
    """
    # The run's broadcast opens here, before the first await: it exists for the whole
    # run so the lines printed before any reader attaches still join its replay tail
    # (:func:`stream` replays them), and nothing this task publishes can precede it.
    _channel_for(deployment_id)
    excerpt = _Excerpt()
    outcome: _Outcome
    try:
        outcome = await _consume(deployment_id, host_id, op, payload, excerpt)
    except asyncio.CancelledError:
        # Shutdown (plan 0.7.4): the run is abandoned mid-flight. Record it before the
        # task ends, so no deployment is left `running` by a control plane that was
        # stopped while it had work in flight.
        await _record_outcome(
            deployment_id,
            host_id,
            target_id,
            _failed(_SHUTDOWN_RULE),
            excerpt,
            audit_id=audit_id,
            started_monotonic=started_monotonic,
            request_id=_payload_text(payload, "request_id"),
        )
        raise
    except AppError as error:
        outcome = _failed(redact(error.message))
    except Exception as error:  # pragma: no cover - defensive: a bug must still be recorded
        logger.warning(
            "deployment %s failed unexpectedly (%s)", deployment_id, type(error).__name__
        )
        outcome = _failed(_UNEXPECTED_RULE)
    await _record_outcome(
        deployment_id,
        host_id,
        target_id,
        outcome,
        excerpt,
        audit_id=audit_id,
        started_monotonic=started_monotonic,
        request_id=_payload_text(payload, "request_id"),
    )


async def _consume(
    deployment_id: int,
    host_id: str,
    op: str,
    payload: Mapping[str, Any],
    excerpt: _Excerpt,
) -> _Outcome:
    """Open the run's stream and read it until the agent reports a result.

    The handle is closed in a ``finally``: an agent that sent its terminal frame has
    already ended the stream, and one that did not — the control plane gave up after
    an error payload, or the task was cancelled — simply loses its keepalive, so the
    agent's 30-second orphan reaper ends the run instead of finishing it for nobody
    (plan 0.4.5). A deploy stream has no enumerated close operation to send: plan
    0.4.3's host action surface holds none, and ``pty.close`` belongs to a terminal.
    """
    handle = registry.open_stream(host_id, stream_open_frame(op, payload))
    try:
        while True:
            frame = await handle.recv()
            if frame is None:
                return _failed(_NO_TERMINAL_RULE)
            outcome = _intercept(deployment_id, frame, excerpt)
            if outcome is not None:
                return outcome
    finally:
        await handle.aclose()


def _intercept(deployment_id: int, frame: Frame, excerpt: _Excerpt) -> _Outcome | None:
    """Publish what one frame carries and return the outcome if it ends the run.

    A frame carries an output line, a result, an error, or some of those together; a
    frame carrying none of them is an interim frame and returns ``None``. A frame that
    is the run's result is also its last: the agent sends one terminal frame.
    """
    payload = frame.payload
    line = _payload_line(payload)
    if line is not None:
        excerpt.add(line[:_MAX_LINE_CHARS])
        _publish_output(deployment_id, line, _stream_kind(payload))

    error = _payload_text(payload, "error") or _non_empty_text(frame.error)
    status = _terminal_status(payload)
    if status is None and error is None:
        return None
    return _build_outcome(payload, status, None if error is None else redact(error))


def _terminal_status(payload: Mapping[str, Any]) -> DeploymentStatusText | None:
    """Return the result status a frame reports, or ``None`` when it reports none.

    Only the two terminal statuses count. ``running`` is what the control plane
    published before the agent started, and any other spelling is an answer this
    contract does not define — the frame is then treated as carrying nothing terminal
    rather than as a result nobody can interpret.
    """
    value = payload.get("status")
    if value == DeploymentStatus.succeeded.value:
        return "succeeded"
    if value == DeploymentStatus.failed.value:
        return "failed"
    return None


def _build_outcome(
    payload: Mapping[str, Any],
    status: DeploymentStatusText | None,
    error: str | None,
) -> _Outcome:
    """Turn a terminal frame into the outcome the row and the readers record.

    A malformed commit sha fails the run outright: the value is not a sha, so the
    checkout's state after the run is unknown and reporting success would tell the
    operator it landed somewhere it cannot name. An error text always fails the run,
    whatever status the frame also carried — an agent that reported an error did not
    succeed. Otherwise the status stands, with a failure's missing reason filled in so
    the excerpt always says something.
    """
    from_sha, from_valid = _commit_sha(payload.get("from_sha"))
    to_sha, to_valid = _commit_sha(payload.get("to_sha"))
    if not (from_valid and to_valid):
        return _Outcome(
            status="failed", from_sha=from_sha, to_sha=to_sha, error=_MALFORMED_SHA_RULE
        )
    if error is not None:
        return _Outcome(status="failed", from_sha=from_sha, to_sha=to_sha, error=error)
    if status == "succeeded":
        return _Outcome(status="succeeded", from_sha=from_sha, to_sha=to_sha)
    return _Outcome(status="failed", from_sha=from_sha, to_sha=to_sha, error=_FAILED_RULE)


async def _record_outcome(
    deployment_id: int,
    host_id: str,
    target_id: int,
    outcome: _Outcome,
    excerpt: _Excerpt,
    *,
    audit_id: int | None,
    started_monotonic: float | None,
    request_id: str | None,
) -> None:
    """Write the run's result to PostgreSQL and tell every reader it ended.

    One transaction carries all three writes: the deployment row's terminal state, the
    idempotency record's ``finished_at``, and the audit row's outcome and duration. The
    row keeps ``from_sha`` unless the agent reported a valid one — a failed restart
    must leave the previous commit as the rollback target (plan 0.4.8) — and the
    database's own CHECK constraints guard the sha columns besides.

    A failure to record is logged and swallowed and the terminal frame is published
    anyway: the browser attached to the run has to be told it ended even if PostgreSQL
    is briefly unavailable, and the row it reads by polling still shows ``running``
    for the operator to see.
    """
    finished_at = _utc_now()
    text = excerpt.text(outcome.error)
    try:
        async with session_scope() as scope:
            row = await scope.get(Deployment, deployment_id)
            if row is None:
                logger.warning(
                    "deployment %s was gone when its outcome was recorded", deployment_id
                )
            else:
                row.status = outcome.status
                row.finished_at = finished_at
                if outcome.from_sha is not None:
                    row.from_sha = outcome.from_sha
                if outcome.to_sha is not None:
                    row.to_sha = outcome.to_sha
                row.output_excerpt = text
            if request_id is not None:
                await scope.execute(
                    update(JobRun)
                    .where(JobRun.job == JOB_NAME, JobRun.run_key == request_id)
                    .values(finished_at=finished_at)
                )
            if audit_id is not None:
                values: dict[str, Any] = {
                    "result": (
                        ActionResult.ok.value
                        if outcome.status == "succeeded"
                        else ActionResult.error.value
                    ),
                    "duration_ms": _elapsed_ms(started_monotonic),
                }
                if outcome.error is not None:
                    values["error"] = redact(outcome.error)[:_MAX_ERROR_CHARS]
                await scope.execute(
                    update(HostAction).where(HostAction.id == audit_id).values(**values)
                )
    except Exception as error:
        logger.warning(
            "deployment %s outcome could not be recorded (%s)", deployment_id, type(error).__name__
        )
    _publish_terminal(deployment_id, host_id, outcome)
    logger.info(
        "deployment finished: deployment_id=%s host_id=%s target_id=%s status=%s",
        deployment_id,
        host_id,
        target_id,
        outcome.status,
        extra={
            "deployment_id": deployment_id,
            "host_id": host_id,
            "target_id": target_id,
            "status": outcome.status,
        },
    )


# ----------------------------------------------------------------------- rollback


async def rollback(
    session: AsyncSession,
    deployment: Deployment,
    actor: User,
    request_id: str,
    *,
    now: datetime | None = None,
) -> RollbackResponse:
    """Record the rollback of ``deployment`` and hand it to its host's agent.

    The commit to go back to is the reversed deployment's ``from_sha``: the revision
    its checkout stood at before it ran. When that is unknown there is nothing to roll
    back to, which is a ``conflict`` rather than a guess.

    The rollback is a **new** row (plan 0.7.2): ``kind='rollback'``, its ``from_sha``
    the reversed deployment's ``to_sha`` and its ``to_sha`` that deployment's
    ``from_sha``. The deployment it reverses is never written to here — it keeps
    ``status='succeeded'`` and its own shas, so the record of what ran where stays
    append-only and the pair of rows is what proves the order (plan 0.4.8). Idempotent
    per ``request_id`` exactly as :func:`start_deploy` is, so a repeated rollback
    click returns the same new row and restarts nothing twice.

    The answer names the **new** row: the client navigates to the rollback, not to the
    deployment it reverses.
    """
    moment = _now(now)
    started_monotonic = _monotonic()

    existing = await _deployment_for_request(session, request_id)
    if existing is not None:
        return RollbackResponse(deployment_id=int(existing.id))

    # Everything the rollback needs is read off the reversed row once, before any
    # commit: that row is never written to, and a session that expires its objects on
    # commit would turn a later read into a lazy load that cannot run here.
    deployment_id = int(deployment.id)
    host_id = deployment.host_id
    target_id = deployment.target_id
    target_sha = deployment.from_sha
    reversed_to_sha = deployment.to_sha
    args = _audit_args(target_id, target_sha or "", rollback_of=deployment_id)
    if target_sha is None:
        await _refuse(
            session,
            actor=actor,
            host=host_id,
            action=_ACTION_ROLLBACK,
            args=args,
            reason=_REASON_NO_PREVIOUS_REVISION,
            moment=moment,
            error=AppError(
                code=ErrorCode.conflict,
                message=_NO_PREVIOUS_REVISION_RULE,
                status_code=409,
                details={"deployment_id": deployment_id},
            ),
        )
    try:
        _validate_request(
            host_id,
            target_id,
            target_sha,
            request_id,
            server_derived=request_id == rollback_request_id(deployment_id),
        )
    except AppError as error:
        await _refuse(
            session,
            actor=actor,
            host=host_id,
            action=_ACTION_ROLLBACK,
            args=args,
            reason=_REASON_INVALID_REQUEST,
            moment=moment,
            error=error,
        )

    payload = _run_payload(target_id, target_sha, request_id)

    if not registry.is_connected(host_id):
        await _insert_failed_attempt(
            session,
            host_id=host_id,
            target_id=target_id,
            actor=actor,
            moment=moment,
            kind=DeploymentKind.rollback.value,
            from_sha=reversed_to_sha,
            to_sha=target_sha,
            excerpt=_AGENT_OFFLINE_RULE,
        )
        await _deny(
            session,
            actor=actor,
            host=host_id,
            action=_ACTION_ROLLBACK,
            args=args,
            reason=_REASON_AGENT_OFFLINE,
            moment=moment,
        )
        await session.commit()
        raise AppError(
            code=ErrorCode.agent_offline,
            message=_AGENT_OFFLINE_RULE,
            status_code=503,
            details={"host_id": host_id, "target_id": target_id},
        )

    run = await _claim_run_key(session, request_id, moment)
    if run is None:
        existing = await _deployment_for_request(session, request_id)
        if existing is not None:
            return RollbackResponse(deployment_id=int(existing.id))
        raise AppError(
            code=ErrorCode.conflict,
            message=_RUN_KEY_CONFLICT_RULE,
            status_code=409,
            details={"request_id": request_id},
        )

    rollback_row = Deployment(
        host_id=host_id,
        target_id=target_id,
        requested_by=actor.id,
        kind=DeploymentKind.rollback.value,
        from_sha=reversed_to_sha,
        to_sha=target_sha,
        status=DeploymentStatus.running.value,
        started_at=moment,
        finished_at=None,
        output_excerpt=None,
    )
    session.add(rollback_row)
    await session.flush()
    new_id = int(rollback_row.id)
    run.result = str(new_id)
    audit_id = await record(
        session,
        actor=actor,
        host=host_id,
        action=_ACTION_ROLLBACK,
        args=args,
        result=ActionResult.ok.value,
        started_at=moment,
        duration_ms=None,
        now=moment,
    )
    await session.commit()

    _start_run(
        new_id,
        host_id,
        target_id,
        payload,
        op=DEPLOY_ROLLBACK,
        audit_id=audit_id,
        started_monotonic=started_monotonic,
    )
    realtime.hub.mark_deployment_known(new_id)
    realtime.publish(
        _deploy_topic(new_id),
        "deployment.status",
        {
            "deployment_id": new_id,
            "status": DeploymentStatus.running.value,
            "host_id": host_id,
            # No commit has landed yet; the terminal frame reports the one that did.
            "to_sha": None,
            "rollback_of": deployment_id,
        },
    )
    logger.info(
        "rollback started: deployment_id=%s host_id=%s target_id=%s rollback_of=%s",
        new_id,
        host_id,
        target_id,
        deployment_id,
        extra={
            "deployment_id": new_id,
            "host_id": host_id,
            "target_id": target_id,
            "rollback_of": deployment_id,
        },
    )
    return RollbackResponse(deployment_id=new_id)


# ------------------------------------------------------------------------- stream


async def stream(
    session: AsyncSession,
    deployment_id: int,
    *,
    now: datetime | None = None,
) -> AsyncIterator[DeploymentStreamFrame]:
    """Yield one deployment's output and its terminal status frame.

    A late subscriber is not shown an empty screen: what the run printed so far is
    yielded first, and the live frames follow from the in-process broadcast. A run that
    has already finished yields its stored ``output_excerpt`` — the authoritative record
    once the run ended — and one terminal ``status`` frame and returns, so the socket
    the router serves ends with the answer rather than waiting for frames that will
    never come. A run still in flight has no stored excerpt yet (the column is written
    when the run ends), so its replay is the broadcast's own bounded tail of the lines
    it has published so far, falling back to the stored excerpt when the buffer holds
    none. The replay is read and the subscription taken with no await between them, so
    no line can be published in the gap and be lost or shown twice.

    Every ``output`` frame carries a ``stream`` member, as the published frame contract
    requires (plan 0.7.3): a live frame carries the stream the agent reported, while a
    replayed excerpt line and the dropped-frames notice are reported as ``stdout``
    because the stored excerpt keeps no per-line stream attribution.

    A deployment the control plane inherited in ``running`` from a process that is no
    longer running it is closed as ``failed`` here — the reason the plan gives for
    losing in-flight work on a restart (plan 0.4.5) — instead of holding a socket open
    against a run that nothing will ever finish. ``now`` stamps that closure.

    The reader's queue is bounded (plan 0.4.5): a browser that stops reading loses the
    oldest frames and is told how many with an output frame of its own, rather than
    making this process hold however much the run printed. A deployment id that names
    no row raises ``AppError(not_found)`` on the first frame read.

    The session is used for that one row read and closed immediately after it: a
    subscriber waiting on a live run must not pin a pooled connection, because a
    dashboard socket lives until it is closed (plan 0.4.5).
    """
    moment = _now(now)
    # The read's values are copied into locals and the session is closed before anything
    # below waits: a connection held open across the subscriber's wait would be one of
    # the process's thirty (app.db.session) pinned for the life of a dashboard socket.
    try:
        row = await session.get(Deployment, deployment_id)
        if row is None:
            raise AppError(
                code=ErrorCode.not_found,
                message=_NOT_FOUND_RULE,
                status_code=404,
                details={"deployment_id": deployment_id},
            )
        excerpt_text = row.output_excerpt
        host_id = row.host_id
        status = row.status
        to_sha = row.to_sha
    finally:
        await session.close()
    # Whether a runner exists is settled before this call creates the broadcast: an
    # open channel is itself one of the things _runner_present counts, so asking after
    # creating it would always answer yes.
    orphan = status == DeploymentStatus.running.value and not _runner_present(deployment_id)
    live = False
    if orphan:
        excerpt_text, outcome = await _close_orphan(deployment_id, moment)
        channel = _channel_for(deployment_id)
        _publish_terminal(deployment_id, host_id, outcome)
    else:
        channel = _channel_for(deployment_id)
        if status != DeploymentStatus.running.value and not channel.closed:
            channel.publish(
                DeploymentStreamFrame(
                    type="status",
                    status=_status_text(status),
                    to_sha=to_sha,
                )
            )
        live = status == DeploymentStatus.running.value and not channel.closed
    # A live run's replay comes from the broadcast's tail, which holds every line the run
    # has published so far. The snapshot and the subscription below run with no await
    # between them: ``publish`` is synchronous on this loop, so no line can slip into the
    # gap between the replay and the queue. When the buffer is still empty the stored
    # excerpt is replayed, which is also what a finished run's reader is given.
    if live:
        excerpt_text = channel.excerpt_text() or excerpt_text
    queue = None if channel.closed else channel.subscribe()
    terminal_frame = channel.terminal
    try:
        for line in _excerpt_lines(excerpt_text):
            # ``stream`` is always present on an output frame: the published contract gives
            # it as ``stdout``|``stderr`` and the route drops a None member, so a replayed
            # line — which the single stored excerpt cannot attribute to either stream —
            # takes the same ``stdout`` default _stream_kind applies to an unnamed stream.
            yield DeploymentStreamFrame(type="output", line=line, stream="stdout")
        if queue is None:
            if terminal_frame is not None:
                yield terminal_frame
            return
        while True:
            frame = await queue.get()
            if queue.dropped:
                dropped = queue.dropped
                queue.dropped = 0
                # The notice is this service's own line on the run's ordinary output, and
                # carries ``stream`` for the same published frame contract.
                yield DeploymentStreamFrame(
                    type="output", line=_dropped_notice(dropped), stream="stdout"
                )
            yield frame
            if frame.type == "status":
                return
    finally:
        if queue is not None:
            channel.unsubscribe(queue)


async def _close_orphan(deployment_id: int, moment: datetime) -> tuple[str | None, _Outcome]:
    """Close a ``running`` deployment nothing is driving, and return its state.

    The row is re-read inside a transaction of its own before it is closed: another
    subscriber may have closed it between this generator's read and this call, and a
    row that has already finished must keep the status it earned. A deployment that no
    longer exists is ``not_found`` like any other missing one.
    """
    async with session_scope() as scope:
        row = await scope.get(Deployment, deployment_id)
        if row is None:
            raise AppError(
                code=ErrorCode.not_found,
                message=_NOT_FOUND_RULE,
                status_code=404,
                details={"deployment_id": deployment_id},
            )
        error: str | None = None
        if row.status == DeploymentStatus.running.value:
            row.status = DeploymentStatus.failed.value
            row.finished_at = moment
            existing = row.output_excerpt or ""
            row.output_excerpt = _tail(
                f"{existing}\n{_INTERRUPTED_RULE}" if existing else _INTERRUPTED_RULE
            )
            error = _INTERRUPTED_RULE
            await scope.flush()
        excerpt = row.output_excerpt
        outcome = _Outcome(
            status=_status_text(row.status),
            from_sha=row.from_sha,
            to_sha=row.to_sha,
            error=error,
        )
    return excerpt, outcome


# ------------------------------------------------------------------- read helpers


def _optional_moment(value: datetime | None, field: str) -> datetime | None:
    """Return ``value`` as UTC, refusing a naive datetime for the named field."""
    if value is None:
        return None
    if value.tzinfo is None or value.utcoffset() is None:
        raise AppError(
            code=ErrorCode.validation_error,
            message=_MOMENT_RULE,
            status_code=400,
            details={"field": field},
        )
    return value.astimezone(UTC)


def _bounded_limit(limit: int) -> int:
    """Return ``limit`` when it is a page size inside the accepted bounds, else refuse it.

    :data:`_MIN_LIMIT`-:data:`_MAX_LIMIT` is the page window :func:`list_deployments`
    accepts, and a value outside it is refused with ``validation_error`` rather than
    resized to the nearest bound: a caller that asked for 1,000 rows must not be handed 500
    as though it had asked for them. ``bool`` is an ``int`` in Python, so ``True`` is
    refused as the type error it is. This is the rule ``GET /api/v1/logs`` applies at its
    declared ``limit`` query parameter; ``GET /api/v1/deployments`` publishes no limit, so
    this is the check a direct caller meets.
    """
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise AppError(code=ErrorCode.validation_error, message=_LIMIT_RULE, status_code=400)
    if not _MIN_LIMIT <= limit <= _MAX_LIMIT:
        raise AppError(code=ErrorCode.validation_error, message=_LIMIT_RANGE_RULE, status_code=400)
    return limit


async def list_deployments(
    session: AsyncSession,
    *,
    host_id: str | None = None,
    status: str | None = None,
    start: datetime | None = None,
    stop: datetime | None = None,
    limit: int = _DEFAULT_LIMIT,
) -> list[DeploymentRead]:
    """Return deployment history, newest first (plan 0.7.3 ``GET /deployments``).

    Ordered ``started_at DESC, id DESC`` so a list of runs started in the same second
    still reads in the order they were created, and bounded to
    ``1``-``500`` rows because the history runs for 180 days and one request should
    not be able to pull all of it: a ``limit`` outside that window is refused with
    ``validation_error`` rather than silently resized to the nearest bound, the rule
    ``GET /api/v1/logs`` applies at its declared ``limit`` query parameter. ``status``
    must be one of the three lifecycle values and the window must not be inverted: a
    client that got either wrong is told so instead of being shown an empty page that
    looks like "no deployments".

    ``DeploymentRead`` carries the target by id and no display field of it, so the
    rows are read without a join — ``Deployment.target`` is ``lazy="raise"`` and is
    deliberately never touched here. ``output_excerpt`` is returned as stored; it is
    bounded where it is written (:data:`MAX_EXCERPT_CHARS`).
    """
    bound = _bounded_limit(limit)
    lower = _optional_moment(start, "start")
    upper = _optional_moment(stop, "stop")
    if lower is not None and upper is not None and lower > upper:
        raise AppError(code=ErrorCode.invalid_range, message=_RANGE_RULE, status_code=400)
    if status is not None and status not in _STATUSES:
        raise AppError(code=ErrorCode.validation_error, message=_STATUS_RULE, status_code=400)

    statement = (
        select(Deployment).order_by(Deployment.started_at.desc(), Deployment.id.desc()).limit(bound)
    )
    if host_id is not None:
        statement = statement.where(Deployment.host_id == host_id)
    if status is not None:
        statement = statement.where(Deployment.status == status)
    if lower is not None:
        statement = statement.where(Deployment.started_at >= lower)
    if upper is not None:
        statement = statement.where(Deployment.started_at <= upper)

    result = await session.execute(statement)
    return [DeploymentRead.model_validate(row) for row in result.scalars()]


async def rollback_target(session: AsyncSession, host_id: str, target_id: int) -> str | None:
    """Return the commit a rollback of ``target`` on ``host`` would go back to.

    The latest successful deployment of that host and target, whose ``to_sha`` is the
    commit the checkout was left on. A later failed run does not displace it: a
    failure's ``to_sha`` is not where the checkout was last known good, which is why
    the status is part of the question. ``None`` means no successful deployment has
    been recorded, and a rollback then has nothing to go back to.

    The retention worker's rule that "the latest successful deployment per host is
    retained regardless because it is the rollback target" (plan 0.4.4) depends on
    this definition: it reads the surviving row through the same ordering. Retaining
    the latest successful deployment of every target of a host necessarily retains the
    latest successful one of the host, so the per-target answer is the narrower and
    therefore sufficient form of the rule.
    """
    statement = (
        select(Deployment.to_sha)
        .where(
            Deployment.host_id == host_id,
            Deployment.target_id == target_id,
            Deployment.status == DeploymentStatus.succeeded.value,
            Deployment.to_sha.is_not(None),
        )
        .order_by(Deployment.started_at.desc(), Deployment.id.desc())
        .limit(1)
    )
    result = await session.execute(statement)
    return result.scalar_one_or_none()


# ---------------------------------------------------------------------- shutdown


async def cancel_all() -> int:
    """Cancel every in-flight deployment task and return how many there were.

    The lifespan shutdown hook (plan 0.7.4). Each task is asked to cancel and awaited:
    the execution task records its run as failed with the shutdown marker as it
    unwinds, and any run whose task never got that far is closed by
    :func:`_mark_cancelled` afterwards, so no deployment is left ``running`` by a
    control plane that was stopped while it had work in flight. A shutdown with
    nothing in flight returns ``0`` and touches nothing.
    """
    pending = [(deployment_id, task) for deployment_id, task in _tasks.items() if not task.done()]
    if not pending:
        return 0
    for _, task in pending:
        task.cancel()
    await asyncio.gather(*(task for _, task in pending), return_exceptions=True)
    for deployment_id, task in pending:
        _forget_task(deployment_id, task)
        await _mark_cancelled(deployment_id)
    return len(pending)


async def _mark_cancelled(deployment_id: int) -> None:
    """Close a deployment its cancelled task did not record, and tell its readers.

    Normally the task's own cancellation handler has already written the failure; this
    covers the run whose task was cancelled before it ever ran, whose outcome write
    failed on a database that was going away with the process. A row that is no longer
    ``running`` is left exactly as it is.
    """
    changed = False
    host_id: str | None = None
    try:
        async with session_scope() as scope:
            row = await scope.get(Deployment, deployment_id)
            if row is None or row.status != DeploymentStatus.running.value:
                return
            host_id = row.host_id
            row.status = DeploymentStatus.failed.value
            row.finished_at = _utc_now()
            existing = row.output_excerpt or ""
            row.output_excerpt = _tail(
                f"{existing}\n{_SHUTDOWN_RULE}" if existing else _SHUTDOWN_RULE
            )
            changed = True
            await scope.flush()
    except Exception as error:  # pragma: no cover - a shutdown that cannot write still ends
        logger.warning(
            "deployment %s could not be marked cancelled (%s)",
            deployment_id,
            type(error).__name__,
        )
        return
    if changed and host_id is not None:
        _publish_terminal(deployment_id, host_id, _failed(_SHUTDOWN_RULE))
