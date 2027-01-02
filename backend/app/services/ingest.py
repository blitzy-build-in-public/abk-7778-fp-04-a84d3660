"""Ingest of agent reports: validation, dedupe, evaluation and the store write (plan 0.4.2).

``POST /api/v1/agent/reports`` hands each validated :class:`~app.schemas.agent.AgentReport`
to :func:`ingest_report`, the one path a sample takes from a host into the control plane.
A report is refused when it names a host other than the authenticated agent, recognised
when its ``(host_id, sequence)`` pair is already in the recent window, evaluated against
the alert rules, folded into service discovery, recorded on the host row and committed —
and only then written to InfluxDB as one batch (plan 0.3.2, 0.7.1, 0.8.2). An accepted
report also resolves an open synthetic ``host_down`` alert for the host through
:func:`app.services.alerting.host_up`, right after the ``up`` interval is refreshed: one
indexed lookup that writes nothing when the host has no open host_down instance (plan
0.4.6).

Evaluation before the store write, and the commit before both
-------------------------------------------------------------
Plan 0.3.3 settles the order: "Evaluation has already run on the report in hand before
the write ... alerts and notifications continue through the outage; ingest answers 503 so
the agent spools and retries." That only holds if the alert state is durable before
InfluxDB is touched, so :func:`ingest_report` commits the evaluation, the discovery, the
host row and the up interval first and writes the samples afterwards. A storage outage
then rolls back nothing, and the agent's retry of the same sequence is a duplicate that
skips evaluation and gets a second chance at the write.

A duplicate skips evaluation and discovery only
-----------------------------------------------
Idempotency is on ``(host_id, sequence)`` against a short recent-sequence window
(plan 0.4.2): a retry must not advance a breach count twice, so evaluation and discovery
are skipped — but its samples are still written, at the report's original
``collected_at``, because after a storage outage the retry is the only chance that window
has of reaching InfluxDB. A sequence is claimed before it is evaluated and released only
when the report fails before its commit is durable: a commit that failed therefore
leaves the report re-evaluable on retry, a report whose evaluation is already durable is
answered as a duplicate however slowly its first attempt ran, and two attempts of one
sequence arriving together cannot both be scored. The claim is one synchronous
check-and-insert with no await point inside it, so the event loop runs it to completion
and it is atomic without a lock — the same discipline
``app.services.alerting`` keeps for its in-flight host set.

The dedupe window is process-local
----------------------------------
``_recent_sequences`` is module state inside one uvicorn process: the
:data:`RECENT_SEQUENCES_PER_HOST` newest sequences of each of at most
:data:`MAX_TRACKED_HOSTS` hosts, oldest evicted first. A second backend replica would
keep its own window and could re-evaluate a sequence the first one already scored; that
is the single-process assumption the realtime hub and the alert evaluator share
(plan 0.9.2), and correcting it would need the shared state the plan deliberately does
not have.

The two savepoints, and the evaluator seam
------------------------------------------
Evaluation and discovery each run inside their own savepoint. A defect in either costs
that report's evaluation or discovery and never the accepted report itself (plan 0.4.6);
the exception is caught outside the ``async with session.begin_nested()`` block so it
leaves the block — which is what rolls the savepoint back — before it is recorded and
swallowed. The evaluator is
:func:`app.services.alerting.evaluate_report`, resolved through
:func:`importlib.import_module` on each call rather than imported here: ``ingest`` has to
import and run before that module lands, and resolving it outside the savepoint's
``except`` keeps a missing module a loud ``ModuleNotFoundError`` rather than a per-report
record that would hide the defect. :func:`set_evaluator` installs a test's own callable,
and :func:`reset_ingest_state` clears the window, the hook and both stage records.

A failed savepoint is recorded once a burst and stays visible
-------------------------------------------------------------
Swallowing the failure keeps the report accepted, but a systematic defect would otherwise
freeze breach counts and the discovered-service inventory while ingest still answers
``202`` and ``GET /api/v1/system/health`` stays green (plan 0.14.2). Each stage therefore
records its failure three ways, all carrying the same redacted, bounded text
(:func:`_stage_error_text`):

* one ``ERROR`` record naming the job and carrying ``host_id`` and ``sequence`` as
  structured fields beside the message (plan 0.14.1);
* one ``job_runs`` row per burst — ``job`` is :data:`JOB_INGEST_EVALUATION` or
  :data:`JOB_INGEST_DISCOVERY`, matching the job name the health report publishes, and
  ``run_key`` is ``<host_id>:<UTC minute>`` — inserted in its own savepoint and its own
  ``try`` so a bookkeeping write that cannot land logs one redacted warning and never
  fails the accepted report;
* a :class:`StageFailure` in :func:`failure_report`, which
  :func:`app.workers.scheduler.status` maps onto a ``WorkerStatus`` so a failing stage
  turns the ``workers`` component of both health endpoints ``ok=false``.

A burst is a :data:`STAGE_FAILURE_INTERVAL_SECONDS` window anchored at that stage's last
recorded failure: the first failure in the window logs and writes, and every further
failure inside it does neither — one line and one row per stage per minute instead of one
per report at fleet cadence. The stage reports itself failing until
:data:`STAGE_FAILURE_VISIBILITY_SECONDS` have passed since its last failure of any kind; a
successful report moves ``last_run_at`` but does not clear a fresh failure, so one failing
host cannot be masked by its neighbours' successful reports, and the failure decays on its
own.
"""

from __future__ import annotations

import importlib
import logging
from collections import OrderedDict
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final, Protocol, cast

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Host, HostStatus, JobRun
from app.influx.client import build_points, get_influx
from app.schemas.agent import AgentReport, ReportAck
from app.schemas.common import AppError, ErrorCode
from app.services import alerting, discovery, realtime, topology, uptime
from app.services.realtime import TOPIC_FLEET
from app.settings import redact

__all__ = [
    "ADMIN_OWNED_STATUSES",
    "JOB_INGEST_DISCOVERY",
    "JOB_INGEST_EVALUATION",
    "MAX_STAGE_ERROR_CHARS",
    "MAX_TRACKED_HOSTS",
    "RECENT_SEQUENCES_PER_HOST",
    "STAGE_FAILURE_INTERVAL_SECONDS",
    "STAGE_FAILURE_VISIBILITY_SECONDS",
    "Evaluator",
    "StageFailure",
    "failure_report",
    "ingest_report",
    "reset_ingest_state",
    "set_evaluator",
]

logger = logging.getLogger(__name__)

# How many recent sequences are remembered per host. A retry follows its original within
# seconds — the agent spools a report the backend could not take and flushes in sequence
# order — so a window of sixty-four reports is minutes of cadence, while being bounded it
# keeps the process's memory flat whatever the uptime.
RECENT_SEQUENCES_PER_HOST: Final[int] = 64

# How many hosts' windows are held in memory. The plan sizes the fleet at 200 hosts
# (plan 0.3.3); the window keeps five times that, so hosts created and deleted forever
# cannot grow it without bound.
MAX_TRACKED_HOSTS: Final[int] = 1000

# ``hosts.agent_version`` and the report schema both admit 64 characters, so this is the
# write-side bound: a longer version string is clamped here rather than failing the report
# insert.
_AGENT_VERSION_MAX_CHARS: Final[int] = 64

# The one envelope this module publishes once a report's samples have landed
# (plan 0.4.5, docs/api.md).
_METRIC_SUMMARY_TYPE: Final[str] = "host.metric_summary"

# Where the production evaluator lives. Resolved on each call and never imported at
# module load, so this package imports before that module exists (module docstring).
_EVALUATOR_MODULE: Final[str] = "app.services.alerting"

# The two ``hosts.status`` values no agent-facing path may lift back to ``up``.
# ``disabled`` is an administrator's decision that ``PATCH /hosts/{id}`` alone reverses,
# and ``auth_failed`` records a host whose agent token was revoked after repeated
# authentication failures. A report arriving for either leaves the status exactly as the
# admin path set it: the host's own agent is not the authority on its enablement. Exported
# because :mod:`app.services.presence` applies the same rule to the availability
# transitions its control-channel events drive.
ADMIN_OWNED_STATUSES: Final[frozenset[str]] = frozenset(
    {HostStatus.auth_failed.value, HostStatus.disabled.value}
)

# The two ingest stage names: the ``job`` value of the stage's ``job_runs`` row and the
# ``jobs[].job`` entry the health report publishes, so an operator correlates the durable
# failure record with the health report by the same name (plan 0.7.4, 0.14.2).
JOB_INGEST_EVALUATION: Final[str] = "ingest_evaluation"
JOB_INGEST_DISCOVERY: Final[str] = "ingest_discovery"

# How long one recorded failure silences the next failures of the same stage. A systematic
# defect fails on every report, and the 200-host fleet (plan 0.3.3) sends hundreds of
# reports a minute: without a window that is hundreds of ERROR records and hundreds of
# ``job_runs`` rows a minute, which is what an operator cannot read. Sixty seconds bounds
# the line and the row to one per stage per minute while still showing a new defect within
# a minute of it starting.
STAGE_FAILURE_INTERVAL_SECONDS: Final[float] = 60.0

# How long a stage keeps reporting itself failing after its last failure of any kind. Three
# minutes spans several report intervals and several health polls, so an operator — and the
# dashboard — has time to see the failure, while a one-off failure decays on its own
# instead of holding the workers component red until someone intervenes. A successful
# report does not clear it: one host's ingest defect must not be hidden by the rest of the
# fleet succeeding.
STAGE_FAILURE_VISIBILITY_SECONDS: Final[float] = 180.0

# How long the redacted failure text may be wherever a stage publishes it — the log
# record, ``job_runs.result`` and the health body. The same 300 characters the scheduler
# bounds every job's ``last_error`` to (``app.workers.scheduler.MAX_ERROR_CHARS``), so one
# stage's text cannot make a health answer larger than any loop's.
MAX_STAGE_ERROR_CHARS: Final[int] = 300

_ELLIPSIS: Final[str] = "\u2026"

# The process-local dedupe window: host id -> the sequences claimed for evaluation, in
# insertion order so the oldest sequence of a host — and the oldest host — is evicted
# first.
_recent_sequences: OrderedDict[str, OrderedDict[int, None]] = OrderedDict()

# A test's evaluator, standing in for app.services.alerting.evaluate_report. ``None``
# means resolve the production one.
_evaluator: Evaluator | None = None


@dataclass(frozen=True)
class StageFailure:
    """One ingest stage's failure state, as the health report publishes it.

    ``job`` is :data:`JOB_INGEST_EVALUATION` or :data:`JOB_INGEST_DISCOVERY`;
    ``last_run_at`` is the last report that stage completed successfully and stays
    ``None`` until one does; ``last_error`` is the redacted, bounded failure text while
    the stage is failing and ``None`` once the visibility window has passed with no
    further failure.
    """

    job: str
    last_run_at: datetime | None
    last_error: str | None


class _StageState:
    """The process-local failure record one ingest stage keeps.

    Three timestamps answer the three questions the record exists for: ``last_failure_at``
    anchors the visibility window :meth:`report` decides on, ``last_recorded_at`` anchors
    the burst window :meth:`failed` decides on, and ``last_success_at`` is the
    ``last_run_at`` the health report publishes. Nothing here is durable: the durable copy
    of a burst is its ``job_runs`` row, and a restart starts every stage healthy until it
    fails again.
    """

    def __init__(self, job: str) -> None:
        self.job = job
        self.last_failure_at: datetime | None = None
        self.last_recorded_at: datetime | None = None
        self.last_success_at: datetime | None = None
        self.last_error: str | None = None

    def failed(self, moment: datetime, text: str) -> bool:
        """Record a failure at ``moment``; return whether it opens a new burst.

        ``text`` replaces the kept error whichever failure produced it — the latest
        failure is the one an operator acts on — but only a failure
        :data:`STAGE_FAILURE_INTERVAL_SECONDS` after the last recorded one opens a new
        burst, so the caller logs and writes for that failure alone.
        """
        self.last_failure_at = moment
        self.last_error = text
        if self.last_recorded_at is not None:
            elapsed = (moment - self.last_recorded_at).total_seconds()
            if elapsed < STAGE_FAILURE_INTERVAL_SECONDS:
                return False
        self.last_recorded_at = moment
        return True

    def succeeded(self, moment: datetime) -> None:
        """Record a successful run at ``moment``, moving ``last_run_at`` only.

        A success never clears a failure: a stage whose savepoint is broken fails on the
        one report that breaks it while every other host succeeds, so clearing on success
        would hide exactly the defect this record exists to show. The failure decays when
        :data:`STAGE_FAILURE_VISIBILITY_SECONDS` pass instead.
        """
        self.last_success_at = moment

    def report(self, moment: datetime) -> StageFailure:
        """Return this stage's health record as of ``moment``.

        ``last_error`` is published while ``moment`` is still inside
        :data:`STAGE_FAILURE_VISIBILITY_SECONDS` of the last failure and ``None`` after it,
        so the workers component returns to ``ok`` on its own once the stage has stopped
        failing.
        """
        failing = (
            self.last_failure_at is not None
            and (moment - self.last_failure_at).total_seconds() < STAGE_FAILURE_VISIBILITY_SECONDS
        )
        return StageFailure(
            job=self.job,
            last_run_at=self.last_success_at,
            last_error=self.last_error if failing else None,
        )

    def reset(self) -> None:
        """Forget every outcome, so the stage reports healthy and never ran."""
        self.last_failure_at = None
        self.last_recorded_at = None
        self.last_success_at = None
        self.last_error = None


# The two stage records, in the order the health report publishes them: evaluation first,
# then discovery — the order ingest runs them in.
_STAGE_STATES: dict[str, _StageState] = {
    JOB_INGEST_EVALUATION: _StageState(JOB_INGEST_EVALUATION),
    JOB_INGEST_DISCOVERY: _StageState(JOB_INGEST_DISCOVERY),
}


class Evaluator(Protocol):
    """The alert evaluation ingest calls for each report that is not a duplicate.

    Structurally identical to :func:`app.services.alerting.evaluate_report`, the single
    place a threshold decision is made (plan 0.4.6): a coroutine taking the host row, the
    report in hand, the caller's session and the receipt instant. Declaring the call as a
    protocol keeps the two sides in agreement and lets a test inject its own evaluator
    without importing that module.
    """

    async def __call__(
        self,
        host: Host,
        report: AgentReport,
        *,
        session: AsyncSession,
        now: datetime | None = None,
    ) -> None:
        """Evaluate ``report`` against the rules that apply to ``host``."""


def set_evaluator(evaluator: Evaluator | None) -> None:
    """Install ``evaluator`` as the callable ingest uses, or clear it with ``None``.

    Not a production operation: the backend always evaluates through
    :func:`app.services.alerting.evaluate_report`, which this hook returns to when it is
    cleared. It exists so a test can drive ingest's ordering, its savepoint and its
    failure path without a real rule set.
    """
    global _evaluator
    _evaluator = evaluator


def reset_ingest_state() -> None:
    """Clear the dedupe window, any installed evaluator and both stage records, for tests.

    Not a production operation: a restart clears them all, and a report the window no
    longer holds is treated as new rather than lost.
    """
    global _evaluator
    _recent_sequences.clear()
    _evaluator = None
    for state in _STAGE_STATES.values():
        state.reset()


def failure_report(*, now: datetime | None = None) -> tuple[StageFailure, ...]:
    """Return both ingest stages' failure records, evaluation first then discovery.

    :func:`app.workers.scheduler.status` maps these onto ``WorkerStatus`` entries, so a
    swallowed savepoint failure turns the ``workers`` component of ``GET /healthz`` and
    ``GET /api/v1/system/health`` false with the stage's job name and redacted text
    (plan 0.14.2). ``now`` is normalised the way a report's receipt time is — a naive
    value is read as UTC and ``None`` means now — so a caller cannot place the visibility
    window hours away from the moment it meant.
    """
    moment = _receipt_moment(now)
    return tuple(state.report(moment) for state in _STAGE_STATES.values())


async def ingest_report(
    report: AgentReport,
    host: Host,
    *,
    session: AsyncSession,
    received_at: datetime | None = None,
) -> ReportAck:
    """Ingest one report from an authenticated host's agent and answer its ack.

    In order: refuse a report naming another host, claim its sequence against the recent
    window, evaluate the report in hand, run service discovery, update the host row and
    open or refresh its ``up`` interval — and resolve an open synthetic ``host_down``
    alert, which is idempotent: one lookup that writes nothing when the host has none,
    and per-host overrides never apply to its system-owned rule — record the inventory
    for the topology cache, commit — and only then write the samples to InfluxDB and
    publish the report's headline values (plan 0.3.2, 0.3.3, 0.4.2, 0.4.5, 0.4.6).

    ``received_at`` is the backend receipt time the host row and the availability
    interval are stamped with; a naive value is read as UTC, and ``None`` means now.
    It is never ``report.collected_at``, which is the host's own clock: liveness and
    alert windows are measured on the fleet clock (plan 0.4.2).

    A report whose ``(host_id, sequence)`` the window already holds skips evaluation and
    discovery and answers ``duplicate=True``, while its samples are still written. An
    ``AppError`` from the time-series store propagates unchanged — ``503
    storage_unavailable`` makes the agent spool and retry, ``422 validation_error`` is a
    permanent rejection it must not retry — and the commit above it has already made the
    evaluation, the host row and the interval durable. A failure before that commit
    releases the claimed sequence, so the agent's retry is scored rather than assumed.
    """
    moment = _receipt_moment(received_at)
    _require_report_host(report, host)

    host_id = host.id
    claimed = _claim_sequence(host_id, report.sequence)
    duplicate = not claimed
    durable = False
    try:
        if claimed:
            # Resolved before the savepoint and outside its ``except``: a missing
            # evaluator module is a defective deployment and must be loud.
            evaluator = _resolve_evaluator()
            await _run_evaluation(evaluator, host, report, session=session, now=moment)
            await _run_discovery(session, host, report, now=moment)

        _apply_host_updates(host, report, moment)
        # Before the host's status is read below: the accepted report lifts a host the
        # liveness sweep marked ``degraded`` back to ``up`` and resolves an open synthetic
        # host_down alert (plan 0.4.6). The resolution is one indexed lookup that writes
        # nothing when the host has no open host_down instance, and no per-host override
        # applies to its system-owned rule. ``disabled`` and ``auth_failed`` are the
        # administrator's to lift, never a report's.
        if host.status not in ADMIN_OWNED_STATUSES:
            await uptime.mark_up(session, host, moment)
            await alerting.host_up(session, host, now=moment)

        # Every accepted report, a duplicate included: a retried report's samples still
        # land, so its inventory is still the host's latest. record_inventory never
        # raises, which is why no savepoint or try wraps it.
        topology.record_inventory(
            host_id,
            report.inventory,
            host_name=host.name,
            host_status=host.status,
            last_report_at=moment,
            report_interval_seconds=host.report_interval_seconds,
        )
        realtime.hub.mark_host_known(host_id)

        # The load-bearing order (plan 0.3.3): evaluation, discovery, the host row and the
        # up interval must be durable BEFORE InfluxDB is touched, so a storage outage
        # cannot roll alert state back and the agent's retry is deduplicated against a
        # committed evaluation.
        await session.commit()
        durable = True
    finally:
        # A report that failed before its commit is re-evaluable: nothing it did is
        # durable, so the retry must be scored rather than treated as already answered.
        if claimed and not durable:
            _release_sequence(host_id, report.sequence)

    points = build_points(report)
    await get_influx().write_samples(points)

    # After the write succeeded, and only then: the summary describes values that are in
    # the store. A store failure propagates above this line.
    realtime.publish(
        TOPIC_FLEET,
        _METRIC_SUMMARY_TYPE,
        _metric_summary(report),
        now=moment,
    )
    # The agent's own buffer lost these reports (plan 0.4.2). An observation rather than
    # an operator action, so it is logged and writes no ``host_actions`` row — plan 0.4.3
    # audits actions, and a log line is where a dropped sample belongs. The host and the
    # sequence ride as structured fields (plan 0.14.1): the collector filters on
    # ``host_id`` and ``sequence`` without parsing the message.
    if report.spool_dropped > 0:
        logger.warning(
            "agent spool dropped %d report(s)",
            report.spool_dropped,
            extra={"host_id": host_id, "sequence": report.sequence},
        )
    # One outcome record per accepted report, at DEBUG: the 200-host fleet (plan 0.3.3)
    # sends hundreds of reports a minute, and at INFO those records would bury the
    # WARN/ERROR records an operator reads a log for. The identifiers and the outcome ride
    # as structured fields (plan 0.14.1), so a collector filters on them without parsing
    # the message.
    logger.debug(
        "agent report ingested",
        extra={
            "host_id": host_id,
            "sequence": report.sequence,
            "duplicate": duplicate,
            "points": len(points),
            "spool_dropped": report.spool_dropped,
        },
    )
    return ReportAck(accepted=True, duplicate=duplicate)


def _receipt_moment(received_at: datetime | None) -> datetime:
    """Return the instant ingest treats as the report's receipt on the fleet clock.

    An aware timestamp is normalised to UTC and a naive one is read as UTC — the rule
    :mod:`app.services.uptime`, :mod:`app.services.realtime` and
    :mod:`app.influx.queries` apply — so a caller that forgot its zone cannot place the
    receipt hours away from the moment it meant. ``None`` means now.
    """
    if received_at is None:
        return datetime.now(tz=UTC)
    if received_at.tzinfo is None or received_at.utcoffset() is None:
        return received_at.replace(tzinfo=UTC)
    return received_at.astimezone(UTC)


def _require_report_host(report: AgentReport, host: Host) -> None:
    """Refuse a report that names a host other than the authenticated agent.

    The agent token authenticates one host (plan 0.4.2, 0.7.3), so a body carrying
    another host's id is refused before any row is read or written: an agent may not
    write samples, service rows or inventory for a host it does not own.
    """
    if report.host_id != host.id:
        raise AppError(
            code=ErrorCode.forbidden,
            message="the report names a host other than the authenticated agent",
            status_code=403,
        )


def _claim_sequence(host_id: str, sequence: int) -> bool:
    """Claim ``(host_id, sequence)`` for evaluation; return whether this call got it.

    ``False`` means the window already holds the pair, so the report is a duplicate and
    its evaluation is skipped (plan 0.4.2). The read and the insert happen in one
    synchronous step with no await between them, which the event loop runs to
    completion: two attempts of one sequence that arrive together cannot both be told
    they are new.

    The window is bounded twice — :data:`RECENT_SEQUENCES_PER_HOST` sequences per host
    and :data:`MAX_TRACKED_HOSTS` hosts, oldest first — so it cannot grow with either
    the fleet or the uptime of the process.
    """
    seen = _recent_sequences.get(host_id)
    if seen is not None and sequence in seen:
        _recent_sequences.move_to_end(host_id)
        return False
    if seen is None:
        seen = OrderedDict()
        _recent_sequences[host_id] = seen
    else:
        _recent_sequences.move_to_end(host_id)
    seen[sequence] = None
    seen.move_to_end(sequence)
    while len(seen) > RECENT_SEQUENCES_PER_HOST:
        seen.popitem(last=False)
    while len(_recent_sequences) > MAX_TRACKED_HOSTS:
        _recent_sequences.popitem(last=False)
    return True


def _release_sequence(host_id: str, sequence: int) -> None:
    """Give back a claimed ``(host_id, sequence)`` after a failure before its commit.

    Nothing the report did reached the database, so the agent's retry must be scored
    again rather than answered as a duplicate. Releasing an absent sequence is a no-op.
    """
    seen = _recent_sequences.get(host_id)
    if seen is not None:
        seen.pop(sequence, None)


def _resolve_evaluator() -> Evaluator:
    """Return the evaluator this process calls for a report that is not a duplicate.

    A test's installed hook wins; otherwise :func:`app.services.alerting.evaluate_report`
    is looked up now, on this report. A missing module raises here, outside every
    ``except`` that could log and swallow it.
    """
    if _evaluator is not None:
        return _evaluator
    module = importlib.import_module(_EVALUATOR_MODULE)
    return cast(Evaluator, module.evaluate_report)


def _stage_error_text(error: BaseException) -> str:
    """Return ``error`` as one redacted, bounded line for the log, ``job_runs`` and health.

    The exception class is kept because it is what an operator acts on, the message goes
    through :func:`app.settings.redact` because a driver error can name a DSN carrying the
    database password and an HTTP client error can name a webhook URL, and the whole line
    is cut to :data:`MAX_STAGE_ERROR_CHARS` with a trailing ellipsis because it reaches a
    health response body — the same rule :func:`app.workers.scheduler._failure_text`
    applies to every loop's ``last_error``.
    """
    detail = redact(str(error)).strip()
    text = f"{type(error).__name__}: {detail}" if detail else type(error).__name__
    if len(text) <= MAX_STAGE_ERROR_CHARS:
        return text
    return text[: MAX_STAGE_ERROR_CHARS - 1] + _ELLIPSIS


async def _record_stage_failure(
    session: AsyncSession,
    *,
    job: str,
    summary: str,
    host_id: str,
    sequence: int,
    error: BaseException,
    now: datetime,
) -> None:
    """Record one ingest stage's failure for the log, ``job_runs`` and the health report.

    One shared path for evaluation and discovery, so both stages record a failure the same
    way (plan 0.14.1, 0.14.2). A failure inside the stage's burst window — less than
    :data:`STAGE_FAILURE_INTERVAL_SECONDS` since the last recorded one — logs nothing and
    writes no row: the burst already logged its ``ERROR`` record and wrote its
    ``job_runs`` row, and repeating them hundreds of times a minute is what buries the
    records an operator reads. A failure that opens a burst logs one ``ERROR`` record
    naming the job with ``host_id`` and ``sequence`` as structured fields, then inserts
    one ``job_runs`` row whose unique ``(job, run_key)`` pair makes a repeated insert a
    no-op.

    The insert runs in its own savepoint and its own ``try``: a bookkeeping write that
    cannot land must never fail the accepted report, and when it fails one redacted
    warning says so with the job and host as structured fields. The text is redacted and
    bounded by :func:`_stage_error_text` before it reaches any of the three.
    """
    text = _stage_error_text(error)
    if not _STAGE_STATES[job].failed(now, text):
        return
    logger.error(
        "%s: %s",
        summary,
        text,
        extra={"job": job, "host_id": host_id, "sequence": sequence},
    )
    # A ULID host id is 26 characters and the minute stamp 17, so the key is at most 44
    # characters — well inside ``job_runs.run_key``'s 128. One key per host per UTC minute
    # is the durable half of the burst bound: two failures of one host inside one minute
    # name the same row, and the unique key makes the second insert a no-op.
    run_key = f"{host_id}:{now.strftime('%Y-%m-%dT%H:%MZ')}"
    try:
        async with session.begin_nested():
            await session.execute(
                pg_insert(JobRun)
                .values(
                    job=job,
                    run_key=run_key,
                    started_at=now,
                    finished_at=now,
                    result=f"failed: {text}",
                )
                .on_conflict_do_nothing(index_elements=["job", "run_key"])
            )
    except Exception as write_error:
        logger.warning(
            "ingest stage %s failure record could not be written: %s",
            job,
            _stage_error_text(write_error),
            extra={"job": job, "host_id": host_id},
        )


async def _run_evaluation(
    evaluator: Evaluator,
    host: Host,
    report: AgentReport,
    *,
    session: AsyncSession,
    now: datetime,
) -> None:
    """Evaluate one report in its own savepoint, keeping the report accepted if it fails.

    The exception is caught outside the ``async with`` block because the savepoint rolls
    back only when the error leaves it: catching inside would keep whatever half-written
    alert rows the evaluator had made. The failure is recorded through
    :func:`_record_stage_failure` — one ``ERROR`` record and one ``job_runs`` row per
    burst, and the stage reported failing in health — so a defect here costs that report's
    evaluation and never the report itself, and stays visible while it lasts (plan 0.4.6,
    0.14.2). A savepoint that commits moves the stage's ``last_run_at``.
    """
    host_id = host.id
    sequence = report.sequence
    try:
        async with session.begin_nested():
            await evaluator(host, report, session=session, now=now)
    except Exception as error:
        await _record_stage_failure(
            session,
            job=JOB_INGEST_EVALUATION,
            summary="alert evaluation failed",
            host_id=host_id,
            sequence=sequence,
            error=error,
            now=now,
        )
    else:
        _STAGE_STATES[JOB_INGEST_EVALUATION].succeeded(now)


async def _run_discovery(
    session: AsyncSession,
    host: Host,
    report: AgentReport,
    *,
    now: datetime,
) -> None:
    """Run service discovery for one report in its own savepoint.

    :func:`app.services.discovery.apply_inventory` lets a database error propagate so a
    half-written transition cannot disagree with the service row; rolling back to this
    savepoint is what makes that safe for ingest. The failure is recorded through
    :func:`_record_stage_failure` — the path evaluation takes too — so discovery costs
    that report's services and never the accepted report, and a systematic defect is
    visible in ``job_runs`` and in health (plan 0.4.6, 0.14.2).
    """
    host_id = host.id
    sequence = report.sequence
    try:
        async with session.begin_nested():
            await discovery.apply_inventory(
                session, host, report.inventory, report.services, now=now
            )
    except Exception as error:
        await _record_stage_failure(
            session,
            job=JOB_INGEST_DISCOVERY,
            summary="service discovery failed",
            host_id=host_id,
            sequence=sequence,
            error=error,
            now=now,
        )
    else:
        _STAGE_STATES[JOB_INGEST_DISCOVERY].succeeded(now)


def _apply_host_updates(host: Host, report: AgentReport, moment: datetime) -> None:
    """Record on the host row what this accepted report says about the host.

    ``last_report_at`` is the BACKEND receipt time and never ``report.collected_at``:
    liveness and alert windows are measured on the fleet clock, so a fast host clock
    cannot look alive while silent and a slow one cannot stretch a window (plan 0.4.2).
    ``clock_offset_ms`` is stored verbatim — the ``clock_skew`` warning for an offset
    beyond 60 seconds is derived from this column at read time, so no second flag and no
    threshold lives here. ``agent_version`` is written only when the report carries one:
    ``hosts.agent_version`` and the schema both admit 64 characters, so a longer version
    is clamped rather than failing the whole report, and an absent version never erases a
    known one.
    """
    host.last_report_at = moment
    host.report_interval_seconds = report.interval_seconds
    host.clock_offset_ms = report.clock_offset_ms
    version = report.agent_version.strip()
    if version:
        host.agent_version = version[:_AGENT_VERSION_MAX_CHARS]


def _metric_summary(report: AgentReport) -> dict[str, Any]:
    """Return the ``host.metric_summary`` payload for one report (docs/api.md).

    The six headline members the dashboard stream carries once a report's samples have
    landed: ``cpu_percent`` is ``100 - usage_idle`` because the report carries the idle
    share and never a derived total (plan 0.4.6), and ``None`` for a report whose cycle
    carried no CPU measurement — the agent omits the family rather than publishing a
    zero idle share that would read as 100% busy; ``disk_percent`` is the fullest
    filesystem's ``used_percent``, and ``None`` for a host that reported no filesystem;
    the two network rates are sums over the interfaces the host reported.
    """
    metrics = report.metrics
    return {
        "host_id": report.host_id,
        "cpu_percent": None if metrics.cpu is None else 100.0 - metrics.cpu.usage_idle,
        "mem_percent": metrics.mem.used_percent,
        "disk_percent": max((disk.used_percent for disk in metrics.disk), default=None),
        "net_recv_bps": sum((interface.recv_bps for interface in metrics.net), 0.0),
        "net_sent_bps": sum((interface.sent_bps for interface in metrics.net), 0.0),
    }
