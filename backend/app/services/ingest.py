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
leaves the block — which is what rolls the savepoint back — before it is logged through
``app.settings.redact`` and swallowed. The evaluator is
:func:`app.services.alerting.evaluate_report`, resolved through
:func:`importlib.import_module` on each call rather than imported here: ``ingest`` has to
import and run before that module lands, and resolving it outside the savepoint's
``except`` keeps a missing module a loud ``ModuleNotFoundError`` rather than a per-report
warning that would hide the defect. :func:`set_evaluator` installs a test's own callable,
and :func:`reset_ingest_state` clears both the window and the hook.
"""

from __future__ import annotations

import importlib
import logging
from collections import OrderedDict
from datetime import UTC, datetime
from typing import Any, Final, Protocol, cast

from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Host, HostStatus
from app.influx.client import build_points, get_influx
from app.schemas.agent import AgentReport, ReportAck
from app.schemas.common import AppError, ErrorCode
from app.services import alerting, discovery, realtime, topology, uptime
from app.services.realtime import TOPIC_FLEET
from app.settings import redact

__all__ = [
    "ADMIN_OWNED_STATUSES",
    "MAX_TRACKED_HOSTS",
    "RECENT_SEQUENCES_PER_HOST",
    "Evaluator",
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

# The process-local dedupe window: host id -> the sequences claimed for evaluation, in
# insertion order so the oldest sequence of a host — and the oldest host — is evicted
# first.
_recent_sequences: OrderedDict[str, OrderedDict[int, None]] = OrderedDict()

# A test's evaluator, standing in for app.services.alerting.evaluate_report. ``None``
# means resolve the production one.
_evaluator: Evaluator | None = None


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
    """Clear the dedupe window and any installed evaluator, for tests.

    Not a production operation: a restart clears both, and a report the window no longer
    holds is treated as new rather than lost.
    """
    global _evaluator
    _recent_sequences.clear()
    _evaluator = None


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
    # audits actions, and a log line is where a dropped sample belongs.
    if report.spool_dropped > 0:
        logger.warning(
            "agent spool dropped %d report(s): host_id=%s sequence=%s",
            report.spool_dropped,
            host_id,
            report.sequence,
        )
    logger.info(
        "agent report ingested: host_id=%s sequence=%s duplicate=%s points=%d spool_dropped=%d",
        host_id,
        report.sequence,
        duplicate,
        len(points),
        report.spool_dropped,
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
    alert rows the evaluator had made. The failure is logged with its text redacted and
    swallowed, so a defect here costs that report's evaluation and never the report
    itself — the samples still land and the agent still gets its ack (plan 0.4.6).
    """
    host_id = host.id
    sequence = report.sequence
    try:
        async with session.begin_nested():
            await evaluator(host, report, session=session, now=now)
    except Exception as error:
        logger.warning(
            "alert evaluation failed: host_id=%s sequence=%s error=%s",
            host_id,
            sequence,
            redact(f"{type(error).__name__}: {error}").strip(),
        )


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
    savepoint is what makes that safe for ingest, and the failure is logged redacted and
    swallowed so discovery costs that report's services and never the accepted report
    (plan 0.4.6, and the contract stated in the discovery module's docstring).
    """
    host_id = host.id
    sequence = report.sequence
    try:
        async with session.begin_nested():
            await discovery.apply_inventory(
                session, host, report.inventory, report.services, now=now
            )
    except Exception as error:
        logger.warning(
            "service discovery failed: host_id=%s sequence=%s error=%s",
            host_id,
            sequence,
            redact(f"{type(error).__name__}: {error}").strip(),
        )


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
