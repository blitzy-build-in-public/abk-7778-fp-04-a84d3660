"""The 15-second host liveness sweep: the backend's ``liveness`` worker loop.

Plan 0.7.4 runs this loop every 15 s (``INTERVAL_SECONDS``) from
:mod:`app.workers.scheduler`, and its only question is how long ago each reporting
host's last accepted report arrived. Two thresholds come straight from plan 0.4.6:

* **Past 1.5 report intervals** the host is ``degraded``. At the 30 s default that is
  45 s — one report missed outright plus half of the next — which tolerates the
  agent's ±1 s jitter and a spooled report arriving late without calling a healthy
  host late, while still showing a host that has missed a cadence well before it is
  declared down. ``degraded`` is a write to ``hosts.status`` only, the one value
  ``GET /hosts?status=`` and the fleet filter read.
* **At three report intervals** — 90 s at the default — the host is ``down``. Three
  missed cadences is the point plan 0.4.6 fixes for a host that has stopped
  reporting, and it matches ``STALE_AFTER_INTERVALS`` in
  :mod:`app.services.topology`, so the graph and the fleet list agree about when a
  host stopped reporting.

The age is measured from ``hosts.last_report_at``, the **backend receipt time** of
the last accepted report, never from the host's own clock: a host with a fast clock
cannot look alive while it is silent and a slow one cannot stretch its window
(plan 0.4.2, "Clock handling"). Both thresholds are multiples of the host's own
``report_interval_seconds``, so a host reporting at 60 s is judged on its cadence
rather than the 30 s default.

Intervals and the synthetic ``host_down`` alert
-----------------------------------------------
:mod:`app.services.uptime` is the only writer of ``host_status_events``, so this
worker never inserts, updates or closes an interval itself: at three intervals it
calls :func:`app.services.uptime.mark_down` with reason ``silence``, which closes
the open interval, opens the ``down`` interval, sets ``hosts.status`` to ``down``,
flushes and publishes. ``degraded`` must never open an interval — the SLA report
reads that table, so recording a late host there would split one availability
window into segments and move every figure computed from it (plan 0.4.6) — and a
degraded host therefore stays inside its open ``up`` interval.

The synthetic ``host_down`` alert plan 0.4.6 attaches to the same three-interval
threshold is opened by :func:`app.services.alerting.host_down` inside that same
savepoint, right after ``uptime.mark_down``, with the instance's ``started_at`` at
the backdated threshold instant so its incident begins when the ``down`` interval
does. Its rule is system-owned — name ``Host down``, metric ``host.alive`` — created
on first use, hidden from the rules screen and never evaluated from a report, so the
host's metric alerts are left intact but not re-evaluated (plan 0.4.6). A failure to
write either half rolls the savepoint back as a unit: the host keeps its open ``up``
interval and its status and is retried on the next tick. The availability interval
stays the sole input to SLA availability, while the incident count comes from
``alert_instances`` (plan 0.4.6, 0.10.2 row 9): a two-minute outage reads as one
incident because this sweep opened one instance for it.

Recovery is the ingest path's job: the next accepted report calls
:func:`app.services.uptime.mark_up`, which closes the ``down`` interval and yields
the ``host_up`` event, and then :func:`app.services.alerting.host_up`, which resolves
the open host_down instance with an ``alert_resolved`` event and a resolution
notification. This sweep writes nothing for a recovery: re-running metric evaluation
from this tick for every down transition is the cost
:func:`app.services.alerting.sweep` avoids by skipping a host silent past three
intervals.

The uptime interval closer and this loop
----------------------------------------
Plan 0.7.4's "Uptime interval closer | Every 60s" row is served by the registered
60 s ``uptime_closer`` job in :mod:`app.workers.scheduler`, whose tick calls
:func:`app.services.uptime.reconcile_open_intervals` on a session of its own:
idempotent, a no-op on an already-closed interval, and a single query on a fleet
whose intervals already agree with ``hosts.status``.

Every interval close stays structural inside the uptime transitions themselves:
an interval is opened by :func:`app.services.uptime.mark_down` and closed by
:func:`app.services.uptime.mark_up` or :func:`app.services.uptime.close_open_interval`
inside the transition that implies it, guarded by ``ended_at IS NULL`` and a
``FOR UPDATE`` lock on the open row, so no interval can be left open against a host
that resumes reporting and none can be closed twice. This 15 s worker still runs
:func:`.reconcile` once on its first tick (below), so a tick that ran before, or
without, the lifespan's pass classifies hosts against a repaired interval set rather
than one the previous process left inconsistent.

Reconciliation on the first tick
--------------------------------
:mod:`app.main`'s lifespan reconciles before it starts the scheduler, and this
worker's first tick reconciles once more behind a module flag.
:func:`app.services.uptime.reconcile_open_intervals` is idempotent by construction —
after one pass every host has at most one open interval and it matches its status —
so the second pass repairs nothing and costs one query. The point of the second call
is that this worker then needs no lifespan at all: a tick that ran before, or without,
the lifespan's pass would otherwise classify hosts against a half-repaired interval
set, and a test driving :func:`run` directly would depend on startup ordering it never
asked for. The flag is set only once a tick that reconciled has committed, never before
the repair: a transient failure on the first tick — the database still coming up at
startup, say — raises once for the scheduler to record, and the next tick repairs
again instead of leaving orphaned open intervals disagreeing with ``hosts.status`` for
the life of the process.

Why the down instant is backdated
---------------------------------
A host that has been silent for 100 s went down when its silence reached three
intervals — at ``last_report_at + 3 * interval`` — not when the 15 s tick happened
to notice. The ``down`` interval therefore starts, and the ``up`` interval ends, at
that threshold instant, so a boundary depends only on the host's own last report
and not on the sweep's 15-second phase.

Candidates, and why a repeat tick is a no-op
--------------------------------------------
Candidates are the hosts in status ``up`` or ``degraded`` whose ``last_report_at``
is not NULL, ordered by ``last_report_at``. ``pending`` (never reported), ``auth_failed``,
``disabled`` and ``down`` are excluded: the first three are states the sweep has no
business overwriting, and a host already marked ``down`` leaves the candidate set —
which is what makes a repeating tick act only on a state change and write nothing
otherwise (plan 0.7.4). ``report_interval_seconds`` only has a ``> 0`` check
constraint and varies per host, so the age comparison is made per host in Python
rather than behind one coarse SQL cutoff. The read is the plan's
``ix_hosts_last_report_at`` index in stalest-first order and is capped at
:data:`MAX_CANDIDATES` — ten times the 200-host sizing target of plan 0.1.3 — which is
what makes the cap safe: a fleet larger than the bound classifies its most overdue
hosts first, so a bounded tick never starves a high-id host that has just enrolled.

Sessions, savepoints and transactions
-------------------------------------
:func:`run` opens its own session through :func:`app.db.session.session_scope` for
each tick — the block a worker opens for itself, never the request dependency — and
hands it to :func:`sweep`, which takes the session so a test can drive it directly.
Neither function commits: the scope commits on a clean exit and rolls back on
failure. A host whose transition raises is isolated behind a savepoint of its own —
``session.begin_nested()``, the pattern :mod:`app.workers.retention` uses per table — so
that host's write rolls back alone and the rest of the fleet is still classified; the
savepoint is taken only on the two paths that write, so a tick where nothing has gone
silent costs no extra round trip. Inside the savepoint the host row is re-read under
``FOR UPDATE`` and the write is skipped when a report or another transition landed since
the candidate SELECT, so a stale candidate can never open a down interval for a host that
has just reported. The host whose transition raised is recorded in
``SweepReport.failed``, and :func:`run` raises :class:`LivenessError` once the transaction
has committed, so the scheduler records the job's ``last_error`` for
``GET /api/v1/system/health`` while every other host's transition from the same tick
stays committed (plan 0.7.4, 0.14.2). A failure outside the per-host work — the
candidate SELECT itself — is deliberately not swallowed either, so the scheduler records
it against the ``liveness`` job for ``GET /api/v1/system/health`` and retries on the next
tick (plan 0.7.4). This worker writes no progress file and no ``job_runs`` row: the
durable record of what it decided is the interval ``uptime.mark_down`` writes and, on
the down path, the synthetic alert instance ``alerting.host_down`` opens beside it
(plan 0.7.4).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Final

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import lazyload

from app.db.models import Host, HostStatus
from app.db.session import session_scope
from app.services import alerting, realtime, uptime
from app.settings import redact

__all__ = [
    "DEGRADED_AFTER_INTERVALS",
    "DOWN_AFTER_INTERVALS",
    "INTERVAL_SECONDS",
    "MAX_CANDIDATES",
    "LivenessError",
    "SweepReport",
    "reconcile",
    "run",
    "sweep",
]

logger = logging.getLogger(__name__)

#: The loop's cadence: plan 0.7.4 runs the host liveness sweep every 15 s.
INTERVAL_SECONDS: Final[float] = 15.0

#: Plan 0.4.6: a host whose last accepted report is older than 1.5 report intervals
#: is marked ``degraded``, and at three intervals — 90 s at the default 30 s cadence
#: — it is marked ``down``.
DEGRADED_AFTER_INTERVALS: Final[float] = 1.5
DOWN_AFTER_INTERVALS: Final[float] = 3.0

# The 30 s report interval when a host row carries none. The column is NOT NULL with
# a `> 0` check constraint, and this fallback matches the schema default and the
# plan's default cadence (plan 0.4.2).
_DEFAULT_REPORT_INTERVAL_SECONDS: Final[float] = 30.0

# The bound on one tick's candidate set: ten times the 200-host sizing target of plan
# 0.1.3, so a fleet inside that target is classified in full and a fleet beyond it is
# classified stalest-first rather than scanned without limit. `app.services.alerting`
# applies the same order of magnitude to one `GET /alerts` page.
MAX_CANDIDATES: Final[int] = 2_000

# The interval reason a silent host is marked down with: one of the controlled tokens
# app.services.uptime documents (`uptime.OPEN_REASONS`) and the spelling its
# `mark_down` docstring names for this caller.
_REASON_SILENCE: Final[str] = "silence"

# The one envelope this worker publishes (plan 0.4.5), in the spelling
# app.services.uptime uses for the same status change.
_FLEET_TOPIC: Final[str] = "fleet"
_HOST_STATUS_TYPE: Final[str] = "host.status"

# The sweep's candidate query. `Host.labels` is declared `lazy="selectin"`, so a
# plain `select(Host)` would issue a second query on every tick for a collection the
# sweep never reads; `lazyload` keeps the tick to one SELECT (the same reasoning as
# app.services.topology's named-column select). Ordering by `last_report_at` is what
# `ix_hosts_last_report_at` was created for — it serves both the ordering and the
# `IS NOT NULL` predicate — and it is what keeps the LIMIT from starving a host with a
# high id: the stalest hosts are always inside the bound.
_CANDIDATE_SELECT = (
    select(Host)
    .options(lazyload(Host.labels))
    .where(
        Host.status.in_((HostStatus.up.value, HostStatus.degraded.value)),
        Host.last_report_at.is_not(None),
    )
    .order_by(Host.last_report_at.asc(), Host.id.asc())
    .limit(MAX_CANDIDATES)
)

# Whether this process has already reconciled the availability intervals it inherited
# from the previous run. One reconcile per process is enough: repair is idempotent and
# the transitions of every later tick keep the rows consistent (see the module
# docstring, "Reconciliation on the first tick"). The flag is set only once a tick that
# reconciled has committed, so a transient first-tick failure is retried on the next
# tick rather than disabling reconciliation for the life of the process.
_reconciled: bool = False


@dataclass(frozen=True, slots=True)
class SweepReport:
    """The host ids one tick changed state for, grouped by the state it moved them to.

    Empty tuples mean the tick wrote nothing: a repeat at the same instant and a tick
    where no host has gone silent both report an empty result (plan 0.7.4: the sweep
    acts only on a state change). ``failed`` holds the host ids whose transition raised:
    each such host keeps its previous status and an open interval untouched, and is
    retried on the next tick.
    """

    degraded: tuple[str, ...] = ()
    down: tuple[str, ...] = ()
    failed: tuple[str, ...] = ()


def _as_utc(moment: datetime) -> datetime:
    """Return ``moment`` as an aware UTC datetime, reading a naive value as UTC."""
    if moment.tzinfo is None or moment.utcoffset() is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def _reference_now(now: datetime | None) -> datetime:
    """Return the clock a tick measures report age against, in UTC."""
    return datetime.now(UTC) if now is None else _as_utc(now)


def _announce_degraded(host_id: str, since: datetime) -> None:
    """Tell the realtime hub the host exists and publish its ``degraded`` state.

    Mirrors ``app.services.uptime._announce`` — private to that module — so a
    ``host.status`` envelope reads the same whichever service produced the change:
    the hub learns the host exists (idempotently, so ``host:<id>`` can be subscribed
    to), and one envelope carrying only the host id, the new status and the instant
    that state began reaches the ``fleet`` topic (plan 0.4.5). Both names are reached
    through the ``realtime`` module rather than bound here, so a test's
    ``realtime.reset_hub()`` takes effect.
    """
    realtime.hub.mark_host_known(host_id)
    realtime.publish(
        _FLEET_TOPIC,
        _HOST_STATUS_TYPE,
        {
            "host_id": host_id,
            "status": HostStatus.degraded.value,
            "since": since.isoformat(),
        },
    )


async def _locked_host_state(
    session: AsyncSession, host_id: str
) -> tuple[datetime | None, str] | None:
    """Re-read and lock the host row inside a transition's savepoint.

    Reads columns rather than the ORM entity: the identity map would hand back the
    instance the candidate SELECT loaded, whose age may already be stale. The
    ``FOR UPDATE`` lock is what serialises the transition against an accepted report
    for the same host.
    """
    row = (
        await session.execute(
            select(Host.last_report_at, Host.status).where(Host.id == host_id).with_for_update()
        )
    ).one_or_none()
    if row is None:
        return None
    return row.last_report_at, str(row.status)


def _log_skipped(host_id: str) -> None:
    """Log that the locked re-read found the host changed since the candidate read."""
    logger.info(
        "liveness transition skipped: a report or another transition landed "
        "since the candidate read",
        extra={"host_id": host_id},
    )


async def reconcile(session: AsyncSession) -> None:
    """Repair the availability intervals a crash or a restart left open (plan 0.7.4).

    Delegates to :func:`app.services.uptime.reconcile_open_intervals`, the one place
    that knows how to repair them: it closes every open interval but a host's newest and
    re-opens one interval of the status ``hosts.status`` implies, so after a pass every
    host has at most one open interval and it agrees with the host row. Idempotent by
    construction — a second pass repairs nothing — which is what makes it safe for both
    :mod:`app.main`'s lifespan and the first tick of :func:`run` to call it.

    Nothing is committed here: the caller's transaction commits, exactly as it does for
    :func:`sweep`. A repair is logged with its count only, because the rows it repaired
    carry host ids that :mod:`app.services.uptime` already names in its own log lines.
    """
    repairs = await uptime.reconcile_open_intervals(session)
    if repairs:
        logger.info(
            "liveness reconcile repaired open availability intervals",
            extra={"repaired": repairs},
        )


async def sweep(session: AsyncSession, *, now: datetime | None = None) -> SweepReport:
    """Classify every reporting host once and return what this tick changed.

    ``session`` is the caller's transaction and nothing is committed here. ``now`` is
    the reference clock, defaulting to the wall clock in UTC, and every age is
    measured from ``hosts.last_report_at`` — the backend receipt time, never the host
    clock (plan 0.4.2, "Clock handling"). For each candidate, stalest report first:

    * three intervals or more since the last accepted report -> ``down``: delegated to
      :func:`app.services.uptime.mark_down` with reason ``silence`` at the threshold
      instant ``last_report_at + 3 * interval``, which closes the open interval,
      opens the ``down`` interval, sets ``hosts.status`` and publishes; the same
      savepoint opens the synthetic ``host_down`` alert through
      :func:`app.services.alerting.host_down`, with the instance's ``started_at`` at
      that threshold instant;
    * more than 1.5 intervals and still ``up`` -> ``degraded``: ``hosts.status`` is
      written and the change published, with no interval written (plan 0.4.6);
    * otherwise nothing: no flush and no publish.

    Each transition runs inside its own savepoint and re-reads the host row under
    ``FOR UPDATE`` before writing: a report or another transition that landed since the
    candidate SELECT moved ``last_report_at`` or the status, so the transition is
    skipped and logged instead of overwriting a decision taken on stale columns. A host
    whose write raises is rolled back alone, logged with the host id and the redacted
    error, and recorded in ``SweepReport.failed``, while the rest of the fleet is still
    classified; that host keeps its previous status and an open interval untouched and
    is retried on the next tick. The candidate SELECT itself is not guarded — a failed
    read raises so the scheduler records the job's ``last_error`` and retries on the
    next tick.
    """
    moment = _reference_now(now)
    result = await session.execute(_CANDIDATE_SELECT)
    candidates = result.scalars().all()

    degraded: list[str] = []
    down: list[str] = []
    failed: list[str] = []
    for host in candidates:
        last_report = host.last_report_at
        if last_report is None:
            # The query excludes NULL; the guard keeps one unexpected row from failing
            # this tick's classification of every other host.
            continue
        reported_at = _as_utc(last_report)
        interval_seconds = float(host.report_interval_seconds or _DEFAULT_REPORT_INTERVAL_SECONDS)
        age = moment - reported_at

        down_after = timedelta(seconds=DOWN_AFTER_INTERVALS * interval_seconds)
        degraded_after = timedelta(seconds=DEGRADED_AFTER_INTERVALS * interval_seconds)

        # Read before any write: a rolled-back savepoint expires the instance, and a
        # lazy refresh of an expired attribute on the async engine raises instead of
        # loading, which would turn one host's failure into a failed tick.
        host_id = host.id
        status_before = host.status
        try:
            if age >= down_after:
                threshold = reported_at + down_after
                taken = False
                async with session.begin_nested():
                    # A report landing between the candidate SELECT above and this
                    # savepoint calls uptime.mark_up, which writes nothing while the
                    # open interval is already ``up``, so without this locked re-read
                    # the sweep would close that interval at the backdated threshold
                    # and open a down interval for a host that has just reported.
                    locked = await _locked_host_state(session, host_id)
                    if (
                        locked is not None
                        and locked[0] is not None
                        and _as_utc(locked[0]) == reported_at
                        and locked[1] in (HostStatus.up.value, HostStatus.degraded.value)
                    ):
                        await uptime.mark_down(
                            session,
                            host,
                            _REASON_SILENCE,
                            at=threshold,
                            now=moment,
                        )
                        await alerting.host_down(
                            session,
                            host,
                            opened_at=threshold,
                            now=moment,
                        )
                        taken = True
                if taken:
                    down.append(host_id)
                    logger.info(
                        "liveness transition: host marked down after silence",
                        extra={
                            "host_id": host_id,
                            "status": HostStatus.down.value,
                            "age_seconds": age.total_seconds(),
                            "interval_seconds": interval_seconds,
                        },
                    )
                else:
                    _log_skipped(host_id)
            elif age > degraded_after and status_before == HostStatus.up.value:
                since = reported_at + degraded_after
                taken = False
                async with session.begin_nested():
                    locked = await _locked_host_state(session, host_id)
                    if (
                        locked is not None
                        and locked[0] is not None
                        and _as_utc(locked[0]) == reported_at
                        and locked[1] == HostStatus.up.value
                    ):
                        host.status = HostStatus.degraded.value
                        await session.flush()
                        taken = True
                if taken:
                    # Published after the savepoint released: a change that rolled back
                    # is never announced to a browser.
                    _announce_degraded(host_id, since)
                    degraded.append(host_id)
                    logger.info(
                        "liveness transition: host marked degraded after silence",
                        extra={
                            "host_id": host_id,
                            "status": HostStatus.degraded.value,
                            "age_seconds": age.total_seconds(),
                            "interval_seconds": interval_seconds,
                        },
                    )
                else:
                    _log_skipped(host_id)
        except Exception as error:
            failed.append(host_id)
            logger.warning(
                "liveness transition failed: the host keeps its previous status "
                "and is retried on the next tick",
                extra={
                    "host_id": host_id,
                    "status": status_before,
                    "error_type": type(error).__name__,
                    "error": redact(str(error)),
                },
            )

    if not degraded and not down and not failed:
        logger.debug(
            "liveness sweep: no state change",
            extra={"reporting_hosts": len(candidates)},
        )
    elif failed:
        logger.warning(
            "liveness sweep: some hosts could not be classified",
            extra={
                "degraded": len(degraded),
                "down": len(down),
                "failed": len(failed),
                "reporting_hosts": len(candidates),
            },
        )
    return SweepReport(degraded=tuple(degraded), down=tuple(down), failed=tuple(failed))


class LivenessError(RuntimeError):
    """At least one host's liveness transition failed during a tick.

    :func:`sweep` never raises for one host: the savepoint isolates it and the rest of
    the fleet is classified. :func:`run` raises this once the session has committed, so
    the scheduler records the job's ``last_error`` and an operator sees the failure in
    ``GET /api/v1/system/health`` instead of a job that reports itself healthy while a
    silent host stays up.
    """


async def run(*, now: datetime | None = None) -> SweepReport:
    """Run one liveness sweep: the scheduler's 15-second tick.

    Callable with no arguments, which is how ``app.workers.scheduler`` runs it. The
    tick opens exactly one session through :func:`app.db.session.session_scope` —
    the block a worker opens for itself, never the request dependency — reconciles the
    inherited intervals until a tick that reconciled has committed, and hands the
    session to :func:`sweep`. ``now`` is the clock a test injects; the scheduler passes
    nothing and the wall clock answers. Exceptions propagate to the scheduler, which
    records them against the ``liveness`` job and retries on the next tick.

    A tick that changed something logs one summary line naming the two counts, so an
    operator reading the log sees the tick's outcome without one line per host; a tick
    that changed nothing logs nothing beyond :func:`sweep`'s own DEBUG line. When
    :func:`sweep` reports a host whose transition failed, this raises
    :class:`LivenessError` — but only after the session block has exited and
    committed, so the rest of the fleet's transitions from the same tick stay
    committed while the scheduler records the failure and the next tick retries that
    host.
    """
    global _reconciled
    moment = _reference_now(now)
    reconciled_now = False
    async with session_scope() as session:
        if not _reconciled:
            await reconcile(session)
            reconciled_now = True
        report = await sweep(session, now=moment)
    # Set only once the session has committed: a reconcile inside a tick whose
    # transaction then rolled back has repaired nothing yet, so the next tick retries it.
    if reconciled_now:
        _reconciled = True
    if report.degraded or report.down:
        logger.info(
            "liveness sweep changed host state",
            extra={"degraded": len(report.degraded), "down": len(report.down)},
        )
    if report.failed:
        raise LivenessError(
            f"liveness sweep failed for {len(report.failed)} host(s); "
            "the rest of the fleet was classified"
        )
    return report
