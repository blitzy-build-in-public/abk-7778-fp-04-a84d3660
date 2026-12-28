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

What this file does not own
---------------------------
:mod:`app.services.uptime` is the only writer of ``host_status_events``, so this
worker never inserts, updates or closes an interval itself: at three intervals it
calls :func:`app.services.uptime.mark_down` with reason ``silence``, which closes
the open interval, opens the ``down`` interval, sets ``hosts.status`` to ``down``,
flushes and publishes. ``degraded`` must never open an interval — the SLA report
reads that table, so recording a late host there would split one availability
window into segments and move every figure computed from it (plan 0.4.6) — and a
degraded host therefore stays inside its open ``up`` interval.

The synthetic ``host_down`` alert plan 0.4.6 attaches to the three-interval
threshold *is* that ``host_status_events`` row opened with reason ``silence``. This
worker reads and writes no alert state at all: no ``alert_rule_state``, no
``alert_instances``, no ``alert_events`` and no ``notification_*`` row, and it never
imports :mod:`app.services.alerting`. The host's metric alerts are left intact but
not re-evaluated (plan 0.4.6). Recovery is the ingest path's job too: the next
accepted report calls :func:`app.services.uptime.mark_up`, which closes the ``down``
interval and yields the ``host_up`` event, and this sweep writes nothing for it.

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
is not NULL, in ``Host.id`` order. ``pending`` (never reported), ``auth_failed``,
``disabled`` and ``down`` are excluded: the first three are states the sweep has no
business overwriting, and a host already marked ``down`` leaves the candidate set —
which is what makes a repeating tick act only on a state change and write nothing
otherwise (plan 0.7.4). ``report_interval_seconds`` only has a ``> 0`` check
constraint and varies per host, so the age comparison is made per host in Python
rather than behind one coarse SQL cutoff.

Sessions and transactions
-------------------------
:func:`run` opens its own session through :func:`app.db.session.session_scope` for
each tick — the block a worker opens for itself, never the request dependency — and
hands it to :func:`sweep`, which takes the session so a test can drive it directly.
Neither function commits: the scope commits on a clean exit and rolls back on
failure. Exceptions are deliberately not swallowed, so the scheduler records the
tick against the ``liveness`` job for ``GET /api/v1/system/health`` and retries on
the next tick (plan 0.7.4). This worker writes no progress file and no ``job_runs``
row: the durable record of what it decided is the interval ``uptime.mark_down``
writes (plan 0.7.4).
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
from app.services import realtime, uptime

__all__ = [
    "DEGRADED_AFTER_INTERVALS",
    "DOWN_AFTER_INTERVALS",
    "INTERVAL_SECONDS",
    "SweepReport",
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

# The one envelope this worker publishes (plan 0.4.5), in the spelling
# app.services.uptime uses for the same status change.
_FLEET_TOPIC: Final[str] = "fleet"
_HOST_STATUS_TYPE: Final[str] = "host.status"

# The sweep's candidate query. `Host.labels` is declared `lazy="selectin"`, so a
# plain `select(Host)` would issue a second query on every tick for a collection the
# sweep never reads; `lazyload` keeps the tick to one SELECT (the same reasoning as
# app.services.topology's named-column select).
_CANDIDATE_SELECT = (
    select(Host)
    .options(lazyload(Host.labels))
    .where(
        Host.status.in_((HostStatus.up.value, HostStatus.degraded.value)),
        Host.last_report_at.is_not(None),
    )
    .order_by(Host.id)
)


@dataclass(frozen=True, slots=True)
class SweepReport:
    """The host ids one tick changed state for, grouped by the state it moved them to.

    Empty tuples mean the tick wrote nothing: a repeat at the same instant and a tick
    where no host has gone silent both report an empty result (plan 0.7.4: the sweep
    acts only on a state change).
    """

    degraded: tuple[str, ...] = ()
    down: tuple[str, ...] = ()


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


async def sweep(session: AsyncSession, *, now: datetime | None = None) -> SweepReport:
    """Classify every reporting host once and return what this tick changed.

    ``session`` is the caller's transaction and nothing is committed here. ``now`` is
    the reference clock, defaulting to the wall clock in UTC, and every age is
    measured from ``hosts.last_report_at`` — the backend receipt time, never the host
    clock (plan 0.4.2, "Clock handling"). For each candidate, in ``Host.id`` order:

    * three intervals or more since the last accepted report -> ``down``: delegated to
      :func:`app.services.uptime.mark_down` with reason ``silence`` at the threshold
      instant ``last_report_at + 3 * interval``, which closes the open interval,
      opens the ``down`` interval, sets ``hosts.status`` and publishes;
    * more than 1.5 intervals and still ``up`` -> ``degraded``: ``hosts.status`` is
      written and the change published, with no interval written (plan 0.4.6);
    * otherwise nothing: no flush and no publish.

    Exceptions are not caught: a failed tick propagates so the scheduler records the
    job's ``last_error`` and retries on the next tick.
    """
    moment = _reference_now(now)
    result = await session.execute(_CANDIDATE_SELECT)
    candidates = result.scalars().all()

    degraded: list[str] = []
    down: list[str] = []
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

        if age >= down_after:
            await uptime.mark_down(
                session,
                host,
                "silence",
                at=reported_at + down_after,
                now=moment,
            )
            down.append(host.id)
            logger.info(
                "liveness transition: host_id=%s status=down age_seconds=%.3f interval_seconds=%s",
                host.id,
                age.total_seconds(),
                interval_seconds,
            )
        elif age > degraded_after and host.status == HostStatus.up.value:
            host.status = HostStatus.degraded.value
            await session.flush()
            _announce_degraded(host.id, reported_at + degraded_after)
            degraded.append(host.id)
            logger.info(
                "liveness transition: host_id=%s status=degraded age_seconds=%.3f "
                "interval_seconds=%s",
                host.id,
                age.total_seconds(),
                interval_seconds,
            )

    if not degraded and not down:
        logger.debug("liveness sweep: no state change across %d reporting host(s)", len(candidates))
    return SweepReport(degraded=tuple(degraded), down=tuple(down))


async def run(*, now: datetime | None = None) -> SweepReport:
    """Run one liveness sweep: the scheduler's 15-second tick.

    Callable with no arguments, which is how ``app.workers.scheduler`` runs it. The
    tick opens exactly one session through :func:`app.db.session.session_scope` —
    the block a worker opens for itself, never the request dependency — and hands it
    to :func:`sweep`. ``now`` is the clock a test injects; the scheduler passes
    nothing and the wall clock answers. Exceptions propagate to the scheduler, which
    records them against the ``liveness`` job and retries on the next tick.
    """
    moment = _reference_now(now)
    async with session_scope() as session:
        return await sweep(session, now=moment)
