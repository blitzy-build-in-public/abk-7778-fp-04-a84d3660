"""The 15-second alert evaluation sweep: the backend's ``evaluation`` worker loop.

Plan 0.7.4 runs this loop every 15 s (``INTERVAL_SECONDS``) from
:mod:`app.workers.scheduler`, and it is the scheduled half of plan 0.4.6: ingest
evaluates the report in hand on the loop that receives it, and this sweep covers
the hosts whose reports have gone stale, which offer no report to evaluate.

What the sweep decides is :func:`app.services.alerting.sweep`'s: a host silent past
1.5 report intervals can no longer confirm the process or systemd unit its
``process.present`` rules watch, so those rules are evaluated as absent and reach
``firing`` through the ordinary state machine — its breach counter advances, its
instance opens in ``pending``, and the rule's channels are enqueued when the count
matches. Metric rules are not re-evaluated here: the host's metric alerts are left
intact (plan 0.4.6), and a host past three intervals is already ``down`` and out of
the candidate set (:mod:`app.workers.liveness` owns that threshold and the synthetic
``host_down`` signal it produces).

Sessions and transactions
-------------------------
:func:`run` opens its own session through :func:`app.db.session.session_scope` for
each tick — the block a worker opens for itself, never the request dependency — and
hands it to :func:`sweep`, which takes the session so a test can drive it directly.
Neither function commits: the scope commits on a clean exit and rolls back on
failure. Exceptions are deliberately not swallowed, so the scheduler records the
tick against the ``evaluation`` job for ``GET /api/v1/system/health`` and retries on
the next tick (plan 0.7.4).
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Final

from sqlalchemy.ext.asyncio import AsyncSession

from app.db.session import session_scope
from app.services import alerting
from app.services.alerting import SweepReport

__all__ = ["INTERVAL_SECONDS", "run", "sweep"]

logger = logging.getLogger(__name__)

#: The loop's cadence: plan 0.7.4 runs the alert evaluation sweep every 15 s.
INTERVAL_SECONDS: Final[float] = 15.0


def _as_utc(moment: datetime) -> datetime:
    """Return ``moment`` as an aware UTC datetime, reading a naive value as UTC."""
    if moment.tzinfo is None or moment.utcoffset() is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


async def sweep(session: AsyncSession, *, now: datetime | None = None) -> SweepReport:
    """Run one alert sweep on ``session``, the caller's transaction.

    A thin pass-through to :func:`app.services.alerting.sweep`, named here so the
    worker owns the entry point the scheduler registers and a test can drive the
    sweep without opening the module's own session scope.
    """
    return await alerting.sweep(session, now=now)


async def run(*, now: datetime | None = None) -> SweepReport:
    """Run one alert evaluation sweep: the scheduler's 15-second tick.

    Callable with no arguments, which is how ``app.workers.scheduler`` runs it. The
    tick opens exactly one session through :func:`app.db.session.session_scope` —
    the block a worker opens for itself, never the request dependency — and hands it
    to :func:`sweep`. ``now`` is the clock a test injects; the scheduler passes
    nothing and the wall clock answers. Exceptions propagate to the scheduler, which
    records them against the ``evaluation`` job and retries on the next tick.
    """
    moment = datetime.now(UTC) if now is None else _as_utc(now)
    async with session_scope() as session:
        report = await sweep(session, now=moment)
    if report.outcomes:
        logger.info(
            "alert sweep: stale_hosts=%d outcomes=%d firing=%d resolved=%d",
            len(report.stale_hosts),
            len(report.outcomes),
            sum(1 for outcome in report.outcomes if outcome.state == "firing"),
            sum(1 for outcome in report.outcomes if outcome.state == "resolved"),
        )
    return report
