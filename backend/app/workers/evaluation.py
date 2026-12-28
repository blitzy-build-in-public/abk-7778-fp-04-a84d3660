"""The 15-second alert evaluation sweep: the backend's ``evaluation`` worker loop.

Plan 0.4.6 evaluates alerts in the backend on the same loop as ingest — the
ingest path calls :func:`app.services.alerting.evaluate_report` with the report
in hand — and adds a 15-second sweep that re-evaluates hosts whose stored rule
state may no longer match the rule as it is configured now. This module is that
sweep: ``app.workers.scheduler`` runs :func:`run` every
:data:`EVALUATION_INTERVAL_SECONDS` (15 s, plan 0.7.4) and each tick calls
:func:`sweep_once`, which asks :func:`app.services.alerting.sweep` to judge every
host's stored ``alert_rule_state`` rows and returns how many transitions the tick
took.

What this file does not own
---------------------------
Everything the sweep decides belongs to :mod:`app.services.alerting`: the breach
window and the ``pending -> firing -> acknowledged -> resolved`` state machine,
the ``alert_events`` rows, the realtime envelopes and the call to
:func:`app.services.notifications.enqueue`. This worker owns only the cadence and
the session: it opens one ``session_scope`` per tick, hands it over, and commits
nothing itself. It reads no configuration beyond the interval, keeps no cache and
writes no ``job_runs`` row — ``alert_rule_state`` and ``alert_instances`` are the
durable record, which is what makes the tick idempotent: re-evaluating a value
that has not changed produces no transition (plan 0.7.4).

Why a failed tick propagates
----------------------------
Nothing here catches an exception. ``app.workers.scheduler`` wraps each tick and
records the failure against the ``evaluation`` job's ``last_error`` for
``GET /api/v1/system/health``, which is the only place an operator learns the
alerts stopped being re-evaluated; swallowing the error would show a healthy job
beside a sweep that is doing nothing (plan 0.7.4, 0.14.1). The next tick retries
in full, and no open instance is ever reset by a failure or a restart: the state
is read back from the database on every tick, never rebuilt from memory.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Final

from sqlalchemy.ext.asyncio import AsyncSession

from app.db.session import session_scope
from app.services import alerting

__all__ = ["EVALUATION_INTERVAL_SECONDS", "INTERVAL_SECONDS", "run", "sweep_once"]

logger = logging.getLogger(__name__)

# The sweep cadence plan 0.4.6 and 0.7.4 fix. It is short relative to the 30-second
# report interval on purpose: the sweep is what lands a rule edit on values
# already stored, so an operator who lowers a threshold sees the promotion within
# one tick rather than one report.
EVALUATION_INTERVAL_SECONDS: Final[float] = 15.0

# The same cadence under the name every worker module in this package publishes
# (``liveness.INTERVAL_SECONDS``, ``log_partitions.INTERVAL_SECONDS``,
# ``retention.INTERVAL_SECONDS``), which is what ``app.workers.scheduler`` reads
# when it registers this loop.
INTERVAL_SECONDS: Final[float] = EVALUATION_INTERVAL_SECONDS


async def sweep_once(session: AsyncSession, *, now: datetime | None = None) -> int:
    """Run one evaluation sweep on ``session`` and return the transitions taken.

    The testable core of the tick. It delegates to
    :func:`app.services.alerting.sweep` and returns the number of transitions
    that call took, so a test can drive the sweep with its own session and its own
    clock without starting the scheduler. A failed sweep raises: the caller's
    transaction rolls back with it, and the scheduler records the failure.
    """
    transitions = await alerting.sweep(session, now=now)
    logger.debug("alert evaluation sweep took %d transition(s)", len(transitions))
    return len(transitions)


async def run(now: datetime | None = None) -> None:
    """Run one evaluation sweep: the scheduler's 15-second tick.

    Callable with no arguments, which is how ``app.workers.scheduler`` runs it. A
    tick opens exactly one session through :func:`app.db.session.session_scope` —
    the block a worker opens for itself, never the request dependency — and hands
    it to :func:`sweep_once`.

    The failure is deliberately not caught: the scheduler records it against the
    ``evaluation`` job for ``GET /api/v1/system/health``, the next tick retries,
    and the open instances the tick did not reach stay exactly as they were.

    ``now`` is the clock a test injects to drive the sweep without waiting; the
    scheduler passes nothing, and a tick handed no clock reads the wall clock.
    """
    async with session_scope() as session:
        await sweep_once(session, now=now)
