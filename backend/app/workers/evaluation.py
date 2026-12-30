"""The 15-second alert evaluation sweep: the backend's ``evaluation`` worker loop.

Plan 0.4.6 evaluates alerts in the backend on the same loop as ingest — the ingest
path judges the report in hand — and adds a 15-second sweep that re-evaluates the
hosts whose reports have gone stale, so a lowered threshold lands on values already
stored and an open instance is resolved when the value it was raised for no longer
breaches. :mod:`app.workers.scheduler` runs :func:`run` every
:data:`EVALUATION_INTERVAL_SECONDS` (plan 0.7.4), and each tick opens one session,
hands it to :func:`app.services.alerting.sweep` through :func:`sweep_once`, and
reports how many transitions the sweep took.

What this file does not own
---------------------------
Everything the sweep decides belongs to :mod:`app.services.alerting`: the threshold
comparisons, the breach window, the ``pending -> firing -> acknowledged ->
resolved`` state machine, the alert history rows, the realtime envelopes and the
per-channel delivery dispatch. This worker owns only the cadence, the session and
the single-flight guard: it commits nothing itself, reads no configuration beyond
the interval, keeps no cache and writes no ``job_runs`` row. Re-evaluating a value
that has not changed produces no transition, which is what makes a tick idempotent
and what makes a restart unable to re-page (plan 0.7.4).

Why a tick that overlaps another is skipped rather than queued
---------------------------------------------------------------
Plan 0.4.6 settles this for the sweep as a whole: "An evaluation that arrives while
the previous one for the same host is still running is skipped for that host rather
than queued: a slow evaluation cannot build an alert backlog, and a host's breaches
are always counted in report order." A queued tick would judge stored state the
running tick has already advanced, so :func:`run` drops an overlapping tick and
returns at once instead of awaiting the one in flight. The per-host half of the same
rule lives in :mod:`app.services.alerting` and is deliberately not repeated here.

Why a failed tick propagates unlogged here
------------------------------------------
Nothing is swallowed, and nothing is logged twice: the failure propagates out of
:func:`run` without a record of its own, so :mod:`app.workers.scheduler` records it
once against the ``evaluation`` job's ``last_error`` and logs the job-named error
the operator reads in ``GET /api/v1/system/health`` — the only place they learn that
alerts stopped being re-evaluated. Swallowing it would show a healthy job beside a
sweep doing nothing, and a second record here would duplicate the scheduler's
(plan 0.7.4, 0.14.1). The next tick retries in full and no open instance is ever
reset by a failure or a restart: the state is read back from the database on every
tick, never rebuilt from memory.
"""

from __future__ import annotations

import logging
import time
from datetime import UTC, datetime
from typing import Final

from sqlalchemy.ext.asyncio import AsyncSession

from app.db.session import session_scope
from app.services import alerting

# The names the scheduler registers and the run's own tests drive. The tick's guard
# and its completion stamp (``reset_evaluation_state``, ``last_result``) stay module
# attributes rather than entries here so this list stays the worker's call surface.
__all__ = ["EVALUATION_INTERVAL_SECONDS", "INTERVAL_SECONDS", "run", "sweep_once"]

logger = logging.getLogger(__name__)

# The sweep cadence plan 0.4.6 and 0.7.4 fix. It is short relative to the 30-second
# report interval on purpose: the sweep is what lands a rule edit on values already
# stored, so an operator who lowers a threshold sees the promotion within one tick
# rather than one report.
EVALUATION_INTERVAL_SECONDS: Final[float] = 15.0

# The same cadence under the name every worker module in this package publishes
# (``liveness.INTERVAL_SECONDS``, ``log_partitions.INTERVAL_SECONDS``,
# ``retention.INTERVAL_SECONDS``), which is what ``app.workers.scheduler`` reads when
# it registers this loop.
INTERVAL_SECONDS: Final[float] = EVALUATION_INTERVAL_SECONDS

# Whether a tick is in flight. Plain flag rather than a lock or a queue, because plan
# 0.4.6 forbids queueing a second evaluation — a backlog would break the guarantee
# that a host's breaches are counted in report order — so an overlapping tick is
# dropped and returns immediately. Setting the flag and reading it happen with no
# ``await`` between them, so the check and the claim are one step on the event loop.
_tick_in_progress: bool = False

# The instant the last completed tick acted on. Diagnostics only: the health report
# reads ``Scheduler.status()``, never this, and nothing in the sweep depends on it.
_last_completed_at: datetime | None = None


def reset_evaluation_state() -> None:
    """Clear the in-flight guard and the completion stamp.

    For tests: a test that has driven a tick by hand, or that wants the module to
    look untouched, calls this instead of reaching for the module globals. It resets
    nothing durable — no ``alert_rule_state`` row, no open instance — because a
    restart must not clear those (plan 0.7.4).
    """
    global _tick_in_progress, _last_completed_at
    _tick_in_progress = False
    _last_completed_at = None


def last_result() -> datetime | None:
    """Return the instant the last completed tick acted on, or ``None``.

    Diagnostics only. The value is the clock the tick resolved — the ``now`` a test
    injected, or the wall clock it read when handed none — so a tick is reported as
    having run at the instant it judged values for, never at an unrelated reading of
    the wall clock taken later.
    """
    return _last_completed_at


async def sweep_once(session: AsyncSession, *, now: datetime | None = None) -> int:
    """Run one evaluation sweep on ``session`` and return the transitions it took.

    The testable core of the tick. It delegates to
    :func:`app.services.alerting.sweep` with the resolved clock and returns how many
    transitions that call took, so a test can drive a sweep with its own session and
    its own clock without starting the scheduler. ``now`` defaults to the current UTC
    time; when it is supplied the wall clock is never consulted, which is what lets a
    test place the tick at a fixed instant. A failed sweep raises: the caller's
    transaction rolls back with it and the scheduler records the failure.
    """
    moment = datetime.now(tz=UTC) if now is None else now
    transitions = await alerting.sweep(session, now=moment)
    return len(transitions)


async def run(now: datetime | None = None) -> None:
    """Run one evaluation tick: the scheduler's 15-second sweep.

    Callable with no arguments, which is how :mod:`app.workers.scheduler` runs it. A
    tick that overlaps one already in flight returns immediately, logging why at
    debug, and touches neither the database nor the guard: two concurrent
    invocations therefore produce exactly one sweep (plan 0.4.6).

    A tick that does run opens exactly one session through
    :func:`app.db.session.session_scope` — the block a worker opens for itself, never
    the request dependency — and hands it to :func:`sweep_once`. The guard is cleared
    in ``finally``, so a sweep that raises still leaves the next tick free to run. A
    completed tick logs at debug with its ``outcome``, ``transitions`` and
    ``latency_ms`` as structured fields, and a skipped tick logs its ``outcome`` the
    same way, so a collector filters on those keys rather than parsing prose
    (plan 0.14.1).

    The failure is neither swallowed, logged nor retried here: it propagates to the
    scheduler, which records it once against the ``evaluation`` job for
    ``GET /api/v1/system/health`` and logs it with the job's name, and the next tick
    retries, while the open instances this tick did not reach stay exactly as they
    were. ``now`` is the clock a test injects; the scheduler passes nothing and the
    tick reads the wall clock.
    """
    global _tick_in_progress, _last_completed_at
    if _tick_in_progress:
        logger.debug(
            "evaluation tick skipped: previous tick still running",
            extra={"outcome": "skipped"},
        )
        return
    _tick_in_progress = True
    moment = datetime.now(tz=UTC) if now is None else now
    started = time.perf_counter()
    try:
        async with session_scope() as session:
            transitions = await sweep_once(session, now=moment)
    finally:
        _tick_in_progress = False
    _last_completed_at = moment
    logger.debug(
        "alert evaluation tick finished",
        extra={
            "outcome": "completed",
            "transitions": transitions,
            "latency_ms": round((time.perf_counter() - started) * 1000.0, 1),
        },
    )
