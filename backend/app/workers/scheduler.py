"""The supervisor for the backend's in-process periodic jobs (plan 0.7.4).

Every periodic loop the control plane runs lives in this process, is registered in
this module, and is started and stopped by the application lifespan. There is no
Celery, no broker and no separate worker container: one uvicorn process owns the
loops and the sockets together (plan 0.3.2), so a job's failure has to be contained
here rather than by a supervisor restarting it.

What is registered
------------------
Plan 0.7.4's loops all live in this process and every one of them is registered:
the nine loops ``GET /api/v1/system/health`` publishes (``liveness``, ``evaluation``,
``topology``, ``log_partitions``, ``retention``, ``influx_tasks``, ``agent_channels``,
``housekeeping``, ``uptime_closer``) — the last three being the agent-channel sweep, the
housekeeping tick and the uptime interval closer.

Plan 0.7.4's notification dispatcher is published beside them as the ``notifications``
job, from the report ``app.services.notifications.health()`` returns. It is not in
:func:`default_jobs`: it is a continuous queue consumer rather than a tick loop,
``app.services.notifications.start()`` owns its per-channel tasks, and the lifespan starts
it at startup regardless of whether the store probe answered (plan 0.7.4, plan 0.4.6).

The two ingest stages, ``ingest_evaluation`` and ``ingest_discovery``, are published
beside the loops for the same reason — neither is a tick loop: evaluation and discovery
run inside each accepted report's own savepoint, which swallows a failure so the report
still lands (plan 0.4.6). Without an entry in ``workers.jobs`` such a defect would leave
breach counts and the discovered-service inventory frozen while ``GET /healthz`` and
``GET /api/v1/system/health`` stayed green (plan 0.14.2). :func:`_ingest_stage_statuses`
maps :func:`app.services.ingest.failure_report` onto ``WorkerStatus`` entries the way
:func:`_notification_dispatcher_status` maps the dispatcher's report, and :func:`status`
composes the loops, the two ingest stages and the dispatcher — so both health endpoints
turn the workers component ``ok`` false on the dispatcher's state (an enabled channel
with no running worker, an open circuit breaker, a failed delivery) or on any ingest
stage's last error, and the authenticated ``GET /api/v1/system/health`` publishes each
job's outcome and redacted ``last_error`` beside every periodic loop's.

* ``liveness`` every :data:`app.workers.liveness.INTERVAL_SECONDS` (15 s), calling
  ``await app.workers.liveness.run()``: the host liveness sweep that marks a host
  ``degraded`` past 1.5 report intervals and ``down`` at three, opening and closing
  ``host_status_events``. The worker opens its own ``session_scope()`` per tick, so
  the scheduler never opens or passes a session.
* ``evaluation`` every :data:`app.workers.evaluation.INTERVAL_SECONDS` (15 s), calling
  ``await app.workers.evaluation.run()``: the alert evaluation sweep for hosts whose
  reports have gone stale, the scheduled half of plan 0.4.6 (ingest evaluates the
  report in hand). It likewise owns its session.
* ``topology`` every :data:`app.workers.topology_worker.REFRESH_INTERVAL_SECONDS`
  (30 s), calling ``await app.workers.topology_worker.run()`` with no arguments. The
  worker opens its own ``session_scope()`` per tick, so the scheduler never opens or
  passes a session, and the exception it raises on a failed refresh is what becomes
  the job's ``last_error``.
* ``log_partitions`` every :data:`app.workers.log_partitions.INTERVAL_SECONDS`
  (1 hour), calling ``await app.workers.log_partitions.run()``: creates tomorrow's
  ``log_entries`` day partition ahead of midnight and drops the partitions past the
  retention window, recording ``job_runs.run_key = 'partition:<date>'`` so a retried
  tick is idempotent.
* ``retention`` every :data:`app.workers.retention.INTERVAL_SECONDS` (1 hour), calling
  ``await app.workers.retention.run()``: deletes the rows past each window plan 0.4.4
  fixes in bounded batches and drops expired log partitions.
* ``influx_tasks`` every :data:`INFLUX_TASKS_INTERVAL_SECONDS` (10 minutes), calling
  :func:`bootstrap_influx` on the store ``app.influx.client.get_influx()`` returns.
  Plan 0.7.4 schedules the InfluxDB bucket and Flux task bootstrap "at startup and
  every 10 minutes": the lifespan takes the startup pass with the same function, and
  this job is the retry that recreates a missing bucket or task without a restart.
  The store is resolved through its module on every tick, so a test's
  ``monkeypatch.setattr(influx_client, "get_influx", ...)`` takes effect, and a
  bootstrap that cannot complete never raises: it degrades storage in the health
  report instead of marking this job failed.
* ``agent_channels`` every :data:`AGENT_CHANNELS_INTERVAL_SECONDS` (10 s), calling
  ``await app.agent_hub.registry.registry.reap_dead_connections()``. The registry
  states the cadence itself: the control plane pings each agent every 20 s and a
  connection silent for 30 s is dead, so a 10 s sweep notices a dead channel within
  one report interval. The registry is read through its module on every tick, so a
  ``reset_registry()`` in a test takes effect.
* ``housekeeping`` every :data:`HOUSEKEEPING_INTERVAL_SECONDS` (60 s), purging expired
  single-use stream tickets and closing terminal sessions that are idle or past their
  hard maximum. Plan 0.7.4's table names no cadence for either because both are
  housekeeping rather than a feature loop, and 60 s serves both: a ticket lives 60 s
  (plan 0.4.5), so an expired one leaves the store within a minute of its lifetime,
  and a terminal session idles out at 15 minutes (plan 0.4.3), so an idle shell is
  ended within a minute of that limit. Both calls are idempotent, so a retried tick
  cannot purge or close anything twice.
* ``uptime_closer`` every :data:`UPTIME_CLOSER_INTERVAL_SECONDS` (60 s), calling
  ``await app.services.uptime.reconcile_open_intervals(session)`` on a
  ``session_scope()`` of its own: plan 0.7.4's "Uptime interval closer | Every 60s" row.
  Every interval close is structural inside the uptime transitions themselves
  (``ended_at IS NULL`` under a ``FOR UPDATE`` lock), so this pass repairs the intervals
  whose end is implied by the next transition from the rows a crash or a restart left
  behind, reconciling orphaned open intervals against ``hosts.status``. The repair is
  idempotent by construction — closing an already-closed interval is a no-op and an
  already-consistent fleet costs one query — so a retried tick repairs nothing twice.

Because every job runs its first tick immediately, the ``influx_tasks`` job repeats
the steps the lifespan has just taken. The steps are idempotent by contract
(``ensure_buckets`` and ``ensure_tasks`` create only what is absent), so a healthy
boot pays one extra admin round trip and a boot that could not reach the store is
retried at once rather than ten minutes later.

Each sweep and maintenance loop is its own module — ``liveness``, ``evaluation``,
``log_partitions``, ``retention`` — exposing an ``INTERVAL_SECONDS`` cadence and a
zero-argument ``run()`` tick that owns its session, its transaction boundary and its
own idempotency rule; this module only lists them. No placeholder job is registered
for a loop that does not exist, because a job that does nothing would report itself
healthy in ``GET /healthz`` and ``GET /api/v1/system/health``.

Failure isolation
-----------------
Each tick is wrapped: an exception is logged with the job's name and the message
redacted through :func:`app.settings.redact`, and recorded in that job's
``last_error`` for ``WorkersHealth`` to surface. The next successful tick clears it
and moves ``last_run_at``. Nothing an ordinary exception can do stops a loop, and
the loop sleeps until its next tick either way, so one failing job never delays or
cancels another. Cancellation is deliberately not caught: it is how :func:`stop`
ends the loop.

Nothing happens at import time: the module-level :data:`scheduler` is a registry of
job descriptions with no tasks, no settings and no I/O.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Final

from app.agent_hub import registry as hub_registry
from app.db import session as db_session
from app.influx import client as influx_client
from app.schemas.system import WorkerStatus
from app.security import tickets
from app.services import actions, ingest, notifications, uptime
from app.settings import redact
from app.workers import (
    evaluation,
    liveness,
    log_partitions,
    retention,
    topology_worker,
)

__all__ = [
    "AGENT_CHANNELS_INTERVAL_SECONDS",
    "DEFAULT_STOP_TIMEOUT",
    "HOUSEKEEPING_INTERVAL_SECONDS",
    "INFLUX_TASKS_INTERVAL_SECONDS",
    "JOB_AGENT_CHANNELS",
    "JOB_EVALUATION",
    "JOB_HOUSEKEEPING",
    "JOB_INFLUX_TASKS",
    "JOB_LIVENESS",
    "JOB_LOG_PARTITIONS",
    "JOB_NOTIFICATIONS",
    "JOB_RETENTION",
    "JOB_TOPOLOGY",
    "JOB_UPTIME_CLOSER",
    "UPTIME_CLOSER_INTERVAL_SECONDS",
    "Job",
    "Scheduler",
    "bootstrap_influx",
    "default_jobs",
    "reset_scheduler",
    "scheduler",
    "start",
    "status",
    "stop",
]

logger = logging.getLogger(__name__)

#: The agent channel sweep's cadence: the registry pings each agent every 20 s and a
#: connection silent for 30 s is dead, so 10 s notices a dead channel within one report
#: interval (``app.agent_hub.registry.AgentRegistry.reap_dead_connections``).
AGENT_CHANNELS_INTERVAL_SECONDS: Final[float] = 10.0

#: The housekeeping tick's cadence: expired stream tickets leave the store and idle
#: terminal sessions are closed within a minute of their lifetime or idle limit. Plan
#: 0.7.4's worker table names no cadence for either, and 60 s serves both: a ticket
#: lives 60 s and a terminal session idles out at 15 minutes, so neither lingers long
#: past its limit.
HOUSEKEEPING_INTERVAL_SECONDS: Final[float] = 60.0

#: The InfluxDB bootstrap's cadence: plan 0.7.4 schedules it "at startup and every 10
#: minutes", which is what recreates a bucket or a rollup task deleted from a running
#: store without restarting the API.
INFLUX_TASKS_INTERVAL_SECONDS: Final[float] = 600.0

#: The uptime interval closer's cadence: plan 0.7.4's worker table names "Every 60s" for
#: the uptime interval closer, the pass that reconciles open availability intervals left
#: orphaned by a crash or a restart against ``hosts.status``.
UPTIME_CLOSER_INTERVAL_SECONDS: Final[float] = 60.0

#: Job names, spelled once: they are the ``WorkerStatus.job`` values the health
#: endpoints report and the names a log line carries. The nine loop names and
#: ``notifications``, the continuous notification dispatcher :func:`status` publishes
#: beside them, are the ones ``app.schemas.system.WorkerStatus`` and ``docs/api.md``
#: list for the ``workers.jobs`` member.
JOB_LIVENESS: Final[str] = "liveness"
JOB_EVALUATION: Final[str] = "evaluation"
JOB_TOPOLOGY: Final[str] = "topology"
JOB_LOG_PARTITIONS: Final[str] = "log_partitions"
JOB_RETENTION: Final[str] = "retention"
JOB_INFLUX_TASKS: Final[str] = "influx_tasks"
JOB_AGENT_CHANNELS: Final[str] = "agent_channels"
JOB_HOUSEKEEPING: Final[str] = "housekeeping"
JOB_UPTIME_CLOSER: Final[str] = "uptime_closer"
JOB_NOTIFICATIONS: Final[str] = "notifications"

#: How long :meth:`Scheduler.stop` waits for cancelled tasks before giving up on them.
#: The lifespan shutdown has a 10-second SIGTERM budget shared by every close step
#: (plan 0.7.3), so a stuck loop may spend at most this much of it.
DEFAULT_STOP_TIMEOUT: Final[float] = 3.0

#: A job's failure text reaches ``GET /api/v1/system/health``'s ``workers.jobs`` list, so
#: it is cut here: an exception message naming a whole response body must not become
#: part of the signed-in health report. The unauthenticated ``GET /healthz`` publishes
#: only the workers component's ``ok`` and the failing job names in ``detail``.
MAX_ERROR_CHARS: Final[int] = 300

_ELLIPSIS: Final[str] = "\u2026"


def _bounded(text: str) -> str:
    """Return ``text`` cut to :data:`MAX_ERROR_CHARS` with an ellipsis when it is longer.

    The one truncation rule for everything this module puts in a job's ``last_error``:
    a failure rendered by :func:`_failure_text` and the dispatcher's own detail
    sentence are both bounded here, so neither can grow a health answer past what an
    operator reads.
    """
    if len(text) <= MAX_ERROR_CHARS:
        return text
    return text[: MAX_ERROR_CHARS - 1] + _ELLIPSIS


def _failure_text(error: BaseException) -> str:
    """Return ``error`` as one redacted line for a log record and ``last_error``.

    The exception class is kept because it is what an operator acts on (a timeout,
    a refused connection and a programming mistake read differently), and the message
    goes through :func:`app.settings.redact` because a driver error can name a DSN
    carrying the database password and an HTTP client error can name a webhook URL.
    """
    message = redact(str(error)).strip()
    text = f"{type(error).__name__}: {message}" if message else type(error).__name__
    return _bounded(text)


@dataclass
class Job:
    """One supervised periodic loop: its name, its cadence and the tick it runs.

    ``tick`` is a zero-argument coroutine callable, so a job owns its own session,
    its own timeout and its own transaction boundary (plan 0.7.4: a worker opens
    ``session_scope()`` itself). ``last_run_at`` moves only on a successful tick and
    ``last_error`` holds the last failure until a later tick succeeds — the two
    fields :class:`app.schemas.system.WorkerStatus` reports.
    """

    name: str
    interval_seconds: float
    tick: Callable[[], Awaitable[object]]
    last_run_at: datetime | None = None
    last_error: str | None = None

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ValueError("a job requires a non-empty name")
        if self.interval_seconds <= 0:
            raise ValueError(
                f"job {self.name!r} requires a positive interval, got {self.interval_seconds!r}"
            )


async def _reap_agent_channels() -> list[str]:
    """Close agent channels silent past the liveness deadline: the 10-second job tick.

    The registry is reached through its module (``hub_registry.registry``) rather
    than imported by name, so a test that calls ``reset_registry()`` gets the fresh
    registry swept on the next tick instead of the one that was current at import.
    """
    return await hub_registry.registry.reap_dead_connections()


async def _housekeeping() -> None:
    """Purge expired stream tickets and close idle terminals: the 60-second job tick.

    Both are reached through their modules (``tickets.tickets`` is the process-wide
    store the routes mint from and is never rebound; ``actions.reap_idle_terminals``
    completes each audit row in a transaction of its own when it has no session), so
    a test that resets either singleton or monkeypatches the reaper sees its patch
    take effect on the next tick. Neither is swallowed: an exception propagates so
    ``_run_tick`` records it in ``last_error`` for the health report, and both are
    idempotent, so the following tick's retry cannot purge a ticket or close a session
    twice.
    """
    purged = await tickets.tickets.purge_expired()
    closed = await actions.reap_idle_terminals()
    if purged or closed:
        logger.info(
            "Housekeeping: purged %d expired stream ticket(s), closed %d idle terminal session(s)",
            purged,
            len(closed),
        )


async def _close_uptime_intervals() -> None:
    """Reconcile orphaned availability intervals: the 60-second uptime closer tick.

    Plan 0.7.4's "Uptime interval closer | Every 60s" row: closes the intervals whose end
    is implied by the next transition, is a no-op on an already-closed interval, and
    reconciles orphaned open intervals against ``hosts.status`` on restart. Every close
    a transition implies is structural in :mod:`app.services.uptime` (``ended_at IS NULL``
    under a ``FOR UPDATE`` lock), so this pass runs the one repair no transition can
    cover: :func:`app.services.uptime.reconcile_open_intervals` closes every open row but
    a host's newest and re-opens the one ``hosts.status`` implies. The repair is
    idempotent by construction, so an already-consistent fleet costs one query.

    The worker opens its own session through
    :func:`app.db.session.session_scope` — the block a worker opens for itself, never the
    request dependency — and the function is reached through its module
    (``uptime.reconcile_open_intervals``) so a test's patch takes effect on the next tick.
    An exception is not swallowed: it propagates so the tick wrapper records it in
    ``last_error`` for the health report, and the next tick retries the repair.
    """
    async with db_session.session_scope() as session:
        repaired = await uptime.reconcile_open_intervals(session)
    # Logged after the session has committed, so a count that was rolled back cannot be
    # published as a repair.
    if repaired:
        logger.info(
            "Background job %s repaired %d orphaned uptime interval(s)",
            JOB_UPTIME_CLOSER,
            repaired,
        )


async def bootstrap_influx(store: influx_client.InfluxStore) -> bool:
    """Ensure the three buckets and the two rollup tasks exist; never raise.

    Plan 0.7.4: the bootstrap runs at startup and every ten minutes, a missing bucket
    or task is recreated, and a failure marks storage degraded in the health report
    but never stops the API. Both steps return ``False`` rather than raising and
    already log the redacted reason into ``bootstrap_error``; the warnings here record
    that the bootstrap did not complete so storage stays degraded.

    Returns whether both steps succeeded. The caller decides how to surface a
    ``False``: the lifespan logs it and continues, and the ``influx_tasks`` job treats
    it as storage degradation rather than as a failed job.
    """
    steps: tuple[tuple[str, Callable[[], Awaitable[bool]]], ...] = (
        ("buckets", store.ensure_buckets),
        ("rollup tasks", store.ensure_tasks),
    )
    ready = True
    for label, step in steps:
        try:
            step_ok = await step()
        except Exception as error:
            logger.warning(
                "InfluxDB %s bootstrap failed: %s: %s",
                label,
                type(error).__name__,
                redact(str(error)),
            )
            ready = False
            continue
        if not step_ok:
            logger.warning(
                "InfluxDB %s are not ready: storage stays degraded until the bootstrap succeeds",
                label,
            )
            ready = False
    return ready


async def _refresh_influx_tasks() -> None:
    """Re-ensure the buckets and rollup tasks: the ten-minute job tick (plan 0.7.4).

    The store is resolved through its module on every tick so a test's
    ``monkeypatch.setattr(influx_client, "get_influx", ...)`` takes effect. A
    bootstrap that does not complete is logged with the job's name and left out of
    ``last_error``: storage is already reported degraded through the ``influx`` health
    component, and an unreachable store must not make every job look failed. A store
    that cannot be resolved at all does raise, which the tick wrapper records.
    """
    if not await bootstrap_influx(influx_client.get_influx()):
        logger.warning(
            "Background job %s: storage stays degraded until the bootstrap succeeds",
            JOB_INFLUX_TASKS,
        )


def default_jobs() -> tuple[Job, ...]:
    """Return fresh :class:`Job` records for every loop plan 0.7.4 runs in this process.

    Each sweep and maintenance loop keeps its cadence in its own module
    (``INTERVAL_SECONDS``) and its tick there too (``run``), so this list states what
    runs and in which order it is reported, never a second copy of a cadence. A new
    tuple of new jobs on every call: the module-level scheduler and
    :func:`reset_scheduler` therefore never share a ``last_error`` or a
    ``last_run_at``.
    """
    return (
        Job(
            name=JOB_LIVENESS,
            interval_seconds=liveness.INTERVAL_SECONDS,
            tick=liveness.run,
        ),
        Job(
            name=JOB_EVALUATION,
            interval_seconds=evaluation.INTERVAL_SECONDS,
            tick=evaluation.run,
        ),
        Job(
            name=JOB_TOPOLOGY,
            interval_seconds=topology_worker.REFRESH_INTERVAL_SECONDS,
            tick=topology_worker.run,
        ),
        Job(
            name=JOB_LOG_PARTITIONS,
            interval_seconds=log_partitions.INTERVAL_SECONDS,
            tick=log_partitions.run,
        ),
        Job(
            name=JOB_RETENTION,
            interval_seconds=retention.INTERVAL_SECONDS,
            tick=retention.run,
        ),
        Job(
            name=JOB_INFLUX_TASKS,
            interval_seconds=INFLUX_TASKS_INTERVAL_SECONDS,
            tick=_refresh_influx_tasks,
        ),
        Job(
            name=JOB_AGENT_CHANNELS,
            interval_seconds=AGENT_CHANNELS_INTERVAL_SECONDS,
            tick=_reap_agent_channels,
        ),
        Job(
            name=JOB_HOUSEKEEPING,
            interval_seconds=HOUSEKEEPING_INTERVAL_SECONDS,
            tick=_housekeeping,
        ),
        Job(
            name=JOB_UPTIME_CLOSER,
            interval_seconds=UPTIME_CLOSER_INTERVAL_SECONDS,
            tick=_close_uptime_intervals,
        ),
    )


class Scheduler:
    """Runs a set of :class:`Job` records, one task each, until :meth:`stop`.

    One task per job, and inside it the ticks run strictly in sequence: a tick that
    takes longer than its interval delays its own next tick instead of overlapping
    it, so two runs of the same job can never interleave their writes.

    :meth:`run_once` runs one registered job's tick once on a caller's behalf — the
    path a test takes to exercise a worker deliberately (``tests/conftest.py``'s
    ``run_job_once``). It is the loop's own tick and its own bookkeeping, so the
    outcome lands on the :class:`Job` record :meth:`status` reports and the health
    endpoints publish (plan 0.7.4, plan 0.14.2); where the loop contains a failure,
    :meth:`run_once` re-raises it to the caller that asked for that tick.
    """

    def __init__(self, jobs: Iterable[Job] = ()) -> None:
        self._jobs: list[Job] = []
        self._tasks: list[asyncio.Task[None]] = []
        for job in jobs:
            self.register(job)

    @property
    def running(self) -> bool:
        """Whether the tasks this scheduler created are still the ones it holds."""
        return bool(self._tasks)

    def register(self, job: Job) -> None:
        """Add one job to the set :meth:`start` will run.

        Refused once the scheduler is running, because a job registered after start
        would sit in ``status()`` reporting a healthy last outcome while never having
        run: a worker that silently does not run is worse than a startup error.
        """
        if self._tasks:
            raise RuntimeError(
                f"cannot register job {job.name!r} while the scheduler is running; stop it first"
            )
        if any(existing.name == job.name for existing in self._jobs):
            raise ValueError(f"a job named {job.name!r} is already registered")
        self._jobs.append(job)

    def jobs(self) -> tuple[Job, ...]:
        """Return the registered jobs, in registration order."""
        return tuple(self._jobs)

    async def start(self) -> None:
        """Start one task per registered job; a second call is a no-op.

        Each task runs its first tick immediately — the application is starting, and
        waiting a whole interval before the topology snapshot is built or a dead
        channel is reaped would serve a stale graph for the first 30 s — and then
        once per interval.
        """
        if self._tasks:
            return
        for job in self._jobs:
            self._tasks.append(
                asyncio.create_task(self._run_loop(job), name=f"fleetview-job-{job.name}")
            )

    async def stop(self, budget_seconds: float = DEFAULT_STOP_TIMEOUT) -> None:
        """Cancel every job task and wait at most ``budget_seconds`` for them.

        Idempotent: a second call finds no tasks and returns. The wait is bounded by
        ``asyncio.wait``, which returns at the deadline whatever is still running, so
        one coroutine that swallows cancellation cannot hold the shutdown past its
        budget; anything still running at the deadline has cancellation requested
        again and is logged as an overrun. The job records keep their last outcome,
        so :meth:`status` still reports what each job did before the stop, and a
        later :meth:`start` runs the same jobs again. The parameter is a share of the
        caller's shutdown budget rather than a timeout on an operation, which is why it
        is named for the budget it comes from.
        """
        tasks = list(self._tasks)
        self._tasks.clear()
        for task in tasks:
            task.cancel()
        if not tasks:
            return
        done, pending = await asyncio.wait(tasks, timeout=budget_seconds)
        for task in pending:
            task.cancel()
        for task in done:
            if task.cancelled():
                continue
            error = task.exception()
            if error is not None:
                logger.warning("Background job task stopped with %s", _failure_text(error))
        if pending:
            logger.warning(
                "Background job tasks did not stop within %.1f s and were cancelled again",
                budget_seconds,
            )

    def status(self) -> list[WorkerStatus]:
        """Return the registered jobs and their last outcomes, as health reports them.

        Every registered job is listed, running or stopped: ``WorkersHealth`` reads
        ``last_error`` to decide ``ok``, and a job that never ran has neither a run
        time nor an error.
        """
        return [
            WorkerStatus(job=job.name, last_run_at=job.last_run_at, last_error=job.last_error)
            for job in self._jobs
        ]

    async def run_once(self, name: str) -> object:
        """Run the registered job ``name`` exactly once and return its tick's value.

        The tick is the registered job's own, and so is the bookkeeping: the outcome
        lands on that :class:`Job` record, which is the record :meth:`status` — and
        therefore ``GET /api/v1/system/health``, and the ``workers`` component both health
        endpoints publish — reports, so a caller that drives a tick on purpose sees what
        it did in the health report
        rather than only in its own variable. A failing tick is recorded and logged
        there exactly as in the loop, and then re-raised: the caller asked for this one
        tick and learns why it failed, while the loop's own path contains the same
        failure so it can keep running (plan 0.7.4, plan 0.14.2).

        :class:`ValueError` when no job of that name is registered, naming the ones
        that are.
        """
        for job in self._jobs:
            if job.name == name:
                return await self._tick_once(job)
        known = ", ".join(sorted(job.name for job in self._jobs))
        raise ValueError(f"no scheduler job named {name!r}; known: {known}")

    async def _run_loop(self, job: Job) -> None:
        """Run one job's ticks until this task is cancelled.

        The wait between ticks is measured from the start of the tick, so a job that
        takes a second of its 30-second cadence still runs every 30 s rather than
        every 31. That matters for the topology snapshot: ``is_stale`` treats two
        missed cadences as stale, and a cadence that drifts longer would make a
        healthy worker look stale to an operator.
        """
        while True:
            started = time.monotonic()
            await self._run_tick(job)
            elapsed = time.monotonic() - started
            await asyncio.sleep(max(0.0, job.interval_seconds - elapsed))

    async def _tick_once(self, job: Job) -> object:
        """Tick ``job`` once, recording its outcome on its record, and return the value.

        The one copy of the bookkeeping :meth:`_run_tick` and :meth:`run_once` share:
        a success stamps ``last_run_at`` and clears ``last_error``, a failure stores the
        redacted bounded text in ``last_error`` and logs it once with the job's name,
        and the two differ only in what they do with the exception afterwards — the
        loop contains it, :meth:`run_once` hands it to the caller. Only ``Exception``
        is caught, so cancellation still ends a loop.
        """
        try:
            value = await job.tick()
        except Exception as error:
            job.last_error = _failure_text(error)
            logger.error("Background job %s failed: %s", job.name, job.last_error)
            raise
        job.last_run_at = datetime.now(UTC)
        job.last_error = None
        return value

    async def _run_tick(self, job: Job) -> None:
        """Run one tick of ``job``, recording its outcome and containing its failure.

        Only ``Exception`` is contained. Cancellation and interpreter-level exits
        propagate, because swallowing them would make :meth:`stop` unable to end the
        loop; everything a job raises in the ordinary course of its work lands in
        ``last_error`` and is logged with the job's name.
        """
        try:
            await self._tick_once(job)
        except Exception:
            # Already recorded and logged by ``_tick_once``: the loop sleeps and the
            # next tick retries rather than the job ending here.
            return


#: The process-wide scheduler the lifespan starts and stops. One process holds one
#: set of job tasks; sharing them across processes is out of scope (plan 0.9.2).
scheduler: Scheduler = Scheduler(default_jobs())


async def start() -> None:
    """Start the process-wide scheduler's jobs; a second call is a no-op."""
    await scheduler.start()


async def stop(budget_seconds: float = DEFAULT_STOP_TIMEOUT) -> None:
    """Stop the process-wide scheduler's jobs within ``budget_seconds``."""
    await scheduler.stop(budget_seconds=budget_seconds)


def _notification_dispatcher_status() -> WorkerStatus:
    """Return the notification dispatcher's health as the ``notifications`` job.

    The dispatcher is a continuous queue consumer rather than a tick loop, so it is
    not one of :func:`default_jobs`: ``app.services.notifications.start`` owns its
    per-channel tasks and the lifespan starts it at startup regardless of the store
    probe (plan 0.7.4, plan 0.4.6). Its report is mapped onto a ``WorkerStatus``
    here so the dispatcher's failure is visible beside every loop's: it turns the
    ``workers`` component ``ok`` false, and the authenticated
    ``GET /api/v1/system/health`` publishes it in ``workers.jobs`` (plan 0.14.2).

    ``last_error`` is the report's ``detail`` sentence when the report is not ``ok``,
    because that one sentence names every problem the dispatcher found — an enabled
    channel with no running worker, an open circuit breaker, a failed delivery — and
    the dispatcher has already redacted it. ``last_run_at`` is ``last_failure_at``:
    the dispatcher has no tick to stamp, so the field carries the most recent time
    it went wrong and stays ``None`` until the first failure.

    A probe that raises is recorded as the job's ``last_error`` rather than
    propagated: a health endpoint that raises is worse than one that reports the
    dispatcher degraded.
    """
    try:
        report = notifications.health()
    except Exception as error:
        return WorkerStatus(
            job=JOB_NOTIFICATIONS,
            last_run_at=None,
            last_error=_failure_text(error),
        )
    return WorkerStatus(
        job=JOB_NOTIFICATIONS,
        last_run_at=report.last_failure_at,
        last_error=None if report.ok else _bounded(report.detail),
    )


def _ingest_stage_statuses() -> list[WorkerStatus]:
    """Return the two ingest stages' failure state as ``WorkerStatus`` records.

    Evaluation and discovery are per-report hooks rather than tick loops, so they are not
    in :func:`default_jobs`; a savepoint failure is swallowed so the report still lands,
    and :func:`app.services.ingest.failure_report` holds each stage's last failure and
    last successful report. Mapping it onto ``WorkerStatus`` here puts a failing stage's
    job name in ``WorkersHealth.detail`` on both health endpoints and its redacted text
    in that job's ``last_error`` in the authenticated ``GET /api/v1/system/health`` —
    the one thing that turns a systematic defect visible to an operator (plan 0.14.2).
    The text is bounded again here, so a health answer cannot outgrow
    :data:`MAX_ERROR_CHARS` whatever a stage reports.

    A probe that raises is recorded as both stages' ``last_error`` rather than
    propagated: a health endpoint that raises is worse than one reporting ingest degraded.
    """
    try:
        reports = ingest.failure_report()
    except Exception as error:
        return [
            WorkerStatus(job=job, last_run_at=None, last_error=_failure_text(error))
            for job in (ingest.JOB_INGEST_EVALUATION, ingest.JOB_INGEST_DISCOVERY)
        ]
    return [
        WorkerStatus(
            job=report.job,
            last_run_at=report.last_run_at,
            last_error=None if report.last_error is None else _bounded(report.last_error),
        )
        for report in reports
    ]


def status() -> list[WorkerStatus]:
    """Return every background job the health endpoints publish, as ``WorkerStatus`` records.

    The scheduler's registered loops come first, in registration order, then the two
    ingest stages and the continuous notification dispatcher last: one composition point,
    so the two health endpoints cannot disagree about what the backend is running (plan
    0.7.4, plan 0.14.2). ``GET /api/v1/system/health`` publishes the whole list;
    ``GET /healthz`` reports this component's ``ok`` and ``detail`` alone and sends
    ``jobs: []`` (see :mod:`app.services.health`).
    """
    return [
        *scheduler.status(),
        *_ingest_stage_statuses(),
        _notification_dispatcher_status(),
    ]


def reset_scheduler() -> None:
    """Replace the process-wide scheduler with a fresh one. For tests only.

    Synchronous by design, so a fixture outside any event loop can call it. It does
    not cancel tasks the previous scheduler started: a test that started it owes
    those a ``await stop()`` first.
    """
    global scheduler
    scheduler = Scheduler(default_jobs())
