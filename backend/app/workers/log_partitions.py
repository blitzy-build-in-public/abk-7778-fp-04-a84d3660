"""The hourly log partition maintenance tick: the backend's ``log_partitions`` worker.

``log_entries`` is partitioned by day, so the log store can only accept a line
whose day has a partition to land in and retention is a whole-table drop rather
than a row delete. This worker keeps both halves of that contract:
once an hour (``INTERVAL_SECONDS``) it makes sure tomorrow's partition exists
before midnight arrives, drops the partitions whose day has fallen past
``FLEETVIEW_LOG_RETENTION_DAYS``, and repairs today's partition when it has gone
missing — logging that loudly, because until it exists every log batch for that
day is refused.

Why the run key names the partition day and not the hour
--------------------------------------------------------
A tick repeated inside the same UTC day must do nothing: creating an existing
partition is idempotent, but dropping and re-inserting a ``job_runs`` row is not,
and ``uq_job_runs_job_run_key`` makes a second insert an error. The key is
therefore ``partition:<date>`` for the day the tick prepares — tomorrow, in UTC —
so the second tick of a day finds its own row and leaves it alone, while the
tick after UTC midnight is preparing the following day and has a key of its own.
That is also what makes a recorded tick recognisable when the partition it
created has vanished since: the row says the work was done, the catalog says the
partition is gone, and that disagreement is a defect worth an ERROR record, not
a routine repeat.

Where the names come from
-------------------------
The partition name is never formatted here. ``log_partition_name(date)`` and
``ensure_log_partition(date)``, installed by migration ``0002``, are the only
code that turns a day into a table name and a table, so the tick asks
:mod:`app.services.logs` for the catalog and for both days' names, and compares
them. The log store is the only reader of ``log_entries`` and the only writer of
its partitions; this module drives it and records the outcome.

What is stored and what is not
------------------------------
The ``job_runs`` row written on a first tick is the worker's only durable state:
there is no progress file, no module-level cache and nothing in
memory that a restart would lose or duplicate. A tick that fails part-way —
a refused connection, a DDL error, a lock timeout — raises out of :func:`run`
without committing, so neither the partition changes nor the ``job_runs`` row
land, the scheduler records the job's ``last_error`` for
``GET /api/v1/system/health``, and the next hourly tick retries from the same
starting point.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Final

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import JobRun
from app.db.session import session_scope
from app.services import logs

__all__ = [
    "INTERVAL_SECONDS",
    "JOB_NAME",
    "RUN_KEY_PREFIX",
    "PartitionMaintenance",
    "maintain_once",
    "partition_run_key",
    "run",
]

logger = logging.getLogger(__name__)

#: The tick's cadence: hourly, so a tick that failed is retried within the hour
#: and well before the next UTC midnight needs the partition it was preparing.
INTERVAL_SECONDS: Final[float] = 3600.0

#: The ``job_runs.job`` value and the scheduler's job name. ``log_partitions`` is
#: the name ``docs/api.md`` publishes in the health report's ``workers.jobs`` list
#: and the name the scheduler logs a failed tick under.
JOB_NAME: Final[str] = "log_partitions"

#: The prefix of the idempotency key, followed by the ISO date of the partition day.
RUN_KEY_PREFIX: Final[str] = "partition:"


def partition_run_key(day: date) -> str:
    """Return the ``job_runs.run_key`` naming the tick that prepares ``day``.

    The key carries the partition day rather than the clock day of the tick, which
    is what makes the second tick of the same day a no-op: it looks for this key,
    finds the row the first tick wrote, and creates nothing. An ISO date is used
    so two days can never share a key and a human reading ``job_runs`` can see
    which day's partition the row is about.
    """
    return f"{RUN_KEY_PREFIX}{day.isoformat()}"


@dataclass(frozen=True)
class PartitionMaintenance:
    """What one tick of the log partition maintenance worker did.

    ``today`` and ``tomorrow`` are UTC days; ``run_key`` is the idempotency key
    for ``tomorrow``; ``created`` names every partition this tick created, in the
    order the tick created them — today's repair first, then tomorrow's; ``dropped``
    counts the expired partitions the tick dropped; and ``recorded`` says whether
    the tick wrote its ``job_runs`` row, which it does on the first tick for a
    partition day and never again.
    """

    today: date
    tomorrow: date
    run_key: str
    created: tuple[str, ...]
    dropped: int
    recorded: bool


def _as_utc(moment: datetime) -> datetime:
    """Return ``moment`` as an aware UTC datetime, reading a naive value as UTC."""
    if moment.tzinfo is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def _moment(now: datetime | None) -> datetime:
    """Read the tick's clock once: the injected value as UTC, else the wall clock.

    Called at the start of a tick for the day it acts on and once more after the
    work for the row's ``finished_at``, so the recorded duration is the tick's own
    and a test that injects ``now`` gets a deterministic pair of timestamps.
    """
    return datetime.now(UTC) if now is None else _as_utc(now)


async def maintain_once(
    session: AsyncSession, *, now: datetime | None = None
) -> PartitionMaintenance:
    """Run one maintenance tick against ``session`` and return what it did.

    The testable core of the tick: it opens no session of its own and leaves the
    transaction to whoever handed the session in. In order, it reads the catalog
    of attached day partitions once, repairs today's partition if it is missing
    (logging an ERROR, since batched lines for that day are being refused until it
    exists), and then decides tomorrow's work from the ``job_runs`` row for
    ``partition:<tomorrow>``:

    * no row — the first tick for that partition day: ensure tomorrow's partition
      if it is absent, drop the partitions past the retention window, and record
      the tick in ``job_runs`` so a repeat tick today is a no-op;
    * a row but no partition — the partition a recorded tick ensured has since
      vanished: log an ERROR and recreate it, without a second row;
    * a row and a partition — nothing to do.

    Nothing is caught. An error propagates to :func:`run`'s caller, the
    scheduler records it as the job's ``last_error``, and the next hourly tick
    retries.
    """
    moment = _moment(now)
    today = moment.date()
    tomorrow = today + timedelta(days=1)
    run_key = partition_run_key(tomorrow)

    catalog = set(await logs.partition_names(session))
    today_name = await logs.partition_name(session, today)
    tomorrow_name = await logs.partition_name(session, tomorrow)

    created: list[str] = []
    if today_name not in catalog:
        logger.error(
            "Log partition %s for UTC day %s is missing: log batches for that day are refused "
            "until it exists; recreating it now",
            today_name,
            today.isoformat(),
        )
        await logs.ensure_partition(session, today)
        created.append(today_name)
        catalog.add(today_name)

    existing = await session.scalar(
        select(JobRun).where(JobRun.job == JOB_NAME, JobRun.run_key == run_key)
    )
    dropped = 0
    if existing is None:
        if tomorrow_name not in catalog:
            await logs.ensure_partition(session, tomorrow)
            created.append(tomorrow_name)
        dropped = await logs.drop_expired(session, now=moment)
        session.add(
            JobRun(
                job=JOB_NAME,
                run_key=run_key,
                started_at=moment,
                finished_at=_moment(now),
                result=f"ensured {tomorrow_name}; dropped {dropped}",
            )
        )
        await session.flush()
        logger.info(
            "Log partition maintenance %s: ensured %s, dropped %d expired partitions",
            run_key,
            tomorrow_name,
            dropped,
        )
        return PartitionMaintenance(
            today=today,
            tomorrow=tomorrow,
            run_key=run_key,
            created=tuple(created),
            dropped=dropped,
            recorded=True,
        )

    if tomorrow_name not in catalog:
        logger.error(
            "Log partition %s for UTC day %s is missing although %s recorded its creation: "
            "recreating it now",
            tomorrow_name,
            tomorrow.isoformat(),
            run_key,
        )
        await logs.ensure_partition(session, tomorrow)
        created.append(tomorrow_name)
    else:
        logger.debug(
            "Log partition maintenance %s already recorded and %s present; nothing to do",
            run_key,
            tomorrow_name,
        )
    return PartitionMaintenance(
        today=today,
        tomorrow=tomorrow,
        run_key=run_key,
        created=tuple(created),
        dropped=dropped,
        recorded=False,
    )


async def run(*, now: datetime | None = None) -> PartitionMaintenance:
    """Run one log partition maintenance tick: the scheduler's hourly job.

    Callable with no arguments, which is how ``app.workers.scheduler`` runs it. A
    tick opens exactly one session through :func:`app.db.session.session_scope` —
    the block a worker opens for itself, never the request dependency — and hands
    it to :func:`maintain_once`, so the partition changes and the ``job_runs`` row
    commit together or roll back together. The failure is deliberately not caught:
    the scheduler records it against the ``log_partitions`` job for the health
    endpoint and the next hourly tick retries.

    ``now`` is the clock a test injects to drive the tick past UTC midnight; the
    scheduler passes nothing, and a tick handed no clock reads the wall clock.
    """
    async with session_scope() as session:
        return await maintain_once(session, now=now)
