"""The hourly log partition maintenance tick: the backend's ``log_partitions`` worker.

``log_entries`` is partitioned by day, so the log store can only accept a line whose
day has a partition to land in, and retention is a whole-table drop rather than a row
delete. This worker keeps both halves of that contract: once an hour
(:data:`INTERVAL_SECONDS`) it makes sure tomorrow's partition exists before midnight
arrives, repairs today's partition when it is missing, and drops the partitions whose
day has fallen past ``FLEETVIEW_LOG_RETENTION_DAYS``.

Why tomorrow's partition is created ahead of the day boundary
-------------------------------------------------------------
A partition can be made at any time, but the insert that needs it arrives at
``00:00:01`` and is refused until the table exists. The tick therefore prepares the
*next* UTC day on every run, so the midnight boundary is never a race between the
clock and a maintenance loop. Today's partition is ensured in the same tick because a
backend that was down over midnight — or a database whose migration created only the
day it ran — would otherwise have no partition for the current day at all;
``ensure_log_partition(date)`` is idempotent, so asking for both days is free.

Why the run is claimed in ``job_runs`` before the work
------------------------------------------------------
The idempotency key is ``partition:<today>`` — the UTC day the tick acts on — and the
claim is a single ``INSERT ... ON CONFLICT DO NOTHING`` against the table's unique key.
A zero row count means the day's run is already recorded, so a repeat tick inside the
same UTC day creates nothing and drops nothing; it still repairs a day partition it
finds missing beside the recorded row, because waiting for the next UTC day would
refuse every log batch for the rest of this one. The tick after UTC midnight writes a
key of its own and is the new day's run. Recording the claim first is what makes that
decision atomic: two ticks cannot both believe they were the first.

A failure is the one recorded outcome whose work is repeated, and a claim left
unfinished is not mistaken for one: a row whose ``result`` is still NULL is a tick
that is still in flight, so a second tick skips the day until ``started_at`` has aged
past the cadence and the claim is treated as abandoned. The failed tick's marker
starts with :data:`_FAILURE_PREFIX`, and a tick that finds such a row runs the work
again rather than skipping the day — otherwise a transient failure at ``00:00`` would
leave the fleet with no partition for the whole of tomorrow, and every log batch
after midnight would be refused until an operator intervened.

Where the names and the work come from
--------------------------------------
No partition is created or dropped here. :func:`app.services.logs.ensure_partition`
runs the migration's ``ensure_log_partition(date)`` helper and
:func:`app.services.logs.drop_expired` validates every partition name before issuing a
whole-day ``DROP TABLE``. This module drives them and records the outcome; the day
partition names it reports, logs and compares against the catalog come from migration
``0002``'s ``log_partition_name(date)`` SQL function through
:func:`app.services.logs.partition_name`. The module holds no second derivation of the
convention, so the catalog comparison cannot drift from the naming the database itself
uses. Identifiers in the statements issued here are module constants; every value is a
bound parameter — the database counterpart of the no-shell-text rule (plan 0.4.3).

What is stored and what is not
------------------------------
The ``job_runs`` row is the tick's only durable state: there is no progress file, no
module-level cache and nothing in memory that a restart would lose or duplicate. A
failed tick commits its redacted failure marker on a transaction of its own, after
rolling the work back, so the scheduler still reports the job's ``last_error`` through
``GET /api/v1/system/health`` and the row explains what was not done.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Final

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import JobRun
from app.db.session import session_scope
from app.services import logs
from app.settings import get_settings, redact

__all__ = [
    "INTERVAL_SECONDS",
    "JOB_NAME",
    "MaintenanceResult",
    "maintain",
    "partition_run_key",
    "run",
]

logger = logging.getLogger(__name__)

#: The tick's cadence: hourly, so a tick that failed is retried well before the next
#: UTC midnight needs the partition it was preparing.
INTERVAL_SECONDS: Final[float] = 3600.0

#: The ``job_runs.job`` value and the scheduler's job name. ``log_partitions`` is the
#: name ``docs/api.md`` publishes in the health report's ``workers.jobs`` list and the
#: name the scheduler logs a failed tick under.
JOB_NAME: Final[str] = "log_partitions"

#: The prefix of the idempotency key, followed by the ISO date of the UTC day the tick
#: acts on. It is the plan's ``partition:<date>`` spelling (plan 0.7.4).
_RUN_KEY_PREFIX: Final[str] = "partition:"

#: The prefix of the marker a failed tick writes to ``job_runs.result``. A row whose
#: result starts with it is read as an unfinished run worth retrying, so the value is
#: load-bearing rather than cosmetic.
_FAILURE_PREFIX: Final[str] = "failed"

#: Written in ``result`` where a list is empty, so the string stays a readable
#: ``created=…;dropped=…`` pair instead of a dangling ``created=;``.
_NONE: Final[str] = "-"

#: The longest ``job_runs.result`` text this module writes. The row is read by an
#: operator in a health report and by no parser, so a driver message is cut rather than
#: allowed to grow the row (a failed DDL error can be thousands of characters).
_MAX_RESULT_CHARS: Final[int] = 512

#: How long a result-NULL claim is read as a tick still in flight: one tick's cadence.
#: A claim older than this is treated as abandoned — its tick never wrote a result — so
#: the work is retried rather than skipped.
_IN_FLIGHT_WINDOW: Final[timedelta] = timedelta(seconds=INTERVAL_SECONDS)


def partition_run_key(day: date) -> str:
    """Return the ``job_runs.run_key`` naming the tick that acts on ``day``.

    The key carries the UTC day rather than the hour of the tick, which is what makes a
    second tick inside the same day do no create or drop work: it finds the row the
    first tick wrote and only repairs a missing day partition. An ISO date is used so
    two days can never share a key and a human reading ``job_runs`` can see which day
    the row is about.
    """
    return f"{_RUN_KEY_PREFIX}{day.isoformat()}"


@dataclass(frozen=True, slots=True)
class MaintenanceResult:
    """What one tick of the log partition maintenance worker did.

    ``created`` names every partition the tick ensured, tomorrow's first and then
    today's — or, on a skipped tick, the day partitions it repaired because they were
    missing beside the recorded row; ``dropped`` names the expired day partitions the
    tick dropped; ``skipped`` is ``True`` when the day's run was already recorded or is
    in flight, so the tick ran none of the create/drop work; and ``ran_at`` is the UTC
    instant the tick started.
    """

    created: tuple[str, ...]
    dropped: tuple[str, ...]
    skipped: bool
    ran_at: datetime


@dataclass(frozen=True, slots=True)
class _RecordedRun:
    """The ``job_runs`` fields a repeat tick's decision depends on.

    ``result`` is the outcome string the finishing tick wrote, or ``None`` when the
    row was only claimed and its work has not finished; ``started_at`` is when the
    claim was written, which is what tells a tick still in flight from one abandoned.
    """

    result: str | None
    started_at: datetime | None


def _as_utc(moment: datetime) -> datetime:
    """Return ``moment`` as an aware UTC datetime, reading a naive value as UTC."""
    if moment.tzinfo is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def _clock(now: datetime | None) -> datetime:
    """Read the tick's clock: the injected value as UTC, else the wall clock.

    Every day decision — today, tomorrow, the retention cutoff and the ``ran_at`` the
    result carries — is taken from the UTC value this returns, so a host or a process in
    another zone cannot shift which partition a tick prepares.
    """
    return datetime.now(UTC) if now is None else _as_utc(now)


def _failure_text(error: BaseException) -> str:
    """Return ``error`` as one redacted line for ``job_runs.result`` and the raised error.

    The exception class is kept because it is what an operator acts on, and the message
    goes through :func:`app.settings.redact` because a driver error can name the DSN,
    which carries the database password (plan 0.4.7).
    """
    detail = redact(str(error)).strip()
    text = f"{type(error).__name__}: {detail}" if detail else type(error).__name__
    if len(text) <= _MAX_RESULT_CHARS:
        return text
    return text[: _MAX_RESULT_CHARS - 1] + "…"


def _completed(result: str | None) -> bool:
    """Whether ``result`` records a tick that finished its work.

    Anything but a failure marker is read as completed: a tick whose row says
    ``created=…;dropped=…`` has done the day's work, and the only record that invites a
    repeat is the one :func:`_record_failure` writes. ``None`` is decided by the row's
    age rather than here: a missing row and a result-NULL claim both read as not
    completed, and :func:`maintain` checks whether the claim is still in flight before
    repeating the work.
    """
    return result is not None and not result.startswith(_FAILURE_PREFIX)


def _in_flight(recorded: _RecordedRun, moment: datetime) -> bool:
    """Whether ``recorded`` is a claim still inside its cadence with no result yet.

    A row whose ``result`` is still NULL is a tick that claimed the day's key and has
    not finished, so another tick must treat the work as running rather than repeat it.
    ``started_at`` is read as UTC; a future timestamp gives a negative age, which is
    inside the window. A row with no ``started_at`` cannot be aged, so it is never in
    flight.
    """
    if recorded.result is not None or recorded.started_at is None:
        return False
    return moment - _as_utc(recorded.started_at) < _IN_FLIGHT_WINDOW


async def _claim(session: AsyncSession, run_key: str, moment: datetime) -> bool:
    """Claim ``run_key`` for this tick; return whether the claim is this tick's.

    One ``INSERT ... ON CONFLICT DO NOTHING`` is the whole idempotency decision: a
    returning row means this tick inserted the key, and an empty result means a row for
    the day already exists. Both columns of ``uq_job_runs_job_run_key`` are named as the
    conflict target because that is what the constraint covers — ``run_key`` alone
    matches no unique index and PostgreSQL would refuse the statement.
    """
    statement = (
        pg_insert(JobRun)
        .values(
            job=JOB_NAME,
            run_key=run_key,
            started_at=moment,
            finished_at=None,
            result=None,
        )
        .on_conflict_do_nothing(index_elements=["job", "run_key"])
        .returning(JobRun.id)
    )
    return await session.scalar(statement) is not None


async def _recorded_run(session: AsyncSession, run_key: str) -> _RecordedRun | None:
    """Return the ``job_runs`` fields recorded for ``run_key``, or ``None`` when no row exists.

    One statement reads both columns the repeat-tick decision needs: ``result`` says
    whether the day's work finished or failed, and ``started_at`` says how old an
    unfinished claim is.
    """
    row = (
        await session.execute(
            select(JobRun.result, JobRun.started_at).where(
                JobRun.job == JOB_NAME, JobRun.run_key == run_key
            )
        )
    ).one_or_none()
    if row is None:
        return None
    return _RecordedRun(result=row[0], started_at=row[1])


async def _finish(
    session: AsyncSession,
    *,
    run_key: str,
    started: datetime,
    finished: datetime,
    created: Sequence[str],
    dropped: Sequence[str],
) -> None:
    """Write the completed outcome onto the tick's ``job_runs`` row and commit it.

    ``started_at`` is written as well as ``finished_at`` so a row reused by a retry
    after a failure describes the attempt that produced the result rather than the one
    that failed. The names come from :func:`app.services.logs.partition_name` and the log
    store's validated catalog, so nothing here is input and no value is interpolated into
    SQL.
    """
    result = f"created={','.join(created) or _NONE};dropped={','.join(dropped) or _NONE}"
    await session.execute(
        update(JobRun)
        .where(JobRun.job == JOB_NAME, JobRun.run_key == run_key)
        .values(
            started_at=started,
            finished_at=finished,
            result=result[:_MAX_RESULT_CHARS],
        )
    )
    await session.commit()


async def _record_failure(
    session: AsyncSession,
    *,
    run_key: str,
    moment: datetime,
    step: str,
    day: date,
    text: str,
) -> None:
    """Record a failed tick in ``job_runs`` on a transaction of its own.

    The work's transaction is rolled back first: PostgreSQL DDL is transactional, so the
    rollback undoes a partition created before the failure and leaves the catalog as it
    was. The marker is then upserted and committed on its own, because the exception is
    about to propagate through :func:`app.session_scope`, whose rollback would otherwise
    take the marker with the work it describes. Nothing that goes wrong here is allowed
    to replace the error the caller is already carrying.
    """
    marker = f"{_FAILURE_PREFIX} step={step} day={day.isoformat()}: {text}"
    if len(marker) > _MAX_RESULT_CHARS:
        marker = marker[: _MAX_RESULT_CHARS - 1] + "…"
    try:
        await session.rollback()
        await session.execute(
            pg_insert(JobRun)
            .values(
                job=JOB_NAME,
                run_key=run_key,
                started_at=moment,
                finished_at=moment,
                result=marker,
            )
            .on_conflict_do_update(
                index_elements=["job", "run_key"],
                set_={"started_at": moment, "finished_at": moment, "result": marker},
            )
        )
        await session.commit()
    except Exception as error:
        logger.error(
            "Log partition maintenance could not record its failure in job_runs",
            extra={"run_key": run_key, "error": redact(str(error))},
        )


async def _skip(
    session: AsyncSession,
    *,
    today: date,
    tomorrow: date,
    run_key: str,
    ran_at: datetime,
) -> MaintenanceResult:
    """Return the outcome of a tick whose run is already recorded for ``today``.

    No expired partition is dropped — the drop belongs to the run that claimed the day
    — and a day partition that is present is left alone. The catalog is still read
    once, because a day partition missing beside a row that says it was ensured is a
    defect an operator has to hear about: every log batch for a day without its
    partition is refused (plan 0.7.4). A missing partition is repaired here, in a
    savepoint of its own so one failing day cannot roll back another's repair, because
    waiting for the next UTC day would refuse every log batch for the rest of this one.
    """
    present = frozenset(await logs.partition_names(session))
    names = {day: await logs.partition_name(session, day) for day in (today, tomorrow)}
    missing = [day for day in (today, tomorrow) if names[day] not in present]
    if not missing:
        logger.debug(
            "Log partition maintenance already recorded; nothing to do",
            extra={"run_key": run_key},
        )
        return MaintenanceResult(created=(), dropped=(), skipped=True, ran_at=ran_at)

    logger.error(
        "Log partition maintenance is recorded for the UTC day but a partition is missing: "
        "every log batch for such a day is refused; repairing them now",
        extra={
            "run_key": run_key,
            "day": today.isoformat(),
            "partitions": [names[day] for day in missing],
        },
    )
    repaired: list[str] = []
    failures: list[str] = []
    for day in missing:
        name = names[day]
        try:
            async with session.begin_nested():
                await logs.ensure_partition(session, day)
        except Exception as error:
            text = _failure_text(error)
            logger.error(
                "Log partition for the UTC day could not be repaired",
                extra={
                    "run_key": run_key,
                    "day": day.isoformat(),
                    "partition": name,
                    "error": text,
                },
            )
            failures.append(f"{name} ({day.isoformat()}): {text}")
            continue
        repaired.append(name)

    await session.commit()
    if repaired:
        logger.info(
            "Log partition maintenance repaired the missing partitions",
            extra={"run_key": run_key, "partitions": repaired},
        )
    if failures:
        raise RuntimeError("could not repair missing log partition(s): " + "; ".join(failures))
    return MaintenanceResult(created=tuple(repaired), dropped=(), skipped=True, ran_at=ran_at)


async def maintain(
    session: AsyncSession,
    *,
    now: datetime | None = None,
    retention_days: int | None = None,
) -> MaintenanceResult:
    """Run one log partition maintenance tick against ``session`` and report what it did.

    The testable core of the tick: it opens no session of its own, it owns the
    transaction it uses (the claim, the partition work and the ``job_runs`` row commit
    together on success, and a failure commits its own marker), and it returns what
    happened rather than logging only. ``now`` is the clock a test injects — every day is
    taken from it in UTC — and ``retention_days`` overrides
    ``settings.log_retention_days`` for the drop.

    In order, the tick claims the day's run key, ensures tomorrow's partition ahead of
    the midnight boundary, repairs today's partition when the catalog lacks it, and
    drops the partitions past the retention window. A repeat tick inside the same UTC
    day runs none of that create/drop work: it returns ``skipped`` and only repairs a
    day partition it finds missing beside the recorded row. A claim whose result is
    still NULL and whose start is inside the cadence is a tick still in flight, so the
    tick returns ``skipped`` without reading the catalog; a failed marker or a claim
    older than the cadence repeats the work. A failure at either step is recorded as a
    redacted failure marker in ``job_runs`` and re-raised with the run key, the step, the
    day and the redacted reason in its message, so the scheduler's single ERROR record and
    the job's ``last_error`` name it (plan 0.7.4).
    """
    started = _clock(now)
    today = started.date()
    tomorrow = today + timedelta(days=1)
    run_key = partition_run_key(today)

    if not await _claim(session, run_key, started):
        recorded = await _recorded_run(session, run_key)
        if recorded is not None and _completed(recorded.result):
            return await _skip(
                session, today=today, tomorrow=tomorrow, run_key=run_key, ran_at=started
            )
        if recorded is not None and _in_flight(recorded, started):
            claimed_at = (
                _as_utc(recorded.started_at).isoformat()
                if recorded.started_at is not None
                else _NONE
            )
            logger.info(
                "Log partition maintenance is still in flight; skipping",
                extra={"run_key": run_key, "claimed_at": claimed_at},
            )
            return MaintenanceResult(created=(), dropped=(), skipped=True, ran_at=started)
        # The day's run failed or its claim was left unfinished past the cadence: retry
        # it, keeping the one row the key allows. A partition this tick prepares is what
        # every log batch after midnight needs, so a failed tick must not silence the
        # rest of the day's attempts.
        if recorded is None:
            reason = "no row recorded"
        elif recorded.result is not None:
            reason = recorded.result
        elif recorded.started_at is not None:
            reason = f"claim started {_as_utc(recorded.started_at).isoformat()} never finished"
        else:
            reason = "claim with no result and no start time"
        logger.info(
            "Log partition maintenance did not complete on an earlier tick; retrying",
            extra={"run_key": run_key, "reason": reason},
        )

    created: list[str] = []
    dropped: tuple[str, ...] = ()
    step = "create"
    # The day the failing step was working on, so the raised error and the row name it.
    day = today
    try:
        catalog_before = frozenset(await logs.partition_names(session))
        today_name = await logs.partition_name(session, today)
        if today_name not in catalog_before:
            logger.error(
                "Log partition for the UTC day is missing: log batches for that day are "
                "refused until it is recreated",
                extra={
                    "run_key": run_key,
                    "day": today.isoformat(),
                    "partition": today_name,
                },
            )
        # Tomorrow first: the midnight boundary is what the tick exists to protect.
        for day in (tomorrow, today):
            await logs.ensure_partition(session, day)
            created.append(await logs.partition_name(session, day))

        step = "drop"
        day = today
        window = get_settings().log_retention_days if retention_days is None else retention_days
        # drop_expired reports a count; the names come from the catalog either side of
        # it, so the result says which days went without re-deriving the window here.
        await logs.drop_expired(session, window, now=started)
        catalog_after = frozenset(await logs.partition_names(session))
        dropped = tuple(sorted(catalog_before - catalog_after))
    except Exception as error:
        text = _failure_text(error)
        await _record_failure(
            session, run_key=run_key, moment=started, step=step, day=day, text=text
        )
        # The failure is logged once, by the scheduler: it records this message as the
        # job's ``last_error`` and logs it at error under the job's name (plan 0.7.4).
        raise RuntimeError(
            f"log partition maintenance {run_key} failed at step {step} "
            f"for UTC day {day.isoformat()}: {text}"
        ) from error

    await _finish(
        session,
        run_key=run_key,
        started=started,
        finished=_clock(now),
        created=created,
        dropped=dropped,
    )
    logger.info(
        "Log partition maintenance tick complete",
        extra={
            "run_key": run_key,
            "created_partitions": created,
            "dropped": len(dropped),
        },
    )
    return MaintenanceResult(created=tuple(created), dropped=dropped, skipped=False, ran_at=started)


async def run(now: datetime | None = None) -> None:
    """Run one log partition maintenance tick: the scheduler's hourly job.

    Callable with no arguments, which is how ``app.workers.scheduler`` runs it. The tick
    opens exactly one session through :func:`app.db.session.session_scope` — the block a
    worker opens for itself, never the request dependency — and hands it to
    :func:`maintain`. The failure is deliberately not caught: the scheduler records it
    against the ``log_partitions`` job for the health endpoint, the failing tick has
    already committed its marker, and the next hourly tick retries.

    ``now`` is the clock a test injects to drive the tick across UTC midnight; the
    scheduler passes nothing, and a tick handed no clock reads the wall clock.
    """
    async with session_scope() as session:
        await maintain(session, now=now)
