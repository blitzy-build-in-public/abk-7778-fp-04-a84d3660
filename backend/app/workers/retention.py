"""The hourly retention worker: row-window enforcement for the tables of plan 0.4.4.

Every store in Fleetview has a stated retention window and an enforcement mechanism
(plan 0.4.4). This module is the single declaration of the PostgreSQL windows and the
one piece of code that enforces them. The three metric buckets age themselves out inside
InfluxDB and never appear here; the log table is aged out by dropping whole day
partitions through :func:`app.services.logs.drop_expired`; every other expiring table is
pruned by deleting the rows whose window has passed.

The table this module transcribes (the same table ``docs/operations.md`` repeats)
------------------------------------------------------------------------------
========================  =====================  ==========================================
table                     window                 what is kept
========================  =====================  ==========================================
alert_instances           400 days               resolved rows only: an open instance is
                                                 live state the partial unique index and
                                                 the incident timeline depend on
alert_events              400 days               the contractual record SLA reports read
host_status_events        400 days               closed intervals, keyed on ended_at: a
                                                 long-lived interval that closed recently
                                                 survives, because the SLA report reads the
                                                 intervals overlapping the window; an open
                                                 interval is the host's current state
notification_deliveries   30 days                a NULL ``sent_at`` is only a row a crash
                                                 left ``queued``; it ages out with its
                                                 instance at 400 days instead
notification_state        30 days                a NULL ``last_sent_at`` ages out with its
                                                 instance; a dedup row older than 30 days
                                                 being dropped is the stated trade-off
services_health_events    30 days                the newest event of every service is
                                                 kept at any age: it carries the service's
                                                 current status, which is read from that
                                                 row alone; older transitions age out
job_runs                  30 days                this worker's own progress rows
host_actions              180 days               audit trail
deployments               180 days               except the latest successful deployment
                                                 of every host and target, kept at any
                                                 age: it is the rollback target
log_entries               14 days default        whole day partitions, via
                                                 ``app.services.logs.drop_expired``
========================  =====================  ==========================================

``users``, ``sessions``, ``hosts``, ``host_tokens``, ``host_labels``, ``log_sources``,
``deployment_targets``, ``service_checks``, ``alert_rules``, ``alert_rule_overrides``,
``alert_rule_state`` and ``services`` never expire, and are listed in
:data:`RETENTION_WINDOWS` with ``days=None`` so the module states the whole answer rather
than only the pruning half. ``sessions`` is among them deliberately: plan 0.4.4 lists it
with the tables that never expire, and an expired refresh row is refused at verification
(plan 0.7.2) whether or not the row is still there, so the worker leaves session rows to
the operator. ``services`` is current discovered-service inventory rather than history:
the worker never deletes a row by age, and a service row leaves the database only with
the host it belongs to, through the ``ON DELETE CASCADE`` on ``services.host_id``.

How the work is bounded and isolated (plan 0.7.4)
-------------------------------------------------
* **Bounded batches.** A table is emptied in a loop of ``DELETE ... WHERE <key> IN
  (SELECT <key> ... LIMIT 10000)`` statements, repeated until one deletes fewer than
  :data:`BATCH_SIZE` rows. No statement can touch more than 10,000 rows, so no single
  delete holds a table-wide lock or grows an unbounded WAL record.
* **One savepoint per table.** Each table's work sits inside its own
  ``session.begin_nested()``: a failing delete — a constraint error, a missing partition,
  a permission — rolls back only that table, is recorded as ``failed``, and the loop goes
  on. One table's failure never stops the rest, and the run commits per table so a
  failure late in the run cannot undo a table already pruned.
* **Never raises for a table.** :func:`enforce` returns a result per table and does not
  raise; :func:`run`, the scheduler's tick, raises :class:`RetentionError` once the
  session has committed if any table failed, so the scheduler records the job's
  ``last_error`` and ``GET /api/v1/system/health`` shows it. The next hourly tick retries.
* **Nothing blocks inserts.** No ``LOCK TABLE``, no long transaction across tables, no
  ``VACUUM``, and no DDL of its own: partitions are dropped by the logs service, which
  validates every partition name first.

Identifiers in the SQL come only from :data:`RETENTION_WINDOWS` — a module constant, and
each entry is checked against its ORM model when it is built — so no string reaches the
statement text that a request or a database row could influence. The only bound values
are the cutoff timestamp and the batch size. This is the database counterpart of the
no-shell-text rule in plan 0.4.3.

``job_runs`` is the only durable record of a run: one row per pruned table per UTC hour —
every table with a row window plus the delegated ``log_entries`` — keyed
``('retention:<table>', 'retention:<table>:<YYYY-MM-DDTHH>')`` and upserted, so a re-run
in the same hour refreshes the row instead of failing on the unique key and a partially
completed hour is diagnosable; a never-expiring table is skipped without a row. Those rows
are themselves aged out by this worker after 30 days. Nothing here writes a progress file.
"""

from __future__ import annotations

import contextlib
import logging
import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Final, cast

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import (
    AlertEvent,
    AlertInstance,
    AlertRule,
    AlertRuleOverride,
    AlertRuleState,
    Base,
    Deployment,
    DeploymentTarget,
    Host,
    HostAction,
    HostLabel,
    HostStatusEvent,
    HostToken,
    JobRun,
    LogEntry,
    LogSource,
    NotificationDelivery,
    NotificationState,
    Service,
    ServiceCheck,
    ServiceHealthEvent,
    Session,
    User,
)
from app.db.session import session_scope
from app.services import logs
from app.settings import redact

__all__ = [
    "BATCH_SIZE",
    "INTERVAL_SECONDS",
    "RETENTION_WINDOWS",
    "RetentionError",
    "RetentionResult",
    "RetentionWindow",
    "enforce",
    "run",
]

logger = logging.getLogger(__name__)

#: The scheduler's cadence for this loop: plan 0.7.4 schedules retention enforcement
#: every hour, the period that bounds how long past its window a row can survive. The
#: scheduler reads this constant rather than repeating the number, as it does for every
#: other worker module.
INTERVAL_SECONDS: Final[float] = 3600.0

#: Rows deleted per statement. Plan 0.7.4 fixes the bound at 10,000: a bounded delete
#: keeps the lock and the WAL record of one statement small enough that concurrent
#: inserts walk past it, which is what lets retention run without blocking ingest.
BATCH_SIZE: Final[int] = 10_000

#: The ``job_runs`` job name. Retention records progress per table, so the row's job is
#: ``retention:<table>`` and its run key adds the UTC hour.
JOB_PREFIX: Final[str] = "retention"

#: A table's failure text reaches ``job_runs.result`` and the scheduler's ``last_error``,
#: which is rendered by ``GET /api/v1/system/health``. It is cut here so a driver message
#: naming a whole statement cannot grow the health response without bound.
MAX_ERROR_CHARS: Final[int] = 300

_ELLIPSIS: Final[str] = "\u2026"

#: The delegation name for the one table whose retention is a partition drop rather than
#: a row delete; only this value is accepted so a typo cannot silently prune rows.
LOG_PARTITIONS_DELEGATE: Final[str] = "log_partitions"

#: ``deployments.status`` of the row that may become the rollback target; plan 0.4.4
#: keeps the latest successful deployment of every host at any age.
_SUCCEEDED: Final[str] = "succeeded"


@dataclass(frozen=True, slots=True)
class RetentionWindow:
    """One table's retention contract: how long its rows live and which rows it applies to.

    ``days`` is the window in days, or ``None`` for a table that never expires.
    ``predicate`` is a parameter-free SQL condition that narrows which rows the window
    may delete — ``state = 'resolved'`` for ``alert_instances`` — because an open row is
    live state rather than history. ``delegate`` names another module that owns the
    table's retention, ``keep_latest_successful_deployment`` carries the one
    ``deployments`` exception (the rollback target) and
    ``keep_latest_service_health_event`` the one ``services_health_events`` exception
    (the newest event of every service, which carries its current status).

    Every identifier this record carries (``table``, ``timestamp_column``, ``predicate``)
    is a constant written in this module, never input, and ``__post_init__`` checks them
    against the ORM model so a rename in ``app.db.models`` fails here at import rather
    than producing a statement against a table that no longer exists.
    """

    table: str
    model: type[Base]
    timestamp_column: str
    days: int | None
    predicate: str = ""
    keep_latest_successful_deployment: bool = False
    keep_latest_service_health_event: bool = False
    delegate: str | None = None

    def __post_init__(self) -> None:
        if not self.table.strip():
            raise ValueError("a retention window requires a table name")
        table = _table_of(self)
        if table.name != self.table:
            raise ValueError(
                f"retention window names table {self.table!r} but its model maps to {table.name!r}"
            )
        if self.timestamp_column and self.timestamp_column not in table.columns:
            raise ValueError(
                f"retention window {self.table!r} names unknown column {self.timestamp_column!r}"
            )
        if self.days is not None and self.days < 0:
            raise ValueError(f"retention window {self.table!r} cannot have negative days")
        if self.delegate not in (None, LOG_PARTITIONS_DELEGATE):
            raise ValueError(f"retention window {self.table!r} names unknown delegate")
        if self.delegate is not None and self.days is not None:
            raise ValueError(
                f"retention window {self.table!r} is delegated and cannot also fix a row window"
            )


def _table_of(window: RetentionWindow) -> sa.Table:
    """Return ``window``'s SQLAlchemy table: the only source of identifiers in the SQL.

    ``Base`` does not declare ``__table__`` in its type, so it is read through
    ``getattr`` and checked: a mapped class always has one, and the check turns a wrong
    ``model`` into a clear error instead of an ``AttributeError`` deep in a statement.
    """
    table = getattr(window.model, "__table__", None)
    if not isinstance(table, sa.Table):
        raise TypeError(f"retention window for {window.table!r} has no mapped table")
    return table


# The retention contract of plan 0.4.4, table by table. The numbers are the plan's and a
# change to any of them is a change to a documented operational guarantee, not a tuning
# knob: 400 days is the contractual record the SLA reports read, 180 days covers the
# audit trail and the rollback target, and 30 days covers operational noise.
RETENTION_WINDOWS: Final[tuple[RetentionWindow, ...]] = (
    # Only a resolved instance is history. An open instance (pending, firing or
    # acknowledged) is live state: the partial unique index keeps one per
    # (host, rule, target) and the incident timeline reads it, so it survives at any age.
    RetentionWindow(
        table="alert_instances",
        model=AlertInstance,
        timestamp_column="resolved_at",
        days=400,
        predicate="state = 'resolved'",
    ),
    # The incident timeline: contractual, so it lives as long as the alert instances it
    # describes.
    RetentionWindow(
        table="alert_events",
        model=AlertEvent,
        timestamp_column="created_at",
        days=400,
    ),
    # Sole input to contractual uptime. The window keys on the interval's end: a closed
    # interval is kept until its ended_at is 400 days old, because the SLA report reads
    # every interval overlapping its window, so a long-lived interval that closed inside
    # the window must survive. An open interval (ended_at IS NULL) is the host's current
    # state and must survive or the SLA arithmetic loses the present interval.
    RetentionWindow(
        table="host_status_events",
        model=HostStatusEvent,
        timestamp_column="ended_at",
        days=400,
        predicate="ended_at IS NOT NULL",
    ),
    # ``sent_at`` is a delivery's terminal timestamp: the send for a sent row, the instant
    # the failure was recorded for a failed one, so both outcomes age out here. A row with
    # a NULL sent_at is only one a crash left ``queued``; it stays until its instance is
    # dropped at 400 days and the ON DELETE CASCADE takes it.
    RetentionWindow(
        table="notification_deliveries",
        model=NotificationDelivery,
        timestamp_column="sent_at",
        days=30,
    ),
    # Dedup state, not audit: a repeat is suppressed until last_sent_at plus the rule's
    # repeat interval (at most 24 hours) has passed, so a state row older than 30 days
    # can no longer suppress anything. A NULL last_sent_at ages out with its instance.
    RetentionWindow(
        table="notification_state",
        model=NotificationState,
        timestamp_column="last_sent_at",
        days=30,
    ),
    # Health history is a transition log: discovery appends a row only when a service's
    # status changes (app.services.discovery.apply_inventory), and the current status is
    # read from the newest row alone (list_services). That row is live state — like the
    # resolved-only alert_instances and closed-only host_status_events rows above — so it
    # survives at any age; older transitions still age out at 30 days (plan 0.4.4).
    RetentionWindow(
        table="services_health_events",
        model=ServiceHealthEvent,
        timestamp_column="created_at",
        days=30,
        keep_latest_service_health_event=True,
    ),
    # This worker's own progress rows; they are aged out by the run that writes them.
    RetentionWindow(
        table="job_runs",
        model=JobRun,
        timestamp_column="started_at",
        days=30,
    ),
    RetentionWindow(
        table="host_actions",
        model=HostAction,
        timestamp_column="started_at",
        days=180,
    ),
    # Audit record for 180 days, except the latest successful deployment of every host and
    # target: that row is the rollback target and is kept at any age.
    RetentionWindow(
        table="deployments",
        model=Deployment,
        timestamp_column="started_at",
        days=180,
        keep_latest_successful_deployment=True,
    ),
    # Never row-deleted here: a log day is one partition, and app.services.logs.drop_expired
    # drops whole day partitions older than FLEETVIEW_LOG_RETENTION_DAYS (default 14), which
    # is what keeps retention from partially deleting a day.
    RetentionWindow(
        table="log_entries",
        model=LogEntry,
        timestamp_column="ts",
        days=None,
        delegate=LOG_PARTITIONS_DELEGATE,
    ),
    # --- Never expire (plan 0.4.4): configuration, identity and rule state. ---
    # The window is written `days=None` with no timestamp column, because nothing here is
    # ever deleted by age: losing a host row would orphan its metric series and losing a
    # rule would silently stop alerting. ``sessions`` is on the plan's list of tables that
    # never expire: an expired refresh row is refused at verification (plan 0.7.2) whether
    # the row was dropped or not, so pruning it would delete nothing a user could present
    # while departing from the table the plan publishes.
    RetentionWindow(table="users", model=User, timestamp_column="", days=None),
    RetentionWindow(table="sessions", model=Session, timestamp_column="", days=None),
    RetentionWindow(table="hosts", model=Host, timestamp_column="", days=None),
    RetentionWindow(table="host_tokens", model=HostToken, timestamp_column="", days=None),
    RetentionWindow(table="host_labels", model=HostLabel, timestamp_column="", days=None),
    RetentionWindow(table="log_sources", model=LogSource, timestamp_column="", days=None),
    RetentionWindow(
        table="deployment_targets", model=DeploymentTarget, timestamp_column="", days=None
    ),
    RetentionWindow(table="service_checks", model=ServiceCheck, timestamp_column="", days=None),
    RetentionWindow(table="alert_rules", model=AlertRule, timestamp_column="", days=None),
    RetentionWindow(
        table="alert_rule_overrides", model=AlertRuleOverride, timestamp_column="", days=None
    ),
    RetentionWindow(table="alert_rule_state", model=AlertRuleState, timestamp_column="", days=None),
    # Current discovered-service inventory written by app.services.discovery, not history, so
    # no age window applies: the worker never prunes a services row, and a row leaves the
    # database only with its host, through the ON DELETE CASCADE on services.host_id.
    RetentionWindow(table="services", model=Service, timestamp_column="", days=None),
)


@dataclass(frozen=True, slots=True)
class RetentionResult:
    """What one table's share of a run did.

    ``status`` is ``ok`` when the table was pruned, ``skipped`` when its window never
    expires (nothing to do), and ``failed`` with a redacted ``error`` when its savepoint
    rolled back. ``deleted`` is rows removed, or dropped day partitions for the delegated
    ``log_entries`` window.
    """

    table: str
    deleted: int
    status: str
    error: str | None
    duration_ms: int


class RetentionError(RuntimeError):
    """At least one table's retention failed during a tick.

    :func:`enforce` never raises for a table: it records the failure and continues, which
    is what makes one failing delete unable to stop the rest. :func:`run` raises this
    once the session has committed, so the scheduler records the job's ``last_error``
    and an operator sees the failure in ``GET /api/v1/system/health`` rather than a job
    that reports itself healthy while a table grows without bound.
    """


def _as_utc(moment: datetime) -> datetime:
    """Return ``moment`` as an aware UTC datetime, reading a naive value as UTC."""
    if moment.tzinfo is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def _bound(text: str) -> str:
    """Return ``text`` cut to :data:`MAX_ERROR_CHARS`, with an ellipsis when it was cut.

    Every failure text this module produces ends in ``job_runs.result``, the scheduler's
    ``last_error`` and therefore ``GET /api/v1/system/health``, which renders it: the cut
    keeps a driver message naming a whole statement from growing the health response
    without bound. A combined text — a delete failure followed by a bookkeeping failure —
    passes through the same rule, so a longer message can never widen the bound.
    """
    if len(text) <= MAX_ERROR_CHARS:
        return text
    return text[: MAX_ERROR_CHARS - 1] + _ELLIPSIS


def _failure_text(error: BaseException) -> str:
    """Return ``error`` as one redacted line for the log and ``job_runs.result``.

    The exception class is kept because it is what an operator acts on, and the message
    goes through :func:`app.settings.redact` because a driver error can name the DSN,
    which carries the database password (plan 0.4.7). The result is bounded by
    :func:`_bound`.
    """
    message = redact(str(error)).strip()
    text = f"{type(error).__name__}: {message}" if message else type(error).__name__
    return _bound(text)


def _rollback_target_condition(table: sa.Table) -> sa.ColumnElement[bool]:
    """Return the condition that keeps every rollback target of every host.

    Plan 0.4.4 retains the latest successful deployment at any age because it is the
    rollback target, and :func:`app.services.deployments.rollback_target` is the reader
    that defines what that row is: the newest succeeded deployment of one host **and
    target** whose ``to_sha`` is present, ordered ``started_at DESC, id DESC``. This
    subquery mirrors that predicate and ordering exactly — same grouping, same
    ``to_sha IS NOT NULL`` guard, same sort — so the row the service answers with before
    a run is the row it still answers with after one.

    Three details are load-bearing and none is cosmetic:

    * ``started_at`` rather than ``finished_at``. The deploy service does not serialise
      two runs for one host, so a long run that started first can finish last; the
      rollback target is defined by when a run started, and the service's own index
      (``ix_deployments_host_target_started``) orders the same way.
    * ``to_sha IS NOT NULL``. A succeeded row can carry no commit sha
      (``app.services.deployments._build_outcome`` tolerates one); it names no commit to
      roll back to, so it must not displace the last row that does.
    * per ``(host_id, target_id)`` rather than per host. Retaining every target's latest
      success necessarily retains the host's latest success, which is the narrower and
      therefore sufficient form of the plan's rule, and it keeps a second target's
      rollback target from being deleted by the first target's newer run.

    The subquery deliberately ignores the cutoff: it answers "which rows must survive",
    not "which rows are old".
    """
    latest_success = (
        sa.select(table.c.id)
        .where(table.c.status == _SUCCEEDED, table.c.to_sha.is_not(None))
        .ext(postgresql.distinct_on(table.c.host_id, table.c.target_id))
        .order_by(
            table.c.host_id,
            table.c.target_id,
            table.c.started_at.desc(),
            table.c.id.desc(),
        )
    )
    return table.c.id.not_in(latest_success)


def _newest_service_event_condition(table: sa.Table) -> sa.ColumnElement[bool]:
    """Return the condition that keeps the newest health event of every service.

    Plan 0.4.4 gives ``services_health_events`` a 30-day window, but the table is a
    transition log rather than a sample log:
    :func:`app.services.discovery.apply_inventory` appends a row only when a service's
    status changes, and :func:`app.services.discovery.list_services` answers ``status``
    from the newest row alone (plan 0.7.2, 0.7.3). A service that stays healthy for
    longer than the window would otherwise lose its only surviving ``ok`` row: the read
    model would answer ``unknown`` until the next report saw ``unknown`` differ from
    ``ok`` and appended a transition the host never made, publishing a
    ``service.health`` envelope for it.

    This subquery mirrors that read exactly — :func:`app.services.discovery._latest_events`
    groups per ``service_id`` and orders ``created_at DESC, id DESC``, so the row that
    carries the current status before a run is the row that still carries it after one.
    It is keyed on ``id`` rather than on ``service_id``: the condition excludes the newest
    row itself and leaves every older transition of the same service to age out at 30
    days.

    The subquery deliberately ignores the cutoff: it answers "which rows must survive",
    not "which rows are old".
    """
    newest_event = (
        sa.select(table.c.id)
        .ext(postgresql.distinct_on(table.c.service_id))
        .order_by(
            table.c.service_id,
            table.c.created_at.desc(),
            table.c.id.desc(),
        )
    )
    return table.c.id.not_in(newest_event)


def _batch_delete_statement(window: RetentionWindow, cutoff: datetime) -> sa.Delete:
    """Build the one bounded ``DELETE`` statement that prunes ``window`` once.

    The statement deletes at most :data:`BATCH_SIZE` rows — the outer ``IN`` addresses
    rows by the table's primary key, and the subquery takes at most ``BATCH_SIZE`` of
    them — so the caller can repeat it until a statement deletes fewer than the bound.
    Keying on the primary key rather than on a physical row identifier is what lets the
    same form serve a single-column key (``id``) and a composite one
    (``notification_state``'s ``(instance_id, channel)``).

    It is built through SQLAlchemy's expression language rather than as SQL text: the
    table and its columns come from the ``RetentionWindow``'s ORM model, so every
    identifier is quoted by SQLAlchemy from ``app.db.models`` and every value — the
    cutoff, the batch size, the deployment status — is a bound parameter. The one
    condition written as SQL is ``window.predicate``, a constant of this module and never
    input (plan 0.4.3's no-interpolated-text rule applied to the database).
    """
    table = _table_of(window)
    key_columns = [column for column in table.primary_key.columns]
    if not key_columns:
        raise ValueError(f"retention window {window.table!r} has no primary key to address rows")
    conditions: list[sa.ColumnElement[bool]] = [table.c[window.timestamp_column] < cutoff]
    if window.predicate:
        # ``text()`` is typed as TextClause although in a WHERE clause it is a boolean
        # expression; the cast states what SQLAlchemy's own rendering already assumes.
        conditions.append(cast("sa.ColumnElement[bool]", sa.text(window.predicate)))
    if window.keep_latest_successful_deployment:
        conditions.append(_rollback_target_condition(table))
    if window.keep_latest_service_health_event:
        conditions.append(_newest_service_event_condition(table))
    subquery = sa.select(*key_columns).where(*conditions).limit(BATCH_SIZE)
    # A single-column key is addressed bare (`id IN (SELECT id ...)`); a composite key
    # needs the row-value form (`(instance_id, channel) IN (SELECT instance_id, channel ...)`).
    if len(key_columns) == 1:
        condition = key_columns[0].in_(subquery)
    else:
        condition = sa.tuple_(*key_columns).in_(subquery)
    return sa.delete(table).where(condition)


async def _delete_in_batches(
    session: AsyncSession, window: RetentionWindow, cutoff: datetime
) -> int:
    """Delete every row of ``window`` past ``cutoff`` in bounded batches; return the count.

    Each statement removes at most :data:`BATCH_SIZE` rows, and the loop stops on the
    first statement that removes fewer than that — so the cost of a quiet table is one
    statement and the cost of a large backlog is a series of small ones. The loop runs
    inside the caller's savepoint, so a failure anywhere in the backlog rolls the whole
    table back and leaves it for the next hourly tick.
    """
    statement = _batch_delete_statement(window, cutoff)
    deleted = 0
    while True:
        result = await session.execute(statement)
        # ``rowcount`` lives on CursorResult; AsyncSession.execute is typed as the base
        # Result, so the narrowing is asserted here rather than widened with Any.
        rows = cast("CursorResult[Any]", result).rowcount or 0
        deleted += rows
        if rows < BATCH_SIZE:
            return deleted


async def _record_run(
    session: AsyncSession,
    window: RetentionWindow,
    moment: datetime,
    *,
    status: str,
    removed: int,
    duration_ms: int,
    error: str | None,
) -> None:
    """Upsert this table's ``job_runs`` row for the UTC hour of ``moment``.

    The row is keyed ``('retention:<table>', 'retention:<table>:<YYYY-MM-DDTHH>')`` and
    written with ``ON CONFLICT DO UPDATE``, so a second run in the same hour refreshes
    the outcome instead of failing on ``uq_job_runs_job_run_key`` — a retried or
    duplicated tick must never turn into a unique-constraint error. ``result`` is short
    and already redacted: it is what an operator reads to see how much was pruned, or
    which failure stopped a table.
    """
    job = f"{JOB_PREFIX}:{window.table}"
    hour = moment.strftime("%Y-%m-%dT%H")
    run_key = f"{job}:{hour}"
    result = (
        f"removed={removed} duration_ms={duration_ms}"
        if status == "ok"
        else f"failed: {error or 'unknown error'}"
    )
    statement = (
        pg_insert(JobRun)
        .values(job=job, run_key=run_key, started_at=moment, finished_at=moment, result=result)
        .on_conflict_do_update(
            constraint="uq_job_runs_job_run_key",
            set_={"finished_at": moment, "result": result},
        )
    )
    await session.execute(statement)


async def _enforce_window(
    session: AsyncSession, window: RetentionWindow, moment: datetime
) -> RetentionResult:
    """Enforce one table's window inside its own savepoint and return what it did.

    The savepoint is what isolates the tables from each other: a constraint error, a
    missing partition or a permission failure rolls back only this table's deletes, is
    reported as ``failed`` with a redacted message, and the caller's loop goes on to the
    next table (plan 0.7.4). This step does no bookkeeping and logs nothing: the
    ``job_runs`` row, the commit and the outcome record belong to
    :func:`_commit_and_record`, which contains a bookkeeping failure the same way.
    """
    started = time.monotonic()
    deleted = 0
    status = "ok"
    error_text: str | None = None
    try:
        async with session.begin_nested():
            if window.delegate == LOG_PARTITIONS_DELEGATE:
                # Whole-day DROP TABLE, validated and issued by the logs service; this
                # module never deletes a log row one by one (plan 0.4.4).
                deleted = await logs.drop_expired(session, now=moment)
            else:
                days = window.days
                if days is None:
                    raise ValueError(f"retention window {window.table!r} has no window to enforce")
                deleted = await _delete_in_batches(session, window, moment - timedelta(days=days))
    except Exception as error:
        status = "failed"
        deleted = 0
        error_text = _failure_text(error)
    return RetentionResult(
        table=window.table,
        deleted=deleted,
        status=status,
        error=error_text,
        duration_ms=int((time.monotonic() - started) * 1000),
    )


async def _commit_and_record(
    session: AsyncSession, window: RetentionWindow, moment: datetime, result: RetentionResult
) -> RetentionResult:
    """Record ``result`` in ``job_runs``, commit the table's work and emit its outcome.

    The guarded second half of one table's slice of the tick. A failure writing the
    ``job_runs`` row or committing it is not the table's delete failing, but it must not
    escape either: the contract is that one table never stops the rest of the run (plan
    0.7.4), so the exception is contained, the session is rolled back and the table is
    reported ``failed`` with ``deleted=0``.

    The rollback is load-bearing, and it is why the count becomes zero: the deletes were
    released into the session's transaction rather than committed, so a refused
    ``job_runs`` write or a refused commit leaves that table's rows in place. Zero is
    what the table now holds and the next hourly tick retries the prune. When the delete
    step had already failed, its redacted text is kept ahead of the bookkeeping
    failure's so both causes survive in the one bounded line (plan 0.4.7).

    Nothing here raises for the table and nothing here logs a failure: :func:`run` names
    every failing table with its error text in the :class:`RetentionError` it raises,
    and the scheduler's job-named ``error`` record is the single record of the failed
    tick (plan 0.7.4). The ``info`` record of a pruned table is written only after the
    commit has returned, so a line saying a table was pruned never describes a prune
    that was rolled back; it carries ``table``, ``removed`` and ``duration_ms`` as
    structured fields (plan 0.14.1).
    """
    try:
        await _record_run(
            session,
            window,
            moment,
            status=result.status,
            removed=result.deleted,
            duration_ms=result.duration_ms,
            error=result.error,
        )
        await session.commit()
    except Exception as error:
        with contextlib.suppress(Exception):
            await session.rollback()
        bookkeeping = f"job_runs: {_failure_text(error)}"
        combined = f"{result.error}; {bookkeeping}" if result.error else bookkeeping
        return RetentionResult(
            table=result.table,
            deleted=0,
            status="failed",
            error=_bound(combined),
            duration_ms=result.duration_ms,
        )
    if result.status == "ok":
        logger.info(
            "Retention pruned table",
            extra={
                "table": result.table,
                "removed": result.deleted,
                "duration_ms": result.duration_ms,
            },
        )
    return result


async def enforce(
    session: AsyncSession,
    *,
    now: datetime | None = None,
    windows: Sequence[RetentionWindow] = RETENTION_WINDOWS,
) -> list[RetentionResult]:
    """Enforce every window against ``session`` and return one result per table.

    The testable core of the tick. ``now`` defaults to the current UTC time and is the
    moment every cutoff is measured from, so a test can drive the windows with a fixed
    clock. Each table's work runs in its own savepoint through :func:`_enforce_window`
    and is recorded and committed through :func:`_commit_and_record` before the next
    table starts: no transaction is held open across the tables, and a failure late in
    the run cannot roll back a table already pruned. Both halves contain their own
    failures — a refused delete and a refused ``job_runs`` write or commit alike — so a
    failure of either kind leaves that table ``failed`` and the loop goes on.

    A window with ``days=None`` and no delegate never expires, so nothing is executed
    for it and it is reported as ``skipped``: the result list still covers the whole
    table map of plan 0.4.4, and a caller can tell "nothing to delete" from "not looked
    at". A failing table is reported as ``failed`` and never raises out of this function
    — that is what keeps one failing table from stopping the rest.
    """
    moment = _as_utc(now) if now is not None else datetime.now(UTC)
    results: list[RetentionResult] = []
    for window in windows:
        if window.days is None and window.delegate is None:
            results.append(
                RetentionResult(
                    table=window.table,
                    deleted=0,
                    status="skipped",
                    error=None,
                    duration_ms=0,
                )
            )
            continue
        result = await _enforce_window(session, window, moment)
        results.append(await _commit_and_record(session, window, moment, result))
    return results


async def run(now: datetime | None = None) -> None:
    """Enforce every retention window once: the scheduler's hourly tick (plan 0.7.4).

    Callable with no arguments, which is how ``app.workers.scheduler`` runs it. A tick
    opens exactly one session through :func:`app.db.session.session_scope` — the block a
    worker opens for itself, never the request dependency — and runs :func:`enforce`
    over every table. ``now`` is the clock a test injects; the scheduler passes nothing.

    The session is committed before anything is raised: if a table failed, its
    ``job_runs`` row and every other table's pruning are already durable when
    :class:`RetentionError` reaches the scheduler, which records it as the ``retention``
    job's ``last_error`` so ``GET /api/v1/system/health`` shows the failure and the next
    hourly tick retries.

    The ``RetentionError`` names every failing table with its redacted failure text, and
    this function logs nothing on that path: the scheduler's own job-named ``error``
    record (plan 0.7.4) is the single record of the failed tick, so an operator does not
    read the same failure twice. A clean tick emits one ``info`` record carrying the
    table count, the rows removed and the elapsed milliseconds as structured fields.
    """
    started = time.monotonic()
    async with session_scope() as session:
        results = await enforce(session, now=now)
    elapsed_ms = int((time.monotonic() - started) * 1000)
    failed = [result for result in results if result.status == "failed"]
    if failed:
        raise RetentionError(
            "retention failed for "
            + ", ".join(f"{result.table}: {result.error or 'unknown error'}" for result in failed)
            + "; the other tables were pruned"
        )
    logger.info(
        "Retention run finished",
        extra={
            "tables": len(results),
            "removed": sum(result.deleted for result in results),
            "duration_ms": elapsed_ms,
        },
    )
