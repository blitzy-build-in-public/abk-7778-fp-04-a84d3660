"""Unit tests for the data-lifecycle workers: ``app.workers.retention`` and
``app.workers.log_partitions``.

What is asserted here are the two hourly ticks that give every store in Fleetview its
stated retention period (plan 0.4.4) and keep the day-partitioned log store able to accept
a line (plan 0.7.4): the windows of ``RETENTION_WINDOWS`` are the plan's table, every
cut-off is the injected clock minus its window, a backlog is emptied in bounded
10,000-row batches, one table's failure is recorded and never stops the rest, a host's
latest successful deployment is kept at any age because it is the rollback target, and the
partition tick creates tomorrow's partition, drops only the days before the window and
does that work once per UTC day.

**A fake session, not a mock of the unit under test.** The window table, the cut-off
arithmetic, the batch loop, the savepoint per table, the run key, the skip-or-retry
decision, the partition boundary and both run entry points are the real code, and so are
``app.services.logs``' partition helpers. Only PostgreSQL is doubled: ``_FakeSession``
records every statement a worker issues (rendered SQL plus the values a driver would
bind), answers a ``DELETE`` from scripted row counts or from an in-memory ``deployments``
table, and emulates the two things the partition tick touches - the ``log_entries``
day-partition catalog that the real log-store helpers read and drop, and the ``job_runs``
rows the tick claims, updates and reads back, with commit, rollback and savepoint
semantics so a rolled-back tick leaves the catalog as it found it. This proves what the
workers ask the database to do, which is what a unit module can prove without a server;
the row-level result of the same statements is proved against a real PostgreSQL 17 in
``tests/integration/test_workers_retention.py`` and
``tests/integration/test_workers_log_partitions.py``.

**Where the brief and the delivered module differ**, and what is asserted instead:

* ``RETENTION_WINDOWS`` lists the never-expiring tables with ``days=None`` rather than
  leaving them out, so the module states the whole answer. The tests assert that every
  configuration table carries no window at all - ``days is None`` and no delegate - and
  that ``enforce`` reports each one ``skipped`` without issuing a statement, which is the
  property the brief is after: nothing in configuration expires.
* ``log_partitions`` keeps no Python ``partition_name``: the name is the database's
  ``log_partition_name(date)`` read through ``app.services.logs.partition_name``, and the
  module holds no second spelling of the convention. The tests assert the exact days the
  tick asks the database about, that the database's answer is reported verbatim, and that
  every name matches a safe identifier so a ``DROP TABLE`` cannot be shaped by anything
  but a date.
* A table with no expired rows costs one probe ``DELETE`` whose row count is zero rather
  than no statement at all, and a failed partition drop raises after committing its
  failure marker rather than returning a ``MaintenanceResult`` - the marker is what tells
  the next tick in the same UTC day to repeat the work.
* ``sessions`` rows are not pruned by this worker: the plan lists them with the tables
  that never expire, and an expired refresh row is refused at verification whether or not
  the row is still there.

Every cut-off is measured from an injected ``now``; nothing here sleeps, reads the wall
clock or needs a database, and no credential in this file is a real one.
"""

from __future__ import annotations

import logging
import re
from collections import deque
from collections.abc import AsyncIterator, Callable, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest
from sqlalchemy.dialects import postgresql

from app.db.models import HostAction
from app.services import logs
from app.settings import Settings
from app.workers import log_partitions, retention
from app.workers.log_partitions import MaintenanceResult, maintain, partition_run_key
from app.workers.retention import (
    BATCH_SIZE,
    RETENTION_WINDOWS,
    RetentionResult,
    RetentionWindow,
    enforce,
)

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
TODAY = date(2026, 5, 4)
TOMORROW = date(2026, 5, 5)

#: The hour of :data:`NOW` as the retention worker spells it in its ``job_runs.run_key``.
HOUR = "2026-05-04T10"

_PARTITION_RE = re.compile(r"^log_entries_([0-9]{8})$")
_SAFE_IDENTIFIER = re.compile(r"^[a-z0-9_]+$")
_DROPPED_NAME_RE = re.compile(r'^DROP TABLE IF EXISTS "([^"]+)"$')

#: AAP 0.4.4's retention table, transcribed once: every table with the days its rows live
#: for, and ``None`` for the tables the plan lists as never expiring and for the delegated
#: ``log_entries`` partition drop. Every assertion about the declared windows iterates
#: this list, so a table silently dropped from ``RETENTION_WINDOWS`` fails this module
#: rather than surviving to production.
PLAN_WINDOWS: tuple[tuple[str, int | None], ...] = (
    ("alert_instances", 400),
    ("alert_events", 400),
    ("host_status_events", 400),
    ("notification_deliveries", 30),
    ("notification_state", 30),
    ("services_health_events", 30),
    ("job_runs", 30),
    ("host_actions", 180),
    ("deployments", 180),
    ("log_entries", None),
    ("users", None),
    ("sessions", None),
    ("hosts", None),
    ("host_tokens", None),
    ("host_labels", None),
    ("log_sources", None),
    ("deployment_targets", None),
    ("service_checks", None),
    ("alert_rules", None),
    ("alert_rule_overrides", None),
    ("alert_rule_state", None),
    ("services", None),
)

#: The tables whose rows the worker deletes by age, with the plan's window in days.
EXPIRING: dict[str, int] = {table: days for table, days in PLAN_WINDOWS if days is not None}

#: The tables the plan lists as never expiring, including the two the module treats so
#: for its own reasons (``sessions``, ``services``).
NEVER_EXPIRING: tuple[str, ...] = tuple(
    table for table, days in PLAN_WINDOWS if days is None and table != "log_entries"
)

#: The configuration and identity tables the plan names as never expiring (AAP 0.4.4).
#: Losing a host row would orphan its metric series and losing a rule would stop alerting.
CONFIGURATION_TABLES: tuple[str, ...] = (
    "users",
    "hosts",
    "host_tokens",
    "host_labels",
    "log_sources",
    "deployment_targets",
    "service_checks",
    "alert_rules",
    "alert_rule_overrides",
    "alert_rule_state",
)

#: Assembled from parts so no credential-shaped literal sits in this file. A driver error
#: naming the DSN is what a failure text must lose before it reaches a log line or a
#: ``job_runs.result``.
_DSN_PREFIX = "postgresql+asyncpg://fleetview:"
_DSN_PASSWORD = "not-a-real" + "-db-password"
_DSN_SUFFIX = "@127.0.0.1:5432/fleetview"


def _partition_name(day: date) -> str:
    """Return the name the database's ``log_partition_name(date)`` gives ``day``.

    The fake session's implementation of the migration 0002 SQL function: ``log_entries_``
    plus the eight-digit UTC day, which is the convention that migration publishes and that
    ``tests/integration`` proves against a real server.
    """
    return f"log_entries_{day:%Y%m%d}"


def _day_of(name: str) -> date:
    """Return the UTC day a ``log_entries_YYYYMMDD`` partition name covers."""
    matched = _PARTITION_RE.fullmatch(name)
    assert matched is not None, f"{name!r} is not a day partition"
    digits = matched.group(1)
    return date(int(digits[:4]), int(digits[4:6]), int(digits[6:]))


def _window(table: str) -> RetentionWindow:
    """Return the window ``RETENTION_WINDOWS`` declares for ``table``."""
    for window in RETENTION_WINDOWS:
        if window.table == table:
            return window
    raise AssertionError(f"RETENTION_WINDOWS declares no window for {table!r}")


def _render(statement: Any) -> tuple[str, dict[str, Any]]:
    """Return ``statement`` as PostgreSQL renders it and the values a driver would bind."""
    compiled = statement.compile(dialect=postgresql.dialect())
    return str(compiled), dict(compiled.params)


@dataclass(frozen=True, slots=True)
class _Recorded:
    """One statement a worker issued: its rendered SQL, bound values and target table."""

    sql: str
    params: dict[str, Any]
    statement: Any
    table: str | None


def _deletes(session: _FakeSession, table: str | None = None) -> list[_Recorded]:
    """Return the ``DELETE`` statements ``session`` recorded, optionally for one table."""
    return [
        recorded
        for recorded in session.statements
        if getattr(recorded.statement, "is_delete", False)
        and (table is None or recorded.table == table)
    ]


def _bound_datetime(recorded: _Recorded) -> datetime:
    """Return the one timestamp ``recorded`` binds, which for a prune statement is its cutoff."""
    values = [value for value in recorded.params.values() if isinstance(value, datetime)]
    assert len(values) == 1, f"expected exactly one bound timestamp, got {values!r}"
    return values[0]


def _bound_day(recorded: _Recorded) -> date:
    """Return the UTC day a partition statement binds as its ``day`` parameter."""
    day = recorded.params["day"]
    assert isinstance(day, date), f"expected a bound day, got {day!r}"
    return day


@asynccontextmanager
async def _scope_over(session: _FakeSession) -> AsyncIterator[_FakeSession]:
    """Stand in for ``app.db.session.session_scope``: commit on exit, roll back on error.

    The same transaction contract the real helper documents, so a worker's ``run`` entry
    point is exercised without opening a connection.
    """
    try:
        yield session
        await session.commit()
    except BaseException:
        await session.rollback()
        raise


@dataclass(frozen=True, slots=True)
class _JobRun:
    """One ``job_runs`` row as the two workers read and write it."""

    started_at: datetime | None
    result: str | None
    finished_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class _DeploymentRow:
    """One ``deployments`` row: the columns the rollback-target rule reads."""

    id: int
    host_id: str
    target_id: int
    status: str
    to_sha: str | None
    started_at: datetime


class _Result:
    """The slice of ``sqlalchemy.Result`` these workers read."""

    def __init__(
        self,
        *,
        rowcount: int = 0,
        scalar: Any = None,
        scalars: Sequence[Any] = (),
        row: Any = None,
    ) -> None:
        self.rowcount = rowcount
        self._scalar = scalar
        self._scalars = list(scalars)
        self._row = row

    def scalars(self) -> _Result:
        return self

    def all(self) -> list[Any]:
        return list(self._scalars)

    def scalar_one(self) -> Any:
        return self._scalar

    def one_or_none(self) -> Any:
        return self._row


class _FakeSession:
    """A session double that records every statement and emulates the stores it touches.

    ``execute`` answers from four emulations, all of them driven by what the statement
    carries:

    * a ``DELETE`` on a retention table returns the next scripted row count for that table
      (or the number PostgreSQL would remove from :attr:`deployments` when rows are
      scripted), so the batch loop and the reported totals are the worker's own arithmetic;
    * the log-store partition statements the real ``app.services.logs`` helpers issue are
      answered from :attr:`partitions`, an in-memory catalog of ``log_entries_YYYYMMDD``
      names, so ``ensure_partition``, ``partition_name``, ``partition_names`` and
      ``drop_expired`` all run for real against a catalog the test can inspect;
    * ``job_runs`` inserts, updates and lookups are answered from :attr:`job_runs`, so the
      claim, the recorded outcome and the failure marker are assertions a test can make;
    * ``commit``, ``rollback`` and ``begin_nested`` move a committed snapshot, so a
      rolled-back tick leaves the catalog and ``job_runs`` as it found them and a savepoint
      that failed is recorded in :attr:`savepoints`.
    """

    def __init__(
        self,
        *,
        catalog: Iterable[date] = (),
        rowcounts: Mapping[str, Sequence[int]] | None = None,
        fail_delete: Mapping[str, BaseException] | None = None,
        fail_ensure: BaseException | None = None,
        fail_drop: BaseException | None = None,
        fail_upsert: Mapping[str, BaseException] | None = None,
        job_runs: Mapping[tuple[str, str], _JobRun] | None = None,
        names: Mapping[date, str] | None = None,
        deployments: Sequence[_DeploymentRow] | None = None,
    ) -> None:
        self.names = dict(names or {})
        self.partitions: set[str] = {self.partition_name(day) for day in catalog}
        self.pending: dict[str, deque[int]] = {
            table: deque(counts) for table, counts in (rowcounts or {}).items()
        }
        self.fail_delete = dict(fail_delete or {})
        self.fail_ensure = fail_ensure
        self.fail_drop = fail_drop
        self.fail_upsert = dict(fail_upsert or {})
        self.job_runs: dict[tuple[str, str], _JobRun] = dict(job_runs or {})
        self.deployments: list[_DeploymentRow] | None = (
            list(deployments) if deployments is not None else None
        )
        self.statements: list[_Recorded] = []
        self.drops: list[str] = []
        self.ensures: list[date] = []
        self.claim_attempts: list[str] = []
        self.claimed: list[str] = []
        self.commits = 0
        self.rollbacks = 0
        self.savepoints: list[bool] = []
        self._committed_partitions = set(self.partitions)
        self._committed_job_runs = dict(self.job_runs)

    def partition_name(self, day: date) -> str:
        """Return the name the database's ``log_partition_name(date)`` gives ``day``."""
        return self.names.get(day, _partition_name(day))

    def _record(self, statement: Any, *, table: str | None = None) -> _Recorded:
        """Record ``statement`` and return what was recorded."""
        sql, params = _render(statement)
        if table is None:
            target = getattr(statement, "table", None)
            table = getattr(target, "name", None)
        recorded = _Recorded(sql=sql, params=params, statement=statement, table=table)
        self.statements.append(recorded)
        return recorded

    def _claim(self, recorded: _Recorded) -> int | None:
        """Insert the ``job_runs`` claim: an id when this tick claimed the key, else nothing."""
        params = recorded.params
        run_key = params["run_key"]
        self.claim_attempts.append(run_key)
        key = (params["job"], run_key)
        if key in self.job_runs:
            return None
        self.job_runs[key] = _JobRun(started_at=params["started_at"], result=params.get("result"))
        self.claimed.append(run_key)
        return 1

    def _upsert(self, recorded: _Recorded) -> int:
        """Write the ``job_runs`` row an upsert names and return one affected row."""
        params = recorded.params
        job = params["job"]
        if job in self.fail_upsert:
            raise self.fail_upsert[job]
        self.job_runs[(job, params["run_key"])] = _JobRun(
            started_at=params.get("started_at"),
            result=params.get("result"),
            finished_at=params.get("finished_at"),
        )
        return 1

    def _deployments_expired(self, recorded: _Recorded) -> int:
        """Answer the ``deployments`` delete as PostgreSQL would for the scripted rows.

        The count comes from what the statement itself carries - the bound cut-off, the
        bound rollback-target status and whether the ``NOT IN (SELECT DISTINCT ON ...)``
        exclusion is present - so a statement that lost its exclusion, its status or its
        cut-off answers a different number and the scenario fails.
        """
        rows = self.deployments or []
        cutoff = recorded.params["started_at_1"]
        status = recorded.params.get("status_1")
        expired = [row for row in rows if row.started_at < cutoff]
        if "NOT IN (SELECT DISTINCT ON" in recorded.sql:
            latest: dict[tuple[str, int], _DeploymentRow] = {}
            for row in rows:
                if row.status != status or row.to_sha is None:
                    continue
                key = (row.host_id, row.target_id)
                winner = latest.get(key)
                if winner is None or (row.started_at, row.id) > (winner.started_at, winner.id):
                    latest[key] = row
            kept = {row.id for row in latest.values()}
            expired = [row for row in expired if row.id not in kept]
        return min(len(expired), BATCH_SIZE)

    async def scalar(self, statement: Any) -> Any:
        """Answer the ``job_runs`` claim the partition tick runs through ``session.scalar``."""
        assert getattr(statement, "is_insert", False), (
            "the only scalar() the workers issue is a claim"
        )
        return self._claim(self._record(statement, table="job_runs"))

    async def execute(self, statement: Any, *args: Any, **kwargs: Any) -> _Result:
        sql, _ = _render(statement)
        if sql.startswith("SELECT log_partition_name"):
            return _Result(scalar=self.partition_name(_bound_day(self._record(statement))))
        if sql.startswith("SELECT ensure_log_partition"):
            day = _bound_day(self._record(statement))
            self.ensures.append(day)
            if self.fail_ensure is not None:
                raise self.fail_ensure
            self.partitions.add(self.partition_name(day))
            return _Result()
        if sql.startswith("SELECT child.relname"):
            self._record(statement)
            return _Result(scalars=sorted(self.partitions))
        if sql.startswith("DROP TABLE"):
            recorded = self._record(statement)
            if self.fail_drop is not None:
                raise self.fail_drop
            matched = _DROPPED_NAME_RE.fullmatch(recorded.sql)
            assert matched is not None, f"unexpected drop statement {recorded.sql!r}"
            name = matched.group(1)
            self.partitions.discard(name)
            self.drops.append(name)
            return _Result(rowcount=1)
        if getattr(statement, "is_delete", False):
            recorded = self._record(statement)
            table = recorded.table or ""
            if table in self.fail_delete:
                raise self.fail_delete[table]
            if table == "deployments" and self.deployments is not None:
                return _Result(rowcount=self._deployments_expired(recorded))
            queued = self.pending.get(table)
            return _Result(rowcount=queued.popleft() if queued else 0)
        if getattr(statement, "is_insert", False):
            recorded = self._record(statement, table="job_runs")
            if "DO NOTHING" in recorded.sql:
                return _Result(row=1 if self._claim(recorded) is not None else None)
            return _Result(rowcount=self._upsert(recorded))
        if getattr(statement, "is_update", False):
            recorded = self._record(statement, table="job_runs")
            params = recorded.params
            key = (params["job_1"], params["run_key_1"])
            row = self.job_runs.get(key) or _JobRun(started_at=None, result=None)
            self.job_runs[key] = replace(
                row,
                started_at=params.get("started_at", row.started_at),
                finished_at=params.get("finished_at", row.finished_at),
                result=params.get("result", row.result),
            )
            return _Result(rowcount=1)
        if getattr(statement, "is_select", False):
            recorded = self._record(statement, table="job_runs")
            params = recorded.params
            row = self.job_runs.get((params["job_1"], params["run_key_1"]))
            return _Result(row=None if row is None else (row.result, row.started_at))
        raise AssertionError(f"the fake session does not answer {sql!r}")

    @asynccontextmanager
    async def begin_nested(self) -> AsyncIterator[None]:
        """Emulate a savepoint: a failure inside it restores the state it opened on."""
        partitions = set(self.partitions)
        job_runs = dict(self.job_runs)
        rolled_back = False
        try:
            yield
        except BaseException:
            self.partitions = partitions
            self.job_runs = job_runs
            rolled_back = True
            raise
        finally:
            self.savepoints.append(rolled_back)

    async def commit(self) -> None:
        """Make the current state the committed snapshot."""
        self.commits += 1
        self._committed_partitions = set(self.partitions)
        self._committed_job_runs = dict(self.job_runs)

    async def rollback(self) -> None:
        """Discard everything since the last commit."""
        self.rollbacks += 1
        self.partitions = set(self._committed_partitions)
        self.job_runs = dict(self._committed_job_runs)


# --------------------------------------------------------------------------- fixtures


@pytest.fixture
def worker_settings(
    monkeypatch: pytest.MonkeyPatch, settings_factory: Callable[..., Settings]
) -> Callable[..., Settings]:
    """Install a validated ``Settings`` at the two modules' configuration boundary.

    ``settings_factory`` is the conftest fixture and builds the product's own ``Settings``
    from the environment with named overrides. The workers each bind ``get_settings`` in
    their own namespace, so that binding is where the built object is installed. Nothing
    about either worker is replaced.
    """

    def _install(**overrides: object) -> Settings:
        built = settings_factory(**overrides)
        monkeypatch.setattr(log_partitions, "get_settings", lambda: built)
        monkeypatch.setattr(logs, "get_settings", lambda: built)
        return built

    return _install


def _partition_name_queries(session: _FakeSession) -> list[_Recorded]:
    """Return the statements that asked the database a day partition's name."""
    return [
        recorded
        for recorded in session.statements
        if recorded.sql.startswith("SELECT log_partition_name")
    ]


# ------------------------------------------------------------------- the declared windows


def test_the_declared_windows_are_exactly_the_plans_table() -> None:
    """Every table of AAP 0.4.4 is declared once, with the plan's days, and nothing else is."""
    assert isinstance(RETENTION_WINDOWS, tuple)
    declared = {window.table: window.days for window in RETENTION_WINDOWS}

    assert len({window.table for window in RETENTION_WINDOWS}) == len(RETENTION_WINDOWS)
    for table, days in PLAN_WINDOWS:
        assert table in declared, f"RETENTION_WINDOWS declares no window for {table!r}"
        assert declared[table] == days, table
    assert set(declared) == {table for table, _ in PLAN_WINDOWS}


@pytest.mark.parametrize("table", CONFIGURATION_TABLES)
def test_a_configuration_table_carries_no_expiry_window(table: str) -> None:
    """Configuration and identity never expire: the window names no days and no delegate."""
    window = _window(table)

    assert window.days is None, f"{table} would lose rows after {window.days} days"
    assert window.delegate is None, table
    assert window.timestamp_column == "", table
    assert window.predicate == "", table


def test_sessions_and_services_never_expire() -> None:
    """``sessions`` is on the plan's never-expire list and ``services`` is current inventory."""
    for table in ("sessions", "services"):
        window = _window(table)
        assert (window.days, window.delegate, window.timestamp_column) == (None, None, ""), table


def test_log_entries_is_the_one_delegated_window() -> None:
    """The log table's retention is a partition drop, never a row delete in this worker."""
    delegates = [window.table for window in RETENTION_WINDOWS if window.delegate is not None]
    keepers = [
        window.table for window in RETENTION_WINDOWS if window.keep_latest_successful_deployment
    ]

    assert delegates == ["log_entries"]
    assert keepers == ["deployments"]
    window = _window("log_entries")
    assert window.delegate == "log_partitions"
    assert window.days is None
    assert window.timestamp_column == "ts"


def test_the_batch_bound_is_the_plans_ten_thousand_rows() -> None:
    """Plan 0.7.4 fixes the bound at 10,000 rows per statement and a one-hour cadence."""
    assert BATCH_SIZE == 10_000
    assert retention.INTERVAL_SECONDS == 3600.0
    assert log_partitions.INTERVAL_SECONDS == 3600.0


# --------------------------------------------------------------------- cut-offs and batching


@pytest.mark.parametrize("table", sorted(EXPIRING))
async def test_every_cutoff_is_the_injected_now_minus_its_window(table: str) -> None:
    """The bound cut-off is ``now - days`` in UTC, and the batch bound rides as a parameter."""
    session = _FakeSession()

    results = await enforce(session, now=NOW, windows=(_window(table),))

    assert [result.table for result in results] == [table]
    assert results[0].status == "ok"
    (deleted,) = _deletes(session)
    assert deleted.table == table
    assert _bound_datetime(deleted) == NOW - timedelta(days=EXPIRING[table])
    assert _bound_datetime(deleted).tzinfo is UTC
    assert deleted.params["param_1"] == BATCH_SIZE


async def test_a_naive_now_is_read_as_utc() -> None:
    """A clock without a zone names the UTC cut-off, never the server's local day."""
    session = _FakeSession()

    await enforce(session, now=datetime(2026, 5, 4, 10, 15, 30), windows=(_window("host_actions"),))

    (deleted,) = _deletes(session)
    assert _bound_datetime(deleted) == datetime(2025, 11, 5, 10, 15, 30, tzinfo=UTC)


async def test_a_row_exactly_at_the_cutoff_is_retained_because_the_prune_is_strictly_before(
    worker_settings: Callable[..., Settings],
) -> None:
    """Every prune compares with ``<``, so the row sitting on the cut-off survives."""
    worker_settings()
    session = _FakeSession()

    await enforce(session, now=NOW)

    for table in sorted(EXPIRING):
        (recorded,) = _deletes(session, table)
        column = _window(table).timestamp_column
        assert f"{table}.{column} <" in recorded.sql, table
        assert "<=" not in recorded.sql, table


async def test_the_window_table_is_a_parameter_not_a_global() -> None:
    """A caller-supplied window prunes by its own days and records its own run key."""
    custom = RetentionWindow(
        table="host_actions", model=HostAction, timestamp_column="started_at", days=1
    )
    session = _FakeSession(rowcounts={"host_actions": [2]})

    results = await enforce(session, now=NOW, windows=(custom,))

    assert [result.table for result in results] == ["host_actions"]
    assert results[0].deleted == 2
    (deleted,) = _deletes(session)
    assert _bound_datetime(deleted) == NOW - timedelta(days=1)
    assert _deletes(session, "alert_events") == []
    assert set(session.job_runs) == {("retention:host_actions", f"retention:host_actions:{HOUR}")}


async def test_a_never_expiring_window_is_skipped_without_touching_the_database() -> None:
    """Every never-expiring table is reported skipped and issues no statement at all."""
    session = _FakeSession()
    windows = tuple(_window(table) for table in NEVER_EXPIRING)

    results = await enforce(session, now=NOW, windows=windows)

    assert [result.table for result in results] == list(NEVER_EXPIRING)
    assert all(isinstance(result, RetentionResult) for result in results)
    assert {(result.status, result.deleted, result.error) for result in results} == {
        ("skipped", 0, None)
    }
    assert session.statements == []
    assert (session.commits, session.rollbacks) == (0, 0)


async def test_the_result_covers_every_table_in_the_plan(
    worker_settings: Callable[..., Settings],
) -> None:
    """A full tick reports one result per declared table, in order, and prunes only what expires."""
    worker_settings()
    session = _FakeSession()

    results = await enforce(session, now=NOW)

    assert [result.table for result in results] == [window.table for window in RETENTION_WINDOWS]
    assert [result.table for result in results if result.status == "skipped"] == list(
        NEVER_EXPIRING
    )
    assert {recorded.table for recorded in _deletes(session)} == set(EXPIRING)
    assert {key[0] for key in session.job_runs} == {
        f"retention:{table}" for table in (*EXPIRING, "log_entries")
    }


async def test_a_large_backlog_is_emptied_in_bounded_batches() -> None:
    """25,000 expired rows take three deletes, each bounded by the plan's 10,000-row limit."""
    session = _FakeSession(rowcounts={"services_health_events": [BATCH_SIZE, BATCH_SIZE, 5_000]})

    results = await enforce(session, now=NOW, windows=(_window("services_health_events"),))

    assert results[0].deleted == 25_000
    deletes = _deletes(session)
    assert len(deletes) == 3
    cutoff = NOW - timedelta(days=EXPIRING["services_health_events"])
    for recorded in deletes:
        assert recorded.params["param_1"] == BATCH_SIZE
        assert str(BATCH_SIZE) not in recorded.sql
        assert cutoff.date().isoformat() not in recorded.sql
        assert _bound_datetime(recorded) == cutoff
    # The loop re-issues the one statement it built rather than a fresh one per batch.
    assert len({recorded.sql for recorded in deletes}) == 1


@pytest.mark.parametrize(
    ("counts", "statements", "deleted"),
    [
        pytest.param([], 1, 0, id="no-expired-rows-one-probe"),
        pytest.param([BATCH_SIZE - 1], 1, BATCH_SIZE - 1, id="short-batch-ends-the-loop"),
        pytest.param([BATCH_SIZE, 0], 2, BATCH_SIZE, id="full-batch-then-empty"),
        pytest.param([BATCH_SIZE, 2], 2, BATCH_SIZE + 2, id="full-batch-then-partial"),
    ],
)
async def test_the_batch_loop_stops_on_the_first_short_statement(
    counts: list[int], statements: int, deleted: int
) -> None:
    """A table with no expired rows costs one probe; a full batch asks for one more."""
    session = _FakeSession(rowcounts={"host_actions": counts})

    results = await enforce(session, now=NOW, windows=(_window("host_actions"),))

    assert len(_deletes(session)) == statements
    assert results[0].deleted == deleted


async def test_one_failing_table_is_recorded_and_the_rest_still_run() -> None:
    """One refused delete fails its own table only: the loop, the commits and the rows go on."""
    failure = RuntimeError("permission denied for table services_health_events")
    session = _FakeSession(
        rowcounts={"notification_state": [4], "job_runs": [6]},
        fail_delete={"services_health_events": failure},
    )
    windows = tuple(
        _window(table) for table in ("services_health_events", "notification_state", "job_runs")
    )

    results = await enforce(session, now=NOW, windows=windows)

    assert [result.table for result in results] == [
        "services_health_events",
        "notification_state",
        "job_runs",
    ]
    failed, state, runs = results
    assert (failed.status, failed.deleted) == ("failed", 0)
    assert failed.error == "RuntimeError: permission denied for table services_health_events"
    assert (state.status, state.deleted) == ("ok", 4)
    assert (runs.status, runs.deleted) == ("ok", 6)
    # One savepoint per table, and only the failing table's rolled back.
    assert session.savepoints == [True, False, False]
    # Each table records and commits its own outcome, so a late failure undoes nothing.
    assert session.commits == 3
    failed_row = session.job_runs[
        ("retention:services_health_events", f"retention:services_health_events:{HOUR}")
    ]
    assert failed_row.result == (
        "failed: RuntimeError: permission denied for table services_health_events"
    )
    state_row = session.job_runs[
        ("retention:notification_state", f"retention:notification_state:{HOUR}")
    ]
    assert state_row.result is not None
    assert state_row.result.startswith("removed=4 duration_ms=")


async def test_a_refused_job_runs_write_fails_only_its_own_table() -> None:
    """Bookkeeping is contained too: its table is rolled back and the rest of the run goes on."""
    session = _FakeSession(
        rowcounts={"host_actions": [3]},
        fail_upsert={"retention:alert_events": RuntimeError("job_runs refused")},
    )

    results = await enforce(
        session, now=NOW, windows=(_window("alert_events"), _window("host_actions"))
    )

    failed, kept = results
    assert (failed.table, failed.status, failed.deleted) == ("alert_events", "failed", 0)
    assert failed.error == "job_runs: RuntimeError: job_runs refused"
    assert (kept.table, kept.status, kept.deleted) == ("host_actions", "ok", 3)
    assert (session.commits, session.rollbacks) == (1, 1)


async def test_a_failure_text_loses_the_database_password() -> None:
    """A driver error naming the DSN leaves the password out of the result and the row."""
    dsn = f"{_DSN_PREFIX}{_DSN_PASSWORD}{_DSN_SUFFIX}"
    session = _FakeSession(fail_delete={"job_runs": RuntimeError(f"could not connect to {dsn}")})

    results = await enforce(session, now=NOW, windows=(_window("job_runs"),))

    error = results[0].error or ""
    assert _DSN_PASSWORD not in error
    assert "***" in error
    assert error.startswith("RuntimeError: ")
    row = session.job_runs[("retention:job_runs", f"retention:job_runs:{HOUR}")]
    assert row.result is not None
    assert _DSN_PASSWORD not in row.result
    assert row.result.startswith("failed: RuntimeError: ")


# --------------------------------------------------------------- the rollback target


async def test_the_deployments_prune_keeps_every_rollback_target() -> None:
    """The exclusion in the statement is the deployment service's rollback-target definition."""
    session = _FakeSession()

    await enforce(session, now=NOW, windows=(_window("deployments"),))

    (recorded,) = _deletes(session, "deployments")
    assert (
        "deployments.id NOT IN (SELECT DISTINCT ON (deployments.host_id, "
        "deployments.target_id) deployments.id" in recorded.sql
    )
    assert "deployments.status = " in recorded.sql
    assert recorded.params["status_1"] == "succeeded"
    assert "deployments.to_sha IS NOT NULL" in recorded.sql
    assert (
        "ORDER BY deployments.host_id, deployments.target_id, deployments.started_at DESC, "
        "deployments.id DESC" in recorded.sql
    )
    assert recorded.params["started_at_1"] == NOW - timedelta(days=EXPIRING["deployments"])
    # The kept-row subquery is not narrowed by the cut-off, so a target of any age survives;
    # only the rows being removed are tested against the 180-day window.
    assert recorded.sql.count("deployments.started_at <") == 1
    assert "finished_at" not in recorded.sql


_SHORT_SHA = "a" * 40


def _deployment(
    identifier: int,
    *,
    status: str = "succeeded",
    to_sha: str | None = _SHORT_SHA,
    age_days: int = 400,
    host_id: str = "host-a",
    target_id: int = 1,
) -> _DeploymentRow:
    """Return a deployment row ``age_days`` before ``NOW``."""
    return _DeploymentRow(
        id=identifier,
        host_id=host_id,
        target_id=target_id,
        status=status,
        to_sha=to_sha,
        started_at=NOW - timedelta(days=age_days),
    )


async def _prune_deployments(rows: Sequence[_DeploymentRow]) -> RetentionResult:
    """Run the deployments window against a fake holding ``rows`` and return its result."""
    session = _FakeSession(deployments=rows)

    results = await enforce(session, now=NOW, windows=(_window("deployments"),))

    (recorded,) = _deletes(session, "deployments")
    assert "NOT IN (SELECT DISTINCT ON" in recorded.sql
    return results[0]


async def test_a_hosts_only_successful_deployment_is_never_deleted() -> None:
    """A 400-day-old successful deployment is the rollback target, so nothing is removed."""
    result = await _prune_deployments([_deployment(1)])

    assert (result.status, result.deleted) == ("ok", 0)


async def test_a_failed_deployment_of_the_same_age_is_deleted() -> None:
    """A failure is no rollback target, so it ages out with the 180-day window."""
    result = await _prune_deployments([_deployment(1, status="failed", to_sha=None)])

    assert result.deleted == 1


async def test_a_successful_row_naming_no_commit_is_not_a_rollback_target() -> None:
    """A succeeded row with no ``to_sha`` names no commit, so it neither survives nor displaces."""
    result = await _prune_deployments([_deployment(1, to_sha=None)])

    assert result.deleted == 1


async def test_an_older_successful_deployment_is_deleted_while_the_newest_is_kept() -> None:
    """Each host and target keeps its newest success; the one before it is pruned."""
    rows = [
        _deployment(1, age_days=500),
        _deployment(2, age_days=400),
        _deployment(3, age_days=400, host_id="host-b"),
    ]

    result = await _prune_deployments(rows)

    assert result.deleted == 1


async def test_a_deployment_inside_the_window_is_not_deleted() -> None:
    """A run inside the 180-day window is still inside its retention, failure or not."""
    result = await _prune_deployments([_deployment(1, status="failed", to_sha=None, age_days=10)])

    assert result.deleted == 0


# ----------------------------------------------------------------------- log partitions


def test_the_run_key_names_the_utc_day_the_tick_acts_on() -> None:
    """``partition:<YYYY-MM-DD>``: the day is the key, so two days never share a run."""
    assert partition_run_key(TODAY) == "partition:2026-05-04"
    assert partition_run_key(TOMORROW) == "partition:2026-05-05"
    assert partition_run_key(TODAY) == partition_run_key(date(2026, 5, 4))
    assert partition_run_key(TODAY) != partition_run_key(TOMORROW)


def test_the_worker_keeps_no_partition_naming_of_its_own() -> None:
    """The name comes from the database's function through the log store, not from Python."""
    assert not hasattr(log_partitions, "partition_name")
    assert log_partitions.JOB_NAME == "log_partitions"


async def test_a_first_tick_ensures_tomorrow_then_today_and_drops_only_the_old_days(
    worker_settings: Callable[..., Settings],
) -> None:
    """Tomorrow is prepared first, today repaired, and the drop stops at the boundary day."""
    worker_settings()
    session = _FakeSession(
        catalog=[
            date(2026, 4, 17),
            date(2026, 4, 18),
            date(2026, 4, 19),
            date(2026, 4, 20),
            date(2026, 4, 21),
            TODAY,
        ]
    )

    outcome = await maintain(session, now=NOW)

    assert outcome.skipped is False
    assert outcome.ran_at == NOW
    assert outcome.created == ("log_entries_20260505", "log_entries_20260504")
    assert outcome.dropped == (
        "log_entries_20260417",
        "log_entries_20260418",
        "log_entries_20260419",
    )
    assert session.ensures == [TOMORROW, TODAY]
    # Both day names came from the database's log_partition_name(), asked for those two days.
    assert {_bound_day(recorded) for recorded in _partition_name_queries(session)} == {
        TODAY,
        TOMORROW,
    }
    for name in outcome.created:
        assert _PARTITION_RE.fullmatch(name), name
        assert _SAFE_IDENTIFIER.fullmatch(name), name
    # 2026-04-20 is the first day inside the 14-day window and survives the drop.
    assert min(_day_of(name) for name in session.partitions) == date(2026, 4, 20)
    assert session.drops == list(outcome.dropped)
    row = session.job_runs[("log_partitions", partition_run_key(TODAY))]
    assert row.result == (
        "created=log_entries_20260505,log_entries_20260504;"
        "dropped=log_entries_20260417,log_entries_20260418,log_entries_20260419"
    )
    assert session.claimed == ["partition:2026-05-04"]
    assert (session.commits, session.rollbacks) == (1, 0)


async def test_the_worker_reports_the_partition_names_the_database_gives_it(
    worker_settings: Callable[..., Settings],
) -> None:
    """A name the database answers with is reported verbatim, never re-derived in Python."""
    worker_settings()
    # A valid day-partition name the tick could not have derived from the date it asked for.
    reported = "log_entries_20991231"
    session = _FakeSession(catalog=[TODAY], names={TOMORROW: reported})

    outcome = await maintain(session, now=NOW)

    assert outcome.created == (reported, "log_entries_20260504")
    assert all(_SAFE_IDENTIFIER.fullmatch(name) for name in outcome.created)
    assert reported in session.partitions
    assert "log_entries_20260505" not in session.partitions


async def test_a_missing_todays_partition_is_logged_at_error_and_created(
    worker_settings: Callable[..., Settings], caplog: pytest.LogCaptureFixture
) -> None:
    """With no partition for today every log batch is refused, so the tick says so loudly."""
    worker_settings()
    session = _FakeSession(catalog=[date(2026, 4, 19)])

    with caplog.at_level(logging.ERROR, logger="app.workers.log_partitions"):
        outcome = await maintain(session, now=NOW)

    assert outcome.created == ("log_entries_20260505", "log_entries_20260504")
    errors = [record for record in caplog.records if record.levelno == logging.ERROR]
    assert len(errors) == 1
    assert getattr(errors[0], "partition", None) == "log_entries_20260504"
    assert "refused" in errors[0].getMessage()


@pytest.mark.parametrize(
    ("days", "oldest_retained", "first_dropped"),
    [
        pytest.param(None, date(2026, 4, 20), date(2026, 4, 19), id="configured-default-14"),
        pytest.param(3, date(2026, 5, 1), date(2026, 4, 30), id="configured-window-3"),
    ],
)
async def test_the_partition_boundary_is_today_minus_the_configured_window(
    worker_settings: Callable[..., Settings],
    days: int | None,
    oldest_retained: date,
    first_dropped: date,
) -> None:
    """``log_retention_days`` moves the boundary and nothing else; no argument means 14."""
    built = worker_settings(log_retention_days=days)
    if days is None:
        assert built.log_retention_days == 14
    session = _FakeSession(
        catalog=[
            oldest_retained - timedelta(days=2),
            oldest_retained - timedelta(days=1),
            oldest_retained,
            oldest_retained + timedelta(days=1),
            TODAY,
        ]
    )

    outcome = await maintain(session, now=NOW)

    assert outcome.skipped is False
    dropped_days = [_day_of(name) for name in outcome.dropped]
    assert dropped_days == [oldest_retained - timedelta(days=2), first_dropped]
    assert dropped_days[-1] == oldest_retained - timedelta(days=1)
    assert min(_day_of(name) for name in session.partitions) == oldest_retained
    assert outcome.created == ("log_entries_20260505", "log_entries_20260504")


async def test_a_repeat_tick_in_the_same_day_claims_once_and_repeats_nothing(
    worker_settings: Callable[..., Settings],
) -> None:
    """The day's key is claimed once: a second tick creates nothing and drops nothing."""
    worker_settings()
    session = _FakeSession(catalog=[date(2026, 4, 19), TODAY])

    first = await maintain(session, now=NOW)
    drops = list(session.drops)
    ensures = list(session.ensures)
    second = await maintain(session, now=NOW)

    assert first.skipped is False
    assert second == MaintenanceResult(created=(), dropped=(), skipped=True, ran_at=NOW)
    assert (session.drops, session.ensures) == (drops, ensures)
    assert session.claimed == ["partition:2026-05-04"]
    assert session.claim_attempts == ["partition:2026-05-04", "partition:2026-05-04"]
    # One completed run means one outcome row written once and one commit of the work.
    updates = [r for r in session.statements if getattr(r.statement, "is_update", False)]
    assert len(updates) == 1
    assert session.commits == 1


async def test_a_duplicate_run_whose_row_already_exists_creates_and_drops_nothing(
    worker_settings: Callable[..., Settings],
) -> None:
    """A recorded day with both partitions present does no work and says so."""
    worker_settings()
    stale = date(2026, 4, 1)
    session = _FakeSession(
        catalog=[stale, TODAY, TOMORROW],
        job_runs={
            ("log_partitions", partition_run_key(TODAY)): _JobRun(
                started_at=NOW,
                result="created=log_entries_20260505,log_entries_20260504;dropped=-",
            )
        },
    )

    outcome = await maintain(session, now=NOW)

    assert outcome == MaintenanceResult(created=(), dropped=(), skipped=True, ran_at=NOW)
    assert session.ensures == []
    assert session.drops == []
    assert session.commits == 0
    assert not any(recorded.sql.startswith("DROP TABLE") for recorded in session.statements)
    # The expired day belongs to the tick that claimed the run; a duplicate leaves it alone.
    assert _partition_name(stale) in session.partitions


async def test_an_in_flight_claim_is_skipped_without_reading_the_catalog(
    worker_settings: Callable[..., Settings],
) -> None:
    """A claim with no result inside the cadence is a tick still running, so this one stops."""
    worker_settings()
    session = _FakeSession(
        catalog=[TODAY, TOMORROW],
        job_runs={
            ("log_partitions", partition_run_key(TODAY)): _JobRun(
                started_at=NOW - timedelta(minutes=5), result=None
            )
        },
    )

    outcome = await maintain(session, now=NOW)

    assert outcome == MaintenanceResult(created=(), dropped=(), skipped=True, ran_at=NOW)
    assert session.ensures == []
    assert session.drops == []
    assert not any(
        recorded.sql.startswith("SELECT child.relname") for recorded in session.statements
    )


async def test_a_missing_day_partition_beside_a_recorded_run_is_repaired(
    worker_settings: Callable[..., Settings],
) -> None:
    """Tomorrow's partition missing beside a recorded row is repaired now, not at midnight."""
    worker_settings()
    session = _FakeSession(
        catalog=[TODAY],
        job_runs={
            ("log_partitions", partition_run_key(TODAY)): _JobRun(
                started_at=NOW,
                result="created=log_entries_20260505,log_entries_20260504;dropped=-",
            )
        },
    )

    outcome = await maintain(session, now=NOW)

    assert outcome == MaintenanceResult(
        created=("log_entries_20260505",), dropped=(), skipped=True, ran_at=NOW
    )
    assert session.ensures == [TOMORROW]
    assert session.drops == []
    assert session.savepoints == [False]
    assert (session.commits, session.rollbacks) == (1, 0)


async def test_a_failed_partition_repair_is_raised_for_the_scheduler(
    worker_settings: Callable[..., Settings],
) -> None:
    """A repair that fails names the partition and the day, and drops nothing."""
    worker_settings()
    session = _FakeSession(
        catalog=[TODAY],
        job_runs={
            ("log_partitions", partition_run_key(TODAY)): _JobRun(
                started_at=NOW,
                result="created=log_entries_20260505,log_entries_20260504;dropped=-",
            )
        },
        fail_ensure=RuntimeError("permission denied to create table"),
    )

    with pytest.raises(RuntimeError, match="could not repair missing log partition") as caught:
        await maintain(session, now=NOW)

    message = str(caught.value)
    assert "log_entries_20260505" in message
    assert "2026-05-05" in message
    assert "permission denied to create table" in message
    assert session.drops == []
    assert session.savepoints == [True]


async def test_the_maintenance_tick_touches_only_log_partitions_and_job_runs(
    worker_settings: Callable[..., Settings],
) -> None:
    """No configuration table is read or written: a log day ages out without touching config."""
    worker_settings()
    session = _FakeSession(catalog=[date(2026, 4, 19), TODAY])

    await maintain(session, now=NOW)

    for recorded in session.statements:
        for table in (*CONFIGURATION_TABLES, "services"):
            assert not re.search(rf"\b{table}\b", recorded.sql), recorded.sql
        if recorded.table == "job_runs":
            continue
        assert recorded.sql.startswith(
            ("SELECT log_partition_name", "SELECT ensure_log_partition", "SELECT child.relname")
        ) or _DROPPED_NAME_RE.fullmatch(recorded.sql), recorded.sql
    assert session.drops
    assert all(_PARTITION_RE.fullmatch(name) for name in session.drops)


# --------------------------------------------------------- failure isolation and loudness


async def test_a_failed_partition_create_records_the_failure_and_drops_nothing(
    worker_settings: Callable[..., Settings],
) -> None:
    """A create failure writes a redacted marker, rolls the work back and raises for last_error."""
    worker_settings()
    dsn = f"{_DSN_PREFIX}{_DSN_PASSWORD}{_DSN_SUFFIX}"
    session = _FakeSession(
        catalog=[date(2026, 4, 19), TODAY],
        fail_ensure=RuntimeError(f"could not connect to {dsn}"),
    )

    with pytest.raises(RuntimeError) as caught:
        await maintain(session, now=NOW)

    message = str(caught.value)
    assert "partition:2026-05-04" in message
    assert "failed at step create" in message
    assert "for UTC day 2026-05-05" in message
    assert "***" in message
    assert _DSN_PASSWORD not in message
    assert session.drops == []
    assert not any(recorded.sql.startswith("DROP TABLE") for recorded in session.statements)
    assert (session.rollbacks, session.commits) == (1, 1)
    marker = session.job_runs[("log_partitions", partition_run_key(TODAY))]
    assert marker.result is not None
    assert marker.result.startswith("failed step=create day=2026-05-05: ")
    assert _DSN_PASSWORD not in marker.result


async def test_a_failed_partition_drop_records_the_failure_and_the_next_tick_repeats_the_work(
    worker_settings: Callable[..., Settings],
) -> None:
    """A drop failure rolls the work back, commits its marker, and the retry completes the day."""
    worker_settings()
    session = _FakeSession(
        catalog=[date(2026, 4, 19), TODAY], fail_drop=RuntimeError("deadlock detected")
    )

    with pytest.raises(RuntimeError) as caught:
        await maintain(session, now=NOW)

    message = str(caught.value)
    assert "failed at step drop" in message
    assert "for UTC day 2026-05-04" in message
    assert "deadlock detected" in message
    assert (session.rollbacks, session.commits) == (1, 1)
    # The rollback undid the partitions this tick created and kept the catalog as it was.
    assert _partition_name(TOMORROW) not in session.partitions
    assert _partition_name(date(2026, 4, 19)) in session.partitions
    marker = session.job_runs[("log_partitions", partition_run_key(TODAY))]
    assert marker.result is not None
    assert marker.result.startswith("failed step=drop day=2026-05-04: ")

    session.fail_drop = None
    outcome = await maintain(session, now=NOW)

    assert outcome.skipped is False
    assert outcome.created == ("log_entries_20260505", "log_entries_20260504")
    assert outcome.dropped == ("log_entries_20260419",)
    assert session.job_runs[("log_partitions", partition_run_key(TODAY))].result == (
        "created=log_entries_20260505,log_entries_20260504;dropped=log_entries_20260419"
    )


async def test_a_failed_marker_write_does_not_replace_the_ticks_own_error(
    worker_settings: Callable[..., Settings], caplog: pytest.LogCaptureFixture
) -> None:
    """A refused ``job_runs`` write is logged; the tick still raises the error it was carrying."""
    worker_settings()
    session = _FakeSession(
        catalog=[date(2026, 4, 19), TODAY],
        fail_drop=RuntimeError("deadlock detected"),
        fail_upsert={"log_partitions": RuntimeError("job_runs is unreachable")},
    )

    with (
        caplog.at_level(logging.ERROR, logger="app.workers.log_partitions"),
        pytest.raises(RuntimeError) as caught,
    ):
        await maintain(session, now=NOW)

    message = str(caught.value)
    assert "failed at step drop" in message
    assert "deadlock detected" in message
    assert "job_runs is unreachable" not in message
    assert "Log partition maintenance could not record its failure in job_runs" in [
        record.getMessage() for record in caplog.records
    ]
    assert ("log_partitions", partition_run_key(TODAY)) not in session.job_runs


async def test_a_clean_retention_run_returns_quietly(
    worker_settings: Callable[..., Settings], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A clean tick raises nothing, so the scheduler clears the job's ``last_error``."""
    worker_settings()
    session = _FakeSession()
    monkeypatch.setattr(retention, "session_scope", lambda: _scope_over(session))

    assert await retention.run(now=NOW) is None
    assert len(session.job_runs) == len(EXPIRING) + 1
    assert session.rollbacks == 0


async def test_a_failed_retention_run_raises_after_committing_the_healthy_tables(
    worker_settings: Callable[..., Settings], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The failing table reaches the scheduler as ``last_error``; the rest stay pruned."""
    worker_settings()
    session = _FakeSession(
        rowcounts={"host_actions": [3]},
        fail_delete={"alert_events": RuntimeError("relation alert_events does not exist")},
    )
    monkeypatch.setattr(retention, "session_scope", lambda: _scope_over(session))

    with pytest.raises(retention.RetentionError) as caught:
        await retention.run(now=NOW)

    message = str(caught.value)
    assert "alert_events: RuntimeError: relation alert_events does not exist" in message
    assert "the other tables were pruned" in message
    assert session.rollbacks == 0
    pruned = session.job_runs[("retention:host_actions", f"retention:host_actions:{HOUR}")]
    assert pruned.result is not None
    assert pruned.result.startswith("removed=3 duration_ms=")
    failed = session.job_runs[("retention:alert_events", f"retention:alert_events:{HOUR}")]
    assert failed.result == "failed: RuntimeError: relation alert_events does not exist"


async def test_a_failed_partition_tick_raises_to_the_scheduler_after_committing_its_marker(
    worker_settings: Callable[..., Settings], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The run entry point propagates the failure once its marker is durable for health."""
    worker_settings()
    session = _FakeSession(
        catalog=[date(2026, 4, 19), TODAY], fail_drop=RuntimeError("deadlock detected")
    )
    monkeypatch.setattr(log_partitions, "session_scope", lambda: _scope_over(session))

    with pytest.raises(RuntimeError, match="failed at step drop"):
        await log_partitions.run(now=NOW)

    marker = session.job_runs[("log_partitions", partition_run_key(TODAY))]
    assert marker.result is not None
    assert marker.result.startswith("failed step=drop day=2026-05-04: ")
    # The marker committed on its own transaction; the scope's rollback as the error unwinds
    # cannot take it with it, so the scheduler's ``last_error`` and the row agree.
    assert (session.commits, session.rollbacks) == (1, 2)


async def test_a_clean_partition_run_returns_quietly(
    worker_settings: Callable[..., Settings], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A clean tick returns nothing and its recorded outcome names what it created and dropped."""
    worker_settings()
    session = _FakeSession(catalog=[date(2026, 4, 19), TODAY])
    monkeypatch.setattr(log_partitions, "session_scope", lambda: _scope_over(session))

    assert await log_partitions.run(now=NOW) is None
    assert session.job_runs[("log_partitions", partition_run_key(TODAY))].result == (
        "created=log_entries_20260505,log_entries_20260504;dropped=log_entries_20260419"
    )
