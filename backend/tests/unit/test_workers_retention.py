"""Unit tests for ``app.workers.retention``: the hourly row-window enforcement.

What is asserted here is the declaration and the statement shape, neither of which needs
a database: the windows are the table plan 0.4.4 fixes, the prune statement is bounded to
10,000 rows with a bound cutoff, the deployments exception keeps each host's latest
successful deployment, an error string loses a DSN password, and the tick raises so the
scheduler can record the job's ``last_error``. The row-level behaviour — what is actually
deleted, batching, savepoint isolation, the partition drop — is exercised against a real
PostgreSQL in ``tests/integration/test_workers_retention.py``.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from app.db.models import Host, LogEntry
from app.workers import retention
from app.workers.retention import (
    BATCH_SIZE,
    RETENTION_WINDOWS,
    RetentionError,
    RetentionResult,
    RetentionWindow,
    enforce,
    run,
)

NOW = datetime(2026, 5, 4, 12, 0, tzinfo=UTC)

# The windows plan 0.4.4 fixes, in the module's own order, with the days each table keeps
# rows for and ``None`` for a table that never expires (or is delegated to the partition
# drop). This is the table ``docs/operations.md`` repeats.
_PLAN_WINDOWS: list[tuple[str, int | None]] = [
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
]

_NEVER_EXPIRING = [
    table for table, days in _PLAN_WINDOWS if days is None and table != "log_entries"
]

# Assembled from parts so no credential-shaped literal sits in this file; the password is
# what a failure text must lose before it reaches a log line or ``job_runs.result``.
_DSN_PREFIX = "postgresql+asyncpg://fleetview:"
_DSN_PASSWORD = "hunter" + "2"
_DSN_SUFFIX = "@127.0.0.1:5432/fleetview"


def _window(table: str) -> RetentionWindow:
    """Return the declared window for ``table``."""
    for window in RETENTION_WINDOWS:
        if window.table == table:
            return window
    raise AssertionError(f"no retention window declares {table!r}")


def _compiled(table: str, cutoff: datetime = NOW) -> tuple[str, dict[str, Any]]:
    """Compile the prune statement for ``table`` and return its SQL and bound values."""
    compiled = retention._batch_delete_statement(_window(table), cutoff).compile(
        dialect=postgresql.dialect()
    )
    return str(compiled), dict(compiled.params)


# ------------------------------------------------------------------------- the windows


def test_retention_windows_are_the_plan_table() -> None:
    """The declaration is exactly the table of plan 0.4.4, in order and without a gap."""
    assert [(window.table, window.days) for window in RETENTION_WINDOWS] == _PLAN_WINDOWS
    assert len({window.table for window in RETENTION_WINDOWS}) == len(RETENTION_WINDOWS)


def test_the_two_conditional_windows_name_their_predicates() -> None:
    """An open alert instance and an open availability interval are live state, not history."""
    assert _window("alert_instances").predicate == "state = 'resolved'"
    assert _window("host_status_events").predicate == "ended_at IS NOT NULL"
    assert _window("alert_instances").timestamp_column == "resolved_at"
    assert _window("host_status_events").timestamp_column == "ended_at"


def test_the_host_status_events_window_prunes_on_the_interval_end() -> None:
    """The window keys on ``ended_at``: a long-lived interval that closed inside it survives."""
    sql, params = _compiled("host_status_events")

    assert "host_status_events.ended_at <" in sql
    assert "host_status_events.started_at" not in sql
    assert "ended_at IS NOT NULL" in sql
    assert params == {"ended_at_1": NOW, "param_1": BATCH_SIZE}


def test_deployments_is_the_one_window_that_keeps_the_rollback_target() -> None:
    """Only ``deployments`` carries the exception, and only ``log_entries`` is delegated."""
    keepers = [
        window.table for window in RETENTION_WINDOWS if window.keep_latest_successful_deployment
    ]
    delegates = [window.table for window in RETENTION_WINDOWS if window.delegate is not None]
    assert keepers == ["deployments"]
    assert delegates == ["log_entries"]
    assert _window("log_entries").delegate == "log_partitions"


def test_never_expiring_windows_carry_no_timestamp_column() -> None:
    """A table that never expires has nothing to age out, so it names no column."""
    for table in _NEVER_EXPIRING:
        window = _window(table)
        assert window.timestamp_column == "", table
        assert window.predicate == "", table
        assert window.delegate is None, table


def test_sessions_never_expire_like_the_plan_lists_them() -> None:
    """Plan 0.4.4 lists ``sessions`` with the tables that never expire."""
    window = _window("sessions")
    assert (window.timestamp_column, window.days, window.predicate) == ("", None, "")


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        pytest.param(
            {"table": "host", "model": Host, "timestamp_column": "registered_at", "days": 1},
            "maps to 'hosts'",
            id="table-name-does-not-match-the-model",
        ),
        pytest.param(
            {"table": "hosts", "model": Host, "timestamp_column": "no_such_column", "days": 1},
            "unknown column 'no_such_column'",
            id="unknown-timestamp-column",
        ),
        pytest.param(
            {"table": "hosts", "model": Host, "timestamp_column": "registered_at", "days": -1},
            "negative days",
            id="negative-days",
        ),
        pytest.param(
            {
                "table": "log_entries",
                "model": LogEntry,
                "timestamp_column": "ts",
                "days": None,
                "delegate": "partition",
            },
            "unknown delegate",
            id="unknown-delegate",
        ),
        pytest.param(
            {
                "table": "log_entries",
                "model": LogEntry,
                "timestamp_column": "ts",
                "days": 14,
                "delegate": "log_partitions",
            },
            "delegated and cannot also fix a row window",
            id="delegated-with-a-row-window",
        ),
    ],
)
def test_a_window_is_validated_against_its_model(kwargs: dict[str, Any], message: str) -> None:
    """A renamed table or column fails when the window is built, not when it is executed."""
    with pytest.raises(ValueError, match=message):
        RetentionWindow(**kwargs)


# ------------------------------------------------------------------- the prune statement


def test_the_prune_statement_is_bounded_and_parameterised() -> None:
    """One statement takes at most 10,000 rows, with the cutoff bound rather than inlined."""
    sql, params = _compiled("alert_events")

    assert "DELETE FROM alert_events" in sql
    assert "WHERE alert_events.id IN (SELECT alert_events.id" in sql
    assert "alert_events.created_at <" in sql
    assert "LIMIT" in sql
    assert params == {"created_at_1": NOW, "param_1": BATCH_SIZE}
    assert "2026-05-04" not in sql
    assert BATCH_SIZE == 10_000


def test_a_conditional_window_adds_its_predicate_to_the_subquery() -> None:
    """The predicate narrows the rows the window may delete, before the batch bound."""
    sql, _ = _compiled("alert_instances")

    assert "state = 'resolved'" in sql
    assert sql.index("state = 'resolved'") < sql.index("LIMIT")


def test_a_composite_key_window_addresses_rows_by_the_row_value() -> None:
    """``notification_state`` has no surrogate id, so its pair of keys addresses the row."""
    sql, _ = _compiled("notification_state")

    assert (
        "WHERE (notification_state.instance_id, notification_state.channel) IN "
        "(SELECT notification_state.instance_id, notification_state.channel" in sql
    )


def test_the_deployments_window_keeps_every_rollback_target_without_a_cutoff() -> None:
    """The rollback-target subquery mirrors rollback_target(): same rows, same order."""
    sql, params = _compiled("deployments", cutoff=datetime(2025, 11, 5, 12, 0, tzinfo=UTC))

    assert (
        "deployments.id NOT IN (SELECT DISTINCT ON (deployments.host_id, "
        "deployments.target_id) deployments.id" in sql
    )
    assert "WHERE deployments.status =" in sql
    assert "deployments.to_sha IS NOT NULL" in sql
    assert (
        "ORDER BY deployments.host_id, deployments.target_id, deployments.started_at DESC, "
        "deployments.id DESC" in sql
    )
    assert "finished_at" not in sql
    assert "deployments.started_at <" in sql
    # Only the status is a constant predicate value; it travels as a bound parameter.
    assert params["status_1"] == "succeeded"
    # The rollback-target subquery is not narrowed by the cutoff: it has no timestamp test.
    assert sql.count("deployments.started_at <") == 1
    assert "2025-11-05" not in sql


def test_a_window_without_a_primary_key_is_refused() -> None:
    """A table with no key to address rows by cannot be pruned in bounded batches."""

    class _Keyless:
        """A mapped-looking model whose table has no primary key."""

        __tablename__ = "no_key"
        __table__ = sa.Table("no_key", sa.MetaData(), sa.Column("at", sa.DateTime))

    keyless = RetentionWindow(table="no_key", model=_Keyless, timestamp_column="at", days=1)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="no primary key"):
        retention._batch_delete_statement(keyless, NOW)


def test_a_model_without_a_table_is_refused() -> None:
    """A window naming something that is not a mapped class fails with a clear error."""

    class _NotMapped:
        __tablename__ = "alert_events"

    with pytest.raises(TypeError, match="no mapped table"):
        RetentionWindow(
            table="alert_events",
            model=_NotMapped,  # type: ignore[arg-type]
            timestamp_column="created_at",
            days=30,
        )


# ------------------------------------------------------------------- failure text & the tick


def test_a_failure_text_redacts_a_database_password() -> None:
    """A driver error naming the DSN must not put the password in a log or job_runs row."""
    dsn = f"{_DSN_PREFIX}{_DSN_PASSWORD}{_DSN_SUFFIX}"
    text = retention._failure_text(RuntimeError(f"could not connect to {dsn}"))

    assert text.startswith("RuntimeError: ")
    assert _DSN_PASSWORD not in text
    assert "***" in text


def test_a_failure_text_is_cut_to_the_health_response_bound() -> None:
    """``last_error`` is rendered by the health endpoint, so a long message is cut."""
    text = retention._failure_text(RuntimeError("x" * 5_000))

    assert len(text) == retention.MAX_ERROR_CHARS
    assert text.endswith("\u2026")


class _UntouchableSession:
    """A session double that fails the test if the worker touches it at all."""

    def begin_nested(self) -> Any:
        raise AssertionError("a never-expiring window must not open a savepoint")

    async def execute(self, *args: Any, **kwargs: Any) -> Any:
        raise AssertionError("a never-expiring window must not run a statement")

    async def commit(self) -> None:
        raise AssertionError("a never-expiring window must not commit")


async def test_never_expiring_windows_are_reported_skipped_without_touching_the_database() -> None:
    """The result list covers the whole table map, and a never-expiring table does nothing."""
    windows = tuple(window for window in RETENTION_WINDOWS if window.table in _NEVER_EXPIRING)

    results = await enforce(_UntouchableSession(), now=NOW, windows=windows)  # type: ignore[arg-type]

    assert [result.table for result in results] == _NEVER_EXPIRING
    assert {(result.status, result.deleted, result.error) for result in results} == {
        ("skipped", 0, None)
    }


@asynccontextmanager
async def _fake_scope(*args: Any, **kwargs: Any) -> AsyncIterator[object]:
    """Stand in for ``session_scope`` without opening a connection."""
    yield object()


def _stub_enforce(
    monkeypatch: pytest.MonkeyPatch, results: list[RetentionResult]
) -> list[dict[str, Any]]:
    """Replace ``enforce`` with one that returns ``results`` and records how it was called."""
    calls: list[dict[str, Any]] = []

    async def fake_enforce(
        session: Any, *, now: datetime | None = None, windows: Any = RETENTION_WINDOWS
    ) -> list[RetentionResult]:
        calls.append({"now": now, "windows": tuple(windows)})
        return results

    monkeypatch.setattr(retention, "session_scope", _fake_scope)
    monkeypatch.setattr(retention, "enforce", fake_enforce)
    return calls


async def test_run_raises_after_the_commit_when_a_table_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed table reaches the scheduler as ``last_error``; the healthy tables stay pruned."""
    calls = _stub_enforce(
        monkeypatch,
        [
            RetentionResult("alert_events", 0, "failed", "IntegrityError: boom", 4),
            RetentionResult("host_actions", 12, "ok", None, 7),
            RetentionResult("hosts", 0, "skipped", None, 0),
        ],
    )

    with pytest.raises(RetentionError) as caught:
        await run(now=NOW)

    message = str(caught.value)
    assert "alert_events" in message
    assert "host_actions" not in message
    assert "hosts" not in message
    assert calls == [{"now": NOW, "windows": RETENTION_WINDOWS}]


async def test_run_returns_quietly_when_every_table_succeeded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A clean tick raises nothing, so the scheduler clears the job's ``last_error``."""
    _stub_enforce(
        monkeypatch,
        [
            RetentionResult("alert_events", 5, "ok", None, 7),
            RetentionResult("hosts", 0, "skipped", None, 0),
        ],
    )

    assert await run(now=NOW) is None


# ------------------------------------------------- the tick's log records and bookkeeping


class _FakeSession:
    """A session double that answers every statement without a database.

    ``execute`` reports the same ``rowcount`` for every statement, so a prune statement
    deletes that many rows and the loop of :func:`_delete_in_batches` stops after one
    batch. ``fail_delete`` makes the prune's ``DELETE`` raise, ``fail_commit`` makes the
    commit raise, and every call is counted so a test can assert on the rollback.
    """

    def __init__(
        self,
        *,
        rowcount: int = 0,
        fail_delete: BaseException | None = None,
        fail_commit: BaseException | None = None,
    ) -> None:
        self.rowcount = rowcount
        self.fail_delete = fail_delete
        self.fail_commit = fail_commit
        self.commits = 0
        self.rollbacks = 0

    @asynccontextmanager
    async def begin_nested(self) -> AsyncIterator[None]:
        yield None

    async def execute(self, statement: Any, *args: Any, **kwargs: Any) -> Any:
        if self.fail_delete is not None and statement.is_delete:
            raise self.fail_delete
        return SimpleNamespace(rowcount=self.rowcount)

    async def commit(self) -> None:
        self.commits += 1
        if self.fail_commit is not None:
            raise self.fail_commit

    async def rollback(self) -> None:
        self.rollbacks += 1


def _scope_over(session: _FakeSession) -> Any:
    """Return a ``session_scope`` stand-in that yields ``session``."""

    @asynccontextmanager
    async def scope(*args: Any, **kwargs: Any) -> AsyncIterator[_FakeSession]:
        yield session

    return scope


async def test_the_prune_and_run_records_carry_their_numbers_as_structured_fields(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Both ``info`` records keep a static message and carry their values as extra fields.

    ``JsonLogFormatter`` emits every non-standard ``LogRecord`` attribute under its own
    JSON key (plan 0.14.1), so an operator can filter and sum on ``table``, ``removed``
    and ``duration_ms`` instead of parsing prose.
    """
    session = _FakeSession(rowcount=3)
    _stub_enforce(
        monkeypatch,
        [
            RetentionResult("alert_events", 5, "ok", None, 7),
            RetentionResult("hosts", 0, "skipped", None, 0),
        ],
    )

    with caplog.at_level(logging.INFO, logger="app.workers.retention"):
        await enforce(session, now=NOW, windows=(_window("alert_events"), _window("host_actions")))
        await run(now=NOW)

    pruned = [
        record for record in caplog.records if record.getMessage() == "Retention pruned table"
    ]
    assert [record.__dict__["table"] for record in pruned] == ["alert_events", "host_actions"]
    assert [record.__dict__["removed"] for record in pruned] == [3, 3]
    for record in pruned:
        assert isinstance(record.__dict__["duration_ms"], int)
        assert record.__dict__["duration_ms"] >= 0
        # The values are fields, never interpolated back into the message.
        assert record.__dict__["table"] not in record.getMessage()
        assert record.args == ()

    (finished,) = [
        record for record in caplog.records if record.getMessage() == "Retention run finished"
    ]
    assert finished.__dict__["tables"] == 2
    assert finished.__dict__["removed"] == 5
    assert isinstance(finished.__dict__["duration_ms"], int)
    assert finished.__dict__["duration_ms"] >= 0
    assert finished.args == ()


async def test_a_failing_table_reaches_the_scheduler_as_the_only_error_record(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The retention logger writes no ``error`` record; the scheduler's job-named one is it.

    Plan 0.7.4 makes the scheduler's record the single record of a failed tick, and
    :class:`RetentionError` carries each failing table with its redacted failure text so
    the scheduler's ``last_error`` and its log line say which table failed and why.
    """
    session = _FakeSession(fail_delete=RuntimeError("relation does not exist"))

    async def _no_expired_partitions(session: Any, *, now: Any) -> int:
        return 0

    monkeypatch.setattr(retention, "session_scope", _scope_over(session))
    monkeypatch.setattr(retention.logs, "drop_expired", _no_expired_partitions)

    with (
        caplog.at_level(logging.DEBUG, logger="app.workers.retention"),
        pytest.raises(RetentionError) as caught,
    ):
        await run(now=NOW)

    message = str(caught.value)
    assert "alert_events: RuntimeError: relation does not exist" in message
    assert "host_actions: RuntimeError: relation does not exist" in message
    assert [record.levelname for record in caplog.records if record.levelno >= logging.ERROR] == []


async def test_a_refused_job_runs_write_is_contained_and_the_remaining_tables_still_run(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A bookkeeping failure fails its own table only and is rolled back, not raised."""
    session = _FakeSession(rowcount=3)
    real_record_run = retention._record_run

    async def failing_record_run(
        session: Any,
        window: RetentionWindow,
        moment: datetime,
        *,
        status: str,
        removed: int,
        duration_ms: int,
        error: str | None,
    ) -> None:
        if window.table == "alert_events":
            raise RuntimeError("job_runs refused")
        await real_record_run(
            session,
            window,
            moment,
            status=status,
            removed=removed,
            duration_ms=duration_ms,
            error=error,
        )

    monkeypatch.setattr(retention, "_record_run", failing_record_run)

    with caplog.at_level(logging.INFO, logger="app.workers.retention"):
        results = await enforce(
            session, now=NOW, windows=(_window("alert_events"), _window("host_actions"))
        )

    assert [result.table for result in results] == ["alert_events", "host_actions"]
    failed, kept = results
    assert (failed.status, failed.deleted) == ("failed", 0)
    assert failed.error == "job_runs: RuntimeError: job_runs refused"
    # The loop went on: the second table pruned and committed its own work.
    assert (kept.status, kept.deleted) == ("ok", 3)
    assert (session.commits, session.rollbacks) == (1, 1)
    # No record claims the rolled-back prune happened; the emitted one is the second table's.
    assert [
        record.__dict__["table"]
        for record in caplog.records
        if record.getMessage() == "Retention pruned table"
    ] == ["host_actions"]


@pytest.mark.parametrize(
    ("failing_step", "failure"),
    [
        pytest.param("record_run", "RuntimeError: bookkeeping refused", id="job-runs-write"),
        pytest.param("commit", "RuntimeError: commit refused", id="commit"),
    ],
)
@pytest.mark.parametrize(
    "prior_error",
    [
        pytest.param(None, id="no-delete-failure"),
        pytest.param("IntegrityError: delete refused", id="after-a-delete-failure"),
    ],
)
async def test_a_bookkeeping_failure_keeps_a_delete_failure_ahead_of_its_own(
    monkeypatch: pytest.MonkeyPatch, failing_step: str, failure: str, prior_error: str | None
) -> None:
    """Either half of the bookkeeping failing fails the table and keeps both causes' text."""
    session = _FakeSession(
        fail_commit=RuntimeError("commit refused") if failing_step == "commit" else None
    )

    async def failing_record_run(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("bookkeeping refused")

    if failing_step == "record_run":
        monkeypatch.setattr(retention, "_record_run", failing_record_run)

    delete_step = RetentionResult(
        table="alert_events",
        deleted=4,
        status="failed" if prior_error else "ok",
        error=prior_error,
        duration_ms=9,
    )
    result = await retention._commit_and_record(session, _window("alert_events"), NOW, delete_step)

    expected = f"{prior_error}; job_runs: {failure}" if prior_error else f"job_runs: {failure}"
    assert (result.table, result.status, result.deleted) == ("alert_events", "failed", 0)
    assert result.error == expected
    assert result.duration_ms == 9
    assert session.rollbacks == 1


async def test_a_combined_bookkeeping_failure_is_cut_to_the_health_response_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two bounded texts can still exceed the bound together, so the join is bounded too."""

    async def failing_record_run(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("y" * 60)

    monkeypatch.setattr(retention, "_record_run", failing_record_run)
    session = _FakeSession()
    delete_step = RetentionResult("alert_events", 0, "failed", "x" * 290, 3)

    result = await retention._commit_and_record(session, _window("alert_events"), NOW, delete_step)

    assert result.error is not None
    assert len(result.error) == retention.MAX_ERROR_CHARS
    assert result.error.endswith("\u2026")
    assert result.error.startswith("x" * 10)
