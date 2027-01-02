"""Unit tests for ``app.workers.log_partitions``: the hourly partition maintenance tick.

The worker is driven here without a database: the log store's partition helpers are
replaced by doubles that record their calls and answer with the catalog the test
decides, the settings stub supplies the retention window, and the session is a fake that
records every statement the tick issues and scripts the two answers its decisions depend
on — whether the ``job_runs`` claim was inserted and what result and start an existing
row already carries. What the cases pin is the tick's decision logic: which partitions
it ensures, when it writes its ``job_runs`` row, when a repeated, in-flight or failed
run is skipped or retried, what it logs loudly and that a failure records a redacted
marker. PostgreSQL's own behaviour — the partitioned table, the conflict clause and the
whole-day drop — is covered by the integration suite.
"""

from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, fields
from datetime import UTC, date, datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy.dialects import postgresql

from app.main import JsonLogFormatter
from app.workers import log_partitions
from app.workers.log_partitions import (
    INTERVAL_SECONDS,
    JOB_NAME,
    MaintenanceResult,
    maintain,
    partition_run_key,
    run,
)

NOW = datetime(2026, 5, 4, 10, 0, tzinfo=UTC)
TODAY = date(2026, 5, 4)
TOMORROW = date(2026, 5, 5)
TODAY_NAME = "log_entries_20260504"
TOMORROW_NAME = "log_entries_20260505"
OLD_NAME = "log_entries_20260419"
DEFAULT_WINDOW = 14


def _name(day: date) -> str:
    """Return the day-partition name the log store's double reports for ``day``."""
    return f"log_entries_{day:%Y%m%d}"


class _ScriptedResult:
    """The answer to a scripted ``execute``: the ``job_runs`` row, or no row at all."""

    def __init__(self, row: tuple[str | None, datetime | None] | None) -> None:
        self._row = row

    def one_or_none(self) -> tuple[str | None, datetime | None] | None:
        return self._row


class _FakeSession:
    """A session double that records the tick's statements and scripts their answers.

    Only two answers are scripted, because only those two drive a decision: the
    ``INSERT ... ON CONFLICT DO NOTHING`` claim returns an id when ``claimed`` and nothing
    when the day's run is already recorded, and the ``job_runs`` lookup answers with the
    row's ``(result, started_at)`` pair when ``row_exists`` and no row otherwise. A
    ``previous`` result implies an existing row unless a test says the row vanished.
    Compiling each statement against the PostgreSQL dialect gives the bound values the
    real driver would receive, so a test can assert the run key, the job name and the
    result string without a database.
    """

    def __init__(
        self,
        *,
        claimed: bool = True,
        previous: str | None = None,
        row_exists: bool | None = None,
        started_at: datetime | None = NOW,
        events: list[str] | None = None,
        fail_on: str | None = None,
    ) -> None:
        self.claimed = claimed
        self.previous = previous
        self.row_exists = previous is not None if row_exists is None else row_exists
        self.started_at = started_at
        self.events = events if events is not None else []
        self.fail_on = fail_on
        self.statements: list[tuple[str, dict[str, Any]]] = []
        self.commits = 0
        self.rollbacks = 0
        self.savepoints = 0

    def _record(self, kind: str, statement: Any) -> dict[str, Any]:
        params: dict[str, Any] = dict(statement.compile(dialect=postgresql.dialect()).params)
        self.statements.append((kind, params))
        return params

    async def scalar(self, statement: Any) -> Any:
        assert statement.is_insert
        self.events.append("claim")
        self._record("claim", statement)
        return 1 if self.claimed else None

    async def execute(self, statement: Any) -> Any:
        if statement.is_insert:
            self.events.append("record_failure")
            self._record("upsert", statement)
            if self.fail_on == "upsert":
                raise RuntimeError("job_runs is unreachable")
            return None
        if statement.is_select:
            self.events.append("recorded_run")
            self._record("select", statement)
            row = (self.previous, self.started_at) if self.row_exists else None
            return _ScriptedResult(row)
        self.events.append("finish")
        self._record("update", statement)
        return None

    @asynccontextmanager
    async def begin_nested(self) -> AsyncIterator[None]:
        self.events.append("begin_nested")
        self.savepoints += 1
        yield

    async def commit(self) -> None:
        self.events.append("commit")
        self.commits += 1

    async def rollback(self) -> None:
        self.events.append("rollback")
        self.rollbacks += 1


@dataclass
class _Calls:
    """The calls the tick made on the log store, and the answers it was given."""

    catalog: list[str]
    events: list[str]
    window: int | None = None
    dropped_now: datetime | None = None
    ensured: list[date] = field(default_factory=list)
    catalog_reads: int = 0
    named: list[date] = field(default_factory=list)


def _patch_logs(
    monkeypatch: pytest.MonkeyPatch,
    *,
    catalog: list[str],
    events: list[str],
    default_window: int = DEFAULT_WINDOW,
    drop_removes: tuple[str, ...] = (),
    ensure_error: BaseException | None = None,
    ensure_errors: dict[date, BaseException] | None = None,
    drop_error: BaseException | None = None,
    reported_names: dict[date, str] | None = None,
) -> _Calls:
    """Replace the log store's partition helpers and the settings with recording doubles.

    ``reported_names`` overrides the name the ``partition_name`` double answers with, so a
    test can prove the tick takes the database's answer rather than deriving one itself.
    """
    calls = _Calls(catalog=list(catalog), events=events)

    async def partition_names(session: Any) -> tuple[str, ...]:
        calls.catalog_reads += 1
        return tuple(calls.catalog)

    async def partition_name(session: Any, day: date) -> str:
        calls.named.append(day)
        if reported_names is not None and day in reported_names:
            return reported_names[day]
        return _name(day)

    async def ensure_partition(session: Any, day: date) -> None:
        events.append(f"ensure:{day.isoformat()}")
        calls.ensured.append(day)
        if ensure_errors is not None and day in ensure_errors:
            raise ensure_errors[day]
        if ensure_error is not None:
            raise ensure_error
        name = _name(day)
        if name not in calls.catalog:
            calls.catalog.append(name)

    async def drop_expired(
        session: Any, days: int | None = None, *, now: datetime | None = None
    ) -> int:
        events.append("drop")
        calls.window = days
        calls.dropped_now = now
        for name in drop_removes:
            if name in calls.catalog:
                calls.catalog.remove(name)
        if drop_error is not None:
            raise drop_error
        return len(drop_removes)

    monkeypatch.setattr(log_partitions.logs, "partition_names", partition_names)
    monkeypatch.setattr(log_partitions.logs, "partition_name", partition_name)
    monkeypatch.setattr(log_partitions.logs, "ensure_partition", ensure_partition)
    monkeypatch.setattr(log_partitions.logs, "drop_expired", drop_expired)
    monkeypatch.setattr(
        log_partitions,
        "get_settings",
        lambda: SimpleNamespace(log_retention_days=default_window),
    )
    return calls


def _only(session: _FakeSession, kind: str) -> dict[str, Any]:
    """Return the bound values of the one statement of ``kind`` the tick issued."""
    matches = [params for name, params in session.statements if name == kind]
    assert len(matches) == 1, f"expected one {kind} statement, found {len(matches)}"
    return matches[0]


def _errors(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    """Return the ERROR records the tick logged, so their fields can be asserted."""
    return [record for record in caplog.records if record.levelno == 40]


# --- The module surface ------------------------------------------------------------


def test_the_module_exposes_the_published_surface() -> None:
    """The job name, cadence, run-key helper, result type and tick are the published names."""
    assert JOB_NAME == "log_partitions"
    assert INTERVAL_SECONDS == 3600.0
    assert partition_run_key(TODAY) == "partition:2026-05-04"
    assert set(log_partitions.__all__) == {
        "INTERVAL_SECONDS",
        "JOB_NAME",
        "MaintenanceResult",
        "maintain",
        "partition_run_key",
        "run",
    }
    # The day-partition name comes from the database's log_partition_name(); the module
    # keeps no second derivation of the convention of its own.
    assert not hasattr(log_partitions, "partition_name")


def test_the_result_type_carries_the_four_fields_and_cannot_be_mutated() -> None:
    """``MaintenanceResult`` names what was created and dropped, whether it skipped, and when."""
    assert [field.name for field in fields(MaintenanceResult)] == [
        "created",
        "dropped",
        "skipped",
        "ran_at",
    ]
    outcome = MaintenanceResult(created=(TOMORROW_NAME,), dropped=(), skipped=False, ran_at=NOW)
    assert not hasattr(outcome, "__dict__")
    with pytest.raises(AttributeError):
        outcome.skipped = True  # type: ignore[misc]


# --- One tick ----------------------------------------------------------------------


async def test_a_first_tick_claims_the_day_ensures_both_partitions_and_drops_expired(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The claim comes first, tomorrow is ensured before today, and the row records both."""
    events: list[str] = []
    calls = _patch_logs(
        monkeypatch,
        catalog=[TODAY_NAME, OLD_NAME],
        events=events,
        drop_removes=(OLD_NAME,),
    )
    session = _FakeSession(events=events)

    outcome = await maintain(session, now=NOW)

    assert outcome == MaintenanceResult(
        created=(TOMORROW_NAME, TODAY_NAME),
        dropped=(OLD_NAME,),
        skipped=False,
        ran_at=NOW,
    )
    # The claim is inserted before any partition work, and tomorrow comes first.
    assert events[:4] == [
        "claim",
        "ensure:2026-05-05",
        "ensure:2026-05-04",
        "drop",
    ]
    assert calls.ensured == [TOMORROW, TODAY]
    # The retention window defaults to the configured setting and the clock is the tick's.
    assert calls.window == DEFAULT_WINDOW
    assert calls.dropped_now == NOW
    claim = _only(session, "claim")
    assert claim["job"] == "log_partitions"
    assert claim["run_key"] == "partition:2026-05-04"
    assert claim["started_at"] == NOW
    update = _only(session, "update")
    assert update["job_1"] == "log_partitions"
    assert update["run_key_1"] == "partition:2026-05-04"
    assert update["finished_at"] == NOW
    assert update["result"] == (
        "created=log_entries_20260505,log_entries_20260504;dropped=log_entries_20260419"
    )
    assert session.rollbacks == 0
    assert session.commits == 1


async def test_the_tick_compares_the_partition_names_the_database_reports(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Both day names come from ``logs.partition_name``, not from a Python format."""
    events: list[str] = []
    reported = {TODAY: "log_entries_sql_today", TOMORROW: "log_entries_sql_tomorrow"}
    calls = _patch_logs(
        monkeypatch,
        catalog=[reported[TODAY]],
        events=events,
        reported_names=reported,
    )
    session = _FakeSession(events=events)

    with caplog.at_level(40, logger="app.workers.log_partitions"):
        outcome = await maintain(session, now=NOW)

    assert set(calls.named) == {TODAY, TOMORROW}
    assert outcome.created == (reported[TOMORROW], reported[TODAY])
    assert _errors(caplog) == []


async def test_the_tick_complete_record_carries_the_created_and_dropped_fields(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The success line reports the names and the count as structured fields.

    The values arrive as ``extra`` members, and each name has to stay clear of the
    standard ``LogRecord`` attributes: building a record whose ``extra`` carries a
    reserved name — ``created`` is one — raises before the line can be emitted.
    """
    events: list[str] = []
    _patch_logs(
        monkeypatch,
        catalog=[TODAY_NAME, OLD_NAME],
        events=events,
        drop_removes=(OLD_NAME,),
    )
    session = _FakeSession(events=events)

    with caplog.at_level(logging.INFO, logger="app.workers.log_partitions"):
        await maintain(session, now=NOW)

    infos = [record for record in caplog.records if record.levelno == logging.INFO]
    assert len(infos) == 1
    record = infos[0]
    assert record.getMessage() == "Log partition maintenance tick complete"
    assert record.run_key == "partition:2026-05-04"
    assert record.created_partitions == [TOMORROW_NAME, TODAY_NAME]
    assert record.dropped == 1
    # The backend's formatter emits each field under its own key beside the standard
    # four, so a collector reads them without parsing the message.
    payload = json.loads(JsonLogFormatter().format(record))
    assert payload["logger"] == "app.workers.log_partitions"
    assert payload["level"] == "INFO"
    assert payload["message"] == "Log partition maintenance tick complete"
    assert payload["run_key"] == "partition:2026-05-04"
    assert payload["created_partitions"] == [TOMORROW_NAME, TODAY_NAME]
    assert payload["dropped"] == 1


async def test_a_tick_that_drops_nothing_writes_a_dash_in_place_of_the_dropped_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An empty list stays readable in the row instead of leaving a dangling key."""
    events: list[str] = []
    _patch_logs(monkeypatch, catalog=[TODAY_NAME, TOMORROW_NAME], events=events)
    session = _FakeSession(events=events)

    outcome = await maintain(session, now=NOW)

    assert outcome.dropped == ()
    assert outcome.created == (TOMORROW_NAME, TODAY_NAME)
    assert _only(session, "update")["result"] == (
        "created=log_entries_20260505,log_entries_20260504;dropped=-"
    )


async def test_a_missing_todays_partition_is_logged_at_error_and_ensured(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """With today's partition absent every log batch for the day is refused, so the tick says so."""
    events: list[str] = []
    _patch_logs(monkeypatch, catalog=[], events=events)
    session = _FakeSession(events=events)

    with caplog.at_level(40, logger="app.workers.log_partitions"):
        outcome = await maintain(session, now=NOW)

    assert outcome.created == (TOMORROW_NAME, TODAY_NAME)
    errors = _errors(caplog)
    assert len(errors) == 1
    assert errors[0].run_key == "partition:2026-05-04"
    assert errors[0].day == "2026-05-04"
    assert errors[0].partition == TODAY_NAME
    assert "refused" in errors[0].getMessage()


async def test_an_explicit_retention_window_reaches_the_drop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``retention_days`` overrides the configured window for the whole-day drop."""
    events: list[str] = []
    calls = _patch_logs(monkeypatch, catalog=[TODAY_NAME], events=events)
    session = _FakeSession(events=events)

    await maintain(session, now=NOW, retention_days=1)

    assert calls.window == 1


async def test_a_naive_clock_is_read_as_utc(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A clock without a zone names the UTC day, never the server's local day."""
    events: list[str] = []
    _patch_logs(monkeypatch, catalog=[TODAY_NAME, TOMORROW_NAME], events=events)
    session = _FakeSession(events=events)

    outcome = await maintain(session, now=datetime(2026, 5, 4, 23, 30))

    assert outcome.ran_at == datetime(2026, 5, 4, 23, 30, tzinfo=UTC)
    assert outcome.created == (TOMORROW_NAME, TODAY_NAME)
    assert _only(session, "claim")["run_key"] == "partition:2026-05-04"


@pytest.mark.parametrize(
    ("now", "expected_today", "expected_tomorrow"),
    [
        # Late on the 4th in UTC: the tick prepares the 5th under the 4th's key.
        (datetime(2026, 5, 4, 23, 30, tzinfo=UTC), date(2026, 5, 4), date(2026, 5, 5)),
        # Just after UTC midnight: the 6th is now the partition to prepare.
        (datetime(2026, 5, 5, 0, 30, tzinfo=UTC), date(2026, 5, 5), date(2026, 5, 6)),
        # An aware clock in another zone is converted to UTC before its day is taken.
        (
            datetime(2026, 5, 4, 23, 30, tzinfo=timezone(timedelta(hours=-5))),
            date(2026, 5, 5),
            date(2026, 5, 6),
        ),
    ],
)
async def test_the_run_key_and_both_days_follow_the_utc_day(
    monkeypatch: pytest.MonkeyPatch,
    now: datetime,
    expected_today: date,
    expected_tomorrow: date,
) -> None:
    """The key names the UTC day the tick acts on, so the tick after midnight is a new run."""
    events: list[str] = []
    calls = _patch_logs(monkeypatch, catalog=[], events=events)
    session = _FakeSession(events=events)

    outcome = await maintain(session, now=now)

    assert outcome.created == (_name(expected_tomorrow), _name(expected_today))
    assert calls.ensured == [expected_tomorrow, expected_today]
    assert _only(session, "claim")["run_key"] == partition_run_key(expected_today)
    assert _only(session, "update")["run_key_1"] == partition_run_key(expected_today)


# --- Idempotency -------------------------------------------------------------------


async def test_a_repeat_tick_in_the_same_day_is_skipped_without_creating_or_dropping(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A claimed day's run is never repeated: the second tick writes nothing at all."""
    events: list[str] = []
    calls = _patch_logs(
        monkeypatch, catalog=[TODAY_NAME, TOMORROW_NAME], events=events, drop_removes=(OLD_NAME,)
    )
    session = _FakeSession(
        claimed=False,
        previous=f"created={TOMORROW_NAME},{TODAY_NAME};dropped=-",
        events=events,
    )

    outcome = await maintain(session, now=NOW)

    assert outcome == MaintenanceResult(created=(), dropped=(), skipped=True, ran_at=NOW)
    assert calls.ensured == []
    assert calls.window is None
    assert [kind for kind, _ in session.statements] == ["claim", "select"]
    assert session.commits == 0
    assert session.rollbacks == 0


async def test_a_recorded_day_whose_partition_has_vanished_is_logged_and_repaired(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A partition missing beside the recorded row is repaired within the same UTC day."""
    events: list[str] = []
    calls = _patch_logs(monkeypatch, catalog=[TODAY_NAME], events=events)
    session = _FakeSession(
        claimed=False,
        previous=f"created={TOMORROW_NAME},{TODAY_NAME};dropped=-",
        events=events,
    )

    with caplog.at_level(20, logger="app.workers.log_partitions"):
        outcome = await maintain(session, now=NOW)

    assert outcome == MaintenanceResult(
        created=(TOMORROW_NAME,), dropped=(), skipped=True, ran_at=NOW
    )
    assert calls.ensured == [TOMORROW]
    assert calls.window is None
    errors = _errors(caplog)
    assert len(errors) == 1
    assert errors[0].run_key == "partition:2026-05-04"
    assert errors[0].day == "2026-05-04"
    assert errors[0].partitions == [TOMORROW_NAME]
    assert "refused" in errors[0].getMessage()
    infos = [record for record in caplog.records if record.levelno == 20]
    assert any(getattr(record, "partitions", None) == [TOMORROW_NAME] for record in infos)
    # The repair runs in a savepoint of its own and is committed so it is durable.
    assert "begin_nested" in events
    assert session.savepoints == 1
    assert session.commits == 1
    assert session.rollbacks == 0


async def test_a_failed_partition_repair_is_logged_redacted_and_raised(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A repair that fails is logged without its DSN password and raises for last_error."""
    events: list[str] = []
    error = RuntimeError(
        "could not connect postgresql://fleetview:not-a-real-db-password@db:5432/fleetview"
    )
    _patch_logs(monkeypatch, catalog=[TODAY_NAME], events=events, ensure_error=error)
    session = _FakeSession(
        claimed=False,
        previous=f"created={TOMORROW_NAME},{TODAY_NAME};dropped=-",
        events=events,
    )

    with (
        caplog.at_level(40, logger="app.workers.log_partitions"),
        pytest.raises(RuntimeError, match="could not repair missing log partition") as excinfo,
    ):
        await maintain(session, now=NOW)

    assert TOMORROW_NAME in str(excinfo.value)
    assert "2026-05-05" in str(excinfo.value)
    assert "not-a-real-db-password" not in str(excinfo.value)
    assert "***" in str(excinfo.value)
    errors = _errors(caplog)
    assert any(
        getattr(record, "partition", None) == TOMORROW_NAME
        and getattr(record, "day", None) == "2026-05-05"
        and getattr(record, "run_key", None) == "partition:2026-05-04"
        and "could not be repaired" in record.getMessage()
        for record in errors
    )
    assert any("***" in getattr(record, "error", "") for record in errors)
    assert all("not-a-real-db-password" not in getattr(record, "error", "") for record in errors)
    assert all("not-a-real-db-password" not in record.getMessage() for record in errors)
    # The day's row is left completed, so the next hourly tick retries the repair.
    assert [kind for kind, _ in session.statements] == ["claim", "select"]
    assert session.commits == 1


async def test_a_failed_repair_of_one_day_still_repairs_the_other_missing_day(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Today and tomorrow are both attempted in order; one failure does not stop the other."""
    events: list[str] = []
    calls = _patch_logs(
        monkeypatch,
        catalog=[],
        events=events,
        ensure_errors={TOMORROW: RuntimeError("ensure_log_partition refused the day")},
    )
    session = _FakeSession(
        claimed=False,
        previous=f"created={TOMORROW_NAME},{TODAY_NAME};dropped=-",
        events=events,
    )

    with (
        caplog.at_level(20, logger="app.workers.log_partitions"),
        pytest.raises(RuntimeError, match="ensure_log_partition refused the day") as excinfo,
    ):
        await maintain(session, now=NOW)

    assert calls.ensured == [TODAY, TOMORROW]
    assert TOMORROW_NAME in str(excinfo.value)
    assert TODAY_NAME not in str(excinfo.value)
    assert session.savepoints == 2
    assert session.commits == 1
    infos = [record for record in caplog.records if record.levelno == 20]
    assert any(getattr(record, "partitions", None) == [TODAY_NAME] for record in infos)
    assert any(getattr(record, "partition", None) == TOMORROW_NAME for record in _errors(caplog))


@pytest.mark.parametrize(
    "started_at",
    [
        # Claimed half an hour ago: a tick inside its cadence is still running.
        NOW - timedelta(minutes=30),
        # A start ahead of this tick's clock is inside the window too.
        NOW + timedelta(minutes=5),
    ],
)
async def test_an_in_flight_claim_is_skipped_without_reading_the_catalog(
    monkeypatch: pytest.MonkeyPatch, started_at: datetime, caplog: pytest.LogCaptureFixture
) -> None:
    """A result-NULL claim started inside the cadence is a running tick, so no work is done."""
    events: list[str] = []
    calls = _patch_logs(monkeypatch, catalog=[], events=events)
    session = _FakeSession(
        claimed=False,
        previous=None,
        row_exists=True,
        started_at=started_at,
        events=events,
    )

    with caplog.at_level(logging.INFO, logger="app.workers.log_partitions"):
        outcome = await maintain(session, now=NOW)

    infos = [record for record in caplog.records if record.levelno == logging.INFO]
    assert len(infos) == 1
    assert infos[0].getMessage() == "Log partition maintenance is still in flight; skipping"
    assert infos[0].run_key == "partition:2026-05-04"
    assert infos[0].claimed_at == started_at.isoformat()
    assert outcome == MaintenanceResult(created=(), dropped=(), skipped=True, ran_at=NOW)
    assert calls.ensured == []
    assert calls.window is None
    assert calls.catalog_reads == 0
    assert events == ["claim", "recorded_run"]
    assert [kind for kind, _ in session.statements] == ["claim", "select"]
    assert session.commits == 0
    assert session.rollbacks == 0


async def test_a_stale_result_null_claim_is_retried_and_completed(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A result-NULL claim older than the cadence is abandoned, so the tick runs again."""
    events: list[str] = []
    calls = _patch_logs(monkeypatch, catalog=[TODAY_NAME], events=events)
    abandoned_at = NOW - timedelta(hours=2)
    session = _FakeSession(
        claimed=False,
        previous=None,
        row_exists=True,
        started_at=abandoned_at,
        events=events,
    )

    with caplog.at_level(logging.INFO, logger="app.workers.log_partitions"):
        outcome = await maintain(session, now=NOW)

    infos = [record for record in caplog.records if record.levelno == logging.INFO]
    retries = [
        record
        for record in infos
        if record.getMessage() == "Log partition maintenance did not complete on an earlier "
        "tick; retrying"
    ]
    assert len(retries) == 1
    assert retries[0].run_key == "partition:2026-05-04"
    assert retries[0].reason == f"claim started {abandoned_at.isoformat()} never finished"
    assert outcome.skipped is False
    assert outcome.created == (TOMORROW_NAME, TODAY_NAME)
    assert calls.ensured == [TOMORROW, TODAY]
    assert [kind for kind, _ in session.statements] == ["claim", "select", "update"]
    assert _only(session, "update")["result"].startswith("created=")
    assert session.commits == 1


async def test_a_claim_row_that_vanished_before_the_lookup_is_retried(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A row that vanished between the claim and the lookup is retried, not skipped."""
    events: list[str] = []
    calls = _patch_logs(monkeypatch, catalog=[TODAY_NAME], events=events)
    session = _FakeSession(claimed=False, previous=None, row_exists=False, events=events)

    outcome = await maintain(session, now=NOW)

    assert outcome.skipped is False
    assert outcome.created == (TOMORROW_NAME, TODAY_NAME)
    assert calls.ensured == [TOMORROW, TODAY]
    assert session.commits == 1


async def test_a_day_whose_recorded_run_failed_is_retried_on_the_next_tick(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A failure marker is the one recorded outcome that invites the work again."""
    events: list[str] = []
    calls = _patch_logs(monkeypatch, catalog=[TODAY_NAME], events=events)
    marker = "failed step=create day=2026-05-05: RuntimeError: ensure_log_partition refused"
    session = _FakeSession(
        claimed=False,
        previous=marker,
        events=events,
    )

    with caplog.at_level(logging.INFO, logger="app.workers.log_partitions"):
        outcome = await maintain(session, now=NOW)

    infos = [record for record in caplog.records if record.levelno == logging.INFO]
    retries = [record for record in infos if getattr(record, "reason", None) == marker]
    assert len(retries) == 1
    assert retries[0].run_key == "partition:2026-05-04"
    assert outcome.skipped is False
    assert outcome.created == (TOMORROW_NAME, TODAY_NAME)
    assert calls.ensured == [TOMORROW, TODAY]
    # The retry completes the one row the unique key allows rather than inserting another.
    assert [kind for kind, _ in session.statements] == ["claim", "select", "update"]
    assert _only(session, "update")["result"].startswith("created=")
    assert session.commits == 1


# --- Failure handling --------------------------------------------------------------


async def test_a_failure_at_the_create_step_records_a_redacted_marker_and_raises(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The raised error carries the context, the DSN stays redacted, and the tick logs nothing."""
    events: list[str] = []
    error = RuntimeError(
        "could not connect postgresql://fleetview:not-a-real-db-password@db:5432/fleetview"
    )
    _patch_logs(monkeypatch, catalog=[TODAY_NAME], events=events, ensure_error=error)
    session = _FakeSession(events=events)

    with (
        caplog.at_level(40, logger="app.workers.log_partitions"),
        pytest.raises(RuntimeError, match="could not connect") as excinfo,
    ):
        await maintain(session, now=NOW)

    # The scheduler logs the failed tick once under the job's name; the worker stays silent.
    assert _errors(caplog) == []
    message = str(excinfo.value)
    assert "partition:2026-05-04" in message
    assert "step create" in message
    assert "2026-05-05" in message
    assert "not-a-real-db-password" not in message
    assert "***" in message
    marker = _only(session, "upsert")["result"]
    assert marker.startswith("failed step=create day=2026-05-05: RuntimeError: ")
    assert "not-a-real-db-password" not in marker
    assert "***" in marker
    # The work is rolled back first, and only the marker is committed.
    assert session.rollbacks == 1
    assert session.commits == 1
    assert [kind for kind, _ in session.statements] == ["claim", "upsert"]


async def test_a_failure_at_the_drop_step_names_the_drop_step_and_the_tick_day(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The marker distinguishes the step that failed, so an operator knows what is missing."""
    events: list[str] = []
    _patch_logs(
        monkeypatch,
        catalog=[TODAY_NAME],
        events=events,
        drop_error=RuntimeError("lock timeout on log_entries_20260419"),
    )
    session = _FakeSession(events=events)

    with pytest.raises(RuntimeError, match="lock timeout") as excinfo:
        await maintain(session, now=NOW)

    assert "step drop" in str(excinfo.value)
    assert "2026-05-04" in str(excinfo.value)
    marker = _only(session, "upsert")["result"]
    assert marker.startswith("failed step=drop day=2026-05-04: RuntimeError: lock timeout")
    assert session.rollbacks == 1


async def test_a_long_failure_message_is_cut_to_the_row_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A driver message cannot grow the ``job_runs`` row without bound."""
    events: list[str] = []
    _patch_logs(
        monkeypatch,
        catalog=[TODAY_NAME],
        events=events,
        ensure_error=RuntimeError("x" * 4000),
    )
    session = _FakeSession(events=events)

    with pytest.raises(RuntimeError):
        await maintain(session, now=NOW)

    marker = _only(session, "upsert")["result"]
    assert len(marker) == 512
    assert marker.endswith("…")


async def test_a_failure_to_record_the_marker_does_not_mask_the_original_error(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A second failure while recording the marker is logged, and the original error wins."""
    events: list[str] = []
    _patch_logs(
        monkeypatch,
        catalog=[TODAY_NAME],
        events=events,
        ensure_error=RuntimeError("ensure_log_partition refused the day"),
    )
    session = _FakeSession(events=events, fail_on="upsert")

    with (
        caplog.at_level(40, logger="app.workers.log_partitions"),
        pytest.raises(RuntimeError, match="refused the day") as excinfo,
    ):
        await maintain(session, now=NOW)

    errors = _errors(caplog)
    assert len(errors) == 1
    assert "could not record its failure" in errors[0].getMessage()
    assert errors[0].run_key == "partition:2026-05-04"
    assert "job_runs is unreachable" in errors[0].error
    message = str(excinfo.value)
    assert "step create" in message
    assert "2026-05-05" in message


# --- run(): the scheduler's zero-argument tick -------------------------------------


def _scope_recorder(session: _FakeSession, entered: list[int]) -> Any:
    """Return a ``session_scope`` stand-in that yields ``session`` and counts entries."""

    @asynccontextmanager
    async def _scope() -> AsyncIterator[_FakeSession]:
        entered.append(1)
        yield session

    return _scope


async def test_run_opens_one_session_scope_and_returns_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The tick opens exactly one scope of its own and hands the scheduler no value."""
    events: list[str] = []
    _patch_logs(monkeypatch, catalog=[TODAY_NAME], events=events)
    session = _FakeSession(events=events)
    entered: list[int] = []
    monkeypatch.setattr(log_partitions, "session_scope", _scope_recorder(session, entered))

    outcome = await run(now=NOW)

    assert outcome is None
    assert entered == [1]
    assert _only(session, "claim")["run_key"] == "partition:2026-05-04"
    assert _only(session, "update")["result"].startswith("created=")


async def test_run_propagates_a_failed_tick(monkeypatch: pytest.MonkeyPatch) -> None:
    """``run`` catches nothing: the scheduler owns ``last_error`` and the next hour retries."""
    events: list[str] = []
    _patch_logs(
        monkeypatch,
        catalog=[TODAY_NAME],
        events=events,
        ensure_error=RuntimeError("ensure_log_partition refused the day"),
    )
    session = _FakeSession(events=events)
    entered: list[int] = []
    monkeypatch.setattr(log_partitions, "session_scope", _scope_recorder(session, entered))

    with pytest.raises(RuntimeError, match="refused the day"):
        await run(now=NOW)

    assert entered == [1]
    assert _only(session, "upsert")["result"].startswith("failed step=create")
