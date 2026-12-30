"""Unit tests for ``app.workers.liveness``: the 15-second host liveness sweep.

The sweep is the loop plan 0.7.4 runs every 15 s to turn the age of each host's last
accepted report into ``degraded`` (past 1.5 intervals) or ``down`` (at three
intervals — 90 s at the default) per plan 0.4.6. The cases below pin its contract
with a recording fake session, an injected clock and the real realtime hub, so none
of them touches PostgreSQL, a network or a sleep:

* the public interface: ``INTERVAL_SECONDS == 15.0``, ``run`` callable with no
  arguments, ``sweep`` taking the session, and a frozen ``SweepReport``;
* the threshold boundaries: just under and exactly 1.5 intervals stay ``up``, just
  past 1.5 degrade, just under three intervals stay ``degraded`` and exactly three
  mark down — for a 30 s host and a 60 s host, with the per-host interval used and a
  missing positive interval falling back to 30 s;
* the candidate filter: only ``up``/``degraded`` hosts with a non-NULL
  ``last_report_at`` are selected, in ``Host.id`` order, and the query selects no
  ``host_labels`` collection;
* the down path is delegated to ``app.services.uptime.mark_down`` with reason
  ``silence`` at the backdated threshold instant and, inside the same savepoint, to
  ``app.services.alerting.host_down`` with the synthetic alert's ``opened_at`` at that
  same threshold instant; the degraded path opens no alert;
* each transition re-reads and locks the host row inside its savepoint and is skipped
  when a report or another transition landed since the candidate SELECT;
* the degraded path writes ``hosts.status``, flushes once and publishes the exact
  ``host.status`` envelope on topic ``fleet`` (and marks the host known to the hub);
* a repeat tick at the same instant and a tick whose hosts are all fresh are no-ops
  with no flush and no publish, and each transition logs one INFO line;
* ``run`` opens exactly one session through ``session_scope``, passes the injected
  clock through normalised to UTC, and lets a failing sweep propagate;
* a tick whose per-host transition failed carries the host id in
  ``SweepReport.failed``, logs one WARNING with ``host_id``, ``status``,
  ``error_type`` and the redacted ``error`` and one summary WARNING, and ``run``
  raises ``LivenessError`` only after the session has committed;
* the reconcile flag is set only once a tick that reconciled has committed, so a
  transient first-tick failure is retried on the next tick.
"""

from __future__ import annotations

import dataclasses
import inspect
import logging
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace, TracebackType
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from app.db.models import HostStatus
from app.schemas.common import AppError
from app.services import alerting, realtime, uptime
from app.workers import liveness
from app.workers.liveness import (
    DEGRADED_AFTER_INTERVALS,
    DOWN_AFTER_INTERVALS,
    INTERVAL_SECONDS,
    SweepReport,
)

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_A = "01ARZ3NDEKTSV4RRFFQ69G5FA1"
HOST_B = "01ARZ3NDEKTSV4RRFFQ69G5FA2"
HOST_C = "01ARZ3NDEKTSV4RRFFQ69G5FA3"
HOST_D = "01ARZ3NDEKTSV4RRFFQ69G5FA4"
PARIS = timezone(timedelta(hours=2))


@pytest.fixture(autouse=True)
def _fresh_hub() -> Iterator[None]:
    """The hub is module state: replace it around every test so nothing leaks."""
    realtime.reset_hub()
    yield
    realtime.reset_hub()


@pytest.fixture(autouse=True)
def _unreconciled(monkeypatch: pytest.MonkeyPatch) -> None:
    """The first-tick reconcile flag is module state too: every test starts unreconciled."""
    monkeypatch.setattr(liveness, "_reconciled", False)


# ------------------------------------------------------------------------------- fakes


@dataclass
class _HostRow:
    """One ``hosts`` row as the sweep sees it: the columns it reads, and the status it writes."""

    id: str
    status: str
    last_report_at: datetime | None
    report_interval_seconds: int = 30


class _Scalars:
    """The ``.scalars().all()`` tail of a SQLAlchemy ``Result``."""

    def __init__(self, hosts: list[_HostRow]) -> None:
        self._hosts = hosts

    def all(self) -> list[_HostRow]:
        return list(self._hosts)


class _Result:
    """A SQLAlchemy ``Result`` carrying the candidate hosts the fake session answered with."""

    def __init__(self, hosts: list[_HostRow]) -> None:
        self._hosts = hosts

    def scalars(self) -> _Scalars:
        return _Scalars(self._hosts)


class _LockedResult:
    """The ``.one_or_none()`` tail of the per-host locked re-read.

    The re-read selects the two columns the sweep judges and holds the row with
    ``FOR UPDATE``, so a test can answer it with the values a concurrent report or
    transition left behind — or with ``None`` for a row that vanished.
    """

    def __init__(self, row: Any) -> None:
        self._row = row

    def one_or_none(self) -> Any:
        return self._row


class _Savepoint:
    """The context manager ``AsyncSession.begin_nested()`` returns, and what it counts.

    A savepoint is recorded on entry so a test can assert that the two paths that write
    are the only ones that take one — a tick that changes nothing must add no round trip.
    On an exception it restores the statuses the fake's hosts held when it opened, which
    is what SQLAlchemy's nested rollback does to the objects modified inside a savepoint.
    """

    def __init__(self, session: _FakeSession) -> None:
        self._session = session
        self._statuses: dict[str, str] = {}

    async def __aenter__(self) -> None:
        self._session.savepoints += 1
        self._statuses = {host.id: host.status for host in self._session.hosts}
        return None

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool:
        if exc_type is not None:
            for host in self._session.hosts:
                host.status = self._statuses.get(host.id, host.status)
        return False


class _FakeSession:
    """A transaction-free stand-in for ``AsyncSession``.

    It answers the sweep's two statements from the hosts it holds: the candidate SELECT
    applies the same status and NULL filter PostgreSQL applies and the same
    ``last_report_at, id`` ordering the statement asks for, and the per-host locked
    re-read (recognised by its ``FOR UPDATE`` clause) answers the host's current column
    values unless ``reread`` holds what a concurrent report or transition left behind.
    Every statement, savepoint and flush is recorded so a test can assert what the tick
    wrote and what it left alone.
    """

    def __init__(self, *hosts: _HostRow) -> None:
        self.hosts = list(hosts)
        self.executed: list[Any] = []
        self.flushes = 0
        self.savepoints = 0
        # Host id -> the row-like answer (or ``None``) the locked re-read returns.
        self.reread: dict[str, Any] = {}

    async def execute(self, statement: Any) -> Any:
        self.executed.append(statement)
        sql = _compiled_sql(statement)
        if "FOR UPDATE" in sql:
            host_id = next((host.id for host in self.hosts if host.id in sql), None)
            assert host_id is not None, f"the locked re-read names no host the session holds: {sql}"
            if host_id in self.reread:
                return _LockedResult(self.reread[host_id])
            host = next(host for host in self.hosts if host.id == host_id)
            return _LockedResult(
                SimpleNamespace(last_report_at=host.last_report_at, status=host.status)
            )
        candidates = sorted(
            (
                host
                for host in self.hosts
                if host.status in (HostStatus.up.value, HostStatus.degraded.value)
                and host.last_report_at is not None
            ),
            key=lambda host: (host.last_report_at, host.id),
        )
        return _Result(candidates)

    def begin_nested(self) -> _Savepoint:
        return _Savepoint(self)

    async def flush(self) -> None:
        self.flushes += 1


@dataclass
class _MarkDownCall:
    """One recorded call the sweep made into ``app.services.uptime.mark_down``."""

    session: _FakeSession
    host: _HostRow
    reason: str
    at: datetime | None
    now: datetime | None


@pytest.fixture
def mark_down_calls(monkeypatch: pytest.MonkeyPatch) -> list[_MarkDownCall]:
    """Replace ``uptime.mark_down`` with a recorder that marks the host down.

    The interval bookkeeping belongs to ``app.services.uptime`` and is exercised
    against PostgreSQL in the integration suite; here the recorder captures the
    arguments the sweep hands it and reproduces the one effect the sweep's own report
    depends on — the host leaving the candidate set as ``down``.
    """
    calls: list[_MarkDownCall] = []

    async def _mark_down(
        session: _FakeSession,
        host: _HostRow,
        reason: str,
        at: datetime | None = None,
        *,
        now: datetime | None = None,
    ) -> None:
        calls.append(_MarkDownCall(session, host, reason, at, now))
        host.status = HostStatus.down.value
        return None

    monkeypatch.setattr(uptime, "mark_down", _mark_down)
    return calls


@dataclass
class _HostDownCall:
    """One recorded call the sweep made into ``app.services.alerting.host_down``."""

    session: _FakeSession
    host: _HostRow
    opened_at: datetime
    now: datetime | None


@pytest.fixture(autouse=True)
def host_down_calls(monkeypatch: pytest.MonkeyPatch) -> list[_HostDownCall]:
    """Replace ``alerting.host_down`` with a recorder.

    The alert rows the call writes belong to ``app.services.alerting`` and are exercised
    against PostgreSQL in the integration suite; here the recorder captures the arguments
    the sweep hands it. Autouse so no test in this module reaches the real helper — it
    would run SQL against the fake session.
    """
    calls: list[_HostDownCall] = []

    async def _host_down(
        session: _FakeSession,
        host: _HostRow,
        *,
        opened_at: datetime,
        now: datetime | None = None,
    ) -> None:
        calls.append(_HostDownCall(session, host, opened_at, now))
        return None

    monkeypatch.setattr(alerting, "host_down", _host_down)
    return calls


class _RecordingSocket:
    """The two methods realtime's ``WebSocketLike`` protocol needs, and nothing else."""

    def __init__(self) -> None:
        self.sent: list[str] = []

    async def send_text(self, data: str) -> None:
        self.sent.append(data)

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        return None


async def _fleet_subscriber() -> realtime.Subscriber:
    """Register one connection on the ``fleet`` topic of the fresh hub."""
    hub = realtime.hub
    subscriber = hub.register(_RecordingSocket(), 1, "operator", now=NOW)
    assert await hub.subscribe(subscriber, [realtime.TOPIC_FLEET]) == [realtime.TOPIC_FLEET]
    return subscriber


def _compiled_sql(statement: Any) -> str:
    """Return ``statement`` compiled for PostgreSQL with its literals inlined."""
    return str(
        statement.compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True})
    )


# -------------------------------------------------------------------- public interface


def test_interval_seconds_is_fifteen_seconds_and_the_interface_is_exported() -> None:
    assert INTERVAL_SECONDS == 15.0
    assert isinstance(INTERVAL_SECONDS, float)
    assert DEGRADED_AFTER_INTERVALS == 1.5
    assert DOWN_AFTER_INTERVALS == 3.0
    assert {"INTERVAL_SECONDS", "SweepReport", "run", "sweep"} <= set(liveness.__all__)


def test_run_and_sweep_have_the_signature_the_scheduler_and_tests_use() -> None:
    assert inspect.iscoroutinefunction(liveness.run)
    assert inspect.iscoroutinefunction(liveness.sweep)

    run_params = inspect.signature(liveness.run).parameters
    assert list(run_params) == ["now"]
    assert run_params["now"].kind is inspect.Parameter.KEYWORD_ONLY
    assert run_params["now"].default is None
    # A zero-argument awaitable is what the scheduler's Job.tick calls.
    inspect.signature(liveness.run).bind()

    sweep_params = inspect.signature(liveness.sweep).parameters
    assert list(sweep_params) == ["session", "now"]
    assert sweep_params["session"].kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
    assert sweep_params["now"].kind is inspect.Parameter.KEYWORD_ONLY
    assert sweep_params["now"].default is None


def test_sweep_report_is_a_frozen_dataclass_of_the_changed_host_ids() -> None:
    assert dataclasses.is_dataclass(SweepReport)
    assert [field.name for field in dataclasses.fields(SweepReport)] == [
        "degraded",
        "down",
        "failed",
    ]
    empty = SweepReport()
    assert empty.degraded == ()
    assert empty.down == ()
    assert empty.failed == ()
    with pytest.raises(dataclasses.FrozenInstanceError):
        empty.degraded = (HOST_A,)


# ------------------------------------------------------------------ threshold boundaries


@pytest.mark.parametrize(
    ("interval", "age", "expected_status", "expected_degraded", "expected_down"),
    [
        # 30 s host: 45 s is 1.5 intervals (not "older than"), 90 s is three intervals.
        (30, timedelta(seconds=44, microseconds=999999), "up", False, False),
        (30, timedelta(seconds=45), "up", False, False),
        (30, timedelta(seconds=45, microseconds=1), "degraded", True, False),
        (30, timedelta(seconds=89, microseconds=999999), "degraded", True, False),
        (30, timedelta(seconds=90), "down", False, True),
        # 60 s host: judged on its own interval — 90 s / 180 s, not 45 s / 90 s.
        (60, timedelta(seconds=90), "up", False, False),
        (60, timedelta(seconds=91), "degraded", True, False),
        (60, timedelta(seconds=179, microseconds=999999), "degraded", True, False),
        (60, timedelta(seconds=180), "down", False, True),
    ],
)
async def test_threshold_classification_at_the_boundaries(
    mark_down_calls: list[_MarkDownCall],
    host_down_calls: list[_HostDownCall],
    interval: int,
    age: timedelta,
    expected_status: str,
    expected_degraded: bool,
    expected_down: bool,
) -> None:
    host = _HostRow(
        id=HOST_A,
        status=HostStatus.up.value,
        last_report_at=NOW - age,
        report_interval_seconds=interval,
    )
    session = _FakeSession(host)

    report = await liveness.sweep(session, now=NOW)

    assert report == SweepReport(
        degraded=(HOST_A,) if expected_degraded else (),
        down=(HOST_A,) if expected_down else (),
    )
    if expected_down:
        assert host.status == HostStatus.down.value
        assert len(mark_down_calls) == 1
        call = mark_down_calls[0]
        assert call.session is session
        assert call.host is host
        assert call.reason == "silence"
        assert call.at == NOW - age + timedelta(seconds=DOWN_AFTER_INTERVALS * interval)
        assert call.now == NOW
        assert session.flushes == 0
        # The synthetic host_down alert opens in the same savepoint at the same
        # backdated threshold instant, so its incident starts with the down interval.
        assert len(host_down_calls) == 1
        alert = host_down_calls[0]
        assert alert.session is session
        assert alert.host is host
        assert alert.opened_at == call.at
        assert alert.now == NOW
        # The candidate SELECT plus the per-host locked re-read.
        assert len(session.executed) == 2
        return
    assert mark_down_calls == []
    assert host_down_calls == []
    assert host.status == expected_status
    assert session.flushes == (1 if expected_degraded else 0)
    # A degraded transition re-reads and locks the host row; a tick that changed
    # nothing issues the candidate SELECT alone.
    assert len(session.executed) == (2 if expected_degraded else 1)


async def test_a_host_without_a_positive_interval_falls_back_to_the_30_second_default(
    mark_down_calls: list[_MarkDownCall],
    host_down_calls: list[_HostDownCall],
) -> None:
    host = _HostRow(
        id=HOST_A,
        status=HostStatus.up.value,
        last_report_at=NOW - timedelta(seconds=90),
        report_interval_seconds=0,
    )
    session = _FakeSession(host)

    report = await liveness.sweep(session, now=NOW)

    assert report == SweepReport(down=(HOST_A,))
    assert len(mark_down_calls) == 1
    # 30 s default * 3 = 90 s after the last report, which is NOW itself.
    assert mark_down_calls[0].at == NOW
    assert [call.opened_at for call in host_down_calls] == [NOW]


# --------------------------------------------------------------------- candidate filter


async def test_the_candidate_query_selects_reporting_up_or_degraded_hosts_stalest_first() -> None:
    session = _FakeSession()

    await liveness.sweep(session, now=NOW)

    assert len(session.executed) == 1
    statement = session.executed[0]
    assert isinstance(statement, sa.Select)
    sql = _compiled_sql(statement)
    assert "FROM hosts" in sql
    assert "hosts.status IN ('up', 'degraded')" in sql
    assert "hosts.last_report_at IS NOT NULL" in sql
    # The plan's ix_hosts_last_report_at index serves this ordering, and stalest-first is
    # what keeps the candidate bound from starving a host with a high id.
    assert "ORDER BY hosts.last_report_at ASC, hosts.id ASC" in sql
    assert sql.rstrip().endswith("LIMIT 2000")
    # Host.labels is selectin-loaded on the model; the sweep reads no relationship.
    assert "host_labels" not in sql


async def test_pending_auth_failed_disabled_and_down_hosts_are_never_candidates(
    mark_down_calls: list[_MarkDownCall],
    host_down_calls: list[_HostDownCall],
) -> None:
    subscriber = await _fleet_subscriber()
    hosts = [
        _HostRow(id=HOST_A, status=HostStatus.pending.value, last_report_at=None),
        _HostRow(id=HOST_B, status=HostStatus.auth_failed.value, last_report_at=NOW),
        _HostRow(id=HOST_C, status=HostStatus.disabled.value, last_report_at=NOW),
        _HostRow(id=HOST_D, status=HostStatus.down.value, last_report_at=NOW),
    ]
    session = _FakeSession(*hosts)

    report = await liveness.sweep(session, now=NOW)

    assert report == SweepReport()
    assert [host.status for host in hosts] == [
        HostStatus.pending.value,
        HostStatus.auth_failed.value,
        HostStatus.disabled.value,
        HostStatus.down.value,
    ]
    assert session.flushes == 0
    assert mark_down_calls == []
    assert host_down_calls == []
    assert subscriber.drain() == []


# ------------------------------------------------------------------------- tick effects


async def test_a_repeat_tick_at_the_same_instant_changes_nothing(
    mark_down_calls: list[_MarkDownCall],
    host_down_calls: list[_HostDownCall],
) -> None:
    subscriber = await _fleet_subscriber()
    degraded_host = _HostRow(
        id=HOST_A, status=HostStatus.up.value, last_report_at=NOW - timedelta(seconds=50)
    )
    down_host = _HostRow(
        id=HOST_B, status=HostStatus.up.value, last_report_at=NOW - timedelta(seconds=100)
    )
    session = _FakeSession(down_host, degraded_host)

    first = await liveness.sweep(session, now=NOW)
    second = await liveness.sweep(session, now=NOW)

    assert first == SweepReport(degraded=(HOST_A,), down=(HOST_B,))
    assert second == SweepReport()
    assert degraded_host.status == HostStatus.degraded.value
    assert down_host.status == HostStatus.down.value
    assert session.flushes == 1
    assert len(mark_down_calls) == 1
    assert [call.host for call in host_down_calls] == [down_host]
    assert [envelope.data["host_id"] for envelope in subscriber.drain()] == [HOST_A]


async def test_a_tick_where_nothing_is_silent_writes_nothing(
    mark_down_calls: list[_MarkDownCall],
    host_down_calls: list[_HostDownCall],
    caplog: pytest.LogCaptureFixture,
) -> None:
    subscriber = await _fleet_subscriber()
    fresh = _HostRow(
        id=HOST_A, status=HostStatus.up.value, last_report_at=NOW - timedelta(seconds=5)
    )
    already_degraded = _HostRow(
        id=HOST_B, status=HostStatus.degraded.value, last_report_at=NOW - timedelta(seconds=50)
    )
    session = _FakeSession(fresh, already_degraded)

    caplog.set_level(logging.DEBUG, logger="app.workers.liveness")
    report = await liveness.sweep(session, now=NOW)

    assert report == SweepReport()
    assert session.flushes == 0
    assert mark_down_calls == []
    assert host_down_calls == []
    assert fresh.status == HostStatus.up.value
    assert already_degraded.status == HostStatus.degraded.value
    assert subscriber.drain() == []
    records = [record for record in caplog.records if record.name == "app.workers.liveness"]
    assert [record.levelno for record in records] == [logging.DEBUG]
    assert "no state change" in records[0].getMessage()
    assert records[0].reporting_hosts == 2


async def test_each_transition_logs_one_info_line_naming_the_host_state_age_and_interval(
    mark_down_calls: list[_MarkDownCall],
    caplog: pytest.LogCaptureFixture,
) -> None:
    degraded_host = _HostRow(
        id=HOST_A,
        status=HostStatus.up.value,
        last_report_at=NOW - timedelta(seconds=50),
        report_interval_seconds=30,
    )
    down_host = _HostRow(
        id=HOST_B,
        status=HostStatus.up.value,
        last_report_at=NOW - timedelta(seconds=200),
        report_interval_seconds=60,
    )
    session = _FakeSession(down_host, degraded_host)

    caplog.set_level(logging.INFO, logger="app.workers.liveness")
    await liveness.sweep(session, now=NOW)

    records = [record for record in caplog.records if record.name == "app.workers.liveness"]
    assert [record.levelno for record in records] == [logging.INFO, logging.INFO]
    assert [record.getMessage() for record in records] == [
        "liveness transition: host marked down after silence",
        "liveness transition: host marked degraded after silence",
    ]
    assert [
        (record.host_id, record.status, record.age_seconds, record.interval_seconds)
        for record in records
    ] == [
        (HOST_B, "down", 200.0, 60.0),
        (HOST_A, "degraded", 50.0, 30.0),
    ]


# ----------------------------------------------------------------- degraded announcement


async def test_a_degraded_transition_publishes_the_exact_host_status_envelope(
    mark_down_calls: list[_MarkDownCall],
) -> None:
    subscriber = await _fleet_subscriber()
    last_report = NOW - timedelta(seconds=50)
    host = _HostRow(id=HOST_A, status=HostStatus.up.value, last_report_at=last_report)
    session = _FakeSession(host)

    await liveness.sweep(session, now=NOW)

    envelopes = subscriber.drain()
    assert len(envelopes) == 1
    envelope = envelopes[0]
    assert envelope.v == 1
    assert envelope.topic == "fleet"
    assert envelope.type == "host.status"
    assert envelope.data == {
        "host_id": HOST_A,
        "status": "degraded",
        "since": (last_report + timedelta(seconds=45)).isoformat(),
    }
    # mark_host_known ran first, so the host topic is subscribable straight away.
    late = realtime.hub.register(_RecordingSocket(), 2, "viewer", now=NOW)
    assert await realtime.hub.subscribe(late, [f"host:{HOST_A}"]) == [f"host:{HOST_A}"]


async def test_a_tick_with_no_change_does_not_announce_the_host_to_the_hub() -> None:
    host = _HostRow(
        id=HOST_A, status=HostStatus.up.value, last_report_at=NOW - timedelta(seconds=5)
    )
    session = _FakeSession(host)

    await liveness.sweep(session, now=NOW)

    late = realtime.hub.register(_RecordingSocket(), 2, "viewer", now=NOW)
    with pytest.raises(AppError):
        await realtime.hub.subscribe(late, [f"host:{HOST_A}"])


async def test_a_naive_last_report_is_read_as_utc_and_a_shifted_clock_is_normalised() -> None:
    subscriber = await _fleet_subscriber()
    last_report = NOW - timedelta(seconds=50)
    host = _HostRow(
        id=HOST_A,
        status=HostStatus.up.value,
        last_report_at=last_report.replace(tzinfo=None),
    )
    session = _FakeSession(host)

    report = await liveness.sweep(session, now=NOW.astimezone(PARIS))

    assert report == SweepReport(degraded=(HOST_A,))
    envelopes = subscriber.drain()
    assert len(envelopes) == 1
    assert envelopes[0].data["since"] == (last_report + timedelta(seconds=45)).isoformat()
    assert envelopes[0].data["since"].endswith("+00:00")


# ----------------------------------------------------- delegation and table boundaries


async def test_the_sweep_delegates_down_to_uptime_and_the_synthetic_alert_to_alerting(
    mark_down_calls: list[_MarkDownCall],
    host_down_calls: list[_HostDownCall],
) -> None:
    degraded_host = _HostRow(
        id=HOST_A, status=HostStatus.up.value, last_report_at=NOW - timedelta(seconds=50)
    )
    down_host = _HostRow(
        id=HOST_B, status=HostStatus.up.value, last_report_at=NOW - timedelta(seconds=100)
    )
    session = _FakeSession(degraded_host, down_host)

    await liveness.sweep(session, now=NOW)

    # The sweep's own SQL is the candidate SELECT on `hosts` plus one locked re-read per
    # transitioned host; the interval work is delegated to app.services.uptime and the
    # synthetic host_down alert to app.services.alerting, both on the caller's session.
    assert len(session.executed) == 3
    candidate_sql = _compiled_sql(session.executed[0])
    assert "ORDER BY hosts.last_report_at ASC" in candidate_sql
    for statement in session.executed[1:]:
        sql = _compiled_sql(statement)
        assert "FOR UPDATE" in sql
        assert "hosts.last_report_at, hosts.status" in sql
    for forbidden in (
        "host_status_events",
        "alert_instances",
        "alert_rule_state",
        "alert_events",
        "notification_state",
        "notification_deliveries",
    ):
        assert forbidden not in candidate_sql
    assert not hasattr(liveness, "HostStatusEvent")
    assert liveness.alerting is alerting
    assert len(mark_down_calls) == 1
    assert mark_down_calls[0].host is down_host
    # Only the down host opens an alert: a degraded host opens neither an interval nor
    # one (plan 0.4.6), and the alert's incident starts at the backdated threshold.
    assert len(host_down_calls) == 1
    assert host_down_calls[0].host is down_host
    assert host_down_calls[0].opened_at == NOW - timedelta(seconds=100) + timedelta(seconds=90)


# ------------------------------------------------------------ the mark-down race window


async def test_a_report_landing_after_the_candidate_read_makes_the_tick_a_no_op(
    mark_down_calls: list[_MarkDownCall],
    host_down_calls: list[_HostDownCall],
    caplog: pytest.LogCaptureFixture,
) -> None:
    subscriber = await _fleet_subscriber()
    host = _HostRow(
        id=HOST_A, status=HostStatus.up.value, last_report_at=NOW - timedelta(seconds=100)
    )
    session = _FakeSession(host)
    # The report that landed between the candidate SELECT and the savepoint: it called
    # uptime.mark_up, which wrote nothing while the open interval was already ``up``,
    # and refreshed last_report_at.
    session.reread[HOST_A] = SimpleNamespace(
        last_report_at=NOW - timedelta(seconds=2), status=HostStatus.up.value
    )

    caplog.set_level(logging.INFO, logger="app.workers.liveness")
    report = await liveness.sweep(session, now=NOW)

    assert report == SweepReport()
    assert mark_down_calls == []
    assert host_down_calls == []
    assert host.status == HostStatus.up.value
    assert session.flushes == 0
    assert session.savepoints == 1
    assert subscriber.drain() == []
    records = [record for record in caplog.records if record.name == "app.workers.liveness"]
    assert len(records) == 1
    assert "since the candidate read" in records[0].getMessage()
    assert records[0].host_id == HOST_A


@pytest.mark.parametrize(
    ("age", "status"),
    [
        # Down branch: another path or the administrator already moved the host off
        # ``up``/``degraded``, so the sweep's transition would fight that decision.
        (timedelta(seconds=100), HostStatus.down.value),
        (timedelta(seconds=100), HostStatus.auth_failed.value),
        (timedelta(seconds=100), HostStatus.disabled.value),
        # Degraded branch: only a host still ``up`` may be marked degraded.
        (timedelta(seconds=50), HostStatus.down.value),
        (timedelta(seconds=50), HostStatus.auth_failed.value),
        (timedelta(seconds=50), HostStatus.degraded.value),
    ],
)
async def test_a_host_whose_status_changed_since_the_candidate_read_is_skipped(
    mark_down_calls: list[_MarkDownCall],
    host_down_calls: list[_HostDownCall],
    age: timedelta,
    status: str,
) -> None:
    subscriber = await _fleet_subscriber()
    reported_at = NOW - age
    host = _HostRow(id=HOST_A, status=HostStatus.up.value, last_report_at=reported_at)
    session = _FakeSession(host)
    session.reread[HOST_A] = SimpleNamespace(last_report_at=reported_at, status=status)

    report = await liveness.sweep(session, now=NOW)

    assert report == SweepReport()
    assert mark_down_calls == []
    assert host_down_calls == []
    assert host.status == HostStatus.up.value
    assert subscriber.drain() == []


@pytest.mark.parametrize("age", [timedelta(seconds=100), timedelta(seconds=50)])
async def test_a_host_row_removed_since_the_candidate_read_is_skipped(
    mark_down_calls: list[_MarkDownCall],
    host_down_calls: list[_HostDownCall],
    age: timedelta,
) -> None:
    host = _HostRow(id=HOST_A, status=HostStatus.up.value, last_report_at=NOW - age)
    session = _FakeSession(host)
    session.reread[HOST_A] = None

    report = await liveness.sweep(session, now=NOW)

    assert report == SweepReport()
    assert mark_down_calls == []
    assert host_down_calls == []
    assert host.status == HostStatus.up.value


# ---------------------------------------------------------------------------------- run


@pytest.fixture
def reconciles(monkeypatch: pytest.MonkeyPatch) -> list[object]:
    """Replace ``liveness.reconcile`` with a recorder, so ``run`` needs no database.

    The repair itself belongs to ``app.services.uptime`` and is exercised against
    PostgreSQL; what is asserted here is that ``run`` asks for it once per process and
    hands it the tick's session.
    """
    sessions: list[object] = []

    async def _reconcile(session: object) -> None:
        sessions.append(session)
        return None

    monkeypatch.setattr(liveness, "reconcile", _reconcile)
    return sessions


async def test_run_opens_one_session_through_session_scope_and_passes_the_clock(
    monkeypatch: pytest.MonkeyPatch,
    reconciles: list[object],
) -> None:
    session = SimpleNamespace(name="worker-session")
    entered: list[str] = []
    swept: list[tuple[object, datetime | None]] = []
    expected = SweepReport(degraded=(HOST_A,), down=())

    @asynccontextmanager
    async def _scope() -> AsyncIterator[SimpleNamespace]:
        entered.append("enter")
        try:
            yield session
        finally:
            entered.append("exit")

    async def _sweep(inner: object, *, now: datetime | None = None) -> SweepReport:
        swept.append((inner, now))
        return expected

    monkeypatch.setattr(liveness, "session_scope", _scope)
    monkeypatch.setattr(liveness, "sweep", _sweep)

    report = await liveness.run(now=NOW.astimezone(PARIS))

    assert report is expected
    assert entered == ["enter", "exit"]
    assert swept == [(session, NOW)]


async def test_run_without_a_clock_reads_the_wall_clock_in_utc(
    monkeypatch: pytest.MonkeyPatch,
    reconciles: list[object],
) -> None:
    seen: list[datetime | None] = []

    @asynccontextmanager
    async def _scope() -> AsyncIterator[object]:
        yield object()

    async def _sweep(inner: object, *, now: datetime | None = None) -> SweepReport:
        seen.append(now)
        return SweepReport()

    monkeypatch.setattr(liveness, "session_scope", _scope)
    monkeypatch.setattr(liveness, "sweep", _sweep)

    before = datetime.now(UTC)
    report = await liveness.run()
    after = datetime.now(UTC)

    assert report == SweepReport()
    assert len(seen) == 1
    passed = seen[0]
    assert passed is not None
    assert passed.tzinfo is UTC
    assert before <= passed <= after


async def test_run_reconciles_the_inherited_intervals_once_and_only_on_the_first_tick(
    monkeypatch: pytest.MonkeyPatch,
    reconciles: list[object],
) -> None:
    session = SimpleNamespace(name="worker-session")
    order: list[str] = []

    @asynccontextmanager
    async def _scope() -> AsyncIterator[SimpleNamespace]:
        yield session

    async def _reconcile(inner: object) -> None:
        order.append("reconcile")
        reconciles.append(inner)
        return None

    async def _sweep(inner: object, *, now: datetime | None = None) -> SweepReport:
        order.append("sweep")
        return SweepReport()

    monkeypatch.setattr(liveness, "session_scope", _scope)
    monkeypatch.setattr(liveness, "reconcile", _reconcile)
    monkeypatch.setattr(liveness, "sweep", _sweep)

    await liveness.run(now=NOW)
    await liveness.run(now=NOW + timedelta(seconds=15))

    # Repair runs before the first classification, on the tick's own session, and never
    # again: a fleet is reconciled once per process, not once per tick.
    assert order == ["reconcile", "sweep", "sweep"]
    assert reconciles == [session]


async def test_a_failing_reconcile_is_retried_on_the_next_tick_and_then_not_again(
    monkeypatch: pytest.MonkeyPatch,
    reconciles: list[object],
) -> None:
    attempts: list[object] = []
    failing = True

    @asynccontextmanager
    async def _scope() -> AsyncIterator[object]:
        yield object()

    async def _reconcile(inner: object) -> None:
        attempts.append(inner)
        if failing:
            raise RuntimeError("the host_status_events table is unreachable")

    async def _sweep(inner: object, *, now: datetime | None = None) -> SweepReport:
        return SweepReport()

    monkeypatch.setattr(liveness, "session_scope", _scope)
    monkeypatch.setattr(liveness, "reconcile", _reconcile)
    monkeypatch.setattr(liveness, "sweep", _sweep)

    with pytest.raises(RuntimeError, match="host_status_events table is unreachable"):
        await liveness.run(now=NOW)
    # The flag is set only once a tick that reconciled has committed, so a transient
    # first-tick failure is retried on the next tick instead of disabling repair for
    # the life of the process.
    assert liveness._reconciled is False
    failing = False
    assert await liveness.run(now=NOW + timedelta(seconds=15)) == SweepReport()
    assert len(attempts) == 2
    assert liveness._reconciled is True
    assert await liveness.run(now=NOW + timedelta(seconds=30)) == SweepReport()
    assert len(attempts) == 2


async def test_a_tick_that_reconciled_then_rolled_back_reconciles_again(
    monkeypatch: pytest.MonkeyPatch,
    reconciles: list[object],
) -> None:
    attempts: list[object] = []
    sweeping_fails = True

    @asynccontextmanager
    async def _scope() -> AsyncIterator[object]:
        yield object()

    async def _reconcile(inner: object) -> None:
        attempts.append(inner)

    async def _sweep(inner: object, *, now: datetime | None = None) -> SweepReport:
        if sweeping_fails:
            raise RuntimeError("the hosts table is unreachable")
        return SweepReport()

    monkeypatch.setattr(liveness, "session_scope", _scope)
    monkeypatch.setattr(liveness, "reconcile", _reconcile)
    monkeypatch.setattr(liveness, "sweep", _sweep)

    with pytest.raises(RuntimeError, match="the hosts table is unreachable"):
        await liveness.run(now=NOW)
    # The repair succeeded but the tick's transaction rolled back, so nothing it
    # repaired has committed: the next tick reconciles again before it sweeps.
    assert liveness._reconciled is False
    sweeping_fails = False
    assert await liveness.run(now=NOW + timedelta(seconds=15)) == SweepReport()
    assert len(attempts) == 2
    assert liveness._reconciled is True


async def test_a_tick_that_changed_something_logs_one_summary_line(
    monkeypatch: pytest.MonkeyPatch,
    reconciles: list[object],
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def _sweep(inner: object, *, now: datetime | None = None) -> SweepReport:
        return SweepReport(degraded=(HOST_A,), down=(HOST_B, HOST_C))

    @asynccontextmanager
    async def _scope() -> AsyncIterator[object]:
        yield object()

    monkeypatch.setattr(liveness, "session_scope", _scope)
    monkeypatch.setattr(liveness, "sweep", _sweep)

    caplog.set_level(logging.INFO, logger="app.workers.liveness")
    await liveness.run(now=NOW)

    records = [
        record
        for record in caplog.records
        if record.name == "app.workers.liveness" and record.levelno == logging.INFO
    ]
    assert len(records) == 1
    assert records[0].getMessage() == "liveness sweep changed host state"
    assert (records[0].degraded, records[0].down) == (1, 2)


async def test_a_tick_that_changed_nothing_logs_no_summary_line(
    monkeypatch: pytest.MonkeyPatch,
    reconciles: list[object],
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def _sweep(inner: object, *, now: datetime | None = None) -> SweepReport:
        return SweepReport()

    @asynccontextmanager
    async def _scope() -> AsyncIterator[object]:
        yield object()

    monkeypatch.setattr(liveness, "session_scope", _scope)
    monkeypatch.setattr(liveness, "sweep", _sweep)

    caplog.set_level(logging.DEBUG, logger="app.workers.liveness")
    await liveness.run(now=NOW)

    assert [record.name for record in caplog.records] == []


async def test_a_failing_sweep_propagates_out_of_run(
    monkeypatch: pytest.MonkeyPatch,
    reconciles: list[object],
) -> None:
    @asynccontextmanager
    async def _scope() -> AsyncIterator[object]:
        yield object()

    async def _sweep(inner: object, *, now: datetime | None = None) -> SweepReport:
        raise RuntimeError("the hosts table is unreachable")

    monkeypatch.setattr(liveness, "session_scope", _scope)
    monkeypatch.setattr(liveness, "sweep", _sweep)

    with pytest.raises(RuntimeError, match="the hosts table is unreachable"):
        await liveness.run(now=NOW)


async def test_run_raises_liveness_error_after_the_session_context_has_exited(
    monkeypatch: pytest.MonkeyPatch,
    reconciles: list[object],
) -> None:
    assert "LivenessError" in liveness.__all__
    assert issubclass(liveness.LivenessError, RuntimeError)
    entered: list[str] = []

    @asynccontextmanager
    async def _scope() -> AsyncIterator[object]:
        entered.append("enter")
        try:
            yield object()
        finally:
            entered.append("exit")

    async def _sweep(inner: object, *, now: datetime | None = None) -> SweepReport:
        return SweepReport(failed=(HOST_A, HOST_B))

    monkeypatch.setattr(liveness, "session_scope", _scope)
    monkeypatch.setattr(liveness, "sweep", _sweep)

    with pytest.raises(liveness.LivenessError) as exc_info:
        await liveness.run(now=NOW)

    assert str(exc_info.value) == (
        "liveness sweep failed for 2 host(s); the rest of the fleet was classified"
    )
    # The session block exited — and so its transaction committed — before the raise,
    # which is what keeps the rest of the fleet's transitions from the tick.
    assert entered == ["enter", "exit"]


async def test_run_returns_the_report_unchanged_when_no_host_failed(
    monkeypatch: pytest.MonkeyPatch,
    reconciles: list[object],
    caplog: pytest.LogCaptureFixture,
) -> None:
    expected = SweepReport(degraded=(HOST_A,), down=(HOST_B,))

    @asynccontextmanager
    async def _scope() -> AsyncIterator[object]:
        yield object()

    async def _sweep(inner: object, *, now: datetime | None = None) -> SweepReport:
        return expected

    monkeypatch.setattr(liveness, "session_scope", _scope)
    monkeypatch.setattr(liveness, "sweep", _sweep)

    caplog.set_level(logging.INFO, logger="app.workers.liveness")
    report = await liveness.run(now=NOW)

    assert report is expected
    assert report.failed == ()
    records = [
        record
        for record in caplog.records
        if record.name == "app.workers.liveness" and record.levelno == logging.INFO
    ]
    assert len(records) == 1
    assert (records[0].degraded, records[0].down) == (1, 1)


async def test_run_logs_the_summary_then_raises_when_a_tick_changed_and_failed_hosts(
    monkeypatch: pytest.MonkeyPatch,
    reconciles: list[object],
    caplog: pytest.LogCaptureFixture,
) -> None:
    @asynccontextmanager
    async def _scope() -> AsyncIterator[object]:
        yield object()

    async def _sweep(inner: object, *, now: datetime | None = None) -> SweepReport:
        return SweepReport(degraded=(HOST_A,), down=(), failed=(HOST_B,))

    monkeypatch.setattr(liveness, "session_scope", _scope)
    monkeypatch.setattr(liveness, "sweep", _sweep)

    caplog.set_level(logging.INFO, logger="app.workers.liveness")
    with pytest.raises(liveness.LivenessError) as exc_info:
        await liveness.run(now=NOW)

    assert str(exc_info.value) == (
        "liveness sweep failed for 1 host(s); the rest of the fleet was classified"
    )
    records = [
        record
        for record in caplog.records
        if record.name == "app.workers.liveness" and record.levelno == logging.INFO
    ]
    assert len(records) == 1
    assert (records[0].degraded, records[0].down) == (1, 0)


# ------------------------------------------------------------------- failure isolation


async def test_a_host_whose_transition_raises_does_not_stop_the_rest_of_the_sweep(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    # HOST_A is the stalest, so it is classified first and its failure cannot be mistaken
    # for the sweep never reaching HOST_B.
    failing = _HostRow(
        id=HOST_A, status=HostStatus.up.value, last_report_at=NOW - timedelta(seconds=200)
    )
    degraded_host = _HostRow(
        id=HOST_B, status=HostStatus.up.value, last_report_at=NOW - timedelta(seconds=50)
    )
    session = _FakeSession(failing, degraded_host)

    async def _mark_down(
        inner: object,
        host: _HostRow,
        reason: str,
        at: datetime | None = None,
        *,
        now: datetime | None = None,
    ) -> None:
        raise RuntimeError(
            "could not update host_status_events through "
            "postgresql://fleetview:REDACTED_DSN_PASSWORD@db.invalid:5432/fleetview"
        )

    monkeypatch.setattr(uptime, "mark_down", _mark_down)

    caplog.set_level(logging.DEBUG, logger="app.workers.liveness")
    report = await liveness.sweep(session, now=NOW)

    assert report == SweepReport(degraded=(HOST_B,), down=(), failed=(HOST_A,))
    assert degraded_host.status == HostStatus.degraded.value
    assert failing.status == HostStatus.up.value
    # One savepoint per attempted transition: the failed down path and the degraded one.
    assert session.savepoints == 2
    records = [record for record in caplog.records if record.name == "app.workers.liveness"]
    warnings = [record for record in records if record.levelno == logging.WARNING]
    assert len(warnings) == 2
    failure_record, summary_record = warnings
    assert failure_record.getMessage() == (
        "liveness transition failed: the host keeps its previous status "
        "and is retried on the next tick"
    )
    assert failure_record.host_id == HOST_A
    assert failure_record.status == HostStatus.up.value
    assert failure_record.error_type == "RuntimeError"
    assert "postgresql://fleetview:***@db.invalid:5432/fleetview" in failure_record.error
    assert summary_record.getMessage() == "liveness sweep: some hosts could not be classified"
    assert (
        summary_record.degraded,
        summary_record.down,
        summary_record.failed,
        summary_record.reporting_hosts,
    ) == (1, 0, 1, 2)
    # The driver message is redacted on its way to the log, so a DSN credential cannot
    # reach a log line through a failed transition.
    for record in records:
        assert "REDACTED_DSN_PASSWORD" not in record.getMessage()
        assert "REDACTED_DSN_PASSWORD" not in getattr(record, "error", "")


async def test_a_failed_savepoint_leaves_no_state_change_announced() -> None:
    subscriber = await _fleet_subscriber()
    host = _HostRow(
        id=HOST_A, status=HostStatus.up.value, last_report_at=NOW - timedelta(seconds=50)
    )

    class _FailingFlush(_FakeSession):
        """A session whose ``hosts.status`` flush fails, as a serialization failure would."""

        async def flush(self) -> None:
            raise RuntimeError("could not serialize access due to concurrent update")

    session = _FailingFlush(host)

    report = await liveness.sweep(session, now=NOW)

    assert report == SweepReport(failed=(HOST_A,))
    assert session.savepoints == 1
    # Nothing was published for a status write that rolled back, the hub was never told
    # the host exists, and the status the savepoint restored is the one still on the row.
    assert subscriber.drain() == []
    assert host.status == HostStatus.up.value
    late = realtime.hub.register(_RecordingSocket(), 2, "viewer", now=NOW)
    with pytest.raises(AppError):
        await realtime.hub.subscribe(late, [f"host:{HOST_A}"])
