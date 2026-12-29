"""Integration tests for the 15-second host liveness sweep in ``app.workers.liveness``.

What is asserted here is the database behaviour and the persistence contract, which no
double can show: a host silent past three intervals leaves exactly one open ``down``
interval in ``host_status_events`` started at the backdated threshold instant
``last_report_at + 3 * interval`` with its previous ``up`` interval closed at that same
instant and reason ``silence``; a host past 1.5 intervals becomes ``degraded`` in
``hosts.status`` with no interval written at all; repeated ticks at the same instant
insert and update nothing; a host that recovers through ``uptime.mark_up`` closes the
``down`` interval and returns to ``up``; hosts in ``pending``, ``auth_failed``,
``disabled`` or ``down`` are never touched; and no alert state or ``job_runs`` row is
created by any tick (plan 0.4.6, plan 0.7.4).

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is
unset, so a unit-only run needs no database. Every test works in its own throwaway
schema holding the whole ORM metadata, dropped on the way out.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

from app.db.models import (
    AlertEvent,
    AlertInstance,
    AlertRuleState,
    Base,
    Host,
    HostStatus,
    HostStatusEvent,
    HostStatusEventStatus,
    JobRun,
)
from app.services import realtime, uptime
from app.workers import liveness
from app.workers.liveness import SweepReport

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
INTERVAL = 30
THRESHOLD = timedelta(seconds=3 * INTERVAL)


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the liveness integration tests need a real PostgreSQL")
    scheme, separator, remainder = raw.partition("://")
    if separator == "" or remainder == "":
        pytest.skip(f"{DSN_ENV} is not a PostgreSQL DSN: cannot run the integration suite")
    if scheme == "postgresql+asyncpg":
        return raw
    if scheme in {"postgresql", "postgres"}:
        return f"postgresql+asyncpg://{remainder}"
    pytest.skip(f"{DSN_ENV} names another driver: the integration suite needs PostgreSQL")


class _CollectingSocket:
    """The two methods the hub's ``WebSocketLike`` protocol needs, and nothing else."""

    def __init__(self) -> None:
        self.sent: list[str] = []

    async def send_text(self, data: str) -> None:
        self.sent.append(data)

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        return None


@dataclass
class _Database:
    """The session and fleet subscriber one test works with."""

    session: AsyncSession
    subscriber: realtime.Subscriber

    def published(self) -> list[tuple[str, str, dict[str, Any]]]:
        """Return and clear the envelopes published on the ``fleet`` topic."""
        return [
            (envelope.topic, envelope.type, dict(envelope.data))
            for envelope in self.subscriber.drain()
        ]


@pytest.fixture
async def database() -> AsyncIterator[_Database]:
    """Yield a session in a private schema holding the whole ORM metadata."""
    dsn = _database_url()
    schema_name = f"liveness_test_{uuid.uuid4().hex[:12]}"
    realtime.reset_hub()
    admin_engine = create_async_engine(dsn, poolclass=NullPool)
    try:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'CREATE SCHEMA "{schema_name}"'))
        engine = create_async_engine(
            dsn,
            poolclass=NullPool,
            connect_args={"server_settings": {"search_path": schema_name}},
        )
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            factory = async_sessionmaker(bind=engine, expire_on_commit=False)
            async with factory() as session:
                hub = realtime.hub
                subscriber = hub.register(_CollectingSocket(), 1, "operator", now=NOW)
                subscribed = await hub.subscribe(subscriber, [realtime.TOPIC_FLEET])
                assert subscribed == [realtime.TOPIC_FLEET]
                yield _Database(session=session, subscriber=subscriber)
        finally:
            await engine.dispose()
    finally:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
        await admin_engine.dispose()
        realtime.reset_hub()


# --------------------------------------------------------------------------- helpers


async def _host(
    session: AsyncSession,
    name: str,
    *,
    status: str = HostStatus.up.value,
    last_report_at: datetime | None = NOW,
    interval: int = INTERVAL,
) -> Host:
    """Insert one host row with explicit liveness columns and return it."""
    host = Host(
        name=name,
        status=status,
        last_report_at=last_report_at,
        report_interval_seconds=interval,
    )
    session.add(host)
    await session.flush()
    return host


async def _open_up_interval(session: AsyncSession, host: Host, started_at: datetime) -> None:
    """Open the ``up`` interval an accepted report leaves behind (plan 0.4.6)."""
    session.add(
        HostStatusEvent(
            host_id=host.id,
            status=HostStatusEventStatus.up.value,
            started_at=started_at,
            ended_at=None,
            reason="report",
        )
    )
    await session.flush()


async def _host_status(session: AsyncSession, host_id: str) -> str:
    """Return the stored ``hosts.status`` value of ``host_id``."""
    value = await session.scalar(sa.select(Host.status).where(Host.id == host_id))
    assert value is not None
    return value


async def _events(session: AsyncSession, host_id: str) -> list[HostStatusEvent]:
    """Return ``host_id``'s availability intervals, oldest first."""
    result = await session.execute(
        sa.select(HostStatusEvent)
        .where(HostStatusEvent.host_id == host_id)
        .order_by(HostStatusEvent.started_at, HostStatusEvent.id)
    )
    return list(result.scalars().all())


async def _snapshot(session: AsyncSession) -> list[tuple[Any, ...]]:
    """Return every availability interval in a comparable, order-stable shape."""
    result = await session.execute(sa.select(HostStatusEvent).order_by(HostStatusEvent.id))
    return [
        (row.id, row.host_id, row.status, row.started_at, row.ended_at, row.reason)
        for row in result.scalars().all()
    ]


async def _count(session: AsyncSession, model: type[Base]) -> int:
    """Return the number of rows of ``model``."""
    return await session.scalar(sa.select(sa.func.count()).select_from(model)) or 0


# ----------------------------------------------------------------------- down and up


async def test_a_host_silent_100_seconds_becomes_down_with_the_backdated_interval(
    database: _Database,
) -> None:
    session = database.session
    last_report = NOW - timedelta(seconds=100)
    host = await _host(session, "sim-host-a", last_report_at=last_report)
    await _open_up_interval(session, host, last_report)
    await session.commit()

    report = await liveness.sweep(session, now=NOW)
    await session.commit()

    assert report == SweepReport(down=(host.id,))
    assert await _host_status(session, host.id) == HostStatus.down.value

    # The host went down when its silence reached three intervals: the up interval
    # ends and the down interval starts at last_report_at + 90 s, not at NOW.
    threshold = last_report + THRESHOLD
    assert threshold == NOW - timedelta(seconds=10)
    events = await _events(session, host.id)
    assert [(event.status, event.reason, event.started_at, event.ended_at) for event in events] == [
        ("up", "report", last_report, threshold),
        ("down", "silence", threshold, None),
    ]
    open_events = [event for event in events if event.ended_at is None]
    assert [(event.status, event.reason) for event in open_events] == [("down", "silence")]
    assert database.published() == [
        (
            "fleet",
            "host.status",
            {"host_id": host.id, "status": "down", "since": threshold.isoformat()},
        )
    ]


async def test_a_host_silent_50_seconds_becomes_degraded_without_an_interval(
    database: _Database,
) -> None:
    session = database.session
    last_report = NOW - timedelta(seconds=50)
    host = await _host(session, "sim-host-a", last_report_at=last_report)
    await session.commit()

    report = await liveness.sweep(session, now=NOW)
    await session.commit()

    assert report == SweepReport(degraded=(host.id,))
    assert await _host_status(session, host.id) == HostStatus.degraded.value
    # `degraded` is a hosts.status value only: SLA arithmetic reads intervals.
    assert await _count(session, HostStatusEvent) == 0
    assert database.published() == [
        (
            "fleet",
            "host.status",
            {
                "host_id": host.id,
                "status": "degraded",
                "since": (last_report + timedelta(seconds=45)).isoformat(),
            },
        )
    ]


# ---------------------------------------------------------------------------- repeats


async def test_a_second_sweep_at_the_same_instant_inserts_and_updates_nothing(
    database: _Database,
) -> None:
    session = database.session
    degraded_host = await _host(session, "sim-host-a", last_report_at=NOW - timedelta(seconds=50))
    down_host = await _host(session, "sim-host-b", last_report_at=NOW - timedelta(seconds=100))
    await _open_up_interval(session, down_host, NOW - timedelta(seconds=100))
    await session.commit()

    first = await liveness.sweep(session, now=NOW)
    await session.commit()
    before = await _snapshot(session)

    second = await liveness.sweep(session, now=NOW)
    await session.commit()

    assert first == SweepReport(degraded=(degraded_host.id,), down=(down_host.id,))
    assert second == SweepReport()
    assert await _snapshot(session) == before
    assert await _host_status(session, degraded_host.id) == HostStatus.degraded.value
    assert await _host_status(session, down_host.id) == HostStatus.down.value


async def test_a_host_silent_200_seconds_keeps_exactly_one_open_down_interval_after_three_ticks(
    database: _Database,
) -> None:
    session = database.session
    last_report = NOW - timedelta(seconds=200)
    host = await _host(session, "sim-host-a", last_report_at=last_report)
    await _open_up_interval(session, host, last_report)
    await session.commit()

    reports = []
    for offset in range(3):
        reports.append(await liveness.sweep(session, now=NOW + timedelta(seconds=15 * offset)))
        await session.commit()

    assert reports == [SweepReport(down=(host.id,)), SweepReport(), SweepReport()]
    threshold = last_report + THRESHOLD
    events = await _events(session, host.id)
    assert len(events) == 2
    assert (events[0].status, events[0].started_at, events[0].ended_at) == (
        "up",
        last_report,
        threshold,
    )
    assert (events[1].status, events[1].reason, events[1].started_at, events[1].ended_at) == (
        "down",
        "silence",
        threshold,
        None,
    )
    open_events = [event for event in events if event.ended_at is None]
    assert len(open_events) == 1


# --------------------------------------------------------------------------- recovery


async def test_mark_up_on_recovery_closes_the_down_interval_and_sets_the_host_up(
    database: _Database,
) -> None:
    session = database.session
    last_report = NOW - timedelta(seconds=100)
    host = await _host(session, "sim-host-a", last_report_at=last_report)
    await _open_up_interval(session, host, last_report)
    await session.commit()

    assert await liveness.sweep(session, now=NOW) == SweepReport(down=(host.id,))
    await session.commit()
    database.published()
    threshold = last_report + THRESHOLD

    recovery = NOW + timedelta(seconds=30)
    opened = await uptime.mark_up(session, host, now=recovery)
    await session.commit()

    assert opened is not None
    assert await _host_status(session, host.id) == HostStatus.up.value
    assert [
        (event.status, event.started_at, event.ended_at)
        for event in await _events(session, host.id)
    ] == [
        ("up", last_report, threshold),
        ("down", threshold, recovery),
        ("up", recovery, None),
    ]
    assert database.published() == [
        (
            "fleet",
            "host.status",
            {"host_id": host.id, "status": "up", "since": recovery.isoformat()},
        )
    ]

    # A recovered host whose report has arrived is fresh: the next sweep leaves it alone.
    host.last_report_at = recovery
    await session.commit()
    assert await liveness.sweep(session, now=recovery + timedelta(seconds=10)) == SweepReport()
    await session.commit()
    assert await _host_status(session, host.id) == HostStatus.up.value


# --------------------------------------------------------------- host status filtering


async def test_pending_auth_failed_disabled_and_down_hosts_are_untouched(
    database: _Database,
) -> None:
    session = database.session
    stale = NOW - timedelta(hours=1)
    pending = await _host(
        session, "host-pending", status=HostStatus.pending.value, last_report_at=None
    )
    failed = await _host(
        session, "host-auth", status=HostStatus.auth_failed.value, last_report_at=stale
    )
    disabled = await _host(
        session, "host-disabled", status=HostStatus.disabled.value, last_report_at=stale
    )
    down = await _host(session, "host-down", status=HostStatus.down.value, last_report_at=stale)
    session.add(
        HostStatusEvent(
            host_id=down.id,
            status=HostStatusEventStatus.down.value,
            started_at=stale,
            ended_at=None,
            reason="silence",
        )
    )
    await session.commit()

    report = await liveness.sweep(session, now=NOW)
    await session.commit()

    assert report == SweepReport()
    assert await _host_status(session, pending.id) == HostStatus.pending.value
    assert await _host_status(session, failed.id) == HostStatus.auth_failed.value
    assert await _host_status(session, disabled.id) == HostStatus.disabled.value
    assert await _host_status(session, down.id) == HostStatus.down.value
    assert await _events(session, pending.id) == []
    assert await _events(session, failed.id) == []
    assert await _events(session, disabled.id) == []
    down_events = await _events(session, down.id)
    assert [(event.status, event.ended_at) for event in down_events] == [("down", None)]
    assert database.published() == []


# -------------------------------------------------------------------------- alert state


async def test_a_sweep_over_a_mixed_fleet_creates_no_alert_state(database: _Database) -> None:
    session = database.session
    fresh = await _host(session, "host-fresh", last_report_at=NOW - timedelta(seconds=5))
    degraded_host = await _host(
        session, "host-degraded", last_report_at=NOW - timedelta(seconds=50)
    )
    down_host = await _host(session, "host-down", last_report_at=NOW - timedelta(seconds=120))
    await _open_up_interval(session, down_host, NOW - timedelta(seconds=120))
    await session.commit()

    first = await liveness.sweep(session, now=NOW)
    await session.commit()
    second = await liveness.sweep(session, now=NOW)
    await session.commit()

    assert first == SweepReport(degraded=(degraded_host.id,), down=(down_host.id,))
    assert second == SweepReport()
    assert await _host_status(session, fresh.id) == HostStatus.up.value
    # The synthetic host_down alert is the host_status_events down row opened above;
    # no alert table is read or written, and no job_runs row records the tick.
    assert await _count(session, AlertInstance) == 0
    assert await _count(session, AlertEvent) == 0
    assert await _count(session, AlertRuleState) == 0
    assert await _count(session, JobRun) == 0


# ------------------------------------------------------------------- failure isolation


async def test_a_failed_transition_rolls_back_alone_and_the_next_host_still_transitions(
    database: _Database,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = database.session
    last_report = NOW - timedelta(seconds=200)
    failing = await _host(session, "sim-host-a", last_report_at=last_report)
    await _open_up_interval(session, failing, last_report)
    degraded_host = await _host(session, "sim-host-b", last_report_at=NOW - timedelta(seconds=50))
    await session.commit()

    async def _explode(
        inner: AsyncSession,
        host: Host,
        reason: str,
        at: datetime | None = None,
        *,
        now: datetime | None = None,
    ) -> None:
        # A genuine statement error inside the savepoint — division by zero is a real
        # PostgreSQL failure, not a mocked exception — which is what proves the savepoint
        # is what keeps the transaction usable instead of an aborted outer transaction
        # that would fail every host after this one.
        await inner.execute(sa.text("SELECT 1 / 0"))
        return None

    monkeypatch.setattr(uptime, "mark_down", _explode)

    report = await liveness.sweep(session, now=NOW)
    await session.commit()

    assert report == SweepReport(degraded=(degraded_host.id,), down=())
    assert await _host_status(session, degraded_host.id) == HostStatus.degraded.value
    assert await _host_status(session, failing.id) == HostStatus.up.value
    failing_events = await _events(session, failing.id)
    assert [(event.status, event.ended_at) for event in failing_events] == [("up", None)]
    assert [event.status for event in await _events(session, degraded_host.id)] == []


async def test_a_failure_that_still_raised_from_the_tick_is_reported_and_retried(
    database: _Database,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = database.session
    host = await _host(session, "sim-host-a", last_report_at=NOW - timedelta(seconds=200))
    await _open_up_interval(session, host, NOW - timedelta(seconds=200))
    await session.commit()

    async def _explode(
        inner: AsyncSession,
        host_row: Host,
        reason: str,
        at: datetime | None = None,
        *,
        now: datetime | None = None,
    ) -> None:
        raise RuntimeError("the interval table is read-only")

    monkeypatch.setattr(uptime, "mark_down", _explode)

    # One host's failure is contained, so the tick returns an empty report rather than
    # raising; the host is still silent, so the next tick tries it again and succeeds
    # once the failure is gone.
    assert await liveness.sweep(session, now=NOW) == SweepReport()
    await session.commit()
    assert await _host_status(session, host.id) == HostStatus.up.value

    monkeypatch.undo()
    assert await liveness.sweep(session, now=NOW) == SweepReport(down=(host.id,))
    await session.commit()
    assert await _host_status(session, host.id) == HostStatus.down.value


# ---------------------------------------------------------------------- reconciliation


async def test_reconcile_closes_an_orphaned_open_interval_against_the_host_status(
    database: _Database,
) -> None:
    session = database.session
    reported_at = NOW - timedelta(minutes=5)
    host = await _host(session, "sim-host-a", last_report_at=reported_at)
    # A crash left the host recorded ``up`` over an open ``down`` interval: the shape
    # reconcile_open_intervals repairs (plan 0.7.4, "a restart re-derives state from the
    # open interval").
    await _open_up_interval(session, host, reported_at - timedelta(minutes=10))
    session.add(
        HostStatusEvent(
            host_id=host.id,
            status=HostStatusEventStatus.down.value,
            started_at=reported_at,
            ended_at=None,
            reason="silence",
        )
    )
    await session.commit()

    await liveness.reconcile(session)
    await session.commit()

    events = await _events(session, host.id)
    assert [(event.status, event.ended_at is None) for event in events] == [
        ("up", False),
        ("down", False),
        ("up", True),
    ]
    assert await _host_status(session, host.id) == HostStatus.up.value

    # Idempotent: the worker runs it on its first tick and the lifespan has usually run it
    # already, so the second pass has to repair nothing at all.
    before = await _snapshot(session)
    await liveness.reconcile(session)
    await session.commit()
    assert await _snapshot(session) == before
