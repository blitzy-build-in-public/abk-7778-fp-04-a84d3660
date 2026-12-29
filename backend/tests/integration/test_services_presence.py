"""Integration tests for ``app.services.presence``: the control-channel availability seam.

What is asserted here is the persistence and locking behaviour a unit double cannot
show. A disconnect whose host is already silent past three report intervals opens one
``down`` interval at the instant of the disconnect with the ``agent_disconnected``
reason, closes the ``up`` interval it replaces at that same instant, moves
``hosts.status`` to ``down`` and publishes the change; in the same transaction it opens
the synthetic ``host_down`` alert of plan 0.4.6 at that instant, with one firing event
and one queued delivery per channel under the system-owned rule. A disconnect while the
host's reports are still current — including a report committed moments earlier —
writes nothing at all. A second disconnect for a host already down writes no second
interval, instance or event. And the finding this module guards against: the disconnect
decision is taken on the host row re-read under ``FOR UPDATE``, so a report arriving
while the transaction is deciding waits on that row lock, commits only after the down
interval opens, and lifts the host back up and resolves the alert it was just given.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is
unset, so a unit-only run needs no database. Every test works in its own throwaway
schema holding the whole ORM metadata, dropped on the way out.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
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
    AlertRule,
    AlertRuleState,
    Base,
    Host,
    HostStatus,
    HostStatusEvent,
    HostStatusEventStatus,
    JobRun,
    NotificationDelivery,
)
from app.services import alerting, notifications, presence, realtime, uptime

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
INTERVAL = 30


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the presence integration tests need a real PostgreSQL")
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
    """The session, the session factory and the fleet subscriber one test works with."""

    session: AsyncSession
    factory: async_sessionmaker[AsyncSession]
    subscriber: realtime.Subscriber

    def published(self) -> list[tuple[str, str, dict[str, Any]]]:
        """Return and clear the envelopes published on the ``fleet`` topic."""
        return [
            (envelope.topic, envelope.type, dict(envelope.data))
            for envelope in self.subscriber.drain()
        ]


@pytest.fixture(autouse=True)
def _notification_settings(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Let ``notifications.enqueue`` run without the process's own configuration.

    The synthetic host_down alert delivers on both channels, and loading the real
    settings needs every ``FLEETVIEW_*`` key, which an integration run of this module
    does not carry. The stub enables both channels and supplies a public URL, and the
    module-level notification state is reset on both sides so no queued job leaks.
    """
    stub = SimpleNamespace(
        email_channel_enabled=True,
        slack_channel_enabled=True,
        public_url="http://127.0.0.1:20000",
    )
    monkeypatch.setattr(notifications, "get_settings", lambda: stub)
    notifications.reset_notifications()
    yield
    notifications.reset_notifications()


@pytest.fixture
async def database() -> AsyncIterator[_Database]:
    """Yield a session in a private schema holding the whole ORM metadata."""
    dsn = _database_url()
    schema_name = f"presence_test_{uuid.uuid4().hex[:12]}"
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
                yield _Database(session=session, factory=factory, subscriber=subscriber)
        finally:
            await engine.dispose()
    finally:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
        await admin_engine.dispose()
        realtime.reset_hub()


@pytest.fixture
def scoped_sessions(database: _Database, monkeypatch: pytest.MonkeyPatch) -> None:
    """Point the listener's ``session_scope`` at the test schema's sessionmaker.

    :func:`app.db.session.session_scope` commits on a clean exit, rolls the transaction
    back on an exception and closes the session on both paths; this mirrors that over
    the fixture's factory so the listener's own transaction commits to the throwaway
    schema.
    """

    @asynccontextmanager
    async def session_scope() -> AsyncIterator[AsyncSession]:
        async with database.factory() as session:
            try:
                yield session
                await session.commit()
            except BaseException:
                await session.rollback()
                raise

    monkeypatch.setattr(presence.db_session, "session_scope", session_scope)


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


async def _count(session: AsyncSession, model: type[Base]) -> int:
    """Return the number of rows of ``model``."""
    return await session.scalar(sa.select(sa.func.count()).select_from(model)) or 0


async def _rows(session: AsyncSession, model: type[Base]) -> list[Any]:
    """Return every row of ``model``, oldest id first."""
    result = await session.execute(sa.select(model).order_by(model.id))
    return list(result.scalars().all())


# ---------------------------------------------------------------- disconnect transitions


async def test_a_disconnect_past_the_silence_threshold_marks_down_and_opens_the_host_down_alert(
    database: _Database,
    scoped_sessions: None,
) -> None:
    session = database.session
    last_report = NOW - timedelta(seconds=120)
    host = await _host(session, "sim-host-a", last_report_at=last_report)
    await _open_up_interval(session, host, last_report)
    await session.commit()

    listener = presence.UptimePresenceListener(clock=lambda: NOW)
    await listener.on_disconnected(host.id, "connection_error")

    assert await _host_status(session, host.id) == HostStatus.down.value
    # The listener opens the down interval at the instant of the disconnect, with the
    # documented cause; the up interval it replaces ends at that same instant.
    events = await _events(session, host.id)
    assert [(event.status, event.reason, event.started_at, event.ended_at) for event in events] == [
        ("up", "report", last_report, NOW),
        ("down", presence.AGENT_DISCONNECTED_REASON, NOW, None),
    ]
    assert database.published() == [
        (
            "fleet",
            "host.status",
            {"host_id": host.id, "status": "down", "since": NOW.isoformat()},
        )
    ]

    # The synthetic host_down alert opens in the same transaction, started at the
    # instant the interval did, under the system-owned rule.
    instances = await _rows(session, AlertInstance)
    assert [
        (row.host_id, row.state, row.target, row.severity, row.started_at, row.resolved_at)
        for row in instances
    ] == [(host.id, "firing", "", "critical", NOW, None)]
    instance = instances[0]
    rule = await session.get(AlertRule, instance.rule_id)
    assert rule is not None
    assert (rule.name, rule.metric, rule.comparison, rule.threshold, rule.unit, rule.target) == (
        "Host down",
        "host.alive",
        "absent",
        None,
        "",
        "",
    )
    assert (list(rule.channels), rule.channel_config) == (
        ["email", "slack"],
        {"recipients": ["ops@fleetview.local"]},
    )
    alert_events = await _rows(session, AlertEvent)
    assert [
        (row.instance_id, row.event_type, row.value, row.actor, row.created_at)
        for row in alert_events
    ] == [(instance.id, "alert_firing", None, None, NOW)]
    deliveries = await _rows(session, NotificationDelivery)
    assert sorted((str(row.channel), str(row.status)) for row in deliveries) == [
        ("email", "queued"),
        ("slack", "queued"),
    ]
    assert all(row.instance_id == instance.id for row in deliveries)
    assert await _count(session, AlertRuleState) == 0
    assert await _count(session, JobRun) == 0


async def test_a_report_committed_before_the_disconnect_keeps_the_host_up(
    database: _Database,
    scoped_sessions: None,
) -> None:
    session = database.session
    last_report = NOW - timedelta(seconds=120)
    host = await _host(session, "sim-host-a", last_report_at=last_report)
    await _open_up_interval(session, host, last_report)
    await session.commit()
    host_id = host.id

    # An accepted report commits a fresh receipt time just before the control socket
    # drops: the host is reporting, so the disconnect must leave it alone.
    report_at = NOW - timedelta(seconds=5)
    async with database.factory() as other:
        await other.execute(
            sa.update(Host).where(Host.id == host_id).values(last_report_at=report_at)
        )
        await other.commit()

    listener = presence.UptimePresenceListener(clock=lambda: NOW)
    await listener.on_disconnected(host_id, "connection_error")

    assert await _host_status(session, host_id) == HostStatus.up.value
    events = await _events(session, host_id)
    assert [(event.status, event.started_at, event.ended_at) for event in events] == [
        ("up", last_report, None)
    ]
    assert await _count(session, AlertInstance) == 0
    assert await _count(session, AlertRule) == 0
    assert await _count(session, AlertEvent) == 0
    assert await _count(session, NotificationDelivery) == 0
    assert database.published() == []


async def test_a_second_disconnect_for_a_host_already_down_writes_nothing(
    database: _Database,
    scoped_sessions: None,
) -> None:
    session = database.session
    last_report = NOW - timedelta(seconds=120)
    host = await _host(session, "sim-host-a", last_report_at=last_report)
    await _open_up_interval(session, host, last_report)
    await session.commit()

    listener = presence.UptimePresenceListener(clock=lambda: NOW)
    await listener.on_disconnected(host.id, "connection_error")
    database.published()
    before = [
        (event.status, event.reason, event.started_at, event.ended_at)
        for event in await _events(session, host.id)
    ]

    await listener.on_disconnected(host.id, "backend_restart")

    assert await _host_status(session, host.id) == HostStatus.down.value
    after = [
        (event.status, event.reason, event.started_at, event.ended_at)
        for event in await _events(session, host.id)
    ]
    # The open interval is already a down one, so mark_down is a no-op: one interval,
    # one instance, one firing event and its deliveries stand, and nothing is published.
    assert after == before
    assert len(after) == 2
    assert await _count(session, AlertInstance) == 1
    assert await _count(session, AlertEvent) == 1
    assert await _count(session, NotificationDelivery) == 2
    assert database.published() == []


async def test_a_report_arriving_during_the_disconnect_transition_waits_on_the_row_lock(
    database: _Database,
    scoped_sessions: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The disconnect decision holds the host row lock a concurrent report must wait on.

    The listener is paused inside ``uptime.mark_down``, after its locked re-read of the
    host row and before its transaction commits. A report that commits while the
    decision is in flight must block on that row lock; once the transition commits, the
    report proceeds and its ``mark_up`` and ``host_up`` lift the host back to ``up``
    and resolve the alert. A plain read would let the report commit in between and be
    overwritten by a down transition that just missed it.
    """
    session = database.session
    last_report = NOW - timedelta(seconds=120)
    host = await _host(session, "sim-host-a", last_report_at=last_report)
    await _open_up_interval(session, host, last_report)
    await session.commit()
    host_id = host.id

    locked = asyncio.Event()
    release = asyncio.Event()
    original_mark_down = uptime.mark_down

    async def gated_mark_down(
        inner: AsyncSession,
        host_row: Host,
        reason: str,
        at: datetime | None = None,
        *,
        now: datetime | None = None,
    ) -> HostStatusEvent | None:
        locked.set()
        await release.wait()
        return await original_mark_down(inner, host_row, reason, at, now=now)

    monkeypatch.setattr(uptime, "mark_down", gated_mark_down)

    listener = presence.UptimePresenceListener(clock=lambda: NOW)
    transition = asyncio.create_task(listener.on_disconnected(host_id, "connection_error"))
    await asyncio.wait_for(locked.wait(), timeout=5)

    report_at = NOW + timedelta(seconds=2)

    async def report() -> None:
        async with database.factory() as other:
            await other.execute(
                sa.update(Host).where(Host.id == host_id).values(last_report_at=report_at)
            )
            recovered = await other.get(Host, host_id)
            assert recovered is not None
            await uptime.mark_up(other, recovered, now=report_at)
            await alerting.host_up(other, recovered, now=report_at)
            await other.commit()

    waiting = asyncio.create_task(report())
    try:
        done, pending = await asyncio.wait({waiting}, timeout=0.5)
        # A report that commits while the transition holds the row lock means the
        # decision was taken on an unlocked read and can overwrite the report.
        assert done == set(), "the report committed while the transition held the host row"
        assert pending == {waiting}
    finally:
        # Release the transition even when the assertion above failed, so neither the
        # gated task nor its transaction outlives the test.
        release.set()
        await asyncio.wait_for(transition, timeout=5)
    await asyncio.wait_for(waiting, timeout=5)

    # The transition committed first with the down interval and the alert; the report
    # that waited on the row lock then closed the outage and resolved the alert.
    assert await _host_status(session, host_id) == HostStatus.up.value
    events = await _events(session, host_id)
    assert [(event.status, event.reason, event.started_at, event.ended_at) for event in events] == [
        ("up", "report", last_report, NOW),
        ("down", presence.AGENT_DISCONNECTED_REASON, NOW, report_at),
        ("up", "report", report_at, None),
    ]
    instances = await _rows(session, AlertInstance)
    assert len(instances) == 1
    instance = instances[0]
    assert (instance.state, instance.started_at, instance.resolved_at) == (
        "resolved",
        NOW,
        report_at,
    )
    alert_events = await _rows(session, AlertEvent)
    assert [(row.event_type, row.created_at) for row in alert_events] == [
        ("alert_firing", NOW),
        ("alert_resolved", report_at),
    ]
