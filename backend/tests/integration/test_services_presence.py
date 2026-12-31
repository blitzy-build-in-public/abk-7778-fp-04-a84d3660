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

The harness is the shared one in ``tests/conftest.py``: the schema is the one the Alembic
migrations build and it is truncated around every test, ``app_instance`` installs the
application's own session wiring and ``reset_singletons`` clears the realtime hub between
tests. The listener's ``session_scope`` is pointed at a fresh session on the test engine so
its writes land in their own transaction on their own connection — that is what makes the
``FOR UPDATE`` row lock a real lock and not a no-op on a shared session.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.db import session as db_session_module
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

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
INTERVAL = 30


@pytest.fixture(autouse=True)
def _notification_state() -> Iterator[None]:
    """Start and end each case with no notification queue or breaker left behind.

    The synthetic host_down alert queues one delivery per configured channel, and
    ``reset_notifications`` replaces both queues — an ``asyncio.Queue`` binds its waiters
    to the loop that first waited on it, so a queue carried over from an earlier test
    raises on this one.
    """
    notifications.reset_notifications()
    try:
        yield
    finally:
        notifications.reset_notifications()


@pytest.fixture
def factory(db_engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """A sessionmaker on the test engine, for a transaction of its own."""
    return async_sessionmaker(bind=db_engine, expire_on_commit=False)


@pytest.fixture
async def fleet_subscriber() -> realtime.Subscriber:
    """A subscriber on the ``fleet`` topic, collecting what the listener publishes."""
    subscriber = realtime.hub.register(object(), 1, "operator", now=NOW)
    assert await realtime.hub.subscribe(subscriber, [realtime.TOPIC_FLEET]) == [
        realtime.TOPIC_FLEET
    ]
    return subscriber


@pytest.fixture
def scoped_sessions(
    app_instance: Any,
    factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Point the listener's ``session_scope`` at a fresh session on the test engine.

    :func:`app.db.session.session_scope` commits on a clean exit, rolls the transaction
    back on an exception and closes the session on both paths; this mirrors that over the
    test engine's factory so the listener's own transaction commits on its own connection,
    and the row lock the disconnect decision takes is the one a report must wait on.
    """

    @asynccontextmanager
    async def session_scope() -> AsyncIterator[AsyncSession]:
        async with factory() as session:
            try:
                yield session
                await session.commit()
            except BaseException:
                await session.rollback()
                raise

    monkeypatch.setattr(db_session_module, "session_scope", session_scope)


def _published(subscriber: realtime.Subscriber) -> list[tuple[str, str, dict[str, Any]]]:
    """Return and clear the envelopes published on the ``fleet`` topic."""
    return [(envelope.topic, envelope.type, dict(envelope.data)) for envelope in subscriber.drain()]


# --------------------------------------------------------------------------- helpers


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
    """Return ``host_id``'s availability intervals, oldest first, re-read from the table."""
    result = await session.execute(
        sa.select(HostStatusEvent)
        .where(HostStatusEvent.host_id == host_id)
        .order_by(HostStatusEvent.started_at, HostStatusEvent.id)
        .execution_options(populate_existing=True)
    )
    return list(result.scalars().all())


async def _count(session: AsyncSession, model: type[Base]) -> int:
    """Return the number of rows of ``model``."""
    return await session.scalar(sa.select(sa.func.count()).select_from(model)) or 0


async def _rows(session: AsyncSession, model: type[Base]) -> list[Any]:
    """Return every row of ``model``, oldest id first, re-read from the table."""
    result = await session.execute(
        sa.select(model).order_by(model.id).execution_options(populate_existing=True)
    )
    return list(result.scalars().all())


# ---------------------------------------------------------------- disconnect transitions


async def test_a_disconnect_past_the_silence_threshold_marks_down_and_opens_the_host_down_alert(
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    fleet_subscriber: realtime.Subscriber,
    scoped_sessions: None,
) -> None:
    session = db_session
    last_report = NOW - timedelta(seconds=120)
    host, _token = await make_host(
        name="sim-host-a",
        last_report_at=last_report,
        report_interval_seconds=INTERVAL,
    )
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
    assert _published(fleet_subscriber) == [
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
    rule = await session.get(AlertRule, instance.rule_id, populate_existing=True)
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
    db_session: AsyncSession,
    factory: async_sessionmaker[AsyncSession],
    make_host: Callable[..., Any],
    fleet_subscriber: realtime.Subscriber,
    scoped_sessions: None,
) -> None:
    session = db_session
    last_report = NOW - timedelta(seconds=120)
    host, _token = await make_host(
        name="sim-host-a",
        last_report_at=last_report,
        report_interval_seconds=INTERVAL,
    )
    await _open_up_interval(session, host, last_report)
    await session.commit()
    host_id = host.id

    # An accepted report commits a fresh receipt time just before the control socket
    # drops: the host is reporting, so the disconnect must leave it alone.
    report_at = NOW - timedelta(seconds=5)
    async with factory() as other:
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
    assert _published(fleet_subscriber) == []


async def test_a_second_disconnect_for_a_host_already_down_writes_nothing(
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    fleet_subscriber: realtime.Subscriber,
    scoped_sessions: None,
) -> None:
    session = db_session
    last_report = NOW - timedelta(seconds=120)
    host, _token = await make_host(
        name="sim-host-a",
        last_report_at=last_report,
        report_interval_seconds=INTERVAL,
    )
    await _open_up_interval(session, host, last_report)
    await session.commit()

    listener = presence.UptimePresenceListener(clock=lambda: NOW)
    await listener.on_disconnected(host.id, "connection_error")
    _published(fleet_subscriber)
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
    assert _published(fleet_subscriber) == []


async def test_a_report_arriving_during_the_disconnect_transition_waits_on_the_row_lock(
    db_session: AsyncSession,
    factory: async_sessionmaker[AsyncSession],
    make_host: Callable[..., Any],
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
    session = db_session
    last_report = NOW - timedelta(seconds=120)
    host, _token = await make_host(
        name="sim-host-a",
        last_report_at=last_report,
        report_interval_seconds=INTERVAL,
    )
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
        async with factory() as other:
            await other.execute(
                sa.update(Host).where(Host.id == host_id).values(last_report_at=report_at)
            )
            recovered = await other.get(Host, host_id, populate_existing=True)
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
