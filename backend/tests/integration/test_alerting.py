"""Integration tests for ``app.services.alerting`` against a real PostgreSQL 17.

What is asserted here is what a fake session cannot show: the rows the alert
state machine writes and the rows it deliberately does not write. A breaching
report opens a ``pending`` instance with no ``alert_events`` row and no
``notification_deliveries`` row; the next breaching report promotes it to
``firing`` with one ``alert_firing`` event, one ``queued`` delivery per
configured channel and the ``alert.state``/``alert.event`` envelopes on the hub.
Recovery resolves the instance, resets the breach count and opens a fresh
instance on the next breach. Repeat firing re-enqueues and is suppressed through
``notification_state``; an acknowledged instance does not re-page at all; a
silenced one stays visible and sends nothing. The 15-second sweep re-judges the
stored value against the rule's current definition without counting a breach,
skips a host silent for more than three report intervals, and otherwise takes
the transitions a rule edit made due. The rule and override services are checked
for their commit-free write semantics and their error contract, and
``list_alerts`` for its filters, ordering, window overlap and host context.

The transports are never started: the notification workers do not run in this
suite, so ``enqueue`` writes its delivery rows and hands its jobs to the channel
queues at commit, where the tests read them back off the queue. Repeat
suppression is driven the way the channel worker drives it, by writing the
``notification_state`` row a successful send leaves behind — no SMTP or HTTP is
involved and nothing sleeps.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it
is unset, so a unit-only run needs no database. Every test works in its own
throwaway schema holding the whole ORM metadata, dropped on the way out.
"""

from __future__ import annotations

import asyncio
import os
import secrets
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy import event, func, select
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

from app.db.models import (
    AlertEvent,
    AlertInstance,
    AlertRule,
    AlertRuleOverride,
    AlertRuleState,
    Base,
    Host,
    HostLabel,
    NotificationDelivery,
    NotificationState,
    User,
)
from app.schemas.agent import (
    AgentReport,
    CpuMetrics,
    DiskMetrics,
    InventoryBlock,
    MemMetrics,
    MetricsBlock,
    ProcessInfo,
    SystemdUnit,
)
from app.schemas.alerts import AlertRuleCreate, AlertRuleOverridePut, AlertRuleUpdate
from app.schemas.common import AppError, ErrorCode
from app.services import alerting, notifications, realtime
from app.services.alerting import (
    ACKNOWLEDGED,
    EVENT_ACKNOWLEDGED,
    EVENT_FIRING,
    EVENT_RESOLVED,
    EVENT_SILENCED,
    FIRING,
    PENDING,
    RESOLVED,
    Transition,
)

pytestmark = pytest.mark.integration

DSN_ENV = "FLEETVIEW_DATABASE_URL"

NOW = datetime(2026, 5, 4, 10, 15, 0, tzinfo=UTC)
RECIPIENT = "ops@example.com"
PUBLIC_URL = "http://127.0.0.1:20000"
# A host id in the canonical 26-character ULID shape that names no row.
UNKNOWN_HOST_ID = "01BX5ZZKBKACTAV9WEVGEMMVRZ"


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the alerting integration tests need a real PostgreSQL")
    scheme, separator, remainder = raw.partition("://")
    if separator == "" or remainder == "":
        pytest.skip(f"{DSN_ENV} is not a PostgreSQL DSN: cannot run the integration suite")
    if scheme == "postgresql+asyncpg":
        return raw
    if scheme in {"postgresql", "postgres"}:
        return f"postgresql+asyncpg://{remainder}"
    pytest.skip(f"{DSN_ENV} names another driver: the integration suite needs PostgreSQL")


# --------------------------------------------------------------------------- fixtures


@dataclass
class _Db:
    """One test's schema: its engine, sessionmaker, the host it monitors and the actor."""

    factory: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    host_id: str
    user_id: int


@pytest.fixture(autouse=True)
def _isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    """Start and end every test from clean process-wide service state."""
    stub = SimpleNamespace(
        email_channel_enabled=True,
        slack_channel_enabled=True,
        public_url=PUBLIC_URL,
    )
    monkeypatch.setattr(notifications, "get_settings", lambda: stub)
    alerting.reset_alerting()
    notifications.reset_notifications()
    realtime.reset_hub()


@pytest.fixture
async def db() -> AsyncIterator[_Db]:
    """Yield a session factory in a private schema with one labelled host and user."""
    dsn = _database_url()
    schema = f"alerting_it_{secrets.token_hex(6)}"
    admin: AsyncEngine = create_async_engine(dsn, poolclass=NullPool)
    engine: AsyncEngine | None = None
    realtime.reset_hub()
    async with admin.begin() as connection:
        await connection.exec_driver_sql(f"CREATE SCHEMA {schema}")
    try:
        engine = create_async_engine(
            dsn,
            poolclass=NullPool,
            connect_args={"server_settings": {"search_path": schema}},
        )
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        factory = async_sessionmaker(bind=engine, expire_on_commit=False)
        async with factory() as session:
            host = Host(
                name="web-1",
                status="up",
                last_report_at=NOW,
                report_interval_seconds=30,
            )
            actor = User(
                email="operator@fleetview.test",
                password_hash="not-a-password-digest",
                role="operator",
            )
            session.add_all([host, actor])
            await session.flush()
            session.add(HostLabel(host_id=host.id, key="role", value="web"))
            await session.commit()
            yield _Db(factory=factory, engine=engine, host_id=host.id, user_id=actor.id)
    finally:
        alerting.reset_alerting()
        notifications.reset_notifications()
        realtime.reset_hub()
        if engine is not None:
            await engine.dispose()
        async with admin.begin() as connection:
            await connection.exec_driver_sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await admin.dispose()


# ---------------------------------------------------------------------------- builders


def _disk(path: str, used_percent: float, *, fstype: str = "ext4") -> DiskMetrics:
    return DiskMetrics(
        device="/dev/sda1",
        path=path,
        fstype=fstype,
        used_percent=used_percent,
        used_bytes=1_000,
        free_bytes=1_000,
        total_bytes=2_000,
        inodes_free=100,
    )


def _report(
    *,
    usage_idle: float = 50.0,
    used_percent: float = 40.0,
    disks: list[DiskMetrics] | None = None,
    processes: list[ProcessInfo] | None = None,
    units: list[SystemdUnit] | None = None,
    sequence: int = 0,
) -> AgentReport:
    """One valid report: ``usage_idle`` 5 is 95 % CPU, ``used_percent`` is memory."""
    return AgentReport(
        schema_version=1,
        host_id=UNKNOWN_HOST_ID,
        sequence=sequence,
        collected_at=NOW,
        metrics=MetricsBlock(
            cpu=CpuMetrics(
                usage_user=10.0,
                usage_system=5.0,
                usage_idle=usage_idle,
                usage_iowait=0.0,
                usage_steal=0.0,
            ),
            mem=MemMetrics(
                used_percent=used_percent,
                used_bytes=4_000,
                available_bytes=6_000,
                total_bytes=10_000,
                cached_bytes=1_000,
                swap_used_percent=0.0,
            ),
            disk=disks or [],
        ),
        inventory=InventoryBlock(
            hostname="web-1",
            processes=processes or [],
            units=units or [],
        ),
    )


class _RecordingSocket:
    """The two methods the hub calls on a connection; nothing is written anywhere."""

    async def send_text(self, data: str) -> None:
        del data

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        del code, reason


# ------------------------------------------------------------------------ db helpers


async def _add_rule(db: _Db, **overrides: Any) -> Any:
    """Insert one rule through the service and return its wire read model."""
    values: dict[str, Any] = {
        "name": "High CPU",
        "metric": "cpu.usage_total",
        "comparison": "gt",
        "threshold": 90.0,
        "unit": "%",
        "target": "",
        "consecutive_breaches": 2,
        "severity": "critical",
        "channels": ["email", "slack"],
        "channel_config": {"recipients": [RECIPIENT]},
        "repeat_interval_seconds": 3600,
        "enabled": True,
    }
    values.update(overrides)
    async with db.factory() as session:
        rule = await alerting.create_rule(session, AlertRuleCreate(**values))
        await session.commit()
    return rule


async def _evaluate(
    db: _Db, report: AgentReport, now: datetime, *, host_id: str | None = None
) -> list[Transition]:
    """Evaluate one report inside its own transaction and commit it, as ingest does."""
    async with db.factory() as session:
        host = await session.get(Host, host_id or db.host_id)
        assert host is not None
        transitions = await alerting.evaluate_report(host, report, session=session, now=now)
        await session.commit()
    return transitions


async def _sweep(db: _Db, now: datetime) -> list[Transition]:
    """Run one sweep inside its own transaction and commit it, as the worker does."""
    async with db.factory() as session:
        transitions = await alerting.sweep(session, now=now)
        await session.commit()
    return transitions


async def _rows(db: _Db, model: Any) -> list[Any]:
    async with db.factory() as session:
        return list((await session.execute(select(model))).scalars().all())


async def _count(db: _Db, model: Any) -> int:
    async with db.factory() as session:
        return int((await session.execute(select(func.count()).select_from(model))).scalar_one())


async def _state_row(db: _Db, host_id: str | None = None) -> AlertRuleState:
    """Return the single rule-state row a one-rule test produced for one host."""
    rows = await _rows(db, AlertRuleState)
    if host_id is not None:
        rows = [row for row in rows if row.host_id == host_id]
    assert len(rows) == 1, f"expected one alert_rule_state row, found {len(rows)}"
    return rows[0]


async def _only_instance(db: _Db) -> AlertInstance:
    rows = await _rows(db, AlertInstance)
    assert len(rows) == 1, f"expected one alert instance, found {len(rows)}"
    return rows[0]


async def _set_last_report(db: _Db, moment: datetime | None, *, host_id: str | None = None) -> None:
    async with db.factory() as session:
        host = await session.get(Host, host_id or db.host_id)
        assert host is not None
        host.last_report_at = moment
        await session.commit()


async def _add_host(db: _Db, name: str, *, last_report_at: datetime | None = NOW) -> str:
    async with db.factory() as session:
        host = Host(
            name=name,
            status="up",
            last_report_at=last_report_at,
            report_interval_seconds=30,
        )
        session.add(host)
        await session.commit()
        return str(host.id)


async def _alerts_subscriber(db: _Db) -> Any:
    """Register a dashboard connection subscribed to the ``alerts`` topic."""
    subscriber = realtime.hub.register(_RecordingSocket(), db.user_id, "viewer")
    accepted = await realtime.hub.subscribe(subscriber, ["alerts"])
    assert accepted == ["alerts"]
    return subscriber


def _envelopes(subscriber: Any) -> list[Any]:
    """Take every envelope the hub queued for ``subscriber``, oldest first."""
    return list(subscriber.drain())


def _drain_jobs() -> list[Any]:
    """Take every notification job the commit hooks queued, email before slack."""
    jobs: list[Any] = []
    for channel in notifications.CHANNELS:
        queue = notifications._queues[channel]
        while True:
            try:
                job = queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            queue.task_done()
            jobs.append(job)
    return jobs


def _channels(rows: Sequence[NotificationDelivery]) -> list[tuple[str, str]]:
    """The ``(channel, status)`` pairs of a set of delivery rows, ordered."""
    return sorted((str(row.channel), str(row.status)) for row in rows)


class _SqlLog:
    """Every statement and commit the test's engine executes while attached."""

    def __init__(self, engine: AsyncEngine) -> None:
        self._sync_engine = engine.sync_engine
        self.statements: list[str] = []
        self._commits = 0
        event.listen(self._sync_engine, "before_cursor_execute", self._record_statement)
        event.listen(self._sync_engine, "commit", self._record_commit)

    def _record_statement(self, conn: Any, cursor: Any, statement: str, *args: Any) -> None:
        del conn, cursor, args
        self.statements.append(statement)

    def _record_commit(self, conn: Any) -> None:
        del conn
        self._commits += 1

    @property
    def commits(self) -> int:
        """How many transactions the engine committed while the log was attached."""
        return self._commits

    def updates_of(self, table: str) -> list[str]:
        """The UPDATE statements that named ``table``, in execution order."""
        marker = f"UPDATE {table}".upper()
        return [
            statement
            for statement in self.statements
            if statement.lstrip().upper().startswith(marker)
        ]

    def close(self) -> None:
        event.remove(self._sync_engine, "before_cursor_execute", self._record_statement)
        event.remove(self._sync_engine, "commit", self._record_commit)


# ------------------------------------------------------------- state machine, firing


async def test_breach_one_opens_pending_and_breach_two_fires(db: _Db) -> None:
    rule = await _add_rule(db)
    subscriber = await _alerts_subscriber(db)
    t0 = NOW

    first = await _evaluate(db, _report(usage_idle=5.0, sequence=1), t0)
    assert len(first) == 1
    pending = first[0]
    assert (pending.from_state, pending.to_state, pending.event_type) == (None, PENDING, None)
    assert pending.value == 95.0
    assert pending.target == ""
    assert (pending.host_id, pending.rule_id) == (db.host_id, rule.id)

    instance = await _only_instance(db)
    assert instance.id == pending.instance_id
    assert instance.state == PENDING
    assert instance.severity == "critical"
    assert instance.started_at == t0
    assert instance.resolved_at is None
    assert await _count(db, AlertEvent) == 0
    assert await _count(db, NotificationDelivery) == 0
    state = await _state_row(db)
    assert (state.state, state.breach_count, state.last_value) == (PENDING, 1, 95.0)
    assert state.last_evaluated_at == t0
    envelopes = _envelopes(subscriber)
    assert [envelope.type for envelope in envelopes] == ["alert.state"]
    assert envelopes[0].topic == "alerts"
    assert envelopes[0].data == {
        "instance_id": instance.id,
        "host_id": db.host_id,
        "rule_id": rule.id,
        "state": PENDING,
        "severity": "critical",
    }

    t1 = t0 + timedelta(seconds=30)
    second = await _evaluate(db, _report(usage_idle=4.0, sequence=2), t1)
    assert len(second) == 1
    firing = second[0]
    assert firing.instance_id == instance.id
    assert (firing.from_state, firing.to_state, firing.event_type) == (
        PENDING,
        FIRING,
        EVENT_FIRING,
    )
    assert firing.value == 96.0

    instance = await _only_instance(db)
    assert instance.state == FIRING
    assert instance.started_at == t0
    events = await _rows(db, AlertEvent)
    assert [(e.event_type, e.value, e.actor, e.created_at) for e in events] == [
        (EVENT_FIRING, 96.0, None, t1)
    ]
    deliveries = await _rows(db, NotificationDelivery)
    assert _channels(deliveries) == [("email", "queued"), ("slack", "queued")]
    assert all(row.instance_id == instance.id for row in deliveries)
    assert {row.recipient for row in deliveries} == {RECIPIENT, "slack"}
    jobs = _drain_jobs()
    assert sorted(job.channel for job in jobs) == ["email", "slack"]
    assert all(job.event_type == "firing" and job.value == 96.0 for job in jobs)
    state = await _state_row(db)
    assert (state.state, state.breach_count, state.last_value) == (FIRING, 2, 96.0)
    envelopes = _envelopes(subscriber)
    assert [envelope.type for envelope in envelopes] == ["alert.state", "alert.event"]
    assert envelopes[0].data["state"] == FIRING
    assert envelopes[1].data == {
        "instance_id": instance.id,
        "host_id": db.host_id,
        "event_type": EVENT_FIRING,
        "at": t1.isoformat(),
    }


async def test_single_breach_then_recovery_resets_the_count_and_resolves_pending(db: _Db) -> None:
    await _add_rule(db)
    t0 = NOW

    await _evaluate(db, _report(usage_idle=5.0, sequence=1), t0)
    assert await _count(db, NotificationDelivery) == 0
    assert _drain_jobs() == []

    t1 = t0 + timedelta(seconds=30)
    transitions = await _evaluate(db, _report(usage_idle=90.0, sequence=2), t1)
    assert len(transitions) == 1
    resolved = transitions[0]
    assert (resolved.from_state, resolved.to_state, resolved.event_type) == (
        PENDING,
        RESOLVED,
        EVENT_RESOLVED,
    )
    assert resolved.value == 10.0

    instance = await _only_instance(db)
    assert instance.state == RESOLVED
    assert instance.resolved_at == t1
    state = await _state_row(db)
    assert (state.state, state.breach_count, state.last_value) == (RESOLVED, 0, 10.0)
    events = await _rows(db, AlertEvent)
    assert [(e.event_type, e.value) for e in events] == [(EVENT_RESOLVED, 10.0)]
    # The pending instance never fired, so nothing the channels were told about
    # has resolved: recipients are not paged about an alert they never saw fire.
    assert _drain_jobs() == []
    assert await _count(db, NotificationDelivery) == 0


async def test_recovery_from_firing_resolves_and_a_later_breach_opens_a_new_instance(
    db: _Db,
) -> None:
    await _add_rule(db)
    t0 = NOW
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), t0)
    await _evaluate(db, _report(usage_idle=5.0, sequence=2), t0 + timedelta(seconds=30))
    first = await _only_instance(db)
    assert first.state == FIRING
    _drain_jobs()

    t2 = t0 + timedelta(minutes=2)
    transitions = await _evaluate(db, _report(usage_idle=90.0, sequence=3), t2)
    assert (transitions[0].from_state, transitions[0].to_state) == (FIRING, RESOLVED)
    assert transitions[0].event_type == EVENT_RESOLVED
    jobs = _drain_jobs()
    assert sorted(job.event_type for job in jobs) == ["resolved", "resolved"]
    assert sorted(job.channel for job in jobs) == ["email", "slack"]
    resolved = await _only_instance(db)
    assert resolved.state == RESOLVED
    assert resolved.resolved_at == t2
    assert await _count(db, AlertEvent) == 2

    t3 = t2 + timedelta(seconds=30)
    await _evaluate(db, _report(usage_idle=5.0, sequence=4), t3)
    t4 = t3 + timedelta(seconds=30)
    transitions = await _evaluate(db, _report(usage_idle=5.0, sequence=5), t4)
    assert (transitions[0].from_state, transitions[0].to_state) == (PENDING, FIRING)
    instances = await _rows(db, AlertInstance)
    assert len(instances) == 2
    reopened = next(row for row in instances if row.id != first.id)
    assert reopened.state == FIRING
    assert reopened.started_at == t3
    assert reopened.resolved_at is None
    events = await _rows(db, AlertEvent)
    assert sorted(e.event_type for e in events) == [
        EVENT_FIRING,
        EVENT_FIRING,
        EVENT_RESOLVED,
    ]


async def test_repeat_firing_is_suppressed_through_notification_state(db: _Db) -> None:
    await _add_rule(db)
    t0 = NOW
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), t0)
    t1 = t0 + timedelta(seconds=30)
    await _evaluate(db, _report(usage_idle=5.0, sequence=2), t1)
    instance = await _only_instance(db)
    assert _channels(await _rows(db, NotificationDelivery)) == [
        ("email", "queued"),
        ("slack", "queued"),
    ]
    assert len(_drain_jobs()) == 2

    # The channel worker's own write after a successful send: this is what the
    # dispatcher reads to decide a repeat is still inside the repeat interval.
    async with db.factory() as session:
        for channel in ("email", "slack"):
            session.add(
                NotificationState(
                    instance_id=instance.id,
                    channel=channel,
                    last_sent_at=t1,
                    last_status=FIRING,
                    suppressed_count=0,
                )
            )
        await session.commit()

    t2 = t1 + timedelta(seconds=30)
    transitions = await _evaluate(db, _report(usage_idle=4.0, sequence=3), t2)
    assert transitions == []
    deliveries = await _rows(db, NotificationDelivery)
    assert _channels(deliveries) == [("email", "queued"), ("slack", "queued")]
    assert _drain_jobs() == []
    states = await _rows(db, NotificationState)
    assert sorted(row.suppressed_count for row in states) == [1, 1]
    assert sorted(row.last_status or "" for row in states) == [FIRING, FIRING]
    instance = await _only_instance(db)
    assert instance.state == FIRING
    assert (await _state_row(db)).last_value == 96.0


async def test_acknowledged_instance_keeps_its_state_and_does_not_repage(db: _Db) -> None:
    await _add_rule(db)
    t0 = NOW
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), t0)
    t1 = t0 + timedelta(seconds=30)
    await _evaluate(db, _report(usage_idle=5.0, sequence=2), t1)
    instance = await _only_instance(db)
    _drain_jobs()
    deliveries_before = await _count(db, NotificationDelivery)

    t2 = t1 + timedelta(seconds=30)
    async with db.factory() as session:
        read = await alerting.acknowledge(
            session, instance.id, db.user_id, note="looking into it", now=t2
        )
        await session.commit()
    assert read.state == ACKNOWLEDGED
    assert read.acknowledged_at == t2
    assert read.acknowledged_by == db.user_id
    assert read.value == 95.0
    events = await _rows(db, AlertEvent)
    assert [(e.event_type, e.actor, e.value) for e in events] == [
        (EVENT_FIRING, None, 95.0),
        (EVENT_ACKNOWLEDGED, db.user_id, 95.0),
    ]

    # A second acknowledgement changes nothing and adds no event.
    t3 = t2 + timedelta(seconds=5)
    async with db.factory() as session:
        again = await alerting.acknowledge(session, instance.id, db.user_id, now=t3)
        await session.commit()
    assert again.acknowledged_at == t2
    assert await _count(db, AlertEvent) == 2

    # Breaching again must not re-page an acknowledged alert.
    t4 = t2 + timedelta(seconds=30)
    transitions = await _evaluate(db, _report(usage_idle=1.0, sequence=3), t4)
    assert transitions == []
    instance = await _only_instance(db)
    assert instance.state == ACKNOWLEDGED
    assert await _count(db, NotificationDelivery) == deliveries_before
    assert _drain_jobs() == []
    assert await _count(db, AlertEvent) == 2
    assert (await _state_row(db)).state == ACKNOWLEDGED


async def test_silenced_instance_stays_visible_and_sends_nothing(db: _Db) -> None:
    await _add_rule(db)
    subscriber = await _alerts_subscriber(db)
    t0 = NOW
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), t0)
    t1 = t0 + timedelta(seconds=30)
    await _evaluate(db, _report(usage_idle=5.0, sequence=2), t1)
    instance = await _only_instance(db)
    _drain_jobs()
    _envelopes(subscriber)
    deliveries_before = await _count(db, NotificationDelivery)

    t2 = t1 + timedelta(seconds=30)
    until = t2 + timedelta(hours=1)
    async with db.factory() as session:
        read = await alerting.silence(
            session,
            instance.id,
            until,
            "maintenance window",
            db.user_id,
            now=t2,
        )
        await session.commit()
    assert read.state == FIRING
    assert read.silenced_until == until
    assert read.silence_reason == "maintenance window"
    assert read.value == 95.0
    events = await _rows(db, AlertEvent)
    assert events[-1].event_type == EVENT_SILENCED
    assert events[-1].actor == db.user_id
    assert events[-1].value is None
    envelopes = _envelopes(subscriber)
    assert [envelope.type for envelope in envelopes] == ["alert.state", "alert.event"]
    assert envelopes[1].data["event_type"] == EVENT_SILENCED

    t3 = t2 + timedelta(seconds=30)
    transitions = await _evaluate(db, _report(usage_idle=1.0, sequence=3), t3)
    assert transitions == []
    assert await _count(db, NotificationDelivery) == deliveries_before
    assert _drain_jobs() == []
    silenced = await _only_instance(db)
    assert silenced.state == FIRING
    assert silenced.silenced_until == until

    async with db.factory() as session:
        listed = await alerting.list_alerts(session)
    assert [row.instance.id for row in listed] == [instance.id]
    assert listed[0].instance.silenced_until == until


async def test_a_rule_without_channels_produces_no_delivery_row(db: _Db) -> None:
    await _add_rule(db, name="Silent CPU", channels=[], channel_config=None)
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW)
    await _evaluate(db, _report(usage_idle=5.0, sequence=2), NOW + timedelta(seconds=30))
    instance = await _only_instance(db)
    assert instance.state == FIRING
    assert [(e.event_type) for e in await _rows(db, AlertEvent)] == [EVENT_FIRING]
    assert await _count(db, NotificationDelivery) == 0
    assert _drain_jobs() == []


# ------------------------------------------------------------------- operator errors


async def test_operator_actions_follow_the_error_contract(db: _Db) -> None:
    rule = await _add_rule(db)
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW)
    await _evaluate(db, _report(usage_idle=5.0, sequence=2), NOW + timedelta(seconds=30))
    instance = await _only_instance(db)

    async with db.factory() as session:
        for action in ("acknowledge", "resolve", "silence"):
            with pytest.raises(AppError) as excinfo:
                if action == "acknowledge":
                    await alerting.acknowledge(session, 987_654, db.user_id)
                elif action == "resolve":
                    await alerting.resolve(session, 987_654, db.user_id)
                else:
                    await alerting.silence(
                        session, 987_654, NOW + timedelta(hours=1), "why", db.user_id
                    )
            error = excinfo.value
            assert error.code == ErrorCode.not_found
            assert error.status_code == 404
            assert error.details == {"alert_id": 987_654}

        with pytest.raises(AppError) as excinfo:
            await alerting.silence(
                session,
                instance.id,
                NOW - timedelta(seconds=1),
                "too late",
                db.user_id,
                now=NOW,
            )
        error = excinfo.value
        assert error.code == ErrorCode.validation_error
        assert error.status_code == 422
        assert error.details == {"fields": {"until": "until must be in the future"}}

        with pytest.raises(AppError) as excinfo:
            await alerting.silence(
                session, instance.id, NOW + timedelta(hours=1), "   ", db.user_id, now=NOW
            )
        assert excinfo.value.details == {"fields": {"reason": "reason must not be blank"}}

        with pytest.raises(AppError) as excinfo:
            await alerting.silence(
                session,
                instance.id,
                NOW + timedelta(hours=1),
                "r" * 501,
                db.user_id,
                now=NOW,
            )
        assert "reason" in excinfo.value.details["fields"]

        with pytest.raises(AppError) as excinfo:
            await alerting.acknowledge(session, instance.id, db.user_id, note="n" * 1_001)
        assert excinfo.value.code == ErrorCode.validation_error
        assert "note" in excinfo.value.details["fields"]

        resolved = await alerting.resolve(session, instance.id, db.user_id, now=NOW)
        await session.commit()
    assert resolved.state == RESOLVED
    assert resolved.value is None
    assert resolved.resolved_at == NOW

    async with db.factory() as session:
        for action in ("acknowledge", "resolve"):
            with pytest.raises(AppError) as excinfo:
                if action == "acknowledge":
                    await alerting.acknowledge(session, instance.id, db.user_id)
                else:
                    await alerting.resolve(session, instance.id, db.user_id)
            assert excinfo.value.code == ErrorCode.conflict
            assert excinfo.value.status_code == 409
        with pytest.raises(AppError) as excinfo:
            await alerting.silence(
                session, instance.id, NOW + timedelta(hours=1), "why", db.user_id, now=NOW
            )
        assert excinfo.value.code == ErrorCode.conflict
        assert excinfo.value.status_code == 409

        with pytest.raises(AppError) as excinfo:
            await alerting.update_rule(session, 424_242, AlertRuleUpdate(threshold=50.0))
        assert excinfo.value.code == ErrorCode.not_found
        assert excinfo.value.details == {"rule_id": 424_242}
        with pytest.raises(AppError) as excinfo:
            await alerting.put_override(
                session, 424_242, db.host_id, AlertRuleOverridePut(threshold=50.0)
            )
        assert excinfo.value.details == {"rule_id": 424_242}
        with pytest.raises(AppError) as excinfo:
            await alerting.put_override(
                session, rule.id, UNKNOWN_HOST_ID, AlertRuleOverridePut(threshold=50.0)
            )
        assert excinfo.value.code == ErrorCode.not_found
        assert excinfo.value.status_code == 404
        assert excinfo.value.details == {"host_id": UNKNOWN_HOST_ID}


async def test_transition_refuses_illegal_moves_and_is_idempotent(db: _Db) -> None:
    await _add_rule(db)
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW)
    instance = await _only_instance(db)
    assert instance.state == PENDING

    async with db.factory() as session:
        row = await session.get(AlertInstance, instance.id)
        assert row is not None

        with pytest.raises(AppError) as excinfo:
            await alerting.transition(session, row, "bogus")
        assert excinfo.value.code == ErrorCode.validation_error
        assert excinfo.value.status_code == 422

        # pending -> firing is the one promotion evaluation may make.
        promoted = await alerting.transition(session, row, FIRING, value=95.0, now=NOW)
        await session.commit()
    assert promoted.state == FIRING
    assert [(e.event_type, e.value) for e in await _rows(db, AlertEvent)] == [(EVENT_FIRING, 95.0)]

    # firing -> firing is a no-op: no second event and no timestamp moved.
    async with db.factory() as session:
        row = await session.get(AlertInstance, instance.id)
        assert row is not None
        again = await alerting.transition(session, row, FIRING, now=NOW + timedelta(seconds=5))
        with pytest.raises(AppError) as excinfo:
            await alerting.transition(session, row, PENDING, now=NOW + timedelta(seconds=5))
        assert excinfo.value.code == ErrorCode.conflict
        assert excinfo.value.status_code == 409
        await session.commit()
    assert again.state == FIRING
    assert await _count(db, AlertEvent) == 1

    # An acknowledged alert cannot be pushed back to firing by a re-evaluation.
    async with db.factory() as session:
        row = await session.get(AlertInstance, instance.id)
        assert row is not None
        await alerting.transition(
            session,
            row,
            ACKNOWLEDGED,
            actor=db.user_id,
            value=95.0,
            now=NOW + timedelta(seconds=10),
        )
        await session.commit()
    async with db.factory() as session:
        row = await session.get(AlertInstance, instance.id)
        assert row is not None
        with pytest.raises(AppError) as excinfo:
            await alerting.transition(session, row, FIRING, now=NOW + timedelta(seconds=15))
        assert excinfo.value.code == ErrorCode.conflict
        assert excinfo.value.status_code == 409


# ------------------------------------------------------------------ manual resolve


async def test_manual_resolve_resets_the_rule_state_so_the_next_breach_counts_from_zero(
    db: _Db,
) -> None:
    """A closed incident is not re-fired from the count that opened it (plan 0.4.6)."""
    await _add_rule(db, consecutive_breaches=2)
    t0 = NOW
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), t0)
    t1 = t0 + timedelta(seconds=30)
    await _evaluate(db, _report(usage_idle=5.0, sequence=2), t1)
    instance = await _only_instance(db)
    assert instance.state == FIRING
    _drain_jobs()
    state = await _state_row(db)
    assert (state.state, state.breach_count, state.last_value) == (FIRING, 2, 95.0)

    t2 = t1 + timedelta(seconds=30)
    async with db.factory() as session:
        resolved = await alerting.resolve(session, instance.id, db.user_id, now=t2)
        await session.commit()
    assert resolved.state == RESOLVED
    assert resolved.resolved_at == t2
    state = await _state_row(db)
    assert (state.state, state.breach_count, state.last_value) == (RESOLVED, 0, 95.0)

    # The rule is still breaching, but the operator closed the incident: the next
    # report is breach one of a fresh sequence, so it opens a pending instance
    # rather than a firing one with no new breach behind it.
    t3 = t2 + timedelta(seconds=30)
    transitions = await _evaluate(db, _report(usage_idle=4.0, sequence=3), t3)
    assert [(t.from_state, t.to_state, t.event_type) for t in transitions] == [
        (None, PENDING, None)
    ]
    instances = await _rows(db, AlertInstance)
    assert len(instances) == 2
    reopened = next(row for row in instances if row.id != instance.id)
    assert (reopened.state, reopened.started_at, reopened.resolved_at) == (PENDING, t3, None)
    state = await _state_row(db)
    assert (state.state, state.breach_count, state.last_value) == (PENDING, 1, 96.0)

    t4 = t3 + timedelta(seconds=30)
    transitions = await _evaluate(db, _report(usage_idle=4.0, sequence=4), t4)
    assert [(t.from_state, t.to_state, t.event_type) for t in transitions] == [
        (PENDING, FIRING, EVENT_FIRING)
    ]
    state = await _state_row(db)
    assert (state.state, state.breach_count, state.last_value) == (FIRING, 2, 96.0)


async def test_manual_resolve_leaves_an_absent_state_row_absent(db: _Db) -> None:
    """An instance that never had a state row does not gain one from a manual resolve."""
    rule = await _add_rule(db)
    async with db.factory() as session:
        instance = AlertInstance(
            host_id=db.host_id,
            rule_id=rule.id,
            target="",
            state=FIRING,
            severity="critical",
            started_at=NOW,
        )
        session.add(instance)
        await session.commit()
    assert await _count(db, AlertRuleState) == 0

    async with db.factory() as session:
        resolved = await alerting.resolve(
            session, instance.id, db.user_id, now=NOW + timedelta(seconds=30)
        )
        await session.commit()
    assert resolved.state == RESOLVED
    assert await _count(db, AlertRuleState) == 0
    events = await _rows(db, AlertEvent)
    assert [(e.event_type, e.value, e.actor) for e in events] == [
        (EVENT_RESOLVED, None, db.user_id)
    ]


# ------------------------------------------------------------------------- overrides


async def test_override_enabled_false_skips_the_host_and_leaves_open_instances(db: _Db) -> None:
    rule = await _add_rule(db)
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW)
    await _evaluate(db, _report(usage_idle=5.0, sequence=2), NOW + timedelta(seconds=30))
    state = await _state_row(db)
    evaluated_at = state.last_evaluated_at
    assert evaluated_at == NOW + timedelta(seconds=30)

    async with db.factory() as session:
        override = await alerting.put_override(
            session, rule.id, db.host_id, AlertRuleOverridePut(enabled=False)
        )
        await session.commit()
    assert override.enabled is False

    transitions = await _evaluate(
        db, _report(usage_idle=95.0, sequence=3), NOW + timedelta(minutes=1)
    )
    assert transitions == []
    instance = await _only_instance(db)
    assert instance.state == FIRING
    assert instance.resolved_at is None
    assert (await _state_row(db)).last_evaluated_at == evaluated_at
    assert await _count(db, AlertEvent) == 1


async def test_override_enabled_true_runs_a_rule_that_is_off_globally(db: _Db) -> None:
    rule = await _add_rule(db, enabled=False)
    # Off for every host that does not override it: a breaching report is not
    # even scored for this host.
    assert await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW) == []
    assert await _count(db, AlertRuleState) == 0

    async with db.factory() as session:
        override = await alerting.put_override(
            session, rule.id, db.host_id, AlertRuleOverridePut(enabled=True)
        )
        await session.commit()
    assert override.enabled is True

    # The override replaces the rule's own flag for this host (plan 0.4.6), so
    # the next two breaching reports count and fire.
    first = await _evaluate(db, _report(usage_idle=5.0, sequence=2), NOW + timedelta(seconds=30))
    assert [(t.from_state, t.to_state) for t in first] == [(None, PENDING)]
    second = await _evaluate(db, _report(usage_idle=5.0, sequence=3), NOW + timedelta(seconds=60))
    assert [(t.from_state, t.to_state) for t in second] == [(PENDING, FIRING)]
    instance = await _only_instance(db)
    assert instance.state == FIRING
    assert instance.severity == "critical"
    state = await _state_row(db)
    assert (state.state, state.breach_count, state.last_value) == (FIRING, 2, 95.0)


async def test_override_threshold_and_breach_count_are_used(db: _Db) -> None:
    rule = await _add_rule(db)
    async with db.factory() as session:
        await alerting.put_override(
            session,
            rule.id,
            db.host_id,
            AlertRuleOverridePut(threshold=50.0, consecutive_breaches=1),
        )
        await session.commit()

    transitions = await _evaluate(db, _report(usage_idle=40.0, sequence=1), NOW)
    assert len(transitions) == 1
    # 60 % CPU breaches the override's 50 % threshold and its single-breach
    # count, where the rule's own 90 % and 2 breaches would not have fired.
    assert (transitions[0].from_state, transitions[0].to_state) == (None, FIRING)
    assert transitions[0].value == 60.0
    state = await _state_row(db)
    assert (state.state, state.breach_count, state.last_value) == (FIRING, 1, 60.0)
    instance = await _only_instance(db)
    assert instance.state == FIRING
    assert instance.started_at == NOW
    jobs = _drain_jobs()
    assert sorted(job.event_type for job in jobs) == ["firing", "firing"]


async def test_load_rules_carries_only_the_evaluated_hosts_overrides(db: _Db) -> None:
    """The selectin companion transfers the judged hosts' overrides, not the fleet's."""
    rule = await _add_rule(db)
    other_host = await _add_host(db, "web-2")
    async with db.factory() as session:
        await alerting.put_override(
            session, rule.id, db.host_id, AlertRuleOverridePut(threshold=80.0)
        )
        await alerting.put_override(
            session, rule.id, other_host, AlertRuleOverridePut(threshold=70.0)
        )
        await session.commit()

    async with db.factory() as session:
        log = _SqlLog(db.engine)
        try:
            rules = await alerting._load_rules(session, [db.host_id])
        finally:
            log.close()
        loaded = rules[rule.id]
        assert [(row.host_id, row.threshold) for row in loaded.overrides] == [(db.host_id, 80.0)]
        override_selects = [
            statement for statement in log.statements if "FROM alert_rule_overrides" in statement
        ]
        assert len(override_selects) == 1
        assert "alert_rule_overrides.host_id IN" in override_selects[0]

        # One session re-uses the identity-mapped rule row, so a second load for
        # another host has to replace the loaded collection rather than keep the
        # first load's override.
        again = await alerting._load_rules(session, [other_host])
        assert [(row.host_id, row.threshold) for row in again[rule.id].overrides] == [
            (other_host, 70.0)
        ]
        both = await alerting._load_rules(session, [db.host_id, other_host])
        assert sorted((row.host_id, row.threshold) for row in both[rule.id].overrides) == sorted(
            [(db.host_id, 80.0), (other_host, 70.0)]
        )

    # The rules list is not scoped to an evaluation and still carries every override.
    async with db.factory() as session:
        listed = await alerting.list_rules(session)
    assert [row.host_id for row in listed[0].overrides] == sorted([db.host_id, other_host])


async def test_process_rule_override_selects_the_watched_unit(db: _Db) -> None:
    rule = await _add_rule(
        db,
        name="Nginx running",
        metric="process.present",
        comparison="absent",
        threshold=None,
        target="nginx",
        consecutive_breaches=2,
    )
    async with db.factory() as session:
        await alerting.put_override(
            session, rule.id, db.host_id, AlertRuleOverridePut(target="nginx.service")
        )
        await session.commit()

    # The rule's own target is running, but the override watches the unit.
    down = _report(
        sequence=1,
        processes=[ProcessInfo(pid=21, name="nginx")],
        units=[SystemdUnit(name="nginx.service", active_state="inactive")],
    )
    transitions = await _evaluate(db, down, NOW)
    assert (transitions[0].to_state, transitions[0].target, transitions[0].value) == (
        PENDING,
        "nginx.service",
        0.0,
    )
    assert [row.target for row in await _rows(db, AlertRuleState)] == ["nginx.service"]

    transitions = await _evaluate(db, down, NOW + timedelta(seconds=30))
    assert (transitions[0].from_state, transitions[0].to_state, transitions[0].event_type) == (
        PENDING,
        FIRING,
        EVENT_FIRING,
    )
    instance = await _only_instance(db)
    assert (instance.target, instance.state) == ("nginx.service", FIRING)
    jobs = _drain_jobs()
    assert all(job.rule.target == "nginx.service" for job in jobs)

    up = _report(
        sequence=2,
        processes=[ProcessInfo(pid=21, name="nginx")],
        units=[SystemdUnit(name="nginx.service", active_state="active")],
    )
    transitions = await _evaluate(db, up, NOW + timedelta(minutes=1))
    assert (transitions[0].from_state, transitions[0].to_state) == (FIRING, RESOLVED)
    assert (await _only_instance(db)).state == RESOLVED
    evaluated_at = (await _state_row(db)).last_evaluated_at
    assert (await _state_row(db)).breach_count == 0

    # An override with a blank target leaves the rule unevaluable: it is skipped
    # and nothing it left behind is touched.
    async with db.factory() as session:
        await alerting.put_override(session, rule.id, db.host_id, AlertRuleOverridePut(target=""))
        await session.commit()
    assert await _evaluate(db, down, NOW + timedelta(minutes=2)) == []
    assert (await _state_row(db)).last_evaluated_at == evaluated_at
    assert await _count(db, AlertInstance) == 1


# ----------------------------------------------------------------------------- disks


async def test_disk_rule_opens_one_instance_per_mount_and_resolves_a_vanished_mount(
    db: _Db,
) -> None:
    await _add_rule(
        db,
        name="Disk full",
        metric="disk.used_percent",
        threshold=85.0,
        consecutive_breaches=2,
        target="",
    )

    first = _report(
        sequence=1,
        disks=[
            _disk("/data", 90.0),
            _disk("/var", 95.0),
            _disk("/run", 99.0, fstype="tmpfs"),
        ],
    )
    transitions = await _evaluate(db, first, NOW)
    assert sorted((t.target, t.to_state, t.value) for t in transitions) == [
        ("/data", PENDING, 90.0),
        ("/var", PENDING, 95.0),
    ]
    states = await _rows(db, AlertRuleState)
    assert sorted(row.target for row in states) == ["/data", "/var"]
    assert await _count(db, AlertInstance) == 2

    second = _report(
        sequence=2,
        disks=[
            _disk("/data", 90.0),
            _disk("/var", 96.0),
            _disk("/run", 99.0, fstype="tmpfs"),
        ],
    )
    transitions = await _evaluate(db, second, NOW + timedelta(seconds=30))
    assert sorted((t.target, t.from_state, t.to_state, t.value) for t in transitions) == [
        ("/data", PENDING, FIRING, 90.0),
        ("/var", PENDING, FIRING, 96.0),
    ]
    instances = await _rows(db, AlertInstance)
    assert sorted(row.target for row in instances) == ["/data", "/var"]
    assert all(row.state == FIRING for row in instances)
    _drain_jobs()

    # /var is no longer mounted: its target is unobserved, which is a recovery.
    third = _report(sequence=3, disks=[_disk("/data", 91.0)])
    transitions = await _evaluate(db, third, NOW + timedelta(minutes=1))
    assert [(t.target, t.from_state, t.to_state, t.event_type) for t in transitions] == [
        ("/var", FIRING, RESOLVED, EVENT_RESOLVED)
    ]
    by_target = {row.target: row for row in await _rows(db, AlertInstance)}
    assert by_target["/data"].state == FIRING
    assert by_target["/var"].state == RESOLVED
    assert by_target["/var"].resolved_at == NOW + timedelta(minutes=1)
    _drain_jobs()

    # Each mount carries its own count (plan 0.4.6): /data breached all three reports,
    # while /var recovered on the third and its state row was reset to 0, so the
    # resolved instance reports no count rather than that reset 0.
    async with db.factory() as session:
        listed = await alerting.list_alerts(session)
    assert {row.instance.target: row.instance.breach_count for row in listed} == {
        "/data": 3,
        "/var": None,
    }


# ----------------------------------------------------------------------------- sweep


async def test_sweep_is_idempotent_for_unchanged_values(db: _Db) -> None:
    await _add_rule(db, name="Slow burn", threshold=90.0, consecutive_breaches=3)
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW)
    state = await _state_row(db)
    assert (state.state, state.breach_count, state.last_value) == (PENDING, 1, 95.0)

    later = NOW + timedelta(seconds=15)
    assert await _sweep(db, later) == []
    state = await _state_row(db)
    assert (state.state, state.breach_count, state.last_value) == (PENDING, 1, 95.0)
    # An unchanged re-evaluation writes nothing (plan 0.3.2): the stamp stays at
    # the last evaluation that changed the row.
    assert state.last_evaluated_at == NOW
    assert await _count(db, AlertEvent) == 0
    assert await _count(db, NotificationDelivery) == 0
    assert _drain_jobs() == []
    instance = await _only_instance(db)
    assert instance.state == PENDING


async def test_an_unchanged_sweep_issues_no_update_to_alert_rule_state(db: _Db) -> None:
    """The 15-second sweep is a read-only pass over a fleet whose values did not change."""
    await _add_rule(db, name="Slow burn", threshold=90.0, consecutive_breaches=3)
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW)

    log = _SqlLog(db.engine)
    try:
        assert await _sweep(db, NOW + timedelta(seconds=15)) == []
    finally:
        log.close()

    assert log.updates_of("alert_rule_state") == []
    state = await _state_row(db)
    assert (state.state, state.breach_count, state.last_value) == (PENDING, 1, 95.0)
    assert state.last_evaluated_at == NOW


async def test_a_multi_target_evaluation_updates_its_state_rows_in_one_statement(db: _Db) -> None:
    """A disk rule breaching on two mounts costs one batched UPDATE, not two."""
    await _add_rule(
        db,
        name="Disk full",
        metric="disk.used_percent",
        threshold=85.0,
        consecutive_breaches=3,
        channels=[],
        channel_config=None,
    )
    first = _report(sequence=1, disks=[_disk("/data", 90.0), _disk("/var", 95.0)])
    await _evaluate(db, first, NOW)

    log = _SqlLog(db.engine)
    try:
        second = _report(sequence=2, disks=[_disk("/data", 91.0), _disk("/var", 96.0)])
        assert await _evaluate(db, second, NOW + timedelta(seconds=30)) == []
    finally:
        log.close()

    assert len(log.updates_of("alert_rule_state")) == 1
    states = await _rows(db, AlertRuleState)
    assert {row.target: (row.state, row.breach_count, row.last_value) for row in states} == {
        "/data": (PENDING, 2, 91.0),
        "/var": (PENDING, 2, 96.0),
    }


async def test_sweep_promotes_a_pending_instance_when_the_rule_needs_fewer_breaches(
    db: _Db,
) -> None:
    rule = await _add_rule(db, name="Slow burn", threshold=90.0, consecutive_breaches=3)
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW)
    await _evaluate(db, _report(usage_idle=5.0, sequence=2), NOW + timedelta(seconds=30))
    state = await _state_row(db)
    assert (state.state, state.breach_count) == (PENDING, 2)
    instance = await _only_instance(db)
    assert instance.state == PENDING

    async with db.factory() as session:
        await alerting.update_rule(session, rule.id, AlertRuleUpdate(consecutive_breaches=2))
        await session.commit()

    taken = await _sweep(db, NOW + timedelta(seconds=45))
    assert [(t.from_state, t.to_state, t.event_type, t.value) for t in taken] == [
        (PENDING, FIRING, EVENT_FIRING, 95.0)
    ]
    assert (await _only_instance(db)).state == FIRING
    state = await _state_row(db)
    assert (state.state, state.breach_count) == (FIRING, 2)
    events = await _rows(db, AlertEvent)
    assert [(e.event_type, e.value) for e in events] == [(EVENT_FIRING, 95.0)]
    jobs = _drain_jobs()
    assert sorted(job.event_type for job in jobs) == ["firing", "firing"]


async def test_sweep_resolves_an_open_instance_when_the_threshold_rises(db: _Db) -> None:
    rule = await _add_rule(db, threshold=90.0, consecutive_breaches=1)
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW)
    assert (await _only_instance(db)).state == FIRING
    _drain_jobs()

    async with db.factory() as session:
        await alerting.update_rule(session, rule.id, AlertRuleUpdate(threshold=99.0))
        await session.commit()

    later = NOW + timedelta(seconds=15)
    taken = await _sweep(db, later)
    assert [(t.from_state, t.to_state, t.event_type, t.value) for t in taken] == [
        (FIRING, RESOLVED, EVENT_RESOLVED, 95.0)
    ]
    instance = await _only_instance(db)
    assert instance.state == RESOLVED
    assert instance.resolved_at == later
    state = await _state_row(db)
    assert (state.state, state.breach_count, state.last_value) == (RESOLVED, 0, 95.0)
    jobs = _drain_jobs()
    assert sorted(job.event_type for job in jobs) == ["resolved", "resolved"]


async def test_sweep_opens_a_pending_instance_when_a_lowered_threshold_now_breaches(
    db: _Db,
) -> None:
    rule = await _add_rule(db, threshold=99.0, consecutive_breaches=2)
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW)
    assert await _count(db, AlertInstance) == 0
    state = await _state_row(db)
    assert (state.state, state.breach_count, state.last_value) == (RESOLVED, 0, 95.0)

    async with db.factory() as session:
        await alerting.update_rule(session, rule.id, AlertRuleUpdate(threshold=90.0))
        await session.commit()

    later = NOW + timedelta(seconds=15)
    taken = await _sweep(db, later)
    assert [(t.from_state, t.to_state, t.event_type, t.value) for t in taken] == [
        (None, PENDING, None, 95.0)
    ]
    instance = await _only_instance(db)
    assert instance.state == PENDING
    assert instance.started_at == later
    state = await _state_row(db)
    # The sweep counts no breach of its own.
    assert (state.state, state.breach_count) == (PENDING, 0)
    assert state.last_evaluated_at == later
    assert await _count(db, AlertEvent) == 0
    assert _drain_jobs() == []


async def test_sweep_skips_a_host_silent_for_more_than_three_report_intervals(db: _Db) -> None:
    rule = await _add_rule(db, threshold=90.0, consecutive_breaches=1)
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW)
    assert (await _only_instance(db)).state == FIRING
    _drain_jobs()
    await _set_last_report(db, NOW)
    async with db.factory() as session:
        await alerting.update_rule(session, rule.id, AlertRuleUpdate(threshold=99.0))
        await session.commit()

    # Never-reported host with a breaching stored value must be skipped too.
    silent_host = await _add_host(db, "quiet-host", last_report_at=None)
    async with db.factory() as session:
        session.add(
            AlertRuleState(
                host_id=silent_host,
                rule_id=rule.id,
                target="",
                breach_count=1,
                state=PENDING,
                last_value=95.0,
                last_evaluated_at=NOW,
            )
        )
        await session.commit()

    # 91 s at a 30 s interval is past three intervals; 90 s or less is swept.
    assert await _sweep(db, NOW + timedelta(seconds=91)) == []
    instance = await _only_instance(db)
    assert instance.state == FIRING
    state = await _state_row(db, db.host_id)
    assert state.last_evaluated_at == NOW
    assert (state.state, state.breach_count) == (FIRING, 1)
    quiet = next(row for row in await _rows(db, AlertRuleState) if row.host_id == silent_host)
    assert (quiet.state, quiet.last_evaluated_at) == (PENDING, NOW)
    assert await _count(db, AlertInstance) == 1


async def test_sweep_covers_a_host_within_three_report_intervals(db: _Db) -> None:
    rule = await _add_rule(db, threshold=90.0, consecutive_breaches=1)
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW)
    _drain_jobs()
    await _set_last_report(db, NOW)
    async with db.factory() as session:
        await alerting.update_rule(session, rule.id, AlertRuleUpdate(threshold=99.0))
        await session.commit()

    taken = await _sweep(db, NOW + timedelta(seconds=89))
    assert [(t.from_state, t.to_state) for t in taken] == [(FIRING, RESOLVED)]
    assert (await _only_instance(db)).state == RESOLVED
    assert (await _state_row(db)).last_evaluated_at == NOW + timedelta(seconds=89)


async def test_sweep_skips_a_host_whose_evaluation_is_in_flight(db: _Db) -> None:
    rule = await _add_rule(db, threshold=90.0, consecutive_breaches=1)
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW)
    _drain_jobs()
    await _set_last_report(db, NOW)
    async with db.factory() as session:
        await alerting.update_rule(session, rule.id, AlertRuleUpdate(threshold=99.0))
        await session.commit()

    alerting._in_flight.add(db.host_id)
    later = NOW + timedelta(seconds=15)
    try:
        assert await _sweep(db, later) == []
        assert (await _only_instance(db)).state == FIRING
        assert (await _state_row(db)).last_evaluated_at == NOW
    finally:
        alerting.reset_alerting()

    taken = await _sweep(db, later)
    assert [(t.from_state, t.to_state) for t in taken] == [(FIRING, RESOLVED)]
    assert (await _only_instance(db)).state == RESOLVED


async def test_sweep_leaves_a_disabled_rules_instances_alone(db: _Db) -> None:
    rule = await _add_rule(db, threshold=90.0, consecutive_breaches=1)
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW)
    _drain_jobs()
    await _set_last_report(db, NOW)
    async with db.factory() as session:
        await alerting.update_rule(session, rule.id, AlertRuleUpdate(threshold=99.0, enabled=False))
        await session.commit()

    assert await _sweep(db, NOW + timedelta(seconds=15)) == []
    instance = await _only_instance(db)
    assert instance.state == FIRING
    assert instance.resolved_at is None
    assert (await _state_row(db)).last_evaluated_at == NOW


async def test_sweep_commits_each_batch_over_the_due_hosts(
    db: _Db, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Due hosts are judged in bounded batches, and each batch commits on its own."""
    rule = await _add_rule(
        db, threshold=90.0, consecutive_breaches=1, channels=[], channel_config=None
    )
    other_host = await _add_host(db, "web-2")
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW)
    await _evaluate(db, _report(usage_idle=5.0, sequence=2), NOW, host_id=other_host)
    assert sorted(row.host_id for row in await _rows(db, AlertInstance)) == sorted(
        [db.host_id, other_host]
    )
    assert {row.state for row in await _rows(db, AlertInstance)} == {FIRING}

    async with db.factory() as session:
        await alerting.update_rule(session, rule.id, AlertRuleUpdate(threshold=99.0))
        await session.commit()

    monkeypatch.setattr(alerting, "SWEEP_BATCH_SIZE", 1)
    later = NOW + timedelta(seconds=15)
    log = _SqlLog(db.engine)
    try:
        async with db.factory() as session:
            transitions = await alerting.sweep(session, now=later)
    finally:
        log.close()

    assert sorted((t.host_id, t.from_state, t.to_state) for t in transitions) == sorted(
        [(db.host_id, FIRING, RESOLVED), (other_host, FIRING, RESOLVED)]
    )
    assert log.commits == 2
    instances = await _rows(db, AlertInstance)
    assert {row.state for row in instances} == {RESOLVED}
    assert {row.resolved_at for row in instances} == {later}
    states = await _rows(db, AlertRuleState)
    assert {(row.host_id, row.state, row.breach_count) for row in states} == {
        (db.host_id, RESOLVED, 0),
        (other_host, RESOLVED, 0),
    }


async def test_sweep_persists_its_transition_without_a_caller_commit(db: _Db) -> None:
    """The sweep's own batch commit is what makes its transition durable."""
    rule = await _add_rule(
        db, threshold=90.0, consecutive_breaches=1, channels=[], channel_config=None
    )
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW)
    async with db.factory() as session:
        await alerting.update_rule(session, rule.id, AlertRuleUpdate(threshold=99.0))
        await session.commit()

    later = NOW + timedelta(seconds=15)
    async with db.factory() as session:
        transitions = await alerting.sweep(session, now=later)
    assert [(t.from_state, t.to_state) for t in transitions] == [(FIRING, RESOLVED)]

    # The session closed without a commit from the caller: the sweep's batch
    # commit is what made the transition durable.
    instance = await _only_instance(db)
    assert (instance.state, instance.resolved_at) == (RESOLVED, later)
    events = await _rows(db, AlertEvent)
    assert sorted(event.event_type for event in events) == [EVENT_FIRING, EVENT_RESOLVED]
    assert {event.value for event in events} == {95.0}
    state = await _state_row(db)
    assert (state.state, state.breach_count) == (RESOLVED, 0)


# ------------------------------------------------------------------------- rule CRUD


async def test_rule_create_list_and_update(db: _Db) -> None:
    async with db.factory() as session:
        created = await alerting.create_rule(
            session,
            AlertRuleCreate(
                name="High CPU",
                metric="cpu.usage_total",
                comparison="gt",
                threshold=90.0,
                unit="%",
                channels=["email"],
                channel_config={"recipients": [RECIPIENT]},
            ),
        )
        await session.commit()
    assert created.name == "High CPU"
    assert created.metric == "cpu.usage_total"
    assert created.comparison == "gt"
    assert created.threshold == 90.0
    assert created.unit == "%"
    assert created.target == ""
    assert created.consecutive_breaches == 2
    assert created.severity == "critical"
    assert created.channels == ["email"]
    assert created.channel_config is not None
    assert created.channel_config.recipients == [RECIPIENT]
    assert created.repeat_interval_seconds == 3600
    assert created.enabled is True

    async with db.factory() as session:
        with pytest.raises(AppError) as excinfo:
            await alerting.create_rule(
                session,
                AlertRuleCreate(
                    name="High CPU",
                    metric="cpu.usage_total",
                    comparison="gt",
                    threshold=50.0,
                ),
            )
        assert excinfo.value.code == ErrorCode.conflict
        assert excinfo.value.status_code == 409
        assert excinfo.value.details == {"name": "High CPU"}

    async with db.factory() as session:
        listed = await alerting.list_rules(session)
    assert [row.rule.id for row in listed] == [created.id]
    assert listed[0].overrides == []

    async with db.factory() as session:
        updated = await alerting.update_rule(session, created.id, AlertRuleUpdate(threshold=85.0))
        await session.commit()
    assert updated.threshold == 85.0
    assert updated.name == "High CPU"
    assert updated.consecutive_breaches == 2
    assert updated.channels == ["email"]

    # A patch that is legal alone but illegal on the stored rule is refused with
    # the merged rule's message and leaves the row untouched.
    async with db.factory() as session:
        with pytest.raises(AppError) as excinfo:
            await alerting.update_rule(session, created.id, AlertRuleUpdate(comparison="absent"))
        error = excinfo.value
        assert error.code == ErrorCode.validation_error
        assert error.status_code == 422
        assert set(error.details) == {"fields"}
        fields = error.details["fields"]
        assert set(fields) == {"body"}
        assert "comparison 'absent' applies only to the process.present metric" in fields["body"]

        with pytest.raises(AppError) as excinfo:
            await alerting.update_rule(session, created.id, AlertRuleUpdate(channel_config=None))
        fields = excinfo.value.details["fields"]
        assert set(fields) == {"body"}
        assert "channel_config.recipients is required" in fields["body"]
    async with db.factory() as session:
        stored = await alerting.list_rules(session)
    assert stored[0].rule.comparison == "gt"
    assert stored[0].rule.threshold == 85.0
    assert stored[0].rule.channels == ["email"]
    assert stored[0].rule.channel_config is not None
    assert stored[0].rule.channel_config.recipients == [RECIPIENT]

    # Supplying the channel list and clearing channel_config together is legal
    # once no channel needs the configuration any more.
    async with db.factory() as session:
        retargeted = await alerting.update_rule(
            session,
            created.id,
            AlertRuleUpdate(channels=["slack"], channel_config=None),
        )
        await session.commit()
    assert retargeted.channels == ["slack"]
    assert retargeted.channel_config is None
    assert retargeted.threshold == 85.0

    # A process rule cannot lose the target its comparison needs.
    process_rule = await _add_rule(
        db,
        name="Nginx running",
        metric="process.present",
        comparison="absent",
        threshold=None,
        target="nginx",
    )
    async with db.factory() as session:
        with pytest.raises(AppError) as excinfo:
            await alerting.update_rule(session, process_rule.id, AlertRuleUpdate(target=""))
        fields = excinfo.value.details["fields"]
        assert set(fields) == {"body"}
        assert "target is required when comparison is 'absent'" in fields["body"]

    # A name another rule holds is a conflict, and the rule keeps its own name.
    async with db.factory() as session:
        await alerting.create_rule(
            session,
            AlertRuleCreate(
                name="High Memory",
                metric="mem.used_percent",
                comparison="gt",
                threshold=95.0,
            ),
        )
        await session.commit()
        with pytest.raises(AppError) as excinfo:
            await alerting.update_rule(session, created.id, AlertRuleUpdate(name="High Memory"))
        assert excinfo.value.code == ErrorCode.conflict
        assert excinfo.value.status_code == 409
        assert excinfo.value.details == {"name": "High Memory"}
    async with db.factory() as session:
        unchanged = await alerting.list_rules(session)
    assert [row.rule.name for row in unchanged] == ["High CPU", "Nginx running", "High Memory"]
    assert next(row for row in unchanged if row.rule.id == process_rule.id).rule.target == "nginx"


async def test_override_upsert_writes_only_the_supplied_members(db: _Db) -> None:
    rule = await _add_rule(db)
    other_host = await _add_host(db, "web-2")

    async with db.factory() as session:
        first = await alerting.put_override(
            session,
            rule.id,
            db.host_id,
            AlertRuleOverridePut(threshold=80.0, consecutive_breaches=3),
        )
        await session.commit()
    assert first.rule_id == rule.id
    assert first.host_id == db.host_id
    assert (first.threshold, first.consecutive_breaches) == (80.0, 3)
    assert first.target is None
    assert first.enabled is None

    async with db.factory() as session:
        partial = await alerting.put_override(
            session, rule.id, db.host_id, AlertRuleOverridePut(threshold=70.0)
        )
        await session.commit()
    assert (partial.threshold, partial.consecutive_breaches) == (70.0, 3)
    assert partial.enabled is None

    async with db.factory() as session:
        cleared = await alerting.put_override(
            session,
            rule.id,
            db.host_id,
            AlertRuleOverridePut(threshold=None, enabled=False),
        )
        await session.commit()
    assert cleared.threshold is None
    assert cleared.enabled is False
    assert cleared.consecutive_breaches == 3
    assert cleared.target is None

    async with db.factory() as session:
        await alerting.put_override(
            session,
            rule.id,
            other_host,
            AlertRuleOverridePut(target="nginx.service"),
        )
        await session.commit()
        listed = await alerting.list_rules(session)
    overrides = listed[0].overrides
    assert [row.host_id for row in overrides] == sorted([db.host_id, other_host])
    by_host = {row.host_id: row for row in overrides}
    assert by_host[other_host].target == "nginx.service"
    assert by_host[other_host].threshold is None
    assert by_host[db.host_id].enabled is False


async def test_concurrent_override_puts_do_not_collide_on_the_composite_key(db: _Db) -> None:
    """Two PUTs for one ``(rule, host)`` at once: both succeed and one row holds both values.

    ``alert_rule_overrides`` is keyed on ``(rule_id, host_id)``, so a write that reads the
    row and then inserts loses the race: the loser's insert violates the primary key with
    SQLSTATE 23505, which nothing above maps and which would answer that request 500. The
    upsert claims the key with ``ON CONFLICT DO UPDATE`` instead. Each call here writes a
    different member, so the stored row carries both whichever call reached the table first.
    """
    rule = await _add_rule(db)
    # Both requests are in flight with their own session and connection before either
    # writes, so their inserts overlap the way two operators saving one override do.
    barrier = asyncio.Barrier(2)

    async def _put(payload: AlertRuleOverridePut) -> Any:
        async with db.factory() as session:
            await barrier.wait()
            override = await alerting.put_override(session, rule.id, db.host_id, payload)
            await session.commit()
            return override

    results = await asyncio.gather(
        _put(AlertRuleOverridePut(threshold=80.0)),
        _put(AlertRuleOverridePut(consecutive_breaches=3)),
    )

    assert [(row.rule_id, row.host_id) for row in results] == [(rule.id, db.host_id)] * 2
    rows = await _rows(db, AlertRuleOverride)
    assert len(rows) == 1
    stored = rows[0]
    assert (stored.rule_id, stored.host_id) == (rule.id, db.host_id)
    assert (stored.threshold, stored.consecutive_breaches) == (80.0, 3)
    assert (stored.target, stored.enabled) == (None, None)


# ----------------------------------------------------------------------- alert reads


async def test_list_alerts_filters_window_order_and_host_context(db: _Db) -> None:
    cpu_rule = await _add_rule(db, name="High CPU", consecutive_breaches=1)
    mem_rule = await _add_rule(
        db,
        name="High Memory",
        metric="mem.used_percent",
        threshold=95.0,
        consecutive_breaches=1,
    )
    t0 = NOW

    # One report breaching both rules opens two firing instances at the same
    # instant: the id is what makes their order total.
    await _evaluate(db, _report(usage_idle=5.0, used_percent=99.0, sequence=1), t0)
    # CPU recovers, memory keeps breaching.
    t1 = t0 + timedelta(minutes=5)
    await _evaluate(db, _report(usage_idle=90.0, used_percent=99.0, sequence=2), t1)
    # CPU breaches again as memory recovers: a third instance opens, started later.
    t2 = t0 + timedelta(minutes=20)
    await _evaluate(db, _report(usage_idle=5.0, used_percent=40.0, sequence=3), t2)

    instances = await _rows(db, AlertInstance)
    by_rule_and_time = {(row.rule_id, row.started_at): row for row in instances}
    cpu_first = by_rule_and_time[(cpu_rule.id, t0)]
    mem_instance = by_rule_and_time[(mem_rule.id, t0)]
    cpu_latest = by_rule_and_time[(cpu_rule.id, t2)]
    assert cpu_first.id < mem_instance.id
    assert (cpu_first.state, mem_instance.state, cpu_latest.state) == (
        RESOLVED,
        RESOLVED,
        FIRING,
    )
    assert cpu_first.resolved_at == t1
    assert mem_instance.resolved_at == t2
    _drain_jobs()

    async with db.factory() as session:
        everything = await alerting.list_alerts(session)
        firing_only = await alerting.list_alerts(session, state=FIRING)
        resolved_only = await alerting.list_alerts(session, state=RESOLVED)
        pending_only = await alerting.list_alerts(session, state=PENDING)
        other_host = await alerting.list_alerts(session, host_id=UNKNOWN_HOST_ID)
        before_window = await alerting.list_alerts(
            session,
            start=t0 - timedelta(hours=2),
            stop=t0 - timedelta(hours=1),
        )
        early_window = await alerting.list_alerts(
            session,
            start=t0 - timedelta(minutes=1),
            stop=t0 + timedelta(minutes=1),
        )
        up_to_early = await alerting.list_alerts(session, stop=t0 + timedelta(minutes=1))
        from_later = await alerting.list_alerts(session, start=t0 + timedelta(minutes=10))

    # Newest first, and the id breaks the tie between the two instances opened at t0.
    assert [row.instance.id for row in everything] == [
        cpu_latest.id,
        mem_instance.id,
        cpu_first.id,
    ]
    assert [row.instance.id for row in firing_only] == [cpu_latest.id]
    assert [row.instance.id for row in resolved_only] == [mem_instance.id, cpu_first.id]
    assert pending_only == []
    assert other_host == []
    assert before_window == []
    # Both t0 instances overlapped this window; the newest had not started yet.
    assert [row.instance.id for row in early_window] == [mem_instance.id, cpu_first.id]
    assert [row.instance.id for row in up_to_early] == [mem_instance.id, cpu_first.id]
    # An instance that opened before the window and was still open inside it.
    assert cpu_first.id not in {row.instance.id for row in from_later}
    assert [row.instance.id for row in from_later] == [cpu_latest.id, mem_instance.id]

    by_id = {row.instance.id: row for row in everything}
    assert by_id[cpu_latest.id].instance.value == 95.0
    # The open instance carries the count of the state row that leads to it.
    assert by_id[cpu_latest.id].instance.breach_count == 1
    # A resolved instance has no observed value to report (plan 0.7.2).
    assert by_id[cpu_first.id].instance.value is None
    assert by_id[mem_instance.id].instance.value is None
    # Nor a breach count: both were resolved by a recovery that reset their state
    # row to 0, and that 0 is not a count either instance held.
    assert by_id[cpu_first.id].instance.breach_count is None
    assert by_id[mem_instance.id].instance.breach_count is None
    assert by_id[cpu_first.id].instance.resolved_at == t1
    for row in everything:
        assert row.rule.id in {cpu_rule.id, mem_rule.id}
        assert row.host.id == db.host_id
        assert row.host.name == "web-1"
        assert row.host.labels == {"role": "web"}
        assert row.host.open_alerts == 1
    assert by_id[mem_instance.id].rule.name == "High Memory"
    assert by_id[cpu_first.id].rule.name == "High CPU"


# -------------------------------------------------------------------- in-flight guard


async def test_evaluation_is_skipped_while_the_host_is_in_flight(db: _Db) -> None:
    await _add_rule(db)
    alerting._in_flight.add(db.host_id)
    assert await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW) == []
    assert await _count(db, AlertInstance) == 0
    assert await _count(db, AlertRuleState) == 0

    alerting.reset_alerting()
    transitions = await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW)
    assert [t.to_state for t in transitions] == [PENDING]
    assert await _count(db, AlertInstance) == 1


# ------------------------------------------------------------------ absent-row paths


async def test_state_and_instance_queries_of_no_hosts_answer_empty(db: _Db) -> None:
    """Neither read is issued for no host: both answer an empty map."""
    async with db.factory() as session:
        assert await alerting._state_rows_for(session, []) == {}
        assert await alerting._open_instances_for(session, []) == {}


async def test_an_open_instance_without_a_state_row_reports_no_value_or_count(db: _Db) -> None:
    """An instance whose state row is absent carries neither member, never a zero."""
    rule = await _add_rule(db)
    async with db.factory() as session:
        instance = AlertInstance(
            host_id=db.host_id,
            rule_id=rule.id,
            target="",
            state=FIRING,
            severity="critical",
            started_at=NOW,
        )
        session.add(instance)
        await session.commit()
        instance_id = int(instance.id)

    async with db.factory() as session:
        stored = await session.get(AlertInstance, instance_id)
        assert stored is not None
        assert await alerting._stored_state(session, stored) is None
        assert await alerting._stored_value(session, stored) is None
        read = await alerting._instance_read(session, stored)
        assert (read.value, read.breach_count) == (None, None)

        listed = await alerting.list_alerts(session)
        assert [row.instance.id for row in listed] == [instance_id]
        assert (listed[0].instance.value, listed[0].instance.breach_count) == (None, None)


async def test_sweep_skips_a_state_row_whose_rule_is_gone(
    db: _Db, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A state row whose rule vanished under the sweep is left as it stands."""
    await _add_rule(db)
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW)
    state = await _state_row(db)
    assert (state.state, state.breach_count) == (PENDING, 1)

    async def _no_rules(session: Any, host_ids: Any) -> dict[int, Any]:
        del session, host_ids
        return {}

    monkeypatch.setattr(alerting, "_load_rules", _no_rules)
    assert await _sweep(db, NOW + timedelta(seconds=15)) == []
    state = await _state_row(db)
    assert (state.state, state.breach_count, state.last_evaluated_at) == (PENDING, 1, NOW)
    assert (await _only_instance(db)).state == PENDING
    assert await _count(db, AlertEvent) == 0


async def test_sweep_skips_a_process_rule_whose_override_blanks_the_target(db: _Db) -> None:
    """A process rule an override leaves unnamed is skipped, not resolved for nothing."""
    rule = await _add_rule(
        db,
        name="Nginx running",
        metric="process.present",
        comparison="absent",
        threshold=None,
        target="nginx",
        consecutive_breaches=2,
        channels=[],
        channel_config=None,
    )
    absent = _report(sequence=1, units=[SystemdUnit(name="nginx", active_state="inactive")])
    await _evaluate(db, absent, NOW)
    state = await _state_row(db)
    assert (state.target, state.state, state.breach_count) == ("nginx", PENDING, 1)

    async with db.factory() as session:
        await alerting.put_override(session, rule.id, db.host_id, AlertRuleOverridePut(target=""))
        await session.commit()

    assert await _sweep(db, NOW + timedelta(seconds=15)) == []
    state = await _state_row(db)
    assert (state.state, state.breach_count, state.last_evaluated_at) == (PENDING, 1, NOW)
    assert (await _only_instance(db)).state == PENDING


async def test_list_alerts_drops_an_instance_whose_rule_vanished_during_the_read(
    db: _Db, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An instance orphaned by a rule deleted mid-read is no longer an alert.

    The four statements of ``list_alerts`` run back to back inside the call, so the race
    is driven at the seam it is visible at: the rule read answers nothing for the rule.
    """
    await _add_rule(db)
    await _evaluate(db, _report(usage_idle=5.0, sequence=1), NOW)
    assert await _count(db, AlertInstance) == 1

    def _gone(cls: Any, value: Any) -> None:
        del cls, value

    monkeypatch.setattr(alerting.AlertRuleRead, "model_validate", classmethod(_gone))
    async with db.factory() as session:
        assert await alerting.list_alerts(session) == []


# ------------------------------------------------------- the synthetic host_down alert


async def test_get_or_create_host_down_rule_creates_once_and_reuses_the_row(db: _Db) -> None:
    async with db.factory() as session:
        first = await alerting.get_or_create_host_down_rule(session)
        await session.commit()
        rule_id = int(first.id)
        assert first.name == alerting.HOST_DOWN_RULE_NAME == "Host down"
        assert first.metric == alerting.HOST_DOWN_METRIC == "host.alive"
        assert first.comparison == "absent"
        assert first.threshold is None
        assert (first.unit, first.target) == ("", "")
        assert (first.consecutive_breaches, first.severity) == (1, "critical")
        assert list(first.channels) == ["email", "slack"]
        assert first.channel_config == {"recipients": ["ops@fleetview.local"]}
        assert (first.repeat_interval_seconds, first.enabled) == (3600, True)

    async with db.factory() as session:
        second = await alerting.get_or_create_host_down_rule(session)
        await session.commit()
    assert int(second.id) == rule_id
    assert await _count(db, AlertRule) == 1


async def test_host_down_opens_one_incident_and_host_up_resolves_it(db: _Db) -> None:
    subscriber = await _alerts_subscriber(db)
    opened_at = NOW - timedelta(seconds=10)

    async with db.factory() as session:
        host = await session.get(Host, db.host_id)
        assert host is not None
        first = await alerting.host_down(session, host, opened_at=opened_at, now=NOW)
        await session.commit()
    assert first is not None
    assert (first.from_state, first.to_state, first.event_type, first.value, first.target) == (
        None,
        FIRING,
        EVENT_FIRING,
        None,
        "",
    )

    instance = await _only_instance(db)
    assert (instance.id, instance.host_id, instance.target) == (first.instance_id, db.host_id, "")
    assert (instance.state, instance.severity) == (FIRING, "critical")
    # The incident starts at the backdated threshold instant the sweep opened it with, so
    # it matches the down interval the same savepoint wrote (plan 0.4.6, 0.10.2 row 9).
    assert instance.started_at == opened_at
    assert instance.resolved_at is None
    events = await _rows(db, AlertEvent)
    assert [(e.instance_id, e.event_type, e.value, e.actor, e.created_at) for e in events] == [
        (instance.id, EVENT_FIRING, None, None, NOW)
    ]
    deliveries = await _rows(db, NotificationDelivery)
    assert _channels(deliveries) == [("email", "queued"), ("slack", "queued")]
    assert {row.recipient for row in deliveries} == {"ops@fleetview.local", "slack"}
    jobs = _drain_jobs()
    assert sorted(job.channel for job in jobs) == ["email", "slack"]
    assert all(job.event_type == "firing" and job.value is None for job in jobs)
    assert all(job.rule.metric == "host.alive" for job in jobs)
    assert all(job.rule.comparison == "absent" for job in jobs)
    envelopes = _envelopes(subscriber)
    assert [envelope.type for envelope in envelopes] == ["alert.state", "alert.event"]
    assert envelopes[0].topic == "alerts"
    assert envelopes[0].data == {
        "instance_id": instance.id,
        "host_id": db.host_id,
        "rule_id": instance.rule_id,
        "state": FIRING,
        "severity": "critical",
    }
    assert envelopes[1].data == {
        "instance_id": instance.id,
        "host_id": db.host_id,
        "event_type": EVENT_FIRING,
        "at": NOW.isoformat(),
    }

    # A second tick for the same open instance is a no-op: no second row, event,
    # notification or envelope.
    async with db.factory() as session:
        host = await session.get(Host, db.host_id)
        assert host is not None
        again = await alerting.host_down(
            session, host, opened_at=opened_at, now=NOW + timedelta(seconds=15)
        )
        await session.commit()
    assert again is None
    assert await _count(db, AlertInstance) == 1
    assert await _count(db, AlertEvent) == 1
    assert await _count(db, NotificationDelivery) == 2
    assert _drain_jobs() == []
    assert _envelopes(subscriber) == []

    # The operator rules screen omits the system-owned rule, while GET /alerts still
    # carries it as the instance's rule.
    async with db.factory() as session:
        assert await alerting.list_rules(session) == []
        alerts = await alerting.list_alerts(session)
    assert len(alerts) == 1
    assert alerts[0].instance.id == instance.id
    assert (alerts[0].rule.name, alerts[0].rule.metric) == ("Host down", "host.alive")

    resolved_at = NOW + timedelta(seconds=30)
    async with db.factory() as session:
        host = await session.get(Host, db.host_id)
        assert host is not None
        closed = await alerting.host_up(session, host, now=resolved_at)
        await session.commit()
    assert closed is not None
    assert (
        closed.instance_id,
        closed.from_state,
        closed.to_state,
        closed.event_type,
        closed.target,
    ) == (instance.id, FIRING, RESOLVED, EVENT_RESOLVED, "")
    resolved = await _only_instance(db)
    assert (resolved.state, resolved.resolved_at) == (RESOLVED, resolved_at)
    events = await _rows(db, AlertEvent)
    assert [(e.event_type, e.value, e.actor, e.created_at) for e in events] == [
        (EVENT_FIRING, None, None, NOW),
        (EVENT_RESOLVED, None, None, resolved_at),
    ]
    deliveries = await _rows(db, NotificationDelivery)
    assert _channels(deliveries) == [
        ("email", "queued"),
        ("email", "queued"),
        ("slack", "queued"),
        ("slack", "queued"),
    ]
    jobs = _drain_jobs()
    assert sorted(job.event_type for job in jobs) == ["resolved", "resolved"]
    envelopes = _envelopes(subscriber)
    assert [envelope.type for envelope in envelopes] == ["alert.state", "alert.event"]
    assert envelopes[0].data["state"] == RESOLVED

    # A retry of the recovery finds no open instance and writes nothing.
    async with db.factory() as session:
        host = await session.get(Host, db.host_id)
        assert host is not None
        assert await alerting.host_up(session, host, now=resolved_at) is None
        await session.commit()
    assert await _count(db, AlertRule) == 1
    assert await _count(db, AlertEvent) == 2
    assert await _count(db, NotificationDelivery) == 4


async def test_the_system_owned_rule_refuses_operator_writes_and_is_never_evaluated(
    db: _Db,
) -> None:
    async with db.factory() as session:
        host = await session.get(Host, db.host_id)
        assert host is not None
        opened = await alerting.host_down(
            session, host, opened_at=NOW - timedelta(seconds=10), now=NOW
        )
        assert opened is not None
        await session.commit()
    _drain_jobs()

    # The rule is not an operator rule: an override addressed to its id answers the 404 an
    # unknown id does, and no rule may be created under its reserved name. A PATCH is held
    # to the two members an administrator retargets — the channels and the recipients — and
    # refuses every other one, because host_down and host_up find the rule by its metric.
    async with db.factory() as session:
        with pytest.raises(AppError) as refused:
            await alerting.update_rule(
                session, opened.rule_id, AlertRuleUpdate(enabled=False, threshold=50.0)
            )
        assert refused.value.code == ErrorCode.validation_error
        assert refused.value.status_code == 422
        assert refused.value.details == {
            "fields": {
                "enabled": alerting._HOST_DOWN_IMMUTABLE_MESSAGE,
                "threshold": alerting._HOST_DOWN_IMMUTABLE_MESSAGE,
            }
        }
        with pytest.raises(AppError) as refused:
            await alerting.put_override(
                session, opened.rule_id, db.host_id, AlertRuleOverridePut(enabled=False)
            )
        assert refused.value.code == ErrorCode.not_found
        assert refused.value.status_code == 404
        assert refused.value.details == {"rule_id": opened.rule_id}
        with pytest.raises(AppError) as refused:
            await alerting.create_rule(
                session,
                AlertRuleCreate(
                    name=alerting.HOST_DOWN_RULE_NAME,
                    metric="cpu.usage_total",
                    comparison="gt",
                    threshold=90.0,
                    unit="%",
                    target="",
                    consecutive_breaches=2,
                    severity="critical",
                    channels=["email"],
                    channel_config={"recipients": [RECIPIENT]},
                    repeat_interval_seconds=3600,
                    enabled=True,
                ),
            )
        assert refused.value.code == ErrorCode.conflict
        assert refused.value.status_code == 409
        assert refused.value.details == {"name": alerting.HOST_DOWN_RULE_NAME}
        await session.rollback()
    assert await _count(db, AlertRuleOverride) == 0
    assert await _count(db, AlertRule) == 1
    stored = (await _rows(db, AlertRule))[0]
    assert (stored.enabled, stored.threshold, list(stored.channels)) == (
        True,
        None,
        ["email", "slack"],
    )

    # An administrator retargets the host-silence notification through the same update_rule
    # the rules screen uses: the channels and the recipients change, everything else stays,
    # and the stored row outranks the literal the row was created with.
    async with db.factory() as session:
        retargeted = await alerting.update_rule(
            session,
            opened.rule_id,
            AlertRuleUpdate(channels=["email"], channel_config={"recipients": [RECIPIENT]}),
        )
        await session.commit()
    assert retargeted.channels == ["email"]
    assert retargeted.channel_config is not None
    assert retargeted.channel_config.recipients == [RECIPIENT]
    async with db.factory() as session:
        reused = await alerting.get_or_create_host_down_rule(session)
        assert (reused.id, reused.name, reused.metric) == (
            opened.rule_id,
            alerting.HOST_DOWN_RULE_NAME,
            alerting.HOST_DOWN_METRIC,
        )
        assert (list(reused.channels), reused.channel_config) == (
            ["email"],
            {"recipients": [RECIPIENT]},
        )
        assert (reused.comparison, reused.threshold, reused.target, reused.enabled) == (
            "absent",
            None,
            "",
            True,
        )

    # Clearing the recipients of a rule that still delivers by email is refused 422 before
    # anything is written, and the stored row keeps what the administrator set.
    async with db.factory() as session:
        with pytest.raises(AppError) as refused:
            await alerting.update_rule(
                session, opened.rule_id, AlertRuleUpdate(channel_config=None)
            )
        assert refused.value.code == ErrorCode.validation_error
        assert refused.value.status_code == 422
        assert set(refused.value.details["fields"]) == {"body"}
        assert "channel_config.recipients" in refused.value.details["fields"]["body"]
        await session.rollback()
    stored = (await _rows(db, AlertRule))[0]
    assert (list(stored.channels), stored.channel_config) == (
        ["email"],
        {"recipients": [RECIPIENT]},
    )

    # The metric evaluator skips the system-owned rule before any override is read: a
    # healthy report neither resolves the outage alert nor counts a breach for it.
    transitions = await _evaluate(
        db, _report(usage_idle=90.0, used_percent=10.0, sequence=1), NOW + timedelta(seconds=30)
    )

    assert transitions == []
    instance = await _only_instance(db)
    assert (instance.state, instance.resolved_at) == (FIRING, None)
    assert await _count(db, AlertRuleState) == 0
    assert await _count(db, AlertEvent) == 1

    # The resolution is delivered to the recipient the administrator set: delivery reads the
    # stored rule, never the literal the row was created with.
    async with db.factory() as session:
        host = await session.get(Host, db.host_id)
        assert host is not None
        closed = await alerting.host_up(session, host, now=NOW + timedelta(seconds=60))
        await session.commit()
    assert closed is not None
    deliveries = await _rows(db, NotificationDelivery)
    assert _channels(deliveries) == [
        ("email", "queued"),
        ("email", "queued"),
        ("slack", "queued"),
    ]
    assert sorted(str(row.recipient) for row in deliveries if row.channel == "email") == [
        RECIPIENT,
        "ops@fleetview.local",
    ]
    _drain_jobs()


@pytest.mark.parametrize(
    ("patch", "fields"),
    [
        (AlertRuleUpdate(name="Outage"), {"name"}),
        (AlertRuleUpdate(metric="cpu.usage_total"), {"metric"}),
        (AlertRuleUpdate(comparison="gt"), {"comparison"}),
        (AlertRuleUpdate(threshold=50.0), {"threshold"}),
        (AlertRuleUpdate(unit="%"), {"unit"}),
        (AlertRuleUpdate(target="nginx.service"), {"target"}),
        (AlertRuleUpdate(consecutive_breaches=3), {"consecutive_breaches"}),
        (AlertRuleUpdate(severity="warning"), {"severity"}),
        (AlertRuleUpdate(repeat_interval_seconds=60), {"repeat_interval_seconds"}),
        (AlertRuleUpdate(enabled=False), {"enabled"}),
    ],
    ids=[
        "name",
        "metric",
        "comparison",
        "threshold",
        "unit",
        "target",
        "consecutive-breaches",
        "severity",
        "repeat-interval-seconds",
        "enabled",
    ],
)
async def test_a_patch_on_the_system_owned_rule_that_names_another_member_stores_nothing(
    db: _Db, patch: AlertRuleUpdate, fields: set[str]
) -> None:
    """The system-owned rule's metric, target and enablement are not editable through PATCH.

    An administrator retargets only the host-silence notification's channels and recipients;
    a patch naming any other member answers 422 with that field in ``details["fields"]`` and
    leaves the stored rule exactly as the liveness sweep created it.
    """
    async with db.factory() as session:
        rule = await alerting.get_or_create_host_down_rule(session)
        await session.commit()
        rule_id = int(rule.id)

    async with db.factory() as session:
        with pytest.raises(AppError) as refused:
            await alerting.update_rule(session, rule_id, patch)
        assert refused.value.code == ErrorCode.validation_error
        assert refused.value.status_code == 422
        assert refused.value.details == {
            "fields": {name: alerting._HOST_DOWN_IMMUTABLE_MESSAGE for name in fields}
        }
        await session.rollback()

    stored = (await _rows(db, AlertRule))[0]
    assert stored.id == rule_id
    assert (
        stored.name,
        stored.metric,
        stored.comparison,
        stored.threshold,
        stored.unit,
        stored.target,
        stored.consecutive_breaches,
        stored.severity,
        list(stored.channels),
        stored.channel_config,
        stored.repeat_interval_seconds,
        stored.enabled,
    ) == (
        alerting.HOST_DOWN_RULE_NAME,
        alerting.HOST_DOWN_METRIC,
        "absent",
        None,
        "",
        "",
        1,
        "critical",
        ["email", "slack"],
        {"recipients": ["ops@fleetview.local"]},
        3600,
        True,
    )


async def test_host_up_resolves_a_pending_host_down_instance_without_a_resolved_notice(
    db: _Db,
) -> None:
    """A host_down instance still pending closes silently: no firing was ever announced.

    ``host_up`` notifies a resolution only for an instance a firing was sent for, so the
    pending branch of its guard resolves the row and writes its event while enqueueing
    nothing.
    """
    async with db.factory() as session:
        host = await session.get(Host, db.host_id)
        assert host is not None
        opened = await alerting.host_down(
            session, host, opened_at=NOW - timedelta(seconds=10), now=NOW
        )
        assert opened is not None
        await session.commit()
    _drain_jobs()

    async with db.factory() as session:
        instance = await session.get(AlertInstance, opened.instance_id)
        assert instance is not None
        instance.state = PENDING
        await session.commit()

    resolved_at = NOW + timedelta(seconds=30)
    async with db.factory() as session:
        host = await session.get(Host, db.host_id)
        assert host is not None
        closed = await alerting.host_up(session, host, now=resolved_at)
        await session.commit()
    assert closed is not None
    assert (closed.from_state, closed.to_state, closed.event_type) == (
        PENDING,
        RESOLVED,
        EVENT_RESOLVED,
    )
    resolved = await _only_instance(db)
    assert (resolved.state, resolved.resolved_at) == (RESOLVED, resolved_at)
    assert await _count(db, AlertEvent) == 2
    assert _channels(await _rows(db, NotificationDelivery)) == [
        ("email", "queued"),
        ("slack", "queued"),
    ]
    assert _drain_jobs() == []


async def test_sweep_skips_a_state_row_for_the_system_owned_host_down_rule(db: _Db) -> None:
    """The metric sweep leaves the host.alive rule to the liveness worker.

    A state row stored under the system-owned rule (by a hand edit or a defect) is
    skipped by the rule's metric before any value is judged, so neither the row nor the
    open outage instance moves.
    """
    async with db.factory() as session:
        host = await session.get(Host, db.host_id)
        assert host is not None
        opened = await alerting.host_down(
            session, host, opened_at=NOW - timedelta(seconds=10), now=NOW
        )
        assert opened is not None
        await session.commit()
    _drain_jobs()

    async with db.factory() as session:
        host = await session.get(Host, db.host_id)
        assert host is not None
        host.last_report_at = NOW
        session.add(
            AlertRuleState(
                host_id=db.host_id,
                rule_id=opened.rule_id,
                target="",
                state=PENDING,
                breach_count=1,
                last_value=None,
                last_evaluated_at=NOW,
            )
        )
        await session.commit()

    assert await _sweep(db, NOW + timedelta(seconds=15)) == []
    state = await _state_row(db)
    assert (state.rule_id, state.state, state.breach_count, state.last_evaluated_at) == (
        opened.rule_id,
        PENDING,
        1,
        NOW,
    )
    instance = await _only_instance(db)
    assert (instance.state, instance.resolved_at) == (FIRING, None)
