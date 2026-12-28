"""Integration tests for alert evaluation in ``app.services.alerting`` (plan 0.4.6).

What is asserted here is the database side of the state machine, which no double can
show: a first breach opens one ``pending`` instance and appends a ``pending`` event
without enqueueing anything; the breach count reaching the rule's
``consecutive_breaches`` moves that same instance to ``firing``, appends a ``firing``
event and enqueues the rule's channels; a sustained breach keeps enqueueing so the
notification layer's repeat interval paces delivery; an acknowledged instance keeps
breaching without paging again; a recovery resolves it with ``resolved_at`` set,
appends a ``resolved`` event and enqueues the resolution; a disk rule opens one
instance per non-``tmpfs`` mount under its own target and resolves the instance of a
mount a later report no longer carries; a per-host override replaces the rule's
threshold, breach count, target and enablement for that host alone; and the sweep
evaluates only the presence rules of the hosts whose reports have gone stale,
leaving their metric alerts intact and a host already marked ``down`` untouched.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is
unset, so a unit-only run needs no database. Every test works in its own throwaway
schema holding the whole ORM metadata, dropped on the way out.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator, Sequence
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
    AlertRule,
    AlertRuleOverride,
    AlertRuleState,
    Base,
    Host,
    HostStatus,
    User,
)
from app.schemas.agent import AgentReport
from app.schemas.common import AppError
from app.services import alerting, notifications

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
INTERVAL = 30

_CPU: dict[str, float] = {
    "usage_user": 41.2,
    "usage_system": 12.7,
    "usage_idle": 44.9,
    "usage_iowait": 1.1,
    "usage_steal": 0.0,
}
_MEM: dict[str, Any] = {
    "used_percent": 63.4,
    "used_bytes": 4257218560,
    "available_bytes": 2458353664,
    "total_bytes": 8323203072,
    "cached_bytes": 1752207360,
    "swap_used_percent": 2.0,
}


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


@pytest.fixture
async def session() -> AsyncIterator[AsyncSession]:
    """Yield a session in a private schema holding the whole ORM metadata."""
    dsn = _database_url()
    schema_name = f"alerting_test_{uuid.uuid4().hex[:12]}"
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
            async with factory() as open_session:
                yield open_session
        finally:
            await engine.dispose()
    finally:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
        await admin_engine.dispose()


@pytest.fixture
def enqueued(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """Record every ``notifications.enqueue`` call instead of running the dispatcher."""
    calls: list[dict[str, Any]] = []

    async def fake_enqueue(
        session: AsyncSession,
        *,
        instance: Any,
        rule: Any,
        host: Any,
        channels: Sequence[str],
        event_type: str = "firing",
        value: float | None = None,
        now: datetime | None = None,
    ) -> list[int]:
        calls.append(
            {
                "instance_id": instance.id,
                "state": str(instance.state),
                "event_type": event_type,
                "value": value,
                "channels": tuple(channels),
                "rule": str(rule.name),
                "host": host.name,
                "now": now,
            }
        )
        return []

    monkeypatch.setattr(notifications, "enqueue", fake_enqueue)
    return calls


# --------------------------------------------------------------------------- helpers


async def _host(
    session: AsyncSession,
    name: str = "web-1",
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


async def _user(session: AsyncSession, email: str = "ops@example.com") -> User:
    """Insert one dashboard user row to acknowledge an alert as, and return it."""
    user = User(email=email, password_hash="not-a-real-digest", role="operator")
    session.add(user)
    await session.flush()
    return user


async def _rule(session: AsyncSession, **overrides: Any) -> AlertRule:
    """Insert one alert rule carrying the plan's CPU default and ``overrides``."""
    values: dict[str, Any] = {
        "name": "cpu-high",
        "metric": alerting.CPU_USAGE_TOTAL,
        "comparison": "gt",
        "threshold": 90.0,
        "unit": "%",
        "target": "",
        "consecutive_breaches": 2,
        "severity": "critical",
        "channels": [],
        "channel_config": None,
        "repeat_interval_seconds": 3600,
        "enabled": True,
    } | overrides
    rule = AlertRule(**values)
    session.add(rule)
    await session.flush()
    return rule


async def _override(session: AsyncSession, rule: AlertRule, host: Host, **values: Any) -> None:
    """Insert one per-host override row for ``rule`` on ``host``."""
    session.add(AlertRuleOverride(rule_id=rule.id, host_id=host.id, **values))
    await session.flush()


def _disk(path: str, used_percent: float, *, fstype: str = "ext4") -> dict[str, Any]:
    """Return one valid disk reading for ``path`` at ``used_percent``."""
    return {
        "device": "/dev/vda1",
        "path": path,
        "fstype": fstype,
        "used_percent": used_percent,
        "used_bytes": 26843545600,
        "free_bytes": 10737418240,
        "total_bytes": 40265318400,
        "inodes_free": 1183422,
    }


def _report(
    host: Host,
    *,
    sequence: int,
    cpu_idle: float = 44.9,
    mem_used_percent: float = 63.4,
    disks: Sequence[dict[str, Any]] = (),
    processes: Sequence[str] = ("nginx",),
) -> AgentReport:
    """Build one valid report for ``host`` with the readings a test needs."""
    return AgentReport.model_validate(
        {
            "schema_version": 1,
            "host_id": host.id,
            "sequence": sequence,
            "collected_at": NOW,
            "metrics": {
                "cpu": dict(_CPU) | {"usage_idle": cpu_idle},
                "mem": dict(_MEM) | {"used_percent": mem_used_percent},
                "disk": list(disks),
                "net": [],
            },
            "inventory": {
                "hostname": host.name,
                "processes": [
                    {"pid": index + 1, "name": name} for index, name in enumerate(processes)
                ],
            },
        }
    )


async def _instances(session: AsyncSession, host_id: str) -> list[AlertInstance]:
    """Return ``host_id``'s alert instances, oldest first."""
    result = await session.execute(
        sa.select(AlertInstance).where(AlertInstance.host_id == host_id).order_by(AlertInstance.id)
    )
    return list(result.scalars().all())


async def _events(session: AsyncSession, instance_id: int) -> list[AlertEvent]:
    """Return ``instance_id``'s events, oldest first."""
    result = await session.execute(
        sa.select(AlertEvent).where(AlertEvent.instance_id == instance_id).order_by(AlertEvent.id)
    )
    return list(result.scalars().all())


async def _rule_state(
    session: AsyncSession, host_id: str, rule_id: int, target: str
) -> AlertRuleState | None:
    """Return the breach counter for one ``(host, rule, target)`` key, or ``None``."""
    return await session.scalar(
        sa.select(AlertRuleState).where(
            AlertRuleState.host_id == host_id,
            AlertRuleState.rule_id == rule_id,
            AlertRuleState.target == target,
        )
    )


async def _count(session: AsyncSession, model: type[Base]) -> int:
    """Return the number of rows of ``model``."""
    return await session.scalar(sa.select(sa.func.count()).select_from(model)) or 0


# --------------------------------------------------------------- the state machine


async def test_the_first_breach_opens_pending_and_the_second_breach_fires(
    session: AsyncSession, enqueued: list[dict[str, Any]]
) -> None:
    host = await _host(session)
    rule = await _rule(session, channels=["email"], channel_config={"recipients": ["ops@x"]})

    first = await alerting.evaluate_report(
        host, _report(host, sequence=1, cpu_idle=5.0), session=session, now=NOW
    )

    instances = await _instances(session, host.id)
    assert [(row.state, row.target, row.severity) for row in instances] == [
        ("pending", "", "critical")
    ]
    assert [event.event_type for event in await _events(session, instances[0].id)] == ["pending"]
    assert enqueued == []
    assert first.outcomes[0].breaching is True
    state = await _rule_state(session, host.id, rule.id, "")
    assert state is not None
    assert (state.breach_count, state.state) == (1, "pending")
    assert state.last_value == pytest.approx(95.0)

    second = await alerting.evaluate_report(
        host, _report(host, sequence=2, cpu_idle=5.0), session=session, now=NOW
    )

    instances = await _instances(session, host.id)
    assert [row.state for row in instances] == ["firing"]
    events = await _events(session, instances[0].id)
    assert [event.event_type for event in events] == ["pending", "firing"]
    assert events[-1].value == pytest.approx(95.0)
    assert second.firing == (instances[0].id,)
    assert [(call["event_type"], call["state"], call["channels"]) for call in enqueued] == [
        ("firing", "firing", ("email",))
    ]
    assert enqueued[0]["value"] == pytest.approx(95.0)
    state = await _rule_state(session, host.id, rule.id, "")
    assert state is not None
    assert (state.breach_count, state.state) == (2, "firing")


async def test_a_rule_needing_one_breach_fires_on_the_first_breaching_report(
    session: AsyncSession, enqueued: list[dict[str, Any]]
) -> None:
    host = await _host(session)
    await _rule(session, consecutive_breaches=1, channels=["slack"])

    await alerting.evaluate_report(
        host, _report(host, sequence=1, cpu_idle=5.0), session=session, now=NOW
    )

    instances = await _instances(session, host.id)
    assert [row.state for row in instances] == ["firing"]
    assert [event.event_type for event in await _events(session, instances[0].id)] == [
        "pending",
        "firing",
    ]
    assert [call["event_type"] for call in enqueued] == ["firing"]


async def test_a_sustained_breach_keeps_enqueueing_so_the_repeat_interval_paces_delivery(
    session: AsyncSession, enqueued: list[dict[str, Any]]
) -> None:
    host = await _host(session)
    await _rule(session, consecutive_breaches=1, channels=["email"])

    for sequence in (1, 2, 3):
        await alerting.evaluate_report(
            host, _report(host, sequence=sequence, cpu_idle=5.0), session=session, now=NOW
        )

    instances = await _instances(session, host.id)
    assert [row.state for row in instances] == ["firing"]
    assert [call["event_type"] for call in enqueued] == ["firing", "firing", "firing"]
    assert [event.event_type for event in await _events(session, instances[0].id)] == [
        "pending",
        "firing",
    ]


async def test_a_recovery_resolves_the_instance_and_enqueues_the_resolution(
    session: AsyncSession, enqueued: list[dict[str, Any]]
) -> None:
    host = await _host(session)
    rule = await _rule(session, consecutive_breaches=1, channels=["email"])
    await alerting.evaluate_report(
        host, _report(host, sequence=1, cpu_idle=5.0), session=session, now=NOW
    )
    enqueued.clear()
    recovered_at = NOW + timedelta(seconds=30)

    summary = await alerting.evaluate_report(
        host,
        _report(host, sequence=2, cpu_idle=90.0),
        session=session,
        now=recovered_at,
    )

    instances = await _instances(session, host.id)
    assert [row.state for row in instances] == ["resolved"]
    assert instances[0].resolved_at == recovered_at
    assert [event.event_type for event in await _events(session, instances[0].id)] == [
        "pending",
        "firing",
        "resolved",
    ]
    assert summary.resolved == (instances[0].id,)
    state = await _rule_state(session, host.id, rule.id, "")
    assert state is not None
    assert (state.breach_count, state.state) == (0, "ok")
    assert state.last_value == pytest.approx(10.0)
    assert [(call["event_type"], call["state"]) for call in enqueued] == [("resolved", "resolved")]


async def test_an_acknowledged_instance_keeps_breaching_without_paging_again(
    session: AsyncSession, enqueued: list[dict[str, Any]]
) -> None:
    host = await _host(session)
    rule = await _rule(session, consecutive_breaches=1, channels=["email"])
    await alerting.evaluate_report(
        host, _report(host, sequence=1, cpu_idle=5.0), session=session, now=NOW
    )
    instance = (await _instances(session, host.id))[0]
    operator = await _user(session)

    await alerting.transition(
        session,
        instance,
        "acknowledged",
        actor=operator.id,
        rule=rule,
        host=host,
        now=NOW + timedelta(seconds=30),
    )
    enqueued.clear()

    await alerting.evaluate_report(
        host,
        _report(host, sequence=2, cpu_idle=5.0),
        session=session,
        now=NOW + timedelta(seconds=60),
    )

    instances = await _instances(session, host.id)
    assert [(row.state, row.acknowledged_by) for row in instances] == [
        ("acknowledged", operator.id)
    ]
    assert enqueued == []
    state = await _rule_state(session, host.id, rule.id, "")
    assert state is not None
    assert state.state == "acknowledged"


async def test_a_breach_that_recedes_before_the_threshold_count_resets_without_resolving(
    session: AsyncSession, enqueued: list[dict[str, Any]]
) -> None:
    host = await _host(session)
    rule = await _rule(session, consecutive_breaches=2)
    await alerting.evaluate_report(
        host, _report(host, sequence=1, cpu_idle=5.0), session=session, now=NOW
    )

    await alerting.evaluate_report(
        host, _report(host, sequence=2, cpu_idle=90.0), session=session, now=NOW
    )

    instances = await _instances(session, host.id)
    assert [row.state for row in instances] == ["resolved"]
    state = await _rule_state(session, host.id, rule.id, "")
    assert state is not None
    assert (state.breach_count, state.state) == (0, "ok")
    assert enqueued == []


async def test_nothing_is_written_when_no_rule_applies(
    session: AsyncSession, enqueued: list[dict[str, Any]]
) -> None:
    host = await _host(session)

    summary = await alerting.evaluate_report(
        host, _report(host, sequence=1, cpu_idle=5.0), session=session, now=NOW
    )

    assert summary.outcomes == ()
    assert await _count(session, AlertInstance) == 0
    assert await _count(session, AlertEvent) == 0
    assert await _count(session, AlertRuleState) == 0
    assert enqueued == []


async def test_transition_refuses_a_state_the_instance_cannot_hold(
    session: AsyncSession, enqueued: list[dict[str, Any]]
) -> None:
    host = await _host(session)
    await _rule(session, consecutive_breaches=1)
    await alerting.evaluate_report(
        host, _report(host, sequence=1, cpu_idle=5.0), session=session, now=NOW
    )
    instance = (await _instances(session, host.id))[0]

    with pytest.raises(AppError) as caught:
        await alerting.transition(session, instance, "exploded", now=NOW)

    assert caught.value.code.value == "validation_error"
    assert (await _instances(session, host.id))[0].state == "firing"


# ------------------------------------------------------------------------ disk rules


async def test_a_disk_rule_opens_one_instance_per_breaching_mount(
    session: AsyncSession, enqueued: list[dict[str, Any]]
) -> None:
    host = await _host(session)
    await _rule(
        session,
        name="disk-high",
        metric=alerting.DISK_USED_PERCENT,
        threshold=85.0,
        consecutive_breaches=1,
    )

    await alerting.evaluate_report(
        host,
        _report(
            host,
            sequence=1,
            disks=[
                _disk("/", 91.0),
                _disk("/var", 84.0),
                _disk("/run", 99.0, fstype="tmpfs"),
            ],
        ),
        session=session,
        now=NOW,
    )

    instances = await _instances(session, host.id)
    assert [(row.target, row.state) for row in instances] == [("/", "firing")]
    assert [call["value"] for call in enqueued] == [pytest.approx(91.0)]


async def test_a_breaching_second_mount_opens_a_second_instance(
    session: AsyncSession, enqueued: list[dict[str, Any]]
) -> None:
    host = await _host(session)
    await _rule(
        session,
        name="disk-high",
        metric=alerting.DISK_USED_PERCENT,
        threshold=85.0,
        consecutive_breaches=1,
    )

    await alerting.evaluate_report(
        host,
        _report(host, sequence=1, disks=[_disk("/", 91.0), _disk("/var", 80.0)]),
        session=session,
        now=NOW,
    )
    await alerting.evaluate_report(
        host,
        _report(host, sequence=2, disks=[_disk("/", 91.0), _disk("/var", 90.0)]),
        session=session,
        now=NOW,
    )

    instances = await _instances(session, host.id)
    assert sorted((row.target, row.state) for row in instances) == [
        ("/", "firing"),
        ("/var", "firing"),
    ]


async def test_a_mount_a_later_report_no_longer_carries_resolves(
    session: AsyncSession, enqueued: list[dict[str, Any]]
) -> None:
    host = await _host(session)
    await _rule(
        session,
        name="disk-high",
        metric=alerting.DISK_USED_PERCENT,
        threshold=85.0,
        consecutive_breaches=1,
    )
    await alerting.evaluate_report(
        host,
        _report(host, sequence=1, disks=[_disk("/", 91.0), _disk("/var", 90.0)]),
        session=session,
        now=NOW,
    )
    enqueued.clear()

    await alerting.evaluate_report(
        host,
        _report(host, sequence=2, disks=[_disk("/", 91.0)]),
        session=session,
        now=NOW + timedelta(seconds=30),
    )

    instances = await _instances(session, host.id)
    assert sorted((row.target, row.state) for row in instances) == [
        ("/", "firing"),
        ("/var", "resolved"),
    ]
    assert [(call["event_type"], call["value"]) for call in enqueued] == [
        ("firing", pytest.approx(91.0)),
        ("resolved", None),
    ]


# -------------------------------------------------------------------- presence rules


async def test_a_presence_rule_fires_when_the_process_stops_and_resolves_when_it_returns(
    session: AsyncSession, enqueued: list[dict[str, Any]]
) -> None:
    host = await _host(session)
    await _rule(
        session,
        name="nginx-running",
        metric=alerting.PROCESS_PRESENT,
        comparison="absent",
        threshold=None,
        target="nginx",
        consecutive_breaches=1,
        channels=["email"],
    )

    await alerting.evaluate_report(
        host, _report(host, sequence=1, processes=("nginx",)), session=session, now=NOW
    )
    assert await _instances(session, host.id) == []

    await alerting.evaluate_report(
        host, _report(host, sequence=2, processes=("sshd",)), session=session, now=NOW
    )
    instances = await _instances(session, host.id)
    assert [(row.target, row.state) for row in instances] == [("nginx", "firing")]
    assert [call["event_type"] for call in enqueued] == ["firing"]

    await alerting.evaluate_report(
        host, _report(host, sequence=3, processes=("nginx",)), session=session, now=NOW
    )
    instances = await _instances(session, host.id)
    assert [(row.target, row.state) for row in instances] == [("nginx", "resolved")]
    assert [call["event_type"] for call in enqueued] == ["firing", "resolved"]


# -------------------------------------------------------------------------- overrides


async def test_an_override_replaces_the_threshold_and_breach_count_for_its_host(
    session: AsyncSession, enqueued: list[dict[str, Any]]
) -> None:
    host = await _host(session)
    other = await _host(session, "web-2")
    rule = await _rule(session, threshold=90.0, consecutive_breaches=2)
    await _override(session, rule, host, threshold=50.0, consecutive_breaches=1)

    await alerting.evaluate_report(
        host, _report(host, sequence=1, cpu_idle=5.0), session=session, now=NOW
    )
    await alerting.evaluate_report(
        other, _report(other, sequence=1, cpu_idle=5.0), session=session, now=NOW
    )

    overridden = await _instances(session, host.id)
    inherited = await _instances(session, other.id)
    assert [row.state for row in overridden] == ["firing"]
    assert [row.state for row in inherited] == ["pending"]


async def test_an_override_disabling_the_rule_for_a_host_leaves_that_host_unevaluated(
    session: AsyncSession, enqueued: list[dict[str, Any]]
) -> None:
    host = await _host(session)
    other = await _host(session, "web-2")
    rule = await _rule(session, consecutive_breaches=1)
    await _override(session, rule, host, enabled=False)

    await alerting.evaluate_report(
        host, _report(host, sequence=1, cpu_idle=5.0), session=session, now=NOW
    )
    await alerting.evaluate_report(
        other, _report(other, sequence=1, cpu_idle=5.0), session=session, now=NOW
    )

    assert await _instances(session, host.id) == []
    assert [row.state for row in await _instances(session, other.id)] == ["firing"]


async def test_an_override_target_names_the_unit_a_presence_rule_watches(
    session: AsyncSession, enqueued: list[dict[str, Any]]
) -> None:
    host = await _host(session)
    rule = await _rule(
        session,
        name="worker-running",
        metric=alerting.PROCESS_PRESENT,
        comparison="absent",
        threshold=None,
        target="worker",
        consecutive_breaches=1,
    )
    await _override(session, rule, host, target="worker.service")

    await alerting.evaluate_report(
        host,
        _report(host, sequence=1, processes=("worker",)),
        session=session,
        now=NOW,
    )

    instances = await _instances(session, host.id)
    assert [(row.target, row.state) for row in instances] == [("worker.service", "firing")]


# ----------------------------------------------------------------------------- sweep


async def test_the_sweep_evaluates_only_the_presence_rules_of_stale_hosts(
    session: AsyncSession, enqueued: list[dict[str, Any]]
) -> None:
    stale = await _host(session, "web-stale", last_report_at=NOW - timedelta(seconds=60))
    fresh = await _host(session, "web-fresh", last_report_at=NOW - timedelta(seconds=10))
    await _rule(
        session,
        name="nginx-running",
        metric=alerting.PROCESS_PRESENT,
        comparison="absent",
        threshold=None,
        target="nginx",
        consecutive_breaches=1,
        channels=["email"],
    )
    cpu_rule = await _rule(session, name="cpu-high", consecutive_breaches=1, channels=["slack"])

    report = await alerting.sweep(session, now=NOW)

    assert report.stale_hosts == (stale.id,)
    assert [(outcome.rule_id, outcome.state) for outcome in report.outcomes] == [(1, "firing")]
    instances = await _instances(session, stale.id)
    assert [(row.host_id, row.target, row.state) for row in instances] == [
        (stale.id, "nginx", "firing")
    ]
    assert await _instances(session, fresh.id) == []
    assert await _rule_state(session, stale.id, cpu_rule.id, "") is None
    assert [call["event_type"] for call in enqueued] == ["firing"]


async def test_a_host_already_marked_down_is_outside_the_sweep(
    session: AsyncSession, enqueued: list[dict[str, Any]]
) -> None:
    down = await _host(
        session,
        "web-down",
        status=HostStatus.down.value,
        last_report_at=NOW - timedelta(seconds=200),
    )
    await _rule(
        session,
        name="nginx-running",
        metric=alerting.PROCESS_PRESENT,
        comparison="absent",
        threshold=None,
        target="nginx",
        consecutive_breaches=1,
    )

    report = await alerting.sweep(session, now=NOW)

    assert report.stale_hosts == ()
    assert report.outcomes == ()
    assert await _instances(session, down.id) == []
    assert enqueued == []


async def test_a_sweep_tick_on_fresh_hosts_writes_nothing(
    session: AsyncSession, enqueued: list[dict[str, Any]]
) -> None:
    await _host(session, "web-1", last_report_at=NOW - timedelta(seconds=5))
    await _rule(
        session,
        name="nginx-running",
        metric=alerting.PROCESS_PRESENT,
        comparison="absent",
        threshold=None,
        target="nginx",
        consecutive_breaches=1,
    )

    report = await alerting.sweep(session, now=NOW)

    assert report.stale_hosts == ()
    assert await _count(session, AlertInstance) == 0
    assert await _count(session, AlertRuleState) == 0
    assert enqueued == []
