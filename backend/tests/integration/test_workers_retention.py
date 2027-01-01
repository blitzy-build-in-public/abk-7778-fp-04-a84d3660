"""Integration tests for ``app.workers.retention`` against a real PostgreSQL 17 instance.

What is asserted here is the database's behaviour, which no double can show: which rows
each window of plan 0.4.4 deletes and which it keeps, the rollback-target exception on
``deployments``, the newest-health-event exception on ``services_health_events``, the
bounded 10,000-row ``DELETE`` statements, one savepoint per table so a failing table
leaves the others pruned, the ``job_runs`` upsert that makes a second run in the same
hour a refresh rather than a unique-constraint error, and the whole-partition drop
delegated to ``app.services.logs``.

The harness is the shared one in ``tests/conftest.py``: the schema is the one the Alembic
migrations build, with the ``log_entries`` partition helper migration ``0002`` installs, and
every test starts from truncated tables. Because that schema is shared by every module of
the run, the day partitions in its catalog are emptied before each test, the day the cases
work in is attached through production's ``ensure_log_partition``, the migrated catalog is
put back afterwards, and the refusal triggers a case installs are dropped on the way out.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from app.db.models import (
    AlertEvent,
    AlertInstance,
    AlertRule,
    AlertRuleOverride,
    AlertRuleState,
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
from app.schemas.agent import InventoryBlock, ListeningPort, ProcessInfo
from app.services import deployments as deployments_service
from app.services import discovery, logs, realtime
from app.workers import retention
from app.workers.retention import BATCH_SIZE, enforce, run

pytestmark = pytest.mark.integration

# The instant every window is measured from, and the day partition the fixture attaches.
NOW = datetime(2026, 5, 4, 12, 0, tzinfo=UTC)
TODAY = date(2026, 5, 4)

# A day old enough to fall outside the default 14-day log window (cutoff 2026-04-20).
OLD_LOG_DAY = date(2026, 4, 1)

# Every database object a case installs to make one prune fail, dropped again afterwards so
# the shared schema keeps no trigger of a finished test.
_DROPPED_TEST_OBJECTS = (
    "DROP TRIGGER IF EXISTS refuse_delete_job_runs ON job_runs",
    "DROP FUNCTION IF EXISTS refuse_delete()",
    "DROP TRIGGER IF EXISTS refuse_retention_alert_events_row ON job_runs",
    "DROP FUNCTION IF EXISTS refuse_retention_progress_row()",
)

# One day past each window's cutoff, for the rows a run must delete.
_PAST_400 = timedelta(days=401)
_PAST_180 = timedelta(days=181)
_PAST_30 = timedelta(days=31)
_INSIDE_400 = timedelta(days=399)
_INSIDE_180 = timedelta(days=179)
_INSIDE_30 = timedelta(days=29)


@dataclass
class _Database:
    """The session, engine and seeded identifiers one test works with."""

    session: AsyncSession
    engine: AsyncEngine
    host_id: str
    user_id: int
    rule_id: int
    target_id: int


async def _insert(session: AsyncSession, model: type[Any], **values: Any) -> int:
    """Insert one row for ``model`` and return its integer ``id``."""
    statement = sa.insert(model).values(**values).returning(model.id)
    return int((await session.execute(statement)).scalar_one())


@pytest.fixture
async def _retention_partitions(db_session: AsyncSession) -> AsyncIterator[None]:
    """Start each test with only the working day attached, and restore the migrated catalog.

    The shared schema already carries the day partition the migration created for the
    current date; a case that asserts the exact catalog a retention run leaves behind needs
    a known starting set. Every partition present on entry is dropped before the test runs,
    ``TODAY`` is attached through production's ``ensure_log_partition``, and on the way out
    the catalog is returned to what the migrations and the earlier modules of the run left.
    """
    migrated = list(await logs.partition_names(db_session))
    for name in migrated:
        await db_session.execute(sa.text(f'DROP TABLE IF EXISTS "{name}"'))
    await db_session.commit()
    await logs.ensure_partition(db_session, TODAY)
    await db_session.commit()
    try:
        yield
    finally:
        await db_session.rollback()
        attached = set(await logs.partition_names(db_session))
        for name in attached - set(migrated):
            await db_session.execute(sa.text(f'DROP TABLE IF EXISTS "{name}"'))
        for name in migrated:
            if name not in attached:
                day = datetime.strptime(name.removeprefix("log_entries_"), "%Y%m%d").date()
                await logs.ensure_partition(db_session, day)
        await db_session.commit()


@pytest.fixture(autouse=True)
async def _dropped_test_objects(db_session: AsyncSession) -> AsyncIterator[None]:
    """Drop the refusal triggers and functions a case installs on ``job_runs``."""
    try:
        yield
    finally:
        await db_session.rollback()
        for statement in _DROPPED_TEST_OBJECTS:
            await db_session.execute(sa.text(statement))
        await db_session.commit()


@pytest.fixture
async def database(
    _retention_partitions: None,
    db_session: AsyncSession,
    db_engine: AsyncEngine,
    make_user: Callable[..., Any],
) -> _Database:
    """The shared session and engine over the migrated schema with the rows the windows keep.

    The host is inserted bare, without ``make_host``'s one-time agent token: the cases seed
    their own ``host_tokens`` row to prove that table is never pruned.
    """
    host_id = str(
        (
            await db_session.execute(sa.insert(Host).values(name="web-1").returning(Host.id))
        ).scalar_one()
    )
    user = await make_user("admin", email="ops@example.test")
    rule_id = await _insert(
        db_session,
        AlertRule,
        name="cpu-high",
        metric="cpu.usage_total",
        comparison="gt",
        threshold=90,
        unit="percent",
        severity="critical",
    )
    target_id = await _insert(
        db_session,
        DeploymentTarget,
        host_id=host_id,
        repo_path="/srv/app",
        remote="origin",
        branch="main",
        service_kind="systemd",
        service_name="app",
    )
    await db_session.commit()
    return _Database(
        session=db_session,
        engine=db_engine,
        host_id=host_id,
        user_id=int(user.id),
        rule_id=rule_id,
        target_id=target_id,
    )


async def _count(session: AsyncSession, model: type[Any]) -> int:
    """Return how many rows ``model``'s table holds."""
    return int(await session.scalar(sa.select(sa.func.count()).select_from(model)) or 0)


async def _partitions(session: AsyncSession) -> list[str]:
    """Return the day partitions currently attached to ``log_entries`` in this schema."""
    rows = await session.execute(
        sa.text(
            "SELECT child.relname FROM pg_inherits "
            "JOIN pg_class AS parent ON pg_inherits.inhparent = parent.oid "
            "JOIN pg_class AS child ON pg_inherits.inhrelid = child.oid "
            "JOIN pg_namespace AS namespace ON namespace.oid = parent.relnamespace "
            "WHERE parent.relname = 'log_entries' AND namespace.nspname = current_schema() "
            "ORDER BY child.relname"
        )
    )
    return [str(name) for name in rows.scalars().all()]


# ------------------------------------------------------------------- the row windows


async def test_only_rows_past_their_window_are_deleted(database: _Database) -> None:
    """Each window removes the row one day past it and keeps the row one day inside it."""
    session = database.session
    host_id = database.host_id
    instance_id = await _insert(
        session,
        AlertInstance,
        host_id=host_id,
        rule_id=database.rule_id,
        severity="critical",
        state="resolved",
        started_at=NOW - _PAST_400,
        resolved_at=NOW - _INSIDE_400,
    )
    service_id = await _insert(
        session,
        Service,
        host_id=host_id,
        signature="nginx",
        display_name="nginx",
    )

    old_event = await _insert(
        session,
        AlertEvent,
        instance_id=instance_id,
        event_type="firing",
        created_at=NOW - _PAST_400,
    )
    kept_event = await _insert(
        session,
        AlertEvent,
        instance_id=instance_id,
        event_type="resolved",
        created_at=NOW - _INSIDE_400,
    )
    await session.execute(
        sa.insert(NotificationDelivery),
        [
            {
                "instance_id": instance_id,
                "channel": "email",
                "status": "sent",
                "sent_at": NOW - _PAST_30,
            },
            {
                "instance_id": instance_id,
                "channel": "email",
                "status": "sent",
                "sent_at": NOW - _INSIDE_30,
            },
            {"instance_id": instance_id, "channel": "slack", "status": "queued", "sent_at": None},
        ],
    )
    await session.execute(
        sa.insert(NotificationState),
        [
            {
                "instance_id": instance_id,
                "channel": "email",
                "last_sent_at": NOW - _PAST_30,
                "last_status": "sent",
            },
            {
                "instance_id": instance_id,
                "channel": "slack",
                "last_sent_at": NOW - _INSIDE_30,
                "last_status": "sent",
            },
        ],
    )
    await session.execute(
        sa.insert(ServiceHealthEvent),
        [
            {"service_id": service_id, "status": "ok", "created_at": NOW - _PAST_30},
            {"service_id": service_id, "status": "ok", "created_at": NOW - _INSIDE_30},
        ],
    )
    await session.execute(
        sa.insert(JobRun),
        [
            {
                "job": "log_partitions",
                "run_key": "partition:2026-04-01",
                "started_at": NOW - _PAST_30,
            },
            {
                "job": "log_partitions",
                "run_key": "partition:2026-05-04",
                "started_at": NOW - _INSIDE_30,
            },
        ],
    )
    await session.execute(
        sa.insert(HostAction),
        [
            {
                "host_id": host_id,
                "user_id": database.user_id,
                "action": "docker.restart",
                "args_digest": "a" * 64,
                "args_summary": "container=web",
                "result": "ok",
                "started_at": NOW - _PAST_180,
            },
            {
                "host_id": host_id,
                "user_id": database.user_id,
                "action": "docker.restart",
                "args_digest": "b" * 64,
                "args_summary": "container=web",
                "result": "ok",
                "started_at": NOW - _INSIDE_180,
            },
        ],
    )
    await session.commit()

    results = {result.table: result for result in await enforce(session, now=NOW)}

    assert results["alert_events"].deleted == 1
    assert results["notification_deliveries"].deleted == 1
    assert results["notification_state"].deleted == 1
    assert results["services_health_events"].deleted == 1
    assert results["host_actions"].deleted == 1
    assert results["sessions"].status == "skipped"
    # job_runs loses the seeded 31-day-old row; the run's own progress rows are stamped NOW.
    assert results["job_runs"].deleted == 1
    assert {result.status for result in results.values()} == {"ok", "skipped"}

    assert (await session.scalars(sa.select(AlertEvent.id))).all() == [kept_event]
    assert old_event not in set((await session.scalars(sa.select(AlertEvent.id))).all())
    kept_deliveries = await session.scalar(
        sa.select(sa.func.count()).select_from(NotificationDelivery)
    )
    assert kept_deliveries == 2
    assert set((await session.scalars(sa.select(NotificationState.channel))).all()) == {"slack"}
    assert await _count(session, ServiceHealthEvent) == 1
    assert await _count(session, HostAction) == 1


async def test_an_open_alert_instance_and_an_open_availability_interval_survive(
    database: _Database,
) -> None:
    """Open rows are live state: the predicate keeps them however old they are."""
    session = database.session
    host_id = database.host_id
    firing_id = await _insert(
        session,
        AlertInstance,
        host_id=host_id,
        rule_id=database.rule_id,
        severity="critical",
        state="firing",
        started_at=NOW - timedelta(days=500),
    )
    resolved_id = await _insert(
        session,
        AlertInstance,
        host_id=host_id,
        rule_id=database.rule_id,
        severity="warning",
        state="resolved",
        started_at=NOW - timedelta(days=500),
        resolved_at=NOW - _PAST_400,
    )
    open_interval = await _insert(
        session,
        HostStatusEvent,
        host_id=host_id,
        status="down",
        started_at=NOW - timedelta(days=500),
        ended_at=None,
    )
    closed_interval = await _insert(
        session,
        HostStatusEvent,
        host_id=host_id,
        status="down",
        started_at=NOW - timedelta(days=500),
        ended_at=NOW - timedelta(days=499),
    )
    await session.commit()

    results = {result.table: result for result in await enforce(session, now=NOW)}

    assert results["alert_instances"].deleted == 1
    assert results["host_status_events"].deleted == 1
    assert set((await session.scalars(sa.select(AlertInstance.id))).all()) == {firing_id}
    assert resolved_id not in set((await session.scalars(sa.select(AlertInstance.id))).all())
    assert set((await session.scalars(sa.select(HostStatusEvent.id))).all()) == {open_interval}
    assert closed_interval not in set((await session.scalars(sa.select(HostStatusEvent.id))).all())


async def test_an_interval_that_started_before_the_cutoff_and_closed_inside_it_survives(
    database: _Database,
) -> None:
    """The 400-day window keys on ``ended_at``, so a recently closed long-lived interval stays.

    Plan 0.4.6 derives available time from the intervals overlapping the report's window, and
    ``uptime.mark_up`` keeps one ``up`` interval open across a whole uptime stretch: a host up
    for more than 400 days holds an interval whose ``started_at`` precedes the cutoff until a
    downtime closes it. Keying the prune on ``started_at`` deleted that span the hour after it
    closed and the SLA report then read the retained window as downtime.
    """
    session = database.session
    host_id = database.host_id
    long_lived = await _insert(
        session,
        HostStatusEvent,
        host_id=host_id,
        status="up",
        started_at=NOW - timedelta(days=500),
        ended_at=NOW - _INSIDE_400,
    )
    expired = await _insert(
        session,
        HostStatusEvent,
        host_id=host_id,
        status="down",
        started_at=NOW - timedelta(days=500),
        ended_at=NOW - _PAST_400,
    )
    open_interval = await _insert(
        session,
        HostStatusEvent,
        host_id=host_id,
        status="up",
        started_at=NOW - timedelta(days=500),
        ended_at=None,
    )
    await session.commit()

    results = {result.table: result for result in await enforce(session, now=NOW)}

    assert results["host_status_events"].deleted == 1
    assert set((await session.scalars(sa.select(HostStatusEvent.id))).all()) == {
        long_lived,
        open_interval,
    }
    assert expired not in set((await session.scalars(sa.select(HostStatusEvent.id))).all())


async def test_the_only_health_event_of_a_long_healthy_service_survives_and_stays_current(
    database: _Database,
) -> None:
    """A service healthy past the window keeps its newest event, so its status stays ``ok``.

    ``services_health_events`` is a transition log — discovery appends a row only when the
    status changes — and the current status is read from the newest row alone, so deleting
    that row would make ``GET /services`` answer ``unknown`` with no ``last_check`` until
    the next report saw ``unknown`` differ from ``ok`` and appended a spurious transition
    plus a ``service.health`` envelope the host never made. The only event here is older
    than the 30-day window: it must survive, the service must still read ``ok``, and the
    unchanged report that follows must append nothing.
    """
    session = database.session
    host_id = database.host_id
    service_id = await _insert(
        session,
        Service,
        host_id=host_id,
        signature="nginx",
        display_name="nginx",
        first_seen_at=NOW - timedelta(days=45),
        last_seen_at=NOW - timedelta(days=1),
    )
    only_event = await _insert(
        session,
        ServiceHealthEvent,
        service_id=service_id,
        status="ok",
        latency_ms=4,
        detail="present",
        created_at=NOW - timedelta(days=45),
    )
    await session.commit()

    results = {result.table: result for result in await enforce(session, now=NOW)}

    assert results["services_health_events"].status == "ok"
    assert results["services_health_events"].deleted == 0
    assert (await session.scalars(sa.select(ServiceHealthEvent.id))).all() == [only_event]

    (listed,) = await discovery.list_services(session, host_id=host_id)
    assert (listed.status, listed.service.status) == ("ok", "ok")
    assert listed.last_check == NOW - timedelta(days=45)

    # The next report finds the same healthy service and must change nothing: no event, no
    # transition and no ``service.health`` envelope.
    host = await session.get(Host, host_id)
    assert host is not None
    hub = realtime.hub
    hub.mark_host_known(host_id)
    subscriber = hub.register(object(), database.user_id, "operator", now=NOW)
    assert await hub.subscribe(subscriber, [f"host:{host_id}"]) == [f"host:{host_id}"]
    transitions = await discovery.apply_inventory(
        session,
        host,
        InventoryBlock(
            hostname="web-1",
            listening_ports=[
                ListeningPort(protocol="tcp", address="127.0.0.1", port=80, pid=21, process="nginx")
            ],
            processes=[ProcessInfo(pid=21, name="nginx")],
            systemd=False,
        ),
        now=NOW,
    )
    await session.commit()

    assert transitions == []
    assert [envelope.type for envelope in subscriber.drain()] == []
    assert await _count(session, ServiceHealthEvent) == 1
    assert (await session.scalars(sa.select(ServiceHealthEvent.id))).all() == [only_event]
    refreshed = await session.get(Service, service_id)
    assert refreshed is not None
    assert refreshed.last_seen_at == NOW


async def test_older_health_transitions_age_out_while_the_newest_event_survives(
    database: _Database,
) -> None:
    """A history older than the window keeps only its newest event — the one read as current.

    The newest row is the one ``list_services`` answers ``status`` from, ordered ``created_at
    DESC, id DESC``, so two events sharing an instant are separated by the identity and the
    survivor is the row the read side picks. The service answers the same before and after
    the prune.
    """
    session = database.session
    service_id = await _insert(
        session,
        Service,
        host_id=database.host_id,
        signature="redis",
        display_name="Redis",
    )
    oldest = await _insert(
        session,
        ServiceHealthEvent,
        service_id=service_id,
        status="ok",
        created_at=NOW - timedelta(days=40),
    )
    tied_earlier = await _insert(
        session,
        ServiceHealthEvent,
        service_id=service_id,
        status="down",
        created_at=NOW - timedelta(days=32),
    )
    newest = await _insert(
        session,
        ServiceHealthEvent,
        service_id=service_id,
        status="ok",
        created_at=NOW - timedelta(days=32),
    )
    await session.commit()

    before = await discovery.list_services(session, host_id=database.host_id)
    results = {result.table: result for result in await enforce(session, now=NOW)}
    after = await discovery.list_services(session, host_id=database.host_id)

    assert results["services_health_events"].deleted == 2
    surviving = set((await session.scalars(sa.select(ServiceHealthEvent.id))).all())
    assert surviving == {newest}
    assert {oldest, tied_earlier}.isdisjoint(surviving)
    expected = [("ok", NOW - timedelta(days=32))]
    assert [(item.status, item.last_check) for item in before] == expected
    assert [(item.status, item.last_check) for item in after] == expected


async def test_retention_keeps_every_rollback_target_rollback_target_reads(
    database: _Database,
) -> None:
    """Retention keeps the rows ``rollback_target()`` reads, so a rollback still lands right.

    Plan 0.4.4 keeps "the latest successful deployment" at any age because it is the
    rollback target, and :func:`app.services.deployments.rollback_target` defines that row:
    the newest succeeded deployment of one host and target whose ``to_sha`` is present,
    ordered ``started_at DESC, id DESC``. The seeded rows make every part of that
    definition bite: a long run that started first and finished last, a newer success
    with no commit sha, an older success, a failure, and a second target on the same host.
    """
    session = database.session
    other_host_id = str(
        (
            await session.execute(sa.insert(Host).values(name="web-2").returning(Host.id))
        ).scalar_one()
    )
    second_target_id = await _insert(
        session,
        DeploymentTarget,
        host_id=database.host_id,
        repo_path="/srv/second",
        remote="origin",
        branch="main",
        service_kind="systemd",
        service_name="second",
    )
    other_target_id = await _insert(
        session,
        DeploymentTarget,
        host_id=other_host_id,
        repo_path="/srv/other",
        remote="origin",
        branch="main",
        service_kind="systemd",
        service_name="other",
    )

    async def deployment(
        host_id: str,
        target_id: int,
        *,
        kind: str,
        status: str,
        started_ago: timedelta,
        finished_ago: timedelta,
        to_sha: str | None,
    ) -> int:
        return await _insert(
            session,
            Deployment,
            host_id=host_id,
            target_id=target_id,
            kind=kind,
            status=status,
            started_at=NOW - started_ago,
            finished_at=NOW - finished_ago,
            to_sha=to_sha,
        )

    superseded = await deployment(
        database.host_id,
        database.target_id,
        kind="deploy",
        status="succeeded",
        started_ago=timedelta(days=200),
        finished_ago=timedelta(days=199, hours=22),
        to_sha="a" * 40,
    )
    # Started first, finished last: the older definition (finished_at) would keep this one.
    long_run = await deployment(
        database.host_id,
        database.target_id,
        kind="deploy",
        status="succeeded",
        started_ago=timedelta(days=196),
        finished_ago=timedelta(days=190),
        to_sha="b" * 40,
    )
    # Started later and finished earlier: this is the rollback target of the pair.
    rollback_target_row = await deployment(
        database.host_id,
        database.target_id,
        kind="deploy",
        status="succeeded",
        started_ago=timedelta(days=193),
        finished_ago=timedelta(days=193) + timedelta(hours=22),
        to_sha="c" * 40,
    )
    # Newer start, but no commit sha: it names nothing to roll back to.
    no_sha = await deployment(
        database.host_id,
        database.target_id,
        kind="deploy",
        status="succeeded",
        started_ago=timedelta(days=190),
        finished_ago=timedelta(days=189, hours=22),
        to_sha=None,
    )
    failure = await deployment(
        database.host_id,
        database.target_id,
        kind="deploy",
        status="failed",
        started_ago=timedelta(days=191),
        finished_ago=timedelta(days=190, hours=22),
        to_sha="d" * 40,
    )
    second_target_success = await deployment(
        database.host_id,
        second_target_id,
        kind="deploy",
        status="succeeded",
        started_ago=timedelta(days=205),
        finished_ago=timedelta(days=204, hours=22),
        to_sha="e" * 40,
    )
    first_success = await deployment(
        other_host_id,
        other_target_id,
        kind="deploy",
        status="succeeded",
        started_ago=timedelta(days=210),
        finished_ago=timedelta(days=209, hours=22),
        to_sha="f" * 40,
    )
    rollback_success = await deployment(
        other_host_id,
        other_target_id,
        kind="rollback",
        status="succeeded",
        started_ago=timedelta(days=205),
        finished_ago=timedelta(days=204, hours=22),
        to_sha="9" * 40,
    )
    inside_window = await deployment(
        database.host_id,
        database.target_id,
        kind="deploy",
        status="failed",
        started_ago=timedelta(days=10),
        finished_ago=timedelta(days=9, hours=22),
        to_sha="1" * 40,
    )
    await session.commit()

    targets = (
        (database.host_id, database.target_id),
        (database.host_id, second_target_id),
        (other_host_id, other_target_id),
    )
    before = {
        pair: await deployments_service.rollback_target(session, pair[0], pair[1])
        for pair in targets
    }

    results = {result.table: result for result in await enforce(session, now=NOW)}

    assert results["deployments"].deleted == 5
    surviving = set((await session.scalars(sa.select(Deployment.id))).all())
    assert surviving == {
        rollback_target_row,
        second_target_success,
        rollback_success,
        inside_window,
    }
    assert {superseded, long_run, no_sha, failure, first_success}.isdisjoint(surviving)
    after = {
        pair: await deployments_service.rollback_target(session, pair[0], pair[1])
        for pair in targets
    }
    assert (
        after
        == before
        == {
            (database.host_id, database.target_id): "c" * 40,
            (database.host_id, second_target_id): "e" * 40,
            (other_host_id, other_target_id): "9" * 40,
        }
    )


async def test_never_expiring_tables_keep_every_row_at_any_age(database: _Database) -> None:
    """Configuration, identity, rule state and service inventory are never deleted by age."""
    session = database.session
    host_id = database.host_id
    await session.execute(
        sa.insert(HostToken),
        [{"host_id": host_id, "token_hash": "hash-" + "a" * 20, "last_four": "abcd"}],
    )
    await session.execute(
        sa.insert(HostLabel), [{"host_id": host_id, "key": "role", "value": "web"}]
    )
    await session.execute(
        sa.insert(LogSource),
        [
            {
                "host_id": host_id,
                "name": "app",
                "path": "/var/log/app.log",
                "allowed_root": "/var/log",
            }
        ],
    )
    await session.execute(
        sa.insert(ServiceCheck),
        [{"host_id": host_id, "kind": "tcp", "target": "127.0.0.1", "port": 80}],
    )
    await session.execute(
        sa.insert(Service),
        [{"host_id": host_id, "signature": "nginx", "display_name": "nginx"}],
    )
    await session.execute(
        sa.insert(AlertRuleOverride),
        [{"rule_id": database.rule_id, "host_id": host_id, "threshold": 95}],
    )
    await session.execute(
        sa.insert(AlertRuleState),
        [
            {
                "host_id": host_id,
                "rule_id": database.rule_id,
                "target": "",
                "state": "ok",
                "last_evaluated_at": NOW - timedelta(days=900),
            }
        ],
    )
    await session.execute(
        sa.insert(Session),
        [
            {
                "user_id": database.user_id,
                "refresh_hash": "expired-" + "a" * 40,
                "expires_at": NOW - timedelta(days=900),
            }
        ],
    )
    await session.commit()

    expected = {
        User: await _count(session, User),
        Host: await _count(session, Host),
        HostToken: await _count(session, HostToken),
        HostLabel: await _count(session, HostLabel),
        LogSource: await _count(session, LogSource),
        DeploymentTarget: await _count(session, DeploymentTarget),
        ServiceCheck: await _count(session, ServiceCheck),
        Service: await _count(session, Service),
        AlertRule: await _count(session, AlertRule),
        AlertRuleOverride: await _count(session, AlertRuleOverride),
        AlertRuleState: await _count(session, AlertRuleState),
        Session: await _count(session, Session),
    }

    results = await enforce(session, now=NOW + timedelta(days=3_650))

    skipped = {result.table for result in results if result.status == "skipped"}
    assert skipped == {
        "users",
        "sessions",
        "hosts",
        "host_tokens",
        "host_labels",
        "log_sources",
        "deployment_targets",
        "service_checks",
        "alert_rules",
        "alert_rule_overrides",
        "alert_rule_state",
        "services",
    }
    for model, before in expected.items():
        assert await _count(session, model) == before, model.__tablename__


# ----------------------------------------------------------------------- bounded batches


async def test_a_backlog_is_deleted_in_batches_of_at_most_ten_thousand(
    database: _Database,
) -> None:
    """25,000 expired rows take at least three statements, and every last one goes."""
    session = database.session
    instance_id = await _insert(
        session,
        AlertInstance,
        host_id=database.host_id,
        rule_id=database.rule_id,
        severity="warning",
        state="resolved",
        started_at=NOW - _PAST_400,
        resolved_at=NOW - _INSIDE_400,
    )
    backlog = 25_000
    await session.execute(
        sa.insert(AlertEvent),
        [
            {
                "instance_id": instance_id,
                "event_type": "notified",
                "created_at": NOW - _PAST_400,
            }
            for _ in range(backlog)
        ],
    )
    await session.commit()

    statements: list[tuple[str, tuple[Any, ...]]] = []

    def _capture(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        if statement.lstrip().startswith("DELETE FROM alert_events"):
            statements.append((statement, tuple(parameters)))

    event.listen(database.engine.sync_engine, "before_cursor_execute", _capture)
    try:
        results = {result.table: result for result in await enforce(session, now=NOW)}
    finally:
        event.remove(database.engine.sync_engine, "before_cursor_execute", _capture)

    assert results["alert_events"].deleted == backlog
    assert await _count(session, AlertEvent) == 0
    assert len(statements) >= 3
    for statement, parameters in statements:
        assert "LIMIT" in statement
        assert BATCH_SIZE in parameters


# ------------------------------------------------------------ failure isolation & reruns


async def test_one_failing_table_does_not_stop_the_rest_and_run_reports_it(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A raising trigger fails one table; every other table is still pruned."""
    session = database.session
    instance_id = await _insert(
        session,
        AlertInstance,
        host_id=database.host_id,
        rule_id=database.rule_id,
        severity="warning",
        state="resolved",
        started_at=NOW - _PAST_400,
        resolved_at=NOW - _INSIDE_400,
    )
    await session.execute(
        sa.insert(AlertEvent),
        [
            {
                "instance_id": instance_id,
                "event_type": "firing",
                "created_at": NOW - _PAST_400,
            }
        ],
    )
    await session.execute(
        sa.insert(JobRun),
        [
            {
                "job": "log_partitions",
                "run_key": "partition:old",
                "started_at": NOW - _PAST_30,
            }
        ],
    )
    await session.execute(
        sa.text(
            "CREATE FUNCTION refuse_delete() RETURNS trigger AS $$ "
            "BEGIN RAISE EXCEPTION 'refusing delete on %', TG_TABLE_NAME; END $$ LANGUAGE plpgsql"
        )
    )
    await session.execute(
        sa.text(
            "CREATE TRIGGER refuse_delete_job_runs BEFORE DELETE ON job_runs "
            "FOR EACH ROW EXECUTE FUNCTION refuse_delete()"
        )
    )
    await session.commit()

    results = {result.table: result for result in await enforce(session, now=NOW)}

    failed = results["job_runs"]
    assert failed.status == "failed"
    assert failed.deleted == 0
    assert failed.error is not None
    assert "refusing delete on job_runs" in failed.error
    assert failed.duration_ms >= 0
    # Every other window still did its work.
    assert results["alert_events"].status == "ok"
    assert results["alert_events"].deleted == 1
    assert await _count(session, AlertEvent) == 0
    # The refused prune left the seeded row in place; the run's own progress rows were
    # still written for every table, which is what makes the failure visible.
    survived = await session.scalar(
        sa.select(sa.func.count()).select_from(JobRun).where(JobRun.run_key == "partition:old")
    )
    assert survived == 1
    recorded = await session.scalar(
        sa.select(JobRun.result).where(
            JobRun.job == "retention:job_runs",
            JobRun.run_key == f"retention:job_runs:{NOW:%Y-%m-%dT%H}",
        )
    )
    assert recorded is not None
    assert recorded.startswith("failed: ")

    # The tick itself raises, so the scheduler records the job's last_error.
    @asynccontextmanager
    async def _scope() -> AsyncIterator[AsyncSession]:
        yield session

    monkeypatch.setattr(retention, "session_scope", _scope)
    with pytest.raises(retention.RetentionError) as caught:
        await run(now=NOW)
    assert "job_runs" in str(caught.value)


async def test_a_second_run_in_the_same_hour_refreshes_one_job_runs_row_per_table(
    database: _Database,
) -> None:
    """The upsert makes a duplicated tick a no-op that leaves one progress row."""
    session = database.session
    instance_id = await _insert(
        session,
        AlertInstance,
        host_id=database.host_id,
        rule_id=database.rule_id,
        severity="warning",
        state="resolved",
        started_at=NOW - _PAST_400,
        resolved_at=NOW - _INSIDE_400,
    )
    await session.execute(
        sa.insert(AlertEvent),
        [
            {
                "instance_id": instance_id,
                "event_type": "firing",
                "created_at": NOW - _PAST_400,
            }
        ],
    )
    await session.commit()

    first = {result.table: result for result in await enforce(session, now=NOW)}
    second = {result.table: result for result in await enforce(session, now=NOW)}

    assert first["alert_events"].deleted == 1
    assert second["alert_events"].deleted == 0
    hour = f"{NOW:%Y-%m-%dT%H}"
    for table in ("alert_events", "alert_instances", "deployments", "log_entries"):
        rows = (
            await session.scalars(
                sa.select(JobRun).where(
                    JobRun.job == f"retention:{table}",
                    JobRun.run_key == f"retention:{table}:{hour}",
                )
            )
        ).all()
        assert len(rows) == 1, table
        assert rows[0].result is not None
        assert rows[0].finished_at is not None


# ------------------------------------------------------------------------ log partitions


async def test_an_expired_log_partition_is_dropped_whole_and_sources_survive(
    database: _Database,
) -> None:
    """The log window is enforced by dropping a day, delegated to the logs service."""
    session = database.session
    await logs.ensure_partition(session, OLD_LOG_DAY)
    source_id = await _insert(
        session,
        LogSource,
        host_id=database.host_id,
        name="nginx",
        path="/var/log/nginx/access.log",
        allowed_root="/var/log/nginx",
    )
    old_line = datetime(2026, 4, 1, 8, 0, tzinfo=UTC)
    await session.execute(
        sa.insert(LogEntry),
        [
            {
                "ts": old_line,
                "host_id": database.host_id,
                "source_id": source_id,
                "level": "info",
                "message": "old line",
                "message_size": 8,
            },
            {
                "ts": NOW,
                "host_id": database.host_id,
                "source_id": source_id,
                "level": "info",
                "message": "today line",
                "message_size": 10,
            },
        ],
    )
    await session.commit()

    results = {result.table: result for result in await enforce(session, now=NOW)}

    assert results["log_entries"].status == "ok"
    assert results["log_entries"].deleted == 1
    assert await _partitions(session) == ["log_entries_20260504"]
    assert await _count(session, LogSource) == 1
    assert await _count(session, LogEntry) == 1


# ------------------------------------------------- a refused job_runs write during a tick


async def test_a_refused_job_runs_row_fails_its_table_and_leaves_the_rest_pruned(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A bookkeeping failure is contained: it fails its own table and stops nothing else.

    The trigger refuses the ``retention:alert_events`` progress row, so the write fails
    after that table's ``DELETE`` has run. The guarded bookkeeping rolls the session back
    — undoing the delete with the refused row, so the stale rows survive for the next
    hourly tick to retry — reports the table ``failed`` with the bookkeeping failure's
    text, and the loop goes on to prune the tables after it.
    """
    session = database.session
    host_id = database.host_id
    instance_id = await _insert(
        session,
        AlertInstance,
        host_id=host_id,
        rule_id=database.rule_id,
        severity="warning",
        state="resolved",
        started_at=NOW - _PAST_400,
        resolved_at=NOW - _INSIDE_400,
    )
    await session.execute(
        sa.insert(AlertEvent),
        [
            {
                "instance_id": instance_id,
                "event_type": "firing",
                "created_at": NOW - _PAST_400,
            }
        ],
    )
    # ``host_actions`` is the sixth window after ``alert_events``, so its prune shows the
    # loop kept going after the refused bookkeeping write.
    await session.execute(
        sa.insert(HostAction),
        [
            {
                "host_id": host_id,
                "user_id": database.user_id,
                "action": "docker.restart",
                "args_digest": "c" * 64,
                "args_summary": "container=web",
                "result": "ok",
                "started_at": NOW - _PAST_180,
            }
        ],
    )
    await session.execute(
        sa.text(
            "CREATE FUNCTION refuse_retention_progress_row() RETURNS trigger AS $$ "
            "BEGIN RAISE EXCEPTION 'refusing the retention progress row for %', NEW.job; "
            "END $$ LANGUAGE plpgsql"
        )
    )
    await session.execute(
        sa.text(
            "CREATE TRIGGER refuse_retention_alert_events_row BEFORE INSERT ON job_runs "
            "FOR EACH ROW WHEN (NEW.job = 'retention:alert_events') "
            "EXECUTE FUNCTION refuse_retention_progress_row()"
        )
    )
    await session.commit()

    @asynccontextmanager
    async def _scope() -> AsyncIterator[AsyncSession]:
        yield session

    monkeypatch.setattr(retention, "session_scope", _scope)
    with pytest.raises(retention.RetentionError) as caught:
        await run(now=NOW)

    message = str(caught.value)
    assert message.startswith("retention failed for alert_events: ")
    assert "refusing the retention progress row for retention:alert_events" in message
    # The prune that was rolled back left the stale row in place for the next tick.
    assert await _count(session, AlertEvent) == 1
    assert await _count(session, HostAction) == 0
    recorded = await session.scalar(
        sa.select(JobRun.result).where(
            JobRun.job == "retention:host_actions",
            JobRun.run_key == f"retention:host_actions:{NOW:%Y-%m-%dT%H}",
        )
    )
    assert recorded is not None
    assert recorded.startswith("removed=1 ")
