"""Integration tests for ``app.services.discovery`` against a real PostgreSQL 17 instance.

What is asserted here is the database's behaviour and this module's persistence
contract, which no double can show: ``UNIQUE NULLS NOT DISTINCT (host_id,
signature, unit)`` really collapsing a systemd-less host's reports into one row per
service through the upsert's ``ON CONFLICT ON CONSTRAINT
uq_services_host_signature_unit``, two overlapping reports for one host both
succeeding and leaving one row, one health event per status change and none per
unchanged report, a service that stopped being marked ``down`` once rather than per
report, a ``service.health`` envelope published only on a change, ``last_check``
reading the host's latest receipt instant rather than the newest event's, and a
database error inside ``apply_inventory`` rolling back to the caller's savepoint so
the surrounding transaction still commits.

The harness is the shared one in ``tests/conftest.py``: the schema is the one the Alembic
migrations build and it is truncated around every test, the host comes from ``make_host``,
and ``reset_singletons`` clears the realtime hub between tests.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy import event
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.db.models import Host, Service, ServiceHealthEvent
from app.schemas.agent import (
    InventoryBlock,
    ListeningPort,
    ProcessInfo,
    ServiceCheckResult,
    ServiceSignalIn,
    SystemdUnit,
)
from app.schemas.common import AppError, ErrorCode
from app.services import discovery, realtime

pytestmark = pytest.mark.integration

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_NAME = "sim-host-a"


@dataclass
class _Database:
    """The session, factory, host and hub subscription one test works with."""

    session: AsyncSession
    factory: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    host: Host
    subscriber: realtime.Subscriber

    def published(self) -> list[tuple[str, dict[str, Any]]]:
        """Return and clear the envelopes published to this host's topic."""
        return [(envelope.type, dict(envelope.data)) for envelope in self.subscriber.drain()]


@pytest.fixture(autouse=True)
def _fresh_discovery_state() -> Iterator[None]:
    """Forget the per-host detection cache between tests, as a fresh process would."""
    discovery._detections_by_host.clear()
    yield
    discovery._detections_by_host.clear()


@pytest.fixture
async def database(
    db_session: AsyncSession,
    db_engine: AsyncEngine,
    make_host: Callable[..., Any],
) -> _Database:
    """The shared session over the migrated schema, its host and this host's hub subscription."""
    host, _token = await make_host(name=HOST_NAME)
    hub = realtime.hub
    hub.mark_host_known(host.id)
    subscriber = hub.register(object(), 1, "operator", now=NOW)
    assert await hub.subscribe(subscriber, [f"host:{host.id}"]) == [f"host:{host.id}"]
    return _Database(
        session=db_session,
        factory=async_sessionmaker(bind=db_engine, expire_on_commit=False),
        engine=db_engine,
        host=host,
        subscriber=subscriber,
    )


# --------------------------------------------------------------------------- fixtures


def _port(port: int, process: str | None, pid: int | None = None) -> ListeningPort:
    return ListeningPort(protocol="tcp", address="127.0.0.1", port=port, pid=pid, process=process)


def _inventory(
    *,
    processes: Sequence[ProcessInfo] = (),
    ports: Sequence[ListeningPort] = (),
    units: Sequence[SystemdUnit] = (),
    systemd: bool = False,
    hostname: str = HOST_NAME,
) -> InventoryBlock:
    return InventoryBlock(
        hostname=hostname,
        listening_ports=list(ports),
        processes=list(processes),
        units=list(units),
        systemd=systemd,
    )


def _sim_inventory(*, redis: bool = True) -> InventoryBlock:
    """The simulated host's shape: nginx on 80, optionally redis on 6379."""
    processes = [ProcessInfo(pid=21, name="nginx")]
    ports = [_port(80, "nginx", 21)]
    if redis:
        processes.append(ProcessInfo(pid=55, name="redis-server"))
        ports.append(_port(6379, "redis-server", 55))
    return _inventory(processes=processes, ports=ports)


def _signal(
    signature: str,
    *,
    unit: str | None = None,
    state: str = "",
    ports: Sequence[int] = (),
    checks: Sequence[ServiceCheckResult] = (),
) -> ServiceSignalIn:
    return ServiceSignalIn(
        signature=signature,
        unit=unit,
        state=state,
        ports=list(ports),
        checks=list(checks),
    )


async def _report(
    database: _Database,
    inventory: InventoryBlock,
    signals: Sequence[ServiceSignalIn] = (),
    *,
    now: datetime = NOW,
) -> list[discovery.Transition]:
    """Run one report the way ingest does: stamp the host, apply, commit, drop the identity map.

    ``ingest._apply_host_updates`` stamps ``hosts.last_report_at`` with the report's
    receipt moment in the same transaction discovery runs in — the instant
    ``list_services`` answers as a service's ``last_check`` — so the helper writes it on
    the host row here. Expunging the session between reports is what forces the next
    upsert to reach PostgreSQL, so the assertions below depend on the database's NULLS
    NOT DISTINCT matching and on the stored host row rather than on an identity-map
    cache hit.
    """
    host = await database.session.get(Host, database.host.id)
    assert host is not None
    host.last_report_at = now
    transitions = await discovery.apply_inventory(
        database.session, host, inventory, signals, now=now
    )
    await database.session.commit()
    database.session.expunge_all()
    return transitions


async def _services(session: AsyncSession) -> list[Service]:
    return list(
        (await session.execute(sa.select(Service).order_by(Service.signature, Service.id)))
        .scalars()
        .all()
    )


async def _events(session: AsyncSession, service_id: int) -> list[ServiceHealthEvent]:
    return list(
        (
            await session.execute(
                sa.select(ServiceHealthEvent)
                .where(ServiceHealthEvent.service_id == service_id)
                .order_by(ServiceHealthEvent.created_at, ServiceHealthEvent.id)
            )
        )
        .scalars()
        .all()
    )


# --------------------------------------------------------------------------- persistence


async def test_three_identical_reports_leave_two_services_and_one_event_each(
    database: _Database,
) -> None:
    """Validation case 2 (and 6): NULLS NOT DISTINCT keeps one row per service."""
    for index in range(3):
        await _report(database, _sim_inventory(), now=NOW + timedelta(seconds=30 * index))

    services = await _services(database.session)
    assert sorted(service.signature for service in services) == ["nginx", "redis"]
    assert all(service.unit is None for service in services)

    for service in services:
        events = await _events(database.session, service.id)
        assert [event.status for event in events] == ["ok"]
        assert events[0].detail == "present"
        assert service.first_seen_at == NOW
        assert service.last_seen_at == NOW + timedelta(seconds=60)


async def test_first_seen_at_is_never_rewritten_by_a_later_report(database: _Database) -> None:
    await _report(database, _sim_inventory(), now=NOW)
    await _report(database, _sim_inventory(), now=NOW + timedelta(minutes=5))

    first = {service.signature: service for service in await _services(database.session)}
    assert first["nginx"].first_seen_at == NOW
    assert first["nginx"].last_seen_at == NOW + timedelta(minutes=5)


async def _wait_for_a_lock_waiter(session: AsyncSession) -> None:
    """Block until another backend is waiting on a lock this session's transaction holds.

    The gate that makes the overlap below deterministic: the second report has issued its
    ``INSERT`` and is queued behind the first session's uncommitted rows, so committing
    the first session is what releases it — the exact ordering that a check-then-act
    lookup turned into a unique-constraint error.
    """
    for _ in range(1_000):
        waiting = await session.scalar(
            sa.text(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() AND pid <> pg_backend_pid() "
                "AND wait_event_type = 'Lock'"
            )
        )
        if waiting:
            return
        await asyncio.sleep(0.005)
    pytest.fail("the overlapping apply_inventory never waited on a lock")


async def test_two_overlapping_reports_for_one_service_both_succeed_with_one_row(
    database: _Database,
) -> None:
    """The constraint resolves the race instead of raising on the loser of two reports.

    Two sessions apply one report for the same host at overlapping moments. The first
    inserts the new rows and holds them uncommitted; the second blocks on the unique
    index until the first commits and then takes the ``ON CONFLICT`` update path
    instead of failing on ``uq_services_host_signature_unit``. A check-then-act lookup
    would have let the second session miss the uncommitted row and raise
    ``IntegrityError`` once the first committed — which ``ingest`` turns into a
    rolled-back discovery savepoint and a failing ``ingest_discovery`` stage.
    """
    first = database.session
    host = await first.get(Host, database.host.id)
    assert host is not None
    transitions = await discovery.apply_inventory(first, host, _sim_inventory(), now=NOW)

    later = NOW + timedelta(seconds=30)
    second = database.factory()
    try:
        other_host = await second.get(Host, database.host.id)
        assert other_host is not None
        overlapping = asyncio.create_task(
            discovery.apply_inventory(second, other_host, _sim_inventory(), now=later)
        )
        await _wait_for_a_lock_waiter(first)
        await first.commit()
        assert await overlapping == []
        await second.commit()
    finally:
        await second.close()

    assert [(item.signature, item.from_status, item.to_status) for item in transitions] == [
        ("nginx", "unknown", "ok"),
        ("redis", "unknown", "ok"),
    ]
    services = await _services(database.session)
    assert [(service.signature, service.unit) for service in services] == [
        ("nginx", None),
        ("redis", None),
    ]
    assert [service.first_seen_at for service in services] == [NOW, NOW]
    assert [service.last_seen_at for service in services] == [later, later]
    # The second report lands after the first committed, so it reads the first
    # report's events as the current state and appends none of its own.
    for service in services:
        assert [event.status for event in await _events(database.session, service.id)] == ["ok"]


async def test_removing_redis_appends_one_down_event_and_keeps_its_row(
    database: _Database,
) -> None:
    """Validation case 3: stopping a service flips it down once, and only it."""
    await _report(database, _sim_inventory(), now=NOW)
    database.published()
    before = {service.signature: service for service in await _services(database.session)}

    transitions = await _report(
        database, _sim_inventory(redis=False), now=NOW + timedelta(seconds=30)
    )

    assert [(item.signature, item.from_status, item.to_status) for item in transitions] == [
        ("redis", "ok", "down")
    ]
    after = {service.signature: service for service in await _services(database.session)}
    assert set(after) == {"nginx", "redis"}
    assert after["redis"].id == before["redis"].id

    events = await _events(database.session, after["redis"].id)
    assert [event.status for event in events] == ["ok", "down"]
    assert events[-1].detail == "process missing"
    assert events[-1].latency_ms is None
    assert [event.status for event in await _events(database.session, after["nginx"].id)] == ["ok"]

    published = database.published()
    assert [item[0] for item in published] == ["service.health"]
    assert published[0][1]["status"] == "down"
    assert published[0][1]["signature"] == "redis"
    assert published[0][1]["service_id"] == after["redis"].id


async def test_a_service_already_down_appends_nothing_more(database: _Database) -> None:
    await _report(database, _sim_inventory(), now=NOW)
    await _report(database, _sim_inventory(redis=False), now=NOW + timedelta(seconds=30))
    database.published()

    transitions = await _report(
        database, _sim_inventory(redis=False), now=NOW + timedelta(seconds=60)
    )

    assert transitions == []
    assert database.published() == []
    redis = next(
        service for service in await _services(database.session) if service.signature == "redis"
    )
    assert [event.status for event in await _events(database.session, redis.id)] == ["ok", "down"]


async def test_a_changed_status_writes_one_event_and_publishes_it(database: _Database) -> None:
    await _report(
        database,
        _sim_inventory(),
        [
            _signal(
                "redis",
                state="active",
                ports=[6379],
                checks=[
                    ServiceCheckResult(name="redis-tcp", status="down", detail="connection refused")
                ],
            )
        ],
        now=NOW,
    )

    database.published()
    redis = next(
        service for service in await _services(database.session) if service.signature == "redis"
    )
    events = await _events(database.session, redis.id)
    assert [event.status for event in events] == ["down"]
    assert events[0].detail == "redis-tcp: connection refused"

    transitions = await _report(
        database,
        _sim_inventory(),
        [
            _signal(
                "redis",
                state="active",
                ports=[6379],
                checks=[ServiceCheckResult(name="redis-tcp", status="ok", latency_ms=4)],
            )
        ],
        now=NOW + timedelta(seconds=30),
    )

    assert [(item.from_status, item.to_status) for item in transitions] == [("down", "ok")]
    events = await _events(database.session, redis.id)
    assert [event.status for event in events] == ["down", "ok"]
    assert events[-1].detail == "checks ok"
    assert events[-1].latency_ms == 4

    published = database.published()
    assert len(published) == 1
    assert published[0][1]["status"] == "ok"
    assert published[0][1]["latency_ms"] == 4


async def test_a_systemd_less_host_records_a_null_unit_even_when_the_agent_names_one(
    database: _Database,
) -> None:
    """Validation case 5 at the persistence level: no fabricated unit name."""
    inventory = _inventory(
        processes=[ProcessInfo(pid=21, name="nginx")],
        ports=[_port(80, "nginx", 21)],
        units=[SystemdUnit(name="nginx.service", active_state="active")],
        systemd=False,
    )

    await _report(database, inventory, now=NOW)

    services = await _services(database.session)
    assert [(service.signature, service.unit) for service in services] == [("nginx", None)]
    assert [event.status for event in await _events(database.session, services[0].id)] == ["ok"]


async def test_a_systemd_host_records_the_unit_it_matched(database: _Database) -> None:
    inventory = _inventory(
        units=[SystemdUnit(name="nginx.service", active_state="active")],
        systemd=True,
    )

    await _report(database, inventory, now=NOW)

    services = await _services(database.session)
    assert [(service.signature, service.unit) for service in services] == [
        ("nginx", "nginx.service")
    ]


async def test_a_generic_listener_becomes_a_row_and_goes_down_when_it_stops(
    database: _Database,
) -> None:
    """Validation case 4 at the persistence level."""
    noisy = _inventory(
        processes=[ProcessInfo(pid=90, name="mysteryd")],
        ports=[_port(9999, "mysteryd", 90)],
    )
    await _report(database, noisy, now=NOW)

    generic = next(
        service for service in await _services(database.session) if service.signature == "generic"
    )
    assert generic.display_name == "mysteryd"
    assert generic.unit is None
    assert [event.status for event in await _events(database.session, generic.id)] == ["ok"]

    await _report(database, _sim_inventory(), now=NOW + timedelta(seconds=30))

    assert [event.status for event in await _events(database.session, generic.id)] == ["ok", "down"]


async def test_an_empty_inventory_returns_no_transitions_and_writes_nothing(
    database: _Database,
) -> None:
    """Validation case 7, and the collection-failure guard behind it."""
    assert await _report(database, _inventory(), now=NOW) == []
    assert await _services(database.session) == []
    assert database.published() == []

    await _report(database, _sim_inventory(), now=NOW)
    database.published()
    assert await _report(database, _inventory(), now=NOW + timedelta(seconds=30)) == []
    assert database.published() == []
    assert sorted(service.signature for service in await _services(database.session)) == [
        "nginx",
        "redis",
    ]


async def test_an_inventory_matching_no_signature_marks_every_service_down(
    database: _Database,
) -> None:
    """A report that detects nothing handles no row, so every stored service goes down.

    The process the report lists matches no catalogue signature and it holds no
    listening socket, so ``handled`` is empty: the read must still return every
    service row the host already had — one ``down`` event each — and no generic
    row is invented for the unmatched process.
    """
    await _report(database, _sim_inventory(), now=NOW)
    before = {service.signature: service for service in await _services(database.session)}
    database.published()

    transitions = await _report(
        database,
        _inventory(processes=[ProcessInfo(pid=91, name="anotherd")]),
        now=NOW + timedelta(seconds=30),
    )

    assert [(item.signature, item.from_status, item.to_status) for item in transitions] == [
        ("nginx", "ok", "down"),
        ("redis", "ok", "down"),
    ]
    after = {service.signature: service for service in await _services(database.session)}
    assert set(after) == {"nginx", "redis"}
    for signature, service in after.items():
        assert service.id == before[signature].id
        events = await _events(database.session, service.id)
        assert [event.status for event in events] == ["ok", "down"]
        assert events[-1].detail == "process missing"
        assert events[-1].created_at == NOW + timedelta(seconds=30)

    published = database.published()
    assert [(item[0], item[1]["signature"]) for item in published] == [
        ("service.health", "nginx"),
        ("service.health", "redis"),
    ]


async def test_a_signal_only_signature_is_recorded_as_down(database: _Database) -> None:
    """A check naming a catalogue signature the host does not run reads down."""
    await _report(
        database,
        _inventory(processes=[ProcessInfo(pid=21, name="nginx")], ports=[_port(80, "nginx", 21)]),
        [
            _signal(
                "postgres",
                state="unknown",
                checks=[
                    ServiceCheckResult(
                        name="postgres-tcp", status="down", detail="connection refused"
                    )
                ],
            )
        ],
        now=NOW,
    )

    services = {service.signature: service for service in await _services(database.session)}
    assert set(services) == {"nginx", "postgres"}
    events = await _events(database.session, services["postgres"].id)
    assert [event.status for event in events] == ["down"]
    # Absence is decided before the checks, so the detail names the missing process
    # rather than the probe's own reason: the host does not run postgres at all.
    assert events[0].detail == "process missing"


async def test_a_database_error_rolls_back_to_the_callers_savepoint(database: _Database) -> None:
    """Validation case 8: the bulkhead keeps a discovery defect out of the report."""

    def _fail_health_insert(conn: Any, cursor: Any, statement: str, *args: Any) -> None:
        if statement.lstrip().upper().startswith("INSERT INTO SERVICES_HEALTH_EVENTS"):
            raise SQLAlchemyError("injected discovery failure")

    async def _ingest_like(inventory: InventoryBlock) -> list[discovery.Transition]:
        """What ingest does around discovery: one savepoint, rolled back on failure."""
        try:
            async with database.session.begin_nested():
                return await discovery.apply_inventory(
                    database.session, database.host, inventory, now=NOW
                )
        except SQLAlchemyError:
            return []

    event.listen(database.engine.sync_engine, "before_cursor_execute", _fail_health_insert)
    try:
        database.host.status = "up"
        transitions = await _ingest_like(_sim_inventory())
        await database.session.commit()
    finally:
        event.remove(database.engine.sync_engine, "before_cursor_execute", _fail_health_insert)

    assert transitions == []
    assert await _services(database.session) == []
    assert (
        await database.session.scalar(sa.select(sa.func.count()).select_from(ServiceHealthEvent))
    ) == 0
    # The report's own work — modelled here by the host row ingest updates — still
    # commits: the failure was rolled back to the savepoint, not past it.
    status = await database.session.scalar(
        sa.select(Host.status).where(Host.id == database.host.id)
    )
    assert status == "up"


async def test_apply_inventory_reads_every_touched_services_latest_event_once(
    database: _Database,
) -> None:
    """One health-event read covers the whole report: candidates and stale rows alike.

    The previous status of every service the report touches comes out of one
    batched newest-event read over the union of the candidates and the host's
    stale rows — taken before any event is appended — rather than one statement
    per existing candidate plus one per stale row. The report below has two
    candidates (nginx unchanged, postgres newly discovered with no event yet) and
    three stale rows (redis, mysql and a generic listener), and must still record
    exactly what the per-service reads recorded: unchanged nginx appends nothing,
    new postgres opens its first event from ``unknown``, and each stale row that
    was not already ``down`` takes one ``down`` event.
    """
    await _report(
        database,
        _inventory(
            processes=[
                ProcessInfo(pid=21, name="nginx"),
                ProcessInfo(pid=55, name="redis-server"),
                ProcessInfo(pid=66, name="mysqld"),
                ProcessInfo(pid=90, name="mysteryd"),
            ],
            ports=[
                _port(80, "nginx", 21),
                _port(6379, "redis-server", 55),
                _port(3306, "mysqld", 66),
                _port(9999, "mysteryd", 90),
            ],
        ),
        now=NOW,
    )
    database.published()

    statements: list[str] = []

    def _record(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        statements.append(statement)

    inventory = _inventory(
        processes=[ProcessInfo(pid=21, name="nginx"), ProcessInfo(pid=77, name="postgres")],
        ports=[_port(80, "nginx", 21), _port(5432, "postgres", 77)],
    )
    event.listen(database.engine.sync_engine, "before_cursor_execute", _record)
    try:
        transitions = await _report(database, inventory, now=NOW + timedelta(seconds=30))
    finally:
        event.remove(database.engine.sync_engine, "before_cursor_execute", _record)

    health_reads = [
        statement
        for statement in statements
        if statement.lstrip().upper().startswith("SELECT")
        and "FROM services_health_events" in statement
    ]
    assert len(health_reads) == 1
    assert health_reads[0].lstrip().upper().startswith("SELECT DISTINCT ON")

    assert [(item.signature, item.from_status, item.to_status) for item in transitions] == [
        ("postgres", "unknown", "ok"),
        ("redis", "ok", "down"),
        ("mysql", "ok", "down"),
        ("generic", "ok", "down"),
    ]
    stored = {service.signature: service for service in await _services(database.session)}
    assert {
        signature: [event.status for event in await _events(database.session, service.id)]
        for signature, service in stored.items()
    } == {
        "nginx": ["ok"],
        "postgres": ["ok"],
        "redis": ["ok", "down"],
        "mysql": ["ok", "down"],
        "generic": ["ok", "down"],
    }
    assert stored["generic"].display_name == "mysteryd"
    assert (await _events(database.session, stored["redis"].id))[-1].detail == "process missing"
    assert (await _events(database.session, stored["redis"].id))[-1].latency_ms is None

    published = database.published()
    assert [(kind, data["signature"], data["status"]) for kind, data in published] == [
        ("service.health", "postgres", "ok"),
        ("service.health", "redis", "down"),
        ("service.health", "mysql", "down"),
        ("service.health", "generic", "down"),
    ]


# --------------------------------------------------------------------------- read path


async def test_list_services_is_empty_for_a_host_with_no_services(database: _Database) -> None:
    """Validation case 9, first half: no services is an empty list, never an error."""
    assert await discovery.list_services(database.session, host_id=database.host.id) == []


async def test_list_services_reports_status_last_check_process_and_ports(
    database: _Database,
) -> None:
    await _report(database, _sim_inventory(), now=NOW)

    listed = await discovery.list_services(database.session, host_id=database.host.id)

    assert [item.service.signature for item in listed] == ["nginx", "redis"]
    nginx, redis = listed
    assert nginx.status == "ok"
    assert nginx.service.status == "ok"
    assert nginx.last_check == NOW
    assert nginx.service.ports == [80]
    assert nginx.service.process == "nginx"
    assert nginx.service.unit is None
    assert nginx.service.display_name == "nginx"
    assert redis.service.ports == [6379]
    assert redis.service.process == "redis-server"
    assert redis.service.display_name == "Redis"

    filtered = await discovery.list_services(database.session, signature="redis")
    assert [item.service.signature for item in filtered] == ["redis"]


async def test_list_services_reports_no_process_for_a_service_the_host_did_not_name(
    database: _Database,
) -> None:
    """A detection the host named no process for reads ``process: null``, not an empty string."""
    await _report(
        database,
        _inventory(ports=[_port(80, None)]),
        [_signal("mysql", ports=(3306,))],
        now=NOW,
    )

    listed = await discovery.list_services(database.session, host_id=database.host.id)

    assert [(item.service.signature, item.service.process) for item in listed] == [
        ("mysql", None),
        ("nginx", None),
    ]


async def test_list_services_reads_one_event_per_service_in_two_statements(
    database: _Database,
) -> None:
    """The list reads one row per service — its newest event — in a fixed two statements.

    ``services_health_events`` is a transition log kept for 30 days, so a service
    that flaps accumulates an event per change: a list read that fetched every
    transition would grow with that table while the fleet stayed the same size.
    The page therefore costs one statement for the services and one for their
    newest events, and the health-event read returns one row per service on the
    page however many events those services recorded.
    """
    inventories = [
        _sim_inventory(redis=True),
        _sim_inventory(redis=False),
        _sim_inventory(redis=True),
        _sim_inventory(redis=False),
        _sim_inventory(redis=True),
    ]
    for step, inventory in enumerate(inventories):
        await _report(database, inventory, now=NOW + timedelta(seconds=30 * step))
    newest = NOW + timedelta(seconds=30 * (len(inventories) - 1))

    stored = 0
    for service in await _services(database.session):
        stored += len(await _events(database.session, service.id))
    assert stored == 6

    rows_returned: list[int] = []

    def _record(conn: Any, cursor: Any, statement: str, *args: Any) -> None:
        rows_returned.append(int(cursor.rowcount))

    event.listen(database.engine.sync_engine, "after_cursor_execute", _record)
    try:
        listed = await discovery.list_services(database.session, host_id=database.host.id)
    finally:
        event.remove(database.engine.sync_engine, "after_cursor_execute", _record)

    # Two statements, and the second one answers two rows for six stored events:
    # nginx's single ``ok`` and redis's newest, not redis's five transitions. Both rows
    # read ``last_check`` at the host's latest receipt instant — nginx's only event is
    # still at NOW, which is why the event's own timestamp is not what the column reports.
    assert rows_returned == [2, 2]
    assert [(item.service.signature, item.status, item.last_check) for item in listed] == [
        ("nginx", "ok", newest),
        ("redis", "ok", newest),
    ]


async def test_list_services_reads_the_later_event_when_two_share_an_instant(
    database: _Database,
) -> None:
    """Two transitions at one instant still resolve to the newest event, by identity.

    ``created_at`` alone cannot order two transitions recorded with the same
    injected clock, so the read breaks the tie on the identity, as every
    latest-event read in the module does, and reports the later row.
    """
    await _report(database, _sim_inventory(redis=True), now=NOW)
    await _report(database, _sim_inventory(redis=False), now=NOW)

    listed = await discovery.list_services(database.session, host_id=database.host.id)

    redis = next(item for item in listed if item.service.signature == "redis")
    assert redis.status == "down"
    assert redis.service.status == "down"
    assert redis.last_check == NOW


async def test_a_healthy_services_last_check_advances_at_one_event(
    database: _Database,
) -> None:
    """Each identical report re-checks the service without appending a health event.

    The health history is a transition log, so a service that stays ``ok`` keeps one
    event at its discovery instant; ``last_check`` is the host's latest receipt instant,
    so it moves with every report instead of freezing at that event — the column exists
    to say when the service was last checked, not when it last changed state.
    """
    for step in range(3):
        await _report(database, _sim_inventory(), now=NOW + timedelta(seconds=30 * step))
    newest = NOW + timedelta(seconds=60)

    listed = await discovery.list_services(database.session, host_id=database.host.id)

    assert [(item.service.signature, item.status, item.last_check) for item in listed] == [
        ("nginx", "ok", newest),
        ("redis", "ok", newest),
    ]
    for item in listed:
        assert [event.status for event in await _events(database.session, item.service.id)] == [
            "ok"
        ]


async def test_a_service_down_on_a_reporting_host_reads_the_fresh_report_as_its_last_check(
    database: _Database,
) -> None:
    """A stopped service is re-evaluated on every report, so its last check is the latest one.

    Redis keeps one row whose ``last_seen_at`` froze at the report that still saw it and
    one ``down`` event at the report that stopped seeing it; the host keeps reporting
    without it, so the next report re-checks the row as ``down`` and advances the host's
    ``last_report_at`` without appending an event. ``last_check`` must read that fresh
    receipt instant — neither the frozen ``last_seen_at`` nor the older event's time.
    """
    later = NOW + timedelta(seconds=30)
    later_still = NOW + timedelta(seconds=60)
    await _report(database, _sim_inventory(), now=NOW)
    await _report(database, _sim_inventory(redis=False), now=later)
    await _report(database, _sim_inventory(redis=False), now=later_still)

    listed = await discovery.list_services(database.session, host_id=database.host.id)
    assert [(item.service.signature, item.status, item.last_check) for item in listed] == [
        ("nginx", "ok", later_still),
        ("redis", "down", later_still),
    ]
    redis = next(item for item in listed if item.service.signature == "redis")
    assert redis.service.last_seen_at == NOW
    events = await _events(database.session, redis.service.id)
    assert [(event.status, event.created_at) for event in events] == [
        ("ok", NOW),
        ("down", later),
    ]


async def test_list_services_orders_by_host_name_then_signature(database: _Database) -> None:
    other = Host(name="sim-host-b")
    database.session.add(other)
    await database.session.commit()

    await _report(database, _sim_inventory(), now=NOW)
    await discovery.apply_inventory(database.session, other, _sim_inventory(), now=NOW)
    await database.session.commit()

    listed = await discovery.list_services(database.session)

    owners = {service.id: service.host_id for service in await _services(database.session)}
    assert [item.service.signature for item in listed] == ["nginx", "redis", "nginx", "redis"]
    assert [owners[item.service.id] for item in listed] == [
        database.host.id,
        database.host.id,
        other.id,
        other.id,
    ]


async def test_a_never_probed_service_reads_unknown_with_no_last_check(
    database: _Database,
) -> None:
    """A row with no health event yet is listed, not hidden, and is not healthy.

    The host has reported (``last_report_at`` is set), and the row still carries no
    ``last_check``: ``last_check`` is the instant a check was recorded for the service,
    so a service that was never probed has none.
    """
    host = await database.session.get(Host, database.host.id)
    assert host is not None
    host.last_report_at = NOW
    database.session.add(
        Service(
            host_id=database.host.id,
            signature="nginx",
            display_name="nginx",
            unit=None,
            first_seen_at=NOW,
            last_seen_at=NOW,
        )
    )
    await database.session.commit()

    listed = await discovery.list_services(database.session, host_id=database.host.id)

    assert [(item.status, item.last_check) for item in listed] == [("unknown", None)]
    assert listed[0].service.status == "unknown"


async def test_a_generic_service_follows_the_process_its_name_came_from(
    database: _Database,
) -> None:
    await _report(
        database,
        _inventory(
            processes=[ProcessInfo(pid=90, name="mysteryd")],
            ports=[_port(9999, "mysteryd", 90)],
        ),
        now=NOW,
    )
    await _report(
        database,
        _inventory(
            processes=[ProcessInfo(pid=91, name="anotherd")],
            ports=[_port(9100, "anotherd", 91)],
        ),
        now=NOW + timedelta(seconds=30),
    )

    generic = next(
        service for service in await _services(database.session) if service.signature == "generic"
    )
    assert generic.display_name == "anotherd"
    assert generic.first_seen_at == NOW
    assert generic.last_seen_at == NOW + timedelta(seconds=30)


async def test_list_services_clamps_a_zero_limit_to_one_page_of_one(database: _Database) -> None:
    await _report(database, _sim_inventory(), now=NOW)

    assert len(await discovery.list_services(database.session, limit=0)) == 1


async def test_health_history_raises_not_found_for_an_unknown_service(database: _Database) -> None:
    """Validation case 9, second half."""
    with pytest.raises(AppError) as caught:
        await discovery.health_history(database.session, 999_999)

    assert caught.value.code is ErrorCode.not_found
    assert caught.value.status_code == 404


async def test_health_history_returns_transitions_oldest_first_within_the_window(
    database: _Database,
) -> None:
    await _report(database, _sim_inventory(), now=NOW)
    await _report(database, _sim_inventory(redis=False), now=NOW + timedelta(seconds=30))
    redis = next(
        service for service in await _services(database.session) if service.signature == "redis"
    )

    history = await discovery.health_history(database.session, redis.id)

    assert [event.status for event in history] == ["ok", "down"]
    assert history[0].created_at == NOW
    assert history[1].created_at == NOW + timedelta(seconds=30)
    assert history[1].detail == "process missing"

    windowed = await discovery.health_history(
        database.session, redis.id, start=NOW + timedelta(seconds=10)
    )
    assert [event.status for event in windowed] == ["down"]

    bounded = await discovery.health_history(
        database.session, redis.id, stop=NOW + timedelta(seconds=10)
    )
    assert [event.status for event in bounded] == ["ok"]

    # Half-open on ``stop``: the transition at exactly NOW+30s falls outside a window that
    # ends there, while ``start`` includes the transition at exactly NOW.
    half_open = await discovery.health_history(
        database.session, redis.id, stop=NOW + timedelta(seconds=30)
    )
    assert [event.status for event in half_open] == ["ok"]

    inclusive_start = await discovery.health_history(database.session, redis.id, start=NOW)
    assert [event.status for event in inclusive_start] == ["ok", "down"]

    capped = await discovery.health_history(database.session, redis.id, limit=1)
    assert [event.status for event in capped] == ["ok"]


async def test_health_history_caps_every_read_at_its_default_page(
    database: _Database,
) -> None:
    """No read is uncapped: ``limit`` defaults to the 500-row page and ``None`` is refused."""
    await _report(database, _sim_inventory(), now=NOW)
    await _report(database, _sim_inventory(redis=False), now=NOW + timedelta(seconds=30))
    redis = next(
        service for service in await _services(database.session) if service.signature == "redis"
    )
    seeded = discovery.HEALTH_HISTORY_DEFAULT_LIMIT + 50
    await database.session.execute(
        sa.insert(ServiceHealthEvent),
        [
            {
                "service_id": redis.id,
                "status": "ok" if index % 2 == 0 else "down",
                "created_at": NOW + timedelta(seconds=index + 31),
            }
            for index in range(seeded)
        ],
    )
    await database.session.commit()
    oldest_first = [NOW, NOW + timedelta(seconds=30)] + [
        NOW + timedelta(seconds=offset + 31) for offset in range(seeded)
    ]

    page = await discovery.health_history(database.session, redis.id)

    assert discovery.HEALTH_HISTORY_DEFAULT_LIMIT == 500
    assert [event.created_at for event in page] == oldest_first[
        : discovery.HEALTH_HISTORY_DEFAULT_LIMIT
    ]

    wider = await discovery.health_history(
        database.session, redis.id, limit=discovery.MAX_LIST_LIMIT
    )
    assert [event.created_at for event in wider] == oldest_first

    with pytest.raises(TypeError):
        await discovery.health_history(database.session, redis.id, limit=None)


async def test_health_history_refuses_a_naive_bound_and_an_inverted_window(
    database: _Database,
) -> None:
    await _report(database, _sim_inventory(), now=NOW)
    service = (await _services(database.session))[0]

    with pytest.raises(AppError) as naive:
        await discovery.health_history(
            database.session, service.id, start=datetime(2026, 5, 4, 10, 0)
        )
    assert naive.value.code is ErrorCode.validation_error

    with pytest.raises(AppError) as inverted:
        await discovery.health_history(
            database.session, service.id, start=NOW, stop=NOW - timedelta(seconds=1)
        )
    assert inverted.value.code is ErrorCode.invalid_range


async def test_forget_host_drops_the_remembered_ports_and_process(database: _Database) -> None:
    await _report(database, _sim_inventory(), now=NOW)
    discovery.forget_host(database.host.id)

    listed = await discovery.list_services(database.session, host_id=database.host.id)
    assert [item.service.ports for item in listed] == [[], []]
    assert [item.service.process for item in listed] == [None, None]
