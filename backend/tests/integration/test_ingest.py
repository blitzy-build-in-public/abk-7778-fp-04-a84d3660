"""Integration tests for ``app.services.ingest`` against a real PostgreSQL 17 instance.

What is asserted here is the ordering and durability contract no double can show: the
host row, the ``up`` availability interval, the evaluator's writes and the discovery's
writes are committed before the time-series store is touched, a storage outage therefore
rolls nothing back and its retry is a duplicate that still writes the samples, a
duplicate skips evaluation and discovery while its samples land at the original
``collected_at``, and a defect in the evaluator or in discovery costs only that part of
the report because each runs in its own savepoint.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` — the one environment key the backend
reads its database from — and the run is skipped when it is unset, so a unit-only run
needs no database. Every test works in its own throwaway schema holding the whole ORM
metadata and dropped on the way out, and the time-series store is a recording fake: no
test touches InfluxDB.
"""

from __future__ import annotations

import logging
import os
import sys
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

from app.db.models import (
    AlertInstance,
    AlertRule,
    AlertRuleState,
    Base,
    Host,
    HostAction,
    HostStatusEvent,
    JobRun,
    Service,
    ServiceHealthEvent,
)
from app.schemas.agent import AgentReport, InventoryBlock, ListeningPort, ProcessInfo, ReportAck
from app.schemas.common import AppError, ErrorCode
from app.services import ingest, realtime, topology

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

HOST_NAME = "web-1"
COLLECTED_AT = datetime(2026, 5, 4, 10, 15, 0, tzinfo=UTC)
NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
LATER = datetime(2026, 5, 4, 10, 16, 0, tzinfo=UTC)

# One report's points: cpu and mem, one per filesystem and one per interface.
DEFAULT_POINT_COUNT = 6
SUMMARY_MEMBERS = {
    "host_id",
    "cpu_percent",
    "mem_percent",
    "disk_percent",
    "net_recv_bps",
    "net_sent_bps",
}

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
_DISKS: tuple[dict[str, Any], ...] = (
    {
        "device": "/dev/vda1",
        "path": "/",
        "fstype": "ext4",
        "used_percent": 71.8,
        "used_bytes": 26843545600,
        "free_bytes": 10737418240,
        "total_bytes": 40265318400,
        "inodes_free": 1183422,
    },
    {
        "device": "/dev/vda2",
        "path": "/var",
        "fstype": "ext4",
        "used_percent": 82.5,
        "used_bytes": 42949672960,
        "free_bytes": 21474836480,
        "total_bytes": 64424509440,
        "inodes_free": 402100,
    },
)
_NETS: tuple[dict[str, Any], ...] = (
    {
        "interface": "eth0",
        "recv_bps": 1827341.5,
        "sent_bps": 923004.2,
        "recv_errors": 0,
        "sent_errors": 0,
    },
    {
        "interface": "eth1",
        "recv_bps": 1000.0,
        "sent_bps": 500.0,
        "recv_errors": 1,
        "sent_errors": 0,
    },
)


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the ingest integration tests need a real PostgreSQL")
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


class _FakeStore:
    """The time-series store as ingest sees it: records each batch, fails when told to."""

    def __init__(self) -> None:
        self.calls: list[list[Any]] = []
        self.attempts: list[int] = []
        self.failure: AppError | None = None

    async def write_samples(self, points: Sequence[Any]) -> None:
        batch = list(points)
        self.attempts.append(len(batch))
        if self.failure is not None:
            raise self.failure
        self.calls.append(batch)

    @property
    def written_points(self) -> int:
        """How many points the store accepted across every successful batch."""
        return sum(len(batch) for batch in self.calls)

    def line_protocol(self, call: int = 0) -> list[str]:
        """Return the ``call``-th accepted batch as line-protocol text."""
        return [str(point.to_line_protocol()) for point in self.calls[call]]


class _Evaluator:
    """A recording stand-in for ``app.services.alerting.evaluate_report``."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, int]] = []
        self._on_call: Callable[[AsyncSession, Host, AgentReport], Awaitable[None]] | None = None

    def on_call(self, effect: Callable[[AsyncSession, Host, AgentReport], Awaitable[None]]) -> None:
        """Run ``effect`` inside every evaluation, after the call has been recorded."""
        self._on_call = effect

    async def __call__(
        self,
        host: Host,
        report: AgentReport,
        *,
        session: AsyncSession,
        now: datetime | None = None,
    ) -> None:
        self.calls.append((host.id, report.sequence))
        if self._on_call is not None:
            await self._on_call(session, host, report)


@dataclass(frozen=True)
class _HostState:
    """The host columns one report writes, read back from a fresh session."""

    status: str
    last_report_at: datetime | None
    report_interval_seconds: int
    clock_offset_ms: int | None
    agent_version: str | None


@dataclass
class _Database:
    """The session, factory, host and hub subscription one test works with."""

    session: AsyncSession
    factory: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    host: Host
    subscriber: realtime.Subscriber

    def published(self) -> list[tuple[str, str, dict[str, Any]]]:
        """Return and clear ``(topic, type, data)`` for every envelope sent to the hub."""
        return [
            (envelope.topic, envelope.type, dict(envelope.data))
            for envelope in self.subscriber.drain()
        ]


@pytest.fixture(autouse=True)
def _clean_module_state() -> Iterator[None]:
    """Start and end every test with empty ingest, hub and topology module state."""
    ingest.reset_ingest_state()
    realtime.reset_hub()
    topology.reset_topology()
    yield
    ingest.reset_ingest_state()
    realtime.reset_hub()
    topology.reset_topology()


@pytest.fixture
async def database() -> AsyncIterator[_Database]:
    """Yield a session in a private schema with one pending host and a fleet subscriber."""
    dsn = _database_url()
    schema_name = f"ingest_test_{uuid.uuid4().hex[:12]}"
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
                host = Host(name=HOST_NAME)
                session.add(host)
                await session.commit()
                hub = realtime.hub
                subscriber = hub.register(_CollectingSocket(), 1, "operator", now=NOW)
                assert await hub.subscribe(subscriber, [realtime.TOPIC_FLEET]) == [
                    realtime.TOPIC_FLEET
                ]
                yield _Database(
                    session=session,
                    factory=factory,
                    engine=engine,
                    host=host,
                    subscriber=subscriber,
                )
        finally:
            await engine.dispose()
    finally:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
        await admin_engine.dispose()
        realtime.reset_hub()


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> _FakeStore:
    """Install a recording fake time-series store in place of InfluxDB."""
    fake = _FakeStore()
    monkeypatch.setattr(ingest, "get_influx", lambda: fake)
    return fake


@pytest.fixture
def evaluator() -> _Evaluator:
    """Install a recording fake evaluator in place of ``app.services.alerting``."""
    fake = _Evaluator()
    ingest.set_evaluator(fake)
    return fake


# --------------------------------------------------------------------------- fixtures


def _inventory() -> InventoryBlock:
    """The inventory of a simulated host running nginx on port 80 and no systemd."""
    return InventoryBlock(
        hostname=HOST_NAME,
        fqdn="web-1.eu-west-1.internal",
        os="Debian GNU/Linux 13 (trixie)",
        kernel="6.12.9-amd64",
        arch="amd64",
        uptime_seconds=546268,
        load1=1.42,
        load5=1.18,
        load15=0.96,
        processes=[ProcessInfo(pid=21, name="nginx")],
        listening_ports=[
            ListeningPort(protocol="tcp", address="203.0.113.10", port=80, pid=21, process="nginx")
        ],
        systemd=False,
    )


def _report(
    host_id: str,
    *,
    sequence: int,
    spool_dropped: int = 0,
    agent_version: str = "1.0.0",
    clock_offset_ms: int = 42,
    cpu: bool = True,
    disks: Sequence[dict[str, Any]] = _DISKS,
    nets: Sequence[dict[str, Any]] = _NETS,
) -> AgentReport:
    """One valid report for a host, on a 45-second interval and a 42 ms clock offset.

    ``cpu=False`` omits the ``cpu`` family, which is the payload an agent sends for a
    cycle that carried no CPU measurement.
    """
    metrics: dict[str, Any] = {
        "mem": dict(_MEM),
        "disk": list(disks),
        "net": list(nets),
    }
    if cpu:
        metrics["cpu"] = dict(_CPU)
    return AgentReport.model_validate(
        {
            "schema_version": 1,
            "host_id": host_id,
            "sequence": sequence,
            "collected_at": COLLECTED_AT,
            "interval_seconds": 45,
            "clock_offset_ms": clock_offset_ms,
            "agent_version": agent_version,
            "metrics": metrics,
            "inventory": _inventory(),
            "services": [
                {
                    "signature": "nginx",
                    "unit": None,
                    "state": "active",
                    "ports": [80],
                    "checks": [{"name": "http", "status": "ok", "latency_ms": 4}],
                }
            ],
            "spool_dropped": spool_dropped,
        }
    )


def _alert_rule_values() -> dict[str, Any]:
    """The columns of one valid alert rule for an evaluator to write before failing."""
    return {
        "name": "cpu-high",
        "metric": "cpu.usage_total",
        "comparison": "gt",
        "threshold": 90.0,
        "unit": "%",
        "target": "",
        "consecutive_breaches": 2,
        "severity": "critical",
        "channels": ["email"],
        "channel_config": {"recipients": ["ops@example.com"]},
    }


async def _host_state(factory: async_sessionmaker[AsyncSession], host_id: str) -> _HostState:
    """Read the host's report columns in a fresh session, so only a commit makes them visible."""
    async with factory() as session:
        row = await session.get(Host, host_id)
        assert row is not None
        return _HostState(
            status=row.status,
            last_report_at=row.last_report_at,
            report_interval_seconds=row.report_interval_seconds,
            clock_offset_ms=row.clock_offset_ms,
            agent_version=row.agent_version,
        )


async def _intervals(
    factory: async_sessionmaker[AsyncSession], host_id: str
) -> list[tuple[str, datetime | None]]:
    """Return ``(status, ended_at)`` for every availability interval of the host."""
    async with factory() as session:
        rows = (
            await session.execute(
                sa.select(HostStatusEvent)
                .where(HostStatusEvent.host_id == host_id)
                .order_by(HostStatusEvent.id)
            )
        ).scalars()
        return [(row.status, row.ended_at) for row in rows]


async def _count_rows(factory: async_sessionmaker[AsyncSession], model: Any, **filters: Any) -> int:
    """Count the rows of ``model`` matching ``filters``, from a fresh session."""
    async with factory() as session:
        statement = sa.select(sa.func.count()).select_from(model)
        for column, value in filters.items():
            statement = statement.where(getattr(model, column) == value)
        return int(await session.scalar(statement) or 0)


async def _job_runs(
    factory: async_sessionmaker[AsyncSession], job: str
) -> list[tuple[str, datetime | None, datetime | None, str | None]]:
    """Return ``(run_key, started_at, finished_at, result)`` for each row of ``job`` in job_runs."""
    async with factory() as session:
        rows = (
            await session.execute(sa.select(JobRun).where(JobRun.job == job).order_by(JobRun.id))
        ).scalars()
        return [(row.run_key, row.started_at, row.finished_at, row.result) for row in rows]


def _summaries(published: list[tuple[str, str, dict[str, Any]]]) -> list[dict[str, Any]]:
    """Return the ``host.metric_summary`` payloads among the drained envelopes."""
    return [data for _, kind, data in published if kind == "host.metric_summary"]


# --------------------------------------------------------------------------- accepted report


async def test_an_accepted_report_acks_updates_the_host_and_opens_an_up_interval(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
) -> None:
    """One report commits the ack's side effects and every column it owns, on the fleet clock."""
    report = _report(database.host.id, sequence=11)

    ack = await ingest.ingest_report(
        report, database.host, session=database.session, received_at=NOW
    )

    assert ack == ReportAck(accepted=True, duplicate=False)
    state = await _host_state(database.factory, database.host.id)
    # The BACKEND receipt time, never the host's collected_at.
    assert state.last_report_at == NOW
    assert state.last_report_at != report.collected_at
    assert state.report_interval_seconds == 45
    assert state.clock_offset_ms == 42
    assert state.agent_version == "1.0.0"
    assert state.status == "up"
    assert await _intervals(database.factory, database.host.id) == [("up", None)]
    assert store.written_points == DEFAULT_POINT_COUNT
    assert evaluator.calls == [(database.host.id, 11)]


async def test_an_offset_past_sixty_seconds_is_stored_verbatim(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
) -> None:
    """Ingest applies no skew threshold: the warning is the read path's, over this column."""
    await ingest.ingest_report(
        _report(database.host.id, sequence=12, clock_offset_ms=75_000),
        database.host,
        session=database.session,
        received_at=NOW,
    )

    assert (await _host_state(database.factory, database.host.id)).clock_offset_ms == 75_000


async def test_a_naive_receipt_time_is_read_as_utc(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
) -> None:
    """A caller that forgot its zone cannot place the receipt hours from the moment it meant."""
    naive = datetime(2026, 5, 4, 10, 15, 30)

    await ingest.ingest_report(
        _report(database.host.id, sequence=41),
        database.host,
        session=database.session,
        received_at=naive,
    )

    state = await _host_state(database.factory, database.host.id)
    assert state.last_report_at == naive.replace(tzinfo=UTC)


async def test_a_report_with_no_test_hook_evaluates_through_the_real_alerting_module(
    database: _Database,
    store: _FakeStore,
) -> None:
    """With no hook installed, ingest resolves ``app.services.alerting.evaluate_report``."""
    ack = await ingest.ingest_report(
        _report(database.host.id, sequence=42),
        database.host,
        session=database.session,
        received_at=NOW,
    )

    assert ack == ReportAck(accepted=True, duplicate=False)
    assert store.written_points == DEFAULT_POINT_COUNT
    state = await _host_state(database.factory, database.host.id)
    assert state.status == "up"
    assert state.last_report_at == NOW


async def test_a_report_lifts_a_degraded_host_back_to_up_without_a_second_interval(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
) -> None:
    """A host the liveness sweep marked degraded is up again on its next report, one interval."""
    await ingest.ingest_report(
        _report(database.host.id, sequence=13),
        database.host,
        session=database.session,
        received_at=NOW,
    )
    database.host.status = "degraded"
    await database.session.commit()

    await ingest.ingest_report(
        _report(database.host.id, sequence=14),
        database.host,
        session=database.session,
        received_at=LATER,
    )

    state = await _host_state(database.factory, database.host.id)
    assert state.status == "up"
    assert state.last_report_at == LATER
    assert await _intervals(database.factory, database.host.id) == [("up", None)]


@pytest.mark.parametrize("status", ["disabled", "auth_failed"])
async def test_a_host_the_admin_path_owns_is_never_lifted_back_to_up_by_a_report(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
    status: str,
) -> None:
    """``disabled`` and ``auth_failed`` are the admin path's to lift; a report leaves them."""
    database.host.status = status
    await database.session.commit()

    ack = await ingest.ingest_report(
        _report(database.host.id, sequence=15),
        database.host,
        session=database.session,
        received_at=NOW,
    )

    assert ack == ReportAck(accepted=True, duplicate=False)
    state = await _host_state(database.factory, database.host.id)
    # The report still counts as the host being alive, and its samples still land.
    assert state.last_report_at == NOW
    assert state.status == status
    # No ``up`` interval was opened for a host whose status implies none.
    assert await _intervals(database.factory, database.host.id) == []
    assert store.written_points == DEFAULT_POINT_COUNT


async def test_a_report_carrying_spool_dropped_is_accepted_and_logged(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The agent's spool drop count is accepted and surfaced in the outcome record, never lost.

    The outcome record is DEBUG with structured fields: an accepted report writes no INFO
    record, because at fleet cadence those would bury the WARN/ERROR records an operator
    reads a log for.
    """
    report = _report(database.host.id, sequence=5, spool_dropped=3)

    with caplog.at_level(logging.DEBUG, logger="app.services.ingest"):
        ack = await ingest.ingest_report(
            report, database.host, session=database.session, received_at=NOW
        )

    assert ack == ReportAck(accepted=True, duplicate=False)
    records = [record for record in caplog.records if record.name == "app.services.ingest"]
    assert [record for record in records if record.levelno == logging.INFO] == []
    outcomes = [record for record in records if record.levelno == logging.DEBUG]
    assert len(outcomes) == 1
    outcome = outcomes[0]
    assert outcome.getMessage() == "agent report ingested"
    assert outcome.host_id == database.host.id
    assert outcome.sequence == 5
    assert outcome.duplicate is False
    assert outcome.points == DEFAULT_POINT_COUNT
    assert outcome.spool_dropped == 3


async def test_a_spool_drop_logs_one_warning_and_is_never_audited_as_an_action(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A dropped spool batch warns once with the count, and records no ``host_actions`` row.

    It reports what the agent's own buffer lost; it is not an action an operator or the
    control plane took against the host, so plan 0.4.3's audit trail has nothing to
    record for it.
    """
    with caplog.at_level(logging.WARNING, logger="app.services.ingest"):
        ack = await ingest.ingest_report(
            _report(database.host.id, sequence=16, spool_dropped=5),
            database.host,
            session=database.session,
            received_at=NOW,
        )

    assert ack == ReportAck(accepted=True, duplicate=False)
    warnings = [
        record
        for record in caplog.records
        if record.name == "app.services.ingest" and record.levelno == logging.WARNING
    ]
    assert len(warnings) == 1
    assert warnings[0].getMessage() == "agent spool dropped 5 report(s)"
    # The identifiers are structured fields on the record, never prose for a collector to parse.
    assert warnings[0].host_id == database.host.id
    assert warnings[0].sequence == 16
    assert database.host.id not in warnings[0].getMessage()
    assert await _count_rows(database.factory, HostAction) == 0


async def test_a_64_character_agent_version_is_stored_whole_and_a_blank_one_keeps_the_known(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
) -> None:
    """A 64-character version is stored whole; a blank one keeps the known version."""
    long_version = "1.0.0-" + "a" * 58
    assert len(long_version) == 64

    await ingest.ingest_report(
        _report(database.host.id, sequence=1, agent_version=long_version),
        database.host,
        session=database.session,
        received_at=NOW,
    )
    stored = (await _host_state(database.factory, database.host.id)).agent_version
    assert stored == long_version

    await ingest.ingest_report(
        _report(database.host.id, sequence=2, agent_version=""),
        database.host,
        session=database.session,
        received_at=LATER,
    )
    assert (await _host_state(database.factory, database.host.id)).agent_version == stored


async def test_discovery_creates_the_service_row_for_a_reported_nginx_signature(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
) -> None:
    """A report's inventory and signals reach discovery, which upserts the row and its event."""
    await ingest.ingest_report(
        _report(database.host.id, sequence=4),
        database.host,
        session=database.session,
        received_at=NOW,
    )

    async with database.factory() as session:
        rows = (
            (await session.execute(sa.select(Service).where(Service.host_id == database.host.id)))
            .scalars()
            .all()
        )
    assert [(row.signature, row.unit, row.display_name) for row in rows] == [
        ("nginx", None, "nginx")
    ]
    service_id = int(rows[0].id)
    assert await _count_rows(database.factory, ServiceHealthEvent, service_id=service_id) == 1
    assert (
        await _count_rows(database.factory, ServiceHealthEvent, service_id=service_id, status="ok")
        == 1
    )


async def test_the_inventory_and_the_host_meta_reach_the_topology_cache(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
) -> None:
    """The topology cache gets the inventory and the host's state as it is after mark_up."""
    report = _report(database.host.id, sequence=15)

    await ingest.ingest_report(report, database.host, session=database.session, received_at=NOW)

    assert topology.latest_inventory(database.host.id) == report.inventory
    view = await topology.snapshot(database.session, now=NOW)
    node = next(node for node in view.nodes if node.id == database.host.id)
    assert node.kind == "host"
    assert node.label == HOST_NAME
    assert node.status == "up"
    assert node.stale is False
    assert node.ports == [80]


async def test_the_metric_summary_is_published_on_the_fleet_topic(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
) -> None:
    """Once the samples landed, the six headline members go out on ``fleet``."""
    await ingest.ingest_report(
        _report(database.host.id, sequence=9),
        database.host,
        session=database.session,
        received_at=NOW,
    )

    published = database.published()
    assert [topic for topic, kind, _ in published if kind == "host.metric_summary"] == ["fleet"]
    summaries = _summaries(published)
    assert len(summaries) == 1
    summary = summaries[0]
    assert set(summary) == SUMMARY_MEMBERS
    assert summary["host_id"] == database.host.id
    assert summary["cpu_percent"] == pytest.approx(100.0 - 44.9)
    assert summary["mem_percent"] == pytest.approx(63.4)
    assert summary["disk_percent"] == pytest.approx(82.5)
    assert summary["net_recv_bps"] == pytest.approx(1828341.5)
    assert summary["net_sent_bps"] == pytest.approx(923504.2)


async def test_a_report_without_filesystems_publishes_a_null_disk_percent(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
) -> None:
    """A host that reported no filesystem has no fullest one: the member is null, not zero."""
    await ingest.ingest_report(
        _report(database.host.id, sequence=6, disks=(), nets=()),
        database.host,
        session=database.session,
        received_at=NOW,
    )

    summary = _summaries(database.published())[0]
    assert summary["disk_percent"] is None
    assert summary["net_recv_bps"] == pytest.approx(0.0)
    assert summary["net_sent_bps"] == pytest.approx(0.0)
    assert store.written_points == 2


async def test_a_report_with_no_cpu_member_is_accepted_without_storing_or_alerting_cpu(
    database: _Database,
    store: _FakeStore,
) -> None:
    """An unmeasured CPU cycle passes through ingest as no CPU figure at all.

    The report is accepted, no cpu point reaches the store, ``host.metric_summary``
    carries ``cpu_percent`` null rather than a derived 100, and the seeded CPU > 90 rule
    counts no breach: a single unmeasured cycle opens no instance, not even pending.
    """
    await database.session.execute(sa.insert(AlertRule).values(**_alert_rule_values()))
    await database.session.commit()

    ack = await ingest.ingest_report(
        _report(database.host.id, sequence=7, cpu=False),
        database.host,
        session=database.session,
        received_at=NOW,
    )

    assert ack == ReportAck(accepted=True, duplicate=False)
    assert store.written_points == DEFAULT_POINT_COUNT - 1
    assert [line for line in store.line_protocol() if line.startswith("cpu,")] == []
    summary = _summaries(database.published())[0]
    assert summary["cpu_percent"] is None
    assert summary["mem_percent"] == pytest.approx(63.4)
    assert await _count_rows(database.factory, AlertInstance) == 0
    assert await _count_rows(database.factory, AlertRuleState) == 0


async def test_an_accepted_report_makes_the_hosts_topic_subscribable(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
) -> None:
    """The hub learns the host from the report, so ``host:<id>`` can be subscribed to after it."""
    topic = f"host:{database.host.id}"
    with pytest.raises(AppError) as caught:
        await realtime.hub.subscribe(database.subscriber, [topic])
    assert caught.value.code is ErrorCode.not_found

    await ingest.ingest_report(
        _report(database.host.id, sequence=2),
        database.host,
        session=database.session,
        received_at=NOW,
    )

    assert await realtime.hub.subscribe(database.subscriber, [topic]) == [topic]


# --------------------------------------------------------------------------- duplicates


async def test_a_duplicate_sequence_skips_evaluation_and_discovery_and_still_writes_samples(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A retried sequence is acknowledged as a duplicate, unscored, and its samples still land."""
    discoveries: list[datetime] = []
    original = ingest.discovery.apply_inventory

    async def counting(*args: Any, **kwargs: Any) -> Any:
        discoveries.append(kwargs["now"])
        return await original(*args, **kwargs)

    monkeypatch.setattr(ingest.discovery, "apply_inventory", counting)
    report = _report(database.host.id, sequence=7)

    first = await ingest.ingest_report(
        report, database.host, session=database.session, received_at=NOW
    )
    assert first == ReportAck(accepted=True, duplicate=False)
    assert store.written_points == DEFAULT_POINT_COUNT

    second = await ingest.ingest_report(
        report, database.host, session=database.session, received_at=LATER
    )

    assert second == ReportAck(accepted=True, duplicate=True)
    assert len(evaluator.calls) == 1
    assert discoveries == [NOW]
    assert store.written_points == 2 * DEFAULT_POINT_COUNT
    # The same samples at the same collected_at: the retry is the window's second chance.
    assert store.line_protocol(0) == store.line_protocol(1)
    # The host row still moves: the report was accepted, so the host is alive.
    assert (await _host_state(database.factory, database.host.id)).last_report_at == LATER
    # And the up interval was refreshed, not reopened: one report per interval, not two.
    assert await _intervals(database.factory, database.host.id) == [("up", None)]


async def test_the_dedupe_window_evicts_the_oldest_sequence_and_the_oldest_host(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both bounds hold: a sequence past the per-host window, and a host past the host cap."""
    monkeypatch.setattr(ingest, "RECENT_SEQUENCES_PER_HOST", 2)
    monkeypatch.setattr(ingest, "MAX_TRACKED_HOSTS", 1)
    other = Host(name="web-2")
    database.session.add(other)
    await database.session.commit()
    host_id = database.host.id

    for sequence in (1, 2, 3):
        await ingest.ingest_report(
            _report(host_id, sequence=sequence),
            database.host,
            session=database.session,
            received_at=NOW,
        )
    assert len(evaluator.calls) == 3

    # The two-entry window holds 2 and 3, so sequence 1 is evaluated again.
    evicted_sequence = await ingest.ingest_report(
        _report(host_id, sequence=1), database.host, session=database.session, received_at=LATER
    )
    assert evicted_sequence.duplicate is False
    assert len(evaluator.calls) == 4

    # A report from another host evicts the first host's whole window.
    await ingest.ingest_report(
        _report(other.id, sequence=1), other, session=database.session, received_at=LATER
    )
    evicted_host = await ingest.ingest_report(
        _report(host_id, sequence=3), database.host, session=database.session, received_at=LATER
    )
    assert evicted_host.duplicate is False
    assert len(evaluator.calls) == 6


async def test_a_sequence_whose_report_failed_before_commit_is_scored_again_on_retry(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Nothing durable came of the failed attempt, so the retry is evaluated, not deduped."""
    real = ingest._resolve_evaluator
    attempts = {"count": 0}

    def flaky() -> Any:
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise RuntimeError("evaluation is unavailable")
        return real()

    monkeypatch.setattr(ingest, "_resolve_evaluator", flaky)
    report = _report(database.host.id, sequence=31)

    with pytest.raises(RuntimeError):
        await ingest.ingest_report(report, database.host, session=database.session, received_at=NOW)

    ack = await ingest.ingest_report(
        report, database.host, session=database.session, received_at=LATER
    )

    assert ack == ReportAck(accepted=True, duplicate=False)
    assert evaluator.calls == [(database.host.id, 31)]
    assert store.written_points == DEFAULT_POINT_COUNT


# --------------------------------------------------------------------------- failure isolation


async def test_a_failing_evaluator_rolls_back_its_writes_and_the_report_is_still_accepted(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The evaluator's savepoint rolls its rows back, and the report lands and acks anyway.

    The swallowed failure is no longer silent: one ERROR record names the job and carries
    ``host_id`` and ``sequence`` as structured fields, one ``job_runs`` row records the
    burst, and the evaluation stage reports itself failing in
    :func:`app.services.ingest.failure_report`.
    """
    secret = "s3cr3t.tok3n"

    async def failing(session: AsyncSession, host: Host, report: AgentReport) -> None:
        await session.execute(sa.insert(AlertRule).values(**_alert_rule_values()))
        raise RuntimeError(f"rule engine exploded with Authorization: Bearer {secret}")

    evaluator.on_call(failing)

    with caplog.at_level(logging.ERROR, logger="app.services.ingest"):
        ack = await ingest.ingest_report(
            _report(database.host.id, sequence=3),
            database.host,
            session=database.session,
            received_at=NOW,
        )

    assert ack == ReportAck(accepted=True, duplicate=False)
    assert await _count_rows(database.factory, AlertRule) == 0
    assert store.written_points == DEFAULT_POINT_COUNT
    state = await _host_state(database.factory, database.host.id)
    assert state.status == "up"
    assert state.last_report_at == NOW
    errors = [
        record
        for record in caplog.records
        if record.name == "app.services.ingest" and record.levelno == logging.ERROR
    ]
    assert len(errors) == 1
    assert "alert evaluation failed" in errors[0].getMessage()
    assert errors[0].job == ingest.JOB_INGEST_EVALUATION
    assert errors[0].host_id == database.host.id
    assert errors[0].sequence == 3
    assert secret not in errors[0].getMessage()
    assert "***" in errors[0].getMessage()
    rows = await _job_runs(database.factory, ingest.JOB_INGEST_EVALUATION)
    assert len(rows) == 1
    run_key, started_at, finished_at, result = rows[0]
    assert run_key == f"{database.host.id}:{NOW.strftime('%Y-%m-%dT%H:%MZ')}"
    assert started_at == NOW
    assert finished_at == NOW
    assert result is not None
    assert result.startswith("failed: RuntimeError: rule engine exploded")
    assert secret not in result
    assert "***" in result
    stages = {stage.job: stage for stage in ingest.failure_report(now=NOW)}
    assert stages[ingest.JOB_INGEST_EVALUATION].last_error is not None
    assert stages[ingest.JOB_INGEST_EVALUATION].last_run_at is None
    assert secret not in stages[ingest.JOB_INGEST_EVALUATION].last_error
    assert "***" in stages[ingest.JOB_INGEST_EVALUATION].last_error
    assert stages[ingest.JOB_INGEST_DISCOVERY].last_error is None
    assert stages[ingest.JOB_INGEST_DISCOVERY].last_run_at == NOW


async def test_a_failing_discovery_leaves_the_report_accepted(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A discovery defect costs that report's services, never its samples or its ack."""
    calls: list[datetime | None] = []

    async def failing(*args: Any, **kwargs: Any) -> Any:
        calls.append(kwargs.get("now"))
        raise SQLAlchemyError("discovery exploded")

    monkeypatch.setattr(ingest.discovery, "apply_inventory", failing)

    with caplog.at_level(logging.ERROR, logger="app.services.ingest"):
        ack = await ingest.ingest_report(
            _report(database.host.id, sequence=8),
            database.host,
            session=database.session,
            received_at=NOW,
        )

    assert ack == ReportAck(accepted=True, duplicate=False)
    assert calls == [NOW]
    assert store.written_points == DEFAULT_POINT_COUNT
    assert await _count_rows(database.factory, Service) == 0
    state = await _host_state(database.factory, database.host.id)
    assert state.status == "up"
    assert state.last_report_at == NOW
    errors = [
        record
        for record in caplog.records
        if record.name == "app.services.ingest" and record.levelno == logging.ERROR
    ]
    assert len(errors) == 1
    assert "service discovery failed" in errors[0].getMessage()
    assert errors[0].job == ingest.JOB_INGEST_DISCOVERY
    assert errors[0].host_id == database.host.id
    assert errors[0].sequence == 8
    rows = await _job_runs(database.factory, ingest.JOB_INGEST_DISCOVERY)
    assert len(rows) == 1
    run_key, started_at, finished_at, result = rows[0]
    assert run_key == f"{database.host.id}:{NOW.strftime('%Y-%m-%dT%H:%MZ')}"
    assert started_at == NOW
    assert finished_at == NOW
    assert result == "failed: SQLAlchemyError: discovery exploded"
    stages = {stage.job: stage for stage in ingest.failure_report(now=NOW)}
    assert stages[ingest.JOB_INGEST_DISCOVERY].last_error is not None
    assert stages[ingest.JOB_INGEST_DISCOVERY].last_run_at is None
    assert stages[ingest.JOB_INGEST_EVALUATION].last_error is None
    assert stages[ingest.JOB_INGEST_EVALUATION].last_run_at == NOW


async def test_failures_inside_one_burst_record_one_error_and_one_row_and_a_minute_later_a_new_one(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A burst is one ERROR record and one ``job_runs`` row; the next minute opens another.

    Three failing reports: the first opens the burst at ``NOW``, the second 30 s later is
    inside the 60 s window and records nothing, and the third at ``NOW + 60 s`` opens a new
    burst with its own row. The redacted text in ``job_runs.result`` never carries the
    credential the evaluator's error names, and the discovery stage's successes do not
    clear the evaluation stage's fresh failure.
    """
    secret = "s3cr3t.tok3n"
    inside_window = NOW + timedelta(seconds=30)
    next_burst = NOW + timedelta(seconds=60)

    async def failing(session: AsyncSession, host: Host, report: AgentReport) -> None:
        raise RuntimeError(f"rule engine exploded with Authorization: Bearer {secret}")

    evaluator.on_call(failing)

    with caplog.at_level(logging.ERROR, logger="app.services.ingest"):
        for sequence, moment in ((101, NOW), (102, inside_window), (103, next_burst)):
            ack = await ingest.ingest_report(
                _report(database.host.id, sequence=sequence),
                database.host,
                session=database.session,
                received_at=moment,
            )
            assert ack == ReportAck(accepted=True, duplicate=False)

    errors = [
        record
        for record in caplog.records
        if record.name == "app.services.ingest" and record.levelno == logging.ERROR
    ]
    assert len(errors) == 2
    assert [record.sequence for record in errors] == [101, 103]
    assert all("alert evaluation failed" in record.getMessage() for record in errors)
    assert all(secret not in record.getMessage() for record in errors)
    rows = await _job_runs(database.factory, ingest.JOB_INGEST_EVALUATION)
    assert [run_key for run_key, _, _, _ in rows] == [
        f"{database.host.id}:{NOW.strftime('%Y-%m-%dT%H:%MZ')}",
        f"{database.host.id}:{next_burst.strftime('%Y-%m-%dT%H:%MZ')}",
    ]
    for _, _, finished_at, result in rows:
        assert finished_at in {NOW, next_burst}
        assert result is not None
        assert result.startswith("failed: RuntimeError: rule engine exploded")
        assert secret not in result
        assert "***" in result
    assert await _count_rows(database.factory, JobRun) == 2
    stages = {stage.job: stage for stage in ingest.failure_report(now=next_burst)}
    assert stages[ingest.JOB_INGEST_EVALUATION].last_error is not None
    assert stages[ingest.JOB_INGEST_DISCOVERY].last_error is None
    assert stages[ingest.JOB_INGEST_DISCOVERY].last_run_at == next_burst


async def test_a_missing_alerting_module_is_loud_and_writes_nothing(
    database: _Database,
    store: _FakeStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No evaluator is never silently skipped: a missing module refuses the report outright."""
    monkeypatch.setitem(sys.modules, "app.services.alerting", None)

    with pytest.raises(ModuleNotFoundError) as caught:
        await ingest.ingest_report(
            _report(database.host.id, sequence=1),
            database.host,
            session=database.session,
            received_at=NOW,
        )
    assert "app.services.alerting" in str(caught.value)

    assert store.attempts == []
    assert await _count_rows(database.factory, HostStatusEvent) == 0
    state = await _host_state(database.factory, database.host.id)
    assert state.status == "pending"
    assert state.last_report_at is None


# --------------------------------------------------------------------------- store failures


async def test_a_storage_outage_propagates_after_the_host_row_and_interval_are_committed(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
) -> None:
    """A 503 leaves alert state and the host durable; the retry is a duplicate that writes."""
    outage = AppError(
        code=ErrorCode.storage_unavailable,
        message="time-series store unavailable while writing samples",
        status_code=503,
    )
    store.failure = outage
    report = _report(database.host.id, sequence=21)

    with pytest.raises(AppError) as caught:
        await ingest.ingest_report(report, database.host, session=database.session, received_at=NOW)

    assert caught.value is outage
    assert caught.value.code is ErrorCode.storage_unavailable
    assert caught.value.status_code == 503
    # Read from a fresh session: the commit before the write is what makes these visible.
    state = await _host_state(database.factory, database.host.id)
    assert state.last_report_at == NOW
    assert state.status == "up"
    assert await _intervals(database.factory, database.host.id) == [("up", None)]
    assert store.written_points == 0
    assert evaluator.calls == [(database.host.id, 21)]
    # Nothing was written, so no metric summary may have been published for it.
    assert _summaries(database.published()) == []

    store.failure = None
    ack = await ingest.ingest_report(
        report, database.host, session=database.session, received_at=LATER
    )

    assert ack == ReportAck(accepted=True, duplicate=True)
    assert len(evaluator.calls) == 1
    assert store.written_points == DEFAULT_POINT_COUNT
    assert await _intervals(database.factory, database.host.id) == [("up", None)]
    assert len(_summaries(database.published())) == 1


async def test_a_permanent_store_rejection_propagates_unchanged(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
) -> None:
    """A 422 reaches the agent untouched, so it drops the report instead of spooling it."""
    rejected = AppError(
        code=ErrorCode.validation_error,
        message="time-series store rejected the samples",
        status_code=422,
    )
    store.failure = rejected

    with pytest.raises(AppError) as caught:
        await ingest.ingest_report(
            _report(database.host.id, sequence=22),
            database.host,
            session=database.session,
            received_at=NOW,
        )

    assert caught.value is rejected
    assert caught.value.status_code == 422
    assert store.written_points == 0
    assert _summaries(database.published()) == []


# --------------------------------------------------------------------------- report validation


async def test_a_report_naming_another_host_is_refused_and_writes_nothing(
    database: _Database,
    evaluator: _Evaluator,
    store: _FakeStore,
) -> None:
    """A body naming another host is a 403 answered before any row is read or written."""
    other = Host(name="web-2")
    database.session.add(other)
    await database.session.commit()

    with pytest.raises(AppError) as caught:
        await ingest.ingest_report(
            _report(other.id, sequence=1),
            database.host,
            session=database.session,
            received_at=NOW,
        )

    assert caught.value.code is ErrorCode.forbidden
    assert caught.value.status_code == 403
    assert caught.value.message == "the report names a host other than the authenticated agent"
    assert evaluator.calls == []
    assert store.attempts == []
    for host_id in (database.host.id, other.id):
        state = await _host_state(database.factory, host_id)
        assert state.status == "pending"
        assert state.last_report_at is None
        assert await _intervals(database.factory, host_id) == []
    assert await _count_rows(database.factory, Service) == 0
