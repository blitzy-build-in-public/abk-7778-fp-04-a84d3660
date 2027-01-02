"""Unit tests for the auto-discovered topology snapshot in ``app.services.topology``.

``app.services.topology`` is the in-memory graph behind ``GET /api/v1/topology``
(plan 0.4.8 feature 8, plan 0.7.1): one node per managed host plus one leaf per
external endpoint the fleet connects to, and one edge per established connection.
Nothing is persisted (plan 0.4.4) and nothing is configured, so the module's own
docstrings are the whole specification and this suite pins them without a database,
a network or a socket:

* ``record_inventory`` remembers the latest inventory per host synchronously and
  never raises — an empty or non-string host id and a value that is not an
  ``InventoryBlock`` are skipped at debug level, a repeat report replaces the entry
  and refreshes its recency, a failure while building either the metadata or the
  projection leaves the cache untouched, and the cache is bounded at
  ``MAX_TRACKED_HOSTS`` with the oldest host evicted from both the inventories and
  the metadata;
* what it keeps per host is the trimmed projection rather than the whole reported
  block: the interface addresses that can resolve a connection to a host, the
  exposed TCP ports, the established connections and each log source's id and size,
  with the processes, units, containers and host facts dropped at ingest;
* ``latest_inventory`` is the public read of that cache: it answers the trimmed
  projection recorded for a host, a later report replaces it, an id that never
  reported and an empty or non-string id are ``None``, it raises nothing and
  leaves the cache's recency ordering untouched, and ``forget_host`` and
  ``reset_topology`` clear it;
* ``forget_host`` drops a deleted host from the cache and from the snapshot being
  served, taking with it the external leaves only that host's links referenced, and
  is a no-op with no snapshot or when nothing changed; a call that dropped
  something counts itself so a build that raced it is dropped rather than
  installed;
* ``refresh`` reads the five named ``hosts`` columns once, hands the build of the
  snapshot to a worker thread through ``run_in_threadpool`` — ``_build_snapshot``
  takes the host metadata and the trimmed inventories as arguments and reads no
  module state, which is what makes it safe there — rebuilds under a per-loop lock,
  drops a build that overlapped a ``forget_host`` instead of installing a graph
  drawn from pre-delete copies and rebuilds once from the post-delete state (a
  delete that races every attempt leaves the pruned snapshot, its age and the stale
  flag untouched, since that drop is not a failure), and degrades to the previous
  snapshot marked stale rather than raising when the read fails; the exception
  class alone is logged, never the driver message that can carry the DSN;
* ``snapshot`` builds on demand when the cache is cold, reports stale for a failed
  rebuild or a snapshot older than ``STALE_AFTER_REFRESHES`` cadences, answers an
  empty fleet with the empty graph and ``stale`` false, drops the external leaves
  and every link touching one for ``include_external=false``, and never raises;
* the graph derivation: a node's ports come from listening TCP sockets (UDP and the
  sandbox's non-canonical loopback listeners do not), an interface address resolves
  a connection's remote end back to the one host claiming it (loopback and
  link-local addresses never resolve, an address two hosts both claim is dropped),
  an unresolvable remote end becomes an external leaf with no status, a connection
  both managed ends report is one edge with ``established_count`` 1 and a direction
  set by the end holding the listening port, parallel connections collapse into one
  edge carrying every port, non-established connections are ignored, a malformed
  address is ignored rather than raised on, and a host that stopped reporting is
  marked stale on its node while keeping its last known ports;
* the address memo: the same address parsed twice is the same object, a malformed
  one is still ``None``, and the memo is bounded at ``_MAX_CACHED_ADDRESSES``;
* a host that is reporting but whose inventory this process has not received yet —
  the window right after a restart, since the cache is memory-only — reads stale on its
  node and on the response until its next report arrives, while a host that owes no
  inventory (a ``pending`` one, or one that is not reporting) does not, and that
  warming snapshot is still a successful refresh for ``stats``;
* ``stats`` summarises the cache as ``{hosts, nodes, links, stale}`` and
  ``reset_topology`` clears it.

Every test injects ``now`` and drives the module through its documented entry
points with a fake session; the autouse fixture clears the module state so a cache
or a snapshot cannot leak from one test into another.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from app.db.models import HostStatus
from app.schemas.agent import (
    ConnectionInfo,
    ContainerInfo,
    InterfaceInfo,
    InventoryBlock,
    ListeningPort,
    LogSourceInfo,
    ProcessInfo,
    SystemdUnit,
)
from app.schemas.topology import TopologyNode, TopologyResponse
from app.services import topology

NOW = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
HOST_A = "01ARZ3NDEKTSV4RRFFQ69G5FA1"
HOST_B = "01ARZ3NDEKTSV4RRFFQ69G5FA2"
HOST_C = "01ARZ3NDEKTSV4RRFFQ69G5FA3"
EXTERNAL_HTTPS = "external:93.184.216.34:443"
STALE_SNAPSHOT_AGE = timedelta(
    seconds=topology.STALE_AFTER_REFRESHES * topology.REFRESH_INTERVAL_SECONDS
)


@pytest.fixture(autouse=True)
def _clean_topology_state() -> Iterator[None]:
    """The cache is module state: clear it around every test so nothing leaks."""
    topology.reset_topology()
    yield
    topology.reset_topology()


# ------------------------------------------------------------------------------- fakes


class _RowResult:
    """The result object a session's ``execute`` answers with."""

    def __init__(self, rows: Sequence[Any]) -> None:
        self._rows = list(rows)

    def all(self) -> list[Any]:
        return list(self._rows)


class _FakeSession:
    """A session that answers the hosts select with fixed rows and records statements."""

    def __init__(self, rows: Sequence[Any] = ()) -> None:
        self.rows = list(rows)
        self.statements: list[Any] = []

    async def execute(self, statement: Any) -> _RowResult:
        self.statements.append(statement)
        return _RowResult(self.rows)


class _FailingSession:
    """A session whose read always fails, as an unreachable PostgreSQL would."""

    def __init__(self) -> None:
        self.attempts = 0

    async def execute(self, statement: Any) -> _RowResult:
        self.attempts += 1
        raise RuntimeError("connection refused for postgresql://fleetview:secret@db/fleetview")


class _SlowSession(_FakeSession):
    """A session that yields while reading, so two refreshes can overlap."""

    def __init__(self, rows: Sequence[Any] = ()) -> None:
        super().__init__(rows)
        self.active = 0
        self.max_active = 0

    async def execute(self, statement: Any) -> _RowResult:
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        await asyncio.sleep(0)
        self.active -= 1
        return await super().execute(statement)


# --------------------------------------------------------------------------- factories


def _interface(name: str = "eth0", addresses: Sequence[str] = ()) -> InterfaceInfo:
    return InterfaceInfo(name=name, addresses=list(addresses))


def _listener(port: int, *, address: str = "10.0.0.5", protocol: str = "tcp") -> ListeningPort:
    return ListeningPort(protocol=protocol, address=address, port=port)


def _connection(
    *,
    remote: str,
    remote_port: int,
    local: str = "10.0.0.5",
    local_port: int = 41234,
    state: str = "ESTABLISHED",
) -> ConnectionInfo:
    return ConnectionInfo(
        protocol="tcp",
        local_address=local,
        local_port=local_port,
        remote_address=remote,
        remote_port=remote_port,
        state=state,
    )


def _inventory(
    *,
    interfaces: Sequence[InterfaceInfo] = (),
    listeners: Sequence[ListeningPort] = (),
    connections: Sequence[ConnectionInfo] = (),
) -> InventoryBlock:
    return InventoryBlock(
        hostname="sim",
        interfaces=list(interfaces),
        listening_ports=list(listeners),
        connections=list(connections),
    )


def _row(
    host_id: object,
    name: str | None,
    *,
    status: str | None = "up",
    last_report_at: object = NOW,
    report_interval_seconds: object = 30,
) -> tuple[Any, ...]:
    """One ``hosts`` row in the order the module's five-column select reads it."""
    return (host_id, name, status, last_report_at, report_interval_seconds)


def _record(
    host_id: object,
    inventory: InventoryBlock | None = None,
    *,
    host_name: object = None,
    host_status: object = "up",
    last_report_at: object = NOW,
    report_interval_seconds: object = 30,
) -> None:
    topology.record_inventory(
        host_id,
        _inventory() if inventory is None else inventory,
        host_name=host_id if host_name is None else host_name,
        host_status=host_status,
        last_report_at=last_report_at,
        report_interval_seconds=report_interval_seconds,
    )


def _nodes_by_id(response: TopologyResponse) -> dict[str, TopologyNode]:
    return {node.id: node for node in response.nodes}


def _only_node(response: TopologyResponse) -> TopologyNode:
    assert len(response.nodes) == 1
    return response.nodes[0]


def _link_tuples(response: TopologyResponse) -> list[tuple[str, str, list[int], int]]:
    return [
        (link.source, link.target, link.ports, link.established_count) for link in response.links
    ]


# ------------------------------------------------------------------- exported surface


def test_the_module_exports_the_documented_surface() -> None:
    assert set(topology.__all__) == {
        "MAX_TRACKED_HOSTS",
        "REFRESH_INTERVAL_SECONDS",
        "STALE_AFTER_INTERVALS",
        "STALE_AFTER_REFRESHES",
        "forget_host",
        "latest_inventory",
        "record_inventory",
        "refresh",
        "reset_topology",
        "snapshot",
        "stats",
    }
    for name in topology.__all__:
        assert hasattr(topology, name)


def test_the_published_cadence_constants_are_the_documented_values() -> None:
    # Five times the plan's 200-host sizing (plan 0.3.3), the 30-second refresh
    # cadence (plan 0.7.4), three missed cadences before a snapshot reads stale and
    # three report intervals before a host does (plan 0.4.6, plan 0.4.8).
    assert topology.MAX_TRACKED_HOSTS == 1000
    assert topology.REFRESH_INTERVAL_SECONDS == 30
    assert topology.STALE_AFTER_REFRESHES == 3
    assert topology.STALE_AFTER_INTERVALS == 3


# --------------------------------------------------------------------- record_inventory


async def test_record_inventory_keeps_the_latest_inventory_per_host() -> None:
    _record(
        HOST_A,
        _inventory(listeners=[_listener(443), _listener(80)]),
        host_name="sim-a",
        host_status="up",
    )

    response = await topology.snapshot(_FakeSession(), now=NOW)

    node = _only_node(response)
    assert (node.id, node.kind, node.label, node.status, node.ports, node.stale) == (
        HOST_A,
        "host",
        "sim-a",
        "up",
        [80, 443],
        False,
    )


async def test_a_repeat_report_replaces_the_inventory_and_refreshes_its_recency(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(topology, "MAX_TRACKED_HOSTS", 2)
    _record(HOST_A, _inventory(listeners=[_listener(80)]))
    _record(HOST_B, _inventory(listeners=[_listener(5432)]))
    _record(HOST_A, _inventory(listeners=[_listener(8080)]), host_name="sim-a")

    _record(HOST_C, _inventory(listeners=[_listener(6379)]))

    response = await topology.snapshot(_FakeSession(), now=NOW)
    nodes = _nodes_by_id(response)
    assert sorted(nodes) == [HOST_A, HOST_C]
    assert nodes[HOST_A].ports == [8080]
    assert nodes[HOST_A].label == "sim-a"
    assert topology.stats()["hosts"] == 2


@pytest.mark.parametrize(
    "host_id",
    [
        pytest.param("", id="empty"),
        pytest.param(None, id="none"),
        pytest.param(7, id="integer"),
        pytest.param(b"host", id="bytes"),
    ],
)
def test_record_inventory_skips_a_missing_host_id_at_debug_level(
    host_id: object, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger="app.services.topology")

    topology.record_inventory(
        host_id,
        _inventory(),
        host_name="ghost",
        host_status="up",
        last_report_at=NOW,
    )

    assert topology.stats() == {"hosts": 0, "nodes": 0, "links": 0, "stale": 0}
    assert [entry.getMessage() for entry in caplog.records] == [
        "topology inventory skipped: a host id is required"
    ]


def test_record_inventory_skips_a_value_that_is_not_an_inventory_block(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="app.services.topology")

    for value in (None, {"hostname": "sim-a"}, "inventory", 17):
        topology.record_inventory(
            HOST_A, value, host_name="sim-a", host_status="up", last_report_at=NOW
        )

    assert topology.stats() == {"hosts": 0, "nodes": 0, "links": 0, "stale": 0}
    assert [entry.getMessage() for entry in caplog.records] == [
        f"topology inventory skipped for host {HOST_A}: not an inventory block"
    ] * 4


def test_record_inventory_never_raises_when_the_metadata_cannot_be_built(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="app.services.topology")

    _record(HOST_A, host_name="sim-a", last_report_at=object())

    assert topology.stats() == {"hosts": 0, "nodes": 0, "links": 0, "stale": 0}
    assert [entry.getMessage() for entry in caplog.records] == [
        "topology inventory skipped (AttributeError)"
    ]


async def test_record_inventory_falls_back_to_the_host_id_for_a_blank_name() -> None:
    _record(HOST_A, host_name="")

    response = await topology.snapshot(_FakeSession(), now=NOW)

    assert _only_node(response).label == HOST_A


@pytest.mark.parametrize(
    ("host_status", "wire"),
    [
        pytest.param(HostStatus.up, "up", id="host-status-member"),
        pytest.param(HostStatus.degraded, "degraded", id="degraded-member"),
        pytest.param("pending", "pending", id="plain-string"),
    ],
)
async def test_record_inventory_records_a_host_status_as_its_wire_spelling(
    host_status: object, wire: str
) -> None:
    _record(HOST_A, host_name="sim-a", host_status=host_status)

    response = await topology.snapshot(_FakeSession(), now=NOW)

    assert _only_node(response).status == wire


# --------------------------------------------------------------------- latest_inventory


def test_latest_inventory_returns_the_trimmed_projection_a_host_reported() -> None:
    inventory = _inventory(
        interfaces=[_interface(addresses=["10.0.0.5/24"])],
        listeners=[_listener(443)],
        connections=[_connection(remote="93.184.216.34", remote_port=443)],
    )
    _record(HOST_A, inventory, host_name="sim-a")

    assert topology.latest_inventory(HOST_A) == topology._HostInventory(
        addresses=("10.0.0.5",),
        ports=(443,),
        connections=(
            topology._EstablishedConnection(
                local_address="10.0.0.5",
                local_port=41234,
                remote_address="93.184.216.34",
                remote_port=443,
            ),
        ),
        log_sources=(),
    )


async def test_latest_inventory_answers_the_inventory_of_a_later_report() -> None:
    _record(HOST_A, _inventory(listeners=[_listener(80)]))
    _record(HOST_A, _inventory(listeners=[_listener(8080)]))

    latest = topology.latest_inventory(HOST_A)

    assert latest is not None
    assert latest.ports == (8080,)


def test_the_projection_keeps_only_the_four_trimmed_fields() -> None:
    inventory = InventoryBlock(
        hostname="sim-a",
        fqdn="sim-a.eu-west-1.internal",
        os="Debian GNU/Linux 13 (trixie)",
        kernel="6.12.9-amd64",
        arch="amd64",
        uptime_seconds=546268,
        load1=1.42,
        load5=1.18,
        load15=0.96,
        interfaces=[_interface(addresses=["10.0.0.5/24"])],
        listening_ports=[_listener(443), _listener(80)],
        connections=[_connection(remote="93.184.216.34", remote_port=443)],
        processes=[ProcessInfo(pid=1, name="systemd"), ProcessInfo(pid=21, name="nginx")],
        units=[SystemdUnit(name="nginx.service", active_state="active", enabled=True)],
        containers=[
            ContainerInfo(id="c1", name="web", image="nginx:1.27", state="running"),
        ],
        log_sources=[LogSourceInfo(id="7", path="/var/log/app.log", size_bytes=48213)],
        systemd=True,
    )
    _record(HOST_A, inventory, host_name="sim-a")

    latest = topology.latest_inventory(HOST_A)

    assert latest == topology._HostInventory(
        addresses=("10.0.0.5",),
        ports=(80, 443),
        connections=(
            topology._EstablishedConnection(
                local_address="10.0.0.5",
                local_port=41234,
                remote_address="93.184.216.34",
                remote_port=443,
            ),
        ),
        log_sources=(topology._LogSourceSize(id="7", size_bytes=48213),),
    )
    assert latest is not None
    assert [field.name for field in dataclasses.fields(latest)] == [
        "addresses",
        "ports",
        "connections",
        "log_sources",
    ]
    # Nothing the whole block carried besides those four survives: the process
    # table, the units, the containers and the host's own facts are gone, and the
    # only objects the projection reaches are its own trimmed types.
    assert {
        type(latest),
        *(type(connection) for connection in latest.connections),
        *(type(source) for source in latest.log_sources),
    } == {topology._HostInventory, topology._EstablishedConnection, topology._LogSourceSize}
    for dropped in (
        "hostname",
        "fqdn",
        "os",
        "kernel",
        "arch",
        "boot_time",
        "uptime_seconds",
        "load1",
        "interfaces",
        "listening_ports",
        "processes",
        "units",
        "containers",
        "systemd",
        "container_runtime_error",
    ):
        assert not hasattr(latest, dropped)


def test_log_source_sizes_survive_the_trimming() -> None:
    # ``routes_hosts._log_source_sizes`` renders ``last_seen_size`` from these, and a
    # source's size has no column (plan 0.7.2): the projection is the only place it
    # lives once the report is cached.
    inventory = InventoryBlock(
        hostname="sim-a",
        log_sources=[
            LogSourceInfo(id="3", path="/var/log/app.log", size_bytes=48213, inode=11),
            LogSourceInfo(id="not-a-source", path="/var/log/other.log", size_bytes=0),
        ],
    )
    _record(HOST_A, inventory, host_name="sim-a")

    latest = topology.latest_inventory(HOST_A)

    assert latest is not None
    assert [(source.id, source.size_bytes) for source in latest.log_sources] == [
        ("3", 48213),
        ("not-a-source", 0),
    ]


@pytest.mark.parametrize(
    ("connection", "kept"),
    [
        pytest.param(_connection(remote="93.184.216.34", remote_port=443), True, id="established"),
        pytest.param(
            _connection(remote="93.184.216.34", remote_port=443, state="  Established  "),
            True,
            id="established-mixed-case",
        ),
        pytest.param(
            _connection(remote="169.254.10.20", remote_port=9000), True, id="link-local-remote-kept"
        ),
        pytest.param(
            _connection(remote="93.184.216.34", remote_port=443, state="TIME_WAIT"),
            False,
            id="not-established",
        ),
        pytest.param(
            _connection(remote="93.184.216.34", remote_port=443, state=""),
            False,
            id="blank-state",
        ),
        pytest.param(
            _connection(remote="127.0.0.1", remote_port=6379), False, id="loopback-remote"
        ),
        pytest.param(_connection(remote="::1", remote_port=6379), False, id="ipv6-loopback-remote"),
        pytest.param(_connection(remote="::", remote_port=0), False, id="unspecified-remote"),
        pytest.param(
            _connection(remote="not-an-address", remote_port=443), False, id="malformed-remote"
        ),
        pytest.param(
            _connection(local="not-an-address", remote="93.184.216.34", remote_port=443),
            False,
            id="malformed-local",
        ),
    ],
)
def test_the_projection_keeps_only_the_connections_the_graph_can_draw(
    connection: ConnectionInfo, kept: bool
) -> None:
    _record(HOST_A, _inventory(connections=[connection]), host_name="sim-a")

    latest = topology.latest_inventory(HOST_A)

    assert latest is not None
    assert bool(latest.connections) is kept


def test_the_projection_shares_one_string_per_address_within_a_host() -> None:
    _record(
        HOST_A,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.5/24"])],
            connections=[
                _connection(local_port=41001, remote="93.184.216.34", remote_port=443),
                _connection(local_port=41002, remote="93.184.216.34", remote_port=443),
                _connection(local_port=41003, remote="203.0.113.9", remote_port=443),
            ],
        ),
        host_name="sim-a",
    )

    latest = topology.latest_inventory(HOST_A)

    assert latest is not None
    first, second, third = latest.connections
    # A host with thousands of connections to the same few peers otherwise holds
    # thousands of copies of the same address text.
    assert first.local_address is second.local_address
    assert first.remote_address is second.remote_address
    assert first.local_address is latest.addresses[0]
    assert first.remote_address is not third.remote_address
    assert [connection.remote_address for connection in latest.connections] == [
        "93.184.216.34",
        "93.184.216.34",
        "203.0.113.9",
    ]


@pytest.mark.parametrize(
    "host_id",
    [
        pytest.param(HOST_B, id="never-reported"),
        pytest.param("", id="empty"),
        pytest.param(7, id="integer"),
        pytest.param(None, id="none"),
        pytest.param(b"host", id="bytes"),
    ],
)
def test_latest_inventory_is_none_for_an_id_the_cache_holds_nothing_for(host_id: object) -> None:
    _record(HOST_A)

    assert topology.latest_inventory(host_id) is None


def test_reading_an_inventory_leaves_the_cache_recency_order_untouched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(topology, "MAX_TRACKED_HOSTS", 2)
    _record(HOST_A)

    assert topology.latest_inventory(HOST_A) is not None

    _record(HOST_B)
    _record(HOST_C)

    # The read did not move A to the end, so A is still the oldest and the one evicted.
    assert topology.latest_inventory(HOST_A) is None
    assert topology.latest_inventory(HOST_B) is not None
    assert topology.latest_inventory(HOST_C) is not None


def test_forget_host_clears_the_inventory_it_drops() -> None:
    _record(HOST_A)
    _record(HOST_B)

    topology.forget_host(HOST_A)

    assert topology.latest_inventory(HOST_A) is None
    assert topology.latest_inventory(HOST_B) is not None


def test_reset_topology_clears_the_held_inventories() -> None:
    _record(HOST_A)

    topology.reset_topology()

    assert topology.latest_inventory(HOST_A) is None


# ------------------------------------------------------------------------- forget_host


def test_forget_host_without_a_snapshot_only_drops_the_cached_host() -> None:
    _record(HOST_A)

    topology.forget_host(HOST_A)

    assert topology.stats() == {"hosts": 0, "nodes": 0, "links": 0, "stale": 0}


async def test_forget_host_drops_the_host_from_the_cache_and_the_served_snapshot() -> None:
    _record(
        HOST_A,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.5/24"])],
            listeners=[_listener(80)],
            connections=[_connection(remote="10.0.0.6", remote_port=5432)],
        ),
        host_name="sim-a",
    )
    _record(
        HOST_B,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.6/24"])],
            listeners=[_listener(5432, address="10.0.0.6")],
        ),
        host_name="sim-b",
    )
    session = _FakeSession([_row(HOST_A, "sim-a"), _row(HOST_B, "sim-b")])
    before = await topology.snapshot(session, now=NOW)
    assert [(link.source, link.target) for link in before.links] == [(HOST_A, HOST_B)]

    topology.forget_host(HOST_A)

    served = await topology.snapshot(session, now=NOW)
    assert [node.id for node in served.nodes] == [HOST_B]
    assert served.links == []
    assert topology.stats() == {"hosts": 1, "nodes": 1, "links": 0, "stale": 0}

    # The inventory went with the metadata: re-reading rows that still name the host
    # draws it without its ports and without its edge.
    await topology.refresh(session, now=NOW + timedelta(seconds=30))
    rebuilt = await topology.snapshot(session, now=NOW + timedelta(seconds=30))
    nodes = _nodes_by_id(rebuilt)
    assert sorted(nodes) == [HOST_A, HOST_B]
    assert nodes[HOST_A].ports == []
    assert rebuilt.links == []


async def test_forget_host_removes_only_the_external_leaves_its_links_referenced() -> None:
    _record(
        HOST_A,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.5/24"])],
            connections=[
                _connection(local_port=40001, remote="93.184.216.34", remote_port=443),
                _connection(local_port=40002, remote="203.0.113.9", remote_port=443),
            ],
        ),
        host_name="sim-a",
    )
    _record(
        HOST_B,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.6/24"])],
            connections=[
                _connection(
                    local="10.0.0.6",
                    local_port=40003,
                    remote="203.0.113.9",
                    remote_port=443,
                )
            ],
        ),
        host_name="sim-b",
    )
    session = _FakeSession([_row(HOST_A, "sim-a"), _row(HOST_B, "sim-b")])
    before = await topology.snapshot(session, now=NOW)
    assert [node.id for node in before.nodes] == [
        HOST_A,
        HOST_B,
        "external:203.0.113.9:443",
        EXTERNAL_HTTPS,
    ]
    assert [(link.source, link.target) for link in before.links] == [
        (HOST_A, "external:203.0.113.9:443"),
        (HOST_A, EXTERNAL_HTTPS),
        (HOST_B, "external:203.0.113.9:443"),
    ]

    topology.forget_host(HOST_A)

    served = await topology.snapshot(session, now=NOW)
    assert [node.id for node in served.nodes] == [HOST_B, "external:203.0.113.9:443"]
    assert [(link.source, link.target) for link in served.links] == [
        (HOST_B, "external:203.0.113.9:443")
    ]


async def test_forget_host_is_a_noop_when_the_snapshot_holds_nothing_of_that_host() -> None:
    _record(
        HOST_A,
        _inventory(
            connections=[_connection(local_port=40001, remote="93.184.216.34", remote_port=443)]
        ),
        host_name="sim-a",
    )
    session = _FakeSession([_row(HOST_A, "sim-a")])
    await topology.snapshot(session, now=NOW)

    topology.forget_host("01ARZ3NDEKTSV4RRFFQ69G5FA9")

    served = await topology.snapshot(session, now=NOW + timedelta(seconds=30))
    assert [node.id for node in served.nodes] == [HOST_A, EXTERNAL_HTTPS]
    assert [link.target for link in served.links] == [EXTERNAL_HTTPS]
    assert topology.stats() == {"hosts": 1, "nodes": 2, "links": 1, "stale": 0}


async def test_forget_host_drops_an_external_leaf_nothing_references_any_more() -> None:
    _record(
        HOST_A,
        _inventory(
            connections=[_connection(local_port=40001, remote="93.184.216.34", remote_port=443)]
        ),
        host_name="sim-a",
    )
    session = _FakeSession([_row(HOST_A, "sim-a")])
    await topology.snapshot(session, now=NOW)

    topology.forget_host(HOST_A)

    served = await topology.snapshot(session, now=NOW + timedelta(seconds=30))
    assert served.nodes == []
    assert served.links == []


# ----------------------------------------------------------------------------- refresh


async def test_refresh_reads_the_hosts_columns_once_and_rebuilds_the_snapshot() -> None:
    _record(
        HOST_A,
        _inventory(listeners=[_listener(80)]),
        host_name="cached-name",
        host_status="pending",
        last_report_at=NOW - timedelta(seconds=600),
    )
    session = _FakeSession([_row(HOST_A, "sim-a", status="up", last_report_at=NOW)])

    await topology.refresh(session, now=NOW)

    assert len(session.statements) == 1
    assert list(session.statements[0].selected_columns.keys()) == [
        "id",
        "name",
        "status",
        "last_report_at",
        "report_interval_seconds",
    ]
    assert topology.stats() == {"hosts": 1, "nodes": 1, "links": 0, "stale": 0}

    response = await topology.snapshot(session, now=NOW)
    node = _only_node(response)
    assert (node.label, node.status, node.ports, node.stale) == ("sim-a", "up", [80], False)
    assert response.generated_at == NOW
    assert response.stale is False
    assert len(session.statements) == 1


async def test_refresh_keeps_the_previous_snapshot_and_marks_it_stale_when_the_read_fails(
    caplog: pytest.LogCaptureFixture,
) -> None:
    _record(HOST_A, _inventory(listeners=[_listener(80)]), host_name="sim-a")
    await topology.refresh(_FakeSession([_row(HOST_A, "sim-a")]), now=NOW)
    before = await topology.snapshot(_FakeSession(), now=NOW)
    caplog.set_level(logging.WARNING, logger="app.services.topology")

    await topology.refresh(_FailingSession(), now=NOW + timedelta(seconds=30))

    assert topology.stats() == {"hosts": 1, "nodes": 1, "links": 0, "stale": 1}
    after = await topology.snapshot(_FakeSession(), now=NOW + timedelta(seconds=30))
    assert after.nodes == before.nodes
    assert after.links == before.links
    assert after.generated_at == NOW
    assert after.stale is True
    internal = await topology.snapshot(
        _FakeSession(), include_external=False, now=NOW + timedelta(seconds=30)
    )
    assert internal.stale is True
    assert [entry.getMessage() for entry in caplog.records] == [
        "topology refresh failed (RuntimeError); serving the previous snapshot"
    ]
    assert "secret" not in caplog.text


async def test_refresh_serialises_concurrent_rebuilds() -> None:
    _record(HOST_A, host_name="sim-a")
    session = _SlowSession([_row(HOST_A, "sim-a")])

    await asyncio.gather(
        topology.refresh(session, now=NOW),
        topology.refresh(session, now=NOW + timedelta(seconds=1)),
    )

    assert session.max_active == 1
    assert len(session.statements) == 2
    assert topology.stats() == {"hosts": 1, "nodes": 1, "links": 0, "stale": 0}


async def test_refresh_builds_the_snapshot_in_a_worker_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _record(HOST_A, _inventory(listeners=[_listener(80)]), host_name="sim-a")
    calls: list[tuple[Any, tuple[Any, ...], dict[str, Any]]] = []
    in_threadpool = topology.run_in_threadpool

    async def _recording(func: Any, *args: Any, **kwargs: Any) -> Any:
        calls.append((func, args, kwargs))
        return await in_threadpool(func, *args, **kwargs)

    monkeypatch.setattr(topology, "run_in_threadpool", _recording)

    await topology.refresh(_FakeSession([_row(HOST_A, "sim-a")]), now=NOW)

    assert [call[0] for call in calls] == [topology._build_snapshot]
    _, args, kwargs = calls[0]
    hosts, inventories = args
    # Copies taken on the loop before the hand-off, not the live module state the
    # thread would be reading while a report lands.
    assert hosts is not topology._meta
    assert inventories is not topology._inventories
    assert list(hosts) == [HOST_A]
    assert list(inventories) == [HOST_A]
    assert kwargs == {"now": NOW}
    assert topology.stats() == {"hosts": 1, "nodes": 1, "links": 0, "stale": 0}
    response = await topology.snapshot(_FakeSession(), now=NOW)
    assert _only_node(response).ports == [80]


@pytest.mark.parametrize("reported", [True, False], ids=["reported-inventory", "row-only"])
async def test_refresh_drops_a_build_that_raced_a_host_delete(
    monkeypatch: pytest.MonkeyPatch, reported: bool
) -> None:
    # A delete lands while the snapshot is being built in the worker thread:
    # forget_host prunes the snapshot being served and drops the cache entry, and the
    # graph the thread built from the pre-delete copies must not be installed over
    # it. Both attempts are raced here — one delete each — so the build is dropped
    # and the pruned snapshot is what stays served until the next cadence.
    # ``reported`` covers both hosts forget_host can be called for: one that reported
    # an inventory, and one that only has a row, whose node lives in the snapshot
    # alone.
    if reported:
        _record(HOST_A, _inventory(listeners=[_listener(80)]), host_name="sim-a")
        row_a = _row(HOST_A, "sim-a")
    else:
        # A host that only has a row and has never reported reads ``pending``: its empty
        # node is the truth, not a missing inventory, so the snapshot is complete anyway.
        row_a = _row(HOST_A, "sim-a", status="pending", last_report_at=None)
    _record(HOST_B, _inventory(listeners=[_listener(5432)]), host_name="sim-b")
    _record(HOST_C, _inventory(listeners=[_listener(443)]), host_name="sim-c")
    session = _FakeSession([row_a, _row(HOST_B, "sim-b"), _row(HOST_C, "sim-c")])
    await topology.refresh(session, now=NOW)
    before = await topology.snapshot(session, now=NOW)
    assert sorted(_nodes_by_id(before)) == [HOST_A, HOST_B, HOST_C]

    in_threadpool = topology.run_in_threadpool
    deletions = iter((HOST_A, HOST_B))

    async def _build_then_delete(func: Any, *args: Any, **kwargs: Any) -> Any:
        built = await in_threadpool(func, *args, **kwargs)
        topology.forget_host(next(deletions))
        return built

    monkeypatch.setattr(topology, "run_in_threadpool", _build_then_delete)
    racing = NOW + timedelta(seconds=30)

    # Both deletes have committed, so the rows this refresh reads no longer carry
    # either host — which is what the delete path guarantees before it calls
    # forget_host.
    await topology.refresh(_FakeSession([_row(HOST_C, "sim-c")]), now=racing)

    served = await topology.snapshot(_FakeSession(), now=racing)
    assert [node.id for node in served.nodes] == [HOST_C]
    assert served.links == []
    # The pruned snapshot, its age and the stale flag are left as forget_host and the
    # previous install left them: the drop is not a failed refresh.
    assert served.generated_at == NOW
    assert served.stale is False
    assert topology.stats() == {"hosts": 1, "nodes": 1, "links": 0, "stale": 0}

    # Dropping that build does not block later installs: the next tick builds from
    # the post-delete state and installs what it built.
    monkeypatch.setattr(topology, "run_in_threadpool", in_threadpool)
    _record(HOST_C, _inventory(listeners=[_listener(8443)]), host_name="sim-c")
    later = NOW + timedelta(seconds=60)
    await topology.refresh(_FakeSession([_row(HOST_C, "sim-c", last_report_at=later)]), now=later)

    rebuilt = await topology.snapshot(_FakeSession(), now=later)
    assert [node.id for node in rebuilt.nodes] == [HOST_C]
    assert _only_node(rebuilt).ports == [8443]
    assert rebuilt.generated_at == later
    assert rebuilt.stale is False


async def test_a_refresh_that_raced_a_host_delete_rebuilds_from_the_post_delete_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The delete path commits before it calls forget_host, so the rows the retry
    # reads no longer carry the deleted host: the tick ends with a current snapshot
    # instead of waiting a cadence for the pruned one to be replaced.
    _record(HOST_A, _inventory(listeners=[_listener(80)]), host_name="sim-a")
    _record(HOST_C, _inventory(listeners=[_listener(443)]), host_name="sim-c")
    session = _FakeSession([_row(HOST_A, "sim-a"), _row(HOST_C, "sim-c")])
    await topology.refresh(session, now=NOW)

    in_threadpool = topology.run_in_threadpool
    builds = 0

    async def _build_then_delete_once(func: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal builds
        built = await in_threadpool(func, *args, **kwargs)
        builds += 1
        if builds == 1:
            topology.forget_host(HOST_A)
        return built

    monkeypatch.setattr(topology, "run_in_threadpool", _build_then_delete_once)
    racing = NOW + timedelta(seconds=30)

    await topology.refresh(_FakeSession([_row(HOST_C, "sim-c")]), now=racing)

    served = await topology.snapshot(_FakeSession(), now=racing)
    assert [(node.id, node.ports) for node in served.nodes] == [(HOST_C, [443])]
    assert served.links == []
    assert served.generated_at == racing
    assert served.stale is False
    assert builds == 2
    assert topology.stats() == {"hosts": 1, "nodes": 1, "links": 0, "stale": 0}


def test_the_snapshot_builder_is_a_pure_function_of_its_arguments() -> None:
    # Called with explicit mappings and nothing recorded: the graph is built from
    # the arguments alone, which is what makes it safe to run off the event loop.
    hosts = {HOST_A: topology._HostMeta(name="sim-a", status="up", last_report_at=NOW)}
    inventories = {
        HOST_A: topology._HostInventory(
            addresses=("10.0.0.5",),
            ports=(80,),
            connections=(
                topology._EstablishedConnection(
                    local_address="10.0.0.5",
                    local_port=41234,
                    remote_address="93.184.216.34",
                    remote_port=443,
                ),
            ),
            log_sources=(topology._LogSourceSize(id="7", size_bytes=48213),),
        )
    }

    built = topology._build_snapshot(hosts, inventories, now=NOW)

    assert topology.stats() == {"hosts": 0, "nodes": 0, "links": 0, "stale": 0}
    assert [
        (node.id, node.kind, node.label, node.status, node.ports, node.stale)
        for node in built.nodes
    ] == [
        (HOST_A, "host", "sim-a", "up", [80], False),
        (EXTERNAL_HTTPS, "external", "93.184.216.34:443", None, [], False),
    ]
    assert _link_tuples(built) == [(HOST_A, EXTERNAL_HTTPS, [443], 1)]
    assert (built.generated_at, built.stale) == (NOW, False)
    # Nothing was mutated or added to under it: the mappings are read, not written.
    assert list(hosts) == [HOST_A]
    assert list(inventories) == [HOST_A]


async def test_refresh_lock_is_reused_within_one_event_loop() -> None:
    assert topology._refresh_lock() is topology._refresh_lock()


async def _lock_for_this_loop() -> asyncio.Lock:
    return topology._refresh_lock()


def test_refresh_lock_is_rebuilt_for_a_new_event_loop() -> None:
    # A module-level lock binds itself to the first loop that awaited it and then
    # refuses a second one; each test's loop must get its own.
    first = asyncio.run(_lock_for_this_loop())
    second = asyncio.run(_lock_for_this_loop())

    assert first is not second


# ---------------------------------------------------------------------------- snapshot


async def test_snapshot_builds_the_graph_on_demand_for_a_cold_cache() -> None:
    _record(HOST_A, _inventory(listeners=[_listener(80)]), host_name="sim-a")
    session = _FakeSession([_row(HOST_A, "sim-a")])

    response = await topology.snapshot(session, now=NOW)

    assert len(session.statements) == 1
    assert [node.id for node in response.nodes] == [HOST_A]
    assert response.generated_at == NOW
    assert response.stale is False
    assert topology.stats() == {"hosts": 1, "nodes": 1, "links": 0, "stale": 0}

    again = await topology.snapshot(session, now=NOW + timedelta(seconds=30))
    assert len(session.statements) == 1
    assert again.nodes == response.nodes
    assert again.generated_at == NOW


async def test_snapshot_answers_an_empty_fleet_with_the_empty_graph() -> None:
    response = await topology.snapshot(_FakeSession(), now=NOW)

    assert response.nodes == []
    assert response.links == []
    assert response.generated_at == NOW
    assert response.stale is False
    assert topology.stats() == {"hosts": 0, "nodes": 0, "links": 0, "stale": 0}


async def test_snapshot_reports_stale_when_the_first_build_fails() -> None:
    response = await topology.snapshot(_FailingSession(), now=NOW)

    assert response.nodes == []
    assert response.links == []
    assert response.generated_at == NOW
    assert response.stale is True
    assert topology.stats() == {"hosts": 0, "nodes": 0, "links": 0, "stale": 1}


@pytest.mark.parametrize(
    ("age", "stale"),
    [
        pytest.param(timedelta(0), False, id="fresh"),
        pytest.param(STALE_SNAPSHOT_AGE, False, id="at-the-boundary"),
        pytest.param(STALE_SNAPSHOT_AGE + timedelta(seconds=1), True, id="past-the-boundary"),
    ],
)
async def test_snapshot_is_stale_once_it_is_older_than_three_refresh_cadences(
    age: timedelta, stale: bool
) -> None:
    _record(HOST_A, host_name="sim-a")
    session = _FakeSession([_row(HOST_A, "sim-a")])
    await topology.refresh(session, now=NOW)

    response = await topology.snapshot(session, now=NOW + age)

    assert response.stale is stale
    assert response.generated_at == NOW
    assert len(session.statements) == 1


async def test_snapshot_without_external_leaves_drops_them_and_every_link_touching_one() -> None:
    _record(
        HOST_A,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.5/24"])],
            listeners=[_listener(80)],
            connections=[
                _connection(local_port=40001, remote="10.0.0.6", remote_port=5432),
                _connection(local_port=40002, remote="93.184.216.34", remote_port=443),
            ],
        ),
        host_name="sim-a",
    )
    _record(
        HOST_B,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.6/24"])],
            listeners=[_listener(5432, address="10.0.0.6")],
            connections=[
                _connection(
                    local="10.0.0.6", local_port=40003, remote="198.51.100.7", remote_port=443
                )
            ],
        ),
        host_name="sim-b",
    )
    session = _FakeSession([_row(HOST_A, "sim-a"), _row(HOST_B, "sim-b")])

    full = await topology.snapshot(session, now=NOW, include_external=True)
    assert [node.id for node in full.nodes] == [
        HOST_A,
        HOST_B,
        "external:198.51.100.7:443",
        EXTERNAL_HTTPS,
    ]
    assert [(link.source, link.target) for link in full.links] == [
        (HOST_A, HOST_B),
        (HOST_A, EXTERNAL_HTTPS),
        (HOST_B, "external:198.51.100.7:443"),
    ]

    internal = await topology.snapshot(session, now=NOW, include_external=False)
    assert [node.id for node in internal.nodes] == [HOST_A, HOST_B]
    assert [(link.source, link.target) for link in internal.links] == [(HOST_A, HOST_B)]
    assert internal.generated_at == NOW
    assert internal.stale is False


async def test_snapshot_falls_back_to_the_cached_responses_generated_at(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The module keeps the generation time beside the snapshot; if the companion
    # value is absent, the cached response's own timestamp still decides staleness.
    cached = TopologyResponse(nodes=[], links=[], generated_at=NOW)
    monkeypatch.setattr(topology, "_snapshot", cached)
    monkeypatch.setattr(topology, "_generated_at", None)

    fresh = await topology.snapshot(_FakeSession(), now=NOW + STALE_SNAPSHOT_AGE)
    assert fresh.generated_at == NOW
    assert fresh.stale is False

    old = await topology.snapshot(
        _FakeSession(), now=NOW + STALE_SNAPSHOT_AGE + timedelta(seconds=1)
    )
    assert old.stale is True


async def test_snapshot_defaults_the_moment_to_the_wall_clock() -> None:
    before = datetime.now(UTC)
    response = await topology.snapshot(_FakeSession())
    after = datetime.now(UTC)

    assert before <= response.generated_at <= after
    assert response.generated_at.tzinfo is UTC
    assert response.stale is False


async def test_a_naive_now_is_read_as_utc() -> None:
    _record(HOST_A, host_name="sim-a", last_report_at=NOW)
    session = _FakeSession([_row(HOST_A, "sim-a", last_report_at=NOW)])

    response = await topology.snapshot(session, now=datetime(2026, 3, 1, 10, 0))

    assert response.generated_at == NOW
    assert _only_node(response).stale is False


# ------------------------------------------------------------------------- hosts rows


async def test_a_host_row_without_an_inventory_is_drawn_as_an_empty_node() -> None:
    rows = [_row(HOST_A, "sim-a", status="pending", last_report_at=None)]

    response = await topology.snapshot(_FakeSession(rows), now=NOW)

    node = _only_node(response)
    assert (node.id, node.kind, node.label, node.status, node.ports, node.stale) == (
        HOST_A,
        "host",
        "sim-a",
        "pending",
        [],
        False,
    )
    assert response.links == []


async def test_a_host_only_in_memory_is_drawn_and_a_row_wins_over_cached_metadata() -> None:
    _record(
        HOST_A,
        _inventory(listeners=[_listener(80)]),
        host_name="cached-name",
        host_status="pending",
        last_report_at=NOW - timedelta(seconds=600),
    )
    _record(
        HOST_B,
        _inventory(listeners=[_listener(5432)]),
        host_name="sim-b",
        host_status="up",
        last_report_at=NOW,
    )
    rows = [_row(HOST_A, "sim-a", status="up", last_report_at=NOW)]

    response = await topology.snapshot(_FakeSession(rows), now=NOW)

    nodes = _nodes_by_id(response)
    assert sorted(nodes) == [HOST_A, HOST_B]
    assert (nodes[HOST_A].label, nodes[HOST_A].status, nodes[HOST_A].stale) == (
        "sim-a",
        "up",
        False,
    )
    assert (nodes[HOST_B].label, nodes[HOST_B].ports) == ("sim-b", [5432])


async def test_a_row_without_a_host_id_is_skipped_and_the_rest_still_builds() -> None:
    rows = [
        _row(None, "ghost"),
        _row("", "ghost"),
        _row(7, "ghost"),
        _row(HOST_A, "sim-a"),
    ]

    response = await topology.snapshot(_FakeSession(rows), now=NOW)

    assert [node.id for node in response.nodes] == [HOST_A]


async def test_a_row_with_a_short_tuple_falls_back_to_its_attributes() -> None:
    # A three-column tuple raises IndexError past its end; the remaining columns read
    # as absent and take their documented defaults.
    rows = [(HOST_A, "sim-a", "up")]

    response = await topology.snapshot(_FakeSession(rows), now=NOW)

    node = _only_node(response)
    assert (node.id, node.label, node.status, node.stale) == (HOST_A, "sim-a", "up", False)


async def test_a_row_offering_its_columns_only_by_name_is_read() -> None:
    row = SimpleNamespace(
        id=HOST_A, name="sim-a", status="up", last_report_at=NOW, report_interval_seconds=30
    )

    response = await topology.snapshot(_FakeSession([row]), now=NOW)

    node = _only_node(response)
    # The row reads up with a recent report and this process holds no inventory for it:
    # the empty node is "not yet received", so it carries the staleness marker.
    assert (node.id, node.label, node.status, node.stale) == (HOST_A, "sim-a", "up", True)


async def test_a_row_with_no_name_or_status_uses_the_host_id_and_pending() -> None:
    rows = [_row(HOST_A, None, status=None)]

    response = await topology.snapshot(_FakeSession(rows), now=NOW)

    node = _only_node(response)
    assert (node.id, node.label, node.status, node.stale) == (HOST_A, HOST_A, "pending", False)


@pytest.mark.parametrize(
    ("report_interval_seconds", "stale"),
    [
        pytest.param(45, False, id="custom-interval"),
        pytest.param(0, True, id="zero-defaults-to-30s"),
        pytest.param(-5, True, id="negative-defaults-to-30s"),
        pytest.param(True, True, id="bool-defaults-to-30s"),
        pytest.param(None, True, id="none-defaults-to-30s"),
        pytest.param("45", True, id="non-integer-defaults-to-30s"),
        pytest.param(2.5, True, id="float-defaults-to-30s"),
    ],
)
async def test_a_host_row_report_interval_defaults_to_thirty_seconds(
    report_interval_seconds: object, stale: bool
) -> None:
    # The host last reported 100 seconds ago: stale against three 30-second intervals
    # (90 s) and fresh against three 45-second ones (135 s). The inventory is cached, so
    # the report age alone decides the node's staleness.
    _record(HOST_A, host_name="sim-a", last_report_at=NOW - timedelta(seconds=100))
    rows = [
        _row(
            HOST_A,
            "sim-a",
            last_report_at=NOW - timedelta(seconds=100),
            report_interval_seconds=report_interval_seconds,
        )
    ]

    response = await topology.snapshot(_FakeSession(rows), now=NOW)

    assert _only_node(response).stale is stale


@pytest.mark.parametrize(
    ("last_report_at", "stale"),
    [
        pytest.param(None, False, id="never-reported"),
        pytest.param(NOW, False, id="fresh-aware-utc"),
        pytest.param(datetime(2026, 3, 1, 10, 0), False, id="naive-now-read-as-utc"),
        pytest.param(
            datetime(2026, 3, 1, 10, 0) - timedelta(seconds=91),
            True,
            id="naive-silent-read-as-utc",
        ),
        pytest.param(
            datetime(2026, 3, 1, 12, 0, tzinfo=timezone(timedelta(hours=2))),
            False,
            id="east-offset-now",
        ),
        pytest.param(
            datetime(2026, 3, 1, 6, 0, tzinfo=timezone(timedelta(hours=-4))),
            False,
            id="west-offset-now",
        ),
        pytest.param(
            datetime(2026, 3, 1, 12, 0, tzinfo=timezone(timedelta(hours=2)))
            - timedelta(seconds=91),
            True,
            id="east-offset-silent",
        ),
    ],
)
async def test_a_host_row_last_report_at_is_read_as_aware_utc(
    last_report_at: datetime | None, stale: bool
) -> None:
    # The inventory is cached, so the report age is what decides the node's staleness.
    _record(HOST_A, host_name="sim-a", last_report_at=NOW)
    rows = [_row(HOST_A, "sim-a", last_report_at=last_report_at)]

    response = await topology.snapshot(_FakeSession(rows), now=NOW)

    assert _only_node(response).stale is stale


@pytest.mark.parametrize(
    ("status", "stale"),
    [
        pytest.param("up", False, id="up"),
        pytest.param("pending", False, id="pending"),
        pytest.param("auth_failed", False, id="auth_failed"),
        pytest.param("disabled", False, id="disabled"),
        pytest.param("degraded", True, id="degraded"),
        pytest.param("down", True, id="down"),
    ],
)
async def test_a_down_or_degraded_host_is_marked_stale_whatever_its_last_report(
    status: str, stale: bool
) -> None:
    # The inventory is cached, so the status and the report age decide the node's staleness.
    _record(HOST_A, host_name="sim-a", last_report_at=NOW)
    rows = [_row(HOST_A, "sim-a", status=status, last_report_at=NOW)]

    response = await topology.snapshot(_FakeSession(rows), now=NOW)

    assert _only_node(response).stale is stale


async def test_a_host_silent_past_three_report_intervals_is_stale_and_keeps_its_ports() -> None:
    silent_for = timedelta(seconds=91)
    _record(
        HOST_A,
        _inventory(listeners=[_listener(80)]),
        host_name="sim-a",
        last_report_at=NOW - silent_for,
    )
    rows = [_row(HOST_A, "sim-a", last_report_at=NOW - silent_for)]

    response = await topology.snapshot(_FakeSession(rows), now=NOW)

    node = _only_node(response)
    assert (node.stale, node.ports) == (True, [80])


async def test_a_reporting_host_without_a_cached_inventory_reads_stale_until_it_reports() -> None:
    # A restart empties the memory-only cache (plan 0.4.4 keeps no topology table) while
    # the hosts row still reads up with a recent last_report_at. The empty port list is
    # "not yet received", so the node and the response both read stale — for either
    # include_external shape — and the rebuild that built it was not a failed refresh,
    # so stats() keeps its four keys with stale 0.
    rows = [_row(HOST_A, "sim-a", status="up", last_report_at=NOW)]
    session = _FakeSession(rows)

    warming = await topology.snapshot(session, now=NOW)

    node = _only_node(warming)
    assert (node.status, node.ports, node.stale) == ("up", [], True)
    assert warming.links == []
    assert warming.stale is True
    internal = await topology.snapshot(session, include_external=False, now=NOW)
    assert (internal.nodes, internal.links, internal.stale) == (warming.nodes, [], True)
    assert topology.stats() == {"hosts": 0, "nodes": 1, "links": 0, "stale": 0}

    _record(HOST_A, _inventory(listeners=[_listener(80)]), host_name="sim-a")
    reported_at = NOW + timedelta(seconds=30)
    await topology.refresh(session, now=reported_at)

    reported = await topology.snapshot(session, now=reported_at)
    node = _only_node(reported)
    assert (node.status, node.ports, node.stale) == ("up", [80], False)
    assert reported.stale is False
    assert topology.stats() == {"hosts": 1, "nodes": 1, "links": 0, "stale": 0}

    # The not-yet-populated marker clears with the snapshot it described, so a cleared
    # cache owes no host an inventory.
    topology.reset_topology()
    cleared = await topology.snapshot(_FakeSession(), now=reported_at)
    assert (cleared.nodes, cleared.links, cleared.stale) == ([], [], False)


@pytest.mark.parametrize(
    ("status", "last_report_at"),
    [
        pytest.param("pending", None, id="pending-never-reported"),
        pytest.param("up", None, id="up-with-no-report-yet"),
    ],
)
async def test_a_host_that_owes_no_inventory_is_not_marked_stale(
    status: str, last_report_at: datetime | None
) -> None:
    # A host that has never reported is owed no inventory: its empty node is the truth,
    # so neither the node nor the response carries a staleness marker.
    rows = [_row(HOST_A, "sim-a", status=status, last_report_at=last_report_at)]

    response = await topology.snapshot(_FakeSession(rows), now=NOW)

    node = _only_node(response)
    assert (node.status, node.ports, node.stale) == (status, [], False)
    assert response.stale is False


@pytest.mark.parametrize(
    ("status", "node_stale"),
    [
        pytest.param("down", True, id="down"),
        pytest.param("auth_failed", False, id="auth_failed"),
        pytest.param("disabled", False, id="disabled"),
    ],
)
async def test_a_non_reporting_host_without_a_cached_inventory_does_not_stale_the_snapshot(
    status: str, node_stale: bool
) -> None:
    # A host that is not reporting is owed no inventory either: the response stays
    # fresh, and only a ``down`` status marks the node itself stale.
    rows = [_row(HOST_A, "sim-a", status=status, last_report_at=NOW)]

    response = await topology.snapshot(_FakeSession(rows), now=NOW)

    node = _only_node(response)
    assert (node.status, node.ports, node.stale) == (status, [], node_stale)
    assert response.stale is False
    assert topology.stats() == {"hosts": 0, "nodes": 1, "links": 0, "stale": 0}


async def test_host_nodes_sort_by_name_then_id_and_external_nodes_by_id() -> None:
    _record(
        HOST_C,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.7/24"])],
            connections=[
                _connection(
                    local="10.0.0.7", local_port=40001, remote="203.0.113.9", remote_port=443
                ),
                _connection(
                    local="10.0.0.7", local_port=40002, remote="198.51.100.7", remote_port=443
                ),
            ],
        ),
        host_name="zeta",
    )
    rows = [
        _row(HOST_B, "alpha"),
        _row(HOST_A, "alpha"),
        _row(HOST_C, "zeta"),
    ]

    response = await topology.snapshot(_FakeSession(rows), now=NOW)

    assert [node.id for node in response.nodes] == [
        HOST_A,
        HOST_B,
        HOST_C,
        "external:198.51.100.7:443",
        "external:203.0.113.9:443",
    ]
    assert [link.target for link in response.links] == [
        "external:198.51.100.7:443",
        "external:203.0.113.9:443",
    ]


# -------------------------------------------------------------------- graph derivation


async def test_node_ports_come_from_listening_tcp_sockets() -> None:
    _record(
        HOST_A,
        _inventory(
            listeners=[
                _listener(443),
                _listener(80),
                _listener(80, address="10.0.0.5/24"),
                _listener(6379, address="127.0.0.1"),
                _listener(6379, address="::1"),
                _listener(9000, address="not-an-address"),
                _listener(45678, address="127.0.0.11"),
                _listener(53, protocol="udp"),
            ]
        ),
        host_name="sim-a",
    )

    response = await topology.snapshot(_FakeSession([_row(HOST_A, "sim-a")]), now=NOW)

    # 80 and 6379 twice each; the sandbox resolver's 127.0.0.11 listener and the UDP
    # socket are left out; the listener whose address cannot be parsed keeps its port.
    assert _only_node(response).ports == [80, 443, 6379, 9000]


async def test_a_connection_between_two_managed_hosts_resolves_to_one_edge() -> None:
    _record(
        HOST_A,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.5/24"])],
            connections=[_connection(remote="10.0.0.6", remote_port=5432)],
        ),
        host_name="sim-a",
    )
    _record(
        HOST_B,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.6/24"])],
            listeners=[_listener(5432, address="10.0.0.6")],
            connections=[
                _connection(local="10.0.0.6", local_port=5432, remote="10.0.0.5", remote_port=41234)
            ],
        ),
        host_name="sim-b",
    )

    response = await topology.snapshot(
        _FakeSession([_row(HOST_A, "sim-a"), _row(HOST_B, "sim-b")]), now=NOW
    )

    nodes = _nodes_by_id(response)
    assert (nodes[HOST_A].ports, nodes[HOST_B].ports) == ([], [5432])
    assert _link_tuples(response) == [(HOST_A, HOST_B, [5432], 1)]


@pytest.mark.parametrize("reporter", ["client", "server"])
async def test_the_edge_direction_comes_from_the_end_holding_the_listening_port(
    reporter: str,
) -> None:
    client_connection = _connection(remote="10.0.0.6", remote_port=5432)
    server_connection = _connection(
        local="10.0.0.6", local_port=5432, remote="10.0.0.5", remote_port=41234
    )
    _record(
        HOST_A,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.5/24"])],
            connections=[client_connection] if reporter == "client" else [],
        ),
        host_name="sim-a",
    )
    _record(
        HOST_B,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.6/24"])],
            listeners=[_listener(5432, address="10.0.0.6")],
            connections=[server_connection] if reporter == "server" else [],
        ),
        host_name="sim-b",
    )

    response = await topology.snapshot(
        _FakeSession([_row(HOST_A, "sim-a"), _row(HOST_B, "sim-b")]), now=NOW
    )

    assert _link_tuples(response) == [(HOST_A, HOST_B, [5432], 1)]


@pytest.mark.parametrize(
    ("a_listeners", "b_listeners", "expected"),
    [
        pytest.param([], [], (HOST_A, HOST_B, [44123], 1), id="neither-end-listens"),
        pytest.param(
            [_listener(41234)],
            [_listener(5432)],
            (HOST_A, HOST_B, [5432], 1),
            id="both-ends-listen",
        ),
    ],
)
async def test_a_connection_no_single_end_listens_for_keeps_the_reporting_host_as_source(
    a_listeners: list[ListeningPort], b_listeners: list[ListeningPort], expected: tuple[Any, ...]
) -> None:
    remote_port = expected[2][0]
    _record(
        HOST_A,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.5/24"])],
            listeners=a_listeners,
            connections=[_connection(remote="10.0.0.6", remote_port=remote_port)],
        ),
        host_name="sim-a",
    )
    _record(
        HOST_B,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.6/24"])],
            listeners=b_listeners,
        ),
        host_name="sim-b",
    )

    response = await topology.snapshot(
        _FakeSession([_row(HOST_A, "sim-a"), _row(HOST_B, "sim-b")]), now=NOW
    )

    assert _link_tuples(response) == [expected]


async def test_parallel_connections_to_one_peer_collapse_into_one_link() -> None:
    _record(
        HOST_A,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.5/24"])],
            connections=[
                _connection(local_port=41234, remote="10.0.0.6", remote_port=5432),
                _connection(local_port=41235, remote="10.0.0.6", remote_port=5432),
                _connection(local_port=41236, remote="10.0.0.6", remote_port=5433),
            ],
        ),
        host_name="sim-a",
    )
    _record(
        HOST_B,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.6/24"])],
            listeners=[_listener(5432, address="10.0.0.6"), _listener(5433, address="10.0.0.6")],
        ),
        host_name="sim-b",
    )

    response = await topology.snapshot(
        _FakeSession([_row(HOST_A, "sim-a"), _row(HOST_B, "sim-b")]), now=NOW
    )

    assert _link_tuples(response) == [(HOST_A, HOST_B, [5432, 5433], 3)]


async def test_a_connection_to_an_unclaimed_address_becomes_an_external_leaf() -> None:
    _record(
        HOST_A,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.5/24"])],
            connections=[_connection(remote="93.184.216.34", remote_port=443)],
        ),
        host_name="sim-a",
    )

    response = await topology.snapshot(_FakeSession([_row(HOST_A, "sim-a")]), now=NOW)

    nodes = _nodes_by_id(response)
    assert sorted(nodes) == [HOST_A, EXTERNAL_HTTPS]
    assert nodes[EXTERNAL_HTTPS] == TopologyNode(
        id=EXTERNAL_HTTPS,
        kind="external",
        label="93.184.216.34:443",
        status=None,
        ports=[],
        stale=False,
    )
    assert _link_tuples(response) == [(HOST_A, EXTERNAL_HTTPS, [443], 1)]


async def test_an_address_two_hosts_both_claim_is_dropped_rather_than_guessed() -> None:
    _record(
        HOST_A,
        _inventory(interfaces=[_interface(addresses=["172.17.0.1/16"])]),
        host_name="sim-a",
    )
    _record(
        HOST_B,
        _inventory(interfaces=[_interface(addresses=["172.17.0.1/16"])]),
        host_name="sim-b",
    )
    _record(
        HOST_C,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.7/24"])],
            connections=[
                _connection(
                    local="10.0.0.7", local_port=40000, remote="172.17.0.1", remote_port=5432
                )
            ],
        ),
        host_name="sim-c",
    )

    response = await topology.snapshot(
        _FakeSession([_row(HOST_A, "sim-a"), _row(HOST_B, "sim-b"), _row(HOST_C, "sim-c")]),
        now=NOW,
    )

    assert _link_tuples(response) == [(HOST_C, "external:172.17.0.1:5432", [5432], 1)]
    assert _nodes_by_id(response)["external:172.17.0.1:5432"].status is None


async def test_loopback_and_link_local_addresses_never_resolve_to_a_host() -> None:
    _record(
        HOST_B,
        _inventory(
            interfaces=[
                _interface(
                    addresses=[
                        "127.0.0.1",
                        "::1",
                        "169.254.10.20",
                        "fe80::1%eth0",
                        "10.0.0.6/24",
                    ]
                )
            ],
            listeners=[_listener(5432)],
        ),
        host_name="sim-b",
    )
    _record(
        HOST_A,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.5/24"])],
            connections=[
                _connection(local_port=41001, remote="169.254.10.20", remote_port=9000),
                _connection(local_port=41002, remote="fe80::1", remote_port=9001),
                _connection(local_port=41003, remote="10.0.0.6", remote_port=5432),
                _connection(local_port=41004, remote="127.0.0.1", remote_port=6379),
                _connection(local_port=41005, remote="::1", remote_port=6379),
            ],
        ),
        host_name="sim-a",
    )

    response = await topology.snapshot(
        _FakeSession([_row(HOST_A, "sim-a"), _row(HOST_B, "sim-b")]), now=NOW
    )

    assert [(link.source, link.target) for link in response.links] == [
        (HOST_A, HOST_B),
        (HOST_A, "external:169.254.10.20:9000"),
        (HOST_A, "external:fe80::1:9001"),
    ]


def test_the_address_map_keeps_only_unique_global_addresses() -> None:
    # Exercised directly because a loopback remote end is also filtered at the edge
    # level: only the map itself shows which addresses it holds. The inventories are
    # the trimmed projections the graph is built from, so the filtering of loopback,
    # link-local and unparseable addresses has already happened when they arrive.
    hosts = {
        HOST_A: topology._HostMeta(name="sim-a", status="up", last_report_at=None),
        HOST_B: topology._HostMeta(name="sim-b", status="up", last_report_at=None),
        HOST_C: topology._HostMeta(name="sim-c", status="up", last_report_at=None),
    }
    inventories = {
        HOST_A: topology._project_inventory(
            _inventory(
                interfaces=[
                    _interface(
                        addresses=[
                            "10.0.0.5/24",
                            "127.0.0.1",
                            "::1",
                            "169.254.10.20",
                            "fe80::1%eth0",
                        ]
                    ),
                    _interface(
                        name="eth1",
                        addresses=["172.17.0.1", "not-an-address", ""],
                    ),
                ]
            )
        ),
        HOST_B: topology._project_inventory(
            _inventory(interfaces=[_interface(addresses=["172.17.0.1", "::ffff:10.0.0.6"])])
        ),
        HOST_C: topology._project_inventory(_inventory()),
    }

    owners = topology._address_owners(hosts, inventories)

    assert owners == {"10.0.0.5": HOST_A, "10.0.0.6": HOST_B}


async def test_an_ipv4_mapped_ipv6_interface_address_resolves_the_connection() -> None:
    _record(
        HOST_B,
        _inventory(
            interfaces=[_interface(addresses=["::ffff:10.0.0.6"])],
            listeners=[_listener(5432, address="10.0.0.6")],
        ),
        host_name="sim-b",
    )
    _record(
        HOST_A,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.5/24"])],
            connections=[_connection(remote="10.0.0.6", remote_port=5432)],
        ),
        host_name="sim-a",
    )

    response = await topology.snapshot(
        _FakeSession([_row(HOST_A, "sim-a"), _row(HOST_B, "sim-b")]), now=NOW
    )

    assert _link_tuples(response) == [(HOST_A, HOST_B, [5432], 1)]


async def test_an_interface_address_with_a_zone_id_resolves_the_connection() -> None:
    _record(
        HOST_B,
        _inventory(
            interfaces=[_interface(addresses=["2001:db8::1%eth0"])],
            listeners=[_listener(8443, address="2001:db8::1")],
        ),
        host_name="sim-b",
    )
    _record(
        HOST_A,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.5/24"])],
            connections=[_connection(remote="2001:db8::1", remote_port=8443)],
        ),
        host_name="sim-a",
    )

    response = await topology.snapshot(
        _FakeSession([_row(HOST_A, "sim-a"), _row(HOST_B, "sim-b")]), now=NOW
    )

    assert _link_tuples(response) == [(HOST_A, HOST_B, [8443], 1)]


@pytest.mark.parametrize(
    "state",
    [
        pytest.param("TIME_WAIT", id="time-wait"),
        pytest.param("LISTEN", id="listen"),
        pytest.param("SYN_SENT", id="syn-sent"),
        pytest.param("CLOSE_WAIT", id="close-wait"),
        pytest.param("", id="blank"),
    ],
)
async def test_a_connection_that_is_not_established_is_ignored(state: str) -> None:
    _record(
        HOST_A,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.5/24"])],
            connections=[
                _connection(remote="93.184.216.34", remote_port=443, state=state),
            ],
        ),
        host_name="sim-a",
    )

    response = await topology.snapshot(_FakeSession([_row(HOST_A, "sim-a")]), now=NOW)

    assert [node.id for node in response.nodes] == [HOST_A]
    assert response.links == []


@pytest.mark.parametrize(
    "state",
    [
        pytest.param("ESTABLISHED", id="upper-case"),
        pytest.param("established", id="lower-case"),
        pytest.param("  Established  ", id="padded-mixed-case"),
    ],
)
async def test_an_established_state_is_matched_regardless_of_case_or_padding(state: str) -> None:
    _record(
        HOST_A,
        _inventory(
            interfaces=[_interface(addresses=["10.0.0.5/24"])],
            connections=[
                _connection(remote="93.184.216.34", remote_port=443, state=state),
            ],
        ),
        host_name="sim-a",
    )

    response = await topology.snapshot(_FakeSession([_row(HOST_A, "sim-a")]), now=NOW)

    assert _link_tuples(response) == [(HOST_A, EXTERNAL_HTTPS, [443], 1)]


async def test_malformed_addresses_are_ignored_rather_than_raised_on() -> None:
    _record(
        HOST_A,
        _inventory(
            interfaces=[_interface(addresses=["", "not-an-address", "10.0.0.5/24"])],
            connections=[
                _connection(
                    local="not-an-address", local_port=1, remote="93.184.216.34", remote_port=443
                ),
                _connection(
                    local="10.0.0.5", local_port=2, remote="not-an-address", remote_port=443
                ),
                # A record with no remote end is unspecified rather than absent.
                _connection(local="10.0.0.5", local_port=3, remote="::", remote_port=0),
                _connection(
                    local="10.0.0.5", local_port=4, remote="93.184.216.34", remote_port=443
                ),
            ],
        ),
        host_name="sim-a",
    )

    response = await topology.snapshot(_FakeSession([_row(HOST_A, "sim-a")]), now=NOW)

    assert _link_tuples(response) == [(HOST_A, EXTERNAL_HTTPS, [443], 1)]
    assert sorted(node.kind for node in response.nodes) == ["external", "host"]


def test_the_address_memo_answers_the_same_object_for_a_repeated_address() -> None:
    first = topology._parse_address("10.0.0.5/24")
    second = topology._parse_address("  10.0.0.5/24  ")

    assert first is not None
    assert first is second
    assert str(first) == "10.0.0.5"
    mapped = topology._parse_address("::ffff:10.0.0.6")
    assert mapped is not None
    assert mapped is topology._parse_address("::ffff:10.0.0.6")
    assert str(mapped) == "10.0.0.6"


def test_the_address_memo_is_bounded() -> None:
    # The text comes from agent payloads, so the memo is bounded at a published
    # constant rather than growing with every distinct value a report submits.
    assert topology._MAX_CACHED_ADDRESSES == 8_192
    assert topology._parse_address_text.cache_info().maxsize == 8192


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param("", id="empty"),
        pytest.param("   ", id="blank"),
        pytest.param("not-an-address", id="text"),
        pytest.param("300.0.0.1", id="out-of-range"),
        pytest.param("10.0.0.5:443", id="with-a-port"),
    ],
)
def test_the_address_memo_still_answers_none_for_a_malformed_address(raw: str) -> None:
    assert topology._parse_address(raw) is None
    assert topology._parse_address(raw) is None


async def test_a_host_connecting_to_its_own_other_address_is_not_an_edge() -> None:
    _record(
        HOST_A,
        _inventory(
            interfaces=[
                _interface(name="eth0", addresses=["10.0.0.5/24"]),
                _interface(name="eth1", addresses=["10.0.0.9/24"]),
            ],
            listeners=[_listener(80, address="10.0.0.9")],
            connections=[
                _connection(local="10.0.0.5", local_port=41234, remote="10.0.0.9", remote_port=80)
            ],
        ),
        host_name="sim-a",
    )

    response = await topology.snapshot(_FakeSession([_row(HOST_A, "sim-a")]), now=NOW)

    assert [node.id for node in response.nodes] == [HOST_A]
    assert _only_node(response).ports == [80]
    assert response.links == []


# ------------------------------------------------------------------ stats and reset


def test_stats_reports_the_cold_cache_shape() -> None:
    assert topology.stats() == {"hosts": 0, "nodes": 0, "links": 0, "stale": 0}


async def test_stats_summarises_a_warm_cache_and_a_failed_refresh() -> None:
    _record(
        HOST_A,
        _inventory(
            connections=[_connection(remote="93.184.216.34", remote_port=443)],
        ),
        host_name="sim-a",
    )
    assert topology.stats() == {"hosts": 1, "nodes": 0, "links": 0, "stale": 0}

    session = _FakeSession([_row(HOST_A, "sim-a")])
    await topology.refresh(session, now=NOW)
    assert topology.stats() == {"hosts": 1, "nodes": 2, "links": 1, "stale": 0}

    await topology.refresh(_FailingSession(), now=NOW + timedelta(seconds=30))
    assert topology.stats() == {"hosts": 1, "nodes": 2, "links": 1, "stale": 1}


async def test_reset_topology_clears_the_cache_the_snapshot_and_the_stale_flag() -> None:
    _record(HOST_A, _inventory(listeners=[_listener(80)]), host_name="sim-a")
    await topology.refresh(_FakeSession([_row(HOST_A, "sim-a")]), now=NOW)
    await topology.refresh(_FailingSession(), now=NOW + timedelta(seconds=30))
    assert topology.stats() == {"hosts": 1, "nodes": 1, "links": 0, "stale": 1}

    topology.reset_topology()

    assert topology.stats() == {"hosts": 0, "nodes": 0, "links": 0, "stale": 0}
    rebuilt = await topology.snapshot(_FakeSession(), now=NOW)
    assert (rebuilt.nodes, rebuilt.links, rebuilt.stale) == ([], [], False)
