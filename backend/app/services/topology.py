"""The auto-discovered network topology graph (plan 0.4.8 feature 8).

``GET /api/v1/topology`` answers with the graph this module last built: one node
per managed host and per external endpoint the fleet opens connections to, and
one edge per established connection between two nodes. Nothing about it is
configured and nothing is stored — a node's ports are the listening TCP sockets
its agent reported, and an edge exists for as long as the connection it was
derived
from does, so killing a connection removes the edge on the next 30-second refresh
(plan 0.4.4 keeps no topology table, plan 0.7.4 rebuilds the snapshot every 30
seconds).

How the graph is derived
------------------------
Ingest hands every accepted report's inventory to :func:`record_inventory`, which
keeps it in memory, and :func:`latest_inventory` is the public read of that cache
for a caller that needs an agent-reported fact carrying no column — the size of a
configured log source, for one. :func:`refresh` reads the ``hosts`` table and
builds the snapshot from the two together. Every address a host reports on one of
its interfaces becomes a key that resolves a connection's remote address back to
a host id; loopback and link-local addresses stay out of that map, and an address
two hosts both claim is dropped rather than guessed at, so a connection is never
drawn to the wrong host. A connection whose remote address matches no host
becomes an external leaf — a node carrying the address and port only, with no
host state (``status`` is null), because an endpoint outside the fleet has none
to report.

A connection is reported by both of its ends when both are managed hosts. Both
reports name the same pair of endpoints, so the pair identifies the connection
and it is counted once; the direction comes from which end holds the listening
port, so the client's report and the server's report produce the same edge. That
is what makes one held connection ``established_count`` 1 rather than 2, and
parallel connections to the same peer a single edge carrying several ports.

Refreshing, staleness and failure
---------------------------------
:func:`refresh` never raises. A failed read keeps the previous snapshot and marks
it stale, so the screen reports that the graph is old instead of drawing an empty
map (plan 0.7.4, plan 0.7.5); a snapshot the 30-second worker has not rebuilt for
three cadences is reported stale for the same reason. A host that stopped
reporting keeps its last known ports and is marked stale on its node rather than
disappearing from the graph. Everything else is deliberate: no persistence, no
InfluxDB read, no DNS lookup, no socket, no audit row — this is a derived,
read-only view of what the agents last said about themselves (plan 0.4.3, 0.4.4).

Process-local by design
-----------------------
The cache is module state, so a second backend process would build its own
snapshot from its own ingests and answer with a different graph. That is the
single-process assumption the realtime hub and the alert evaluator share
(plan 0.9.2): more than one backend replica is out of scope, and correcting for
it would need the shared state the plan deliberately does not have.
"""

from __future__ import annotations

import asyncio
import ipaddress
import logging
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Host, HostStatus
from app.schemas.agent import ConnectionInfo, InventoryBlock
from app.schemas.topology import TopologyLink, TopologyNode, TopologyResponse

__all__ = [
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
]

logger = logging.getLogger(__name__)

# How many hosts' inventories are held in memory. The plan sizes the fleet at 200
# hosts (plan 0.3.3); the cache keeps five times that so a long-running process
# cannot grow without bound if hosts are created and deleted repeatedly.
MAX_TRACKED_HOSTS = 1000

# The cadence the topology worker refreshes at (plan 0.7.4) and the number of
# missed cadences after which the snapshot is no longer served as current: a
# worker stuck for a minute and a half must not leave a graph that looks fresh.
REFRESH_INTERVAL_SECONDS = 30
STALE_AFTER_REFRESHES = 3

# A host is drawn stale once its last accepted report is this many report
# intervals old. Three intervals is also when the liveness sweep marks a host
# down at the default 30 s cadence (plan 0.4.6), so the graph and the fleet list
# agree about when a host stopped reporting.
STALE_AFTER_INTERVALS = 3

_DEFAULT_REPORT_INTERVAL_SECONDS = 30
_EXTERNAL_PREFIX = "external:"
_NO_PORTS: frozenset[int] = frozenset()
# The loopback addresses a service on the host binds when it wants to be reachable
# locally. Other addresses in 127.0.0.0/8 are a sandbox's own: Docker's embedded
# resolver holds a TCP listener on 127.0.0.11 at an ephemeral port inside every
# container on a user-defined network, and drawing that on the host's node would
# put a port on the graph that no operator configured.
_CANONICAL_LOOPBACK = frozenset({"127.0.0.1", "::1"})

# The five columns a node is drawn from. Named columns rather than ``select(Host)``
# because ``Host.labels`` is loaded with ``selectin``: selecting the entity would
# issue a second query on every refresh for a collection the graph never reads.
_HOST_SELECT = select(
    Host.id,
    Host.name,
    Host.status,
    Host.last_report_at,
    Host.report_interval_seconds,
)


@dataclass(frozen=True, slots=True)
class _HostMeta:
    """What the graph needs to know about one host besides its inventory."""

    name: str
    status: str
    last_report_at: datetime | None
    report_interval_seconds: int = _DEFAULT_REPORT_INTERVAL_SECONDS


@dataclass(slots=True)
class _Edge:
    """One edge being assembled: its remote ports and the connections it is."""

    ports: set[int]
    connections: int


# The cache. ``_inventories`` is bounded and ordered so the oldest host's
# inventory is the one evicted; ``_meta`` mirrors its keys with the host facts
# ingest already has in hand, so building a snapshot costs no query per host.
_inventories: OrderedDict[str, InventoryBlock] = OrderedDict()
_meta: dict[str, _HostMeta] = {}
_snapshot: TopologyResponse | None = None
_generated_at: datetime | None = None
_stale: bool = False

# One lock per running event loop. A module-level asyncio.Lock binds itself to the
# first loop that awaited it and then refuses a second one, which would make the
# cache unusable from a test suite that gives each test its own loop.
_lock: asyncio.Lock | None = None
_lock_loop: asyncio.AbstractEventLoop | None = None


def record_inventory(
    host_id: str,
    inventory: InventoryBlock,
    *,
    host_name: str,
    host_status: str,
    last_report_at: datetime | None,
    report_interval_seconds: int = _DEFAULT_REPORT_INTERVAL_SECONDS,
) -> None:
    """Remember the latest inventory a host reported.

    Called by ingest for every accepted report, a duplicate included — a retried
    report's samples still land, so its inventory is still the host's latest.
    Keeping it here is what lets the graph be built without a query per host on
    the read path.

    Synchronous and non-blocking, and it never raises: a malformed inventory is
    skipped at debug level, because a topology that cannot be built must never
    fail the ingest that reported it.
    """
    try:
        if not isinstance(host_id, str) or not host_id:
            logger.debug("topology inventory skipped: a host id is required")
            return
        if not _is_inventory(inventory):
            logger.debug("topology inventory skipped for host %s: not an inventory block", host_id)
            return
        _inventories[host_id] = inventory
        _inventories.move_to_end(host_id)
        _meta[host_id] = _HostMeta(
            name=str(host_name) or host_id,
            status=_status_text(host_status),
            last_report_at=None if last_report_at is None else _as_utc(last_report_at),
            report_interval_seconds=_interval(report_interval_seconds),
        )
        while len(_inventories) > MAX_TRACKED_HOSTS:
            evicted, _ = _inventories.popitem(last=False)
            _meta.pop(evicted, None)
    except Exception as error:  # ingest must survive any cache failure
        logger.debug("topology inventory skipped (%s)", type(error).__name__)


def latest_inventory(host_id: str) -> InventoryBlock | None:
    """Return the latest inventory :func:`record_inventory` stored for a host.

    This is the read a caller that needs an agent-reported fact carrying no column
    — the size of a configured log source, for one — uses instead of reaching into
    the cache. It returns ``None`` for a host that has not reported since the
    process started, and for an empty or non-string id, exactly as
    :func:`record_inventory` refuses those: it never raises, and it does not
    change the cache's recency ordering, so reading one host cannot make another
    the next eviction candidate.

    Process-local, like the rest of the cache: what it holds is the last accepted
    report ingest handed to :func:`record_inventory` in this process, and
    :func:`forget_host` and :func:`reset_topology` clear it.
    """
    if not isinstance(host_id, str) or not host_id:
        return None
    return _inventories.get(host_id)


def forget_host(host_id: str) -> None:
    """Drop a host from the cache and from the snapshot being served.

    Called by the host-delete path. Without it the host would stay in the graph
    for as long as its inventory is remembered, because the cache is the
    registry the graph is built from. External leaves that only that host's
    connections referenced go with it.
    """
    global _snapshot
    _inventories.pop(host_id, None)
    _meta.pop(host_id, None)
    current = _snapshot
    if current is None:
        return
    nodes = [node for node in current.nodes if node.id != host_id]
    links = [link for link in current.links if link.source != host_id and link.target != host_id]
    referenced = {link.source for link in links} | {link.target for link in links}
    nodes = [node for node in nodes if node.kind != "external" or node.id in referenced]
    if len(nodes) == len(current.nodes) and len(links) == len(current.links):
        return
    _snapshot = current.model_copy(update={"nodes": nodes, "links": links})


async def refresh(session: AsyncSession, *, now: datetime | None = None) -> None:
    """Rebuild the snapshot from the cached inventories and the ``hosts`` rows.

    The rows are read every time so a host that stopped reporting still appears
    and its status — which the liveness sweep writes — is current, and so a host
    created before its agent has reported is drawn as an empty node rather than
    being absent.

    Rebuilding is serialised by a lock: two refreshes running at once would
    otherwise let the older one overwrite the newer one's snapshot. A failure
    keeps the previous snapshot, marks it stale and returns: :func:`snapshot`
    then serves the old graph flagged stale, which is the truthful answer while
    the database is unreachable (plan 0.7.4, plan 0.7.5).
    """
    global _snapshot, _generated_at, _stale
    moment = _now(now)
    try:
        async with _refresh_lock():
            rows = await _read_host_rows(session)
            built = _build_snapshot(rows, now=moment)
            _snapshot = built
            _generated_at = built.generated_at
            _stale = False
    except Exception as error:  # a failed refresh degrades to the previous snapshot
        # Only the exception class is logged: a driver message can carry the
        # connection string, and the database password with it.
        _stale = True
        logger.warning(
            "topology refresh failed (%s); serving the previous snapshot",
            type(error).__name__,
        )


async def snapshot(
    session: AsyncSession, *, include_external: bool = True, now: datetime | None = None
) -> TopologyResponse:
    """Return the graph ``GET /api/v1/topology`` serves.

    The first call after the process starts builds the snapshot on demand, so a
    fleet that has reported is never answered with an empty graph just because
    the refresh worker has not run yet. An empty database is a different case and
    gets the empty graph with ``stale`` false: an empty fleet is an answer, not a
    failure.

    ``stale`` is true when the last rebuild failed, and also when the snapshot is
    older than three refresh cadences — a worker that stopped must not leave a
    graph that presents itself as current. ``include_external`` false drops the
    external leaves and every edge that touches one, which is what
    ``GET /api/v1/topology?include_external=false`` asks for. PostgreSQL is the
    only source behind this graph, and :func:`refresh` already degrades to the
    previous snapshot, so this never raises ``storage_unavailable``.
    """
    moment = _now(now)
    current = _snapshot
    if current is None:
        await refresh(session, now=moment)
        current = _snapshot
    if current is None:
        # Nothing was ever built and the rebuild could not read the hosts: the
        # empty graph is returned in the empty-fleet shape but carries the failed
        # refresh's staleness, so it is never mistaken for a fleet with no hosts.
        return TopologyResponse(nodes=[], links=[], generated_at=moment, stale=_stale)

    generated_at = _generated_at or current.generated_at
    stale = _stale or (moment - generated_at) > timedelta(
        seconds=STALE_AFTER_REFRESHES * REFRESH_INTERVAL_SECONDS
    )
    if include_external:
        return current.model_copy(update={"stale": stale})

    nodes = [node for node in current.nodes if node.kind != "external"]
    kept = {node.id for node in nodes}
    links = [link for link in current.links if link.source in kept and link.target in kept]
    return current.model_copy(update={"nodes": nodes, "links": links, "stale": stale})


def reset_topology() -> None:
    """Clear the cache, for tests that need a cold cache or a clean graph.

    Not a production operation: the refresh worker rebuilds the snapshot from the
    inventories ingest records, so clearing it loses nothing durable.
    """
    global _snapshot, _generated_at, _stale
    _inventories.clear()
    _meta.clear()
    _snapshot = None
    _generated_at = None
    _stale = False


def stats() -> dict[str, int]:
    """Summarise the cache for a health surface: hosts held, nodes, links, stale.

    Cheap enough to call per request: it reads the lengths of the cached objects
    and does no work of its own.
    """
    current = _snapshot
    return {
        "hosts": len(_meta),
        "nodes": 0 if current is None else len(current.nodes),
        "links": 0 if current is None else len(current.links),
        "stale": int(_stale),
    }


async def _read_host_rows(session: AsyncSession) -> list[Any]:
    """Read the host rows the graph's nodes are drawn from."""
    result = await session.execute(_HOST_SELECT)
    return list(result.all())


def _build_snapshot(rows: Sequence[Any], *, now: datetime) -> TopologyResponse:
    """Derive the whole graph from the cached inventories and the host rows."""
    hosts = _merge_hosts(rows)
    inventories = {host_id: _inventories[host_id] for host_id in hosts if host_id in _inventories}
    ports_by_host = {host_id: _tcp_ports(inventory) for host_id, inventory in inventories.items()}
    port_sets = {host_id: frozenset(ports) for host_id, ports in ports_by_host.items()}
    owners = _address_owners(hosts, inventories)
    edges, external_labels = _collect_edges(hosts, inventories, port_sets, owners)

    nodes: list[TopologyNode] = [
        TopologyNode(
            id=host_id,
            kind="host",
            label=hosts[host_id].name,
            status=hosts[host_id].status,
            ports=ports_by_host.get(host_id, []),
            stale=_host_is_stale(hosts[host_id], now),
        )
        for host_id in sorted(hosts, key=lambda host_id: (hosts[host_id].name, host_id))
    ]
    nodes.extend(
        TopologyNode(
            id=node_id,
            kind="external",
            label=external_labels[node_id],
            status=None,
            ports=[],
            stale=False,
        )
        for node_id in sorted(external_labels)
    )
    links = [
        TopologyLink(
            source=source,
            target=target,
            ports=sorted(edge.ports),
            established_count=edge.connections,
        )
        for (source, target), edge in sorted(edges.items())
    ]
    return TopologyResponse(nodes=nodes, links=links, generated_at=now, stale=False)


def _merge_hosts(rows: Sequence[Any]) -> dict[str, _HostMeta]:
    """Join the database's host rows with the hosts this process has seen.

    A row wins over the cached metadata: the liveness sweep writes ``down`` and
    ingest writes the receipt time into ``hosts``, so the row is the fresher
    value. A host only in memory is still drawn — ingest records an inventory
    before the next refresh re-reads the table — and a deleted host leaves
    through :func:`forget_host`, which the delete path calls.
    """
    hosts: dict[str, _HostMeta] = {}
    for row in rows:
        parsed = _host_meta_from_row(row)
        if parsed is None:
            continue
        host_id, meta = parsed
        hosts[host_id] = meta
    # A copy, so a concurrent record_inventory cannot change the mapping while
    # the graph is being built.
    for host_id, meta in list(_meta.items()):
        hosts.setdefault(host_id, meta)
    return hosts


def _host_meta_from_row(row: Any) -> tuple[str, _HostMeta] | None:
    """Read one selected ``hosts`` row into ``(host_id, metadata)``.

    The five columns are read positionally, which is how both a SQLAlchemy
    ``Row`` and a plain tuple row answer; a row that offers the columns only by
    name still reads. A row without a host id is skipped rather than failing the
    whole refresh.
    """
    host_id = _field(row, 0, "id")
    if not isinstance(host_id, str) or not host_id:
        return None
    return host_id, _HostMeta(
        name=str(_field(row, 1, "name") or host_id),
        status=_status_text(_field(row, 2, "status") or HostStatus.pending.value),
        last_report_at=_aware_or_none(_field(row, 3, "last_report_at")),
        report_interval_seconds=_interval(_field(row, 4, "report_interval_seconds")),
    )


def _field(row: Any, index: int, name: str) -> Any:
    """Return one selected column of a row, by position and then by name."""
    try:
        return row[index]
    except (TypeError, KeyError, IndexError):
        return getattr(row, name, None)


def _tcp_ports(inventory: InventoryBlock) -> list[int]:
    """The TCP ports the host listens on, sorted.

    A node's ports are the application ports a client can connect to, so two
    classes of listener are left out. UDP listeners, because Docker's embedded
    resolver answers on 127.0.0.11:53/udp inside every container. And listeners
    bound to a loopback address other than 127.0.0.1 or ::1, because the same
    resolver holds a TCP socket on 127.0.0.11 at an ephemeral port: that is the
    host's sandbox, not a service the host exposes. A service bound to loopback
    keeps its port, which is how redis on 127.0.0.1:6379 appears.
    """
    ports: set[int] = set()
    for port in inventory.listening_ports:
        if port.protocol != "tcp":
            continue
        address = _parse_address(port.address)
        if address is not None and address.is_loopback and str(address) not in _CANONICAL_LOOPBACK:
            continue
        ports.add(port.port)
    return sorted(ports)


def _address_owners(
    hosts: Mapping[str, _HostMeta], inventories: Mapping[str, InventoryBlock]
) -> dict[str, str]:
    """Map each address to the one host that reports it on an interface.

    Loopback and link-local addresses are left out because they name a socket on
    whichever host uses it rather than a host: 127.0.0.1 and fe80::1 exist on
    every machine. An address that two hosts both claim — two hosts running
    Docker both report 172.17.0.1 — is dropped instead of being resolved to
    whichever host was read first, so a connection to it becomes an external
    endpoint rather than an edge drawn to the wrong host.
    """
    owners: dict[str, str | None] = {}
    for host_id in sorted(hosts):
        inventory = inventories.get(host_id)
        if inventory is None:
            continue
        for interface in inventory.interfaces:
            for raw in interface.addresses:
                address = _parse_address(raw)
                if address is None or address.is_loopback or address.is_link_local:
                    continue
                key = str(address)
                owner = owners.get(key, host_id)
                owners[key] = host_id if owner == host_id else None
    return {key: owner for key, owner in owners.items() if owner is not None}


def _collect_edges(
    hosts: Mapping[str, _HostMeta],
    inventories: Mapping[str, InventoryBlock],
    port_sets: Mapping[str, frozenset[int]],
    owners: Mapping[str, str],
) -> tuple[dict[tuple[str, str], _Edge], dict[str, str]]:
    """Turn the fleet's established connections into edges and external leaves.

    Returns the edges keyed on ``(source, target)`` and the label of every
    external endpoint that earned a leaf.
    """
    edges: dict[tuple[str, str], _Edge] = {}
    external_labels: dict[str, str] = {}
    seen: set[tuple[tuple[str, int], tuple[str, int]]] = set()
    for host_id in sorted(hosts):
        inventory = inventories.get(host_id)
        if inventory is None:
            continue
        for connection in inventory.connections:
            if not _is_established(connection):
                continue
            local = _parse_address(connection.local_address)
            remote = _parse_address(connection.remote_address)
            if local is None or remote is None:
                continue
            # A host talking to its own loopback — redis on 127.0.0.1:6379 — is
            # not an edge: the graph links nodes, and a node is not linked to
            # itself. A record with no remote end (0.0.0.0:0) is not one either.
            if remote.is_loopback or remote.is_unspecified:
                continue
            peer = owners.get(str(remote))
            if peer == host_id:
                continue
            key = _connection_key(
                (str(local), connection.local_port), (str(remote), connection.remote_port)
            )
            if key in seen:
                continue
            seen.add(key)
            if peer is None:
                label = f"{remote}:{connection.remote_port}"
                target = f"{_EXTERNAL_PREFIX}{label}"
                external_labels[target] = label
                source, target_port = host_id, connection.remote_port
            else:
                source, target, target_port = _host_edge(host_id, peer, connection, port_sets)
            edge = edges.get((source, target))
            if edge is None:
                edges[(source, target)] = _Edge(ports={target_port}, connections=1)
            else:
                edge.ports.add(target_port)
                edge.connections += 1
    return edges, external_labels


def _host_edge(
    host_id: str,
    peer: str,
    connection: ConnectionInfo,
    port_sets: Mapping[str, frozenset[int]],
) -> tuple[str, str, int]:
    """Decide which way a connection between two managed hosts points.

    The end that listens on its port is the server, so the edge runs from the
    client to it and terminates on the listening port. Both ends report the same
    connection, and this makes both reports agree: the client's record has it
    listening on neither end it can see, the server's record has it listening on
    its own, and both name the same source, target and port. When neither end is
    listening — two hosts talking over ephemeral ports — the reporting host is
    taken as the source.
    """
    local_listens = connection.local_port in port_sets.get(host_id, _NO_PORTS)
    peer_listens = connection.remote_port in port_sets.get(peer, _NO_PORTS)
    if peer_listens and not local_listens:
        return host_id, peer, connection.remote_port
    if local_listens and not peer_listens:
        return peer, host_id, connection.local_port
    return host_id, peer, connection.remote_port


def _connection_key(
    first: tuple[str, int], second: tuple[str, int]
) -> tuple[tuple[str, int], tuple[str, int]]:
    """The unordered endpoint pair that identifies one connection.

    Both ends of a connection between two managed hosts report it, describing the
    same two endpoints in opposite order; keying on the unordered pair counts the
    connection once, so a single held connection is an ``established_count`` of 1
    rather than 2.
    """
    return (first, second) if first <= second else (second, first)


def _is_established(connection: ConnectionInfo) -> bool:
    """Whether a connection record is an open, established connection.

    The agent reports the kernel's spelling, which is upper case on Linux; the
    comparison folds case so a host that reports ``established`` counts too.
    """
    return connection.state.strip().upper() == "ESTABLISHED"


def _is_inventory(value: object) -> bool:
    """Whether ``value`` is an inventory block the graph can be built from.

    A predicate rather than an inline ``isinstance``: the parameter is typed, so
    the type checker reads an inline check as always true and calls the guard
    branch unreachable, while at run time the guard is what keeps a malformed
    inventory out of the cache instead of breaking the next refresh.
    """
    return isinstance(value, InventoryBlock)


def _host_is_stale(meta: _HostMeta, now: datetime) -> bool:
    """Whether a host has stopped reporting (plan 0.4.8 negative case).

    A host the liveness sweep has marked ``down`` or ``degraded`` is stale by
    definition, and so is one whose last accepted report is older than three
    report intervals even before the sweep has written the new status. Its last
    known ports stay on the node, marked, rather than vanishing from the graph.
    """
    if meta.status in {HostStatus.down.value, HostStatus.degraded.value}:
        return True
    if meta.last_report_at is None:
        # A host that has never reported has no last known data to mistrust: its
        # node simply carries no ports yet.
        return False
    threshold = timedelta(seconds=STALE_AFTER_INTERVALS * meta.report_interval_seconds)
    return now - meta.last_report_at > threshold


def _parse_address(raw: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    """Normalise an address the agent reported, or ``None`` if it is not one.

    Interfaces report their addresses with a prefix length ("10.0.0.5/24") and a
    link-local IPv6 address may carry a zone id ("fe80::1%eth0"); neither belongs
    in a key that is compared for equality. An IPv4-mapped IPv6 address is
    returned as its IPv4 form, which is the same peer.
    """
    text = raw.strip()
    if not text:
        return None
    text = text.split("/", 1)[0].split("%", 1)[0]
    try:
        address = ipaddress.ip_address(text)
    except ValueError:
        return None
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        return address.ipv4_mapped
    return address


def _as_utc(moment: datetime) -> datetime:
    """Return ``moment`` as an aware UTC datetime, reading a naive one as UTC."""
    if moment.tzinfo is None or moment.utcoffset() is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def _now(now: datetime | None) -> datetime:
    """Return the moment a snapshot is built for, defaulting to the wall clock."""
    return datetime.now(UTC) if now is None else _as_utc(now)


def _aware_or_none(value: object) -> datetime | None:
    """Return a stored timestamp as aware UTC, or ``None`` if there is none."""
    return _as_utc(value) if isinstance(value, datetime) else None


def _interval(value: object) -> int:
    """Return a usable report interval, defaulting to the plan's 30 seconds."""
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return value
    return _DEFAULT_REPORT_INTERVAL_SECONDS


def _status_text(status: object) -> str:
    """Return a host status as its wire spelling, for a ``HostStatus`` or a string."""
    return str(getattr(status, "value", status))


def _refresh_lock() -> asyncio.Lock:
    """Return the refresh lock for the running event loop, building it once."""
    global _lock, _lock_loop
    loop = asyncio.get_running_loop()
    if _lock is None or _lock_loop is not loop:
        _lock = asyncio.Lock()
        _lock_loop = loop
    return _lock
