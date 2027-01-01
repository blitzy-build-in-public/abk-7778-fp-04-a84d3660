"""The auto-discovered network topology graph (plan 0.4.8 feature 8).

``GET /api/v1/topology`` answers with the graph this module last built: one node
per managed host and per external endpoint the fleet opens connections to, and
one edge per established connection between two nodes. Nothing about it is
configured and nothing is stored — a node's ports are the listening TCP sockets
its agent reported, and an edge exists for as long as the connection it was
derived from does, so killing a connection removes the edge on the next 30-second
refresh (plan 0.4.4 keeps no topology table, plan 0.7.4 rebuilds the snapshot
every 30 seconds).

How the graph is derived
------------------------
Ingest hands every accepted report's inventory to :func:`record_inventory`, which
trims it to the four facts anything reads back out of it and keeps that projection
in memory: the interface addresses that can resolve a connection to a host, the
exposed TCP ports, the established connections and each log source's id and size.
The rest of the reported block — the process table, the unit list, the container
inventory, the hostname, kernel and load fields — is dropped at ingest, because
nothing here reads it and holding it for a thousand hosts would retain millions of
objects. The projection is built once per report, so normalising an address and
filtering a listener are paid where the report arrives rather than on every
refresh. :func:`latest_inventory` is the public read of that cache for a caller
that needs an agent-reported fact carrying no column — the size of a configured
log source, for one. :func:`refresh` reads the ``hosts`` table and builds the
snapshot from the two together. Every address a host reports on one of its
interfaces becomes a key that resolves a connection's remote address back to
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
:func:`refresh` never raises. It builds the graph in a worker thread rather than on
the event loop, so the 30-second rebuild cannot stall the HTTP requests and
WebSocket frames that loop is serving (plan 0.14.1). A failed read keeps the
previous snapshot and marks it stale, so the screen reports that the graph is old
instead of drawing an empty map (plan 0.7.4, plan 0.7.5); a snapshot the 30-second
worker has not rebuilt for three cadences is reported stale for the same reason. A
host deleted while a rebuild is in flight is not drawn back onto the map:
:func:`forget_host` prunes the snapshot being served, and a rebuild that started
before the delete drops the graph it built from its pre-delete copies rather than
installing it — that drop is not a failure, so the snapshot keeps its age and is
not marked stale, and the next cadence rebuilds from the post-delete state. A
host that stopped reporting keeps its last known ports and is marked stale on its
node rather than disappearing from the graph. Everything else is deliberate: no
persistence, no InfluxDB read, no DNS lookup, no socket, no audit row — this is a
derived, read-only view of what the agents last said about themselves
(plan 0.4.3, 0.4.4).

A restart empties this process's inventory cache — it is memory-only (plan 0.4.4 keeps
no topology table) — while the ``hosts`` rows still report the fleet as ``up``. Until
each reporting host's next report lands, the graph holds its node with no ports, so
the snapshot is marked stale while it is missing the inventory of any host that is
``up`` or ``degraded`` and has reported, and that host's node is marked stale too: an
empty port list in that window means "not yet received", not "no open ports". A host
that is ``pending`` has never reported and one that is ``down``, ``auth_failed`` or
``disabled`` is not reporting, so neither has an inventory this process is waiting
for.

Process-local by design
-----------------------
The cache is module state — one bounded projection per host, memory-only — so a
second backend process would build its own snapshot from its own ingests and
answer with a different graph. That is the single-process assumption the realtime
hub and the alert evaluator share (plan 0.9.2): more than one backend replica is
out of scope, and correcting for it would need the shared state the plan
deliberately does not have.
"""

from __future__ import annotations

import asyncio
import ipaddress
import logging
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.concurrency import run_in_threadpool

from app.db.models import Host, HostStatus
from app.schemas.agent import ConnectionInfo, InventoryBlock, ListeningPort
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

# How many hosts' trimmed inventories are held in memory, and the bound on the
# cache's footprint: one ``_HostInventory`` per host, so it grows with the host
# count times the agent's per-host reporting caps (2,048 connections, 1,024
# listening ports) and not with the whole reported block. The plan sizes the fleet
# at 200 hosts (plan 0.3.3); the cache keeps five times that so a long-running
# process cannot grow without bound if hosts are created and deleted repeatedly.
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

# The host statuses that mean an agent is reporting to us, so this process should be
# holding the host's inventory: ``degraded`` is a host the liveness sweep still hears
# from (plan 0.4.6). A ``pending`` host has never reported and a ``down``,
# ``auth_failed`` or ``disabled`` one is not reporting, so neither's inventory is
# awaited.
_REPORTING_STATUSES = frozenset({HostStatus.up.value, HostStatus.degraded.value})

_DEFAULT_REPORT_INTERVAL_SECONDS = 30
_EXTERNAL_PREFIX = "external:"
_NO_PORTS: frozenset[int] = frozenset()
# The loopback addresses a service on the host binds when it wants to be reachable
# locally. Other addresses in 127.0.0.0/8 are a sandbox's own: Docker's embedded
# resolver holds a TCP listener on 127.0.0.11 at an ephemeral port inside every
# container on a user-defined network, and drawing that on the host's node would
# put a port on the graph that no operator configured.
_CANONICAL_LOOPBACK = frozenset({"127.0.0.1", "::1"})

# How many parsed addresses the memo keeps. Every host re-reports the same
# addresses in every 30-second report and every connection names a peer, so the
# hit rate is high and the memo turns a per-report ``ipaddress`` parse into a
# dictionary lookup. It is bounded because the text comes from agent payloads: an
# unbounded cache would grow with whatever distinct values a malformed or hostile
# report submitted, and eight thousand entries is far more addresses than a
# 200-host fleet holds.
_MAX_CACHED_ADDRESSES = 8_192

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


@dataclass(frozen=True, slots=True)
class _EstablishedConnection:
    """One established connection, both of its ends already normalised to text.

    The address strings are the host's shared ones (see
    :func:`_project_inventory`), so the thousands of connections one host opens to
    the same few peers hold one string object per address rather than one each.
    """

    local_address: str
    local_port: int
    remote_address: str
    remote_port: int


@dataclass(frozen=True, slots=True)
class _LogSourceSize:
    """The two facts a reported log source is kept for: its id and its size."""

    id: str
    size_bytes: int


@dataclass(frozen=True, slots=True)
class _HostInventory:
    """One host's inventory trimmed to the facts anything reads back out of it.

    The graph reads three of the four: the interface addresses that resolve a
    connection's remote end back to a host, the TCP ports the host exposes, and
    the established connections that can become edges. The fourth, the log-source
    sizes, is read by ``GET /api/v1/hosts/{id}/log-sources`` through
    :func:`latest_inventory`, because a source's size is a file fact with no
    column (plan 0.7.2). Everything else the agent reports — the process table,
    the unit list, the container inventory, the hostname, kernel, load and runtime
    fields — is dropped at ingest.
    """

    addresses: tuple[str, ...]
    ports: tuple[int, ...]
    connections: tuple[_EstablishedConnection, ...]
    log_sources: tuple[_LogSourceSize, ...]


# The cache. ``_inventories`` holds each host's trimmed projection — not the whole
# inventory block the agent reported — and is bounded and ordered so the oldest
# host's entry is the one evicted; ``_meta`` mirrors its keys with the host facts
# ingest already has in hand, so building a snapshot costs no query per host.
_inventories: OrderedDict[str, _HostInventory] = OrderedDict()
_meta: dict[str, _HostMeta] = {}
_snapshot: TopologyResponse | None = None
_generated_at: datetime | None = None
_stale: bool = False
# Whether the snapshot being served is missing the inventory of a host that is
# reporting, so the empty port list on that node means "not yet received" rather than
# "no open ports". Distinct from ``_stale``, which is the failed-rebuild flag: a
# snapshot that is merely not yet populated was built by a successful refresh (a
# restart empties the memory-only cache, plan 0.4.4), so ``stats()["stale"]`` stays 0
# and the ``topology`` job records no failure for the warming window. Set only when a
# rebuilt snapshot is installed and zeroed by :func:`reset_topology`.
_incomplete: bool = False
# How many times :func:`forget_host` has dropped something, so a :func:`refresh`
# whose build was under way can tell that a host was deleted while it waited for
# the worker thread. Counted rather than flagged because the build is awaited: any
# delete between the copies being taken and the built graph being installed makes
# that build out of date — it was drawn from the pre-delete rows and copies — and
# installing it would put the deleted host back on the map. Zeroed by
# :func:`reset_topology`.
_forgotten_hosts: int = 0

# How many times one refresh may build the graph when a host delete keeps racing
# it. Two attempts are enough to close the window: the delete path commits before
# it calls :func:`forget_host` (``routes_hosts.delete_host``), so the rows a second
# attempt reads no longer carry the deleted host. A delete that races the second
# attempt as well drops the build rather than looping.
_FORGET_ATTEMPTS = 2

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
    """Remember the latest inventory a host reported, trimmed to what is read.

    Called by ingest for every accepted report, a duplicate included — a retried
    report's samples still land, so its inventory is still the host's latest.
    What is kept is the projection :func:`_project_inventory` builds from it, not
    the block itself: a thousand hosts' worth of process tables, unit lists and
    container inventories would be millions of objects nothing reads, while the
    four facts the graph and the log-source list use are what let it be built
    without a query per host on the read path. Projecting here also means an
    address is parsed once per report instead of once per refresh.

    Synchronous and non-blocking, and it never raises: a malformed inventory is
    skipped at debug level, because a topology that cannot be built must never
    fail the ingest that reported it. Both the host metadata and the projection
    are built before either is written into the cache, so a failure in either
    leaves the previous entry untouched.
    """
    try:
        if not isinstance(host_id, str) or not host_id:
            logger.debug("topology inventory skipped: a host id is required")
            return
        if not _is_inventory(inventory):
            logger.debug("topology inventory skipped for host %s: not an inventory block", host_id)
            return
        meta = _HostMeta(
            name=str(host_name) or host_id,
            status=_status_text(host_status),
            last_report_at=None if last_report_at is None else _as_utc(last_report_at),
            report_interval_seconds=_interval(report_interval_seconds),
        )
        projection = _project_inventory(inventory)
        _inventories[host_id] = projection
        _inventories.move_to_end(host_id)
        _meta[host_id] = meta
        while len(_inventories) > MAX_TRACKED_HOSTS:
            evicted, _ = _inventories.popitem(last=False)
            _meta.pop(evicted, None)
    except Exception as error:  # ingest must survive any cache failure
        logger.debug("topology inventory skipped (%s)", type(error).__name__)


def latest_inventory(host_id: str) -> _HostInventory | None:
    """Return the trimmed inventory :func:`record_inventory` stored for a host.

    This is the read a caller that needs an agent-reported fact carrying no column
    — the size of a configured log source, for one — uses instead of reaching into
    the cache. What it answers is the projection: the interface addresses that can
    resolve a connection to a host, the exposed TCP ports, the established
    connections and each log source's id and size. The rest of the reported block
    is not retained, so a caller cannot read it back from here.

    It returns ``None`` for a host that has not reported since the process
    started, and for an empty or non-string id, exactly as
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

    A call that dropped something — a cached entry, or the host's node in the
    snapshot being served — bumps ``_forgotten_hosts``, which is how a
    :func:`refresh` whose build was already under way learns that the graph it is
    about to install was drawn from pre-delete copies and has to be dropped rather
    than installed. A call that found nothing to drop counts nothing, so the
    counter moves only when the served graph or the cache actually lost the host.
    """
    global _forgotten_hosts, _snapshot
    dropped = _inventories.pop(host_id, None) is not None
    if _meta.pop(host_id, None) is not None:
        dropped = True
    current = _snapshot
    if current is not None:
        nodes = [node for node in current.nodes if node.id != host_id]
        links = [
            link for link in current.links if link.source != host_id and link.target != host_id
        ]
        referenced = {link.source for link in links} | {link.target for link in links}
        nodes = [node for node in nodes if node.kind != "external" or node.id in referenced]
        if len(nodes) != len(current.nodes) or len(links) != len(current.links):
            _snapshot = current.model_copy(update={"nodes": nodes, "links": links})
            dropped = True
    if dropped:
        _forgotten_hosts += 1


async def refresh(session: AsyncSession, *, now: datetime | None = None) -> None:
    """Rebuild the snapshot from the cached inventories and the ``hosts`` rows.

    The rows are read every time so a host that stopped reporting still appears
    and its status — which the liveness sweep writes — is current, and so a host
    created before its agent has reported is drawn as an empty node rather than
    being absent.

    The graph itself is built in a worker thread, through
    :func:`run_in_threadpool`, rather than on the event loop: deriving it walks
    every connection every host reported — 2,048 of them per host at the agent's
    cap — and a synchronous build of that size every 30 seconds would stall every
    HTTP request and every WebSocket frame the same loop is serving for as long as
    it ran (plan 0.14.1: no blocking call on the loop). The host metadata and the
    inventories it is built from are collected on the loop with no ``await``
    between them, so a concurrent :func:`record_inventory` cannot add or evict an
    entry under the thread, and :func:`_build_snapshot` reads no module state of
    its own.

    Rebuilding is serialised by a lock: two refreshes running at once would
    otherwise let the older one overwrite the newer one's snapshot. A failure
    keeps the previous snapshot, marks it stale and returns: :func:`snapshot`
    then serves the old graph flagged stale, which is the truthful answer while
    the database is unreachable (plan 0.7.4, plan 0.7.5).

    A rebuild that succeeds can still be incomplete. The inventory cache is memory-only
    (plan 0.4.4 keeps no topology table), so right after a restart the ``hosts`` rows
    report a fleet ``up`` before its agents have reported to this process. Each attempt
    checks whether any reporting host — one that is up or degraded, so its inventory
    belongs in this cache — has no cached inventory, and installing the snapshot that
    attempt built records that fact beside it: :func:`snapshot` then marks the response
    and that host's node stale. The rebuild itself succeeded, so ``_stale`` is not set
    and :func:`stats` does not report a failed refresh.

    A host deleted while the graph was being built is not drawn back onto the map.
    The delete path calls :func:`forget_host`, which prunes the snapshot being
    served and bumps the counter read before every attempt; a build that overlapped
    such a delete is dropped rather than installed, because installing a graph drawn
    from the pre-delete rows and copies would undo that prune and put a host whose
    row is gone back on the graph (plan 0.7.3). Because the delete commits before
    :func:`forget_host` runs, the attempt that follows reads the post-delete rows
    and installs a graph the deleted host is not in, so the tick still ends with a
    current snapshot. A delete that races every attempt — at most
    ``_FORGET_ATTEMPTS`` of them — drops the build: the snapshot ``forget_host``
    pruned stays in place with its age and stale flag untouched and the next
    cadence rebuilds, and a cache that was cold is built by the next
    :func:`snapshot` call instead. Neither drop is a failure: ``_stale`` is not set
    and nothing is logged, so the worker reading :func:`stats` sees a successful
    tick.
    """
    global _snapshot, _generated_at, _stale, _incomplete
    moment = _now(now)
    try:
        async with _refresh_lock():
            built: TopologyResponse | None = None
            incomplete = False
            for _ in range(_FORGET_ATTEMPTS):
                # Read before the rows are awaited: a delete that lands during the
                # read leaves its host in the rows it returns, while forget_host has
                # already pruned the snapshot, so the window this counter covers
                # starts here rather than at the copies below.
                forgotten_before = _forgotten_hosts
                rows = await _read_host_rows(session)
                # Both mappings are copies taken on the loop with nothing awaited
                # between them, which is what makes them safe to hand to a thread.
                hosts = _merge_hosts(rows)
                inventories = {
                    host_id: _inventories[host_id] for host_id in hosts if host_id in _inventories
                }
                # A host that is reporting but has no cached inventory is awaiting its
                # first report in this process — the window right after a restart,
                # since the cache is memory-only (plan 0.4.4). Its empty port list
                # means "not yet received", so the snapshot carrying it is served stale.
                incomplete = any(
                    host_id not in inventories and _inventory_expected(meta)
                    for host_id, meta in hosts.items()
                )
                built = await run_in_threadpool(_build_snapshot, hosts, inventories, now=moment)
                if _forgotten_hosts == forgotten_before:
                    break
                # A host was deleted while the worker thread was building, and
                # forget_host has already answered with the pruned snapshot that is
                # being served. Installing ``built`` would draw that host again from
                # the pre-delete rows and copies, so drop it and build once more from
                # the post-delete state. This is not a failure, so nothing is logged
                # and _stale stays as the last install left it.
                built = None
            if built is None:
                # A delete raced every attempt: leave _snapshot, _generated_at,
                # _stale and _incomplete exactly as they are, with the graph
                # forget_host pruned being served, and let the next cadence — or the
                # next snapshot() call on a cold cache — build from the post-delete
                # state.
                return
            _snapshot = built
            _generated_at = built.generated_at
            _stale = False
            _incomplete = incomplete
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

    ``stale`` is true when the last rebuild failed, when the snapshot is missing the
    inventory of a host that is reporting, and also when the snapshot is older than
    three refresh cadences — a worker that stopped must not leave a graph that
    presents itself as current. The middle case is the window right after a restart:
    the inventory cache is memory-only (plan 0.4.4), so until each reporting host's
    next report lands the nodes' empty port lists are "not yet received", not "no open
    ports". ``include_external`` false drops the external leaves and every edge that
    touches one, which is what ``GET /api/v1/topology?include_external=false`` asks
    for. PostgreSQL is the only source behind this graph, and :func:`refresh` already
    degrades to the previous snapshot, so this never raises ``storage_unavailable``.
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
        return TopologyResponse(
            nodes=[], links=[], generated_at=moment, stale=_stale or _incomplete
        )

    generated_at = _generated_at or current.generated_at
    aged = (moment - generated_at) > timedelta(
        seconds=STALE_AFTER_REFRESHES * REFRESH_INTERVAL_SECONDS
    )
    stale = _stale or _incomplete or aged
    if include_external:
        return current.model_copy(update={"stale": stale})

    nodes = [node for node in current.nodes if node.kind != "external"]
    kept = {node.id for node in nodes}
    links = [link for link in current.links if link.source in kept and link.target in kept]
    return current.model_copy(update={"nodes": nodes, "links": links, "stale": stale})


def reset_topology() -> None:
    """Clear the cache, for tests that need a cold cache or a clean graph.

    Not a production operation: the refresh worker rebuilds the snapshot from the
    inventories ingest records, so clearing it loses nothing durable. The counter
    :func:`refresh` watches for a concurrent delete is zeroed with it, so one test's
    deletes cannot make another test's build look raced. The not-yet-populated marker
    goes with the snapshot it described, so a cleared cache owes no host an inventory.
    """
    global _snapshot, _generated_at, _stale, _incomplete, _forgotten_hosts
    _inventories.clear()
    _meta.clear()
    _snapshot = None
    _generated_at = None
    _stale = False
    _incomplete = False
    _forgotten_hosts = 0


def stats() -> dict[str, int]:
    """Summarise the cache for a health surface: hosts held, nodes, links, stale.

    Cheap enough to call per request: it reads the lengths of the cached objects
    and does no work of its own. ``stale`` is the failed-refresh flag alone: a snapshot
    that is only not yet populated — a restart has emptied the inventory cache and the
    reporting hosts have not reported again — came from a successful rebuild, so the
    ``topology`` job must not read it as a failure on ``GET /api/v1/system/health``
    (plan 0.7.4). :func:`snapshot` is where that warming window is reported stale.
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


def _build_snapshot(
    hosts: Mapping[str, _HostMeta],
    inventories: Mapping[str, _HostInventory],
    *,
    now: datetime,
) -> TopologyResponse:
    """Derive the whole graph from the host metadata and the trimmed inventories.

    A pure function of its arguments: it reads no module state and writes none,
    which is what lets :func:`refresh` run it in a worker thread while the event
    loop keeps serving requests. Both mappings are the copies ``refresh`` took on
    the loop, so no host can appear, vanish or change under it while it walks them.
    A host node is marked stale when that host stopped reporting or is reporting with
    no entry in ``inventories``; the response's own ``stale`` is :func:`refresh`'s and
    :func:`snapshot`'s to set, so it is false here.
    """
    ports_by_host = {host_id: list(inventory.ports) for host_id, inventory in inventories.items()}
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
            stale=_host_is_stale(hosts[host_id], now, inventory_known=host_id in inventories),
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


def _tcp_ports(listeners: Sequence[ListeningPort]) -> tuple[int, ...]:
    """The TCP ports the host listens on, sorted and deduplicated.

    A node's ports are the application ports a client can connect to, so two
    classes of listener are left out. UDP listeners, because Docker's embedded
    resolver answers on 127.0.0.11:53/udp inside every container. And listeners
    bound to a loopback address other than 127.0.0.1 or ::1, because the same
    resolver holds a TCP socket on 127.0.0.11 at an ephemeral port: that is the
    host's sandbox, not a service the host exposes. A service bound to loopback
    keeps its port, which is how redis on 127.0.0.1:6379 appears.
    """
    ports: set[int] = set()
    for listener in listeners:
        if listener.protocol != "tcp":
            continue
        address = _parse_address(listener.address)
        if address is not None and address.is_loopback and str(address) not in _CANONICAL_LOOPBACK:
            continue
        ports.add(listener.port)
    return tuple(sorted(ports))


def _project_inventory(inventory: InventoryBlock) -> _HostInventory:
    """Trim one reported inventory down to the facts anything reads back out of it.

    Run once per report, at ingest, rather than once per refresh: an address that
    parses to the same host today parses to the same host in the next 30-second
    rebuild, so the work belongs where the report arrives. The projection keeps
    the interface addresses that can resolve a connection's remote end back to a
    host (loopback and link-local ones never can — they name a socket on whichever
    host uses it), the exposed TCP ports, the established connections that can
    become edges, and each log source's id and size. The process table, the unit
    list, the container inventory and the host's own facts are dropped: the graph
    reads none of them, and holding them for a thousand hosts is millions of
    objects.

    The address strings are shared per host rather than copied: a host with 2,048
    established connections to a handful of peers otherwise holds 2,048 copies of
    the same text, so each distinct address is kept once and every connection
    points at that one string.
    """
    addresses: dict[str, None] = {}
    shared: dict[str, str] = {}
    for interface in inventory.interfaces:
        for raw in interface.addresses:
            address = _parse_address(raw)
            if address is None or address.is_loopback or address.is_link_local:
                continue
            key = str(address)
            addresses[shared.setdefault(key, key)] = None
    connections: list[_EstablishedConnection] = []
    for connection in inventory.connections:
        if not _is_established(connection):
            continue
        local = _parse_address(connection.local_address)
        remote = _parse_address(connection.remote_address)
        if local is None or remote is None:
            continue
        # A host talking to its own loopback — redis on 127.0.0.1:6379 — is not
        # an edge: the graph links nodes, and a node is not linked to itself. A
        # record with no remote end (0.0.0.0:0) is not one either.
        if remote.is_loopback or remote.is_unspecified:
            continue
        local_text = str(local)
        remote_text = str(remote)
        connections.append(
            _EstablishedConnection(
                local_address=shared.setdefault(local_text, local_text),
                local_port=connection.local_port,
                remote_address=shared.setdefault(remote_text, remote_text),
                remote_port=connection.remote_port,
            )
        )
    return _HostInventory(
        addresses=tuple(addresses),
        ports=_tcp_ports(inventory.listening_ports),
        connections=tuple(connections),
        log_sources=tuple(
            _LogSourceSize(id=str(source.id), size_bytes=int(source.size_bytes))
            for source in inventory.log_sources
        ),
    )


def _address_owners(
    hosts: Mapping[str, _HostMeta], inventories: Mapping[str, _HostInventory]
) -> dict[str, str]:
    """Map each address to the one host that reports it on an interface.

    The addresses are the projection's, so they arrive already parsed and already
    filtered: :func:`_project_inventory` dropped the unparseable ones and the
    loopback and link-local ones, which name a socket on whichever host uses it
    rather than a host — 127.0.0.1 and fe80::1 exist on every machine. An address
    that two hosts both claim — two hosts running Docker both report 172.17.0.1 —
    is dropped instead of being resolved to whichever host was read first, so a
    connection to it becomes an external endpoint rather than an edge drawn to the
    wrong host.
    """
    owners: dict[str, str | None] = {}
    for host_id in sorted(hosts):
        inventory = inventories.get(host_id)
        if inventory is None:
            continue
        for address in inventory.addresses:
            owner = owners.get(address, host_id)
            owners[address] = host_id if owner == host_id else None
    return {key: owner for key, owner in owners.items() if owner is not None}


def _collect_edges(
    hosts: Mapping[str, _HostMeta],
    inventories: Mapping[str, _HostInventory],
    port_sets: Mapping[str, frozenset[int]],
    owners: Mapping[str, str],
) -> tuple[dict[tuple[str, str], _Edge], dict[str, str]]:
    """Turn the fleet's established connections into edges and external leaves.

    Returns the edges keyed on ``(source, target)`` and the label of every
    external endpoint that earned a leaf. The connections come from the projection,
    so every one of them is established, both of its ends already parsed to text
    and its remote end already known not to be a loopback or unspecified address:
    nothing here parses an address again.
    """
    edges: dict[tuple[str, str], _Edge] = {}
    external_labels: dict[str, str] = {}
    seen: set[tuple[tuple[str, int], tuple[str, int]]] = set()
    for host_id in sorted(hosts):
        inventory = inventories.get(host_id)
        if inventory is None:
            continue
        for connection in inventory.connections:
            peer = owners.get(connection.remote_address)
            if peer == host_id:
                continue
            key = _connection_key(
                (connection.local_address, connection.local_port),
                (connection.remote_address, connection.remote_port),
            )
            if key in seen:
                continue
            seen.add(key)
            if peer is None:
                label = f"{connection.remote_address}:{connection.remote_port}"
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
    connection: _EstablishedConnection,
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


def _inventory_expected(meta: _HostMeta) -> bool:
    """Whether this process should be holding an inventory for ``meta``'s host.

    A host that is ``up`` or ``degraded`` is reporting, so its inventory belongs in this
    process's cache, and a host that has also reported at least once carries the
    ``last_report_at`` that says so. A ``pending`` host has never reported, so an empty
    node is the truth for it, and a ``down``, ``auth_failed`` or ``disabled`` host is not
    reporting, so its inventory is not awaited either.
    """
    return meta.status in _REPORTING_STATUSES and meta.last_report_at is not None


def _host_is_stale(meta: _HostMeta, now: datetime, *, inventory_known: bool = True) -> bool:
    """Whether a host's node carries ports that cannot be trusted as current.

    A host the liveness sweep has marked ``down`` or ``degraded`` is stale by
    definition, and so is one whose last accepted report is older than three
    report intervals even before the sweep has written the new status. Its last
    known ports stay on the node, marked, rather than vanishing from the graph.

    A host that is reporting — so :func:`_inventory_expected` says its inventory belongs
    in this process's cache — is stale as well when ``inventory_known`` is false: the
    cache is memory-only (plan 0.4.4 keeps no topology table), so a restart empties it
    while the ``hosts`` row still reads ``up`` with a recent ``last_report_at``, and the
    node's empty port list then means "not yet received", not "no open ports".
    """
    if meta.status in {HostStatus.down.value, HostStatus.degraded.value}:
        return True
    if meta.last_report_at is None:
        # A host that has never reported has no last known data to mistrust: its
        # node simply carries no ports yet.
        return False
    if not inventory_known and _inventory_expected(meta):
        return True
    threshold = timedelta(seconds=STALE_AFTER_INTERVALS * meta.report_interval_seconds)
    return now - meta.last_report_at > threshold


def _parse_address(raw: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    """Normalise an address the agent reported, or ``None`` if it is not one.

    Interfaces report their addresses with a prefix length ("10.0.0.5/24") and a
    link-local IPv6 address may carry a zone id ("fe80::1%eth0"); neither belongs
    in a key that is compared for equality. An IPv4-mapped IPv6 address is
    returned as its IPv4 form, which is the same peer.

    The text is trimmed to the bare address here, so a fleet re-reporting the same
    addresses hits the memo on :func:`_parse_address_text` instead of parsing each
    report's copy of them afresh.
    """
    text = raw.strip()
    if not text:
        return None
    return _parse_address_text(text.split("/", 1)[0].split("%", 1)[0])


@lru_cache(maxsize=_MAX_CACHED_ADDRESSES)
def _parse_address_text(text: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    """Parse one bare address and collapse an IPv4-mapped IPv6 address to its IPv4 form.

    Memoised up to ``_MAX_CACHED_ADDRESSES`` distinct texts: an address object is
    immutable, so handing the same one out again cannot let a caller change what
    the next caller sees, and the fleet's addresses repeat every report.
    """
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
