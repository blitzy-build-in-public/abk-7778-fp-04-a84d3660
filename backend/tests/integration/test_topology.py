"""Integration tests for the auto-discovered topology graph over ``GET /api/v1/topology``.

What is proved here is the graph the plan derives from what the agents report (plan 0.4.4
feature 8), served over the real application route table against a real PostgreSQL 17
database: one node per managed host plus one ``external:<address>:<port>`` leaf per endpoint
outside the fleet, one edge per established connection between two nodes carrying the ports
it observed and the count of connections collapsed into it, and the listening ports each host
node exposes (plan 0.7.3). The inventory reaches the graph only through the real ingest path
— an agent report posted to ``POST /api/v1/agent/reports``, which hands it to
``app.services.topology.record_inventory`` — never by writing the cache directly, and the
snapshot is rebuilt by the real worker tick ``run_job_once("topology")`` or on demand by the
first read after a reset (plan 0.7.4).

The snapshot is memory-only — plan 0.4.4 keeps no topology table — so its cache is module
state in ``app.services.topology``, and the refresh time and failure flag are module state
in ``app.workers.topology_worker``. ``tests/conftest.py`` clears both around every test
through its autouse ``reset_singletons`` fixture; the autouse fixture below clears them
again so this module's cases stay self-contained when it runs on its own, and that is what
keeps the module order-independent. Even so, a test asserts the nodes and links it built
rather than the total size of a cache it shares with every other test in the session.

Failure visibility is the other half (plan 0.7.5): a rebuild whose read of the ``hosts``
table fails keeps the previous snapshot and answers ``stale: true`` with the nodes it already
had rather than an empty map, a host that stopped reporting keeps its last known ports with
its ``down`` or ``degraded`` status and its own staleness marker, and the endpoint never
answers ``500`` for a graph that was never built or could not be rebuilt. A backend restart
empties the memory-only cache while the ``hosts`` rows still read ``up``, so until each
reporting host reports again the snapshot answers ``stale: true`` with that host's node
marked stale and empty, and the tick that built it is not recorded as a failed job. The
plan's 0.10.2 row 8 negatives close the module: removing the connection removes the edge on
the next refresh, and an unresolved remote becomes an external leaf carrying no host
detail.

The agent control channel is not part of this path — the graph is derived from reported
inventories and the ``hosts`` rows — and ``fake_registry`` stands in at that boundary as it
does for the rest of the suite; a host keeps its node with no live channel. No user rules
govern this folder (plan 0.12).
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Any

import httpx
import pytest
import sqlalchemy as sa
from fastapi import FastAPI
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import session as db_session_module
from app.db.models import Host, HostStatus
from app.schemas.agent import AgentReport
from app.services import topology
from app.workers import scheduler as scheduler_module
from app.workers import topology_worker
from tests.conftest import FakeAgentRegistry, agent_headers

pytestmark = pytest.mark.integration

# The two paths this module drives: the graph read and the ingest write that feeds it.
TOPOLOGY_PATH = "/api/v1/topology"
REPORTS_PATH = "/api/v1/agent/reports"

# The fixture fleet: two hosts on fixed addresses, each listening on its own service ports.
HOST_A_NAME = "sim-host-a"
HOST_B_NAME = "sim-host-b"
ADDRESS_A = "10.10.0.5"
ADDRESS_B = "10.10.0.6"
NGINX_PORT = 8080
REDIS_PORT = 6379
POSTGRES_PORT = 5432
DNS_PORT = 53

# An address no host in the fleet claims, and the endpoint the graph draws as a leaf. The
# node id is the shape ``app.services.topology`` mints: ``external:<address>:<port>``.
EXTERNAL_ADDRESS = "93.184.216.34"
EXTERNAL_PORT = 443
EXTERNAL_LABEL = f"{EXTERNAL_ADDRESS}:{EXTERNAL_PORT}"
EXTERNAL_NODE_ID = f"external:{EXTERNAL_LABEL}"

# The exact key sets the response, its nodes and its links carry (plan 0.7.3,
# ``app/schemas/topology.py`` refuses any extra member).
RESPONSE_FIELDS = frozenset({"nodes", "links", "generated_at", "stale"})
NODE_FIELDS = frozenset({"id", "kind", "label", "status", "ports", "stale"})
LINK_FIELDS = frozenset({"source", "target", "ports", "established_count"})


# --------------------------------------------------------------------------- fixtures


@pytest.fixture(autouse=True)
def _clean_topology_state() -> Iterator[None]:
    """Clear the topology cache and the process-global state the lifespan changes.

    The snapshot and the inventories ``record_inventory`` keeps in
    ``app.services.topology``, and the last refresh time in ``app.workers.topology_worker``,
    are module state the conftest ``reset_singletons`` fixture clears around every test
    too; clearing them here as well keeps this module's cases self-contained when it runs
    on its own, so a test never sees the graph its predecessor built. The ``client``
    fixture enters the application lifespan, which calls ``configure_logging`` — adding a
    root handler and raising the root level — and ``install_log_redaction`` — replacing the
    log-record factory and attaching redaction filters to the root logger and the handlers
    it holds — so the root logger's handlers, filters and level and the log-record factory
    are put back here: this module leaves the process's logging as it found it, and its
    effect ends with its own tests. The factory chain is acyclic by construction:
    ``install_log_redaction`` builds a fresh per-install factory around the one it
    replaces, so the chain ends at the interpreter's factory. ``tests/conftest.py``'s
    ``lifespan`` fixture snapshots and restores that state around the application lifespan,
    and its ``reset_singletons`` fixture puts the interpreter's factory back around every
    test, so restoring the factory here is self-containment, not protection against
    recursion (plan 0.14.2). Cleared before as well as after, so a failing test cannot leak
    into the next.
    """
    topology.reset_topology()
    topology_worker.reset_topology_worker()
    root = logging.getLogger()
    factory = logging.getLogRecordFactory()
    handlers = list(root.handlers)
    filters = list(root.filters)
    level = root.level
    try:
        yield
    finally:
        topology.reset_topology()
        topology_worker.reset_topology_worker()
        logging.setLogRecordFactory(factory)
        for handler in list(root.handlers):
            if handler not in handlers:
                root.removeHandler(handler)
        root.filters = filters
        root.setLevel(level)


@pytest.fixture
def now(clock: Any) -> datetime:
    """The fixed instant every report in this module is collected at (plan 0.14.2).

    The conftest clock supplies it: reading the instant once here keeps ``collected_at``
    out of the wall clock, so each report this module posts carries a fixed timestamp.
    """
    return clock.now


@pytest.fixture
def apply_report(
    make_inventory: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    now: datetime,
) -> Callable[..., Awaitable[dict[str, Any]]]:
    """Return an async helper that posts one report carrying an inventory.

    Every change to the graph arrives through this helper: ``POST /api/v1/agent/reports``
    accepts the report, ``app.services.ingest.ingest_report`` hands its inventory to
    ``app.services.topology.record_inventory`` and commits, and nothing in this module ever
    writes the topology cache directly. The keyword arguments are the ``make_inventory``
    fields the test names — ``interfaces``, ``listening_ports``, ``connections``, and
    ``hostname`` for the inventory itself — and every other fact family takes its default.
    """

    async def _apply_report(
        client: httpx.AsyncClient,
        host: Any,
        credentials: Mapping[str, str],
        *,
        sequence: int = 1,
        **inventory_overrides: Any,
    ) -> dict[str, Any]:
        report = make_report(
            host,
            sequence=sequence,
            collected_at=now,
            inventory=make_inventory(**inventory_overrides),
        )
        response = await client.post(
            REPORTS_PATH,
            json=report.model_dump(mode="json"),
            headers=dict(credentials),
        )
        assert response.status_code == 202, (
            f"POST {REPORTS_PATH} answered {response.status_code}: {response.text}"
        )
        ack: dict[str, Any] = response.json()
        assert ack == {"accepted": True, "duplicate": False}
        return ack

    return _apply_report


# --------------------------------------------------------------------------- the fault


class _HostsReadUnavailable:
    """A session whose read of the ``hosts`` table fails, as a database outage would.

    Every other call is delegated to the real session, so the only statement it refuses is
    the five-column ``hosts`` select ``app.services.topology`` issues: the dashboard
    credential lookup still succeeds and the topology refresh is the one read that fails.
    That keeps the failure inside the code under test instead of replacing ``refresh``,
    which never raises by contract and is exactly what this module has to prove.
    """

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def execute(self, statement: Any, *args: Any, **kwargs: Any) -> Any:
        if "FROM hosts" in str(statement):
            raise OperationalError(
                str(statement), {}, ConnectionRefusedError("hosts table is unreachable")
            )
        return await self._session.execute(statement, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._session, name)


def _unavailable_session_scope(session: AsyncSession) -> Callable[[], Any]:
    """Return a ``session_scope``-shaped factory yielding a hosts-read-failing session.

    Installed where the topology worker opens its own session, so the failure the graph
    degrades over is a refused read of the ``hosts`` table reaching the real
    ``app.services.topology.refresh`` rather than a replaced refresh.
    """

    @asynccontextmanager
    async def _scope() -> AsyncIterator[Any]:
        yield _HostsReadUnavailable(session)

    return _scope


# --------------------------------------------------------------------------- helpers


def _listener(port: int, *, address: str, protocol: str = "tcp") -> dict[str, Any]:
    """Return the ``make_inventory`` shape of one listening socket."""
    return {"protocol": protocol, "address": address, "port": port}


def _connection(
    *,
    local: str,
    local_port: int,
    remote: str,
    remote_port: int,
    state: str = "ESTABLISHED",
) -> dict[str, Any]:
    """Return the ``make_inventory`` shape of one TCP connection record."""
    return {
        "protocol": "tcp",
        "local_address": local,
        "local_port": local_port,
        "remote_address": remote,
        "remote_port": remote_port,
        "state": state,
    }


def _interface(name: str, addresses: Sequence[str]) -> dict[str, Any]:
    """Return the ``make_inventory`` shape of one network interface."""
    return {"name": name, "addresses": list(addresses)}


async def _topology(
    client: httpx.AsyncClient,
    headers: Mapping[str, str],
    *,
    include_external: bool | None = None,
) -> dict[str, Any]:
    """Issue one ``GET /api/v1/topology`` and return the graph it served."""
    params = (
        None if include_external is None else {"include_external": str(include_external).lower()}
    )
    response = await client.get(TOPOLOGY_PATH, params=params, headers=dict(headers))
    assert response.status_code == 200, (
        f"GET {TOPOLOGY_PATH} answered {response.status_code}: {response.text}"
    )
    body: dict[str, Any] = response.json()
    return body


def _assert_graph_shape(body: Mapping[str, Any]) -> None:
    """Check the invariants every answer of the endpoint holds, whatever it contains."""
    assert set(body) == RESPONSE_FIELDS
    generated_at = datetime.fromisoformat(body["generated_at"])
    assert generated_at.tzinfo is not None
    assert generated_at.utcoffset() == timedelta(0)

    node_ids = [node["id"] for node in body["nodes"]]
    assert len(node_ids) == len(set(node_ids)), "a node id must appear once"
    for node in body["nodes"]:
        assert set(node) == NODE_FIELDS
        if node["kind"] == "external":
            assert node["status"] is None
            assert node["ports"] == []

    referenced = {link["source"] for link in body["links"]}
    referenced |= {link["target"] for link in body["links"]}
    for node in body["nodes"]:
        if node["kind"] == "external":
            assert node["id"] in referenced, "an external leaf must be attached to a link"
    pairs = [(link["source"], link["target"]) for link in body["links"]]
    assert len(pairs) == len(set(pairs)), "one edge per ordered node pair"
    for link in body["links"]:
        assert set(link) == LINK_FIELDS
        assert link["source"] != link["target"]
        assert link["source"] in node_ids
        assert link["target"] in node_ids


def _nodes_by_id(body: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """Index the answer's nodes by node id."""
    return {node["id"]: node for node in body["nodes"]}


def _links_by_pair(body: Mapping[str, Any]) -> dict[tuple[str, str], dict[str, Any]]:
    """Index the answer's links by their ``(source, target)`` node ids."""
    return {(link["source"], link["target"]): link for link in body["links"]}


# ----------------------------------------------------------------- nodes and ports


async def test_two_hosts_become_nodes_with_their_listening_ports_and_no_edges(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    apply_report: Callable[..., Awaitable[dict[str, Any]]],
    viewer_headers: dict[str, str],
    run_job_once: Callable[..., Any],
) -> None:
    """Each host is a node carrying the TCP ports it listens on, and holds no edge.

    Neither host reports a connection, which is also the case of a host with nothing to
    connect to: it still appears with its ports and contributes no link. The UDP resolver
    socket is reported by the agent and is not a port a client connects to, so the node
    carries the two TCP listeners only.
    """
    host_a, token_a = await make_host(name=HOST_A_NAME)
    host_b, token_b = await make_host(name=HOST_B_NAME)
    await apply_report(
        client,
        host_a,
        agent_headers(host_a, token_a),
        sequence=1,
        hostname=HOST_A_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_A}/24"])],
        listening_ports=[
            _listener(NGINX_PORT, address=ADDRESS_A),
            _listener(REDIS_PORT, address="127.0.0.1"),
            _listener(DNS_PORT, address=ADDRESS_A, protocol="udp"),
        ],
    )
    await apply_report(
        client,
        host_b,
        agent_headers(host_b, token_b),
        sequence=1,
        hostname=HOST_B_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_B}/24"])],
        listening_ports=[_listener(POSTGRES_PORT, address=ADDRESS_B)],
    )

    await run_job_once("topology")
    body = await _topology(client, viewer_headers)

    _assert_graph_shape(body)
    assert body["stale"] is False
    nodes = _nodes_by_id(body)
    assert sorted(nodes) == sorted([host_a.id, host_b.id])
    assert nodes[host_a.id] == {
        "id": host_a.id,
        "kind": "host",
        "label": HOST_A_NAME,
        "status": HostStatus.up.value,
        "ports": sorted([NGINX_PORT, REDIS_PORT]),
        "stale": False,
    }
    assert nodes[host_b.id] == {
        "id": host_b.id,
        "kind": "host",
        "label": HOST_B_NAME,
        "status": HostStatus.up.value,
        "ports": [POSTGRES_PORT],
        "stale": False,
    }
    assert body["links"] == []


async def test_parallel_connections_to_a_peer_collapse_into_one_directed_edge(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    apply_report: Callable[..., Awaitable[dict[str, Any]]],
    viewer_headers: dict[str, str],
    run_job_once: Callable[..., Any],
) -> None:
    """Two held connections to one peer are one edge carrying the count and the port.

    Both hosts report the same two connections from their own ends, and the graph counts
    each connection once, pointing the edge from the client to the end that listens, with
    the listening port as the edge's port. ``source`` and ``target`` are node ids, never
    display names.
    """
    host_a, token_a = await make_host(name=HOST_A_NAME)
    host_b, token_b = await make_host(name=HOST_B_NAME)
    await apply_report(
        client,
        host_a,
        agent_headers(host_a, token_a),
        sequence=1,
        hostname=HOST_A_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_A}/24"])],
        listening_ports=[_listener(NGINX_PORT, address=ADDRESS_A)],
        connections=[
            _connection(
                local=ADDRESS_A,
                local_port=41001,
                remote=ADDRESS_B,
                remote_port=POSTGRES_PORT,
            ),
            _connection(
                local=ADDRESS_A,
                local_port=41002,
                remote=ADDRESS_B,
                remote_port=POSTGRES_PORT,
            ),
        ],
    )
    await apply_report(
        client,
        host_b,
        agent_headers(host_b, token_b),
        sequence=1,
        hostname=HOST_B_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_B}/24"])],
        listening_ports=[_listener(POSTGRES_PORT, address=ADDRESS_B)],
        connections=[
            _connection(
                local=ADDRESS_B,
                local_port=POSTGRES_PORT,
                remote=ADDRESS_A,
                remote_port=41001,
            ),
            _connection(
                local=ADDRESS_B,
                local_port=POSTGRES_PORT,
                remote=ADDRESS_A,
                remote_port=41002,
            ),
        ],
    )

    await run_job_once("topology")
    body = await _topology(client, viewer_headers)

    _assert_graph_shape(body)
    assert body["links"] == [
        {
            "source": host_a.id,
            "target": host_b.id,
            "ports": [POSTGRES_PORT],
            "established_count": 2,
        }
    ]
    assert _links_by_pair(body) == {
        (host_a.id, host_b.id): body["links"][0],
    }
    assert host_a.id not in {HOST_A_NAME, HOST_B_NAME}


async def test_a_remote_that_is_no_host_is_an_external_leaf_with_no_host_detail(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    apply_report: Callable[..., Awaitable[dict[str, Any]]],
    viewer_headers: dict[str, str],
    run_job_once: Callable[..., Any],
) -> None:
    """A connection to an address no host claims becomes an external node and its link.

    The leaf carries the address, the port and nothing a host node carries: no status,
    no ports and no host detail, because an endpoint outside the fleet has none to report.
    """
    host_a, token_a = await make_host(name=HOST_A_NAME)
    await apply_report(
        client,
        host_a,
        agent_headers(host_a, token_a),
        sequence=1,
        hostname=HOST_A_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_A}/24"])],
        listening_ports=[_listener(NGINX_PORT, address=ADDRESS_A)],
        connections=[
            _connection(
                local=ADDRESS_A,
                local_port=41235,
                remote=EXTERNAL_ADDRESS,
                remote_port=EXTERNAL_PORT,
            )
        ],
    )

    await run_job_once("topology")
    body = await _topology(client, viewer_headers)

    _assert_graph_shape(body)
    nodes = _nodes_by_id(body)
    assert sorted(nodes) == sorted([host_a.id, EXTERNAL_NODE_ID])
    assert nodes[EXTERNAL_NODE_ID] == {
        "id": EXTERNAL_NODE_ID,
        "kind": "external",
        "label": EXTERNAL_LABEL,
        "status": None,
        "ports": [],
        "stale": False,
    }
    assert set(nodes[EXTERNAL_NODE_ID]) == NODE_FIELDS
    assert nodes[EXTERNAL_NODE_ID]["status"] is None
    assert body["links"] == [
        {
            "source": host_a.id,
            "target": EXTERNAL_NODE_ID,
            "ports": [EXTERNAL_PORT],
            "established_count": 1,
        }
    ]


async def test_include_external_false_drops_the_leaf_and_its_link_together(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    apply_report: Callable[..., Awaitable[dict[str, Any]]],
    viewer_headers: dict[str, str],
    run_job_once: Callable[..., Any],
) -> None:
    """Excluding external endpoints removes the leaves and the links that touch them.

    The fleet holds one host-to-host connection and one to an address outside the fleet,
    so the filtered answer keeps the host edge and loses exactly one node and one link:
    both lists shrink together, and no link is left naming a node the answer omits.
    """
    host_a, token_a = await make_host(name=HOST_A_NAME)
    host_b, token_b = await make_host(name=HOST_B_NAME)
    await apply_report(
        client,
        host_a,
        agent_headers(host_a, token_a),
        sequence=1,
        hostname=HOST_A_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_A}/24"])],
        listening_ports=[_listener(NGINX_PORT, address=ADDRESS_A)],
        connections=[
            _connection(
                local=ADDRESS_A,
                local_port=41001,
                remote=ADDRESS_B,
                remote_port=POSTGRES_PORT,
            ),
            _connection(
                local=ADDRESS_A,
                local_port=41235,
                remote=EXTERNAL_ADDRESS,
                remote_port=EXTERNAL_PORT,
            ),
        ],
    )
    await apply_report(
        client,
        host_b,
        agent_headers(host_b, token_b),
        sequence=1,
        hostname=HOST_B_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_B}/24"])],
        listening_ports=[_listener(POSTGRES_PORT, address=ADDRESS_B)],
    )

    await run_job_once("topology")
    complete = await _topology(client, viewer_headers)
    filtered = await _topology(client, viewer_headers, include_external=False)

    _assert_graph_shape(complete)
    _assert_graph_shape(filtered)
    assert sorted(_nodes_by_id(complete)) == sorted([host_a.id, host_b.id, EXTERNAL_NODE_ID])
    assert len(complete["links"]) == 2

    assert sorted(_nodes_by_id(filtered)) == sorted([host_a.id, host_b.id])
    assert _links_by_pair(filtered) == {
        (host_a.id, host_b.id): {
            "source": host_a.id,
            "target": host_b.id,
            "ports": [POSTGRES_PORT],
            "established_count": 1,
        }
    }
    assert len(complete["nodes"]) - len(filtered["nodes"]) == 1
    assert len(complete["links"]) - len(filtered["links"]) == 1
    kept = set(_nodes_by_id(filtered))
    assert all(link["source"] in kept and link["target"] in kept for link in filtered["links"])
    assert filtered["stale"] is False


async def test_a_connection_that_is_not_established_produces_no_edge(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    apply_report: Callable[..., Awaitable[dict[str, Any]]],
    viewer_headers: dict[str, str],
    run_job_once: Callable[..., Any],
) -> None:
    """A closing connection or a listener is not an edge, and creates no external leaf."""
    host_a, token_a = await make_host(name=HOST_A_NAME)
    host_b, token_b = await make_host(name=HOST_B_NAME)
    await apply_report(
        client,
        host_a,
        agent_headers(host_a, token_a),
        sequence=1,
        hostname=HOST_A_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_A}/24"])],
        listening_ports=[_listener(NGINX_PORT, address=ADDRESS_A)],
        connections=[
            _connection(
                local=ADDRESS_A,
                local_port=41001,
                remote=ADDRESS_B,
                remote_port=POSTGRES_PORT,
                state="TIME_WAIT",
            ),
            _connection(
                local=ADDRESS_A,
                local_port=NGINX_PORT,
                remote=EXTERNAL_ADDRESS,
                remote_port=EXTERNAL_PORT,
                state="LISTEN",
            ),
        ],
    )
    await apply_report(
        client,
        host_b,
        agent_headers(host_b, token_b),
        sequence=1,
        hostname=HOST_B_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_B}/24"])],
        listening_ports=[_listener(POSTGRES_PORT, address=ADDRESS_B)],
    )

    await run_job_once("topology")
    body = await _topology(client, viewer_headers)

    _assert_graph_shape(body)
    nodes = _nodes_by_id(body)
    assert sorted(nodes) == sorted([host_a.id, host_b.id])
    assert nodes[host_a.id]["ports"] == [NGINX_PORT]
    assert nodes[host_b.id]["ports"] == [POSTGRES_PORT]
    assert body["links"] == []


# ------------------------------------------------------- refresh, staleness and removal


async def test_removing_the_connection_removes_the_edge_on_the_next_refresh(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    apply_report: Callable[..., Awaitable[dict[str, Any]]],
    viewer_headers: dict[str, str],
    run_job_once: Callable[..., Any],
) -> None:
    """The held connection is an edge until the next refresh after it is gone (plan 0.10.2)."""
    host_a, token_a = await make_host(name=HOST_A_NAME)
    host_b, token_b = await make_host(name=HOST_B_NAME)
    await apply_report(
        client,
        host_a,
        agent_headers(host_a, token_a),
        sequence=1,
        hostname=HOST_A_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_A}/24"])],
        listening_ports=[_listener(NGINX_PORT, address=ADDRESS_A)],
        connections=[
            _connection(
                local=ADDRESS_A,
                local_port=41001,
                remote=ADDRESS_B,
                remote_port=POSTGRES_PORT,
            )
        ],
    )
    await apply_report(
        client,
        host_b,
        agent_headers(host_b, token_b),
        sequence=1,
        hostname=HOST_B_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_B}/24"])],
        listening_ports=[_listener(POSTGRES_PORT, address=ADDRESS_B)],
        connections=[
            _connection(
                local=ADDRESS_B,
                local_port=POSTGRES_PORT,
                remote=ADDRESS_A,
                remote_port=41001,
            )
        ],
    )

    await run_job_once("topology")
    held = await _topology(client, viewer_headers)
    assert _links_by_pair(held) == {
        (host_a.id, host_b.id): {
            "source": host_a.id,
            "target": host_b.id,
            "ports": [POSTGRES_PORT],
            "established_count": 1,
        }
    }

    await apply_report(
        client,
        host_a,
        agent_headers(host_a, token_a),
        sequence=2,
        hostname=HOST_A_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_A}/24"])],
        listening_ports=[_listener(NGINX_PORT, address=ADDRESS_A)],
    )
    await apply_report(
        client,
        host_b,
        agent_headers(host_b, token_b),
        sequence=2,
        hostname=HOST_B_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_B}/24"])],
        listening_ports=[_listener(POSTGRES_PORT, address=ADDRESS_B)],
    )
    await run_job_once("topology")
    released = await _topology(client, viewer_headers)

    _assert_graph_shape(released)
    assert released["links"] == []
    nodes = _nodes_by_id(released)
    assert sorted(nodes) == sorted([host_a.id, host_b.id])
    assert nodes[host_a.id]["ports"] == [NGINX_PORT]
    assert nodes[host_b.id]["ports"] == [POSTGRES_PORT]


async def test_a_failed_refresh_keeps_the_previous_graph_and_marks_it_stale(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    apply_report: Callable[..., Awaitable[dict[str, Any]]],
    viewer_headers: dict[str, str],
    run_job_once: Callable[..., Any],
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A rebuild whose host read fails serves the last graph flagged stale, never an empty map.

    The node count is the point of the assertion: an unreachable database is "we do not
    know right now", not "the fleet has no connections", and the endpoint answers ``200``
    with the previous snapshot in both lists. Once the read works again the same tick
    returns the graph to ``stale: false``.
    """
    host_a, token_a = await make_host(name=HOST_A_NAME)
    host_b, token_b = await make_host(name=HOST_B_NAME)
    await apply_report(
        client,
        host_a,
        agent_headers(host_a, token_a),
        sequence=1,
        hostname=HOST_A_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_A}/24"])],
        listening_ports=[_listener(NGINX_PORT, address=ADDRESS_A)],
        connections=[
            _connection(
                local=ADDRESS_A,
                local_port=41001,
                remote=ADDRESS_B,
                remote_port=POSTGRES_PORT,
            )
        ],
    )
    await apply_report(
        client,
        host_b,
        agent_headers(host_b, token_b),
        sequence=1,
        hostname=HOST_B_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_B}/24"])],
        listening_ports=[_listener(POSTGRES_PORT, address=ADDRESS_B)],
    )
    await run_job_once("topology")
    before = await _topology(client, viewer_headers)
    _assert_graph_shape(before)
    assert before["stale"] is False
    assert len(before["nodes"]) == 2
    assert len(before["links"]) == 1

    with monkeypatch.context() as patch:
        patch.setattr(topology_worker, "session_scope", _unavailable_session_scope(db_session))
        with pytest.raises(topology_worker.TopologyRefreshError):
            await run_job_once("topology")

        during = await _topology(client, viewer_headers)

    _assert_graph_shape(during)
    assert during["stale"] is True
    assert during["nodes"] == before["nodes"]
    assert during["links"] == before["links"]
    assert during["generated_at"] == before["generated_at"]
    assert len(during["nodes"]) == len(before["nodes"]) != 0

    await run_job_once("topology")
    after = await _topology(client, viewer_headers)

    _assert_graph_shape(after)
    assert after["stale"] is False
    assert after["nodes"] == before["nodes"]
    assert after["links"] == before["links"]


@pytest.mark.parametrize("status", [HostStatus.degraded.value, HostStatus.down.value])
async def test_a_host_that_stopped_reporting_keeps_its_ports_and_shows_its_status(
    status: str,
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    apply_report: Callable[..., Awaitable[dict[str, Any]]],
    viewer_headers: dict[str, str],
    run_job_once: Callable[..., Any],
    db_session: AsyncSession,
    fake_registry: FakeAgentRegistry,
) -> None:
    """A host the liveness sweep marked late or down stays on the graph, marked stale.

    Its last known ports are kept rather than dropped, the node's ``status`` is the
    ``hosts.status`` the fleet list reads, and the node's own ``stale`` flag is the marker
    that says the ports are the last known ones. The host has no live control channel
    either: the graph is derived from its last report, not from a connection.
    """
    host, token = await make_host(name=HOST_A_NAME)
    await apply_report(
        client,
        host,
        agent_headers(host, token),
        sequence=1,
        hostname=HOST_A_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_A}/24"])],
        listening_ports=[_listener(NGINX_PORT, address=ADDRESS_A)],
    )
    await db_session.execute(sa.update(Host).where(Host.id == host.id).values(status=status))
    await db_session.commit()

    await run_job_once("topology")
    body = await _topology(client, viewer_headers)

    _assert_graph_shape(body)
    assert fake_registry.is_connected(host.id) is False
    node = _nodes_by_id(body)[host.id]
    stored_status = (
        await db_session.execute(sa.select(Host.status).where(Host.id == host.id))
    ).scalar_one()
    assert node["status"] == status == stored_status
    assert node["stale"] is True
    assert node["ports"] == [NGINX_PORT]


async def test_a_restart_marks_the_snapshot_and_the_hosts_stale_until_they_report(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    apply_report: Callable[..., Awaitable[dict[str, Any]]],
    viewer_headers: dict[str, str],
    run_job_once: Callable[..., Any],
) -> None:
    """A restart empties the memory-only cache: hosts up with no ports read stale.

    ``topology.reset_topology()`` is what a backend restart does to the inventories the
    process holds (plan 0.4.4 keeps no topology table), while the ``hosts`` row still
    reads ``up`` with a recent ``last_report_at``. Until the host reports again and the
    next tick rebuilds, the graph answers ``stale: true`` and marks the node stale, so
    its empty port list means "not yet received" rather than "no open ports". The tick
    over that snapshot is a successful refresh — the ``topology`` job records no error —
    and once the host reports, both markers clear and its ports come back.
    """
    host, token = await make_host(name=HOST_A_NAME)
    await apply_report(
        client,
        host,
        agent_headers(host, token),
        sequence=1,
        hostname=HOST_A_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_A}/24"])],
        listening_ports=[_listener(NGINX_PORT, address=ADDRESS_A)],
    )
    await run_job_once("topology")
    healthy = await _topology(client, viewer_headers)
    _assert_graph_shape(healthy)
    assert healthy["stale"] is False
    assert _nodes_by_id(healthy)[host.id]["ports"] == [NGINX_PORT]

    # The restart: the inventories, the snapshot and the worker's recorded outcome go.
    topology.reset_topology()
    topology_worker.reset_topology_worker()

    warming = await _topology(client, viewer_headers)
    _assert_graph_shape(warming)
    assert warming["stale"] is True
    assert warming["links"] == []
    node = _nodes_by_id(warming)[host.id]
    assert (node["status"], node["ports"], node["stale"]) == (HostStatus.up.value, [], True)

    await run_job_once("topology")
    jobs = {entry.job: entry for entry in scheduler_module.status()}
    assert jobs[scheduler_module.JOB_TOPOLOGY].last_error is None
    assert jobs[scheduler_module.JOB_TOPOLOGY].last_run_at is not None
    still_warming = await _topology(client, viewer_headers)
    _assert_graph_shape(still_warming)
    assert still_warming["stale"] is True
    assert still_warming["nodes"] == warming["nodes"]

    await apply_report(
        client,
        host,
        agent_headers(host, token),
        sequence=2,
        hostname=HOST_A_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_A}/24"])],
        listening_ports=[_listener(NGINX_PORT, address=ADDRESS_A)],
    )
    await run_job_once("topology")
    recovered = await _topology(client, viewer_headers)

    _assert_graph_shape(recovered)
    assert recovered["stale"] is False
    node = _nodes_by_id(recovered)[host.id]
    assert (node["status"], node["ports"], node["stale"]) == (
        HostStatus.up.value,
        [NGINX_PORT],
        False,
    )
    recovered_jobs = {entry.job: entry for entry in scheduler_module.status()}
    assert recovered_jobs[scheduler_module.JOB_TOPOLOGY].last_error is None


# ------------------------------------------------------------------- access and cold start


async def test_the_endpoint_requires_authentication_and_admits_a_viewer(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    apply_report: Callable[..., Awaitable[dict[str, Any]]],
    viewer_headers: dict[str, str],
    run_job_once: Callable[..., Any],
) -> None:
    """No bearer token is ``401 unauthorized``; a viewer reads the graph (plan 0.7.3)."""
    host, token = await make_host(name=HOST_A_NAME)
    await apply_report(
        client,
        host,
        agent_headers(host, token),
        sequence=1,
        hostname=HOST_A_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_A}/24"])],
        listening_ports=[_listener(NGINX_PORT, address=ADDRESS_A)],
    )
    await run_job_once("topology")

    anonymous = await client.get(TOPOLOGY_PATH)
    assert anonymous.status_code == 401
    assert anonymous.json()["error"]["code"] == "unauthorized"
    assert "nodes" not in anonymous.json()

    response = await client.get(TOPOLOGY_PATH, headers=viewer_headers)
    assert response.status_code == 200
    body = response.json()
    _assert_graph_shape(body)
    assert _nodes_by_id(body) == {
        host.id: {
            "id": host.id,
            "kind": "host",
            "label": HOST_A_NAME,
            "status": HostStatus.up.value,
            "ports": [NGINX_PORT],
            "stale": False,
        }
    }


async def test_a_cold_snapshot_is_built_on_demand_from_the_reported_inventories(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    apply_report: Callable[..., Awaitable[dict[str, Any]]],
    viewer_headers: dict[str, str],
) -> None:
    """The first read after a reset builds the graph, with no worker tick before it."""
    host_a, token_a = await make_host(name=HOST_A_NAME)
    host_b, token_b = await make_host(name=HOST_B_NAME)
    await apply_report(
        client,
        host_a,
        agent_headers(host_a, token_a),
        sequence=1,
        hostname=HOST_A_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_A}/24"])],
        listening_ports=[_listener(NGINX_PORT, address=ADDRESS_A)],
        connections=[
            _connection(
                local=ADDRESS_A,
                local_port=41001,
                remote=ADDRESS_B,
                remote_port=POSTGRES_PORT,
            )
        ],
    )
    await apply_report(
        client,
        host_b,
        agent_headers(host_b, token_b),
        sequence=1,
        hostname=HOST_B_NAME,
        interfaces=[_interface("eth0", [f"{ADDRESS_B}/24"])],
        listening_ports=[_listener(POSTGRES_PORT, address=ADDRESS_B)],
    )

    body = await _topology(client, viewer_headers)

    _assert_graph_shape(body)
    assert body["stale"] is False
    assert sorted(_nodes_by_id(body)) == sorted([host_a.id, host_b.id])
    assert _links_by_pair(body) == {
        (host_a.id, host_b.id): {
            "source": host_a.id,
            "target": host_b.id,
            "ports": [POSTGRES_PORT],
            "established_count": 1,
        }
    }


async def test_an_empty_fleet_answers_an_empty_graph_without_error(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:
    """A fleet that has never reported is an empty graph, not a failure or a 404."""
    body = await _topology(client, viewer_headers)

    _assert_graph_shape(body)
    assert body["nodes"] == []
    assert body["links"] == []
    assert body["stale"] is False


async def test_a_first_build_that_fails_answers_an_empty_stale_graph_never_a_server_error(
    client: httpx.AsyncClient,
    app_instance: FastAPI,
    make_host: Callable[..., Any],
    viewer_headers: dict[str, str],
    db_session: AsyncSession,
) -> None:
    """With no snapshot yet and the host read failing, the answer is empty and stale.

    The empty graph is the only shape there is to send, and it carries the failed build's
    staleness so it can never be mistaken for a fleet with no hosts. Once the read works,
    the next request builds the graph from the rows it can read.
    """
    host, _token = await make_host(name=HOST_A_NAME)
    original = app_instance.dependency_overrides[db_session_module.get_session]

    async def _unavailable_session() -> AsyncIterator[Any]:
        yield _HostsReadUnavailable(db_session)

    app_instance.dependency_overrides[db_session_module.get_session] = _unavailable_session
    try:
        failed = await _topology(client, viewer_headers)
    finally:
        app_instance.dependency_overrides[db_session_module.get_session] = original

    _assert_graph_shape(failed)
    assert failed["nodes"] == []
    assert failed["links"] == []
    assert failed["stale"] is True

    recovered = await _topology(client, viewer_headers)

    _assert_graph_shape(recovered)
    assert recovered["stale"] is False
    assert _nodes_by_id(recovered) == {
        host.id: {
            "id": host.id,
            "kind": "host",
            "label": HOST_A_NAME,
            "status": HostStatus.up.value,
            "ports": [],
            "stale": False,
        }
    }
    assert recovered["links"] == []
