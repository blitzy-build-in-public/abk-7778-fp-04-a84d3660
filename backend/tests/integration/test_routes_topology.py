"""Integration tests for ``app.api.routes_topology`` over the shared fixture layer.

``GET /api/v1/topology`` answers the snapshot ``app.services.topology`` builds from the
inventories ingest caches and the ``hosts`` rows the refresh reads with the five-column
select ``_HOST_SELECT``. Nothing but a real report through ``record_inventory`` followed
by a real refresh against a real ``hosts`` table and a real HTTP request proves that
round trip, so this module asserts the graph the endpoint serves on the wire against the
invariants ``fixtures/topology-expected.json`` publishes: two host nodes carrying their
names, statuses and TCP listening ports, the one inter-host edge the held connection
produces (``ports`` the remote port, ``established_count`` 1, ``source`` and ``target``
the two host node ids), the external leaf with ``status`` null and ``ports`` ``[]``, the
exact ``node_fields`` and ``link_fields`` key sets, and ``?include_external=false``
dropping the external leaf and the link that touches it. It also closes the round trip
the way the 30-second worker does: ``topology.refresh`` over the real schema produces
the same graph the endpoint answers, and ``GET /api/v1/topology`` without a bearer token
is ``401 unauthorized``.

The harness is the shared one in ``tests/conftest.py``: the schema is the one the Alembic
migrations build and it is truncated around every test, the application is
``app.main.create_app`` driven through ``httpx.ASGITransport``, the two hosts come from
``make_host`` and the viewer's bearer header from the real ``create_access_token`` through
``auth_headers``. No InfluxDB is touched: the topology graph is PostgreSQL plus the
in-process inventory cache and nothing else, and that cache is cleared around every test.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from app.db.models import HostStatus
from app.schemas.agent import ConnectionInfo, InterfaceInfo, InventoryBlock, ListeningPort
from app.services import topology

pytestmark = pytest.mark.integration

# The two simulated hosts this suite inserts, named as the fixture fleet is.
HOST_A_NAME = "sim-host-a"
HOST_B_NAME = "sim-host-b"

# Their interface addresses on the compose network, and the single address outside the
# fleet the graph draws as an external leaf.
ADDRESS_A = "10.10.0.5"
ADDRESS_B = "10.10.0.6"
EXTERNAL_ADDRESS = "93.184.216.34"
EXTERNAL_PORT = 443
EXTERNAL_LABEL = f"{EXTERNAL_ADDRESS}:{EXTERNAL_PORT}"
EXTERNAL_NODE_ID = f"external:{EXTERNAL_LABEL}"

# The exact key sets `fixtures/topology-expected.json` publishes as node_fields and
# link_fields, and the response wrapper docs/api.md §Topology declares.
RESPONSE_FIELDS = frozenset({"nodes", "links", "generated_at", "stale"})
NODE_FIELDS = frozenset({"id", "kind", "label", "status", "ports", "stale"})
LINK_FIELDS = frozenset({"source", "target", "ports", "established_count"})

# The path the router serves when mounted under the API prefix.
TOPOLOGY_PATH = "/api/v1/topology"


@pytest.fixture(autouse=True)
def _clean_topology_state() -> Iterator[None]:
    """The topology cache is module state: clear it around every test so nothing leaks."""
    topology.reset_topology()
    yield
    topology.reset_topology()


@pytest.fixture
async def hosts(make_host: Callable[..., Any]) -> AsyncIterator[tuple[str, str]]:
    """The two monitored hosts the fixture fleet reports, as their ids."""
    host_a, _token_a = await make_host(name=HOST_A_NAME, status=HostStatus.up.value)
    host_b, _token_b = await make_host(name=HOST_B_NAME, status=HostStatus.up.value)
    yield host_a.id, host_b.id


# --------------------------------------------------------------------------- fixtures


def _listener(port: int, *, address: str, protocol: str = "tcp") -> ListeningPort:
    return ListeningPort(protocol=protocol, address=address, port=port)


def _connection(
    *,
    local: str,
    local_port: int,
    remote: str,
    remote_port: int,
) -> ConnectionInfo:
    return ConnectionInfo(
        protocol="tcp",
        local_address=local,
        local_port=local_port,
        remote_address=remote,
        remote_port=remote_port,
        state="ESTABLISHED",
    )


def _inventories() -> tuple[InventoryBlock, InventoryBlock]:
    """The fixture fleet's two inventories: one held host-to-host connection, one external.

    ``sim-host-a`` listens on nginx's 8080 and redis's loopback 6379 plus the container's
    UDP resolver 53, which is not a client port; it holds one established TCP connection to
    ``sim-host-b``'s 8080 and one out to an address no host claims. ``sim-host-b`` reports
    the same TCP connection from its own end, so the graph must collapse them into one edge.
    """
    inventory_a = InventoryBlock(
        hostname=HOST_A_NAME,
        interfaces=[InterfaceInfo(name="eth0", addresses=[f"{ADDRESS_A}/24"])],
        listening_ports=[
            _listener(8080, address=ADDRESS_A),
            _listener(6379, address="127.0.0.1"),
            _listener(53, address=ADDRESS_A, protocol="udp"),
        ],
        connections=[
            _connection(
                local=ADDRESS_A,
                local_port=41234,
                remote=ADDRESS_B,
                remote_port=8080,
            ),
            _connection(
                local=ADDRESS_A,
                local_port=41235,
                remote=EXTERNAL_ADDRESS,
                remote_port=EXTERNAL_PORT,
            ),
        ],
    )
    inventory_b = InventoryBlock(
        hostname=HOST_B_NAME,
        interfaces=[InterfaceInfo(name="eth0", addresses=[f"{ADDRESS_B}/24"])],
        listening_ports=[_listener(8080, address=ADDRESS_B)],
        connections=[
            _connection(
                local=ADDRESS_B,
                local_port=8080,
                remote=ADDRESS_A,
                remote_port=41234,
            )
        ],
    )
    return inventory_a, inventory_b


def _record_fleet(host_a_id: str, host_b_id: str) -> None:
    """Record both hosts' inventories the way ingest does for an accepted report."""
    inventory_a, inventory_b = _inventories()
    reported_at = datetime.now(UTC)
    topology.record_inventory(
        host_a_id,
        inventory_a,
        host_name=HOST_A_NAME,
        host_status=HostStatus.up.value,
        last_report_at=reported_at,
        report_interval_seconds=30,
    )
    topology.record_inventory(
        host_b_id,
        inventory_b,
        host_name=HOST_B_NAME,
        host_status=HostStatus.up.value,
        last_report_at=reported_at,
        report_interval_seconds=30,
    )


def _assert_fixture_invariants(body: Mapping[str, Any]) -> None:
    """Check the invariants ``fixtures/topology-expected.json`` publishes for the graph."""
    assert set(body) == RESPONSE_FIELDS
    node_ids = [node["id"] for node in body["nodes"]]
    assert len(node_ids) == len(set(node_ids))
    for node in body["nodes"]:
        assert set(node) == NODE_FIELDS
        if node["kind"] == "host":
            assert node["ports"], "a host node must carry the ports it listens on"
        else:
            assert node["kind"] == "external"
            assert node["status"] is None
            assert node["ports"] == []
    referenced = {link["source"] for link in body["links"]}
    referenced |= {link["target"] for link in body["links"]}
    for node in body["nodes"]:
        if node["kind"] == "external":
            assert node["id"] in referenced
    pairs = [(link["source"], link["target"]) for link in body["links"]]
    assert len(pairs) == len(set(pairs))
    for link in body["links"]:
        assert set(link) == LINK_FIELDS
        assert link["source"] != link["target"]
        assert link["source"] in node_ids
        assert link["target"] in node_ids


def _nodes_by_id(body: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    return {node["id"]: node for node in body["nodes"]}


def _links_by_pair(body: Mapping[str, Any]) -> dict[tuple[str, str], dict[str, Any]]:
    return {(link["source"], link["target"]): link for link in body["links"]}


# --------------------------------------------------------------------------- the route


async def test_the_endpoint_serves_the_host_nodes_the_inter_host_edge_and_the_leaf(
    client: httpx.AsyncClient,
    hosts: tuple[str, str],
    viewer_headers: dict[str, str],
) -> None:
    """The graph the real ``hosts`` table and inventories build reaches the wire intact."""
    host_a_id, host_b_id = hosts
    _record_fleet(host_a_id, host_b_id)

    response = await client.get(TOPOLOGY_PATH, headers=viewer_headers)

    assert response.status_code == 200
    body = response.json()
    _assert_fixture_invariants(body)
    assert body["stale"] is False
    nodes = _nodes_by_id(body)
    assert sorted(nodes) == sorted([host_a_id, host_b_id, EXTERNAL_NODE_ID])
    assert nodes[host_a_id] == {
        "id": host_a_id,
        "kind": "host",
        "label": HOST_A_NAME,
        "status": HostStatus.up.value,
        "ports": [6379, 8080],
        "stale": False,
    }
    assert nodes[host_b_id] == {
        "id": host_b_id,
        "kind": "host",
        "label": HOST_B_NAME,
        "status": HostStatus.up.value,
        "ports": [8080],
        "stale": False,
    }
    assert nodes[EXTERNAL_NODE_ID] == {
        "id": EXTERNAL_NODE_ID,
        "kind": "external",
        "label": EXTERNAL_LABEL,
        "status": None,
        "ports": [],
        "stale": False,
    }
    links = _links_by_pair(body)
    assert len(links) == 2
    assert links[(host_a_id, host_b_id)] == {
        "source": host_a_id,
        "target": host_b_id,
        "ports": [8080],
        "established_count": 1,
    }
    assert links[(host_a_id, EXTERNAL_NODE_ID)] == {
        "source": host_a_id,
        "target": EXTERNAL_NODE_ID,
        "ports": [EXTERNAL_PORT],
        "established_count": 1,
    }


async def test_include_external_false_drops_the_leaf_and_the_link_that_touches_it(
    client: httpx.AsyncClient,
    hosts: tuple[str, str],
    viewer_headers: dict[str, str],
) -> None:
    """The host nodes and their edge stay; the external leaf and its link go."""
    host_a_id, host_b_id = hosts
    _record_fleet(host_a_id, host_b_id)

    response = await client.get(
        TOPOLOGY_PATH,
        params={"include_external": "false"},
        headers=viewer_headers,
    )

    assert response.status_code == 200
    body = response.json()
    _assert_fixture_invariants(body)
    assert sorted(_nodes_by_id(body)) == sorted([host_a_id, host_b_id])
    assert _links_by_pair(body) == {
        (host_a_id, host_b_id): {
            "source": host_a_id,
            "target": host_b_id,
            "ports": [8080],
            "established_count": 1,
        }
    }


async def test_the_worker_refresh_over_the_real_schema_builds_the_graph_the_route_answers(
    client: httpx.AsyncClient,
    db_session: Any,
    hosts: tuple[str, str],
    viewer_headers: dict[str, str],
) -> None:
    """``topology.refresh`` reads the ``hosts`` rows and the endpoint serves what it built."""
    host_a_id, host_b_id = hosts
    _record_fleet(host_a_id, host_b_id)
    await topology.refresh(db_session)
    refreshed = await topology.snapshot(db_session)

    response = await client.get(TOPOLOGY_PATH, headers=viewer_headers)

    assert response.status_code == 200
    body = response.json()
    _assert_fixture_invariants(body)
    assert [node.model_dump(mode="json") for node in refreshed.nodes] == body["nodes"]
    assert [link.model_dump(mode="json") for link in refreshed.links] == body["links"]
    assert datetime.fromisoformat(body["generated_at"]) == refreshed.generated_at
    assert body["stale"] is False


async def test_missing_bearer_token_is_unauthorized(
    client: httpx.AsyncClient, hosts: tuple[str, str]
) -> None:
    """The real ``get_current_user`` refuses a request presenting no bearer token."""
    host_a_id, host_b_id = hosts
    _record_fleet(host_a_id, host_b_id)

    response = await client.get(TOPOLOGY_PATH)

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"
