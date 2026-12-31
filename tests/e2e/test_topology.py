"""Acceptance row 8 — the auto-discovered topology map (plan 0.10.2), with row 5's services.

Reviewer action: open Topology. Observable result: three host nodes, one inter-host edge
matching ``fixtures/topology-expected.json``, each host's open ports listed, external
leaves for outbound connections, and ``GET /api/v1/topology`` comparable with the fixture
field by field, ignoring ``generated_at``.

The negative cases the row names: killing the connection removes the edge on the next 30 s
refresh, and a host that stopped reporting is drawn as ``down`` and keeps its last known
ports with a staleness marker.

How the fixture is compared. ``fixtures/topology-expected.json`` is read with the standard
library only and states the wire shape itself: nodes are ``{id, kind, label, status, ports,
stale}`` matched on ``label`` (the host name ``GET /api/v1/hosts`` reports), links are
``{source, target, ports, established_count}`` whose endpoints are node ids, and the
invariants name the exact key sets, the per-host port set equality, the external-leaf
shape and four forbidden cases. ULID ids are minted by the seed job, so the fixture never
states them and neither does this module.

Readings taken where the row cannot be carried literally
--------------------------------------------------------
* **A port carries no protocol and no socket address on the wire.** ``TopologyNode.ports``
  is a list of port numbers: the snapshot drops UDP listeners while it is built (Docker's
  embedded resolver on 127.0.0.11:53 inside every container) and a port bound to the
  canonical loopback — redis on 127.0.0.1:6379 — reads exactly like one bound to every
  address — nginx on 8080. The port *set* is therefore what is compared, and the bind
  class the fixture records as context is printed as a reading rather than asserted.
* **A topology host node names no process.** ``ServiceRead`` is ``{id, signature,
  display_name, unit, first_seen_at, last_seen_at, status, ports, process}``, while the
  host node carries ports alone, so the two are tied by their ports: the ports on the
  listing are the evidence of what the process listens on, and the host node's ports are
  the same agent inventory read the other way.
* **Row 5's remaining assertions live in** ``tests/e2e/test_services.py``: the listing with
  ``unit: null`` and ``status: ok``, the transition to ``down`` with the health event it
  appends and the port it drops, and the empty-list negative. Row 5's evidence names this
  module for the services assertion, so
  :func:`test_discovered_service_ports_are_the_ports_its_host_node_lists` ties the two
  together: the ports a discovered service holds are the ports its host node exposes.

The connection-kill case cannot reach into a simulated host's network namespace, so it is
played over the public ingest contract on two hosts this module enrols: both report an
address on the documentation range ``203.0.113.0/24`` — an address no Docker network hands
out — the first reports an established connection to the second, and then stops reporting
it. The edge appears and disappears in the API's own snapshot, which is the behaviour the
row asserts. Both hosts are deleted when the test ends.

Timing. The snapshot is rebuilt every 30 s and the liveness sweep ticks every 15 s (plan
0.7.4), so every wait below is polled and its observed duration printed on a ``MEASURE``
line beside the bound it was given: plan 0.10.2 records the measurement instead of
restating the cadence.
"""

from __future__ import annotations

import time
from typing import Any

from support import (
    DOWN_AFTER_INTERVALS,
    REPORT_INTERVAL_SECONDS,
    TOPOLOGY_EXPECTED,
    parse_iso,
    read_json,
    utc_now,
    wait_for,
)

# The snapshot is rebuilt every 30 s (plan 0.7.4); three cadences is when it reports
# itself stale, so a wait for the graph to settle covers two rebuilds with margin.
REFRESH_BOUND_SECONDS = 90.0

# Two addresses on TEST-NET-3: documentation space, so neither can collide with a
# container address of the composed stack and be attributed to the wrong host.
EDGE_CLIENT_ADDRESS = "203.0.113.10/24"
EDGE_SERVER_ADDRESS = "203.0.113.11/24"
EDGE_PORT = 8080

# A port the stale-host case reports: nothing else on the stack listens on it.
STALE_HOST_PORT = 9100

# When a host is drawn stale: three report intervals after its last report, the same
# silence the liveness sweep marks it down at (plan 0.4.6).
STALE_AFTER_SECONDS = DOWN_AFTER_INTERVALS * REPORT_INTERVAL_SECONDS


def _snapshot(admin: Any) -> dict[str, Any]:
    """Return the topology snapshot, external leaves included."""
    return dict(admin.get("/topology", params={"include_external": "true"}))


def _host_nodes(snapshot: dict[str, Any]) -> list[dict[str, Any]]:
    """Return the snapshot's host nodes."""
    return [node for node in snapshot["nodes"] if node["kind"] == "host"]


def _host_labels(snapshot: dict[str, Any]) -> set[str]:
    """Return the labels of the snapshot's host nodes."""
    return {str(node["label"]) for node in _host_nodes(snapshot)}


def _node_by_label(snapshot: dict[str, Any], label: str) -> dict[str, Any] | None:
    """Return the node carrying ``label``, or ``None``."""
    for node in snapshot["nodes"]:
        if node["label"] == label:
            return dict(node)
    return None


def _expected_fixture() -> dict[str, Any]:
    """Read fixtures/topology-expected.json with the standard library only."""
    return dict(read_json(TOPOLOGY_EXPECTED))


def test_topology_matches_the_expected_fixture(admin: Any) -> None:
    """``GET /api/v1/topology`` answers the nodes, edge and ports the fixture states."""
    expected = _expected_fixture()
    invariants = expected["invariants"]
    node_fields = set(invariants["node_fields"])
    link_fields = set(invariants["link_fields"])
    expected_hosts = [node for node in expected["expected_nodes"] if node["kind"] == "host"]
    expected_labels = {node["label"] for node in expected_hosts}

    # A deleted host leaves the graph on the next refresh, so the comparison waits for
    # the snapshot to settle on the three seeded hosts rather than failing on the lag.
    def settled() -> dict[str, Any] | None:
        snapshot = _snapshot(admin)
        return snapshot if _host_labels(snapshot) == expected_labels else None

    started = time.monotonic()
    snapshot = wait_for(
        settled,
        timeout=REFRESH_BOUND_SECONDS,
        interval=5.0,
        what=f"the topology snapshot to hold exactly {sorted(expected_labels)} as host nodes",
    )
    print(
        f"MEASURE the snapshot settled on {sorted(expected_labels)} in "
        f"{time.monotonic() - started:.1f}s (bound {REFRESH_BOUND_SECONDS:.0f}s)"
    )

    assert snapshot["stale"] is False, "the snapshot reports itself stale"
    assert snapshot["generated_at"], "the snapshot carries no generated_at"
    assert set(snapshot) == {"nodes", "links", "generated_at", "stale"}, (
        f"the response wrapper carries {sorted(snapshot)}"
    )

    host_nodes = _host_nodes(snapshot)
    assert len(host_nodes) == invariants["host_node_count"], (
        f"the snapshot holds {len(host_nodes)} host nodes, the fixture expects "
        f"{invariants['host_node_count']}"
    )
    for node in snapshot["nodes"]:
        assert set(node) == node_fields, (
            f"node {node.get('label')!r} carries keys {sorted(node)}, the fixture fixes "
            f"{sorted(node_fields)}"
        )
    for link in snapshot["links"]:
        assert set(link) == link_fields, (
            f"link {link!r} carries keys {sorted(link)}, the fixture fixes {sorted(link_fields)}"
        )

    by_label = {str(node["label"]): node for node in host_nodes}
    for wanted in expected_hosts:
        node = by_label.get(wanted["label"])
        assert node is not None, f"the snapshot holds no host node labelled {wanted['label']!r}"
        assert node["kind"] == wanted["kind"]
        assert node["status"] == wanted["status"], (
            f"{wanted['label']} is drawn {node['status']!r}, the fixture expects "
            f"{wanted['status']!r}"
        )
        assert node["stale"] is wanted["stale"], f"{wanted['label']} carries stale={node['stale']}"
        assert set(node["ports"]) == set(wanted["ports"]), (
            f"{wanted['label']} exposes ports {sorted(node['ports'])}; the fixture expects the "
            f"TCP set {sorted(wanted['ports'])}"
        )
        assert node["id"], f"{wanted['label']} carries no node id"

    # --- links: resolve each endpoint id to the label of the node it names -------------
    labels_by_id = {str(node["id"]): str(node["label"]) for node in snapshot["nodes"]}
    resolved: list[tuple[str, str, dict[str, Any]]] = []
    for link in snapshot["links"]:
        assert link["source"] in labels_by_id, f"a link starts at unknown node {link['source']!r}"
        assert link["target"] in labels_by_id, f"a link ends at unknown node {link['target']!r}"
        resolved.append((labels_by_id[link["source"]], labels_by_id[link["target"]], link))

    host_to_host = [
        (source, target, link)
        for source, target, link in resolved
        if source in expected_labels and target in expected_labels
    ]
    assert len(host_to_host) == invariants["host_to_host_link_count"], (
        f"the snapshot holds {len(host_to_host)} host-to-host links, the fixture expects "
        f"{invariants['host_to_host_link_count']}: "
        f"{[(source, target, link['ports']) for source, target, link in host_to_host]}"
    )
    for wanted in expected["expected_links"]:
        matching = [
            link
            for source, target, link in host_to_host
            if source == wanted["source"] and target == wanted["target"]
        ]
        assert matching, (
            f"no link runs {wanted['source']} -> {wanted['target']}; the graph has "
            f"{[(source, target) for source, target, _link in host_to_host]}"
        )
        link = matching[0]
        assert link["ports"] == wanted["ports"], (
            f"the {wanted['source']} -> {wanted['target']} edge carries ports {link['ports']}, "
            f"the fixture expects {wanted['ports']}"
        )
        assert link["established_count"] == wanted["established_count"], (
            f"the {wanted['source']} -> {wanted['target']} edge collapses "
            f"{link['established_count']} connection(s), the fixture expects "
            f"{wanted['established_count']}"
        )

    # --- external leaves: shape only, because compose assigns their addresses ----------
    external_rules = invariants["external_nodes"]
    externals = [node for node in snapshot["nodes"] if node["kind"] == "external"]
    assert len(externals) >= external_rules["minimum_count"], (
        f"the snapshot holds {len(externals)} external leaves, the fixture requires at least "
        f"{external_rules['minimum_count']}"
    )
    for node in externals:
        assert node["ports"] == [], f"external leaf {node['label']!r} exposes ports {node['ports']}"
        assert node["status"] is None, (
            f"external leaf {node['label']!r} carries host detail: status {node['status']!r}"
        )
        assert node["stale"] is False, f"external leaf {node['label']!r} carries stale=true"
        assert node["id"].startswith("external:"), (
            f"external leaf {node['label']!r} carries id {node['id']!r}"
        )
        touching = [
            link for link in snapshot["links"] if node["id"] in (link["source"], link["target"])
        ]
        assert len(touching) >= external_rules["min_links_per_external_node"], (
            f"external leaf {node['label']!r} takes part in {len(touching)} link(s), the "
            f"fixture requires {external_rules['min_links_per_external_node']}"
        )

    # --- the four forbidden shapes ----------------------------------------------------
    pairs = [(link["source"], link["target"]) for link in snapshot["links"]]
    assert all(source != target for source, target in pairs), f"a self-link is drawn: {pairs}"
    assert len(pairs) == len(set(pairs)), f"two links join the same nodes: {pairs}"
    labels = [node["label"] for node in host_nodes]
    assert len(labels) == len(set(labels)), f"two host nodes share a label: {labels}"
    assert all(node["ports"] for node in host_nodes), (
        "a host node exposes no port: "
        f"{[node['label'] for node in host_nodes if not node['ports']]}"
    )

    print(
        f"MEASURE topology: {len(host_nodes)} host nodes, {len(externals)} external leaves, "
        f"{len(snapshot['links'])} links"
    )
    expected_ports = {node["label"]: sorted(node["ports"]) for node in expected_hosts}
    print(
        "NOTE ports are bare numbers on the wire — no protocol and no socket address — so "
        f"the compared set per host is {expected_ports} and the fixture's bind class (nginx "
        "on every address, redis on loopback) is simulator context this response cannot "
        "carry back, recorded as a note in fixtures/topology-expected.json rather than "
        "asserted here"
    )


def test_discovered_service_ports_are_the_ports_its_host_node_lists(admin: Any) -> None:
    """Row 5's services evidence in this module: a service's ports are its host's open ports."""
    host = next(entry for entry in admin.get("/hosts") if entry["name"] == "sim-host-a")
    services = admin.get("/services", params={"host_id": host["id"]})
    assert services, "sim-host-a reports no discovered service"

    started = time.monotonic()
    snapshot = wait_for(
        lambda: (
            node if (node := _node_by_label(_snapshot(admin), "sim-host-a")) is not None else None
        ),
        timeout=REFRESH_BOUND_SECONDS,
        interval=5.0,
        what="sim-host-a's topology node to be present",
    )
    print(f"MEASURE sim-host-a's node was present in {time.monotonic() - started:.1f}s")
    node_ports = {int(port) for port in snapshot["ports"]}
    for entry in services:
        service = entry["service"]
        for port in service["ports"]:
            assert int(port) in node_ports, (
                f"the {service['signature']} service holds port {port}, which is not among "
                f"the host node's ports {sorted(node_ports)}"
            )
    print(
        f"MEASURE sim-host-a node ports {sorted(node_ports)} cover the discovered "
        f"services' ports {[entry['service']['ports'] for entry in services]}"
    )


def test_an_established_connection_is_an_edge_until_the_host_stops_reporting_it(
    admin: Any, scripted_host: Any
) -> None:
    """An edge appears for an established connection and disappears once it is gone."""
    client = scripted_host("e2e-edge-client")
    server = scripted_host("e2e-edge-server")

    server.report(
        hostname=server.name,
        interfaces=[{"name": "eth0", "addresses": [EDGE_SERVER_ADDRESS], "up": True}],
        listening_ports=[EDGE_PORT],
    )
    client.report(
        hostname=client.name,
        interfaces=[{"name": "eth0", "addresses": [EDGE_CLIENT_ADDRESS], "up": True}],
        listening_ports=[],
        connections=[
            {
                "protocol": "tcp",
                "local_address": EDGE_CLIENT_ADDRESS.split("/")[0],
                "local_port": 41000,
                "remote_address": EDGE_SERVER_ADDRESS.split("/")[0],
                "remote_port": EDGE_PORT,
                "state": "ESTABLISHED",
            }
        ],
    )

    def edge_between(labels: tuple[str, str]) -> dict[str, Any] | None:
        snapshot = _snapshot(admin)
        by_id = {str(node["id"]): str(node["label"]) for node in snapshot["nodes"]}
        for link in snapshot["links"]:
            pair = (by_id.get(str(link["source"])), by_id.get(str(link["target"])))
            if pair == labels:
                return dict(link)
        return None

    started = time.monotonic()
    link = wait_for(
        lambda: edge_between((client.name, server.name)),
        timeout=REFRESH_BOUND_SECONDS,
        interval=4.0,
        what=f"an edge from {client.name} to {server.name}",
    )
    print(
        f"MEASURE the {client.name} -> {server.name} edge appeared in "
        f"{time.monotonic() - started:.1f}s (bound {REFRESH_BOUND_SECONDS:.0f}s), ports "
        f"{link['ports']}, established_count {link['established_count']}"
    )
    assert EDGE_PORT in link["ports"], (
        f"the edge carries ports {link['ports']}, not the listening {EDGE_PORT}"
    )
    assert link["established_count"] == 1, (
        f"one connection should collapse to established_count 1, not {link['established_count']}"
    )

    client.report(
        hostname=client.name,
        interfaces=[{"name": "eth0", "addresses": [EDGE_CLIENT_ADDRESS], "up": True}],
        listening_ports=[],
        connections=[],
    )
    started = time.monotonic()
    assert wait_for(
        lambda: edge_between((client.name, server.name)) is None,
        timeout=REFRESH_BOUND_SECONDS,
        interval=4.0,
        what="the edge to disappear once the connection is no longer reported",
    ), f"the edge survived the connection closing: {edge_between((client.name, server.name))!r}"
    print(
        f"MEASURE the edge was withdrawn in {time.monotonic() - started:.1f}s "
        f"(bound {REFRESH_BOUND_SECONDS:.0f}s); links now "
        f"{len(_snapshot(admin)['links'])}"
    )


def test_a_host_that_stopped_reporting_stays_down_with_its_ports(
    admin: Any, scripted_host: Any
) -> None:
    """A silent host is drawn ``down`` and stale, keeping the ports it last reported."""
    agent = scripted_host("e2e-stale-host")
    agent.report(hostname=agent.name, listening_ports=[STALE_HOST_PORT])

    started = time.monotonic()
    node = wait_for(
        lambda: (
            node
            if (node := _node_by_label(_snapshot(admin), agent.name)) is not None
            and STALE_HOST_PORT in node["ports"]
            else None
        ),
        timeout=REFRESH_BOUND_SECONDS,
        interval=4.0,
        what=f"{agent.name}'s node to carry port {STALE_HOST_PORT}",
    )
    print(
        f"MEASURE {agent.name}'s node carried port {STALE_HOST_PORT} in "
        f"{time.monotonic() - started:.1f}s"
    )
    assert node["status"] == "up", f"a reporting host is drawn {node['status']!r}"
    assert node["stale"] is False, "a reporting host is drawn stale"

    last_report = parse_iso(str(admin.get(f"/hosts/{agent.host_id}")["host"]["last_report_at"]))
    bound = STALE_AFTER_SECONDS + REFRESH_BOUND_SECONDS
    started = time.monotonic()
    stale_node = wait_for(
        lambda: (
            node
            if (node := _node_by_label(_snapshot(admin), agent.name)) is not None
            and node["status"] == "down"
            and node["stale"] is True
            else None
        ),
        timeout=bound,
        interval=5.0,
        what=f"{agent.name} to be drawn down and stale once its agent stopped reporting",
    )
    silence = (utc_now() - last_report).total_seconds()
    assert STALE_HOST_PORT in stale_node["ports"], (
        f"the silent host lost its last known port: {stale_node['ports']}"
    )
    print(
        f"MEASURE {agent.name} drawn down and stale {silence:.0f}s after its last report "
        f"(bound {bound:.0f}s = {STALE_AFTER_SECONDS}s of silence plus one "
        f"{REFRESH_BOUND_SECONDS:.0f}s refresh allowance; polled for "
        f"{time.monotonic() - started:.0f}s), keeping ports {stale_node['ports']}"
    )
    assert silence <= bound, (
        f"{agent.name} was drawn down and stale {silence:.0f}s after its last report, past "
        f"the {bound:.0f}s bound"
    )
