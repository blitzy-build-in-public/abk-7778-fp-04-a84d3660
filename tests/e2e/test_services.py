"""Acceptance row 5 — automatic service discovery with health checks (plan 0.10.2).

Reviewer action: open Host -> Services on a host running nginx and redis, then stop
redis. Observable result: nginx and redis are both listed with their signature, display
name, process name, listening ports and ``ok`` — ``unit`` is ``null`` because the simulated
host has no systemd (plan 0.10.1), while a systemd host's unit name is covered by the unit
tests.
Stopping redis flips its health to ``down`` within one interval, appends a health event,
and its port disappears from the host's open ports.

The negative the row names: a host with no recognised service answers an empty list with
an explicit message rather than an error.

Redis is a process inside the simulated host's container, which no HTTP call can stop, so
the stop is played through the public ingest contract on a host this module enrols: its
report carries the ``services`` signal and the listening ports the agent reports, first
with redis healthy and then with it gone. Everything asserted afterwards is the
control plane's own: ``GET /api/v1/services``, ``GET /api/v1/services/{id}/health`` and
the host node of ``GET /api/v1/topology``. The enrolled host is deleted when the test ends.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from support import REPORT_INTERVAL_SECONDS, SEEDED_HOSTS, wait_for

# The two services the simulated host runs (plan 0.10.1) and the ports they listen on:
# nginx on 8080 from deploy/simhost/nginx.conf, redis-server on 6379.
EXPECTED_SERVICES = {"nginx": 8080, "redis": 6379}

# The process name discovery resolves for each signature: nginx's own process name, and
# redis-server as the Debian package names redis's process.
EXPECTED_PROCESSES = {"nginx": "nginx", "redis": "redis-server"}

# The topology snapshot is rebuilt every 30 s (plan 0.7.4), so a port that stopped being
# reported takes at most one refresh to disappear; the bound allows two.
TOPOLOGY_REFRESH_BOUND_SECONDS = 75.0

# Health events are written only on a status change, so a simulated host whose nginx has
# stayed ``ok`` since it was first seen records nothing at all while it stays that way: a
# stack resumed from volumes more than a day old holds no transition inside a fixed
# look-back, and the service's history begins at the instant it was first seen. That
# instant is read from the service row and reached back past by this margin, so the
# transitions the health endpoint answers do not depend on when the stack last started.
HEALTH_HISTORY_MARGIN_SECONDS = 1.0


def _history_start(first_seen_at: str) -> str:
    """Return the ISO instant just before a service was first seen."""
    seen = datetime.fromisoformat(first_seen_at)
    return (seen - timedelta(seconds=HEALTH_HISTORY_MARGIN_SECONDS)).isoformat()


def _services(admin: Any, host_id: str | None = None) -> list[dict[str, Any]]:
    """Return the discovered services, optionally for one host."""
    params = {"host_id": host_id} if host_id is not None else None
    return [dict(entry) for entry in admin.get("/services", params=params)]


def _by_signature(entries: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Index one host's discovered services by signature."""
    return {str(entry["service"]["signature"]): entry for entry in entries}


def _seeded_host(api: Any, name: str) -> dict[str, Any]:
    """Return the named seeded host's fleet row."""
    for host in api.get("/hosts"):
        if host["name"] == name:
            return dict(host)
    raise AssertionError(f"GET /api/v1/hosts holds no host named {name!r}")


def test_nginx_and_redis_are_discovered_with_ports_and_health(admin: Any) -> None:
    """Every simulated host reports nginx and redis with their process, ports and health."""
    for name in SEEDED_HOSTS:
        host = _seeded_host(admin, name)
        found = _by_signature(_services(admin, host["id"]))
        for signature, port in EXPECTED_SERVICES.items():
            assert signature in found, (
                f"{name} has no discovered {signature} service; GET /api/v1/services answered "
                f"{sorted(found)}"
            )
            entry = found[signature]
            service = entry["service"]
            assert service["display_name"], f"{signature} carries no display name"
            assert service.get("process") == EXPECTED_PROCESSES[signature], (
                f"{signature} on {name} reports process {service.get('process')!r}, not "
                f"{EXPECTED_PROCESSES[signature]!r}"
            )
            assert service["unit"] is None, (
                f"{signature} on {name} carries unit {service['unit']!r}; the simulated host "
                "has no systemd, so its services are discovered from processes and ports"
            )
            assert port in service["ports"], (
                f"{signature} on {name} lists ports {service['ports']}, not {port}"
            )
            assert entry["status"] == "ok", (
                f"{signature} on {name} reports status {entry['status']!r}, not 'ok'"
            )
            assert entry["last_check"], f"{signature} on {name} carries no last_check instant"


def test_service_health_history_answers_events(admin: Any) -> None:
    """A discovered service's health endpoint answers the transitions it recorded."""
    host = _seeded_host(admin, "sim-host-a")
    found = _by_signature(_services(admin, host["id"]))
    entry = found.get("nginx") or next(iter(found.values()), None)
    assert entry is not None, "sim-host-a reported no services at all"
    service = entry["service"]
    service_id = int(service["id"])
    payload = admin.get(
        f"/services/{service_id}/health", params={"from": _history_start(service["first_seen_at"])}
    )
    events = payload["events"]
    assert events, (
        f"service {service_id} has no health event since it was first seen at "
        f"{service['first_seen_at']!r}"
    )
    for event in events:
        assert event["status"] in ("ok", "degraded", "down", "unknown"), (
            f"a health event carries status {event['status']!r}"
        )
        assert event["created_at"], "a health event carries no created_at"
    assert events[-1]["status"] == entry["status"], (
        f"the newest health event {events[-1]['status']!r} disagrees with the listing's "
        f"{entry['status']!r}; the history is ordered oldest first"
    )


def test_a_service_that_disappears_goes_down_and_loses_its_port(
    admin: Any, scripted_host: Any
) -> None:
    """Stopping redis flips health to ``down``, appends an event and drops the port."""
    agent = scripted_host("e2e-services")
    healthy = [
        {
            "signature": "redis",
            "state": "active",
            "ports": [EXPECTED_SERVICES["redis"]],
            "checks": [{"name": "tcp", "status": "ok", "latency_ms": 2}],
        }
    ]
    agent.report(
        hostname=agent.name,
        services=healthy,
        listening_ports=[EXPECTED_SERVICES["redis"]],
    )
    discovered = wait_for(
        lambda: _by_signature(_services(admin, agent.host_id)).get("redis"),
        timeout=20.0,
        what=f"{agent.name} to report redis as a discovered service",
    )
    assert discovered["status"] == "ok", (
        f"the healthy report answered status {discovered['status']!r}"
    )
    service_id = int(discovered["service"]["id"])

    stopped = [
        {
            "signature": "redis",
            "state": "inactive",
            "ports": [],
            "checks": [{"name": "tcp", "status": "down", "detail": "connection refused"}],
        }
    ]
    agent.report(hostname=agent.name, services=stopped, listening_ports=[])
    down = wait_for(
        lambda: [
            entry
            for entry in _services(admin, agent.host_id)
            if entry["service"]["signature"] == "redis" and entry["status"] == "down"
        ],
        timeout=REPORT_INTERVAL_SECONDS + 15.0,
        interval=2.0,
        what="redis to flip to down within one report interval of the report that lost it",
    )
    assert down, "the service that stopped reporting never went down"

    events = admin.get(f"/services/{service_id}/health", params={"from": "-1h"})["events"]
    statuses = [event["status"] for event in events]
    assert "down" in statuses, f"the health history holds no down transition: {statuses}"
    assert statuses[-1] == "down", f"the newest health event is {statuses[-1]!r}: {statuses}"
    assert len(events) >= 2, (
        f"one transition should be recorded per status change; the history holds {statuses}"
    )

    def port_gone() -> bool:
        snapshot = admin.get("/topology")
        for node in snapshot["nodes"]:
            if node["kind"] == "host" and node["label"] == agent.name:
                return EXPECTED_SERVICES["redis"] not in node["ports"]
        return False

    assert wait_for(
        port_gone,
        timeout=TOPOLOGY_REFRESH_BOUND_SECONDS,
        interval=3.0,
        what=f"redis's port to disappear from {agent.name}'s topology node",
    ), "the host node kept the port of the service that stopped"


def test_host_with_no_recognised_service_answers_an_empty_list(
    admin: Any, scripted_host: Any
) -> None:
    """A host that runs nothing recognised answers ``[]``, not an error."""
    agent = scripted_host("e2e-noservices")
    agent.report(hostname=agent.name, services=[], listening_ports=[])
    payload = _services(admin, agent.host_id)
    assert payload == [], (
        f"a host reporting no service answered {payload!r}; the contract is an empty list"
    )
    exchange = admin.call("GET", "/services", params={"host_id": agent.host_id})
    assert exchange.status == 200, (
        f"GET /api/v1/services answered {exchange.status} for a host with no services: "
        f"{exchange.body!r}"
    )
