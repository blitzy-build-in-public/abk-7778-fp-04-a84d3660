"""Acceptance row 1 — the 30-second metric pipeline (plan 0.10.2).

Reviewer action: let the stack run three minutes, then open the fleet overview and one
host's charts. Observable result: three hosts ``up``, each host's report count growing by
about six per three minutes, the measured inter-report delta at 30 s +/-2 s (the host
header's cadence and last-report age), and cpu/mem/disk/net series in the charts.

What is asserted, and from which contract:

* ``GET /api/v1/hosts`` carries the three seeded hosts, their status, the cadence they
  reported (``report_interval_seconds``) and their last-report age.
* ``GET /api/v1/hosts/{id}/metrics?family=cpu&from=-1h`` answers raw resolution, and its
  sample timestamps *are* the report arrivals: the cadence below is measured from them
  rather than read back from the value the stack states about itself, which is the
  evidence plan 0.10.2 asks for in place of trusting the configuration.
* Each of the four families answers series over an hour at raw resolution.
* Negative case: a host whose agent stops is ``down`` with an open ``down`` interval
  within 90 s, and its chart shows a gap — the store holds no sample for the silent
  window — rather than a row of zeros that would read as an idle host.

The seeded fleet runs the ``steady`` scenario and cannot be stopped over HTTP, so the
negative case enrols a host and plays its agent over the public ingest contract (see
``support.ScriptedAgent``): the same endpoint, payload and idempotency key the real agent
uses. The host is deleted when the test ends.
"""

from __future__ import annotations

import itertools
from datetime import datetime, timedelta
from typing import Any

import pytest
from support import (
    REPORT_INTERVAL_SECONDS,
    liveness_bound_seconds,
    parse_iso,
    print_measurement,
    utc_now,
    wait_for,
)

# One stored field of each family the request fixes (plan 0.4.2), so a chart assertion
# names a field the store really carries rather than counting whatever came back.
_FAMILY_FIELD = {
    "cpu": "usage_idle",
    "mem": "used_percent",
    "disk": "used_percent",
    "net": "recv_bps",
}

# 180 s of a 30 s cadence is six samples, with one either side of the window's edges.
_COUNT_LOW, _COUNT_HIGH = 5, 7


def _points_in(points: list[list[Any]], *, seconds: float) -> list[datetime]:
    """Return the sample instants of ``points`` inside the trailing ``seconds`` window."""
    oldest = utc_now() - timedelta(seconds=seconds)
    instants = [parse_iso(point[0]) for point in points]
    return [instant for instant in instants if instant >= oldest]


def _intervals(instants: list[datetime]) -> list[float]:
    """Return the gaps between consecutive sample instants."""
    ordered = sorted(instants)
    return [(later - earlier).total_seconds() for earlier, later in itertools.pairwise(ordered)]


def _cpu_series(admin: Any, host_id: str) -> dict[str, Any]:
    """Return one host's raw cpu response for the last hour."""
    return admin.get(f"/hosts/{host_id}/metrics", params={"family": "cpu", "from": "-1h"})


def _usage_idle_points(payload: dict[str, Any]) -> list[list[Any]]:
    """Return the cpu response's sample pairs, preferring the ``usage_idle`` field."""
    series = payload["series"]
    for entry in series:
        if entry["field"] == "usage_idle":
            return list(entry["points"])
    return list(series[0]["points"]) if series else []


def _host_row(admin: Any, name: str) -> dict[str, Any]:
    """Return one fleet row by host name."""
    for host in admin.get("/hosts"):
        if host["name"] == name:
            return dict(host)
    raise AssertionError(f"GET /api/v1/hosts holds no host named {name!r}")


def _host_status(admin: Any, host_id: str) -> str:
    """Return one host's current status as the host detail reports it."""
    return str(admin.get(f"/hosts/{host_id}")["host"]["status"])


@pytest.fixture(scope="module")
def cpu_points(admin: Any) -> dict[str, list[list[Any]]]:
    """The raw cpu samples of each seeded host, once three minutes of history exist.

    A stack ``make up`` has only just started holds less than the window this row names,
    so the fixture waits for the window to fill instead of asserting against a partial one.
    """

    def filled() -> dict[str, list[list[Any]]]:
        collected: dict[str, list[list[Any]]] = {}
        for name in ("sim-host-a", "sim-host-b", "sim-host-c"):
            row = _host_row(admin, name)
            points = _usage_idle_points(_cpu_series(admin, row["id"]))
            if len(_points_in(points, seconds=180.0)) < _COUNT_LOW:
                return {}
            collected[name] = points
        return collected

    return wait_for(
        filled,
        timeout=240.0,
        interval=10.0,
        what="three minutes of raw cpu samples on every seeded host",
    )


def test_three_seeded_hosts_are_up_and_reporting(admin: Any) -> None:
    """The fleet overview's three hosts are ``up`` and each reported within two intervals."""
    for name in ("sim-host-a", "sim-host-b", "sim-host-c"):
        host = _host_row(admin, name)
        assert host["status"] == "up", f"{name} is {host['status']!r}, not 'up'"
        assert host["last_report_at"], f"{name} has no last_report_at on record"
        age = (utc_now() - parse_iso(host["last_report_at"])).total_seconds()
        print(f"MEASURE {name} last-report age: {age:.1f}s")
        assert age <= 2 * REPORT_INTERVAL_SECONDS, (
            f"{name}'s last report is {age:.0f}s old; an agent reporting every "
            f"{REPORT_INTERVAL_SECONDS}s is at most two intervals behind"
        )
        # The agent jitters every cycle by +/-1 s and reports the interval that cycle
        # actually used (plan 0.4.2), which the backend stores and the host header
        # shows as measured drift, so the stored figure is one of 29, 30 or 31 for a
        # configured 30 s cadence — never a constant. The row's own tolerance for the
        # cadence is 30 s +/-2 s.
        cadence = host["report_interval_seconds"]
        assert REPORT_INTERVAL_SECONDS - 1 <= cadence <= REPORT_INTERVAL_SECONDS + 1, (
            f"{name} reports a {cadence}s cadence; the request fixes "
            f"{REPORT_INTERVAL_SECONDS}s with +/-1s jitter, so the interval the agent "
            f"used sits in [{REPORT_INTERVAL_SECONDS - 1}, {REPORT_INTERVAL_SECONDS + 1}]"
        )
        print(f"MEASURE {name} reported cadence: {cadence}s of {REPORT_INTERVAL_SECONDS}s")


def test_measured_report_interval_is_thirty_seconds(
    cpu_points: dict[str, list[list[Any]]],
) -> None:
    """Each host's sample timestamps sit 30 s apart, measured rather than configured."""
    for name, points in cpu_points.items():
        gaps = _intervals(_points_in(points, seconds=900.0))
        assert len(gaps) >= 4, f"{name} has only {len(gaps)} comparable intervals to measure"
        mean, p95 = print_measurement(
            f"{name} inter-report delta",
            gaps,
            bound=f"{REPORT_INTERVAL_SECONDS}s +/-2s mean, p95 <= 35s",
        )
        assert REPORT_INTERVAL_SECONDS - 2.0 <= mean <= REPORT_INTERVAL_SECONDS + 2.0, (
            f"{name}'s measured report interval averages {mean:.2f}s, outside the "
            f"{REPORT_INTERVAL_SECONDS}s +/-2s the row asserts"
        )
        assert p95 <= REPORT_INTERVAL_SECONDS + 5.0, (
            f"{name}'s p95 report interval is {p95:.2f}s; a 30 s cadence that misses one "
            "tick must still answer within 35 s"
        )


def test_six_reports_arrive_per_three_minutes(
    cpu_points: dict[str, list[list[Any]]],
) -> None:
    """Each host stores about six samples in the trailing three minutes."""
    for name, points in cpu_points.items():
        recent = _points_in(points, seconds=180.0)
        print(f"MEASURE {name} samples in the last 180s: {len(recent)}")
        assert _COUNT_LOW <= len(recent) <= _COUNT_HIGH, (
            f"{name} stored {len(recent)} samples in the last three minutes; a "
            f"{REPORT_INTERVAL_SECONDS}s cadence produces about six"
        )


def test_charts_answer_each_metric_family(admin: Any) -> None:
    """A one-hour window answers raw series for cpu, mem, disk and net."""
    host = _host_row(admin, "sim-host-a")
    for family, field in _FAMILY_FIELD.items():
        payload = admin.get(
            f"/hosts/{host['id']}/metrics", params={"family": family, "from": "-1h"}
        )
        assert payload["resolution"] == "raw", (
            f"a one-hour window answered resolution {payload['resolution']!r}; the "
            "resolution rule reads raw up to six hours"
        )
        assert payload["series"], f"{family} answered no series for a host that reports"
        fields = {entry["field"] for entry in payload["series"]}
        assert field in fields, f"{family} answered {sorted(fields)}, none of them {field!r}"
        for entry in payload["series"]:
            assert entry["points"], f"{family} series {entry['field']!r} carries no points"
            assert all(
                isinstance(point[0], str) and isinstance(point[1], (int, float))
                for point in entry["points"]
            ), f"{family} series {entry['field']!r} carries a point that is not [ts, number]"


def test_stopped_agent_goes_down_with_an_open_interval(admin: Any, scripted_host: Any) -> None:
    """A host that stops reporting is ``down`` within 90 s and its chart has a gap.

    The negative case of row 1: silence is drawn as a gap — the store holds no sample for
    the silent window — and the host carries an open ``down`` interval rather than a run
    of zeros.
    """
    agent = scripted_host("e2e-ingest")
    agent.report(cpu_total=24.0, hostname=agent.name)

    wait_for(
        lambda: _host_status(admin, agent.host_id) == "up",
        timeout=30.0,
        what=f"{agent.name} to come up on its first accepted report",
    )
    last_report = parse_iso(str(admin.get(f"/hosts/{agent.host_id}")["host"]["last_report_at"]))

    bound = liveness_bound_seconds()
    print(f"MEASURE {agent.name} silence bound: {bound:.0f}s (3 intervals + sweep ticks)")
    wait_for(
        lambda: _host_status(admin, agent.host_id) == "down",
        timeout=bound,
        interval=2.0,
        what=f"{agent.name} to be marked down after its agent stopped reporting",
    )
    observed = (utc_now() - last_report).total_seconds()
    print(f"MEASURE {agent.name} marked down {observed:.0f}s after its last report")
    assert observed <= bound, f"{agent.name} went down {observed:.0f}s after its last report"

    uptime = admin.get("/uptime", params={"host_id": agent.host_id, "from": "-1h"})
    open_down = [
        interval
        for interval in uptime["intervals"]
        if interval["status"] == "down" and interval["ended_at"] is None
    ]
    assert open_down, (
        f"{agent.name} is down but GET /api/v1/uptime holds no open down interval: "
        f"{uptime['intervals']}"
    )
    assert uptime["totals"]["down_seconds"] > 0, (
        f"the downtime total stayed at {uptime['totals']['down_seconds']} after the down "
        "interval opened"
    )

    series = _usage_idle_points(_cpu_series(admin, agent.host_id))
    assert series, f"{agent.name} reported nothing that reached the store"
    newest = parse_iso(series[-1][0])
    silence = (utc_now() - newest).total_seconds()
    print(f"MEASURE {agent.name} chart gap: {silence:.0f}s since its newest sample")
    assert newest <= last_report + timedelta(seconds=REPORT_INTERVAL_SECONDS), (
        "a sample landed after the agent stopped reporting"
    )
    assert silence >= 3 * REPORT_INTERVAL_SECONDS, (
        f"the newest sample is only {silence:.0f}s old, so the chart cannot be showing the "
        "silence the host spent going down"
    )
