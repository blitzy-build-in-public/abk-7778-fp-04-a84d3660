"""Acceptance row 9 — uptime tracking with SLA reports and an incident timeline (plan 0.10.2).

Reviewer action: stop one simulated agent for two minutes, restart it, then open Uptime &
SLA for the last hour. Observable result: status ``down`` with an open interval, then
``up`` when reports resume; the SLA report shows the downtime minutes, one incident,
availability below 100 %, and the incident in the timeline with its start and end.

The negatives the row names: a window containing no downtime reports 100 % with zero
incidents, and a host with a silenced alert still counts its downtime in the SLA figure.

Stopping a simulated host's agent is a container action rather than an HTTP call, so this
module enrols a host and stops reporting for it over the public ingest contract: silence
of three report intervals is exactly what the liveness sweep declares a host down at
(plan 0.7.4), and one accepted report afterwards closes the interval. The intervals, the
SLA figures and the incident rows asserted below are the control plane's own, read from
``GET /api/v1/uptime``, ``GET /api/v1/reports/sla`` and ``GET /api/v1/incidents``. Every
host the module enrols is deleted when its test ends.

The two-minute silence the row names is the time the down interval needs to be worth two
minutes of downtime; the bound the test waits for is derived from the liveness cadence
(three intervals plus the sweep's own tick), not from a literal.
"""

from __future__ import annotations

import time
from datetime import timedelta
from typing import Any

from support import (
    iso,
    liveness_bound_seconds,
    parse_iso,
    utc_now,
    wait_for,
)

# The availability target the row's report is judged against.
SLA_TARGET = 99.9

# The downtime the row wants to see in the report: two minutes of silence, less the
# margin the liveness sweep needs to notice it first.
MINIMUM_DOWNTIME_SECONDS = 60.0


def _uptime(admin: Any, host_id: str) -> dict[str, Any]:
    """Return one host's availability intervals and totals over the last hour."""
    return dict(admin.get("/uptime", params={"host_id": host_id, "from": "-1h"}))


def _sla(admin: Any, host_id: str, *, start: str = "-1h", end: str | None = None) -> dict[str, Any]:
    """Return the SLA report for one host over a window."""
    params: dict[str, Any] = {"from": start, "target": SLA_TARGET, "host_ids": [host_id]}
    if end is not None:
        params["to"] = end
    return dict(admin.get("/reports/sla", params=params))


def _host_sla(report: dict[str, Any], host_id: str) -> dict[str, Any]:
    """Return one host's row of an SLA report."""
    for row in report["per_host"]:
        if row["host_id"] == host_id:
            return dict(row)
    raise AssertionError(
        f"the SLA report holds no row for {host_id}: "
        f"{[row['host_id'] for row in report['per_host']]}"
    )


def _incidents(admin: Any, host_id: str) -> list[dict[str, Any]]:
    """Return one host's incident timeline over the last hour."""
    return [
        dict(row) for row in admin.get("/incidents", params={"host_id": host_id, "from": "-1h"})
    ]


def _host_row(admin: Any, host_id: str) -> dict[str, Any]:
    """Return one host's detail summary."""
    return dict(admin.get(f"/hosts/{host_id}")["host"])


def _stop_reporting_until_down(admin: Any, host_id: str, name: str) -> float:
    """Wait for a silent host to be marked down and return the silence it took."""
    last_report = parse_iso(str(_host_row(admin, host_id)["last_report_at"]))
    bound = liveness_bound_seconds()
    wait_for(
        lambda: _host_row(admin, host_id)["status"] == "down",
        timeout=bound,
        interval=2.0,
        what=f"{name} to be marked down after its agent stopped reporting",
    )
    return (utc_now() - last_report).total_seconds()


def test_stopping_and_restarting_an_agent_opens_and_closes_the_down_interval(
    admin: Any, scripted_host: Any
) -> None:
    """Two minutes of silence is an open down interval, one incident and sub-100% availability."""
    agent = scripted_host("e2e-uptime")
    agent.report(hostname=agent.name)
    wait_for(
        lambda: _host_row(admin, agent.host_id)["status"] == "up",
        timeout=30.0,
        what=f"{agent.name} to come up on its first accepted report",
    )

    taken = _stop_reporting_until_down(admin, agent.host_id, agent.name)
    print(f"MEASURE {agent.name} marked down {taken:.0f}s after its last report")

    open_down = [
        interval
        for interval in _uptime(admin, agent.host_id)["intervals"]
        if interval["status"] == "down" and interval["ended_at"] is None
    ]
    assert open_down, (
        f"{agent.name} is down but GET /api/v1/uptime holds no open down interval: "
        f"{_uptime(admin, agent.host_id)['intervals']}"
    )
    down_started = parse_iso(open_down[-1]["started_at"])

    # The row's two minutes: hold the silence until the interval is worth reporting.
    while (utc_now() - down_started).total_seconds() < MINIMUM_DOWNTIME_SECONDS:
        time.sleep(2.0)

    agent.report(hostname=agent.name)
    wait_for(
        lambda: _host_row(admin, agent.host_id)["status"] == "up",
        timeout=30.0,
        what=f"{agent.name} to come back up when its reports resume",
    )

    intervals = _uptime(admin, agent.host_id)["intervals"]
    closed_down = [interval for interval in intervals if interval["status"] == "down"]
    assert closed_down, f"no down interval is recorded for {agent.name}: {intervals}"
    assert all(interval["ended_at"] for interval in closed_down), (
        f"the down interval stayed open after reports resumed: {closed_down}"
    )
    assert any(
        interval["status"] == "up" and interval["ended_at"] is None for interval in intervals
    ), f"no open up interval follows the down interval: {intervals}"

    report = _sla(admin, agent.host_id)
    row = _host_sla(report, agent.host_id)
    print(
        f"MEASURE {agent.name} SLA: downtime={row['downtime_seconds']:.0f}s "
        f"availability={row['availability_percent']:.3f}% incidents={row['incident_count']}"
    )
    assert row["downtime_seconds"] >= MINIMUM_DOWNTIME_SECONDS, (
        f"the SLA report shows {row['downtime_seconds']:.0f}s of downtime for a host that "
        f"was silent for at least {MINIMUM_DOWNTIME_SECONDS:.0f}s"
    )
    assert row["availability_percent"] < 100.0, (
        f"availability is {row['availability_percent']} after a recorded down interval"
    )
    assert row["incident_count"] == 1, (
        f"the SLA report counts {row['incident_count']} incidents for one silence: plan "
        '0.10.2 row 9 requires "one incident" — the synthetic host_down alert instance '
        "the liveness sweep opens for the silence"
    )
    assert row["meets_target"] is False, (
        f"a host below {SLA_TARGET}% is reported as meeting the target"
    )
    assert report["target"] == SLA_TARGET
    assert report["window"]["from"] and report["window"]["to"], (
        f"the report's window is {report['window']!r}"
    )
    fleet = report["fleet"]
    assert fleet["host_count"] >= 1, f"the fleet summary counts {fleet['host_count']} hosts"

    # The one incident the row asks for is the synthetic host_down alert instance the
    # liveness sweep opened for the silence; the timeline also carries its
    # alert_firing/alert_resolved events beside the host_down/host_up interval boundaries.
    timeline = _incidents(admin, agent.host_id)
    kinds = [row_["kind"] for row_ in timeline]
    down_rows = [row_ for row_ in timeline if row_["kind"] == "host_down"]
    up_rows = [row_ for row_ in timeline if row_["kind"] == "host_up"]
    assert len(down_rows) == 1, (
        f"{agent.name}'s timeline holds {len(down_rows)} host_down incidents for one "
        f"outage: {kinds}"
    )
    assert len(up_rows) == 1, (
        f"{agent.name}'s timeline holds {len(up_rows)} host_up incidents for one recovery: {kinds}"
    )
    down_row, up_row = down_rows[0], up_rows[0]
    assert parse_iso(down_row["at"]) >= down_started - timedelta(seconds=5), (
        f"the host_down incident is stamped {down_row['at']} before the interval began "
        f"({open_down[-1]['started_at']})"
    )
    assert parse_iso(up_row["at"]) >= parse_iso(down_row["at"]), (
        "the host_up incident precedes the host_down incident it closes"
    )
    assert down_row["summary"], "the host_down incident carries no summary"
    report_kinds = [row_["kind"] for row_ in report["incidents"]]
    assert "host_down" in report_kinds, (
        f"the SLA report's timeline holds no host_down for {agent.name}: {report_kinds}"
    )
    assert "host_up" in report_kinds, (
        f"the SLA report's timeline holds no host_up for {agent.name}: {report_kinds}"
    )


def test_a_window_with_no_downtime_reports_full_availability(
    admin: Any, scripted_host: Any
) -> None:
    """A window in which the host never stopped reporting is 100 % with zero incidents."""
    agent = scripted_host("e2e-no-downtime")
    agent.report(hostname=agent.name)
    wait_for(
        lambda: _host_row(admin, agent.host_id)["status"] == "up",
        timeout=30.0,
        what=f"{agent.name} to come up on its first accepted report",
    )
    time.sleep(3.0)
    start = iso(utc_now() - timedelta(seconds=2))
    report = _sla(admin, agent.host_id, start=start)
    row = _host_sla(report, agent.host_id)
    print(
        f"MEASURE {agent.name} quiet window: availability={row['availability_percent']:.4f}% "
        f"incidents={row['incident_count']} downtime={row['downtime_seconds']:.2f}s"
    )
    assert row["downtime_seconds"] == 0, (
        f"a window with no silence reports {row['downtime_seconds']}s of downtime"
    )
    assert row["availability_percent"] == 100.0, (
        f"a window with no downtime reports {row['availability_percent']}% availability"
    )
    assert row["incident_count"] == 0, (
        f"a window with no downtime counts {row['incident_count']} incidents"
    )
    assert row["meets_target"] is True, (
        f"100% availability is reported as missing the {SLA_TARGET}% target"
    )
    assert report["incidents"] == [], (
        f"the report's timeline holds incidents for a quiet window: {report['incidents']}"
    )


def test_a_silenced_alert_still_counts_its_downtime(
    admin: Any, scripted_host: Any, alert_rule: Any
) -> None:
    """Silencing the host's alert suppresses delivery only: its downtime still reaches the SLA."""
    # The suite's own rule fires the instance this case silences: a scripted host has the
    # seed job's fleet-wide rules switched off, so the alert it breaches has to be one the
    # test arranges. ``channels: []`` keeps the case about SLA arithmetic rather than
    # about a delivery.
    rule = alert_rule(
        "e2e-sla-silenced",
        metric="cpu.usage_total",
        comparison="gt",
        threshold=90.0,
        unit="%",
        target="",
        consecutive_breaches=2,
        severity="critical",
        channels=[],
        channel_config=None,
    )
    agent = scripted_host("e2e-silenced-sla")
    agent.report(cpu_total=94.0, hostname=agent.name)
    pending = wait_for(
        lambda: [
            entry
            for entry in admin.get(
                "/alerts", params={"host_id": agent.host_id, "state": "pending", "from": "-1h"}
            )
            if entry["rule"]["id"] == rule["id"]
        ],
        timeout=20.0,
        what=f"an alert instance on {agent.name} to silence",
    )
    instance_id = int(pending[0]["instance"]["id"])
    silenced = admin.post(
        f"/alerts/{instance_id}/silence",
        payload={"until": iso(utc_now() + timedelta(hours=1)), "reason": "e2e maintenance"},
    )
    assert silenced["instance"]["silenced_until"], "silencing the instance set no silenced_until"

    _stop_reporting_until_down(admin, agent.host_id, agent.name)
    down_started = parse_iso(
        next(
            interval["started_at"]
            for interval in _uptime(admin, agent.host_id)["intervals"]
            if interval["status"] == "down"
        )
    )
    while (utc_now() - down_started).total_seconds() < MINIMUM_DOWNTIME_SECONDS:
        time.sleep(2.0)

    report = _sla(admin, agent.host_id)
    row = _host_sla(report, agent.host_id)
    print(
        f"MEASURE {agent.name} silenced host SLA: downtime={row['downtime_seconds']:.0f}s "
        f"availability={row['availability_percent']:.3f}%"
    )
    assert row["downtime_seconds"] >= MINIMUM_DOWNTIME_SECONDS, (
        f"a host with a silenced alert reported only {row['downtime_seconds']:.0f}s of "
        "downtime; silence suppresses delivery and must not change SLA arithmetic"
    )
    assert row["availability_percent"] < 100.0, (
        f"a silenced alert's downtime left availability at {row['availability_percent']}"
    )
    intervals = _uptime(admin, agent.host_id)["intervals"]
    assert any(interval["status"] == "down" for interval in intervals), (
        f"no down interval is recorded for the silenced host: {intervals}"
    )
