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
host the module enrols is deleted when its test ends, and the silence a case applies
expires on its own.

Availability is interval-derived by contract (plan 0.4.6): every SLA figure asserted below
is reconciled against the width of the ``host_status_events`` interval the outage was
recorded as, never against a count of metric samples. The InfluxDB count the report
publishes beside the contractual figure is printed with the rest of the measurements and
deliberately not asserted, because it is the store's arithmetic and not the report's.

The two-minute silence the row names is what makes the down interval worth reporting; the
bound the module waits for is derived from the liveness cadence (three report intervals
plus two sweep ticks), not from a literal.
"""

from __future__ import annotations

from datetime import datetime, timedelta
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

# The downtime the row asks the report to show. The outage runs from the last accepted
# report to the recovery two minutes later, and the first ninety seconds of that are the
# liveness sweep noticing the silence, so the recorded down interval is worth about a
# minute of the row's two.
MINIMUM_DOWNTIME_SECONDS = 60.0

# How long the down interval is held open once it exists. The sweep backdates the interval
# to ``last_report_at + 3 * interval`` (plan 0.7.4), so holding this far past the interval's
# recorded start leaves about ninety seconds of downtime: half again the minute asserted
# below, and short of holding two minutes twice over in the two cases that stop a host.
HOLD_SECONDS = 90.0

# The band an interval-derived SLA figure is reconciled within. The report measures the
# judged window — the requested window clipped at the host's enrolment instant and to the
# present — minus its ``up`` intervals, so the figure carries the fraction of a second
# between enrolment and the first accepted report on top of the outage itself.
DOWNTIME_TOLERANCE_FRACTION = 0.2
DOWNTIME_TOLERANCE_SECONDS = 3.0

# Poll interval of every wait in this module. The liveness bound is two minutes wide and
# the sweep itself ticks every fifteen seconds, so a faster poll observes nothing new.
POLL_SECONDS = 2.0

# The reason a case gives the silence it applies. Ten minutes is long enough to cover the
# outage the case then plays out and short enough to expire on its own: the API publishes
# no un-silence route, so a horizon that outlived the case would sit on the alert page.
SILENCE_HORIZON_SECONDS = 600
SILENCE_REASON = "e2e — SLA must still count downtime"


def _uptime(admin: Any, host_id: str, *, start: str = "-1h") -> dict[str, Any]:
    """Return one host's availability intervals and totals from ``start`` to now."""
    return dict(admin.get("/uptime", params={"host_id": host_id, "from": start}))


def _sla(admin: Any, host_id: str, *, start: str = "-1h") -> dict[str, Any]:
    """Return the SLA report for one host from ``start`` to now."""
    return dict(
        admin.get(
            "/reports/sla",
            params={"from": start, "target": SLA_TARGET, "host_ids": [host_id]},
        )
    )


def _incidents(admin: Any, host_id: str, *, start: str = "-1h") -> list[dict[str, Any]]:
    """Return one host's incident timeline from ``start`` to now."""
    return [
        dict(row) for row in admin.get("/incidents", params={"host_id": host_id, "from": start})
    ]


def _host_row(admin: Any, host_id: str) -> dict[str, Any]:
    """Return one host's detail summary."""
    return dict(admin.get(f"/hosts/{host_id}")["host"])


def _sla_row(report: dict[str, Any], host_id: str) -> dict[str, Any]:
    """Return one host's row of an SLA report."""
    for row in report["per_host"]:
        if row["host_id"] == host_id:
            return dict(row)
    raise AssertionError(
        f"the SLA report holds no row for {host_id}: "
        f"{[row['host_id'] for row in report['per_host']]}"
    )


def _open_intervals(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return the intervals still open (``ended_at`` null) among ``rows``."""
    return [row for row in rows if row["ended_at"] is None]


def _interval_width(interval: dict[str, Any]) -> float:
    """Return the recorded width of a closed interval in seconds."""
    started = parse_iso(str(interval["started_at"]))
    ended = parse_iso(str(interval["ended_at"]))
    return (ended - started).total_seconds()


def _reconciles(measured: float, expected: float) -> bool:
    """Return whether ``measured`` sits inside the reconciliation band around ``expected``."""
    tolerance = max(abs(expected) * DOWNTIME_TOLERANCE_FRACTION, DOWNTIME_TOLERANCE_SECONDS)
    return abs(measured - expected) <= tolerance


def _hold_until(started: datetime, seconds: float, *, what: str) -> None:
    """Wait until ``seconds`` have passed since ``started``, printing what is left.

    The hold is a clock bound rather than a request to poll on: a down interval's width is
    the control plane's own record, so the case only has to outlast the width it claims
    before reading the report. Each poll states how much of the hold is left, which is
    what makes a long wait visible in a CI log.
    """

    def reached() -> bool:
        remaining = seconds - (utc_now() - started).total_seconds()
        if remaining <= 0.0:
            return True
        print(f"WAIT {what}: {remaining:.0f}s of the hold remaining", flush=True)
        return False

    wait_for(reached, timeout=seconds + 120.0, interval=5.0, what=what)


def _stop_reporting_until_down(admin: Any, agent: Any) -> datetime:
    """Wait for a silent host to be marked down and return the instant its interval began.

    The interval's recorded start is the sweep's own backdated instant and is read from
    ``GET /api/v1/uptime`` rather than guessed, so every later figure is reconciled against
    what the control plane recorded. The silence the sweep took to notice is measured from
    the host's frozen ``last_report_at`` and printed beside the bound it was judged on.
    """
    bound = liveness_bound_seconds()
    frozen = parse_iso(str(_host_row(admin, agent.host_id)["last_report_at"]))
    wait_for(
        lambda: _host_row(admin, agent.host_id)["status"] == "down",
        timeout=bound,
        interval=POLL_SECONDS,
        what=f"{agent.name} to be marked down after its agent stopped reporting",
    )
    taken = (utc_now() - frozen).total_seconds()
    print(
        f"MEASURE {agent.name} marked down {taken:.1f}s after its last report "
        f"(bound {bound:.0f}s = three report intervals plus two liveness ticks)",
        flush=True,
    )
    assert taken <= bound + POLL_SECONDS, (
        f"{agent.name} took {taken:.1f}s of silence to be marked down, past the {bound:.0f}s "
        "bound three report intervals and two sweep ticks allow"
    )
    down = [
        interval
        for interval in _uptime(admin, agent.host_id)["intervals"]
        if interval["status"] == "down"
    ]
    assert down, (
        f"{agent.name} is marked down but GET /api/v1/uptime holds no down interval for it: "
        f"{_uptime(admin, agent.host_id)['intervals']}"
    )
    return parse_iso(str(down[-1]["started_at"]))


def test_stopped_agent_opens_a_down_interval_and_restart_closes_it_with_sla_and_incident_evidence(
    admin: Any, scripted_host: Any
) -> None:
    """Two minutes of silence is an open down interval, one incident and sub-100% availability."""
    agent = scripted_host("e2e-uptime")
    agent.report(hostname=agent.name)
    wait_for(
        lambda: _host_row(admin, agent.host_id)["status"] == "up",
        timeout=30.0,
        interval=POLL_SECONDS,
        what=f"{agent.name} to come up on its first accepted report",
    )

    # (b) The agent falls silent: three report intervals later the sweep marks the host
    # down, the fleet filter finds it there, and its last accepted report stays put.
    down_started = _stop_reporting_until_down(admin, agent)
    last_report = parse_iso(str(_host_row(admin, agent.host_id)["last_report_at"]))
    listed_down = [row["id"] for row in admin.get("/hosts", params={"status": "down"})]
    assert agent.host_id in listed_down, (
        f"{agent.name} is down but GET /api/v1/hosts?status=down lists {listed_down}"
    )

    # (c) One open interval, and it is the down one, carrying the sweep's own cause.
    intervals = _uptime(admin, agent.host_id)["intervals"]
    open_now = _open_intervals(intervals)
    assert len(open_now) == 1, (
        f"{agent.name} holds {len(open_now)} open availability intervals while down: {intervals}"
    )
    opened = open_now[0]
    assert opened["status"] == "down", (
        f"the open interval is {opened['status']!r}, not the down interval the silence opened"
    )
    assert opened["reason"] == "silence", (
        f"the open down interval records reason {opened['reason']!r}; the liveness sweep opens "
        "it with the fixed reason token 'silence' when reports stop arriving"
    )

    # (e) The row's two minutes: hold the silence until the interval is worth reporting.
    _hold_until(
        down_started,
        HOLD_SECONDS,
        what=f"{agent.name}'s down interval to reach {HOLD_SECONDS:.0f}s",
    )
    assert parse_iso(str(_host_row(admin, agent.host_id)["last_report_at"])) == last_report, (
        f"{agent.name}'s last_report_at moved while its agent was silent: {last_report.isoformat()}"
        f" became {_host_row(admin, agent.host_id)['last_report_at']}"
    )

    # (f) Reports resume: the host is up again and the interval the silence opened is closed.
    recovery_started = utc_now()
    agent.report(hostname=agent.name)
    wait_for(
        lambda: _host_row(admin, agent.host_id)["status"] == "up",
        timeout=30.0,
        interval=POLL_SECONDS,
        what=f"{agent.name} to come back up when its reports resume",
    )
    recovery_seconds = (utc_now() - recovery_started).total_seconds()
    print(
        f"MEASURE {agent.name} back up {recovery_seconds:.1f}s after its first report resumed",
        flush=True,
    )

    intervals = _uptime(admin, agent.host_id)["intervals"]
    down_rows = [interval for interval in intervals if interval["status"] == "down"]
    assert len(down_rows) == 1, (
        f"{agent.name} recorded {len(down_rows)} down intervals: {intervals}"
    )
    outage = down_rows[0]
    assert outage["ended_at"], f"the down interval stayed open after reports resumed: {outage}"
    measured = _interval_width(outage)
    print(
        f"MEASURE {agent.name} down interval width={measured:.1f}s "
        f"(held at least {HOLD_SECONDS:.0f}s, band {HOLD_SECONDS:.0f}-{HOLD_SECONDS + 60:.0f}s)",
        flush=True,
    )
    assert HOLD_SECONDS - 1.0 <= measured <= HOLD_SECONDS + 60.0, (
        f"the closed down interval is {measured:.1f}s wide; the case held it at least "
        f"{HOLD_SECONDS:.0f}s and must have opened its successor within a minute of that"
    )
    assert _open_intervals(intervals), f"no open up interval follows the down interval: {intervals}"

    # (g) The SLA report over the same window, read while the outage is in its history.
    report = _sla(admin, agent.host_id)
    row = _sla_row(report, agent.host_id)
    print(
        f"MEASURE {agent.name} SLA: downtime={row['downtime_seconds']:.1f}s "
        f"availability={row['availability_percent']:.3f}% incidents={row['incident_count']} "
        f"mtta={row['mtta_seconds']} mttr={row['mttr_seconds']} "
        f"reconciled_samples={row['reconciled_sample_count']}",
        flush=True,
    )
    assert row["downtime_seconds"] >= MINIMUM_DOWNTIME_SECONDS, (
        f"the SLA report shows {row['downtime_seconds']:.1f}s of downtime for a host whose "
        f"down interval was {measured:.1f}s wide"
    )
    assert _reconciles(row["downtime_seconds"], measured), (
        f"the SLA report's interval-derived downtime ({row['downtime_seconds']:.1f}s) does not "
        f"reconcile with the host_status_events interval it is computed from ({measured:.1f}s, "
        f"within {DOWNTIME_TOLERANCE_FRACTION:.0%} or {DOWNTIME_TOLERANCE_SECONDS:.0f}s)"
    )
    assert row["availability_percent"] < 100.0, (
        f"availability is {row['availability_percent']} after a recorded down interval"
    )
    assert row["incident_count"] == 1, (
        f"the SLA report counts {row['incident_count']} incidents for one outage: plan 0.10.2 "
        "row 9 requires one, the synthetic host_down alert instance the liveness sweep opens"
    )
    assert row["meets_target"] is False, (
        f"a host below {SLA_TARGET}% is reported as meeting the target"
    )
    # Nothing acknowledged the synthetic alert, and the recovery resolved it: the report
    # says "not measured" for the one duration it never observed rather than reporting a
    # perfect instant response, and measures the other against the outage itself.
    assert row["mtta_seconds"] is None, (
        f"mtta_seconds is {row['mtta_seconds']} although no acknowledgement was recorded for "
        f"{agent.name}'s outage; an unmeasured mean is null, never zero"
    )
    assert row["mttr_seconds"] is not None and _reconciles(row["mttr_seconds"], measured), (
        f"mttr_seconds is {row['mttr_seconds']} for an instance the recovery resolved "
        f"{measured:.1f}s after it opened"
    )
    assert report["target"] == SLA_TARGET
    assert report["window"]["from"] and report["window"]["to"], (
        f"the report's window is {report['window']!r}"
    )
    fleet = report["fleet"]
    print(
        f"MEASURE fleet roll-up over the report window: hosts={fleet['host_count']} "
        f"availability={fleet['availability_percent']:.3f}% "
        f"below_target={fleet['hosts_below_target']} incidents={fleet['incident_count']}",
        flush=True,
    )
    assert fleet["host_count"] == 1, f"the fleet roll-up counts {fleet['host_count']} hosts"
    assert fleet["availability_percent"] < 100.0, (
        f"the fleet aggregate reports {fleet['availability_percent']}% for a host that was down"
    )
    assert fleet["hosts_below_target"] == 1, (
        f"the fleet roll-up counts {fleet['hosts_below_target']} hosts below the {SLA_TARGET}% "
        "target for a single host that missed it"
    )

    # (h) The incident timeline the report carries and the endpoint publishes agree.
    timeline = _incidents(admin, agent.host_id)
    print(
        f"MEASURE {agent.name} incident timeline: "
        + ", ".join(f"{entry['kind']}@{entry['at']}" for entry in timeline),
        flush=True,
    )
    assert timeline, f"GET /api/v1/incidents holds no entry for {agent.name}'s outage"
    assert all(entry["kind"] and entry["summary"] for entry in timeline), (
        f"an incident entry carries no kind or no summary: {timeline}"
    )
    stamps = [parse_iso(str(entry["at"])) for entry in timeline]
    assert stamps == sorted(stamps), (
        f"the incident timeline is not chronological: {[entry['at'] for entry in timeline]}"
    )
    down_entries = [entry for entry in timeline if entry["kind"] == "host_down"]
    up_entries = [entry for entry in timeline if entry["kind"] == "host_up"]
    assert len(down_entries) == 1, (
        f"{agent.name}'s timeline holds {len(down_entries)} host_down entries for one outage: "
        f"{[entry['kind'] for entry in timeline]}"
    )
    assert len(up_entries) == 1, (
        f"{agent.name}'s timeline holds {len(up_entries)} host_up entries for one recovery: "
        f"{[entry['kind'] for entry in timeline]}"
    )
    down_entry, up_entry = down_entries[0], up_entries[0]
    assert agent.name in down_entry["summary"], (
        f"the host_down summary names no host: {down_entry['summary']!r}"
    )
    assert down_entry["host"] == agent.name, (
        f"the host_down entry names host {down_entry['host']!r} rather than {agent.name!r}"
    )
    assert parse_iso(str(down_entry["at"])) >= down_started - timedelta(seconds=5), (
        f"the host_down entry is stamped {down_entry['at']} before the interval began "
        f"({outage['started_at']})"
    )
    assert parse_iso(str(up_entry["at"])) >= parse_iso(str(down_entry["at"])), (
        "the host_up entry precedes the host_down entry it closes"
    )
    assert parse_iso(str(up_entry["at"])) <= parse_iso(str(outage["ended_at"])), (
        f"the host_up entry is stamped {up_entry['at']}, after the down interval closed at "
        f"{outage['ended_at']}"
    )
    report_kinds = [entry["kind"] for entry in report["incidents"]]
    assert "host_down" in report_kinds and "host_up" in report_kinds, (
        f"the SLA report's timeline holds no host_down and host_up for {agent.name}: {report_kinds}"
    )


def test_a_window_with_no_downtime_reports_full_availability_and_no_incidents(
    admin: Any, scripted_host: Any
) -> None:
    """A window in which the host never stopped reporting is 100 % with zero incidents."""
    agent = scripted_host("e2e-no-downtime")
    agent.report(hostname=agent.name)
    wait_for(
        lambda: _host_row(admin, agent.host_id)["status"] == "up",
        timeout=30.0,
        interval=POLL_SECONDS,
        what=f"{agent.name} to come up on its first accepted report",
    )

    # The window lies wholly inside the host's open up interval. A window reaching back
    # before the first accepted report would hold the seconds between enrolment and that
    # report, which no interval covers and which the report correctly counts as downtime,
    # so the quiet window is derived from the interval the control plane recorded.
    intervals = _uptime(admin, agent.host_id)["intervals"]
    up_intervals = [
        interval for interval in _open_intervals(intervals) if interval["status"] == "up"
    ]
    assert up_intervals, f"{agent.name} is up but holds no open up interval: {intervals}"
    up_started = parse_iso(str(up_intervals[0]["started_at"]))
    started = up_started + timedelta(seconds=2)
    wait_for(
        lambda: utc_now() >= started + timedelta(seconds=2),
        timeout=30.0,
        interval=POLL_SECONDS,
        what=f"the quiet window of {agent.name} to have two seconds behind it",
    )
    frm = iso(started)

    uptime = _uptime(admin, agent.host_id, start=frm)
    print(
        f"MEASURE {agent.name} quiet window: intervals="
        f"{[(row['status'], row['started_at'], row['ended_at']) for row in uptime['intervals']]} "
        f"up={uptime['totals']['up_seconds']:.1f}s down={uptime['totals']['down_seconds']:.1f}s "
        f"total={uptime['totals']['total_seconds']:.1f}s "
        f"availability={uptime['totals']['availability_percent']:.4f}%",
        flush=True,
    )
    assert uptime["intervals"], f"the quiet window of {agent.name} holds no interval"
    assert {row["status"] for row in uptime["intervals"]} == {"up"}, (
        f"a window in which {agent.name} never stopped reporting holds a non-up interval: "
        f"{uptime['intervals']}"
    )
    assert uptime["totals"]["down_seconds"] == 0, (
        f"the interval totals show {uptime['totals']['down_seconds']}s of downtime for a host "
        "that never stopped reporting"
    )

    report = _sla(admin, agent.host_id, start=frm)
    row = _sla_row(report, agent.host_id)
    print(
        f"MEASURE {agent.name} quiet SLA: availability={row['availability_percent']:.4f}% "
        f"downtime={row['downtime_seconds']:.2f}s incidents={row['incident_count']} "
        f"total={row['total_seconds']:.1f}s "
        f"reconciled_samples={row['reconciled_sample_count']}",
        flush=True,
    )
    assert row["downtime_seconds"] == 0, (
        f"a window with no silence reports {row['downtime_seconds']}s of downtime"
    )
    assert abs(row["availability_percent"] - 100.0) <= 1e-6, (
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
    assert _incidents(admin, agent.host_id, start=frm) == [], (
        "GET /api/v1/incidents holds entries for a window in which the host never stopped reporting"
    )


def test_a_silenced_alert_still_counts_its_downtime(
    admin: Any, scripted_host: Any, alert_rule: Any
) -> None:
    """Silencing the host's alert suppresses delivery only: its downtime still reaches the SLA."""
    # The suite's own rule fires the instance this case silences: a scripted host has the
    # seed job's fleet-wide rules switched off, so the alert it breaches has to be one the
    # test arranges. ``channels: []`` keeps the case about SLA arithmetic rather than about
    # a delivery.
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
        timeout=30.0,
        interval=POLL_SECONDS,
        what=f"an alert instance on {agent.name} to silence",
    )
    instance_id = int(pending[0]["instance"]["id"])
    silenced = admin.post(
        f"/alerts/{instance_id}/silence",
        payload={
            "until": iso(utc_now() + timedelta(seconds=SILENCE_HORIZON_SECONDS)),
            "reason": SILENCE_REASON,
        },
    )
    silenced_until = silenced["instance"]["silenced_until"]
    assert silenced_until, "silencing the instance set no silenced_until"
    print(
        f"MEASURE silence applied to alert instance {instance_id} until {silenced_until} "
        f"(reason {SILENCE_REASON!r})",
        flush=True,
    )

    # Silencing is an overlay on the instance rather than a resolution: the alert stays on
    # the alerts page with its horizon recorded, and nothing about it suppresses the
    # availability arithmetic asserted below.
    listed = [
        entry
        for entry in admin.get("/alerts", params={"host_id": agent.host_id, "from": "-1h"})
        if int(entry["instance"]["id"]) == instance_id
    ]
    assert listed, (
        f"alert instance {instance_id} vanished from GET /api/v1/alerts after being silenced"
    )
    assert listed[0]["instance"]["silenced_until"] == silenced_until, (
        f"alert instance {instance_id} reports silenced_until "
        f"{listed[0]['instance']['silenced_until']!r} rather than {silenced_until!r}"
    )

    down_started = _stop_reporting_until_down(admin, agent)
    _hold_until(
        down_started,
        HOLD_SECONDS,
        what=f"{agent.name}'s down interval to reach {HOLD_SECONDS:.0f}s under a silenced alert",
    )
    elapsed = (utc_now() - down_started).total_seconds()

    report = _sla(admin, agent.host_id)
    row = _sla_row(report, agent.host_id)
    print(
        f"MEASURE {agent.name} silenced host SLA: downtime={row['downtime_seconds']:.1f}s "
        f"elapsed since the interval began={elapsed:.1f}s "
        f"availability={row['availability_percent']:.3f}% incidents={row['incident_count']}",
        flush=True,
    )
    assert row["downtime_seconds"] >= MINIMUM_DOWNTIME_SECONDS, (
        f"a host with a silenced alert reported only {row['downtime_seconds']:.1f}s of "
        "downtime; silence suppresses delivery and must not change SLA arithmetic"
    )
    assert _reconciles(row["downtime_seconds"], elapsed), (
        f"the SLA report's interval-derived downtime ({row['downtime_seconds']:.1f}s) does not "
        f"reconcile with the {elapsed:.1f}s its down interval had been open when the report was "
        "read"
    )
    assert row["availability_percent"] < 100.0, (
        f"a silenced alert's downtime left availability at {row['availability_percent']}"
    )
    intervals = _uptime(admin, agent.host_id)["intervals"]
    assert any(interval["status"] == "down" for interval in intervals), (
        f"no down interval is recorded for the silenced host: {intervals}"
    )
    # The instance is still silenced and still visible at the moment the report counted the
    # outage, so the figure above was read with the silence in effect.
    still_listed = [
        entry
        for entry in admin.get("/alerts", params={"host_id": agent.host_id, "from": "-1h"})
        if int(entry["instance"]["id"]) == instance_id
    ]
    assert still_listed and still_listed[0]["instance"]["silenced_until"], (
        f"alert instance {instance_id} no longer carries its silence at the SLA read: "
        f"{still_listed}"
    )
