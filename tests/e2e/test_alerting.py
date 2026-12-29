"""Acceptance row 4 — threshold alerting with email and Slack delivery (plan 0.10.2).

Reviewer action: run the ``cpu-spike`` scenario, watch the alerts page, then Mailpit
(``:8025``) and the Slack stub (``:8099``). Observable result: the alert instance goes
``pending`` on breach 1 and ``firing`` on breach 2 (about 60 s later), severity critical,
with the observed value; Mailpit holds one message carrying host, rule, value and
threshold; the stub holds one POST with the same facts; recovery resolves the instance
and sends a resolution.

The negatives the row names: a single-sample spike does not fire (the breach count
resets), a rule with ``channels: []`` delivers nothing, a Slack stub answering 500 marks
that delivery failed while the email still arrives, and a silenced alert stays visible
and sends nothing.

How the scenario is played. The composed stack's simulated hosts run ``steady``; running
``cpu-spike`` on one of them is a reconfiguration of its agent container, not an HTTP
call. This module therefore enrols a host through ``POST /api/v1/hosts`` and reports for
it at the fixed 30-second cadence with the values ``fixtures/scenarios/cpu-spike.yaml``
states — baseline 24 %, then 94 %, 96 % and 92 % (``cpu.usage_total``, which the backend
derives as ``100 - usage_idle``), then a recovery at 25 %. The endpoint, the payload and
the ``(host_id, sequence)`` key are exactly what ``fleetview-agent`` uses, so what is
asserted is the real evaluation, notification and delivery path. The host is deleted when
the test ends.

Latency is measured rather than asserted: the first breaching sample's timestamp and the
``alert_firing`` row of the incident timeline (the ``alert_events.created_at`` of the
transition) are compared, and the gap is bounded by the configured window
(``consecutive_breaches`` report intervals) plus one evaluation tick.
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta
from typing import Any

import pytest
from support import (
    REPORT_INTERVAL_SECONDS,
    iso,
    parse_iso,
    print_measurement,
    utc_now,
    wait_for,
)

# The evaluation sweep ticks every 15 s (plan 0.7.4), which is the tick the latency bound
# adds to the configured window.
EVALUATION_TICK_SECONDS = 15.0

# The four thresholds the request fixes (plan 0.4.6), asserted against the seeded rules.
CPU_RULE = {"metric": "cpu.usage_total", "comparison": "gt", "threshold": 90.0}
CPU_LABEL = "CPU above 90%"

# A disk threshold no steady simulated host reaches (they sit at 60 %), so the rules the
# negative cases create can only ever fire for the host the test drives.
DISK_THRESHOLD = 99.5
DISK_LABEL = "Disk above 99.5%"

# The recipient a rule the suite creates notifies; a .local address, like the bootstrap
# login's, because Mailpit captures mail for any address.
RECIPIENTS = ["e2e-alerts@fleetview.local"]


def _seeded_rule(admin: Any, metric: str) -> dict[str, Any]:
    """Return the rule the seed job created for ``metric``, or skip when it is absent.

    A rule the suite itself made is named ``e2e-*`` and is skipped here: the one this
    module looks for is the seed job's fleet-wide rule (plan 0.4.6).
    """
    for entry in admin.get("/alert-rules"):
        rule = entry["rule"]
        if str(rule["name"]).startswith("e2e-"):
            continue
        if rule["metric"] == metric and rule["comparison"] == "gt":
            return dict(rule)
    pytest.skip(f"the seed job created no {metric} rule; GET /api/v1/alert-rules has none")


def _enable_for_host(admin: Any, rule_id: int, host_id: str) -> None:
    """Enable one seeded rule for one scripted host.

    The ``scripted_host`` fixture switches every seeded fleet-wide rule off for the host
    it enrols, so a scenario only meets the rule its test arranges. A test whose subject is
    one of the seeded rules undoes that override for its own host here.
    """
    answer = admin.put(f"/alert-rules/{rule_id}/overrides/{host_id}", payload={"enabled": True})
    assert answer["override"]["enabled"] is True, (
        f"enabling rule {rule_id} for host {host_id} stored {answer['override']!r}"
    )


def _instances(admin: Any, host_id: str, state: str | None = None) -> list[dict[str, Any]]:
    """Return one host's alert instances, optionally narrowed to one state."""
    params: dict[str, Any] = {"host_id": host_id, "from": "-1h"}
    if state is not None:
        params["state"] = state
    return [dict(entry) for entry in admin.get("/alerts", params=params)]


def _incidents(admin: Any, host_id: str) -> list[dict[str, Any]]:
    """Return one host's incident timeline over the last hour."""
    return [
        dict(entry) for entry in admin.get("/incidents", params={"host_id": host_id, "from": "-1h"})
    ]


def _messages_for(mailpit: Any, host_name: str) -> list[dict[str, Any]]:
    """Return the captured messages whose subject names ``host_name``."""
    return [
        message for message in mailpit.messages() if host_name in str(message.get("Subject", ""))
    ]


def _slack_records_for(slackstub: Any, host_name: str) -> list[dict[str, Any]]:
    """Return the recorded webhook POSTs whose text names ``host_name``."""
    return [
        record
        for record in slackstub.records()
        if host_name in str(record.get("text", "")) or host_name in str(record.get("raw_body", ""))
    ]


def _wait_for_cadence(since: datetime) -> None:
    """Hold until one report interval after ``since``, so the next report keeps the cadence."""
    remaining = (since + timedelta(seconds=REPORT_INTERVAL_SECONDS) - utc_now()).total_seconds()
    if remaining > 0:
        time.sleep(remaining)


def _await_pending(admin: Any, host_id: str, rule_id: int) -> int:
    """Wait for that rule's pending instance on the host and return its id.

    The stack evaluates a report inside the ingest request and skips an evaluation
    that arrives while the previous one for the same host is still running, so a
    second report posted before the first breach is on record would be judged as if
    the first had never been seen. Waiting for the pending row makes the second
    breaching report an ordered successor of the first.
    """
    pending = wait_for(
        lambda: [
            entry
            for entry in _instances(admin, host_id, state="pending")
            if entry["rule"]["id"] == rule_id
        ],
        timeout=20.0,
        what=f"rule {rule_id}'s pending instance on host {host_id}",
    )
    return int(pending[0]["instance"]["id"])


def _firing_latency(admin: Any, host_id: str, instance_id: int, first_breach: datetime) -> float:
    """Return the seconds between the first breaching sample and the firing transition."""
    firing = wait_for(
        lambda: [
            row
            for row in _incidents(admin, host_id)
            if row["kind"] == "alert_firing" and row["alert_id"] == instance_id
        ],
        timeout=30.0,
        what="the alert_firing row of the incident timeline",
    )
    return (parse_iso(firing[-1]["at"]) - first_breach).total_seconds()


def test_cpu_spike_goes_pending_then_firing_then_resolves(
    admin: Any, scripted_host: Any, mailpit: Any, slackstub: Any
) -> None:
    """Two consecutive breaches fire the CPU rule, deliver both channels, and recovery resolves."""
    rule = _seeded_rule(admin, CPU_RULE["metric"])
    assert rule["threshold"] == CPU_RULE["threshold"], (
        f"the seeded CPU rule's threshold is {rule['threshold']}, not {CPU_RULE['threshold']}"
    )
    assert rule["consecutive_breaches"] == 2, (
        f"the seeded CPU rule fires after {rule['consecutive_breaches']} breaches; the "
        "request fixes two"
    )
    assert rule["severity"] == "critical", f"the seeded CPU rule is {rule['severity']!r}"
    assert "email" in rule["channels"] and "slack" in rule["channels"], (
        f"the seeded CPU rule notifies {rule['channels']}, not email and slack"
    )

    mailpit.clear()
    slackstub.clear()
    agent = scripted_host("e2e-cpu-spike")
    _enable_for_host(admin, int(rule["id"]), agent.host_id)

    # step 0 — the scenario's baseline: below the threshold, so no instance exists.
    agent.report(cpu_total=24.0, hostname=agent.name)
    assert not _instances(admin, agent.host_id), (
        "a baseline report below the threshold opened an alert instance"
    )

    # step 1 — breach 1 of 3: visible as pending, not yet firing.
    breach_one = utc_now()
    agent.report(cpu_total=94.0, hostname=agent.name, collected_at=breach_one)
    pending = wait_for(
        lambda: _instances(admin, agent.host_id, state="pending"),
        timeout=20.0,
        what="the alert instance to go pending on the first breach",
    )
    instance = pending[0]["instance"]
    instance_id = int(instance["id"])
    assert pending[0]["rule"]["id"] == rule["id"], "the instance names another rule"
    assert instance["severity"] == "critical", f"the instance is {instance['severity']!r}"
    assert instance["value"] == pytest.approx(94.0, abs=0.11), (
        f"the pending instance carries value {instance['value']}, not the observed ~94"
    )
    print(f"MEASURE pending instance {instance_id} carries observed value {instance['value']}")

    # step 2 — breach 2 of 3, one report interval later: pending is promoted to firing.
    _wait_for_cadence(breach_one)
    breach_two = utc_now()
    agent.report(cpu_total=96.0, hostname=agent.name, collected_at=breach_two)
    firing = wait_for(
        lambda: _instances(admin, agent.host_id, state="firing"),
        timeout=20.0,
        what="the alert instance to fire on the second consecutive breach",
    )
    assert firing[0]["instance"]["id"] == instance_id, "a second instance opened instead of firing"
    assert firing[0]["instance"]["value"] == pytest.approx(96.0, abs=0.11)

    gap = _firing_latency(admin, agent.host_id, instance_id, breach_one)
    window = 2 * REPORT_INTERVAL_SECONDS + EVALUATION_TICK_SECONDS
    print_measurement(
        "cpu-spike alert latency (first breach -> firing transition)",
        [gap],
        bound=f"<= {window:.0f}s (2 report intervals + one evaluation tick)",
    )
    assert gap <= window, (
        f"the firing transition landed {gap:.1f}s after the first breaching sample; the "
        f"configured window is {2 * REPORT_INTERVAL_SECONDS}s for two breaches plus a "
        f"{EVALUATION_TICK_SECONDS:.0f}s evaluation tick"
    )

    # Both channels carry the same facts: host, rule, observed value and threshold.
    messages = wait_for(
        lambda: _messages_for(mailpit, agent.name),
        timeout=30.0,
        what="Mailpit to receive the firing email",
    )
    assert len(messages) == 1, f"Mailpit holds {len(messages)} messages for {agent.name}"
    subject = str(messages[0]["Subject"])
    assert "[FIRING]" in subject and CPU_LABEL in subject, (
        f"the firing email's subject is {subject!r}; the published shape is "
        f"'[FIRING] <host> — {CPU_LABEL}'"
    )
    detail = mailpit.get(f"/api/v1/message/{messages[0]['ID']}")
    body = str(detail.get("Text", ""))
    for expected in (
        f"Host: {agent.name}",
        f"Rule: {CPU_LABEL}",
        "Status: FIRING",
        "Threshold: 90%",
    ):
        assert expected in body, f"the firing email's body lacks {expected!r}: {body!r}"
    assert "Observed: 96" in body, f"the firing email's body lacks the observed value: {body!r}"

    posts = wait_for(
        lambda: _slack_records_for(slackstub, agent.name),
        timeout=30.0,
        what="the Slack stub to record the webhook POST",
    )
    assert len(posts) == 1, f"the stub holds {len(posts)} POSTs for {agent.name}"
    assert "[FIRING]" in str(posts[0]["text"]) and CPU_LABEL in str(posts[0]["text"]), (
        f"the Slack payload reads {posts[0]['text']!r}"
    )
    assert posts[0]["status_returned"] == 200, (
        f"the stub answered the POST with {posts[0]['status_returned']}"
    )

    # step 3 — breach 3 of 3: a suppressed repeat, since repeat_interval_seconds is 3600.
    _wait_for_cadence(breach_two)
    agent.report(cpu_total=92.0, hostname=agent.name)
    time.sleep(5.0)
    assert len(_messages_for(mailpit, agent.name)) == 1, (
        "the third consecutive breach sent a second firing email; the repeat interval is one hour"
    )
    assert len(_slack_records_for(slackstub, agent.name)) == 1, (
        "the third consecutive breach sent a second Slack POST"
    )
    assert len(_instances(admin, agent.host_id, state="firing")) == 1, (
        "the third breach opened a second firing instance"
    )

    # step 4 — the scenario recovers: the instance resolves and the resolution is sent.
    _wait_for_cadence(utc_now())
    agent.report(cpu_total=25.0, hostname=agent.name)
    resolved = wait_for(
        lambda: _instances(admin, agent.host_id, state="resolved"),
        timeout=20.0,
        what="the alert instance to resolve when the metric recovers",
    )
    assert resolved[0]["instance"]["id"] == instance_id
    assert resolved[0]["instance"]["resolved_at"], "the resolved instance carries no resolved_at"

    resolutions = wait_for(
        lambda: [
            message
            for message in _messages_for(mailpit, agent.name)
            if "[RESOLVED]" in str(message.get("Subject", ""))
        ],
        timeout=30.0,
        what="Mailpit to receive the resolution email",
    )
    assert len(resolutions) == 1, f"Mailpit holds {len(resolutions)} resolution messages"
    post_resolution = wait_for(
        lambda: [
            record
            for record in _slack_records_for(slackstub, agent.name)
            if "[RESOLVED]" in str(record.get("text", ""))
        ],
        timeout=30.0,
        what="the Slack stub to record the resolution POST",
    )
    assert len(post_resolution) == 1, (
        f"the stub holds {len(post_resolution)} resolution POSTs for {agent.name}"
    )


def test_single_sample_spike_does_not_fire(
    admin: Any, scripted_host: Any, mailpit: Any, slackstub: Any
) -> None:
    """One breaching sample leaves the instance pending and the next report clears it."""
    rule = _seeded_rule(admin, CPU_RULE["metric"])
    mailpit.clear()
    slackstub.clear()
    agent = scripted_host("e2e-single-spike")
    _enable_for_host(admin, int(rule["id"]), agent.host_id)

    agent.report(cpu_total=94.0, hostname=agent.name)
    pending = wait_for(
        lambda: _instances(admin, agent.host_id, state="pending"),
        timeout=20.0,
        what="the first breaching sample to open a pending instance",
    )
    assert pending, "no pending instance opened on the first breach"

    agent.report(cpu_total=24.0, hostname=agent.name)
    resolved = wait_for(
        lambda: _instances(admin, agent.host_id, state="resolved"),
        timeout=20.0,
        what="the breach count to reset on the next sample",
    )
    assert resolved, "the pending instance did not resolve when the spike ended"
    assert not _instances(admin, agent.host_id, state="firing"), (
        "a single-sample spike fired the rule"
    )
    fired = [row for row in _incidents(admin, agent.host_id) if row["kind"] == "alert_firing"]
    assert not fired, (
        f"the incident timeline holds a firing transition for a single sample: {fired}"
    )
    time.sleep(3.0)
    assert not _messages_for(mailpit, agent.name), "a single-sample spike sent an email"
    assert not _slack_records_for(slackstub, agent.name), "a single-sample spike sent a Slack POST"


def test_rule_with_no_channels_produces_no_delivery(
    admin: Any, scripted_host: Any, mailpit: Any, slackstub: Any, alert_rule: Any
) -> None:
    """A rule whose ``channels`` list is empty fires visibly and notifies nobody."""
    rule = alert_rule(
        "e2e-no-channels",
        metric="disk.used_percent",
        comparison="gt",
        threshold=DISK_THRESHOLD,
        unit="%",
        target="",
        consecutive_breaches=2,
        severity="critical",
        channels=[],
        channel_config=None,
    )
    mailpit.clear()
    slackstub.clear()
    agent = scripted_host("e2e-no-channels")
    agent.report(disk_percent=99.9, hostname=agent.name)
    _await_pending(admin, agent.host_id, int(rule["id"]))
    agent.report(disk_percent=99.9, hostname=agent.name)
    firing = wait_for(
        lambda: [
            entry
            for entry in _instances(admin, agent.host_id, state="firing")
            if entry["rule"]["id"] == rule["id"]
        ],
        timeout=20.0,
        what="the rule with no channels to fire",
    )
    assert firing, "the rule with no channels did not fire"
    time.sleep(5.0)
    assert not _messages_for(mailpit, agent.name), "a rule with channels: [] sent an email"
    assert not _slack_records_for(slackstub, agent.name), (
        "a rule with channels: [] sent a Slack POST"
    )


def test_slack_failure_fails_that_delivery_but_the_email_arrives(
    admin: Any, scripted_host: Any, mailpit: Any, slackstub: Any, alert_rule: Any
) -> None:
    """A stub answering 500 records the failed attempts while the email is still delivered."""
    rule = alert_rule(
        "e2e-channel-failure",
        metric="disk.used_percent",
        comparison="gt",
        threshold=DISK_THRESHOLD,
        unit="%",
        target="",
        consecutive_breaches=2,
        severity="critical",
        channels=["email", "slack"],
        channel_config={"recipients": RECIPIENTS},
    )
    mailpit.clear()
    slackstub.clear()
    # Three attempts (the agent's documented retry budget) are answered 500, which is
    # under the five failures that open the stub's circuit breaker.
    slackstub.set_mode(status=500, fail_next=3)
    try:
        agent = scripted_host("e2e-channel-failure")
        agent.report(disk_percent=99.9, hostname=agent.name)
        _await_pending(admin, agent.host_id, int(rule["id"]))
        agent.report(disk_percent=99.9, hostname=agent.name)

        messages = wait_for(
            lambda: _messages_for(mailpit, agent.name),
            timeout=40.0,
            what="the email to arrive even though the Slack channel failed",
        )
        assert len(messages) == 1, f"Mailpit holds {len(messages)} messages for {agent.name}"
        assert DISK_LABEL in str(messages[0]["Subject"]), (
            f"the email's subject is {messages[0]['Subject']!r}"
        )

        failures = wait_for(
            lambda: [
                record
                for record in _slack_records_for(slackstub, agent.name)
                if record["status_returned"] == 500
            ],
            timeout=40.0,
            what="the stub to record the failed Slack attempts",
        )
        assert len(failures) >= 1, "the stub recorded no failed attempt"
        print(
            f"MEASURE slack failure case: {len(failures)} attempt(s) answered 500 while "
            f"{len(messages)} email(s) were delivered"
        )
    finally:
        slackstub.restore()


def test_silenced_alert_stays_visible_and_sends_nothing(
    admin: Any, scripted_host: Any, mailpit: Any, slackstub: Any, alert_rule: Any
) -> None:
    """A silenced instance still fires and stays listed, and no channel is delivered to."""
    rule = alert_rule(
        "e2e-silenced",
        metric="disk.used_percent",
        comparison="gt",
        threshold=DISK_THRESHOLD,
        unit="%",
        target="",
        consecutive_breaches=2,
        severity="critical",
        channels=["email", "slack"],
        channel_config={"recipients": RECIPIENTS},
    )
    mailpit.clear()
    slackstub.clear()
    agent = scripted_host("e2e-silenced")
    agent.report(disk_percent=99.9, hostname=agent.name)
    pending = wait_for(
        lambda: [
            entry
            for entry in _instances(admin, agent.host_id, state="pending")
            if entry["rule"]["id"] == rule["id"]
        ],
        timeout=20.0,
        what="the pending instance to silence",
    )
    instance_id = int(pending[0]["instance"]["id"])

    until = iso(utc_now() + timedelta(hours=1))
    silenced = admin.post(
        f"/alerts/{instance_id}/silence", payload={"until": until, "reason": "e2e maintenance"}
    )
    assert silenced["instance"]["silenced_until"], "silencing the instance set no silenced_until"
    assert silenced["instance"]["silence_reason"] == "e2e maintenance"

    agent.report(disk_percent=99.9, hostname=agent.name)
    firing = wait_for(
        lambda: _instances(admin, agent.host_id, state="firing"),
        timeout=20.0,
        what="the silenced instance to fire and stay visible",
    )
    assert firing[0]["instance"]["id"] == instance_id
    assert firing[0]["instance"]["silenced_until"], "the firing instance lost its silence overlay"
    time.sleep(8.0)
    assert not _messages_for(mailpit, agent.name), "a silenced alert sent an email"
    assert not _slack_records_for(slackstub, agent.name), "a silenced alert sent a Slack POST"
