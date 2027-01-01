"""Acceptance row 4 — threshold alerting with email and Slack delivery (plan 0.10.2).

Reviewer action: run the ``cpu-spike`` scenario, watch the alerts page, then
Mailpit (``:8025``) and the Slack stub (``:8099``). Observable result: the alert
instance goes ``pending`` on breach 1 and ``firing`` on breach 2 (about 60 s
later), severity critical, with the observed value; Mailpit holds one message
carrying host, rule, value and threshold; the stub holds one POST with the same
facts; recovery resolves the instance and sends a resolution.

The negatives the row names: a single-sample spike does not fire (the breach
count resets), a rule with ``channels: []`` delivers nothing, a Slack stub
answering 500 marks that delivery failed while the email still arrives, and a
silenced alert stays visible and sends nothing.

How the scenario is played
--------------------------
The composed stack's simulated hosts run ``steady``; switching one to
``cpu-spike`` is a reconfiguration of its agent container, not an HTTP call.
This module enrols a host through ``POST /api/v1/hosts`` and reports for it with
the steps ``fixtures/scenarios/cpu-spike.yaml`` states, read through
``support.read_scenario`` so the fixture holds the only copy of the numbers: the
baseline, breach 1, breach 2, breach 3 and the recovery of ``cpu.usage_total``
(which the backend derives as ``100 - usage_idle``), each test playing the steps
its own assertion needs. The endpoint, the payload and the ``(host_id, sequence)``
idempotency key are exactly what ``fleetview-agent`` uses, so what is asserted is
the real evaluation, notification and delivery path. Every host enrolled here is
deleted when its test ends, so the seeded fleet of three is what the next module
reads.

Where the evidence comes from, and where it cannot
-------------------------------------------------
This API publishes no endpoint for ``notification_deliveries``, ``alert_events``
or ``alert_rule_state`` (plan 0.4.6, 0.7.3), so every assertion is made on what
is reachable:

* the instance — ``state``, ``value``, ``breach_count``, ``silenced_until`` —
  from ``GET /api/v1/alerts``;
* the transition instants from ``GET /api/v1/incidents``, whose ``alert_firing``
  and ``alert_resolved`` rows carry the ``alert_events.created_at`` of the
  transition;
* the samples themselves from ``GET /api/v1/hosts/{id}/metrics``, which is how
  the first breaching reading is dated rather than trusted;
* email delivery from Mailpit's ``/api/v1/messages`` and ``/api/v1/message/{ID}``;
* Slack delivery from the stub's ``/_recorded``, whose records carry
  ``status_returned``, so a rejected attempt is evidence rather than silence.

A delivery's ``status`` column is therefore never read. A Slack failure is proven
by the recorded attempt sequence — one delivery costs the retry policy's three
attempts, every one answered 500 — beside the email that arrived anyway; a
suppressed or silenced notification is proven by the absence of any captured
message or recorded POST over a window that spans at least one evaluation tick,
or one whole report cycle.

Timing is measured rather than asserted from the configuration: the timestamp of
the first breaching sample, the moment the instance was first observed
``pending`` and ``firing``, and the timeline's transition instant are compared,
printed through ``support.print_measurement``, and bounded by the arithmetic each
bound states (``consecutive_breaches`` report intervals, one evaluation tick, the
poll interval). No test sleeps for a fixed duration: a cadence is held by polling
the clock and a quiet window polls the two receivers throughout.
"""

from __future__ import annotations

import json
import os
import re
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import pytest
from support import (
    REPORT_INTERVAL_SECONDS,
    Api,
    Mailpit,
    ScriptedAgent,
    SlackStub,
    iso,
    parse_iso,
    print_measurement,
    read_scenario,
    utc_now,
    wait_for,
)

pytestmark = pytest.mark.e2e

# The evaluation sweep ticks every 15 s (plan 0.7.4), which is what the latency
# bounds add to the configured breach window and what a quiet window spans so a
# suppressed repeat has room to be attempted.
EVALUATION_TICK_SECONDS = 15.0

# How often the alert list and the receivers are polled, and how long each kind of
# wait may take: a transition is written inside the ingest request, a delivery is at
# most three attempts with 1 s and 2 s of backoff, and the stub's recovery gives the
# channel's next delivery the same room.
ALERT_POLL_SECONDS = 1.0
QUIET_POLL_SECONDS = 0.5
STATE_TIMEOUT_SECONDS = 30.0
DELIVERY_TIMEOUT_SECONDS = 40.0
RETRY_TIMEOUT_SECONDS = 25.0

# The windows the negative cases hold their receivers to: one evaluation tick for a
# rule that cannot deliver at all, and one whole report cycle for a silenced instance
# that is re-evaluated while the overlay is in force.
TICK_QUIET_SECONDS = EVALUATION_TICK_SECONDS
CYCLE_QUIET_SECONDS = float(REPORT_INTERVAL_SECONDS)

# The request's CPU threshold and the breach window every seeded rule carries
# (plan 0.4.6): two consecutive breaches at the 30 s cadence, about 60 s of sustained
# breach, a repeat suppressed for an hour, and both channels (plan 0.10.1).
CPU_THRESHOLD = 90.0
CPU_LABEL = "CPU above 90%"
SEEDED_BREACHES = 2
SEEDED_REPEAT_INTERVAL_SECONDS = 3600

# The four rules the seed job writes from the request's own thresholds (plan 0.4.6),
# as ``(metric, comparison, threshold, unit)``. Matched on what a rule evaluates rather
# than on its name, which an administrator can rename in the dashboard.
SEEDED_RULE_SHAPES: tuple[tuple[str, str, float | None, str], ...] = (
    ("cpu.usage_total", "gt", 90.0, "%"),
    ("disk.used_percent", "gt", 85.0, "%"),
    ("mem.used_percent", "gt", 95.0, "%"),
    ("process.present", "absent", None, ""),
)

# The cpu-spike scenario's steps, read from fixtures/scenarios/cpu-spike.yaml so the
# fixture is the only copy of the numbers: baseline 23.9, breach 1 at 94.0, breach 2 at
# 97.5, breach 3 at 91.4, recovery at 29.1. Each is ``cpu.usage_total``, which the
# backend derives as ``100 - usage_idle`` — the derivation ``read_scenario`` applies.
_CPU_SPIKE = read_scenario("cpu-spike")
SCENARIO_BASELINE = _CPU_SPIKE.steps[0].cpu_usage_total
SCENARIO_BREACH_ONE = _CPU_SPIKE.steps[1].cpu_usage_total
SCENARIO_BREACH_TWO = _CPU_SPIKE.steps[2].cpu_usage_total
SCENARIO_BREACH_THREE = _CPU_SPIKE.steps[3].cpu_usage_total
SCENARIO_RECOVERY = _CPU_SPIKE.steps[4].cpu_usage_total

# A disk threshold and reading no steady host reaches (every simulated mount sits at
# 60% or below), so a disk rule this module creates can only ever see the driver's own
# reports. Its label is what the notification renders from metric, threshold, unit and
# the instance's target — the mount path the scripted report declares — which is why
# the rule's own name and empty target never appear in a subject.
DISK_THRESHOLD = 99.5
DISK_BREACH = 99.9
DISK_RECOVERY = 30.0
DISK_MOUNT = "/"
DISK_LABEL = f"Disk above 99.5% ({DISK_MOUNT})"

# The recipient a rule this module creates notifies; a .local address, like the
# bootstrap login's, because Mailpit captures mail for any address it is handed.
RECIPIENTS = ("e2e-alerts@fleetview.local",)

# The retry budget of plan 0.4.6: three attempts per delivery, so one delivery the
# stub rejects leaves three records answered 500 in its log.
SLACK_ATTEMPTS = 3

# The facts a notification states, as both channels render them: the plain-text email
# body writes ``Observed: <value>%`` and the Slack mrkdwn block ``*Observed:* <value>%``,
# where the value is the firing step's own (SCENARIO_BREACH_TWO).
_OBSERVED_RE = re.compile(r"Observed:?\s*\*?\s*([0-9][0-9.]*\s*%)")
_THRESHOLD_RE = re.compile(r"Threshold:?\s*\*?\s*([0-9][0-9.]*\s*%)")

# The process settings whose values are secrets (plan 0.4.7). A notification must
# never carry one, and the check below reads them from the environment only to assert
# their absence: no assertion message ever quotes a value.
_CREDENTIAL_KEYS = (
    "FLEETVIEW_SMTP_USERNAME",
    "FLEETVIEW_SMTP_PASSWORD",
    "FLEETVIEW_SLACK_WEBHOOK_URL",
)


@dataclass(frozen=True, slots=True)
class Spike:
    """What driving the cpu-spike scenario's first three steps produced."""

    instance_id: int
    breach_one_at: datetime
    breach_two_at: datetime
    pending_seen: datetime
    firing_seen: datetime
    firing: dict[str, Any]


def _seeded_rule(api: Api, metric: str) -> dict[str, Any]:
    """Return the seed job's rule for ``metric``, or fail naming what was found.

    A rule this suite made is called ``e2e-*`` and is skipped here: what is looked for
    is the fleet-wide rule the seed job wrote (plan 0.4.6).
    """
    observed: list[tuple[str, str]] = []
    for entry in api.get("/alert-rules"):
        rule = entry["rule"]
        if str(rule["name"]).startswith("e2e-"):
            continue
        if rule["metric"] == metric:
            return dict(rule)
        observed.append((str(rule["name"]), str(rule["metric"])))
    message = f"the seed job wrote no rule for {metric}; rules seen: {observed!r}"
    raise AssertionError(message)


def _enable_for_host(api: Api, rule_id: int, host_id: str) -> None:
    """Enable one seeded rule for one scripted host.

    The ``scripted_host`` fixture switches every seeded fleet-wide rule off for the
    host it enrols through a per-host override, so a scripted scenario only meets the
    rule its test arranged. A test whose subject is one of the seeded rules undoes
    that override for its own host here.
    """
    answer = api.put(
        f"/alert-rules/{rule_id}/overrides/{host_id}",
        payload={"enabled": True},
    )
    assert answer["override"]["enabled"] is True, (
        f"enabling rule {rule_id} for host {host_id} stored {answer['override']!r}"
    )


def _instances(
    api: Api,
    host_id: str,
    state: str | None = None,
) -> list[dict[str, Any]]:
    """Return one host's alert instances of the last hour, newest first."""
    params: dict[str, Any] = {"host_id": host_id, "from": "-1h"}
    if state is not None:
        params["state"] = state
    return [dict(entry) for entry in api.get("/alerts", params=params)]


def _wait_instance(
    api: Api,
    host_id: str,
    rule_id: int,
    state: str,
    *,
    timeout: float = STATE_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """Wait for the instance of ``rule_id`` on ``host_id`` to reach ``state``."""

    def probe() -> dict[str, Any] | None:
        for entry in _instances(api, host_id, state=state):
            if int(entry["rule"]["id"]) == rule_id:
                return entry
        return None

    what = f"rule {rule_id}'s {state} instance on host {host_id}"
    try:
        return wait_for(probe, timeout=timeout, interval=ALERT_POLL_SECONDS, what=what)
    except AssertionError:
        observed = _instances(api, host_id)
        raise AssertionError(f"{what} never appeared; observed: {observed!r}") from None


def _incidents(api: Api, host_id: str) -> list[dict[str, Any]]:
    """Return one host's incident timeline over the last hour."""
    params = {"host_id": host_id, "from": "-1h"}
    return [dict(entry) for entry in api.get("/incidents", params=params)]


def _event_at(api: Api, host_id: str, kind: str, alert_id: int) -> datetime:
    """Wait for the timeline row ``kind`` of ``alert_id`` and return its instant."""

    def probe() -> datetime | None:
        rows = [
            row
            for row in _incidents(api, host_id)
            if row["kind"] == kind and row.get("alert_id") == alert_id
        ]
        return parse_iso(str(rows[-1]["at"])) if rows else None

    what = f"the {kind} row of alert {alert_id} on {host_id}'s timeline"
    return wait_for(
        probe,
        timeout=STATE_TIMEOUT_SECONDS,
        interval=ALERT_POLL_SECONDS,
        what=what,
    )


def _first_breaching_cpu_sample(api: Api, host_id: str) -> tuple[datetime, float]:
    """Return the instant and reading of the host's earliest breaching cpu sample.

    ``cpu.usage_total`` is derived at evaluation as ``100 - usage_idle`` and never
    stored (plan 0.7.2), so the breaching reading is the stored idle share inverted.
    """

    def probe() -> tuple[datetime, float] | None:
        payload = api.get(
            f"/hosts/{host_id}/metrics",
            params={"family": "cpu", "from": "-10m"},
        )
        for series in payload["series"]:
            if series.get("field") != "usage_idle":
                continue
            for moment, idle in series["points"]:
                total = 100.0 - float(idle)
                if total > CPU_THRESHOLD:
                    return parse_iso(str(moment)), total
        return None

    what = f"a stored cpu sample above {CPU_THRESHOLD:g}% for host {host_id}"
    return wait_for(
        probe,
        timeout=STATE_TIMEOUT_SECONDS,
        interval=ALERT_POLL_SECONDS,
        what=what,
    )


def _messages_for(mailpit: Mailpit, host_name: str) -> list[dict[str, Any]]:
    """Return the captured messages whose subject names ``host_name``."""
    found: list[dict[str, Any]] = []
    for message in mailpit.messages():
        if host_name in str(message.get("Subject", "")):
            found.append(message)
    return found


def _sole(rows: Sequence[dict[str, Any]], *, what: str) -> dict[str, Any]:
    """Assert exactly one row arrived and return it.

    One alert transition produces one notification per channel, so a receiver holding
    a second is a duplicate delivery and one holding none is a delivery that never
    happened. Both are failures, stated with the count the receiver is holding.
    """
    assert len(rows) == 1, f"{what}: the receiver holds {len(rows)}"
    return rows[0]


def _message_text(mailpit: Mailpit, message: Mapping[str, Any]) -> str:
    """Return the plain-text body of one captured message."""
    detail = mailpit.get(f"/api/v1/message/{message['ID']}")
    return str(detail.get("Text") or "")


def _slack_text(record: Mapping[str, Any]) -> str:
    """Return every readable string of one recorded POST: subject and block text.

    The stub records the parsed body beside its ``text`` member, so a fact that reached
    the webhook inside a Block Kit section is found here and not only in the subject.
    """
    parts: list[str] = [str(record.get("text") or "")]
    blocks = record.get("blocks")
    if isinstance(blocks, list):
        for block in blocks:
            if isinstance(block, Mapping):
                parts.extend(_slack_block_texts(block))
    body = record.get("body")
    if isinstance(body, Mapping) and not any(parts):
        parts.append(json.dumps(body, sort_keys=True))
    return "\n".join(part for part in parts if part)


def _slack_block_texts(block: Mapping[str, Any]) -> list[str]:
    """Return the mrkdwn strings one Block Kit block carries."""
    texts: list[str] = []
    text = block.get("text")
    if isinstance(text, Mapping):
        texts.append(str(text.get("text") or ""))
    elements = block.get("elements")
    if isinstance(elements, list):
        for element in elements:
            if isinstance(element, Mapping):
                texts.append(str(element.get("text") or ""))
    return [entry for entry in texts if entry]


def _slack_records_for(slackstub: SlackStub, host_name: str) -> list[dict[str, Any]]:
    """Return the recorded webhook POSTs that name ``host_name`` anywhere."""
    found: list[dict[str, Any]] = []
    for record in slackstub.records():
        if host_name in _slack_text(record):
            found.append(record)
    return found


def _facts(text: str) -> tuple[str, str]:
    """Return the ``(observed, threshold)`` strings one notification states."""
    observed = _OBSERVED_RE.search(text)
    threshold = _THRESHOLD_RE.search(text)
    assert observed is not None, f"the notification states no observed value: {text!r}"
    assert threshold is not None, f"the notification states no threshold: {text!r}"
    return observed.group(1).strip(), threshold.group(1).strip()


def _assert_no_credentials(text: str, *, where: str) -> None:
    """Assert one notification carries no relay or webhook secret (plan 0.4.7)."""
    lowered = text.lower()
    assert "smtp" not in lowered, f"{where} names the SMTP relay: {text!r}"
    assert "/webhook" not in lowered, f"{where} carries the webhook path: {text!r}"
    assert "slackstub" not in lowered, f"{where} names the stub host: {text!r}"
    for key in _CREDENTIAL_KEYS:
        secret = os.environ.get(key, "").strip()
        if secret:
            assert secret not in text, f"{where} carries the value of {key}"


# The alert-evaluation sweep's job name as ``GET /api/v1/system/health`` reports it
# (plan 0.7.4): every tick on the cadence above re-judges each open instance.
EVALUATION_SWEEP_JOB = "evaluation"


def _hold_until_sweep_passed(api: Api) -> None:
    """Return as soon as the alert-evaluation sweep has ticked.

    The sweep re-enqueues a firing instance's notification on every tick that sees one
    (plan 0.4.6), and the dispatcher's ``notification_state`` suppression begins only
    once the first send has recorded its outcome. A tick that lands while that send is
    still in flight — for Slack, up to a second, because the channel is serialised to
    one post per second — therefore queues a second delivery for the same transition.
    Driving a breach immediately after a tick puts the whole delivery about fourteen
    seconds before the next one, so the transition under test is delivered once.

    The wait is bounded by the sweep's own cadence: a stack whose evaluation loop never
    ticks is a defect, and the failure names the worker health it read.
    """

    started = utc_now()

    def ticked() -> bool:
        workers = api.get("/system/health").get("workers") or {}
        for job in workers.get("jobs") or []:
            if str(job.get("job")) != EVALUATION_SWEEP_JOB:
                continue
            stamp = job.get("last_run_at")
            return stamp is not None and parse_iso(str(stamp)) >= started
        return False

    try:
        wait_for(
            ticked,
            timeout=EVALUATION_TICK_SECONDS + STATE_TIMEOUT_SECONDS,
            interval=QUIET_POLL_SECONDS,
            what=f"the {EVALUATION_SWEEP_JOB} sweep to tick",
        )
    except AssertionError as error:
        observed = api.get("/system/health")
        raise AssertionError(f"{error}; system health reports {observed!r}") from None


def _hold_until(moment: datetime, *, what: str) -> None:
    """Wait until ``moment`` passes, so consecutive reports keep the report cadence.

    The wait polls the clock through :func:`support.wait_for` rather than sleeping a
    computed duration: a run whose clock steps therefore cannot overshoot the moment.
    """
    remaining = (moment - utc_now()).total_seconds()
    wait_for(
        lambda: utc_now() >= moment,
        timeout=max(remaining, 0.0) + STATE_TIMEOUT_SECONDS,
        interval=QUIET_POLL_SECONDS,
        what=what,
    )


def _watch_quiet(
    seconds: float,
    *,
    what: str,
    probe: Callable[[], Sequence[Any]],
) -> None:
    """Assert ``probe`` stays empty for ``seconds``, checking throughout the window."""
    deadline = utc_now() + timedelta(seconds=seconds)
    while True:
        found = list(probe())
        assert not found, f"{what}: {found!r}"
        if utc_now() >= deadline:
            return
        step = min(deadline, utc_now() + timedelta(seconds=QUIET_POLL_SECONDS))
        _hold_until(step, what=what)


def _nothing_for(
    agent: ScriptedAgent, mailpit: Mailpit, slackstub: SlackStub
) -> Callable[[], list[Any]]:
    """Return a probe that finds anything either receiver holds for ``agent``."""

    def probe() -> list[Any]:
        messages = _messages_for(mailpit, agent.name)
        return messages + _slack_records_for(slackstub, agent.name)

    return probe


def _repeat_probe(
    agent: ScriptedAgent,
    mailpit: Mailpit,
    slackstub: SlackStub,
    *,
    emails: set[str],
    posts: set[int],
) -> Callable[[], list[Any]]:
    """Return a probe that finds a delivery neither channel had already made.

    A suppressed repeat leaves the receiver holding exactly what was there before, so
    the probe compares against the identifiers of the deliveries already counted rather
    than against a count that a second message would silently inflate.
    """

    def probe() -> list[Any]:
        fresh_mail = [
            message
            for message in _messages_for(mailpit, agent.name)
            if str(message.get("ID")) not in emails
        ]
        fresh_posts = [
            record
            for record in _slack_records_for(slackstub, agent.name)
            if int(record.get("seq", 0)) not in posts
        ]
        return [*fresh_mail, *fresh_posts]

    return probe


def _spike_to_firing(
    api: Api,
    agent: ScriptedAgent,
    rule_id: int,
    *,
    pace: bool,
) -> Spike:
    """Play the cpu-spike scenario's baseline, breach 1 and breach 2.

    ``pace`` holds the second breaching report one report interval after the first,
    which is the cadence ``fleetview-agent`` reports at and what makes the measured
    ``pending`` to ``firing`` gap the plan's "~60 s" claim. The ingest contract does
    not need it — each report is evaluated inside its own request — so the tests whose
    subject is not that gap pass ``False``.
    """
    agent.report(cpu_total=SCENARIO_BASELINE, hostname=agent.name)
    assert not _instances(api, agent.host_id), (
        "the baseline report below the threshold opened an alert instance"
    )
    breach_one_at = utc_now()
    agent.report(
        cpu_total=SCENARIO_BREACH_ONE,
        hostname=agent.name,
        collected_at=breach_one_at,
    )
    pending = _wait_instance(api, agent.host_id, rule_id, "pending")
    pending_seen = utc_now()
    breach_two_at = utc_now()
    if pace:
        due = breach_one_at + timedelta(seconds=REPORT_INTERVAL_SECONDS)
        _hold_until(due, what="the second breaching report's cadence")
        breach_two_at = utc_now()
    agent.report(
        cpu_total=SCENARIO_BREACH_TWO,
        hostname=agent.name,
        collected_at=breach_two_at,
    )
    firing = _wait_instance(api, agent.host_id, rule_id, "firing")
    firing_seen = utc_now()
    assert firing["instance"]["id"] == pending["instance"]["id"], (
        "the second breach opened a second instance instead of firing the pending one"
    )
    return Spike(
        instance_id=int(firing["instance"]["id"]),
        breach_one_at=breach_one_at,
        breach_two_at=breach_two_at,
        pending_seen=pending_seen,
        firing_seen=firing_seen,
        firing=firing,
    )


def _wait_for_message(
    mailpit: Mailpit, agent: ScriptedAgent, *, subject: str, what: str
) -> dict[str, Any]:
    """Wait for one captured message for ``agent`` whose subject carries ``subject``."""

    def probe() -> dict[str, Any] | None:
        for message in _messages_for(mailpit, agent.name):
            if subject in str(message.get("Subject", "")):
                return message
        return None

    return wait_for(
        probe,
        timeout=DELIVERY_TIMEOUT_SECONDS,
        interval=ALERT_POLL_SECONDS,
        what=what,
    )


def _wait_for_slack(
    slackstub: SlackStub,
    agent: ScriptedAgent,
    *,
    subject: str,
    status: int,
    what: str,
) -> list[dict[str, Any]]:
    """Wait for the recorded POSTs for ``agent`` that state ``subject`` with ``status``."""

    def probe() -> list[dict[str, Any]]:
        return [
            record
            for record in _slack_records_for(slackstub, agent.name)
            if record["status_returned"] == status and subject in _slack_text(record)
        ]

    return wait_for(
        probe,
        timeout=DELIVERY_TIMEOUT_SECONDS,
        interval=ALERT_POLL_SECONDS,
        what=what,
    )


# ------------------------------------------------------------------------ receivers


@pytest.fixture(autouse=True)
def _empty_receivers(
    stack: Any,
    mailpit: Mailpit,
    slackstub: SlackStub,
) -> Iterator[None]:
    """Start and end every test with both notification receivers empty.

    An alert delivers once per channel per state transition, so "exactly one message"
    and "nothing at all" are assertions about the receiver and not about one test's
    window. Emptying both either side of each case makes every case independent of the
    order it ran in and leaves the stack clean for the module that runs next. ``stack``
    is requested so a stack that is not running skips through the suite's preflight
    rather than failing on the first clear.
    """
    mailpit.clear()
    slackstub.clear()
    yield
    mailpit.clear()
    slackstub.clear()


# --------------------------------------------------------------------------- rules


def test_seeded_rules_carry_the_request_thresholds(admin: Api) -> None:
    """The four rules the request names are seeded with its thresholds and breach window."""
    seen: list[tuple[str, str, Any, str]] = []
    for metric, comparison, threshold, unit in SEEDED_RULE_SHAPES:
        # The preflight tolerates rules this suite created (named ``e2e-*``), which
        # ``_seeded_rule`` skips: it matches the seed job's own rule for the metric.
        rule = _seeded_rule(admin, metric)
        seen.append((metric, str(comparison), rule["threshold"], str(rule["unit"])))
        detail = f"{metric} compares {rule['comparison']}"
        assert rule["comparison"] == comparison, detail
        if threshold is None:
            assert rule["threshold"] is None, f"{metric} carries a threshold"
        else:
            assert float(rule["threshold"]) == threshold, (
                f"{metric} is set to {rule['threshold']}, not the request's {threshold:g}"
            )
        assert rule["unit"] == unit, f"{metric} is in {rule['unit']!r}, not {unit!r}"
        assert rule["consecutive_breaches"] == SEEDED_BREACHES, (
            f"{metric} fires after {rule['consecutive_breaches']}"
        )
        assert rule["severity"] == "critical", f"{metric} is {rule['severity']!r}"
        assert set(rule["channels"]) == {"email", "slack"}, (
            f"{metric} notifies {rule['channels']!r}, not email and slack"
        )
        assert rule["repeat_interval_seconds"] == SEEDED_REPEAT_INTERVAL_SECONDS, (
            f"{metric} repeats every {rule['repeat_interval_seconds']}s"
        )
        config = rule.get("channel_config") or {}
        assert config.get("recipients"), f"{metric} names no email recipient"
        assert rule["enabled"] is True, f"{metric} is created disabled"
        if comparison == "absent":
            assert str(rule["target"]).strip(), f"{metric} names no watched target"
    print(f"MEASURE seeded rules: {seen!r}")


# ------------------------------------------------------------------------- spikes


def test_cpu_spike_reaches_pending_then_firing_with_measured_latency(
    admin: Api,
    scripted_host: Callable[..., ScriptedAgent],
    mailpit: Mailpit,
    slackstub: SlackStub,
) -> None:
    """Breach 1 shows pending, breach 2 fires it critically, and both are measured."""
    rule = _seeded_rule(admin, "cpu.usage_total")
    assert float(rule["threshold"]) == CPU_THRESHOLD
    assert rule["consecutive_breaches"] == SEEDED_BREACHES
    agent = scripted_host("e2e-cpu-spike")
    _enable_for_host(admin, int(rule["id"]), agent.host_id)

    spike = _spike_to_firing(admin, agent, int(rule["id"]), pace=True)

    still_pending = [
        entry
        for entry in _instances(admin, agent.host_id, state="pending")
        if entry["instance"]["id"] == spike.instance_id
    ]
    message = f"instance {spike.instance_id} is still listed pending"
    assert not still_pending, f"{message}: {still_pending!r}"
    instance = spike.firing["instance"]
    assert instance["state"] == "firing"
    assert instance["severity"] == "critical", f"severity is {instance['severity']}"
    assert float(instance["value"]) > CPU_THRESHOLD, (
        f"the firing instance carries {instance['value']}, which breaches nothing"
    )
    assert instance["breach_count"] == SEEDED_BREACHES
    assert spike.firing["rule"]["id"] == rule["id"]

    first_at, first_value = _first_breaching_cpu_sample(admin, agent.host_id)
    assert abs((first_at - spike.breach_one_at).total_seconds()) <= 1.0, (
        f"the earliest breaching sample is dated {iso(first_at)}, not the first "
        f"breaching report's {iso(spike.breach_one_at)}"
    )
    firing_at = _event_at(admin, agent.host_id, "alert_firing", spike.instance_id)

    latency = (firing_at - first_at).total_seconds()
    window = SEEDED_BREACHES * REPORT_INTERVAL_SECONDS + EVALUATION_TICK_SECONDS
    bound = (
        f"<= {window:.0f}s ({SEEDED_BREACHES} x {REPORT_INTERVAL_SECONDS}s + "
        f"{EVALUATION_TICK_SECONDS:.0f}s tick)"
    )
    print_measurement(
        "first breaching sample -> firing transition",
        [latency],
        bound=bound,
    )
    message = (
        f"the firing transition landed {latency:.1f}s after the first breaching sample; "
        f"{SEEDED_BREACHES} breaches at {REPORT_INTERVAL_SECONDS}s plus one "
        f"{EVALUATION_TICK_SECONDS:.0f}s evaluation tick allow {window:.0f}s"
    )
    assert latency <= window, message

    gap = (spike.firing_seen - spike.pending_seen).total_seconds()
    print_measurement(
        "pending observed -> firing observed",
        [gap],
        bound=f"{REPORT_INTERVAL_SECONDS}s +/- {EVALUATION_TICK_SECONDS:.0f}s",
    )
    message = (
        f"the instance was observed pending and then firing {gap:.1f}s apart; at the "
        f"{REPORT_INTERVAL_SECONDS}s cadence the two consecutive breaches are one "
        "report interval apart"
    )
    assert abs(gap - REPORT_INTERVAL_SECONDS) <= EVALUATION_TICK_SECONDS, message
    spacing = (spike.breach_two_at - spike.breach_one_at).total_seconds()
    print(
        f"MEASURE breaching samples: {first_value:.2f}% at {iso(first_at)}, then "
        f"{SCENARIO_BREACH_TWO}% {spacing:.1f}s later"
    )


def test_delivery_reaches_email_and_slack_with_the_same_facts(
    admin: Api,
    scripted_host: Callable[..., ScriptedAgent],
    mailpit: Mailpit,
    slackstub: SlackStub,
) -> None:
    """One firing alert delivers exactly once per channel and both state the same facts."""
    rule = _seeded_rule(admin, "cpu.usage_total")
    agent = scripted_host("e2e-delivery")
    _enable_for_host(admin, int(rule["id"]), agent.host_id)
    _hold_until_sweep_passed(admin)
    spike = _spike_to_firing(admin, agent, int(rule["id"]), pace=False)

    messages = wait_for(
        lambda: _messages_for(mailpit, agent.name),
        timeout=DELIVERY_TIMEOUT_SECONDS,
        interval=ALERT_POLL_SECONDS,
        what=f"Mailpit to capture the firing email for {agent.name}",
    )
    message = _sole(messages, what=f"one firing email for {agent.name}")
    subject = str(message["Subject"])
    assert subject.startswith("[FIRING]"), f"the email subject is {subject!r}"
    assert agent.name in subject and CPU_LABEL in subject, (
        f"the email subject names no host and rule: {subject!r}"
    )
    text = _message_text(mailpit, message)
    for fact in (f"Host: {agent.name}", f"Rule: {CPU_LABEL}", "Status: FIRING"):
        assert fact in text, f"the email body lacks {fact!r}: {text!r}"
    email_observed, email_threshold = _facts(text)
    assert email_threshold == "90%", f"the email states threshold {email_threshold!r}"
    # The notifier renders a reading without a trailing ``.0``
    # (notifications._format_number), which is what ``:g`` reproduces.
    expected_observed = f"{SCENARIO_BREACH_TWO:g}%"
    assert email_observed == expected_observed, (
        f"the email states observed {email_observed!r}, want {expected_observed!r}"
    )
    _assert_no_credentials(text, where="the firing email")

    records = wait_for(
        lambda: _slack_records_for(slackstub, agent.name),
        timeout=DELIVERY_TIMEOUT_SECONDS,
        interval=ALERT_POLL_SECONDS,
        what=f"the Slack stub to record the firing POST for {agent.name}",
    )
    record = _sole(records, what=f"one firing Slack POST for {agent.name}")
    status = record["status_returned"]
    assert status == 200, f"the stub answered {status}"
    slack_text = _slack_text(record)
    assert "[FIRING]" in slack_text, f"the Slack payload reads {slack_text!r}"
    assert agent.name in slack_text and CPU_LABEL in slack_text, (
        f"the Slack payload names no host and rule: {slack_text!r}"
    )
    slack_observed, slack_threshold = _facts(slack_text)
    assert (slack_observed, slack_threshold) == (email_observed, email_threshold), (
        f"the channels disagree: email {email_observed} / {email_threshold}, "
        f"slack {slack_observed} / {slack_threshold}"
    )
    _assert_no_credentials(slack_text, where="the Slack payload")
    print(
        f"MEASURE delivery facts: email observed={email_observed} "
        f"threshold={email_threshold}, slack observed={slack_observed} "
        f"threshold={slack_threshold}; {len(messages)} email(s) and "
        f"{len(records)} Slack POST(s)"
    )

    # Step 3 of the scenario, one interval on: the breach is counted again but the
    # repeat falls inside the rule's repeat_interval_seconds, so nothing is delivered.
    emails = {str(entry.get("ID")) for entry in messages}
    posts = {int(entry.get("seq", 0)) for entry in records}
    agent.report(cpu_total=SCENARIO_BREACH_THREE, hostname=agent.name)
    repeated = _wait_instance(admin, agent.host_id, int(rule["id"]), "firing")
    assert repeated["instance"]["id"] == spike.instance_id
    assert repeated["instance"]["breach_count"] == 3, (
        f"the third breach counted {repeated['instance']['breach_count']}"
    )
    observed = float(repeated["instance"]["value"])
    assert observed == pytest.approx(SCENARIO_BREACH_THREE, abs=0.11), (
        f"the suppressed repeat carries {observed}, not the third breach"
    )
    _watch_quiet(
        TICK_QUIET_SECONDS,
        what=f"a repeat delivery inside the {rule['repeat_interval_seconds']}s interval",
        probe=_repeat_probe(agent, mailpit, slackstub, emails=emails, posts=posts),
    )
    print(
        f"MEASURE repeat suppression: breach 3 counted with no delivery in "
        f"{TICK_QUIET_SECONDS:.0f}s of the {rule['repeat_interval_seconds']}s repeat "
        "interval"
    )


def test_recovery_resolves_the_instance_and_sends_a_resolution(
    admin: Api,
    scripted_host: Callable[..., ScriptedAgent],
    mailpit: Mailpit,
    slackstub: SlackStub,
) -> None:
    """A non-breaching report resolves the instance and delivers a resolution to both."""
    rule = _seeded_rule(admin, "cpu.usage_total")
    agent = scripted_host("e2e-recovery")
    _enable_for_host(admin, int(rule["id"]), agent.host_id)
    spike = _spike_to_firing(admin, agent, int(rule["id"]), pace=False)
    _wait_for_message(
        mailpit,
        agent,
        subject="[FIRING]",
        what=f"the firing email for {agent.name} before the recovery is driven",
    )
    _wait_for_slack(
        slackstub,
        agent,
        subject="[FIRING]",
        status=200,
        what=f"the firing Slack POST for {agent.name} before the recovery is driven",
    )

    recovery_at = utc_now()
    agent.report(
        cpu_total=SCENARIO_RECOVERY,
        hostname=agent.name,
        collected_at=recovery_at,
    )
    resolved = _wait_instance(admin, agent.host_id, int(rule["id"]), "resolved")
    instance = resolved["instance"]
    assert instance["id"] == spike.instance_id, "a different instance resolved"
    assert instance["resolved_at"], "the resolved instance carries no resolved_at"
    assert instance["value"] is None, "a resolved instance carries no value"
    assert instance["breach_count"] is None, "a resolved instance carries a count"
    listed = _instances(admin, agent.host_id, state="firing")
    assert not listed, f"the resolved instance is still listed as firing: {listed!r}"

    resolutions = wait_for(
        lambda: [
            message
            for message in _messages_for(mailpit, agent.name)
            if "[RESOLVED]" in str(message.get("Subject", ""))
        ],
        timeout=DELIVERY_TIMEOUT_SECONDS,
        interval=ALERT_POLL_SECONDS,
        what=f"Mailpit to capture the resolution email for {agent.name}",
    )
    resolution = _sole(resolutions, what=f"one resolution email for {agent.name}")
    subject = str(resolution["Subject"])
    assert subject.startswith("[RESOLVED]"), f"the subject is {subject!r}"
    assert agent.name in subject and CPU_LABEL in subject, (
        f"the resolution subject names no host and rule: {subject!r}"
    )
    text = _message_text(mailpit, resolution)
    for fact in (f"Host: {agent.name}", f"Rule: {CPU_LABEL}", "Status: RESOLVED"):
        assert fact in text, f"the resolution email lacks {fact!r}: {text!r}"
    assert "This alert has been resolved." in text
    _assert_no_credentials(text, where="the resolution email")

    slack_resolutions = _wait_for_slack(
        slackstub,
        agent,
        subject="[RESOLVED]",
        status=200,
        what=f"the Slack stub to record the resolution POST for {agent.name}",
    )
    what = f"one resolution POST for {agent.name}"
    resolution_post = _sole(slack_resolutions, what=what)
    slack_text = _slack_text(resolution_post)
    assert agent.name in slack_text and CPU_LABEL in slack_text, (
        f"the resolution payload names no host and rule: {slack_text!r}"
    )
    assert "This alert has been resolved." in slack_text
    _assert_no_credentials(slack_text, where="the resolution Slack payload")

    resolved_at = _event_at(admin, agent.host_id, "alert_resolved", spike.instance_id)
    latency = (resolved_at - recovery_at).total_seconds()
    bound = REPORT_INTERVAL_SECONDS + EVALUATION_TICK_SECONDS
    print_measurement(
        "first non-breaching sample -> resolution",
        [latency],
        bound=f"<= {bound:.0f}s ({REPORT_INTERVAL_SECONDS}s interval + tick)",
    )
    message = (
        f"the resolution landed {latency:.1f}s after the first non-breaching "
        f"sample; one {REPORT_INTERVAL_SECONDS}s interval and one "
        f"{EVALUATION_TICK_SECONDS:.0f}s tick allow {bound:.0f}s"
    )
    assert latency <= bound, message
    print(
        f"MEASURE deliveries for {agent.name}: "
        f"{len(_messages_for(mailpit, agent.name))} email(s) and "
        f"{len(_slack_records_for(slackstub, agent.name))} Slack POST(s) across the "
        "fire and resolve transitions"
    )


# ---------------------------------------------------------------------- negatives


def test_single_sample_spike_does_not_fire(
    admin: Api,
    scripted_host: Callable[..., ScriptedAgent],
    mailpit: Mailpit,
    slackstub: SlackStub,
) -> None:
    """One breaching report shows pending and the next report resets the breach count."""
    rule = _seeded_rule(admin, "cpu.usage_total")
    agent = scripted_host("e2e-single-spike")
    _enable_for_host(admin, int(rule["id"]), agent.host_id)

    agent.report(cpu_total=SCENARIO_BREACH_ONE, hostname=agent.name)
    pending = _wait_instance(admin, agent.host_id, int(rule["id"]), "pending")
    assert pending["instance"]["breach_count"] == 1, (
        f"the first breach counted {pending['instance']['breach_count']} breaches"
    )
    observed = float(pending["instance"]["value"])
    assert observed == pytest.approx(SCENARIO_BREACH_ONE, abs=0.11), (
        f"the pending instance carries {observed}, not the reported breach"
    )

    agent.report(cpu_total=SCENARIO_BASELINE, hostname=agent.name)
    resolved = _wait_instance(admin, agent.host_id, int(rule["id"]), "resolved")
    assert resolved["instance"]["id"] == pending["instance"]["id"]
    firing = _instances(admin, agent.host_id, state="firing")
    assert not firing, f"a single-sample spike fired the rule: {firing!r}"
    fired: list[dict[str, Any]] = []
    for row in _incidents(admin, agent.host_id):
        if row["kind"] == "alert_firing":
            fired.append(row)
    assert not fired, f"one sample opened a firing transition: {fired!r}"
    _watch_quiet(
        TICK_QUIET_SECONDS,
        what=f"a delivery for a single-sample spike on {agent.name}",
        probe=_nothing_for(agent, mailpit, slackstub),
    )
    print(
        f"MEASURE single-sample spike: breach_count reached 1 with "
        f"consecutive_breaches {rule['consecutive_breaches']}, then reset and resolved; "
        f"no delivery in a {TICK_QUIET_SECONDS:.0f}s quiet window"
    )


def test_rule_with_no_channels_fires_visibly_and_delivers_nothing(
    admin: Api,
    scripted_host: Callable[..., ScriptedAgent],
    mailpit: Mailpit,
    slackstub: SlackStub,
    alert_rule: Callable[..., dict[str, Any]],
) -> None:
    """A rule whose ``channels`` list is empty fires and notifies nobody."""
    rule = alert_rule(
        "e2e-no-channels",
        metric="disk.used_percent",
        comparison="gt",
        threshold=DISK_THRESHOLD,
        unit="%",
        target="",
        consecutive_breaches=SEEDED_BREACHES,
        severity="critical",
        channels=[],
        channel_config=None,
    )
    agent = scripted_host("e2e-no-channels")
    agent.report(disk_percent=DISK_BREACH, hostname=agent.name)
    _wait_instance(admin, agent.host_id, int(rule["id"]), "pending")
    agent.report(disk_percent=DISK_BREACH, hostname=agent.name)
    firing = _wait_instance(admin, agent.host_id, int(rule["id"]), "firing")
    instance = firing["instance"]
    assert float(instance["value"]) == pytest.approx(DISK_BREACH, abs=0.11), (
        f"the firing instance carries {instance['value']}, not the reported {DISK_BREACH}"
    )
    assert instance["breach_count"] == SEEDED_BREACHES
    assert list(rule["channels"]) == [], f"the rule stores {rule['channels']!r}"
    print(
        f"MEASURE channels: [] window: rule {rule['name']!r} needs "
        f"{rule['consecutive_breaches']} consecutive breaches and fired at "
        f"{instance['breach_count']} with {len(rule['channels'])} channel(s)"
    )
    _watch_quiet(
        TICK_QUIET_SECONDS,
        what=f"a delivery for the channel-less rule on {agent.name}",
        probe=_nothing_for(agent, mailpit, slackstub),
    )
    print(
        f"MEASURE channels: [] quiet window: no message and no Slack POST in "
        f"{TICK_QUIET_SECONDS:.0f}s after the firing transition"
    )


def test_silenced_instance_stays_visible_and_sends_nothing(
    admin: Api,
    scripted_host: Callable[..., ScriptedAgent],
    mailpit: Mailpit,
    slackstub: SlackStub,
    alert_rule: Callable[..., dict[str, Any]],
) -> None:
    """A silenced instance fires, stays listed and delivers to neither channel."""
    rule = alert_rule(
        "e2e-silenced",
        metric="disk.used_percent",
        comparison="gt",
        threshold=DISK_THRESHOLD,
        unit="%",
        target="",
        consecutive_breaches=SEEDED_BREACHES,
        severity="critical",
        channels=["email", "slack"],
        channel_config={"recipients": list(RECIPIENTS)},
    )
    agent = scripted_host("e2e-silenced")
    agent.report(disk_percent=DISK_BREACH, hostname=agent.name)
    pending = _wait_instance(admin, agent.host_id, int(rule["id"]), "pending")
    instance_id = int(pending["instance"]["id"])

    # A five-minute horizon: long enough to cover a report cycle, short enough to expire
    # on its own rather than outlive the run if a teardown were ever skipped.
    until = utc_now() + timedelta(minutes=5)
    silenced = admin.post(
        f"/alerts/{instance_id}/silence",
        payload={"until": iso(until), "reason": "e2e silence"},
    )
    assert silenced["instance"]["silenced_until"], "silencing set no silenced_until"
    assert silenced["instance"]["silence_reason"] == "e2e silence"
    try:
        agent.report(disk_percent=DISK_BREACH, hostname=agent.name)
        firing = _wait_instance(admin, agent.host_id, int(rule["id"]), "firing")
        silenced_id = firing["instance"]["id"]
        assert silenced_id == instance_id, "silencing opened another instance"
        overlay = firing["instance"]["silenced_until"]
        assert overlay, "the firing instance lost its silence overlay"
        assert parse_iso(str(overlay)) > utc_now(), f"the silence expired at {overlay}"
        listed = _instances(admin, agent.host_id, state="firing")
        assert [entry["instance"]["id"] for entry in listed] == [instance_id], (
            f"the silenced instance is not the only firing one: {listed!r}"
        )

        # Another breaching report is judged while the overlay stands, so the quiet
        # window covers a full report cycle that includes a re-evaluation.
        agent.report(disk_percent=DISK_BREACH, hostname=agent.name)
        _watch_quiet(
            CYCLE_QUIET_SECONDS,
            what=f"a delivery for the silenced alert on {agent.name}",
            probe=_nothing_for(agent, mailpit, slackstub),
        )
        still = _wait_instance(admin, agent.host_id, int(rule["id"]), "firing")
        assert still["instance"]["id"] == instance_id
        held = still["instance"]["silenced_until"]
        assert held, "evaluation cleared the silence overlay"
        print(
            f"MEASURE silence: instance {instance_id} firing and visible with no "
            f"delivery in a {CYCLE_QUIET_SECONDS:.0f}s window that judged a further "
            f"breach against {DISK_BREACH}%"
        )
    finally:
        # Best effort: the assertion below checks the outcome, so a failure here is
        # reported with the test's own failure rather than masking it.
        admin.call("POST", f"/alerts/{instance_id}/resolve", payload={"note": "e2e"})

    resolved = _wait_instance(admin, agent.host_id, int(rule["id"]), "resolved")
    assert resolved["instance"]["id"] == instance_id
    _watch_quiet(
        2.0 * ALERT_POLL_SECONDS,
        what="a delivery after an operator resolved the instance by hand",
        probe=_nothing_for(agent, mailpit, slackstub),
    )


def test_slack_failure_marks_the_delivery_failed_while_email_still_arrives(
    admin: Api,
    scripted_host: Callable[..., ScriptedAgent],
    mailpit: Mailpit,
    slackstub: SlackStub,
    alert_rule: Callable[..., dict[str, Any]],
) -> None:
    """A stub answering 500 exhausts the Slack attempts while the email is delivered."""
    rule = alert_rule(
        "e2e-slack-failure",
        metric="disk.used_percent",
        comparison="gt",
        threshold=DISK_THRESHOLD,
        unit="%",
        target="",
        consecutive_breaches=SEEDED_BREACHES,
        severity="critical",
        channels=["email", "slack"],
        channel_config={"recipients": list(RECIPIENTS)},
    )
    slackstub.set_mode(status=500)
    try:
        agent = scripted_host("e2e-slack-failure")
        _hold_until_sweep_passed(admin)
        agent.report(disk_percent=DISK_BREACH, hostname=agent.name)
        _wait_instance(admin, agent.host_id, int(rule["id"]), "pending")
        agent.report(disk_percent=DISK_BREACH, hostname=agent.name)
        _wait_instance(admin, agent.host_id, int(rule["id"]), "firing")

        # The email arrives while the Slack channel is failing: evaluation never awaits
        # delivery, and one dead channel cannot delay the other (plan 0.4.6).
        messages = wait_for(
            lambda: _messages_for(mailpit, agent.name),
            timeout=DELIVERY_TIMEOUT_SECONDS,
            interval=ALERT_POLL_SECONDS,
            what=f"the email to arrive while Slack answers 500 for {agent.name}",
        )
        message = _sole(messages, what=f"one email for {agent.name} while Slack fails")
        assert DISK_LABEL in str(message["Subject"]), (
            f"the email's subject is {message['Subject']!r}"
        )

        def rejected_attempts() -> list[dict[str, Any]]:
            recorded = [
                record
                for record in _slack_records_for(slackstub, agent.name)
                if record["status_returned"] == 500
            ]
            # Only a full retry budget is evidence of an exhausted delivery: one
            # rejected POST is the first attempt of three, not the delivery failing.
            # The count can exceed the budget, because the 15 s evaluation sweep
            # re-enqueues a firing instance and a failed delivery wrote no
            # notification_state row to suppress it.
            return recorded if len(recorded) >= SLACK_ATTEMPTS else []

        rejected = wait_for(
            rejected_attempts,
            timeout=DELIVERY_TIMEOUT_SECONDS,
            interval=ALERT_POLL_SECONDS,
            what=f"{SLACK_ATTEMPTS} rejected Slack attempts for {agent.name}",
        )
        assert len(rejected) >= SLACK_ATTEMPTS, (
            f"one delivery costs {SLACK_ATTEMPTS} attempts at the retry policy's "
            f"1 s/2 s backoff, so the stub holds at least {SLACK_ATTEMPTS} rejected "
            f"POSTs; it recorded {len(rejected)}"
        )
        accepted: list[dict[str, Any]] = []
        for record in _slack_records_for(slackstub, agent.name):
            if record["status_returned"] == 200:
                accepted.append(record)
        assert not accepted, f"the stub accepted a POST while failing: {accepted!r}"
        print(
            f"MEASURE slack failure: {len(rejected)} attempt(s) answered 500 while "
            f"{len(messages)} email(s) were delivered; no POST was accepted"
        )

        # The relay recovers: the channel's next delivery is accepted again, which is the
        # resolution the recovery report produces.
        slackstub.restore()
        recovery_at = utc_now()
        agent.report(
            disk_percent=DISK_RECOVERY,
            hostname=agent.name,
            collected_at=recovery_at,
        )
        _wait_instance(admin, agent.host_id, int(rule["id"]), "resolved")
        recovered = _wait_for_slack(
            slackstub,
            agent,
            subject="[RESOLVED]",
            status=200,
            what=f"the stub to accept the channel's next POST for {agent.name}",
        )
        _sole(recovered, what=f"one accepted resolution POST for {agent.name}")
        print(
            f"MEASURE slack recovery: the first POST the stub accepted again was "
            f"recorded within {RETRY_TIMEOUT_SECONDS:.0f}s of restoring its 200 mode"
        )
    finally:
        slackstub.restore()
    mode = slackstub.get("/_mode")
    assert mode["status"] == 200, f"the stub was left answering {mode!r}"
