"""Alert evaluation, the instance state machine and the per-host rule state.

Plan 0.4.6 fixes the whole policy this module implements, and each part of it
exists because a simpler rule would page wrongly:

* **Breaches are counted in the database, never in memory.** A rule fires only
  after ``consecutive_breaches`` consecutive evaluations breach it, so one
  spurious sample between two 30-second reports never wakes anybody. The count
  lives in ``alert_rule_state`` keyed by ``(host_id, rule_id, target)``, which is
  what lets a deploy, a crash or a restart neither reset a half-counted breach
  nor re-page an alert that already fired (plan 0.7.4).
* **One open instance per ``(host, rule, target)``.** The partial unique index
  ``uq_alert_instances_open`` holds the claim: a repeat breach updates the one
  open instance and a recovery closes it, so a flapping host cannot fill the
  table with duplicates and the dashboard shows one row per incident (plan
  0.7.2). The target is the mount path for a disk rule, the process name or
  systemd unit for an ``absent`` rule and ``''`` for the host-level CPU and
  memory rules, so the key is stable for the life of an instance.
* **The state machine has one writer.** :func:`transition` is the only code that
  changes ``alert_instances.state`` on an existing row: it writes the single
  ``alert_events`` row the incident timeline reads and publishes ``alert.state``
  and ``alert.event`` on the ``alerts`` topic. Evaluation and the operator
  actions all go through it, so no path can change a state without leaving the
  record behind (plan 0.4.6). Both callers read the row they judge under
  ``FOR UPDATE``, so a decision is always applied to the state that is still
  there: an acknowledge that loaded the row before a resolve waits for it and
  then reads it as resolved.
* **Silence is an overlay, never a state.** ``silenced_until`` suppresses
  delivery while the alert stays visible, stays open and stays in the SLA
  arithmetic (plan 0.4.6), so :func:`silence` writes an event and never touches
  ``state``.
* **Deduplication lives in exactly one place.** ``notifications.enqueue``
  decides whether a repeat is suppressed, from ``notification_state``; this
  module calls it on every firing evaluation and keeps no dedup decision of its
  own (plan 0.4.6). An acknowledged alert is the one case evaluation itself
  skips, because an acknowledged alert must not re-page at all.
* **The sweep is the safety net, not a second evaluator.** Ingest calls
  :func:`evaluate_report` with the report in hand; :func:`sweep` runs every 15 s
  (plan 0.7.4) over the stored ``alert_rule_state`` rows so a rule edit lands on
  values already stored, and counts no breach of its own: re-evaluating the same
  values produces no transition. A host whose last report is older than three
  report intervals is skipped rather than evaluated, because its metric alerts
  are left intact but not re-evaluated — the liveness worker owns the
  ``host_down`` alert (plan 0.4.6) and opens it through :func:`host_down` and
  closes it through :func:`host_up`.
* **The synthetic ``host_down`` alert has a rule of its own.** It is the one
  system-owned rule (``name`` "Host down", metric ``host.alive``): the liveness
  sweep opens its instance when a host reaches three silent intervals and the
  ingest path resolves it on the next accepted report. No report observes
  ``host.alive``, so neither :func:`evaluate_report` nor :func:`sweep` judges it
  and no per-host override can switch a host's outage alert off; the row stays as
  the instance's ``rule`` on ``GET /alerts`` while :func:`list_rules` hides it.
  An administrator retargets its notifications through :func:`update_rule`, which
  for this rule edits only ``channels`` and ``channel_config`` — the channels and
  recipients delivery reads — and keeps its metric, target and enablement immutable.

Who commits
-----------
Nothing here opens a session: every function takes the session its caller owns.
Every function except :func:`sweep` **flushes, never commits** — the caller, the
alerts routes or the ingest path, owns the transaction boundary. That ordering is
not incidental: ``notifications.enqueue`` only hands a job to its channel queue
once the transaction that wrote the delivery rows commits, so a rolled-back
evaluation delivers nothing. :func:`sweep` is the one exception: it commits each
batch of due hosts as it goes, so the ``FOR UPDATE`` row locks a batch takes are
released before the next batch's rows are read instead of being held for the
whole fleet until the worker's transaction ends. The caller's own commit after
it is a harmless no-op.

A report is the only source of observations. No function here reads a host clock:
every timestamp is the ``now`` the caller supplies (defaulting to the receipt
time, ``datetime.now(tz=UTC)``), because evaluation runs on the same loop as
ingest and the backend's own clock is what orders breaches (plan 0.4.6).
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Final

from pydantic import ValidationError
from sqlalchemy import and_, case, cast, func, literal, null, or_, select
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.db.models import (
    AlertEvent,
    AlertInstance,
    AlertRule,
    AlertRuleOverride,
    AlertRuleState,
    Comparison,
    Host,
    HostLabel,
    Metric,
)
from app.schemas.agent import AgentReport
from app.schemas.alerts import (
    AlertInstanceRead,
    AlertRuleCreate,
    AlertRuleOverridePut,
    AlertRuleOverrideRead,
    AlertRuleRead,
    AlertRuleUpdate,
    AlertRuleWithOverrides,
    AlertWithContext,
    ChannelConfig,
)
from app.schemas.common import AppError, ErrorCode, validated_host_id, validated_text
from app.schemas.hosts import HostRead
from app.services import notifications, realtime

__all__ = [
    "ACKNOWLEDGED",
    "EVENT_ACKNOWLEDGED",
    "EVENT_FIRING",
    "EVENT_RESOLVED",
    "EVENT_SILENCED",
    "FIRING",
    "HOST_DOWN_METRIC",
    "HOST_DOWN_RECIPIENTS",
    "HOST_DOWN_RULE_NAME",
    "PENDING",
    "RESOLVED",
    "SWEEP_SILENT_INTERVALS",
    "EffectiveRule",
    "Transition",
    "acknowledge",
    "create_rule",
    "effective_rule",
    "evaluate_report",
    "get_or_create_host_down_rule",
    "host_down",
    "host_up",
    "list_alerts",
    "list_rules",
    "put_override",
    "reset_alerting",
    "resolve",
    "silence",
    "sweep",
    "transition",
    "update_rule",
]

logger = logging.getLogger(__name__)

# The four instance states, spelled as ``alert_instances.state`` stores them and
# as ``app.db.models.AlertState`` declares them.
PENDING: Final[str] = "pending"
FIRING: Final[str] = "firing"
ACKNOWLEDGED: Final[str] = "acknowledged"
RESOLVED: Final[str] = "resolved"

# The incident-kind spellings ``alert_events.event_type`` carries, the same
# vocabulary ``docs/api.md`` and ``app.schemas.reports.IncidentKind`` name: the
# incident timeline reads these rows directly.
EVENT_FIRING: Final[str] = "alert_firing"
EVENT_ACKNOWLEDGED: Final[str] = "alert_acknowledged"
EVENT_RESOLVED: Final[str] = "alert_resolved"
EVENT_SILENCED: Final[str] = "alert_silenced"

# The two event names the notification dispatcher renders; its own vocabulary
# (plan 0.4.6: ``[FIRING] ...`` and ``[RESOLVED] ...``), not the incident kinds.
_NOTIFY_FIRING: Final[str] = "firing"
_NOTIFY_RESOLVED: Final[str] = "resolved"

# The state a state row holds before any breach: nothing is open, so a fresh row
# and a row whose incident closed are indistinguishable to the next evaluation.
_IDLE_STATE: Final[str] = RESOLVED

# How many report intervals a host may stay silent before the sweep stops
# re-evaluating it (plan 0.4.6, three intervals — 90 s at the 30 s default). The
# liveness sweep owns the ``host_down`` path from that point on, and evaluating a
# dead host's last stored value would keep firing alerts for a host nobody can
# measure.
SWEEP_SILENT_INTERVALS: Final[int] = 3

# The system-owned rule behind the synthetic host_down alert (plan 0.4.6, 0.10.2 row 9).
# The liveness sweep opens an instance of it when a host reaches three silent report
# intervals and the ingest path resolves it on the next accepted report. Its name is the
# operator-visible label a notification carries, its metric is the liveness metric no
# report observes, and the recipient list below is only the default the row is created
# with: the stored ``alert_rules.channel_config.recipients`` is what delivery reads
# (plan 0.4.6), and an administrator retargets it through :func:`update_rule`.
HOST_DOWN_RULE_NAME: Final[str] = "Host down"
HOST_DOWN_METRIC: Final[str] = Metric.host_alive.value
HOST_DOWN_RECIPIENTS: Final[tuple[str, ...]] = ("ops@fleetview.local",)

# The channels the host_down rule is created with and its repeat window: the seed job's
# defaults for every rule (both channels, one hour suppressed), so a host that stays
# silent pages once when it fires and repeats at most hourly, and a resolved alert
# announces its resolution because the state changed. Like the recipients above, these
# are creation defaults only; once the row exists its stored columns are authoritative.
_HOST_DOWN_CHANNELS: Final[tuple[str, ...]] = ("email", "slack")
_HOST_DOWN_REPEAT_SECONDS: Final[int] = 3600

# How many due hosts one sweep batch claims, judges and commits together. A
# batch bounds how long a tick holds the ``FOR UPDATE`` row locks of the hosts
# it read: the batch commits before the next batch's rows are read, so an ingest
# evaluation for any host waits for one batch rather than for the whole fleet's
# tick (plan 0.4.6), while the commit is still amortized over many hosts.
SWEEP_BATCH_SIZE: Final[int] = 25

# The bound on one ``GET /alerts`` page. The table has no cursor (plan 0.7.3),
# and 2,000 sits in the same order of magnitude as
# ``app.services.discovery.MAX_LIST_LIMIT``: above a fleet's complete open-alert
# set, still far below an unbounded scan of a 400-day incident history.
MAX_ALERTS: Final[int] = 2_000

# ``alert_events`` and ``alert_rule_state`` carry no note column: a note on an
# acknowledge, resolve or silence is validated for shape and then dropped, and
# the transition itself — its event row, actor and timestamp — is the record.
# The bound is the one ``AlertAckRequest`` and ``AlertResolveRequest`` declare.
NOTE_MAX_LENGTH: Final[int] = 1_000

# ``alert_instances.silence_reason`` is VARCHAR(512); the request model bounds
# the reason at 500 characters, which is the bound applied here.
SILENCE_REASON_MAX_LENGTH: Final[int] = 500

# The realtime vocabulary: the four realtime topics carry alert traffic on the
# ``alerts`` topic under these two envelope types (plan 0.4.5).
_ALERTS_TOPIC: Final[str] = realtime.TOPIC_ALERTS
_ALERT_STATE_TYPE: Final[str] = "alert.state"
_ALERT_EVENT_TYPE: Final[str] = "alert.event"

# Filesystems the plan excludes from alert evaluation: a memory-backed mount has
# no meaningful "disk full" threshold and would fire on every host that uses one
# (plan 0.4.4, 0.7.2). The report still stores it.
_TMPFS_FSTYPE: Final[str] = "tmpfs"

# The one ``systemd`` active state that means the watched unit is running; a unit
# that is ``inactive``, ``failed`` or ``activating`` is not a present service.
_ACTIVE_UNIT_STATE: Final[str] = "active"

# Error wording shared with the request models of ``app.schemas.alerts`` and
# ``app.main``'s validation envelope. None of these echoes a supplied value.
_VALIDATION_ERROR_MESSAGE: Final[str] = "the request failed validation"
_UNNAMED_FIELD: Final[str] = "body"
_LOCATION_PREFIXES: Final[frozenset[str]] = frozenset({"body", "query", "path", "header", "cookie"})
_DUPLICATE_NAME_MESSAGE: Final[str] = "an alert rule with this name already exists"
# The name the system-owned host-down rule holds; no request may create a rule under it.
_RESERVED_NAME_MESSAGE: Final[str] = "this alert rule name is reserved"
# The only members a patch may set on the system-owned host-down rule: an administrator
# retargets the host-silence notification's channels and recipients, while the rule's
# metric, comparison, target and enablement stay what the liveness sweep depends on.
_HOST_DOWN_EDITABLE_FIELDS: Final[frozenset[str]] = frozenset({"channels", "channel_config"})
_HOST_DOWN_IMMUTABLE_MESSAGE: Final[str] = (
    "only channels and channel_config may be edited on the system-owned host-down rule"
)
_RULE_NOT_FOUND_MESSAGE: Final[str] = "alert rule not found"
_HOST_NOT_FOUND_MESSAGE: Final[str] = "host not found"
_ALERT_NOT_FOUND_MESSAGE: Final[str] = "alert instance not found"
_ALERT_RESOLVED_MESSAGE: Final[str] = "alert instance is already resolved"
_UNTIL_MUST_BE_FUTURE_MESSAGE: Final[str] = "until must be in the future"
_REASON_BLANK_MESSAGE: Final[str] = "reason must not be blank"
_NOTE_TOO_LONG_MESSAGE: Final[str] = f"note must be at most {NOTE_MAX_LENGTH} characters"
_REASON_TOO_LONG_MESSAGE: Final[str] = (
    f"reason must be at most {SILENCE_REASON_MAX_LENGTH} characters"
)
_BLANK_TARGET_MESSAGE: Final[str] = "alert rule skipped: process.present rule has a blank target"
# The rule text this module hands ``validated_text`` when it probes a *stored* alert rule
# string. The probe only asks whether the character rule refuses the value and throws the
# message away — no refusal of a stored value reaches a client — so this wording names the
# column rather than a request field, which is what ``validated_text`` asks its rule text
# to do.
_STORED_TEXT_PROBE_RULE: Final[str] = (
    "a stored alert rule text may not contain control characters or unpaired surrogates"
)
# What a stored rule string the character rule refuses is replaced with while the merged
# rule is judged: one ordinary character satisfies every character and length rule a create
# body enforces while keeping the value non-blank, which is the only property the cross-field
# checks read off a text member.
_STORED_TEXT_STAND_IN: Final[str] = "x"

# Host ids whose evaluation is in flight in this process. AAP 0.4.6: an
# evaluation that arrives while the previous one for the same host is still
# running is skipped for that host rather than queued, so a slow evaluation can
# never build an alert backlog and one host's breaches are always counted in
# report order. The check-and-add runs before the first await, so two
# evaluations of one host cannot both pass it on a single event loop.
_in_flight: set[str] = set()


@dataclass(frozen=True, slots=True)
class EffectiveRule:
    """One rule as a single host is evaluated against it (plan 0.4.6).

    The rule row travels with the four values a per-host override can replace:
    an override with a NULL column inherits the rule's own value, so the
    evaluator never reads an override column directly.
    """

    rule: AlertRule
    threshold: float | None
    consecutive_breaches: int
    target: str
    enabled: bool


@dataclass(frozen=True, slots=True)
class Transition:
    """One state change this module decided on, as the caller and tests read it.

    ``from_state`` is ``None`` when the transition opened the instance, and
    ``event_type`` is ``None`` when no ``alert_events`` row was written — a
    ``pending`` instance is visible on breach one but has not fired, so it is
    announced but not recorded as an incident (plan 0.10.2 #4).
    """

    instance_id: int
    host_id: str
    rule_id: int
    target: str
    from_state: str | None
    to_state: str
    event_type: str | None
    value: float | None


@dataclass(frozen=True, slots=True)
class _NotificationRule:
    """The rule facts handed to :func:`app.services.notifications.enqueue`.

    It carries the **effective** threshold and the instance's own target rather
    than the rule row's, so a message for a host override reads "CPU above 80%"
    and a disk rule names the mount that breached. ``channel_config`` and
    ``comparison`` are read through ``getattr`` by the dispatcher, which is why
    they are declared here beside the ``RuleLike`` members.
    """

    name: str
    metric: str
    comparison: str
    threshold: float | None
    unit: str
    target: str
    severity: str
    repeat_interval_seconds: int
    channel_config: dict[str, list[str]] | None


# --------------------------------------------------------------------------- time


def _as_utc(moment: datetime) -> datetime:
    """Return ``moment`` as an aware UTC datetime, reading a naive one as UTC."""
    if moment.tzinfo is None or moment.utcoffset() is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def _moment(now: datetime | None) -> datetime:
    """Return the instant one call acts on: ``now``, or the current UTC time."""
    return datetime.now(tz=UTC) if now is None else _as_utc(now)


def _now_iso(moment: datetime) -> str:
    """Render an instant for a realtime payload."""
    return moment.isoformat()


# ------------------------------------------------------------------- rule resolution


def effective_rule(rule: AlertRule, override: AlertRuleOverride | None) -> EffectiveRule:
    """Resolve the rule one host is evaluated against.

    An override replaces only the members it sets — a NULL column means "inherit
    the rule" (plan 0.7.2) — so a host override that names only a threshold still
    takes the rule's breach count and target. ``enabled`` is replaced the same
    way (plan 0.4.6): an override that sets it decides the host on its own, which
    is what lets a rule created disabled be switched on host by host.
    """
    threshold: float | None = rule.threshold
    if override is not None and override.threshold is not None:
        threshold = override.threshold
    consecutive = int(rule.consecutive_breaches)
    if override is not None and override.consecutive_breaches is not None:
        consecutive = int(override.consecutive_breaches)
    target = str(rule.target or "")
    if override is not None and override.target is not None:
        target = str(override.target)
    enabled = bool(rule.enabled)
    if override is not None and override.enabled is not None:
        enabled = bool(override.enabled)
    return EffectiveRule(
        rule=rule,
        threshold=None if threshold is None else float(threshold),
        consecutive_breaches=consecutive,
        target=target,
        enabled=enabled,
    )


def _override_for(rule: AlertRule, host_id: str) -> AlertRuleOverride | None:
    """Return the override ``rule`` carries for ``host_id``, if any.

    ``AlertRule.overrides`` is loaded with ``selectin`` for the hosts an
    evaluation judges, so this walks a list already in memory rather than
    issuing a query per host.
    """
    for override in rule.overrides:
        if str(override.host_id) == host_id:
            return override
    return None


# -------------------------------------------------------------------- observations


def _disk_observations(report: AgentReport) -> dict[str, float]:
    """Return one value per mount path, ``tmpfs`` excluded, duplicates by max.

    Each filesystem is its own target because plan 0.4.6 gives each breaching
    mount its own instance and its own breach count. Two entries naming one path
    (a bind mount reported twice) keep the highest value: the most severe
    reading is the one the mount should be judged on, and keeping it is
    deterministic rather than depending on report order.
    """
    observed: dict[str, float] = {}
    for disk in report.metrics.disk:
        if str(disk.fstype).strip().lower() == _TMPFS_FSTYPE:
            continue
        path = str(disk.path)
        value = float(disk.used_percent)
        current = observed.get(path)
        if current is None or value > current:
            observed[path] = value
    return observed


def _process_present(report: AgentReport, target: str) -> bool:
    """Whether the watched process, or an active systemd unit, named ``target`` runs.

    A process is present by name in the process table, or as a systemd unit whose
    ``active_state`` is ``active``: a unit that exists but is ``inactive`` or
    ``failed`` is a service that is not running, which is exactly what an
    ``absent`` rule watches for (plan 0.4.6).
    """
    for process in report.inventory.processes:
        if str(process.name) == target:
            return True
    for unit in report.inventory.units:
        if str(unit.name) == target and str(unit.active_state) == _ACTIVE_UNIT_STATE:
            return True
    return False


def _observe(effective: EffectiveRule, report: AgentReport) -> dict[str, float] | None:
    """Return the observed value per target for one effective rule.

    ``None`` means the report carries no measurement for this rule's metric at
    all, which only the CPU family can do: a cycle with nothing to measure leaves
    the agent's zero CPU, which is omitted from the payload, so the report
    arrives without a ``cpu`` family rather than with a zero idle share that
    would derive into 100% busy. :func:`_evaluate` skips such a rule entirely.

    Targets with no observation are simply absent from the mapping: a mount that
    disappeared, or a process rule whose override moved the watched name, makes
    the previous target unobserved, which :func:`_breaches` treats as recovery.
    """
    metric = str(effective.rule.metric)
    if metric == Metric.cpu_usage_total.value:
        cpu = report.metrics.cpu
        if cpu is None:
            # Nothing was measured for this cycle: 100 - 0 would be a 100% busy
            # reading nobody observed.
            return None
        # ``usage_total`` is derived at evaluation and never stored (plan 0.7.2).
        return {"": 100.0 - float(cpu.usage_idle)}
    if metric == Metric.mem_used_percent.value:
        return {"": float(report.metrics.mem.used_percent)}
    if metric == Metric.disk_used_percent.value:
        return _disk_observations(report)
    if metric == Metric.process_present.value:
        target = effective.target
        if not target.strip():
            return {}
        return {target: 1.0 if _process_present(report, target) else 0.0}
    return {}


def _breaches(comparison: str, value: float | None, threshold: float | None) -> bool:
    """Whether one observation breaches a rule's comparison and threshold.

    A target not observed in this evaluation (``value is None``) is not a breach:
    the mount is gone or an override moved the watched process, and an instance
    open for that target recovers rather than firing. Equality is never a breach
    — ``gt`` fires above the threshold and ``lt`` below it, which is what makes
    "Disk > 85%" accept a disk at exactly 85% — and ``absent`` compares presence
    where ``1.0`` is present and ``0.0`` is gone (plan 0.4.6).
    """
    if value is None:
        return False
    if comparison == Comparison.absent.value:
        return value <= 0.0
    if threshold is None:
        return False
    if comparison == Comparison.gt.value:
        return value > threshold
    if comparison == Comparison.lt.value:
        return value < threshold
    return False


# ---------------------------------------------------------------------- realtime


def _publish_state(instance: AlertInstance, moment: datetime) -> None:
    """Publish ``alert.state`` for ``instance`` on the ``alerts`` topic.

    The payload carries ids, the state and the severity only — no host name, no
    metric value, nothing a browser could leak (plan 0.4.5, 0.4.7). Publishing is
    synchronous and never raises into its caller.
    """
    realtime.publish(
        _ALERTS_TOPIC,
        _ALERT_STATE_TYPE,
        {
            "instance_id": int(instance.id),
            "host_id": str(instance.host_id),
            "rule_id": int(instance.rule_id),
            "state": str(instance.state),
            "severity": str(instance.severity),
        },
        now=moment,
    )


def _publish_event(instance: AlertInstance, event_type: str, moment: datetime) -> None:
    """Publish ``alert.event`` for one transition of ``instance``."""
    realtime.publish(
        _ALERTS_TOPIC,
        _ALERT_EVENT_TYPE,
        {
            "instance_id": int(instance.id),
            "host_id": str(instance.host_id),
            "event_type": event_type,
            "at": _now_iso(moment),
        },
        now=moment,
    )


def _announce(instance: AlertInstance, event_type: str, moment: datetime) -> None:
    """Publish the state and the event of a recorded transition, in that order."""
    _publish_state(instance, moment)
    _publish_event(instance, event_type, moment)


# ------------------------------------------------------------------ transition writes


def _add_event(
    session: AsyncSession,
    instance: AlertInstance,
    event_type: str,
    value: float | None,
    actor: int | None,
    moment: datetime,
) -> AlertEvent:
    """Add the one ``alert_events`` row of a transition and return the row."""
    event = AlertEvent(
        instance_id=int(instance.id),
        event_type=event_type,
        value=value,
        actor=actor,
        created_at=moment,
    )
    session.add(event)
    return event


def _transition(
    instance: AlertInstance,
    *,
    from_state: str | None,
    to_state: str,
    event_type: str | None,
    value: float | None,
) -> Transition:
    """Describe one state change of ``instance`` for the caller that asked for it."""
    return Transition(
        instance_id=int(instance.id),
        host_id=str(instance.host_id),
        rule_id=int(instance.rule_id),
        target=str(instance.target),
        from_state=from_state,
        to_state=to_state,
        event_type=event_type,
        value=value,
    )


def _check_note(note: str | None) -> None:
    """Refuse a note longer than the request model allows, echoing nothing.

    No table holds a note, so a valid one is not persisted: the transition's own
    ``alert_events`` row with its actor and timestamp is the record. A note over
    the bound is refused here as well as by the request model, so a service
    caller cannot bypass the bound the API publishes.
    """
    if note is None:
        return
    if len(note) > NOTE_MAX_LENGTH:
        raise AppError(
            ErrorCode.validation_error,
            _VALIDATION_ERROR_MESSAGE,
            422,
            {"fields": {"note": _NOTE_TOO_LONG_MESSAGE}},
        )


async def transition(
    session: AsyncSession,
    instance: AlertInstance,
    to_state: str,
    *,
    actor: int | None = None,
    value: float | None = None,
    note: str | None = None,
    now: datetime | None = None,
) -> AlertInstance:
    """Move ``instance`` to ``to_state``, record the event and announce it.

    The single writer of a state change on an existing instance. It flushes and
    **does not commit**: the caller owns the transaction.

    Legal moves are the state machine of plan 0.4.6:

    * ``acknowledged`` from ``pending``, ``firing`` or ``acknowledged``; sets
      ``acknowledged_at`` and ``acknowledged_by``, and is idempotent — a second
      acknowledgement writes no event and leaves the first actor and instant in
      place.
    * ``resolved`` from ``pending``, ``firing`` or ``acknowledged``; sets
      ``resolved_at``.
    * ``firing`` from ``pending`` only, which is how evaluation promotes an
      instance that reached its breach count. Acknowledged and resolved
      instances are refused: an acknowledgement is a human decision that a
      re-evaluation must not silently undo.

    A transition out of ``resolved`` is a conflict, as is returning an
    acknowledged instance to ``firing``. ``note`` is validated and not stored —
    no alert table has a note column, and the transition itself is the record.
    The event row carries the incident-kind spelling the timeline reads
    (``alert_firing``, ``alert_acknowledged``, ``alert_resolved``), then
    ``alert.state`` and ``alert.event`` are published on the ``alerts`` topic.
    """
    moment = _moment(now)
    _check_note(note)
    current = str(instance.state)
    if to_state not in {PENDING, FIRING, ACKNOWLEDGED, RESOLVED}:
        raise AppError(
            ErrorCode.validation_error,
            "alert state must be one of pending, firing, acknowledged or resolved",
            422,
            {"fields": {"state": "unknown alert state"}},
        )
    if current == RESOLVED:
        raise AppError(
            ErrorCode.conflict,
            _ALERT_RESOLVED_MESSAGE,
            409,
            {"alert_id": int(instance.id)},
        )
    if to_state == current:
        # Already there: writing a second event would put a duplicate in the
        # incident timeline for something that did not happen.
        return instance
    if to_state == PENDING:
        raise AppError(
            ErrorCode.conflict,
            "an alert instance cannot transition to pending",
            409,
            {"alert_id": int(instance.id)},
        )
    if to_state == FIRING:
        if current != PENDING:
            raise AppError(
                ErrorCode.conflict,
                "only a pending alert instance can return to firing",
                409,
                {"alert_id": int(instance.id)},
            )
        instance.state = FIRING
        event_type = EVENT_FIRING
    elif to_state == ACKNOWLEDGED:
        instance.state = ACKNOWLEDGED
        instance.acknowledged_at = moment
        instance.acknowledged_by = actor
        event_type = EVENT_ACKNOWLEDGED
    else:
        instance.state = RESOLVED
        instance.resolved_at = moment
        event_type = EVENT_RESOLVED
    _add_event(session, instance, event_type, value, actor, moment)
    await session.flush()
    _announce(instance, event_type, moment)
    return instance


# ------------------------------------------------------------------ notifications


async def _notify(
    session: AsyncSession,
    instance: AlertInstance,
    rule: AlertRule,
    effective: EffectiveRule,
    host: Host,
    event_type: str,
    value: float | None,
    moment: datetime,
) -> None:
    """Queue one delivery per configured channel for a transition of ``instance``.

    Called after the transition has been flushed inside the caller's transaction:
    :func:`app.services.notifications.enqueue` writes the delivery rows and hands
    the job to its channel queue only once that transaction commits, so a
    rollback delivers nothing. Whether a repeat actually sends is the
    dispatcher's decision, read from ``notification_state`` — never a decision
    made here (plan 0.4.6).
    """
    view = _NotificationRule(
        name=str(rule.name),
        metric=str(rule.metric),
        comparison=str(rule.comparison),
        threshold=effective.threshold,
        unit=str(rule.unit),
        target=str(instance.target),
        severity=str(rule.severity),
        repeat_interval_seconds=int(rule.repeat_interval_seconds),
        channel_config=rule.channel_config,
    )
    await notifications.enqueue(
        session,
        instance=instance,
        rule=view,
        host=host,
        channels=list(rule.channels or []),
        event_type=event_type,
        value=value,
        now=moment,
    )


# ----------------------------------------------------------- synthetic host_down alert


async def get_or_create_host_down_rule(session: AsyncSession) -> AlertRule:
    """Return the system-owned rule the synthetic ``host_down`` alert belongs to.

    The row is created on first use, under :data:`HOST_DOWN_RULE_NAME` and the liveness
    metric :data:`HOST_DOWN_METRIC`, because the API refuses that metric by design:
    :class:`app.schemas.alerts.AlertRuleCreate` names only the four operator metrics. It
    is system-owned — :func:`host_down` and :func:`host_up` are the only paths that open
    and close its instances, :func:`list_rules` hides it from the rules screen so no
    operator can delete it, and it still travels as the ``rule`` of every host-down alert
    in :func:`list_alerts` and ``GET /alerts``. An administrator retargets its
    notifications through :func:`update_rule`, which for this rule edits only its
    ``channels`` and ``channel_config``. An existing row is returned untouched:
    :data:`HOST_DOWN_RECIPIENTS` and ``_HOST_DOWN_CHANNELS`` are the values a new row
    starts with, and once created the stored row is authoritative.

    Two callers can reach a fresh database at once — the liveness sweep and the seed run
    — and ``alert_rules.name`` is unique, so a create raced by the other caller surfaces
    as an ``IntegrityError`` on ``uq_alert_rules_name``: the caller's savepoint rolls
    that create back and the next tick retries and finds the row. Flushes and **does not
    commit**: the caller owns the transaction.
    """
    # Found by its metric and not by its name: ``host.alive`` is the identity only this
    # rule can carry (no request body may set it and the name is reserved), so a row
    # edited into another metric can never be mistaken for the system-owned one.
    statement = select(AlertRule).where(AlertRule.metric == HOST_DOWN_METRIC)
    existing = (await session.execute(statement)).scalars().first()
    if existing is not None:
        return existing
    rule = AlertRule(
        name=HOST_DOWN_RULE_NAME,
        metric=HOST_DOWN_METRIC,
        comparison="absent",
        threshold=None,
        unit="",
        target="",
        consecutive_breaches=1,
        severity="critical",
        channels=list(_HOST_DOWN_CHANNELS),
        channel_config={"recipients": list(HOST_DOWN_RECIPIENTS)},
        repeat_interval_seconds=_HOST_DOWN_REPEAT_SECONDS,
        enabled=True,
    )
    session.add(rule)
    await session.flush()
    return rule


async def host_down(
    session: AsyncSession,
    host: Host,
    *,
    opened_at: datetime,
    now: datetime | None = None,
) -> Transition | None:
    """Open the synthetic ``host_down`` alert for a host the liveness sweep found silent.

    Called inside the same savepoint as :func:`app.services.uptime.mark_down`, with
    ``opened_at`` the backdated threshold instant ``last_report_at + 3 * intervals``, so
    the incident's ``started_at`` matches the ``down`` availability interval the sweep
    opens and the SLA report counts the outage from ``alert_instances`` (plan 0.4.6,
    0.10.2 row 9). A repeat tick while an instance is open is a no-op — no second row,
    event or notification.

    The open instance is looked for with a plain read and the partial unique index
    ``uq_alert_instances_open`` is the claim: it is what keeps the one-instance rule
    every metric alert keeps, and a concurrent opener that slips past the read fails the
    index and rolls back in its caller's savepoint. Locking the instance here would
    invert the lock order ingest takes — the liveness sweep holds the host row first and
    ingest holds the open alert instances first — and two transactions that cross those
    two rows deadlock inside PostgreSQL.

    Flushes and **does not commit**: the caller's savepoint owns the transaction, so a
    failure anywhere in the host's transition rolls the instance back with the interval.
    """
    moment = _moment(now)
    rule = await get_or_create_host_down_rule(session)
    open_instance = (
        (
            await session.execute(
                select(AlertInstance).where(
                    AlertInstance.host_id == str(host.id),
                    AlertInstance.rule_id == int(rule.id),
                    AlertInstance.target == "",
                    AlertInstance.state != RESOLVED,
                )
            )
        )
        .scalars()
        .first()
    )
    if open_instance is not None:
        return None
    instance = AlertInstance(
        host_id=str(host.id),
        rule_id=int(rule.id),
        target="",
        state=FIRING,
        severity=str(rule.severity),
        started_at=opened_at,
    )
    session.add(instance)
    await session.flush()
    _add_event(session, instance, EVENT_FIRING, None, None, moment)
    await session.flush()
    _announce(instance, EVENT_FIRING, moment)
    await _notify(
        session,
        instance,
        rule,
        effective_rule(rule, None),
        host,
        _NOTIFY_FIRING,
        None,
        moment,
    )
    return _transition(
        instance, from_state=None, to_state=FIRING, event_type=EVENT_FIRING, value=None
    )


async def host_up(
    session: AsyncSession, host: Host, *, now: datetime | None = None
) -> Transition | None:
    """Resolve the synthetic ``host_down`` alert an accepted report recovers from.

    Called by :mod:`app.services.ingest` immediately after
    :func:`app.services.uptime.mark_up` on the accepted report that lifts the host back
    to ``up``. The lookup is one indexed read joined to the rule by its liveness metric
    and returns ``None`` when the host has no open host_down instance — the common path,
    where the call costs one statement and writes nothing. A per-host override never
    applies, because the rule is system-owned and no report observes its metric.

    The transition records the ``alert_resolved`` event and sets ``resolved_at``, and
    the resolution is delivered only when the channels were told about the firing — the
    same rule :func:`_advance` follows, so a state that never sent a firing announces no
    resolution. Flushes and **does not commit**: the caller owns the transaction.
    """
    moment = _moment(now)
    open_instance = (
        (
            await session.execute(
                select(AlertInstance)
                .join(AlertRule, AlertRule.id == AlertInstance.rule_id)
                .where(
                    AlertInstance.host_id == str(host.id),
                    AlertRule.metric == HOST_DOWN_METRIC,
                    AlertInstance.state != RESOLVED,
                )
                .with_for_update(of=AlertInstance)
            )
        )
        .scalars()
        .first()
    )
    if open_instance is None:
        return None
    rule = await session.get(AlertRule, int(open_instance.rule_id))
    previous = str(open_instance.state)
    await transition(session, open_instance, RESOLVED, now=moment)
    if previous in (FIRING, ACKNOWLEDGED) and rule is not None:
        await _notify(
            session,
            open_instance,
            rule,
            effective_rule(rule, None),
            host,
            _NOTIFY_RESOLVED,
            None,
            moment,
        )
    return _transition(
        open_instance,
        from_state=previous,
        to_state=RESOLVED,
        event_type=EVENT_RESOLVED,
        value=None,
    )


# ----------------------------------------------------------------------- evaluation


def _write_state(
    state_row: AlertRuleState,
    *,
    breach_count: int,
    state: str,
    last_value: float | None,
    moment: datetime,
) -> None:
    """Write the judged fields onto ``state_row`` only when one of them changes.

    ``alert_rule_state`` is written only when a state changes (plan 0.3.2):
    re-judging the same value against the same rule leaves the row untouched —
    no ``UPDATE`` and no ``last_evaluated_at`` stamp — which is what keeps the
    15-second sweep a read-only pass over an unchanged fleet (plan 0.7.4). A row
    that has never been evaluated carries no ``last_evaluated_at`` yet and is
    always stamped, so its first evaluation is recorded even when the judged
    values match the defaults the row was created with.
    """
    changed = (
        int(state_row.breach_count or 0) != breach_count
        or str(state_row.state) != state
        or state_row.last_value != last_value
        or state_row.last_evaluated_at is None
    )
    if not changed:
        return
    state_row.breach_count = breach_count
    state_row.state = state
    state_row.last_value = last_value
    state_row.last_evaluated_at = moment


async def _advance(
    session: AsyncSession,
    *,
    host: Host,
    rule: AlertRule,
    effective: EffectiveRule,
    target: str,
    value: float | None,
    state_row: AlertRuleState,
    instance: AlertInstance | None,
    moment: datetime,
    advance: bool,
) -> Transition | None:
    """Judge one ``(rule, target)`` of one host by one evaluation.

    ``advance`` counts a breach on the state row, which is what ingest's
    evaluation does; the 15-second sweep passes ``False`` because it re-judges a
    value that was already counted, against the rule's current definition.

    The state row is written through :func:`_write_state` only when a judged
    field changes, and nothing here flushes a state row: the one flush of an
    evaluation is the caller's, so a multi-target report costs one batched
    ``UPDATE`` rather than one round trip per target. The two places that open a
    new instance do flush, because the instance's generated id is needed for its
    event row, its realtime payload and its deliveries before this returns.

    Returns the transition taken, or ``None`` when the state did not change.
    """
    host_id = str(host.id)
    rule_id = int(rule.id)
    if _breaches(str(rule.comparison), value, effective.threshold):
        count = int(state_row.breach_count or 0)
        if advance:
            count += 1
        needed = int(effective.consecutive_breaches)
        if instance is None:
            if count >= needed:
                _write_state(
                    state_row,
                    breach_count=count,
                    state=FIRING,
                    last_value=value,
                    moment=moment,
                )
                opened = AlertInstance(
                    host_id=host_id,
                    rule_id=rule_id,
                    target=target,
                    state=FIRING,
                    severity=str(rule.severity),
                    started_at=moment,
                )
                session.add(opened)
                await session.flush()
                _add_event(session, opened, EVENT_FIRING, value, None, moment)
                await session.flush()
                _announce(opened, EVENT_FIRING, moment)
                await _notify(session, opened, rule, effective, host, _NOTIFY_FIRING, value, moment)
                return _transition(
                    opened,
                    from_state=None,
                    to_state=FIRING,
                    event_type=EVENT_FIRING,
                    value=value,
                )
            # Breaching under the count: the instance is visible as ``pending``
            # on breach one (plan 0.10.2 #4) but nothing is recorded as an
            # incident and nothing is sent, because the alert has not fired.
            _write_state(
                state_row,
                breach_count=count,
                state=PENDING,
                last_value=value,
                moment=moment,
            )
            opened = AlertInstance(
                host_id=host_id,
                rule_id=rule_id,
                target=target,
                state=PENDING,
                severity=str(rule.severity),
                started_at=moment,
            )
            session.add(opened)
            await session.flush()
            _publish_state(opened, moment)
            return _transition(
                opened, from_state=None, to_state=PENDING, event_type=None, value=value
            )
        current = str(instance.state)
        if current == PENDING:
            if count >= needed:
                await transition(session, instance, FIRING, value=value, now=moment)
                _write_state(
                    state_row,
                    breach_count=count,
                    state=FIRING,
                    last_value=value,
                    moment=moment,
                )
                await _notify(
                    session, instance, rule, effective, host, _NOTIFY_FIRING, value, moment
                )
                return _transition(
                    instance,
                    from_state=PENDING,
                    to_state=FIRING,
                    event_type=EVENT_FIRING,
                    value=value,
                )
            _write_state(
                state_row,
                breach_count=count,
                state=PENDING,
                last_value=value,
                moment=moment,
            )
            return None
        if current == FIRING:
            # Already firing: re-enqueue so the dispatcher's own
            # ``notification_state`` suppression decides whether the repeat
            # interval has elapsed. Dedup lives in exactly one place.
            _write_state(
                state_row,
                breach_count=count,
                state=FIRING,
                last_value=value,
                moment=moment,
            )
            await _notify(session, instance, rule, effective, host, _NOTIFY_FIRING, value, moment)
            return None
        # The three open states are pending, firing and acknowledged: a resolved
        # row is never loaded as open and the CHECK constraint closes the set.
        # An acknowledged alert must not re-page, so nothing is enqueued.
        _write_state(
            state_row,
            breach_count=count,
            state=ACKNOWLEDGED,
            last_value=value,
            moment=moment,
        )
        return None
    if instance is not None:
        previous = str(instance.state)
        await transition(session, instance, RESOLVED, value=value, now=moment)
        _write_state(
            state_row,
            breach_count=0,
            state=RESOLVED,
            last_value=value,
            moment=moment,
        )
        if previous in (FIRING, ACKNOWLEDGED):
            # Only a state the channels were told about has a resolution to
            # announce: a pending instance never sent a firing, so closing it is
            # recorded in the event log alone — the same rule the manual resolve
            # in :func:`resolve` follows.
            await _notify(session, instance, rule, effective, host, _NOTIFY_RESOLVED, value, moment)
        return _transition(
            instance,
            from_state=previous,
            to_state=RESOLVED,
            event_type=EVENT_RESOLVED,
            value=value,
        )
    _write_state(
        state_row,
        breach_count=0,
        state=RESOLVED,
        last_value=value,
        moment=moment,
    )
    return None


def _group_states(
    rows: list[AlertRuleState],
) -> dict[str, dict[int, dict[str, AlertRuleState]]]:
    """Index state rows by host, then rule, then target."""
    grouped: dict[str, dict[int, dict[str, AlertRuleState]]] = {}
    for row in rows:
        grouped.setdefault(str(row.host_id), {}).setdefault(int(row.rule_id), {})[
            str(row.target)
        ] = row
    return grouped


def _group_instances(
    rows: list[AlertInstance],
) -> dict[str, dict[int, dict[str, AlertInstance]]]:
    """Index open instances by host, then rule, then target."""
    grouped: dict[str, dict[int, dict[str, AlertInstance]]] = {}
    for row in rows:
        grouped.setdefault(str(row.host_id), {}).setdefault(int(row.rule_id), {})[
            str(row.target)
        ] = row
    return grouped


async def _state_rows_for(
    session: AsyncSession, host_ids: list[str]
) -> dict[str, dict[int, dict[str, AlertRuleState]]]:
    """Load the state rows of ``host_ids`` under a row lock, in one statement.

    ``FOR UPDATE`` holds the rows the evaluation is about to judge until the
    caller's transaction ends, so a report and the 15-second sweep cannot both
    read the same breach count and each count the same report. The rows are
    ordered by their whole key so two transactions always take the locks in one
    order and cannot deadlock.
    """
    if not host_ids:
        return {}
    rows = (
        (
            await session.execute(
                select(AlertRuleState)
                .where(AlertRuleState.host_id.in_(host_ids))
                .order_by(
                    AlertRuleState.host_id,
                    AlertRuleState.rule_id,
                    AlertRuleState.target,
                )
                .with_for_update()
            )
        )
        .scalars()
        .all()
    )
    return _group_states(list(rows))


async def _open_instances_for(
    session: AsyncSession, host_ids: list[str]
) -> dict[str, dict[int, dict[str, AlertInstance]]]:
    """Load the non-resolved instances of ``host_ids`` under a row lock.

    Locked for the same reason as the state rows: the instance a decision applies
    to must be the one that is still there when the decision is written. A
    concurrent operator acknowledge or resolve waits for this transaction and the
    next evaluation reads the state that was committed — a resolved instance is
    excluded by the ``state`` filter, so a manual resolve is never overwritten.
    """
    if not host_ids:
        return {}
    rows = (
        (
            await session.execute(
                select(AlertInstance)
                .where(
                    AlertInstance.host_id.in_(host_ids),
                    AlertInstance.state != RESOLVED,
                )
                .order_by(AlertInstance.id)
                .with_for_update()
            )
        )
        .scalars()
        .all()
    )
    return _group_instances(list(rows))


async def _load_rules(session: AsyncSession, host_ids: Sequence[str]) -> dict[int, AlertRule]:
    """Load every rule with the overrides of ``host_ids``, keyed by id.

    ``AlertRule.overrides`` is loaded with ``selectin``, and its companion
    statement is filtered to the hosts being judged, so one report or one sweep
    tick transfers only the overrides that can apply to those hosts instead of
    every host's override row; nothing here issues a query per rule or per host.
    ``populate_existing`` makes that filtered collection the one the rule row
    carries: a session re-uses the identity-mapped row across loads, and without
    it a later load for other hosts would keep the first load's overrides.
    Disabled rules are loaded too: whether a rule applies to a host is decided by
    :func:`effective_rule`, because a host override may switch a rule that is off
    globally on for that one host (plan 0.4.6).
    """
    stmt = (
        select(AlertRule)
        .options(
            selectinload(AlertRule.overrides.and_(AlertRuleOverride.host_id.in_(list(host_ids))))
        )
        .order_by(AlertRule.id)
        .execution_options(populate_existing=True)
    )
    rows = (await session.execute(stmt)).scalars().all()
    return {int(rule.id): rule for rule in rows}


async def evaluate_report(
    host: Host,
    report: AgentReport,
    *,
    session: AsyncSession,
    now: datetime | None = None,
) -> list[Transition]:
    """Evaluate one accepted report against every rule and return the transitions.

    Called by the ingest path with the report in hand, inside the transaction
    that will commit the report: this function flushes and **does not commit**.
    The call shape — host and report positionally, ``session`` and ``now`` by
    keyword — is the one ``app.services.ingest`` declares for its evaluator
    hook, so the two sides agree without either importing the other.

    Evaluation is guarded per host: an evaluation that arrives while the previous
    one for the same host is still running is skipped for that host and returns
    no transitions, so a slow evaluation cannot build an alert backlog and a
    host's breaches are always counted in report order (plan 0.4.6). Every
    timestamp is ``now`` — the backend receipt time — never a host clock.
    """
    host_id = str(host.id)
    if host_id in _in_flight:
        logger.info(
            "alert evaluation skipped: the previous evaluation is still running",
            extra={"host_id": host_id},
        )
        return []
    _in_flight.add(host_id)
    try:
        return await _evaluate(session, host, report, _moment(now))
    finally:
        _in_flight.discard(host_id)


async def _evaluate(
    session: AsyncSession, host: Host, report: AgentReport, moment: datetime
) -> list[Transition]:
    """Evaluate every rule that applies to this host against one report at ``moment``."""
    host_id = str(host.id)
    rules = await _load_rules(session, [host_id])
    states = await _state_rows_for(session, [host_id])
    instances = await _open_instances_for(session, [host_id])
    host_states = states.get(host_id, {})
    host_instances = instances.get(host_id, {})
    transitions: list[Transition] = []
    judged = False
    for rule_id, rule in rules.items():
        if str(rule.metric) == HOST_DOWN_METRIC:
            # The system-owned host_down rule: no report observes ``host.alive``, and
            # the skip sits before the override resolution so a per-host override can
            # never switch a host's outage alert on or off. :func:`host_down` and
            # :func:`host_up` own the rule's instances.
            continue
        effective = effective_rule(rule, _override_for(rule, host_id))
        if not effective.enabled:
            # A rule switched off for this host is not evaluated and any open
            # instance it left behind stays exactly as it is.
            continue
        if str(rule.metric) == Metric.process_present.value and not effective.target.strip():
            logger.warning(_BLANK_TARGET_MESSAGE, extra={"rule_id": rule_id, "host_id": host_id})
            continue
        observations = _observe(effective, report)
        if observations is None:
            # This report carries no measurement for the rule's metric, so the
            # rule is not judged at all: no breach is counted, no pending
            # instance is opened, and an already-open instance is neither
            # advanced nor resolved. Treating the absent value as non-breaching
            # would resolve a firing instance whenever an agent restarts, and
            # passing ``value=None`` to :func:`_advance` would do the same; the
            # 15-second sweep keeps judging the stored ``last_value``.
            continue
        rule_states = host_states.get(rule_id, {})
        rule_instances = host_instances.get(rule_id, {})
        # Observed targets, stored targets and open instances together: a target
        # that vanished from the report still has to be re-judged so its
        # instance can recover, and a target only ever seen before must too.
        targets = sorted(set(observations) | set(rule_states) | set(rule_instances))
        for target in targets:
            judged = True
            state_row = rule_states.get(target)
            if state_row is None:
                state_row = AlertRuleState(
                    host_id=host_id,
                    rule_id=rule_id,
                    target=target,
                    breach_count=0,
                    state=_IDLE_STATE,
                    last_value=None,
                    last_evaluated_at=None,
                )
                session.add(state_row)
            transition = await _advance(
                session,
                host=host,
                rule=rule,
                effective=effective,
                target=target,
                value=observations.get(target),
                state_row=state_row,
                instance=rule_instances.get(target),
                moment=moment,
                advance=True,
            )
            if transition is not None:
                transitions.append(transition)
    if judged:
        # One flush for the whole evaluation: the dirty state rows of every
        # target go to PostgreSQL as a single batched statement, never one per
        # target. Nothing judged means nothing was written, so no flush runs.
        await session.flush()
    return transitions


async def sweep(session: AsyncSession, *, now: datetime | None = None) -> list[Transition]:
    """Re-evaluate stored rule state for the hosts the sweep still owns.

    The 15-second safety net of plan 0.4.6 and 0.7.4. It judges the value already
    stored in ``alert_rule_state.last_value`` against the rule's **current**
    effective definition and takes every transition that still applies — a
    lowered threshold promotes a pending instance to firing, a raised threshold
    or a vanished value resolves an open one — without counting a breach of its
    own, so re-evaluating an unchanged value produces no transition and writes no
    state row. A firing instance still re-enqueues its repeat firing just as
    ingest does, which :func:`app.services.notifications.enqueue` suppresses
    through ``notification_state`` — incrementing ``suppressed_count`` and
    writing no delivery row — until ``repeat_interval_seconds`` elapses.

    A host is skipped when it has never reported (there is nothing to judge) and
    when its last report is more than :data:`SWEEP_SILENT_INTERVALS` report
    intervals old: from that point the liveness sweep owns the host and its
    metric alerts are left intact but not re-evaluated (plan 0.4.6). A host
    whose evaluation is in flight is skipped for the same reason ingest skips
    one, and the claim a host holds is taken before its state rows are read, so a
    report that lands mid-tick is never judged against the copy of the state it
    has already advanced.

    The due hosts are judged in batches of :data:`SWEEP_BATCH_SIZE`, and each
    batch **commits** before the next one is claimed: the ``FOR UPDATE`` locks a
    batch takes are held for that batch alone, so an ingest evaluation for any
    host waits for one batch rather than for the whole fleet's tick. No host in a
    later batch holds an in-flight claim while an earlier batch runs, so a report
    for it is evaluated normally. The caller's own commit afterwards is a no-op.
    """
    moment = _moment(now)
    host_ids_with_state = select(AlertRuleState.host_id).distinct()
    hosts = (
        (
            await session.execute(
                select(Host).where(Host.id.in_(host_ids_with_state)).order_by(Host.id)
            )
        )
        .scalars()
        .all()
    )
    due: list[Host] = []
    for host in hosts:
        last_report_at = host.last_report_at
        if last_report_at is None:
            # Never reported, so no value was ever observed for it.
            continue
        interval = int(host.report_interval_seconds)
        silence = moment - _as_utc(last_report_at)
        if silence > timedelta(seconds=SWEEP_SILENT_INTERVALS * interval):
            logger.debug(
                "alert sweep skipped host: last report is %d s old",
                int(silence.total_seconds()),
                extra={"host_id": str(host.id)},
            )
            continue
        due.append(host)
    if not due:
        return []
    rules = await _load_rules(session, [str(host.id) for host in due])
    transitions: list[Transition] = []
    for start in range(0, len(due), SWEEP_BATCH_SIZE):
        batch = due[start : start + SWEEP_BATCH_SIZE]
        claimed: list[Host] = []
        for host in batch:
            host_id = str(host.id)
            if host_id in _in_flight:
                logger.info(
                    "alert sweep skipped host: an evaluation for it is still running",
                    extra={"host_id": host_id},
                )
                continue
            _in_flight.add(host_id)
            claimed.append(host)
        if not claimed:
            continue
        try:
            # The claim is taken before the rows are read, not after: an ingest
            # evaluation that ran between the read and the judgement would leave
            # this tick judging a copy of the state it has already advanced, and
            # the two could take the same transition twice.
            batch_ids = [str(host.id) for host in claimed]
            states = await _state_rows_for(session, batch_ids)
            instances = await _open_instances_for(session, batch_ids)
            for host in claimed:
                host_id = str(host.id)
                host_states = states.get(host_id, {})
                host_instances = instances.get(host_id, {})
                for rule_id in sorted(host_states):
                    rule = rules.get(rule_id)
                    if rule is None:
                        continue
                    if str(rule.metric) == HOST_DOWN_METRIC:
                        # System-owned: the liveness worker owns this rule through
                        # :func:`host_down` and :func:`host_up`, never the metric sweep.
                        continue
                    effective = effective_rule(rule, _override_for(rule, host_id))
                    if not effective.enabled:
                        continue
                    if (
                        str(rule.metric) == Metric.process_present.value
                        and not effective.target.strip()
                    ):
                        logger.warning(
                            _BLANK_TARGET_MESSAGE,
                            extra={"rule_id": rule_id, "host_id": host_id},
                        )
                        continue
                    rule_instances = host_instances.get(rule_id, {})
                    for target in sorted(host_states[rule_id]):
                        state_row = host_states[rule_id][target]
                        transition = await _advance(
                            session,
                            host=host,
                            rule=rule,
                            effective=effective,
                            target=target,
                            value=state_row.last_value,
                            state_row=state_row,
                            instance=rule_instances.get(target),
                            moment=moment,
                            advance=False,
                        )
                        if transition is not None:
                            transitions.append(transition)
            await session.flush()
            # Committing the batch releases its ``FOR UPDATE`` locks before the
            # next batch's rows are read, so an ingest evaluation waits for one
            # batch rather than for the whole fleet's tick.
            await session.commit()
        finally:
            for host in claimed:
                _in_flight.discard(str(host.id))
    return transitions


# ------------------------------------------------------------------- operator actions


async def _load_instance(session: AsyncSession, alert_id: int) -> AlertInstance:
    """Return the alert instance ``alert_id`` under a row lock, or raise the 404.

    ``FOR UPDATE`` is what keeps two operators from interleaving: the second
    acknowledge, resolve or silence waits for the first transaction to end and
    then reads the state it committed, so an acknowledge that loaded the row
    before a resolve cannot write ``acknowledged`` over the resolved instance —
    which would leave a resolved alert open again and hold the partial unique
    index ``uq_alert_instances_open`` against the next breach. The lock lasts no
    longer than the caller's transaction, and nothing here awaits the network
    while it is held.
    """
    instance = await session.get(AlertInstance, alert_id, with_for_update=True)
    if instance is None:
        raise AppError(
            ErrorCode.not_found,
            _ALERT_NOT_FOUND_MESSAGE,
            404,
            {"alert_id": alert_id},
        )
    return instance


async def _instance_key(session: AsyncSession, alert_id: int) -> tuple[str, int, str]:
    """Return the ``(host_id, rule_id, target)`` of ``alert_id`` without locking it.

    :func:`resolve` needs the triple to lock the rule-state row before the
    instance. Evaluation takes ``alert_rule_state`` locks first, ordered by their
    whole key, and ``alert_instances`` locks second, ordered by id; a resolve
    that took the instance first could deadlock against an evaluation holding
    the state row while it waits for the instance. The read is plain — every
    column of the key is immutable once inserted — and an unknown id is the same
    404 :func:`_load_instance` raises.
    """
    row = (
        await session.execute(
            select(AlertInstance.host_id, AlertInstance.rule_id, AlertInstance.target).where(
                AlertInstance.id == alert_id
            )
        )
    ).first()
    if row is None:
        raise AppError(
            ErrorCode.not_found,
            _ALERT_NOT_FOUND_MESSAGE,
            404,
            {"alert_id": alert_id},
        )
    return str(row.host_id), int(row.rule_id), str(row.target)


async def _lock_state_row(
    session: AsyncSession, host_id: str, rule_id: int, target: str
) -> AlertRuleState | None:
    """Load the rule-state row of one ``(host, rule, target)`` triple under ``FOR UPDATE``.

    ``None`` when the triple has no state row: a state row is only created by an
    evaluation, so an operator resolving an instance that never had one leaves it
    absent rather than inventing a zero count for it.
    """
    stmt = (
        select(AlertRuleState)
        .where(
            AlertRuleState.host_id == host_id,
            AlertRuleState.rule_id == rule_id,
            AlertRuleState.target == target,
        )
        .with_for_update()
    )
    return (await session.execute(stmt)).scalars().first()


async def _stored_state(
    session: AsyncSession, instance: AlertInstance
) -> tuple[float | None, int] | None:
    """Return ``(last_value, breach_count)`` of the instance's state row, if any.

    ``AlertInstanceRead.value`` and ``AlertInstanceRead.breach_count`` are not
    columns of ``alert_instances``: the sample that mattered and the count of
    consecutive breaching evaluations both live in the state row keyed by the
    instance's ``(host_id, rule_id, target)`` triple, which is why an operator
    action reports them while the instance is open and reports ``None`` once it
    is resolved. ``None`` is returned only when no state row exists for the
    triple at all — the caller then leaves both members unset rather than
    reporting a count of 0 that no evaluation ever recorded.
    """
    result = await session.execute(
        select(AlertRuleState.last_value, AlertRuleState.breach_count).where(
            AlertRuleState.host_id == instance.host_id,
            AlertRuleState.rule_id == instance.rule_id,
            AlertRuleState.target == instance.target,
        )
    )
    row = result.first()
    if row is None:
        return None
    return row.last_value, int(row.breach_count)


async def _stored_value(session: AsyncSession, instance: AlertInstance) -> float | None:
    """Return ``alert_rule_state.last_value`` for the instance's triple, if any.

    The value an operator action records on its ``alert_events`` row, read from
    the same state row that supplies :attr:`AlertInstanceRead.value` — ``None``
    when the row is absent or carries no observed value.
    """
    state = await _stored_state(session, instance)
    if state is None:
        return None
    return state[0]


def _with_stored_state(
    read: AlertInstanceRead,
    *,
    last_value: float | None,
    breach_count: int | None,
) -> AlertInstanceRead:
    """Copy a state row's observed value and breach count onto ``read``.

    Both members are optional on the wire and both stay ``None`` when the state
    row holds nothing for them: an absent ``last_value`` is no reading and an
    absent ``breach_count`` is no count, so neither is replaced by a default.
    """
    update: dict[str, float | int | None] = {}
    if last_value is not None:
        update["value"] = last_value
    if breach_count is not None:
        update["breach_count"] = breach_count
    if not update:
        return read
    return read.model_copy(update=update)


async def _instance_read(session: AsyncSession, instance: AlertInstance) -> AlertInstanceRead:
    """Build the wire read model of ``instance`` with its observed value and count filled in.

    A resolved instance carries neither member: the state row has moved on and
    the recovery that resolved it reset the count to 0, so both are reported as
    ``None`` rather than as another instance's reading. An open instance with no
    state row for its triple keeps both ``None`` for the same reason.
    """
    read = AlertInstanceRead.model_validate(instance)
    if str(instance.state) == RESOLVED:
        return read
    state = await _stored_state(session, instance)
    if state is None:
        return read
    last_value, breach_count = state
    return _with_stored_state(read, last_value=last_value, breach_count=breach_count)


async def acknowledge(
    session: AsyncSession,
    alert_id: int,
    actor_id: int,
    *,
    note: str | None = None,
    now: datetime | None = None,
) -> AlertInstanceRead:
    """Acknowledge an alert on behalf of ``actor_id`` and return it.

    An unknown id is a 404 and an instance already resolved is a 409 conflict.
    Acknowledging an already-acknowledged instance is idempotent. Flushes and
    **does not commit**: the route owns the transaction. The note is validated
    and not stored — the transition event is the record.
    """
    moment = _moment(now)
    _check_note(note)
    instance = await _load_instance(session, alert_id)
    await transition(
        session,
        instance,
        ACKNOWLEDGED,
        actor=actor_id,
        value=await _stored_value(session, instance),
        note=note,
        now=moment,
    )
    return await _instance_read(session, instance)


async def resolve(
    session: AsyncSession,
    alert_id: int,
    actor_id: int,
    *,
    note: str | None = None,
    now: datetime | None = None,
) -> AlertInstanceRead:
    """Resolve an alert on behalf of ``actor_id`` and return it.

    An unknown id is a 404 and an instance already resolved is a 409 conflict.
    The transition records ``alert_resolved`` with the acting user, sets
    ``resolved_at`` and announces the change; it sends nothing, because the
    evaluation path is the only caller that enqueues notifications.

    The rule-state row of the instance's ``(host_id, rule_id, target)`` is reset
    to ``breach_count = 0`` and ``state = resolved`` in the same transaction: the
    operator closed the incident, so a still-breaching rule has to count a fresh
    consecutive sequence before it can fire again, instead of finding a stale
    count past ``consecutive_breaches`` and opening a firing instance at once.
    ``last_value`` keeps the last reading an evaluation stored, and an absent
    state row stays absent. Flushes and **does not commit**: the route owns the
    transaction.
    """
    moment = _moment(now)
    _check_note(note)
    host_id, rule_id, target = await _instance_key(session, alert_id)
    state_row = await _lock_state_row(session, host_id, rule_id, target)
    instance = await _load_instance(session, alert_id)
    await transition(
        session,
        instance,
        RESOLVED,
        actor=actor_id,
        value=None if state_row is None else state_row.last_value,
        note=note,
        now=moment,
    )
    if state_row is not None:
        state_row.breach_count = 0
        state_row.state = RESOLVED
    return await _instance_read(session, instance)


async def silence(
    session: AsyncSession,
    alert_id: int,
    until: datetime,
    reason: str,
    actor_id: int,
    *,
    now: datetime | None = None,
) -> AlertInstanceRead:
    """Suppress delivery for an alert until ``until`` and return the unchanged instance.

    Silencing is an overlay, not a state: ``state`` is untouched, the instance
    stays visible and open, it still counts in the SLA arithmetic, and only
    notification delivery stops until ``until`` passes (plan 0.4.6). The
    ``alert_silenced`` event records who silenced it and when.

    An unknown id is a 404, an instance already resolved is a 409 conflict, and
    an ``until`` that is not in the future — re-checked on this service's own
    clock rather than trusted from the request validator — is a 422. Flushes and
    **does not commit**: the route owns the transaction.
    """
    moment = _moment(now)
    instance = await _load_instance(session, alert_id)
    if str(instance.state) == RESOLVED:
        raise AppError(
            ErrorCode.conflict,
            _ALERT_RESOLVED_MESSAGE,
            409,
            {"alert_id": alert_id},
        )
    until_utc = _as_utc(until)
    if until_utc <= moment:
        raise AppError(
            ErrorCode.validation_error,
            _VALIDATION_ERROR_MESSAGE,
            422,
            {"fields": {"until": _UNTIL_MUST_BE_FUTURE_MESSAGE}},
        )
    if not reason.strip():
        raise AppError(
            ErrorCode.validation_error,
            _VALIDATION_ERROR_MESSAGE,
            422,
            {"fields": {"reason": _REASON_BLANK_MESSAGE}},
        )
    if len(reason) > SILENCE_REASON_MAX_LENGTH:
        raise AppError(
            ErrorCode.validation_error,
            _VALIDATION_ERROR_MESSAGE,
            422,
            {"fields": {"reason": _REASON_TOO_LONG_MESSAGE}},
        )
    instance.silenced_until = until_utc
    instance.silence_reason = reason
    _add_event(session, instance, EVENT_SILENCED, None, actor_id, moment)
    await session.flush()
    _announce(instance, EVENT_SILENCED, moment)
    return await _instance_read(session, instance)


# ---------------------------------------------------------------------- rule reads


async def list_rules(session: AsyncSession) -> list[AlertRuleWithOverrides]:
    """Return every operator rule with its per-host overrides, ordered by rule id.

    One statement plus the ``selectin`` load of the overrides — no query per rule
    — because the rules screen reads every rule and its overrides in one load.
    Overrides are ordered by ``host_id`` so the response is stable.

    The synthetic host-down rule is omitted: it is system-owned, so the rules screen
    neither lists nor deletes it. An administrator still retargets its channels and
    recipients through :func:`update_rule` on the rule's id, and it travels as the
    ``rule`` of each host-down alert in :func:`list_alerts` and ``GET /alerts``.
    """
    rules = (
        (
            await session.execute(
                select(AlertRule).where(AlertRule.metric != HOST_DOWN_METRIC).order_by(AlertRule.id)
            )
        )
        .scalars()
        .all()
    )
    return [
        AlertRuleWithOverrides(
            rule=AlertRuleRead.model_validate(rule),
            overrides=[
                AlertRuleOverrideRead.model_validate(override)
                for override in sorted(rule.overrides, key=lambda row: str(row.host_id))
            ],
        )
        for rule in rules
    ]


async def _load_rule(session: AsyncSession, rule_id: int) -> AlertRule:
    """Return the rule ``rule_id``, or raise the 404 the API publishes."""
    rule = await session.get(AlertRule, rule_id)
    if rule is None:
        raise AppError(
            ErrorCode.not_found,
            _RULE_NOT_FOUND_MESSAGE,
            404,
            {"rule_id": rule_id},
        )
    return rule


async def _load_operator_rule(session: AsyncSession, rule_id: int) -> AlertRule:
    """Return the operator rule ``rule_id``, or raise the 404 the API publishes.

    The system-owned host-down rule is not an operator rule: :func:`list_rules` omits it
    and its instances ignore overrides, so a write addressed to its id — :func:`put_override`
    is the one caller — answers the same 404 an unknown id does. :func:`update_rule` loads
    the rule without this guard and serves the one edit the system rule allows, its
    channels and recipients, refusing every other member.
    """
    rule = await _load_rule(session, rule_id)
    if str(rule.metric) == HOST_DOWN_METRIC:
        raise AppError(
            ErrorCode.not_found,
            _RULE_NOT_FOUND_MESSAGE,
            404,
            {"rule_id": rule_id},
        )
    return rule


async def _claim_name(session: AsyncSession, name: str, *, exclude_id: int | None = None) -> None:
    """Refuse ``name`` when another rule already holds it.

    The pre-check is what answers 409 with a useful body; the table's UNIQUE
    constraint on ``alert_rules.name`` still holds the claim, so nothing here
    can store a duplicate. The system-owned host-down rule's name is reserved: an
    operator rule holding it would collide with the row
    :func:`get_or_create_host_down_rule` creates on a deployment whose seed job has not
    run yet, and leave that host-down rule unable to exist at all.
    """
    if name == HOST_DOWN_RULE_NAME:
        raise AppError(ErrorCode.conflict, _RESERVED_NAME_MESSAGE, 409, {"name": name})
    stmt = select(AlertRule.id).where(AlertRule.name == name)
    if exclude_id is not None:
        stmt = stmt.where(AlertRule.id != exclude_id)
    if (await session.execute(stmt)).first() is not None:
        raise AppError(ErrorCode.conflict, _DUPLICATE_NAME_MESSAGE, 409, {"name": name})


async def create_rule(session: AsyncSession, payload: AlertRuleCreate) -> AlertRuleRead:
    """Insert one rule from an already-validated create body and return it.

    A name another rule already holds is a 409 conflict. Flushes and **does not
    commit**: the route owns the transaction.
    """
    await _claim_name(session, payload.name)
    rule = AlertRule(
        name=payload.name,
        metric=payload.metric,
        comparison=payload.comparison,
        threshold=payload.threshold,
        unit=payload.unit,
        target=payload.target,
        consecutive_breaches=payload.consecutive_breaches,
        severity=payload.severity,
        channels=list(payload.channels),
        channel_config=(
            payload.channel_config.model_dump() if payload.channel_config is not None else None
        ),
        repeat_interval_seconds=payload.repeat_interval_seconds,
        enabled=payload.enabled,
    )
    session.add(rule)
    await session.flush()
    return AlertRuleRead.model_validate(rule)


def _field_messages(error: ValidationError) -> dict[str, str]:
    """Map a pydantic error list to the API's ``{"fields": {name: message}}`` shape.

    The field name is the last string element of pydantic's ``loc`` after the
    body/query/path/header/cookie prefix, which is the shape
    ``app.main.handle_validation_error`` produces so the dashboard parses both
    the same way. Only pydantic's message is kept: it never echoes what the
    client sent.
    """
    fields: dict[str, str] = {}
    for entry in error.errors():
        parts = [part for part in entry.get("loc", ()) if isinstance(part, (str, int))]
        if parts and isinstance(parts[0], str) and parts[0] in _LOCATION_PREFIXES:
            parts = parts[1:]
        name = next((part for part in reversed(parts) if isinstance(part, str)), _UNNAMED_FIELD)
        fields.setdefault(name, str(entry.get("msg", "invalid value")))
    return fields


def _stored_text_stand_in(value: object) -> object:
    """Return what the merged-rule validation should judge in place of one stored member.

    The merged rule is judged by the checks a create body enforces, and those include the
    character rule :func:`app.schemas.common.validated_text` applies to a rule's text. A row
    written before that rule landed can hold a C0 control character or a DEL: PostgreSQL
    stores either in a ``text`` column, it was accepted verbatim, and no request may supply
    it now. It must not block an unrelated edit either — a patch that
    leaves the stored text alone says nothing about it, and rewriting the operator's stored
    text behind their back would be a silent edit — so the stored value is judged for the
    cross-field rules of plan 0.7.2 but never for the characters it already carries.

    A non-string member is passed through, as is a string the character rule accepts; only a
    refused string is replaced, by a stand-in that keeps the one property those cross-field
    checks read — blankness, because an ``absent`` rule with a blank target is refused. A
    stored value that is blank once stripped becomes ``''`` and is refused exactly as a
    blank one is; any other becomes :data:`_STORED_TEXT_STAND_IN`. The substitution is
    written for every member rather than for ``name`` and ``target`` by name, so a rule
    field that gains a character rule later is covered by this same path.
    """
    if not isinstance(value, str):
        return value
    try:
        return validated_text(value, _STORED_TEXT_PROBE_RULE)
    except ValueError:
        # The stored text is what it is; only its blankness is re-judged here.
        return "" if not value.strip() else _STORED_TEXT_STAND_IN


def _validate_merged_rule(merged: dict[str, object], supplied: frozenset[str]) -> None:
    """Validate the stored rule overlaid with a patch, as a whole create body.

    A patch that is legal alone can be illegal on the stored rule — setting
    ``comparison = "absent"`` on a rule with no target, or clearing the
    recipients of a rule that still uses email — so the merged rule is judged by
    the same checks a create body is (plan 0.7.2). A failure is a 422 with one
    message per field.

    ``supplied`` names the members the patch itself carried; every other member is the
    stored row's own value and passes through :func:`_stored_text_stand_in`, so a stored
    text the character rule would refuse today cannot block an edit that leaves it alone,
    while a value the patch supplied is judged exactly as the request sent it.
    """
    judged = {
        field: value if field in supplied else _stored_text_stand_in(value)
        for field, value in merged.items()
    }
    try:
        AlertRuleCreate.model_validate(judged)
    except ValidationError as error:
        raise AppError(
            ErrorCode.validation_error,
            _VALIDATION_ERROR_MESSAGE,
            422,
            {"fields": _field_messages(error)},
        ) from error


async def _update_host_down_rule(
    session: AsyncSession, rule: AlertRule, payload: AlertRuleUpdate
) -> AlertRuleRead:
    """Apply the one edit the system-owned host-down rule allows: its channels and recipients.

    ``channels`` and ``channel_config`` are the members :func:`_notify` hands the
    dispatcher, so they are what an administrator retargets through
    ``PATCH /alert-rules/{id}`` (plan 0.7.3) when the host-silence notification should
    reach somebody else. Every other member — the rule's name, metric, comparison,
    threshold, unit, target, breach count, severity, repeat interval and enablement — is
    refused with a 422 naming each refused field before anything is written: :func:`host_down`
    and :func:`host_up` find the rule by its metric, no report observes ``host.alive``, and
    no per-host override may switch a host's outage alert off (plan 0.4.6).

    The pair the patch leaves behind is judged by the checks
    :class:`app.schemas.alerts.AlertRuleUpdate` applies to a supplied channel set, so
    ``email`` with no recipients is a 422 with the field named and stores nothing
    (plan 0.7.2). Flushes and **does not commit**: the route owns the transaction.
    """
    supplied = payload.model_dump(exclude_unset=True)
    refused = {
        field: _HOST_DOWN_IMMUTABLE_MESSAGE
        for field in sorted(supplied)
        if field not in _HOST_DOWN_EDITABLE_FIELDS
    }
    if refused:
        raise AppError(
            ErrorCode.validation_error,
            _VALIDATION_ERROR_MESSAGE,
            422,
            {"fields": refused},
        )
    channels: list[str] = list(rule.channels or [])
    if payload.channels is not None:
        channels = [str(channel) for channel in payload.channels]
    try:
        if "channel_config" in supplied:
            config = payload.channel_config
        elif rule.channel_config is not None:
            config = ChannelConfig.model_validate(rule.channel_config)
        else:
            config = None
        AlertRuleUpdate.model_validate({"channels": channels, "channel_config": config})
    except ValidationError as error:
        raise AppError(
            ErrorCode.validation_error,
            _VALIDATION_ERROR_MESSAGE,
            422,
            {"fields": _field_messages(error)},
        ) from error
    if "channels" in supplied:
        rule.channels = channels
    if "channel_config" in supplied:
        rule.channel_config = (
            None if payload.channel_config is None else payload.channel_config.model_dump()
        )
    await session.flush()
    return AlertRuleRead.model_validate(rule)


async def update_rule(
    session: AsyncSession, rule_id: int, payload: AlertRuleUpdate
) -> AlertRuleRead:
    """Apply a partial edit to a rule and return the stored result.

    An unknown id is a 404. The system-owned host-down rule is edited through this same
    path, but only its ``channels`` and ``channel_config`` may change: a patch naming any
    other member is refused 422 with every refused field named in ``details["fields"]``,
    because :func:`host_down` and :func:`host_up` find the rule by its metric and no
    override may switch a host's outage alert off. Only the members the request supplied
    are written — an explicit ``null`` clears ``threshold`` or ``channel_config``, whose
    columns are nullable, and an omitted member leaves its column alone. The merged rule
    is validated before anything is written, so a rejected patch stores nothing, and a
    name another rule holds is a 409. A stored member the patch leaves alone is judged for
    the cross-field rules a create enforces but not for the characters it already carries,
    so a rule saved before the text rule landed still accepts an unrelated edit and keeps
    its stored text as it stands (see :func:`_validate_merged_rule`). Flushes and **does
    not commit**: the route owns the transaction.
    """
    rule = await _load_rule(session, rule_id)
    if str(rule.metric) == HOST_DOWN_METRIC:
        return await _update_host_down_rule(session, rule, payload)
    supplied = payload.model_dump(exclude_unset=True)
    merged: dict[str, object] = {
        "name": rule.name,
        "metric": rule.metric,
        "comparison": rule.comparison,
        "threshold": rule.threshold,
        "unit": rule.unit,
        "target": rule.target,
        "consecutive_breaches": int(rule.consecutive_breaches),
        "severity": rule.severity,
        "channels": list(rule.channels or []),
        "channel_config": dict(rule.channel_config) if rule.channel_config is not None else None,
        "repeat_interval_seconds": int(rule.repeat_interval_seconds),
        "enabled": bool(rule.enabled),
    }
    merged.update(supplied)
    _validate_merged_rule(merged, frozenset(supplied))
    if "name" in payload.model_fields_set:
        await _claim_name(session, str(payload.name), exclude_id=rule_id)
    for field in payload.model_fields_set:
        value = getattr(payload, field)
        if field == "channel_config":
            rule.channel_config = None if value is None else value.model_dump()
        elif field == "channels":
            rule.channels = list(value)
        else:
            setattr(rule, field, value)
    await session.flush()
    return AlertRuleRead.model_validate(rule)


async def put_override(
    session: AsyncSession, rule_id: int, host_id: str, payload: AlertRuleOverridePut
) -> AlertRuleOverrideRead:
    """Upsert one per-host override of a rule and return it.

    ``host_id`` passes :func:`app.schemas.common.validated_host_id` before anything is
    read, so a malformed host id answers ``422 invalid_host_id`` with a fixed message that
    never echoes the rejected text — the same refusal a malformed host id in a path or in
    a ``host_ids`` query selection answers. An unknown rule id or a well-formed host id
    that names no row is a 404, and so is the id of the system-owned host-down
    rule: its instances ignore overrides, so no override for it can exist. Only the
    members the request supplied
    are written, so a partial override leaves the rest of an existing row as it
    stands and an explicit ``null`` clears a member back to "inherit the rule".
    A new row leaves every member it was not given NULL, which inherits.
    ``threshold`` is bounded only by the schema here: the metric's own bound
    belongs to the caller that knows the rule's metric.

    The write is a single ``INSERT ... ON CONFLICT (rule_id, host_id) DO UPDATE``
    statement, so the composite primary key is claimed by the database instead of
    being re-implemented as a read followed by a write. A check-then-act loses that
    race — two concurrent ``PUT`` requests for one host both find no row, both
    insert, and the second insert fails with SQLSTATE 23505, which nothing above
    maps and which would surface as a 500. An empty body is a valid request: the
    statement still returns the row, creating the all-inherit row when none exists
    and leaving an existing row's columns untouched, which an
    ``ON CONFLICT DO UPDATE`` naming a column with its own value expresses.
    The output columns are refreshed into the identity map, so a repeated request
    on one session answers the row the database now holds. Flushes and **does not
    commit**: the route owns the transaction.
    """
    host_id = validated_host_id(host_id)
    await _load_operator_rule(session, rule_id)
    host = await session.get(Host, host_id)
    if host is None:
        raise AppError(
            ErrorCode.not_found,
            _HOST_NOT_FOUND_MESSAGE,
            404,
            {"host_id": host_id},
        )
    supplied = payload.model_dump(exclude_unset=True)
    statement = pg_insert(AlertRuleOverride).values(rule_id=rule_id, host_id=host_id, **supplied)
    assigned = {name: statement.excluded[name] for name in supplied}
    if not assigned:
        # ``ON CONFLICT DO UPDATE`` needs at least one assignment, and an empty body
        # supplies none. Writing the rule's own key back to itself is the no-op that
        # still returns the existing row, while a new row takes the NULLs the insert
        # gave it and inherits every member from the rule.
        assigned = {"rule_id": statement.excluded["rule_id"]}
    upsert = statement.on_conflict_do_update(
        index_elements=["rule_id", "host_id"], set_=assigned
    ).returning(AlertRuleOverride)
    # ``populate_existing`` refreshes a row this session already holds in its identity
    # map, so a repeated request on one session answers what the database now stores.
    result = await session.execute(upsert, execution_options={"populate_existing": True})
    override = result.scalars().one()
    await session.flush()
    return AlertRuleOverrideRead.model_validate(override)


# ------------------------------------------------------------------- alert reads

# The ``alert_instances`` columns and the two members that arrive from the state
# row, in the order :func:`list_alerts` selects them. Listing the field names next
# to the columns is what lets one row be validated into its read model without a
# per-field attribute lookup: the two tuples line up index for index, and the
# ``strict`` zip that pairs them fails loudly if either side ever drifts.
_INSTANCE_COLUMNS: Final[tuple[Any, ...]] = tuple(AlertInstance.__table__.c)
_INSTANCE_FIELDS: Final[tuple[str, ...]] = (
    *(column.name for column in _INSTANCE_COLUMNS),
    "value",
    "breach_count",
)

# The ``alert_rules`` columns, which are exactly the members ``AlertRuleRead``
# declares, for the same reason.
_RULE_COLUMNS: Final[tuple[Any, ...]] = tuple(AlertRule.__table__.c)
_RULE_FIELDS: Final[tuple[str, ...]] = tuple(column.name for column in _RULE_COLUMNS)

# The ``hosts`` columns one alert row's host is built from, plus the two members
# that are computed rather than stored. ``registered_at`` is deliberately absent:
# ``HostRead`` declares no such member and the model refuses a key it does not
# declare, and the host token's metadata belongs to the settings projection that
# reads ``host_tokens`` — here it stays ``None``, as it did when the host was
# validated from its row.
_HOST_COLUMNS: Final[tuple[Any, ...]] = tuple(
    Host.__table__.c[name]
    for name in (
        "id",
        "name",
        "status",
        "last_report_at",
        "report_interval_seconds",
        "clock_offset_ms",
        "agent_version",
    )
)
_HOST_FIELDS: Final[tuple[str, ...]] = (
    *(column.name for column in _HOST_COLUMNS),
    "labels",
    "open_alerts",
)


def _row_mapping(fields: Sequence[str], row: Sequence[Any]) -> dict[str, Any]:
    """Pair one result row with the field names its columns were selected for.

    A mapping of the model's own field names is the shape pydantic validates
    fastest, and building it from the row's tuple form costs one zip rather than
    one attribute read per field through SQLAlchemy's row proxy — which is what a
    page of a thousand instances would otherwise pay a thousand times.
    """
    return dict(zip(fields, row, strict=True))


async def list_alerts(
    session: AsyncSession,
    *,
    state: str | None = None,
    host_id: str | None = None,
    start: datetime | None = None,
    stop: datetime | None = None,
) -> list[AlertWithContext]:
    """Return alert instances with their rule and host, newest first.

    The filters are plan 0.7.3's: ``state`` and ``host_id`` match exactly, and
    ``start``/``stop`` select the instances whose lifetime **overlaps** the
    window — an instance that opened before the window and is still open is part
    of it, which is why the test is ``started_at < stop`` and ``resolved_at IS
    NULL OR resolved_at >= start``. An omitted ``stop`` leaves no upper bound and
    an omitted ``start`` no lower one.

    Ordering is ``started_at DESC, id DESC``: newest first, with the id making
    the order total so a page cannot drop or repeat a row whose timestamps tie.
    At most :data:`MAX_ALERTS` rows are returned.

    Each row carries the rule, and a :class:`HostRead` built with its labels and
    its count of open alerts, so the alert screen renders one row without a
    second request. The queries are batched — the instances with their state
    rows, then their rules, then their hosts with their labels and that count —
    so a page of alerts costs the same three statements whatever its size, and
    the read neither loads an ORM instance nor rebuilds a model after building
    it: each row is selected as the columns its read model declares and
    validated once (see :func:`_row_mapping`).

    An open instance carries the observed ``value`` and the ``breach_count`` of
    its ``alert_rule_state`` row; a resolved instance carries neither, because
    the row has moved on to a later evaluation and recovery reset the count to 0
    (plan 0.4.6). An open instance whose state row is absent keeps both ``None``:
    a fabricated 0 would claim the evaluator had counted no breach. Both members
    are read from the instance's own state row by the outer join, which is exact
    because ``alert_rule_state`` is keyed on ``(host_id, rule_id, target)`` — the
    triple an instance is identified by.
    """
    is_resolved = AlertInstance.state == RESOLVED
    stmt = (
        select(
            *_INSTANCE_COLUMNS,
            case((is_resolved, null()), else_=AlertRuleState.last_value).label("value"),
            case((is_resolved, null()), else_=AlertRuleState.breach_count).label("breach_count"),
        )
        .select_from(AlertInstance)
        .outerjoin(
            AlertRuleState,
            and_(
                AlertRuleState.host_id == AlertInstance.host_id,
                AlertRuleState.rule_id == AlertInstance.rule_id,
                AlertRuleState.target == AlertInstance.target,
            ),
        )
    )
    if state is not None:
        stmt = stmt.where(AlertInstance.state == state)
    if host_id is not None:
        stmt = stmt.where(AlertInstance.host_id == host_id)
    if stop is not None:
        stmt = stmt.where(AlertInstance.started_at < _as_utc(stop))
    if start is not None:
        stmt = stmt.where(
            or_(AlertInstance.resolved_at.is_(None), AlertInstance.resolved_at >= _as_utc(start))
        )
    stmt = stmt.order_by(AlertInstance.started_at.desc(), AlertInstance.id.desc()).limit(MAX_ALERTS)
    rows = (await session.execute(stmt)).all()
    if not rows:
        return []
    instances = [_row_mapping(_INSTANCE_FIELDS, row) for row in rows]

    rule_ids = {int(instance["rule_id"]) for instance in instances}
    host_ids = {str(instance["host_id"]) for instance in instances}

    # The rules as their own columns: no override is loaded, because no alert row
    # shows one and a selectin load would cost a statement for nothing.
    rules: dict[int, AlertRuleRead] = {}
    rule_rows = await session.execute(select(*_RULE_COLUMNS).where(AlertRule.id.in_(rule_ids)))
    for row in rule_rows.all():
        rule_mapping = _row_mapping(_RULE_FIELDS, row)
        rules[int(rule_mapping["id"])] = AlertRuleRead.model_validate(rule_mapping)

    # The host's labels arrive as one JSON object aggregated by the database and
    # its open-alert count as a correlated count, so a row of the alert list
    # still needs no second query for either.
    open_count = (
        select(func.count())
        .select_from(AlertInstance)
        .where(AlertInstance.host_id == Host.id, AlertInstance.state != RESOLVED)
        .correlate(Host)
        .scalar_subquery()
    )
    label_object = (
        select(
            func.coalesce(
                func.jsonb_object_agg(HostLabel.key, HostLabel.value),
                cast(literal("{}"), JSONB),
            )
        )
        .where(HostLabel.host_id == Host.id)
        .correlate(Host)
        .scalar_subquery()
        .label("labels")
    )
    host_rows = (
        await session.execute(
            select(*_HOST_COLUMNS, label_object, open_count.label("open_alerts")).where(
                Host.id.in_(host_ids)
            )
        )
    ).all()
    hosts: dict[str, HostRead] = {}
    for row in host_rows:
        host_mapping = _row_mapping(_HOST_FIELDS, row)
        hosts[str(host_mapping["id"])] = HostRead.model_validate(host_mapping)

    alerts: list[AlertWithContext] = []
    for instance in instances:
        rule_read = rules.get(int(instance["rule_id"]))
        host_read = hosts.get(str(instance["host_id"]))
        if rule_read is None or host_read is None:
            # A host or rule deleted between the statements cascaded the
            # instance away underneath this read; it is no longer an alert.
            logger.debug(
                "alert instance skipped: its host or rule was removed during the read",
                extra={"instance_id": int(instance["id"])},
            )
            continue
        alerts.append(
            AlertWithContext(
                instance=AlertInstanceRead.model_validate(instance),
                rule=rule_read,
                host=host_read,
            )
        )
    return alerts


def reset_alerting() -> None:
    """Clear the per-host in-flight set, for tests that need a cold service.

    Never a production operation: the set empties itself in the ``finally`` of
    every evaluation, so this exists only for tests that need a cold start after
    an interrupted one.
    """
    _in_flight.clear()
