"""Alert evaluation: breach counting, the instance state machine and delivery enqueue (plan 0.4.6).

This module is the single place a threshold decision is made (plan 0.7.1). Two
callers reach it:

* :func:`evaluate_report` — every agent report that is not a duplicate. Ingest calls
  it on the same loop as the report, inside that report's own savepoint;
* :func:`sweep` — the 15-second loop :mod:`app.workers.evaluation` runs, which
  re-evaluates the presence rules of the hosts whose reports have gone stale.

The four rule types of plan 0.4.6
---------------------------------
``cpu.usage_total`` — derived as ``100 - usage_idle``, because the report carries no
``usage_total`` field and the series is never stored a second time — ``mem.used_percent``,
``disk.used_percent``, and ``process.present``, an ``absent`` rule whose ``target`` is
the process name or systemd unit the host must be running. A disk rule is evaluated
per mounted filesystem with ``target`` set to the mount path, so each breaching mount
gets its own instance and its own breach count: a second mount breaching opens a
second alert rather than moving the first. ``tmpfs`` filesystems are excluded from
evaluation (plan 0.4.4) — a memory-backed mount has no meaningful "disk full"
threshold. The host-level rules (CPU and memory) carry the empty-string target that
completes the instance key ``(host_id, rule_id, target)``.

What one observation does
-------------------------
Every breaching observation advances the breach count in ``alert_rule_state`` for its
``(host_id, rule_id, target)`` key; a non-breaching one resets it to zero. That table
is why a restart neither resets a count nor re-pages: the count lives in the database,
keyed exactly as the instance it leads to.

* first breach -> the instance opens in ``pending`` and a ``pending`` event is
  appended; nothing is delivered;
* the breach count reaching the rule's ``consecutive_breaches`` -> the instance moves
  to ``firing``, a ``firing`` event is appended and the rule's channels are enqueued;
* a further breach while the instance is ``firing`` -> the channels are enqueued
  again, and :mod:`app.services.notifications` suppresses the repeat inside the rule's
  ``repeat_interval_seconds`` from its own ``notification_state`` row, so a sustained
  breach pages once per interval rather than once per report;
* an instance the operator has ``acknowledged`` stays acknowledged and is not enqueued
  again while it keeps breaching;
* a recovery -> the instance is ``resolved`` with ``resolved_at`` set, a ``resolved``
  event is appended and the resolution is enqueued.

At most one non-resolved instance exists per ``(host_id, rule_id, target)`` — the
partial unique index ``uq_alert_instances_open`` enforces it — so a repeated breach
updates the instance instead of opening another.

Per-host overrides
------------------
An ``alert_rule_overrides`` row for the host replaces ``threshold``,
``consecutive_breaches``, ``target`` or ``enabled`` for that host alone; a null column
inherits the rule's value. A rule disabled for the host — or disabled outright — is
not evaluated, and its open instances are left as they stand.

Targets a later report no longer carries
----------------------------------------
A ``disk.used_percent`` rule opens one instance per mount path. A mount that a later
report no longer carries cannot still be over its threshold, so an open instance for
a target this evaluation did not observe is resolved. That is what makes an unmounted
filesystem's alert clear instead of sitting open forever.

Sessions, transactions and failures
-----------------------------------
Nothing here commits: every function takes the caller's session and the caller owns
the transaction. Ingest wraps the call in a savepoint and catches a failure outside
it, so a defect here costs that report's evaluation and never the accepted report
(plan 0.4.6), while :func:`sweep` lets its exceptions propagate so the scheduler
records the tick against the ``evaluation`` job (plan 0.7.4). Delivery is enqueued
through :func:`app.services.notifications.enqueue` inside the same transaction, which
hands its jobs to the channel queues only once that transaction commits — a rolled
back evaluation sends nothing.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Final

from sqlalchemy import and_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import lazyload

from app.db.models import (
    AlertEvent,
    AlertInstance,
    AlertRule,
    AlertRuleOverride,
    AlertRuleState,
    AlertState,
    Host,
    HostStatus,
)
from app.schemas.agent import AgentReport
from app.schemas.common import AppError, ErrorCode
from app.services import notifications

__all__ = [
    "CPU_USAGE_TOTAL",
    "DISK_USED_PERCENT",
    "MEM_USED_PERCENT",
    "PROCESS_PRESENT",
    "STALE_AFTER_INTERVALS",
    "EvaluationSummary",
    "SweepReport",
    "TargetOutcome",
    "evaluate_report",
    "sweep",
    "transition",
]

logger = logging.getLogger(__name__)

#: The closed metric vocabulary of plan 0.4.6, as ``alert_rules.metric`` stores it.
CPU_USAGE_TOTAL: Final[str] = "cpu.usage_total"
MEM_USED_PERCENT: Final[str] = "mem.used_percent"
DISK_USED_PERCENT: Final[str] = "disk.used_percent"
PROCESS_PRESENT: Final[str] = "process.present"

#: The filesystem type excluded from disk evaluation (plan 0.4.4).
_TMPFS_FSTYPE: Final[str] = "tmpfs"

#: Plan 0.4.6: a host whose last accepted report is older than 1.5 report intervals
#: has gone stale — the same threshold :mod:`app.workers.liveness` marks ``degraded``
#: at — and its presence rules can no longer be confirmed by a report.
STALE_AFTER_INTERVALS: Final[float] = 1.5

#: The 30 s report interval when a host row carries none. The column is NOT NULL with
#: a ``> 0`` check constraint; this fallback matches the schema default and the plan's
#: default cadence (plan 0.4.2).
_DEFAULT_REPORT_INTERVAL_SECONDS: Final[float] = 30.0

# The ``alert_rule_state.state`` vocabulary: whether the rule is breaching for that
# target, and at which point of the state machine the evaluation left it. ``ok`` means
# the last evaluation did not breach. The column carries no CHECK constraint, so the
# set is fixed here for every writer.
_RULE_OK: Final[str] = "ok"

# The ``alert_events.event_type`` tokens this module writes: the five tokens the
# incident timeline documents (plan 0.7.3) — ``pending``, ``firing``,
# ``acknowledged``, ``resolved`` and ``silenced`` — of which the evaluation path writes
# the first, second and fourth, and :func:`transition` writes the operator's two
# (``acknowledged`` and a manual ``resolved``). ``silenced`` is the orthogonal overlay
# the alert routes record, not a state move.
EVENT_PENDING: Final[str] = AlertState.pending.value
EVENT_FIRING: Final[str] = AlertState.firing.value
EVENT_RESOLVED: Final[str] = AlertState.resolved.value
_EVENT_ACKNOWLEDGED: Final[str] = AlertState.acknowledged.value

#: The states an instance can hold, the closed set of ``alert_instances.state``.
_STATES: Final[frozenset[str]] = frozenset(
    {
        AlertState.pending.value,
        AlertState.firing.value,
        AlertState.acknowledged.value,
        AlertState.resolved.value,
    }
)

#: The transitions that page a rule's channels: opening a firing alert and resolving it.
_PAGING_STATES: Final[frozenset[str]] = frozenset({EVENT_FIRING, EVENT_RESOLVED})


# ----------------------------------------------------------------------- results


@dataclass(frozen=True, slots=True)
class TargetOutcome:
    """What one evaluation did for one ``(rule, target)`` key.

    ``state`` is the instance's state after the evaluation, or ``None`` when no
    instance is open for the key; ``breaching`` is whether the observation breached
    the rule; ``transitioned`` is whether an instance changed state, which includes
    opening one in ``pending``.
    """

    rule_id: int
    target: str
    value: float | None
    breaching: bool
    instance_id: int | None
    state: str | None
    transitioned: bool


@dataclass(frozen=True, slots=True)
class EvaluationSummary:
    """The outcomes of one :func:`evaluate_report` call, in rule then target order."""

    outcomes: tuple[TargetOutcome, ...] = ()

    @property
    def firing(self) -> tuple[int, ...]:
        """Instance ids this evaluation left ``firing``."""
        return tuple(
            outcome.instance_id
            for outcome in self.outcomes
            if outcome.transitioned and outcome.state == EVENT_FIRING and outcome.instance_id
        )

    @property
    def resolved(self) -> tuple[int, ...]:
        """Instance ids this evaluation resolved."""
        return tuple(
            outcome.instance_id
            for outcome in self.outcomes
            if outcome.transitioned and outcome.state == EVENT_RESOLVED and outcome.instance_id
        )


@dataclass(frozen=True, slots=True)
class SweepReport:
    """What one :func:`sweep` tick found: the stale hosts and its outcomes."""

    stale_hosts: tuple[str, ...] = ()
    outcomes: tuple[TargetOutcome, ...] = ()


# ------------------------------------------------------------------ rule resolution


@dataclass(frozen=True, slots=True)
class _EffectiveRule:
    """One rule as it applies to one host, with the override already applied."""

    rule: AlertRule
    threshold: float | None
    consecutive_breaches: int
    target: str
    enabled: bool


@dataclass(frozen=True, slots=True)
class _Observation:
    """One measured value a rule compares, and whether it breaches.

    ``value`` is ``None`` for a target the evaluation did not observe — an open
    instance whose mount a later report no longer carries — which resolves that
    instance without inventing a reading for it.
    """

    target: str
    value: float | None
    breaching: bool


def _as_utc(moment: datetime) -> datetime:
    """Return ``moment`` as an aware UTC datetime, reading a naive value as UTC."""
    if moment.tzinfo is None or moment.utcoffset() is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def _reference_now(now: datetime | None) -> datetime:
    """Return the clock an evaluation is stamped with, in UTC."""
    return datetime.now(UTC) if now is None else _as_utc(now)


def _effective_rule(rule: AlertRule, override: AlertRuleOverride | None) -> _EffectiveRule:
    """Fold the host's override row over the rule, column by column (plan 0.4.6).

    A null override column inherits the rule's value, so an override that changes
    only the threshold leaves the breach count and the target as the rule states
    them.
    """
    if override is None:
        return _EffectiveRule(
            rule=rule,
            threshold=None if rule.threshold is None else float(rule.threshold),
            consecutive_breaches=int(rule.consecutive_breaches),
            target=str(rule.target or ""),
            enabled=bool(rule.enabled),
        )
    threshold = override.threshold if override.threshold is not None else rule.threshold
    breaches = (
        override.consecutive_breaches
        if override.consecutive_breaches is not None
        else rule.consecutive_breaches
    )
    target = override.target if override.target is not None else rule.target
    enabled = override.enabled if override.enabled is not None else rule.enabled
    return _EffectiveRule(
        rule=rule,
        threshold=None if threshold is None else float(threshold),
        consecutive_breaches=int(breaches),
        target=str(target or ""),
        enabled=bool(enabled),
    )


def _breaches(comparison: str, threshold: float | None, value: float) -> bool:
    """Return whether ``value`` breaches ``comparison`` against ``threshold``.

    The comparison vocabulary is the column's CHECK constraint: ``gt`` and ``lt``
    compare the reading against a threshold the CHECK guarantees is present, and
    ``absent`` compares presence — a presence reading of ``0`` is the absence the
    rule fires on.
    """
    rule_comparison = str(comparison or "").strip().lower()
    if rule_comparison == "absent":
        return value <= 0.0
    if threshold is None:
        return False
    if rule_comparison == "lt":
        return value < threshold
    return value > threshold


def _present(report: AgentReport, target: str) -> bool:
    """Return whether ``target`` — a process name or a systemd unit — is running.

    A unit counts as running when its ``active_state`` is ``active``; a process
    counts when a process table row carries exactly that name. The target is
    matched against the unit name it names, with and without the ``.service``
    suffix, so either spelling an operator types watches the same unit; a process
    still counts when the unit wrapping it is not reported active, and the other
    way round, so a host without systemd reports on its process table alone
    (plan 0.4.2).
    """
    wanted = str(target or "").strip()
    if wanted == "":
        return False
    unit_names = {wanted}
    if wanted.endswith(".service"):
        unit_names.add(wanted.removesuffix(".service"))
    else:
        unit_names.add(f"{wanted}.service")
    for unit in report.inventory.units:
        if unit.name in unit_names and unit.active_state == "active":
            return True
    return any(process.name == wanted for process in report.inventory.processes)


def _observations(effective: _EffectiveRule, report: AgentReport | None) -> list[_Observation]:
    """Return every observation ``effective`` compares for ``report``.

    An empty list means the rule had nothing to measure on this report (a disk rule
    on a host reporting no filesystem) or could not be evaluated at all (an
    ``absent`` rule with no target configured). A rule this module does not know a
    metric for is not evaluable either; the column's CHECK constraint keeps such a
    row out of the table, so the branch exists to fail closed rather than raise.
    """
    if report is None:
        return []
    rule = effective.rule
    metric = str(rule.metric)
    comparison = str(rule.comparison)
    observations: list[_Observation] = []

    if metric == CPU_USAGE_TOTAL:
        # usage_total is derived, never stored (plan 0.4.6): the series is cpu-total's
        # idle share subtracted from a full core.
        value = 100.0 - float(report.metrics.cpu.usage_idle)
        observations.append(
            _Observation("", value, _breaches(comparison, effective.threshold, value))
        )
    elif metric == MEM_USED_PERCENT:
        value = float(report.metrics.mem.used_percent)
        observations.append(
            _Observation("", value, _breaches(comparison, effective.threshold, value))
        )
    elif metric == DISK_USED_PERCENT:
        for disk in report.metrics.disk:
            if disk.fstype.strip().lower() == _TMPFS_FSTYPE:
                continue
            value = float(disk.used_percent)
            observations.append(
                _Observation(
                    str(disk.path), value, _breaches(comparison, effective.threshold, value)
                )
            )
    elif metric == PROCESS_PRESENT:
        target = effective.target.strip()
        if target != "":
            value = 1.0 if _present(report, target) else 0.0
            observations.append(
                _Observation(target, value, _breaches(comparison, effective.threshold, value))
            )
    return observations


# ------------------------------------------------------------------- database reads


async def _load_rules(
    session: AsyncSession, host_id: str
) -> list[tuple[AlertRule, AlertRuleOverride | None]]:
    """Return every rule with this host's override row when one exists.

    ``AlertRule.overrides`` is ``lazy="selectin"``, so the join is paired with a
    ``lazyload`` option: the override row arrives with the rule and no second query
    loads the collection this module never reads.
    """
    result = await session.execute(
        select(AlertRule, AlertRuleOverride)
        .options(lazyload(AlertRule.overrides))
        .outerjoin(
            AlertRuleOverride,
            and_(
                AlertRuleOverride.rule_id == AlertRule.id,
                AlertRuleOverride.host_id == host_id,
            ),
        )
        .order_by(AlertRule.id)
    )
    return [(row[0], row[1]) for row in result.all()]


async def _load_open_instances(
    session: AsyncSession, host_id: str
) -> dict[tuple[int, str], AlertInstance]:
    """Return ``host_id``'s open instances keyed by ``(rule_id, target)``."""
    result = await session.execute(
        select(AlertInstance).where(
            AlertInstance.host_id == host_id,
            AlertInstance.state != AlertState.resolved.value,
        )
    )
    return {(instance.rule_id, str(instance.target)): instance for instance in result.scalars()}


async def _load_states(
    session: AsyncSession, host_id: str
) -> dict[tuple[int, str], AlertRuleState]:
    """Return ``host_id``'s breach counters keyed by ``(rule_id, target)``."""
    result = await session.execute(select(AlertRuleState).where(AlertRuleState.host_id == host_id))
    return {(state.rule_id, str(state.target)): state for state in result.scalars()}


def _state_row(host_id: str, rule_id: int, target: str) -> AlertRuleState:
    """Return a new breach counter for a ``(host_id, rule_id, target)`` never seen.

    ``state`` is NOT NULL with no server default, so the fresh row starts ``ok`` and
    the evaluation that created it overwrites the column with what it found.
    """
    return AlertRuleState(
        host_id=host_id,
        rule_id=rule_id,
        target=target,
        breach_count=0,
        state=_RULE_OK,
    )


def _state_for(
    session: AsyncSession,
    states: dict[tuple[int, str], AlertRuleState],
    host_id: str,
    rule_id: int,
    target: str,
) -> AlertRuleState:
    """Return the ``(rule_id, target)`` breach counter, creating and adding one if absent.

    A counter this host has never had is added to the session here rather than
    returned loose, so the row the evaluation writes is the row the next evaluation —
    and a restart — reads back.
    """
    key = (rule_id, target)
    state = states.get(key)
    if state is None:
        state = _state_row(host_id, rule_id, target)
        session.add(state)
        states[key] = state
    return state


# ------------------------------------------------------------------ the state machine


async def _append_event(
    session: AsyncSession,
    instance: AlertInstance,
    event_type: str,
    value: float | None,
    moment: datetime,
    *,
    actor: int | None = None,
) -> AlertEvent:
    """Append one ``alert_events`` row: the transition the incident timeline reads."""
    event = AlertEvent(
        instance_id=instance.id,
        event_type=event_type,
        value=value,
        actor=actor,
        created_at=moment,
    )
    session.add(event)
    await session.flush()
    return event


async def transition(
    session: AsyncSession,
    instance: AlertInstance,
    to_state: str,
    *,
    actor: int | None = None,
    value: float | None = None,
    now: datetime | None = None,
    rule: AlertRule | None = None,
    host: Host | None = None,
) -> AlertInstance:
    """Move ``instance`` to ``to_state``, append its event and page on the paging moves.

    The one writer of ``alert_instances.state`` (plan 0.7.1): evaluation's
    ``pending`` -> ``firing`` and ``resolved`` moves and the operator's
    ``acknowledged`` and manual ``resolved`` moves all land here, so every transition
    writes exactly one ``alert_events`` row and every paging transition enqueues
    through :func:`app.services.notifications.enqueue`.

    ``actor`` is the acting user's id for an operator move and ``None`` when
    evaluation made the move. ``rule`` and ``host`` are what a notification message
    needs: a caller that passes both gets the delivery enqueued, and one that passes
    neither records the transition without paging. :func:`app.services.notifications.enqueue`
    decides per channel whether the delivery is sent, suppressed as a repeat inside
    the rule's ``repeat_interval_seconds``, or skipped for a silenced instance.

    Silencing is not a state move — ``silenced_until`` and ``silence_reason`` are an
    orthogonal overlay that keeps an alert visible while it sends nothing (plan
    0.4.6) — so it has no case here.
    """
    target = str(to_state).strip().lower()
    if target not in _STATES:
        raise AppError(
            code=ErrorCode.validation_error,
            message=f"unknown alert state {to_state!r}",
            status_code=400,
        )
    moment = _reference_now(now)
    previous = str(instance.state)
    instance.state = target
    if target == _EVENT_ACKNOWLEDGED:
        instance.acknowledged_at = moment
        instance.acknowledged_by = actor
    elif target == EVENT_RESOLVED:
        instance.resolved_at = moment
    await session.flush()
    await _append_event(session, instance, target, value, moment, actor=actor)
    # Opening a firing alert pages; so does a resolution, but only of an alert that had
    # reached an operator: a ``pending`` instance that receded before its breach count
    # was met never fired, so there is no resolution to announce.
    pages = target == EVENT_FIRING or (
        target == EVENT_RESOLVED and previous in {EVENT_FIRING, _EVENT_ACKNOWLEDGED}
    )
    if pages and rule is not None and host is not None:
        await notifications.enqueue(
            session,
            instance=instance,
            rule=rule,
            host=host,
            channels=rule.channels,
            event_type=target,
            value=value,
            now=moment,
        )
    logger.info(
        "alert transition: instance_id=%s state=%s previous=%s actor=%s",
        instance.id,
        target,
        previous,
        actor,
    )
    return instance


async def _apply(
    session: AsyncSession,
    host: Host,
    effective: _EffectiveRule,
    observation: _Observation,
    *,
    instance: AlertInstance | None,
    state: AlertRuleState,
    moment: datetime,
) -> TargetOutcome:
    """Apply one observation to its breach counter and its instance, and report what moved."""
    rule = effective.rule
    state.last_evaluated_at = moment
    if observation.value is not None:
        state.last_value = observation.value

    transitioned = False
    rule_state = _RULE_OK

    if observation.breaching:
        count = int(state.breach_count or 0) + 1
        state.breach_count = count
        if instance is None:
            # The first breach opens the instance in ``pending``: visible to the
            # operator, silent to the channels until the breach count reaches the
            # rule's threshold (plan 0.4.6).
            instance = AlertInstance(
                host_id=host.id,
                rule_id=rule.id,
                target=observation.target,
                state=EVENT_PENDING,
                severity=rule.severity,
                started_at=moment,
            )
            session.add(instance)
            await session.flush()
            await _append_event(session, instance, EVENT_PENDING, observation.value, moment)
            transitioned = True
            logger.info(
                "alert opened: host_id=%s rule=%s target=%s instance_id=%s",
                host.id,
                rule.name,
                observation.target or "-",
                instance.id,
            )
        if instance.state == EVENT_PENDING and count >= effective.consecutive_breaches:
            await transition(
                session,
                instance,
                EVENT_FIRING,
                value=observation.value,
                now=moment,
                rule=rule,
                host=host,
            )
            rule_state = EVENT_FIRING
            transitioned = True
        elif instance.state == EVENT_FIRING:
            # Still breaching: enqueue again so the rule's repeat interval, not the
            # report cadence, paces the delivery. notifications.enqueue suppresses the
            # repeat inside that interval.
            rule_state = EVENT_FIRING
            await notifications.enqueue(
                session,
                instance=instance,
                rule=rule,
                host=host,
                channels=rule.channels,
                event_type=EVENT_FIRING,
                value=observation.value,
                now=moment,
            )
        elif instance.state == _EVENT_ACKNOWLEDGED:
            # An acknowledged alert keeps breaching without paging again.
            rule_state = _EVENT_ACKNOWLEDGED
        else:
            # Breaching, still under the threshold count.
            rule_state = EVENT_PENDING
    else:
        state.breach_count = 0
        if instance is not None:
            await transition(
                session,
                instance,
                EVENT_RESOLVED,
                value=observation.value,
                now=moment,
                rule=rule,
                host=host,
            )
            transitioned = True
            logger.info(
                "alert resolved: host_id=%s rule=%s target=%s instance_id=%s",
                host.id,
                rule.name,
                observation.target or "-",
                instance.id,
            )

    state.state = rule_state
    await session.flush()
    return TargetOutcome(
        rule_id=rule.id,
        target=observation.target,
        value=observation.value,
        breaching=observation.breaching,
        instance_id=None if instance is None else instance.id,
        state=None if instance is None else str(instance.state),
        transitioned=transitioned,
    )


async def _evaluate_rules(
    session: AsyncSession,
    host: Host,
    *,
    moment: datetime,
    report: AgentReport | None,
    applies: Callable[[_EffectiveRule], bool],
    observe: Callable[[_EffectiveRule, AgentReport | None], list[_Observation]],
    resolve_unobserved: bool,
) -> list[TargetOutcome]:
    """Evaluate every rule of ``host`` that ``applies`` accepts and return their outcomes.

    ``observe`` measures one rule; ``resolve_unobserved`` is what makes a target the
    evaluation no longer sees (a mount a later report dropped) resolve instead of
    keeping its alert open forever. The sweeps pass ``False`` for a rule they do not
    measure at all.
    """
    rules = await _load_rules(session, host.id)
    if not rules:
        return []
    instances = await _load_open_instances(session, host.id)
    states = await _load_states(session, host.id)

    outcomes: list[TargetOutcome] = []
    for rule, override in rules:
        effective = _effective_rule(rule, override)
        if not effective.enabled or not applies(effective):
            continue
        observations = observe(effective, report)
        observed: set[str] = set()
        for observation in observations:
            key = (rule.id, observation.target)
            observed.add(observation.target)
            instance = instances.get(key)
            state = _state_for(session, states, host.id, rule.id, observation.target)
            outcomes.append(
                await _apply(
                    session,
                    host,
                    effective,
                    observation,
                    instance=instance,
                    state=state,
                    moment=moment,
                )
            )
        if resolve_unobserved:
            for (rule_id, target), instance in instances.items():
                if rule_id != rule.id or target in observed:
                    continue
                state = _state_for(session, states, host.id, rule_id, target)
                outcomes.append(
                    await _apply(
                        session,
                        host,
                        effective,
                        _Observation(target=target, value=None, breaching=False),
                        instance=instance,
                        state=state,
                        moment=moment,
                    )
                )
    return outcomes


# ------------------------------------------------------------------------- the API


async def evaluate_report(
    host: Host,
    report: AgentReport,
    *,
    session: AsyncSession,
    now: datetime | None = None,
) -> EvaluationSummary:
    """Evaluate one accepted report against every rule that applies to ``host``.

    The contract :class:`app.services.ingest.Evaluator` declares: a coroutine taking
    the host row, the report in hand, the caller's session and the receipt instant.
    ``now`` is the backend receipt time the breach counters and events are stamped
    with, never the host's own clock (plan 0.4.2, "Clock handling").

    Every enabled rule is evaluated against the report in hand — the four metric
    families and the presence rules against the inventory's process table and systemd
    units — and an open instance for a disk mount this report no longer carries is
    resolved. Nothing is committed here: ingest owns the transaction and the
    savepoint around this call (plan 0.4.6).
    """
    moment = _reference_now(now)
    outcomes = await _evaluate_rules(
        session,
        host,
        moment=moment,
        report=report,
        applies=lambda effective: True,
        observe=lambda effective, in_hand: _observations(effective, in_hand),
        resolve_unobserved=True,
    )
    if outcomes:
        logger.debug(
            "alert evaluation: host_id=%s sequence=%s outcomes=%d",
            host.id,
            report.sequence,
            len(outcomes),
        )
    return EvaluationSummary(outcomes=tuple(outcomes))


async def sweep(session: AsyncSession, *, now: datetime | None = None) -> SweepReport:
    """Re-evaluate the presence rules of the hosts whose reports have gone stale.

    Plan 0.4.6 runs this from the 15-second ``evaluation`` loop: ingest evaluates the
    report in hand, and a host that has stopped reporting offers no report to
    evaluate. A host silent past 1.5 report intervals (:data:`STALE_AFTER_INTERVALS`,
    the threshold :mod:`app.workers.liveness` marks ``degraded`` at) can no longer
    confirm the process or unit its ``process.present`` rules watch, so each such
    rule is evaluated as absent — a rule whose target is a process name or systemd
    unit fires when the agent stops reporting it (plan 0.1.2).

    Only ``process.present`` rules are re-evaluated. The host's metric alerts are left
    intact and not re-evaluated (plan 0.4.6), and a host :mod:`app.workers.liveness`
    has already marked ``down`` — or whose status is ``pending``, ``auth_failed`` or
    ``disabled`` — is not a candidate at all: a host that never reported has no
    baseline to have lost.

    ``session`` is the caller's transaction and nothing is committed here; ``now`` is
    the reference clock, defaulting to the wall clock in UTC. Exceptions are not
    caught, so the scheduler records the tick's ``last_error`` against the
    ``evaluation`` job and retries on the next tick (plan 0.7.4).
    """
    moment = _reference_now(now)
    result = await session.execute(
        select(Host)
        .options(lazyload(Host.labels))
        .where(
            Host.status.in_((HostStatus.up.value, HostStatus.degraded.value)),
            Host.last_report_at.is_not(None),
        )
        .order_by(Host.id)
    )
    candidates = result.scalars().all()

    stale: list[str] = []
    outcomes: list[TargetOutcome] = []
    for host in candidates:
        last_report = host.last_report_at
        if last_report is None:
            continue
        interval_seconds = float(host.report_interval_seconds or _DEFAULT_REPORT_INTERVAL_SECONDS)
        age = moment - _as_utc(last_report)
        if age <= timedelta(seconds=STALE_AFTER_INTERVALS * interval_seconds):
            continue
        stale.append(host.id)
        outcomes.extend(
            await _evaluate_rules(
                session,
                host,
                moment=moment,
                report=None,
                applies=lambda effective: effective.rule.metric == PROCESS_PRESENT,
                observe=_unconfirmed_presence,
                resolve_unobserved=False,
            )
        )

    if not stale:
        logger.debug("alert sweep: no stale host among %d reporting host(s)", len(candidates))
    return SweepReport(stale_hosts=tuple(stale), outcomes=tuple(outcomes))


def _unconfirmed_presence(
    effective: _EffectiveRule, report: AgentReport | None
) -> list[_Observation]:
    """Return the absent reading a stale host's presence rule is evaluated against.

    ``report`` is always ``None`` here: the host has stopped reporting, so nothing
    confirms the process is still running. The presence reading is therefore ``0``
    for the rule's target, and the rule's own comparison decides whether that
    breaches — which for an ``absent`` rule it does.
    """
    del report
    target = effective.target.strip()
    if target == "":
        return []
    value = 0.0
    return [
        _Observation(
            target, value, _breaches(str(effective.rule.comparison), effective.threshold, value)
        )
    ]
