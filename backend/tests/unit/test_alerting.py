"""Unit tests for ``app.services.alerting`` and ``app.workers.evaluation``.

These pin the pure logic of plan 0.4.6 without a database, a network or a real
clock: the fixed public surface the alerts routes import, the override resolution
of :func:`app.services.alerting.effective_rule`, the breach comparison matrix,
the observations one report produces for each of the four rule metrics, the
per-host in-flight guard, and the 15-second sweep worker's delegation to the
service. Persistence, the state machine's writes and everything transactional
belong to ``backend/tests/integration/test_alerting.py``.
"""

from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, get_args

import pytest
from pydantic import ValidationError

from app.db.models import (
    AlertInstance,
    AlertRule,
    AlertRuleOverride,
    AlertRuleState,
    AlertState,
    Host,
    Metric,
)
from app.main import JsonLogFormatter
from app.schemas.agent import (
    AgentReport,
    CpuMetrics,
    DiskMetrics,
    InventoryBlock,
    MemMetrics,
    MetricsBlock,
    ProcessInfo,
    SystemdUnit,
)
from app.schemas.alerts import AlertInstanceRead
from app.schemas.reports import IncidentKind
from app.services import alerting
from app.services.alerting import (
    ACKNOWLEDGED,
    EVENT_ACKNOWLEDGED,
    EVENT_FIRING,
    EVENT_RESOLVED,
    EVENT_SILENCED,
    FIRING,
    PENDING,
    RESOLVED,
    SWEEP_SILENT_INTERVALS,
    EffectiveRule,
    Transition,
    effective_rule,
    reset_alerting,
)
from app.workers import evaluation
from app.workers.scheduler import JOB_EVALUATION, Job, Scheduler

HOST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7F"
NOW = datetime(2026, 5, 4, 10, 15, 0, tzinfo=UTC)


# --------------------------------------------------------------------------- builders


def _rule(**overrides: Any) -> AlertRule:
    """An unsaved ``alert_rules`` row carrying the defaults plan 0.4.6 names."""
    values: dict[str, Any] = {
        "name": "High CPU",
        "metric": "cpu.usage_total",
        "comparison": "gt",
        "threshold": 90.0,
        "unit": "%",
        "target": "",
        "consecutive_breaches": 2,
        "severity": "critical",
        "channels": [],
        "channel_config": None,
        "repeat_interval_seconds": 3600,
        "enabled": True,
    }
    values.update(overrides)
    return AlertRule(**values)


def _override(**overrides: Any) -> AlertRuleOverride:
    """An unsaved ``alert_rule_overrides`` row for the test host."""
    values: dict[str, Any] = {
        "rule_id": 1,
        "host_id": HOST_ID,
        "threshold": None,
        "consecutive_breaches": None,
        "target": None,
        "enabled": None,
    }
    values.update(overrides)
    return AlertRuleOverride(**values)


def _disk(
    path: str, used_percent: float, *, fstype: str = "ext4", device: str = "/dev/sda1"
) -> DiskMetrics:
    return DiskMetrics(
        device=device,
        path=path,
        fstype=fstype,
        used_percent=used_percent,
        used_bytes=1_000,
        free_bytes=1_000,
        total_bytes=2_000,
        inodes_free=100,
    )


def _report(
    *,
    usage_idle: float | None = 50.0,
    used_percent: float = 40.0,
    disks: list[DiskMetrics] | None = None,
    processes: list[ProcessInfo] | None = None,
    units: list[SystemdUnit] | None = None,
    sequence: int = 0,
) -> AgentReport:
    """One valid report for the test host, with only the families a case needs.

    ``usage_idle=None`` omits the ``cpu`` family, which is the shape of a report whose
    cycle carried no CPU measurement: the agent leaves the family out rather than
    publishing a zero idle share that would derive into 100% busy.
    """
    cpu: CpuMetrics | None = None
    if usage_idle is not None:
        cpu = CpuMetrics(
            usage_user=10.0,
            usage_system=5.0,
            usage_idle=usage_idle,
            usage_iowait=0.0,
            usage_steal=0.0,
        )
    return AgentReport(
        schema_version=1,
        host_id=HOST_ID,
        sequence=sequence,
        collected_at=NOW,
        metrics=MetricsBlock(
            cpu=cpu,
            mem=MemMetrics(
                used_percent=used_percent,
                used_bytes=4_000,
                available_bytes=6_000,
                total_bytes=10_000,
                cached_bytes=1_000,
                swap_used_percent=0.0,
            ),
            disk=disks or [],
        ),
        inventory=InventoryBlock(
            hostname="sim-host-a",
            processes=processes or [],
            units=units or [],
        ),
    )


def _effective(rule: AlertRule, *, target: str = "") -> EffectiveRule:
    """The effective view of ``rule`` for observation tests that name no override."""
    return EffectiveRule(
        rule=rule,
        threshold=rule.threshold,
        consecutive_breaches=int(rule.consecutive_breaches),
        target=target if target else str(rule.target or ""),
        enabled=bool(rule.enabled),
    )


class _ExplodingSession:
    """A session double that fails the test if anything touches it."""

    async def execute(self, *args: object, **kwargs: object) -> object:
        raise AssertionError("the in-flight guard must return before touching the session")


class _Answers:
    """The part of a SQLAlchemy result the evaluator reads: ``.scalars().all()``."""

    def __init__(self, rows: list[Any]) -> None:
        self._rows = rows

    def scalars(self) -> _Answers:
        return self

    def all(self) -> list[Any]:
        return self._rows


class _ReadOnlySession:
    """A session double that answers ``_evaluate``'s three reads and refuses every write.

    ``_load_rules``, ``_state_rows_for`` and ``_open_instances_for`` execute one
    statement each and read ``.scalars().all()``, so the answers are handed back in
    that order. ``add`` and ``flush`` fail the test: a rule the report carries no
    measurement for must be skipped before anything is opened or advanced.
    """

    def __init__(
        self,
        rules: list[Any],
        states: list[Any] | None = None,
        instances: list[Any] | None = None,
    ) -> None:
        self._answers = [
            _Answers(list(rules)),
            _Answers(states or []),
            _Answers(instances or []),
        ]
        self.statements: list[Any] = []

    async def execute(self, statement: Any) -> _Answers:
        self.statements.append(statement)
        return self._answers.pop(0)

    def add(self, obj: Any) -> None:
        raise AssertionError(f"add({obj!r}) called: an unobserved rule must not write a row")

    async def flush(self) -> None:
        raise AssertionError("flush() called: an unobserved rule must not write a row")


# ------------------------------------------------------------------- public surface


def test_public_surface_exposes_the_names_the_routes_import() -> None:
    required = {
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
    }
    assert set(alerting.__all__) == required
    for name in required:
        assert hasattr(alerting, name), name


def test_host_down_constants_name_the_system_owned_liveness_rule() -> None:
    # Plan 0.4.6's synthetic host_down alert: the rule's name, its liveness metric and
    # the recipient list the seed job's alert rules carry. ``host.alive`` is the stored
    # metric vocabulary's fifth member and no request body may name it.
    assert alerting.HOST_DOWN_RULE_NAME == "Host down"
    assert alerting.HOST_DOWN_METRIC == "host.alive"
    assert Metric.host_alive.value == alerting.HOST_DOWN_METRIC
    assert alerting.HOST_DOWN_RECIPIENTS == ("ops@fleetview.local",)


def test_state_and_event_constants_match_the_declared_vocabularies() -> None:
    assert (PENDING, FIRING, ACKNOWLEDGED, RESOLVED) == (
        "pending",
        "firing",
        "acknowledged",
        "resolved",
    )
    assert {state.value for state in AlertState} == {PENDING, FIRING, ACKNOWLEDGED, RESOLVED}
    assert (EVENT_FIRING, EVENT_ACKNOWLEDGED, EVENT_RESOLVED, EVENT_SILENCED) == (
        "alert_firing",
        "alert_acknowledged",
        "alert_resolved",
        "alert_silenced",
    )
    assert {EVENT_FIRING, EVENT_ACKNOWLEDGED, EVENT_RESOLVED, EVENT_SILENCED} <= set(
        get_args(IncidentKind)
    )
    assert SWEEP_SILENT_INTERVALS == 3


def test_transition_carries_the_state_machine_shape() -> None:
    transition = Transition(
        instance_id=7,
        host_id=HOST_ID,
        rule_id=3,
        target="",
        from_state=PENDING,
        to_state=FIRING,
        event_type=EVENT_FIRING,
        value=95.0,
    )
    assert transition.from_state == PENDING
    assert transition.to_state == FIRING
    assert transition.event_type == EVENT_FIRING
    assert transition.value == 95.0


# ------------------------------------------------------------------- effective rule


def test_effective_rule_without_an_override_is_the_rule_itself() -> None:
    rule = _rule()
    effective = effective_rule(rule, None)
    assert effective.rule is rule
    assert effective.threshold == 90.0
    assert effective.consecutive_breaches == 2
    assert effective.target == ""
    assert effective.enabled is True


def test_effective_rule_override_replaces_only_the_members_it_sets() -> None:
    rule = _rule()

    threshold_only = effective_rule(rule, _override(threshold=80.0))
    assert threshold_only.threshold == 80.0
    assert threshold_only.consecutive_breaches == 2
    assert threshold_only.target == ""
    assert threshold_only.enabled is True

    count_only = effective_rule(rule, _override(consecutive_breaches=5))
    assert count_only.threshold == 90.0
    assert count_only.consecutive_breaches == 5

    target_only = effective_rule(rule, _override(target="nginx.service"))
    assert target_only.target == "nginx.service"
    assert target_only.threshold == 90.0


def test_effective_rule_override_enabled_replaces_the_rules_own_flag() -> None:
    rule = _rule()
    assert effective_rule(rule, _override(enabled=False)).enabled is False
    assert effective_rule(rule, _override(enabled=None)).enabled is True
    assert effective_rule(rule, _override(enabled=True)).enabled is True
    # An override that sets enabled decides the host on its own (plan 0.4.6), so
    # a rule created disabled can be switched on for one host at a time; an
    # override that leaves it NULL still inherits the rule's flag.
    disabled_rule = _rule(enabled=False)
    assert effective_rule(disabled_rule, None).enabled is False
    assert effective_rule(disabled_rule, _override(enabled=None)).enabled is False
    assert effective_rule(disabled_rule, _override(enabled=True)).enabled is True


def test_effective_rule_keeps_an_absent_rules_null_threshold() -> None:
    rule = _rule(metric="process.present", comparison="absent", threshold=None, target="nginx")
    effective = effective_rule(rule, _override(target="nginx.service"))
    assert effective.threshold is None
    assert effective.target == "nginx.service"


# -------------------------------------------------------------------- breach matrix


@pytest.mark.parametrize(
    ("comparison", "value", "threshold", "expected"),
    [
        ("gt", 90.1, 90.0, True),
        ("gt", 90.0, 90.0, False),
        ("gt", 89.9, 90.0, False),
        ("gt", None, 90.0, False),
        ("gt", 5.0, None, False),
        ("lt", 9.9, 10.0, True),
        ("lt", 10.0, 10.0, False),
        ("lt", 10.1, 10.0, False),
        ("lt", None, 10.0, False),
        ("lt", 5.0, None, False),
        ("absent", 0.0, None, True),
        ("absent", 1.0, None, False),
        ("absent", None, None, False),
        ("neq", 5.0, 1.0, False),
    ],
)
def test_breach_comparison_matrix(
    comparison: str, value: float | None, threshold: float | None, expected: bool
) -> None:
    assert alerting._breaches(comparison, value, threshold) is expected


# --------------------------------------------------------------------- observations


def test_cpu_observation_is_one_minus_idle_as_usage_total() -> None:
    rule = _rule(metric="cpu.usage_total")
    observed = alerting._observe(_effective(rule), _report(usage_idle=12.5))
    assert observed == {"": 87.5}


def test_cpu_observation_is_none_when_the_report_carries_no_cpu_measurement() -> None:
    """A cycle the agent measured no CPU in has no ``usage_total`` to derive."""
    rule = _rule(metric="cpu.usage_total")
    assert alerting._observe(_effective(rule), _report(usage_idle=None)) is None


def test_a_report_without_cpu_still_observes_the_other_families() -> None:
    """Only the CPU rule is unobservable: an absent cpu family touches nothing else."""
    rule = _rule(metric="mem.used_percent", threshold=95.0)
    report = _report(usage_idle=None, used_percent=96.5)
    assert alerting._observe(_effective(rule), report) == {"": 96.5}


def test_memory_observation_is_used_percent() -> None:
    rule = _rule(metric="mem.used_percent", threshold=95.0)
    observed = alerting._observe(_effective(rule), _report(used_percent=96.5))
    assert observed == {"": 96.5}


def test_disk_observations_are_per_path_with_tmpfs_excluded_and_max_on_duplicates() -> None:
    rule = _rule(metric="disk.used_percent", threshold=85.0)
    report = _report(
        disks=[
            _disk("/data", 40.0),
            _disk("/data", 70.0),
            _disk("/data", 55.0),
            _disk("/boot", 55.0, fstype="vfat", device="/dev/sda2"),
            _disk("/run", 99.0, fstype="tmpfs", device="tmpfs"),
            _disk("/mnt/ram", 99.0, fstype=" TMPFS ", device="tmpfs"),
        ]
    )
    assert alerting._observe(_effective(rule), report) == {"/data": 70.0, "/boot": 55.0}


def test_process_observation_reads_a_process_by_name() -> None:
    rule = _rule(metric="process.present", comparison="absent", threshold=None, target="nginx")
    report = _report(processes=[ProcessInfo(pid=21, name="nginx")])
    assert alerting._observe(_effective(rule), report) == {"nginx": 1.0}


def test_process_observation_reads_an_active_systemd_unit() -> None:
    rule = _rule(
        metric="process.present", comparison="absent", threshold=None, target="nginx.service"
    )
    report = _report(units=[SystemdUnit(name="nginx.service", active_state="active")])
    assert alerting._observe(_effective(rule), report) == {"nginx.service": 1.0}


@pytest.mark.parametrize("active_state", ["inactive", "failed", "activating"])
def test_process_observation_counts_an_inactive_unit_as_absent(active_state: str) -> None:
    rule = _rule(
        metric="process.present", comparison="absent", threshold=None, target="nginx.service"
    )
    report = _report(units=[SystemdUnit(name="nginx.service", active_state=active_state)])
    assert alerting._observe(_effective(rule), report) == {"nginx.service": 0.0}


def test_process_observation_is_zero_when_the_watched_name_is_gone() -> None:
    rule = _rule(metric="process.present", comparison="absent", threshold=None, target="redis")
    report = _report(
        processes=[ProcessInfo(pid=21, name="nginx")],
        units=[SystemdUnit(name="nginx.service", active_state="active")],
    )
    assert alerting._observe(_effective(rule), report) == {"redis": 0.0}


def test_process_observation_of_a_blank_target_is_empty() -> None:
    rule = _rule(metric="process.present", comparison="absent", threshold=None, target="")
    assert alerting._observe(_effective(rule), _report()) == {}


def test_an_unknown_metric_observes_nothing() -> None:
    # The two CHECK constraints on alert_rules close the metric vocabulary, so a
    # row outside it cannot be stored; the evaluator still refuses to guess.
    rule = _rule(metric="net.recv_bps", threshold=1.0)
    assert alerting._observe(_effective(rule), _report()) == {}


def test_a_naive_injected_instant_is_read_as_utc() -> None:
    naive = datetime(2026, 5, 4, 10, 15, 0)
    assert alerting._moment(naive) == NOW
    assert alerting._moment(naive).tzinfo is UTC


# ---------------------------------------------------------------- in-flight guard


@pytest.mark.asyncio
async def test_evaluation_is_skipped_while_one_for_the_host_is_in_flight() -> None:
    host = Host(id=HOST_ID, name="web-1")
    alerting._in_flight.add(HOST_ID)
    try:
        transitions = await alerting.evaluate_report(
            host,
            _report(usage_idle=1.0),
            session=_ExplodingSession(),  # type: ignore[arg-type]
            now=NOW,
        )
    finally:
        alerting._in_flight.discard(HOST_ID)
    assert transitions == []


def test_reset_alerting_clears_the_in_flight_set() -> None:
    alerting._in_flight.add(HOST_ID)
    reset_alerting()
    assert HOST_ID not in alerting._in_flight


# ------------------------------------------------------------- unmeasured CPU cycle


@pytest.mark.asyncio
async def test_a_report_with_no_cpu_measurement_counts_no_breach_and_opens_no_instance() -> None:
    """The CPU rule is skipped outright: no breach counted, no instance opened.

    ``consecutive_breaches=1`` is what makes the case discriminating: a report whose
    cpu family were read as 100% busy would open a firing instance on this one
    evaluation, while the unmeasured cycle must leave the rule state untouched.
    """
    rule = _rule(id=1, metric="cpu.usage_total", threshold=90.0, consecutive_breaches=1)
    host = Host(id=HOST_ID, name="web-1")
    session = _ReadOnlySession([rule])

    transitions = await alerting._evaluate(
        session,  # type: ignore[arg-type]
        host,
        _report(usage_idle=None),
        NOW,
    )

    assert transitions == []
    # The three reads and nothing else: no rule was advanced.
    assert len(session.statements) == 3


@pytest.mark.asyncio
async def test_a_report_with_no_cpu_measurement_leaves_an_open_instance_untouched() -> None:
    """Neither advanced nor resolved: an absent reading is not a recovery either."""
    rule = _rule(id=1, metric="cpu.usage_total", threshold=90.0, consecutive_breaches=2)
    state = AlertRuleState(
        host_id=HOST_ID,
        rule_id=1,
        target="",
        breach_count=2,
        state=FIRING,
        last_value=99.0,
        last_evaluated_at=NOW,
    )
    instance = AlertInstance(
        id=7,
        host_id=HOST_ID,
        rule_id=1,
        target="",
        state=FIRING,
        severity="critical",
        started_at=NOW,
    )
    host = Host(id=HOST_ID, name="web-1")
    session = _ReadOnlySession([rule], states=[state], instances=[instance])

    transitions = await alerting._evaluate(
        session,  # type: ignore[arg-type]
        host,
        _report(usage_idle=None),
        NOW + timedelta(seconds=30),
    )

    assert transitions == []
    assert (state.breach_count, state.state) == (2, FIRING)
    assert (state.last_value, state.last_evaluated_at) == (99.0, NOW)
    assert (instance.state, instance.resolved_at) == (FIRING, None)
    assert len(session.statements) == 3


# ------------------------------------------------------------------ evaluation worker


def test_evaluation_worker_declares_the_plan_cadence() -> None:
    assert evaluation.EVALUATION_INTERVAL_SECONDS == 15.0
    # The scheduler registers the loop through the house ``INTERVAL_SECONDS`` name.
    assert evaluation.INTERVAL_SECONDS == 15.0
    assert set(evaluation.__all__) == {
        "EVALUATION_INTERVAL_SECONDS",
        "INTERVAL_SECONDS",
        "run",
        "sweep_once",
    }


@pytest.mark.asyncio
async def test_sweep_once_returns_the_transitions_the_service_took(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    taken = [
        Transition(1, HOST_ID, 2, "", None, FIRING, EVENT_FIRING, 95.0),
        Transition(2, HOST_ID, 2, "/data", PENDING, RESOLVED, EVENT_RESOLVED, 10.0),
    ]
    seen: list[datetime | None] = []

    async def _sweep(session: object, *, now: datetime | None = None) -> list[Transition]:
        seen.append(now)
        return taken

    monkeypatch.setattr(alerting, "sweep", _sweep)
    sentinel = object()
    assert await evaluation.sweep_once(sentinel, now=NOW) == 2  # type: ignore[arg-type]
    assert seen == [NOW]


@dataclass
class _ScopeProbe:
    """Records how many sessions the tick opened and whether it committed one."""

    sessions: int = 0
    committed: int = 0


@pytest.mark.asyncio
async def test_run_opens_one_session_commits_it_and_propagates_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    probe = _ScopeProbe()
    errors: list[BaseException] = []

    @asynccontextmanager
    async def _scope() -> AsyncIterator[SimpleNamespace]:
        probe.sessions += 1
        try:
            yield SimpleNamespace()
            probe.committed += 1
        except BaseException as error:  # the probe records what crossed it
            errors.append(error)
            raise

    async def _sweep(session: object, *, now: datetime | None = None) -> list[Transition]:
        return []

    monkeypatch.setattr(evaluation, "session_scope", _scope)
    monkeypatch.setattr(alerting, "sweep", _sweep)
    await evaluation.run(now=NOW)
    assert (probe.sessions, probe.committed) == (1, 1)

    async def _failing(session: object, *, now: datetime | None = None) -> list[Transition]:
        raise RuntimeError("sweep failed")

    monkeypatch.setattr(alerting, "sweep", _failing)
    with pytest.raises(RuntimeError, match="sweep failed"):
        await evaluation.run(now=NOW + timedelta(seconds=15))
    assert probe.sessions == 2
    assert probe.committed == 1
    assert len(errors) == 1


@pytest.mark.asyncio
async def test_a_failed_tick_logs_nothing_here_and_frees_the_next_tick(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A failed tick raises without a record of its own, and the guard is cleared."""
    evaluation.reset_evaluation_state()
    opened = 0
    moments: list[datetime | None] = []

    @asynccontextmanager
    async def _scope() -> AsyncIterator[SimpleNamespace]:
        nonlocal opened
        opened += 1
        yield SimpleNamespace()

    async def _failing(session: object, *, now: datetime | None = None) -> list[Transition]:
        raise RuntimeError("sweep failed")

    async def _succeeding(session: object, *, now: datetime | None = None) -> list[Transition]:
        moments.append(now)
        return []

    monkeypatch.setattr(evaluation, "session_scope", _scope)
    monkeypatch.setattr(alerting, "sweep", _failing)
    try:
        with caplog.at_level(logging.DEBUG, logger="app.workers.evaluation"):
            with pytest.raises(RuntimeError, match="sweep failed"):
                await evaluation.run(now=NOW)
            assert evaluation.last_result() is None

            # The guard was cleared in ``finally``: the next tick opens its session.
            monkeypatch.setattr(alerting, "sweep", _succeeding)
            later = NOW + timedelta(seconds=15)
            await evaluation.run(now=later)

        assert moments == [later]
        assert opened == 2
        assert evaluation.last_result() == later
        noisy = [
            record
            for record in caplog.records
            if record.name == "app.workers.evaluation" and record.levelno >= logging.WARNING
        ]
        assert noisy == []
    finally:
        evaluation.reset_evaluation_state()


@pytest.mark.asyncio
async def test_the_scheduler_logs_a_failed_evaluation_tick_once_with_the_job_name(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The scheduler's job-named ERROR is the one record a failed tick produces."""
    evaluation.reset_evaluation_state()

    @asynccontextmanager
    async def _scope() -> AsyncIterator[SimpleNamespace]:
        yield SimpleNamespace()

    async def _failing(session: object, *, now: datetime | None = None) -> list[Transition]:
        raise RuntimeError("sweep failed")

    monkeypatch.setattr(evaluation, "session_scope", _scope)
    monkeypatch.setattr(alerting, "sweep", _failing)
    job = Job(
        name=JOB_EVALUATION, interval_seconds=evaluation.INTERVAL_SECONDS, tick=evaluation.run
    )
    scheduler = Scheduler([job])
    try:
        # One tick by hand: deterministic, with no loop and no sleep.
        with caplog.at_level(logging.DEBUG, logger="app.workers.evaluation"):
            await scheduler._run_tick(job)
    finally:
        evaluation.reset_evaluation_state()

    assert job.last_error == "RuntimeError: sweep failed"
    assert job.last_run_at is None
    errors = [record for record in caplog.records if record.levelno >= logging.ERROR]
    assert len(errors) == 1
    assert errors[0].name == "app.workers.scheduler"
    assert errors[0].getMessage() == (
        f"Background job {JOB_EVALUATION} failed: RuntimeError: sweep failed"
    )
    assert [
        record
        for record in caplog.records
        if record.name == "app.workers.evaluation" and record.levelno >= logging.WARNING
    ] == []


@pytest.mark.asyncio
async def test_tick_debug_records_carry_the_outcome_as_structured_fields(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The tick outcome travels as ``extra`` fields, not interpolated into the prose."""
    evaluation.reset_evaluation_state()
    taken = [
        Transition(1, HOST_ID, 2, "", None, FIRING, EVENT_FIRING, 95.0),
        Transition(2, HOST_ID, 2, "/data", PENDING, RESOLVED, EVENT_RESOLVED, 10.0),
        Transition(3, HOST_ID, 3, "", PENDING, FIRING, EVENT_FIRING, 99.0),
    ]
    nested: list[int] = []

    @asynccontextmanager
    async def _scope() -> AsyncIterator[SimpleNamespace]:
        # A tick that arrives while this one is in flight is skipped, not queued.
        await evaluation.run(now=NOW + timedelta(seconds=5))
        nested.append(1)
        yield SimpleNamespace()

    async def _sweep(session: object, *, now: datetime | None = None) -> list[Transition]:
        return taken

    monkeypatch.setattr(evaluation, "session_scope", _scope)
    monkeypatch.setattr(alerting, "sweep", _sweep)
    try:
        with caplog.at_level(logging.DEBUG, logger="app.workers.evaluation"):
            await evaluation.run(now=NOW)
    finally:
        evaluation.reset_evaluation_state()

    assert nested == [1]
    records = [record for record in caplog.records if record.name == "app.workers.evaluation"]
    skipped = [record for record in records if getattr(record, "outcome", None) == "skipped"]
    completed = [record for record in records if getattr(record, "outcome", None) == "completed"]

    assert len(skipped) == 1
    assert skipped[0].levelno == logging.DEBUG
    assert skipped[0].getMessage() == "evaluation tick skipped: previous tick still running"

    assert len(completed) == 1
    finished = completed[0]
    assert finished.levelno == logging.DEBUG
    assert finished.getMessage() == "alert evaluation tick finished"
    assert finished.transitions == 3  # type: ignore[attr-defined]
    latency_ms = finished.latency_ms  # type: ignore[attr-defined]
    assert isinstance(latency_ms, float)
    assert latency_ms >= 0.0

    payload = json.loads(JsonLogFormatter().format(finished))
    assert payload["message"] == "alert evaluation tick finished"
    assert payload["outcome"] == "completed"
    assert payload["transitions"] == 3
    assert payload["latency_ms"] == latency_ms


# --------------------------------------------------------------------- edge paths


OTHER_HOST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7G"


def _instance_read() -> AlertInstanceRead:
    """The wire read model of one open instance, as ``list_alerts`` builds it."""
    return AlertInstanceRead(
        id=1,
        host_id=HOST_ID,
        rule_id=2,
        target="",
        state=FIRING,
        severity="critical",
        started_at=NOW,
    )


def test_override_lookup_walks_past_an_override_belonging_to_another_host() -> None:
    """A rule with several overrides resolves the one for the host asked about."""
    mine = _override(host_id=HOST_ID, threshold=50.0)
    rule = _rule()
    rule.overrides = [_override(host_id=OTHER_HOST_ID, threshold=70.0), mine]
    assert alerting._override_for(rule, HOST_ID) is mine
    assert alerting._override_for(rule, OTHER_HOST_ID) is rule.overrides[0]
    assert alerting._override_for(rule, "01JQ8Z6T9K4M2X5V7B1C3D5E7H") is None


@pytest.mark.parametrize(
    ("last_value", "breach_count", "expected"),
    [
        pytest.param(None, None, (None, None), id="nothing-to-copy"),
        pytest.param(97.5, None, (97.5, None), id="value-only"),
        pytest.param(None, 3, (None, 3), id="count-only"),
        pytest.param(97.5, 3, (97.5, 3), id="both"),
    ],
)
def test_with_stored_state_copies_only_the_members_the_state_row_holds(
    last_value: float | None,
    breach_count: int | None,
    expected: tuple[float | None, int | None],
) -> None:
    """Each member is filled in on its own, and a row holding neither changes nothing."""
    read = _instance_read()
    merged = alerting._with_stored_state(read, last_value=last_value, breach_count=breach_count)
    assert (merged.value, merged.breach_count) == expected
    # A row with nothing to contribute answers the read model it was handed.
    assert (merged is read) is (last_value is None and breach_count is None)


@pytest.mark.parametrize(
    ("loc", "expected_name"),
    [
        pytest.param(("body", "name"), "name", id="body-prefix"),
        pytest.param(("query", "limit"), "limit", id="query-prefix"),
        pytest.param(("path", "id"), "id", id="path-prefix"),
        pytest.param(("name",), "name", id="no-prefix"),
        pytest.param((0,), "body", id="no-string-part"),
    ],
)
def test_field_messages_strips_the_request_location_prefix(
    loc: tuple[str | int, ...], expected_name: str
) -> None:
    """The API reports the field name alone, and ``body`` when there is none to name."""
    error = ValidationError.from_exception_data(
        "AlertRuleCreate", [{"type": "missing", "loc": loc, "input": {}}]
    )
    assert alerting._field_messages(error) == {expected_name: "Field required"}
