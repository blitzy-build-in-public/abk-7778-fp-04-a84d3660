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

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, get_args

import pytest

from app.db.models import AlertRule, AlertRuleOverride, AlertState, Host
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
    usage_idle: float = 50.0,
    used_percent: float = 40.0,
    disks: list[DiskMetrics] | None = None,
    processes: list[ProcessInfo] | None = None,
    units: list[SystemdUnit] | None = None,
    sequence: int = 0,
) -> AgentReport:
    """One valid report for the test host, with only the families a case needs."""
    return AgentReport(
        schema_version=1,
        host_id=HOST_ID,
        sequence=sequence,
        collected_at=NOW,
        metrics=MetricsBlock(
            cpu=CpuMetrics(
                usage_user=10.0,
                usage_system=5.0,
                usage_idle=usage_idle,
                usage_iowait=0.0,
                usage_steal=0.0,
            ),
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


# ------------------------------------------------------------------- public surface


def test_public_surface_exposes_the_names_the_routes_import() -> None:
    required = {
        "ACKNOWLEDGED",
        "EVENT_ACKNOWLEDGED",
        "EVENT_FIRING",
        "EVENT_RESOLVED",
        "EVENT_SILENCED",
        "FIRING",
        "PENDING",
        "RESOLVED",
        "SWEEP_SILENT_INTERVALS",
        "EffectiveRule",
        "Transition",
        "acknowledge",
        "create_rule",
        "effective_rule",
        "evaluate_report",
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
