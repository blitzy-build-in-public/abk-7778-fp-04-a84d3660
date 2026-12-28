"""Unit tests for the threshold decisions in ``app.services.alerting``.

What is asserted here is the decision each rule type makes over the report in hand —
the comparison vocabulary, the derived ``cpu.usage_total`` reading, the per-mount disk
observations with ``tmpfs`` excluded, the presence reading of an ``absent`` rule
against the process table and the systemd units, and how a per-host override folds
over its rule. The database side of the state machine is covered by
``tests/integration/test_alerting.py``; this file needs no PostgreSQL.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from app.db.models import AlertRule, AlertRuleOverride
from app.schemas.agent import AgentReport, InventoryBlock, ProcessInfo, SystemdUnit
from app.services import alerting

COLLECTED_AT = datetime(2026, 5, 4, 10, 15, 0, tzinfo=UTC)
HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"

_CPU = {
    "usage_user": 41.2,
    "usage_system": 12.7,
    "usage_idle": 44.9,
    "usage_iowait": 1.1,
    "usage_steal": 0.0,
}
_MEM = {
    "used_percent": 63.4,
    "used_bytes": 4257218560,
    "available_bytes": 2458353664,
    "total_bytes": 8323203072,
    "cached_bytes": 1752207360,
    "swap_used_percent": 2.0,
}


def _disk(path: str, used_percent: float, *, fstype: str = "ext4") -> dict[str, object]:
    """Return one valid disk reading for ``path`` at ``used_percent``."""
    return {
        "device": "/dev/vda1",
        "path": path,
        "fstype": fstype,
        "used_percent": used_percent,
        "used_bytes": 26843545600,
        "free_bytes": 10737418240,
        "total_bytes": 40265318400,
        "inodes_free": 1183422,
    }


def _report(
    *,
    cpu_idle: float = 44.9,
    mem_used_percent: float = 63.4,
    disks: list[dict[str, object]] | None = None,
    processes: tuple[str, ...] = ("nginx",),
    units: tuple[tuple[str, str], ...] = (),
) -> AgentReport:
    """Build one valid report with the readings a test needs."""
    return AgentReport.model_validate(
        {
            "schema_version": 1,
            "host_id": HOST_ID,
            "sequence": 1,
            "collected_at": COLLECTED_AT,
            "metrics": {
                "cpu": dict(_CPU) | {"usage_idle": cpu_idle},
                "mem": dict(_MEM) | {"used_percent": mem_used_percent},
                "disk": list(disks if disks is not None else [_disk("/", 71.8)]),
                "net": [],
            },
            "inventory": InventoryBlock(
                hostname="web-1",
                processes=[
                    ProcessInfo(pid=index + 1, name=name) for index, name in enumerate(processes)
                ],
                units=[SystemdUnit(name=name, active_state=state) for name, state in units],
            ).model_dump(),
        }
    )


def _rule(**overrides: object) -> AlertRule:
    """Return an unsaved rule row carrying the plan's CPU default and ``overrides``."""
    values: dict[str, object] = {
        "name": "cpu-high",
        "metric": alerting.CPU_USAGE_TOTAL,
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
    } | overrides
    return AlertRule(**values)


def _override(**overrides: object) -> AlertRuleOverride:
    """Return an unsaved override row whose unset columns inherit the rule."""
    values: dict[str, object] = {
        "rule_id": 1,
        "host_id": HOST_ID,
        "threshold": None,
        "consecutive_breaches": None,
        "target": None,
        "enabled": None,
    } | overrides
    return AlertRuleOverride(**values)


def _effective(rule: AlertRule, override: AlertRuleOverride | None = None) -> object:
    """Fold ``override`` over ``rule`` the way evaluation does."""
    return alerting._effective_rule(rule, override)


# ------------------------------------------------------------------- the comparisons


def test_gt_breaches_only_above_the_threshold() -> None:
    assert alerting._breaches("gt", 90.0, 95.0) is True
    assert alerting._breaches("gt", 90.0, 90.0) is False


def test_lt_breaches_only_below_the_threshold() -> None:
    assert alerting._breaches("lt", 10.0, 9.9) is True
    assert alerting._breaches("lt", 10.0, 10.0) is False


def test_absent_breaches_only_on_an_absent_reading() -> None:
    assert alerting._breaches("absent", None, 0.0) is True
    assert alerting._breaches("absent", None, 1.0) is False


def test_a_comparison_without_a_threshold_never_breaches() -> None:
    assert alerting._breaches("gt", None, 99.0) is False


# --------------------------------------------------------------------- the readings


def test_cpu_usage_total_is_derived_as_one_hundred_minus_idle() -> None:
    effective = _effective(_rule())
    observations = alerting._observations(effective, _report(cpu_idle=44.9))

    assert len(observations) == 1
    assert observations[0].target == ""
    assert observations[0].value == pytest.approx(55.1)
    assert observations[0].breaching is False


def test_a_breaching_cpu_report_is_marked_breaching() -> None:
    effective = _effective(_rule())
    observations = alerting._observations(effective, _report(cpu_idle=4.0))

    assert observations[0].value == pytest.approx(96.0)
    assert observations[0].breaching is True


def test_memory_compares_the_stored_percent_field() -> None:
    effective = _effective(_rule(name="mem-high", metric=alerting.MEM_USED_PERCENT, threshold=95.0))
    observations = alerting._observations(effective, _report(mem_used_percent=96.5))

    assert [(item.target, item.value, item.breaching) for item in observations] == [
        ("", pytest.approx(96.5), True)
    ]


def test_a_disk_rule_observes_each_mount_under_its_path_and_skips_tmpfs() -> None:
    effective = _effective(
        _rule(name="disk-high", metric=alerting.DISK_USED_PERCENT, threshold=85.0)
    )
    report = _report(
        disks=[
            _disk("/", 91.0),
            _disk("/var", 80.0),
            _disk("/run", 99.0, fstype="tmpfs"),
        ]
    )

    observations = alerting._observations(effective, report)

    assert [(item.target, item.breaching) for item in observations] == [
        ("/", True),
        ("/var", False),
    ]


def test_a_host_reporting_no_filesystem_yields_no_disk_observation() -> None:
    effective = _effective(
        _rule(name="disk-high", metric=alerting.DISK_USED_PERCENT, threshold=85.0)
    )

    assert alerting._observations(effective, _report(disks=[])) == []


def test_a_presence_rule_reads_one_when_the_process_is_running() -> None:
    effective = _effective(
        _rule(
            name="nginx-running",
            metric=alerting.PROCESS_PRESENT,
            comparison="absent",
            threshold=None,
            target="nginx",
        )
    )
    observations = alerting._observations(effective, _report(processes=("nginx",)))

    assert [(item.target, item.value, item.breaching) for item in observations] == [
        ("nginx", 1.0, False)
    ]


def test_an_absent_rule_breaches_when_the_process_stopped() -> None:
    effective = _effective(
        _rule(
            name="nginx-running",
            metric=alerting.PROCESS_PRESENT,
            comparison="absent",
            threshold=None,
            target="nginx",
        )
    )
    observations = alerting._observations(effective, _report(processes=("sshd",)))

    assert [(item.target, item.value, item.breaching) for item in observations] == [
        ("nginx", 0.0, True)
    ]


def test_an_active_unit_satisfies_a_presence_rule() -> None:
    effective = _effective(
        _rule(
            name="nginx-unit",
            metric=alerting.PROCESS_PRESENT,
            comparison="absent",
            threshold=None,
            target="nginx.service",
        )
    )
    observations = alerting._observations(
        effective,
        _report(processes=(), units=(("nginx.service", "active"),)),
    )

    assert observations[0].breaching is False


def test_an_inactive_unit_does_not_satisfy_a_presence_rule() -> None:
    effective = _effective(
        _rule(
            name="nginx-unit",
            metric=alerting.PROCESS_PRESENT,
            comparison="absent",
            threshold=None,
            target="nginx",
        )
    )
    observations = alerting._observations(
        effective,
        _report(processes=(), units=(("nginx.service", "failed"),)),
    )

    assert observations[0].breaching is True


def test_a_presence_rule_without_a_target_observes_nothing() -> None:
    effective = _effective(
        _rule(
            name="process",
            metric=alerting.PROCESS_PRESENT,
            comparison="absent",
            threshold=None,
            target="",
        )
    )

    assert alerting._observations(effective, _report()) == []


def test_an_unknown_metric_observes_nothing() -> None:
    effective = _effective(_rule(name="odd", metric="net.errors_total"))

    assert alerting._observations(effective, _report()) == []


# ---------------------------------------------------------------- override folding


def test_a_rule_without_an_override_keeps_its_own_values() -> None:
    effective = _effective(_rule(target="/var", consecutive_breaches=3))

    assert effective.threshold == 90.0  # type: ignore[attr-defined]
    assert effective.consecutive_breaches == 3  # type: ignore[attr-defined]
    assert effective.target == "/var"  # type: ignore[attr-defined]
    assert effective.enabled is True  # type: ignore[attr-defined]


def test_an_override_with_null_columns_inherits_the_rule() -> None:
    effective = _effective(_rule(), _override(threshold=50.0))

    assert effective.threshold == 50.0  # type: ignore[attr-defined]
    assert effective.consecutive_breaches == 2  # type: ignore[attr-defined]
    assert effective.target == ""  # type: ignore[attr-defined]
    assert effective.enabled is True  # type: ignore[attr-defined]


def test_an_override_can_replace_the_threshold_breaches_target_and_enablement() -> None:
    effective = _effective(
        _rule(
            metric=alerting.PROCESS_PRESENT,
            comparison="absent",
            threshold=None,
            target="nginx",
        ),
        _override(threshold=None, consecutive_breaches=1, target="nginx.service", enabled=False),
    )

    assert effective.threshold is None  # type: ignore[attr-defined]
    assert effective.consecutive_breaches == 1  # type: ignore[attr-defined]
    assert effective.target == "nginx.service"  # type: ignore[attr-defined]
    assert effective.enabled is False  # type: ignore[attr-defined]


def test_the_stale_threshold_matches_the_liveness_degraded_rule() -> None:
    assert alerting.STALE_AFTER_INTERVALS == 1.5
