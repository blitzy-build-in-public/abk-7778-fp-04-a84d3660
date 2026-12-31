"""Integration tests for the PostgreSQL schema declared in ``app.db.models``.

The behaviour asserted here is the database's, not the ORM's: a partial unique index that
only PostgreSQL renders, ``UNIQUE NULLS NOT DISTINCT``, ``CHECK`` constraints on regular
expressions and array containment, ``GENERATED ALWAYS AS IDENTITY``, ``ON DELETE CASCADE``
and a declaratively partitioned table whose day partition can be dropped while every
configuration table stays untouched. None of that can be observed against SQLite or a
mock, so the suite runs against a real PostgreSQL 17.12 instance.

The harness is the shared one in ``tests/conftest.py``: the schema is the one the Alembic
migrations build, every test starts from truncated tables, and the partition helper, the
partial indexes and the trigger these cases assert are the ones production has. Only the
throwaway 2026-03-01 day partition a case attaches is created and dropped here, through
production's own ``ensure_log_partition``.
"""

from __future__ import annotations

import re
from collections.abc import AsyncIterator
from datetime import UTC, datetime

import pytest
import sqlalchemy as sa
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import (
    AlertEvent,
    AlertInstance,
    AlertRule,
    AlertRuleOverride,
    AlertRuleState,
    Base,
    Deployment,
    DeploymentTarget,
    Host,
    HostAction,
    HostLabel,
    HostStatusEvent,
    HostToken,
    LogEntry,
    LogLevel,
    LogSource,
    Metric,
    Service,
    ServiceCheck,
    ServiceHealthEvent,
)

pytestmark = pytest.mark.integration

# The Crockford base32 alphabet a ULID is written in (app.schemas.common.new_ulid).
ULID_PATTERN = re.compile(r"^[0-9A-HJKMNP-TV-Z]{26}$")

# The throwaway day the partition cases attach and drop, in the spelling production's
# ``log_partition_name`` gives a day partition: ``log_entries_`` plus the UTC day in YYYYMMDD.
DAY_PARTITION = "log_entries_20260301"


@pytest.fixture
def db(db_session: AsyncSession) -> AsyncSession:
    """The shared session over the schema the Alembic migrations build.

    ``db_session`` is ``tests/conftest.py``'s fixture: the tables, constraints, indexes,
    partition helper and trigger under test are the ones the migrations created, every test
    starts from truncated tables, and the session's transaction is the boundary the
    savepoints below nest in.
    """
    return db_session


@pytest.fixture(autouse=True)
async def _dropped_day_partition(db_session: AsyncSession) -> AsyncIterator[None]:
    """Leave the shared schema without the throwaway 2026-03-01 day partition.

    The migrated schema belongs to every module of the run, so a partition a case attached
    is dropped on the way out whatever the test did to it: the parent table and the day
    partition the migration created stay exactly as the migrations left them.
    """
    try:
        yield
    finally:
        await db_session.rollback()
        await db_session.execute(sa.text(f"DROP TABLE IF EXISTS {DAY_PARTITION}"))
        await db_session.commit()


async def _accepted(session: AsyncSession, statement: sa.Executable) -> sa.Result[sa.Any]:
    """Run ``statement``, expecting PostgreSQL to accept it."""
    return await session.execute(statement)


async def _refused(
    session: AsyncSession, statement: sa.Executable, error: type[DBAPIError] = IntegrityError
) -> DBAPIError:
    """Run ``statement`` in a savepoint and return the error PostgreSQL raised.

    The savepoint keeps the session usable afterwards: PostgreSQL aborts the whole
    transaction on the first error, so a refused statement rolled back to a marker leaves
    the rows the test accepted before it in place for the assertions that follow.
    """
    with pytest.raises(error) as caught:
        async with session.begin_nested():
            await session.execute(statement)
    return caught.value


async def _count(session: AsyncSession, model: type[Base], *where: sa.ColumnElement[bool]) -> int:
    """Return the number of rows of ``model`` matching ``where``."""
    statement = sa.select(sa.func.count()).select_from(model)
    for condition in where:
        statement = statement.where(condition)
    return await session.scalar(statement) or 0


async def _host(session: AsyncSession, name: str = "host-a") -> str:
    """Insert a host and return its ULID."""
    result = await session.execute(sa.insert(Host).values(name=name).returning(Host.id))
    return result.scalar_one()


async def _rule(session: AsyncSession, name: str = "cpu-high") -> int:
    """Insert a critical CPU rule and return its id."""
    result = await session.execute(
        sa.insert(AlertRule)
        .values(
            name=name,
            metric="cpu.usage_total",
            comparison="gt",
            threshold=90.0,
            unit="percent",
            severity="critical",
        )
        .returning(AlertRule.id)
    )
    return result.scalar_one()


async def _log_source(session: AsyncSession, host_id: str) -> int:
    """Insert a log source for ``host_id`` and return its id."""
    result = await session.execute(
        sa.insert(LogSource)
        .values(
            host_id=host_id,
            name="nginx-access",
            path="/var/log/nginx/access.log",
            allowed_root="/var/log/nginx",
        )
        .returning(LogSource.id)
    )
    return result.scalar_one()


async def _deployment_target(session: AsyncSession, host_id: str) -> int:
    """Insert a deployment target for ``host_id`` and return its id."""
    result = await session.execute(
        sa.insert(DeploymentTarget)
        .values(
            host_id=host_id,
            repo_path="/srv/app",
            remote="origin",
            branch="main",
            service_kind="systemd",
            service_name="fleetview-demo.service",
        )
        .returning(DeploymentTarget.id)
    )
    return result.scalar_one()


async def _add_day_partition(session: AsyncSession) -> None:
    """Attach the 2026-03-01 day partition through production's own helper."""
    await session.execute(sa.text("SELECT ensure_log_partition(DATE '2026-03-01')"))


async def test_services_null_unit_is_unique_per_host_and_signature(db: AsyncSession) -> None:
    """``uq_services_host_signature_unit`` treats NULL units as equal, not distinct."""
    host_id = await _host(db)
    service = sa.insert(Service).values

    await _accepted(db, service(host_id=host_id, signature="redis", display_name="redis"))
    # A host without systemd reports a NULL unit on every report: the second row must be
    # refused, or the inventory would grow one duplicate service per report.
    error = await _refused(db, service(host_id=host_id, signature="redis", display_name="redis"))
    assert "uq_services_host_signature_unit" in str(error)

    # A different signature on the same host still has a row of its own.
    await _accepted(db, service(host_id=host_id, signature="nginx", display_name="nginx"))

    # An explicit unit is part of the identity, and is unique in the same way.
    with_unit = {"host_id": host_id, "signature": "redis", "display_name": "redis"}
    await _accepted(db, service(**with_unit, unit="redis-server.service"))
    error = await _refused(db, service(**with_unit, unit="redis-server.service"))
    assert "uq_services_host_signature_unit" in str(error)


async def test_alert_instances_allows_one_open_instance_per_rule_target(db: AsyncSession) -> None:
    """``uq_alert_instances_open`` holds one open instance per (host, rule, target)."""
    host_id = await _host(db)
    rule_id = await _rule(db)
    instance = sa.insert(AlertInstance).values

    first = await db.execute(
        instance(host_id=host_id, rule_id=rule_id, state="pending", severity="critical").returning(
            AlertInstance.id
        )
    )
    first_id = first.scalar_one()

    # A repeat breach updates the open instance; it may not open a second one.
    error = await _refused(
        db, instance(host_id=host_id, rule_id=rule_id, state="firing", severity="critical")
    )
    assert "uq_alert_instances_open" in str(error)

    # Another target of the same rule is its own instance.
    await _accepted(
        db,
        instance(
            host_id=host_id, rule_id=rule_id, target="/var", state="firing", severity="critical"
        ),
    )

    # Resolving the first frees the slot: the next breach opens a fresh instance.
    await _accepted(
        db,
        sa.update(AlertInstance)
        .where(AlertInstance.id == first_id)
        .values(state="resolved", resolved_at=sa.func.now()),
    )
    await _accepted(
        db, instance(host_id=host_id, rule_id=rule_id, state="firing", severity="critical")
    )
    # An acknowledged instance is still open, so it occupies the slot too.
    error = await _refused(
        db,
        instance(host_id=host_id, rule_id=rule_id, state="acknowledged", severity="critical"),
    )
    assert "uq_alert_instances_open" in str(error)

    assert await _count(db, AlertInstance, AlertInstance.host_id == host_id) == 3


async def test_deployments_from_sha_must_be_a_full_hex_sha(db: AsyncSession) -> None:
    """``ck_deployments_from_sha_hex`` refuses anything but 40 lowercase hex characters."""
    host_id = await _host(db)
    target_id = await _deployment_target(db, host_id)
    deployment = sa.insert(Deployment).values
    base = {"host_id": host_id, "target_id": target_id, "kind": "deploy", "status": "running"}

    error = await _refused(db, deployment(**base, from_sha="HEAD; rm -rf /", to_sha="b" * 40))
    assert "ck_deployments_from_sha_hex" in str(error)

    # An abbreviated or uppercase sha is no more acceptable: the column stores the full
    # 40-character lowercase object name git prints.
    error = await _refused(db, deployment(**base, from_sha="ABC1234", to_sha=None))
    assert "ck_deployments_from_sha_hex" in str(error)

    # The to_sha CHECK is the same: a shell fragment there is refused as well.
    error = await _refused(db, deployment(**base, from_sha="a" * 40, to_sha="HEAD"))
    assert "ck_deployments_to_sha_hex" in str(error)

    # A full lowercase sha is accepted, and so is NULL: the first deploy of a target has
    # no previous revision and a rollback may not know its destination yet.
    await _accepted(db, deployment(**base, from_sha="a" * 40, to_sha="b" * 40))
    await _accepted(db, deployment(**base, from_sha=None, to_sha=None))


async def test_alert_rule_channels_breach_count_and_repeat_interval_are_constrained(
    db: AsyncSession,
) -> None:
    """The three vocabularies and windows an alert rule may claim are enforced by CHECKs."""
    rule = sa.insert(AlertRule).values
    base = {
        "name": "cpu-high",
        "metric": "cpu.usage_total",
        "comparison": "gt",
        "threshold": 90.0,
        "unit": "percent",
        "severity": "critical",
    }

    error = await _refused(db, rule(**base, channels=["pagerduty"]))
    assert "ck_alert_rules_channels_allowed" in str(error)

    error = await _refused(db, rule(**base, consecutive_breaches=11))
    assert "ck_alert_rules_consecutive_breaches_range" in str(error)

    error = await _refused(db, rule(**base, repeat_interval_seconds=59))
    assert "ck_alert_rules_repeat_interval_range" in str(error)

    # Lower breach counts than one are refused too: a rule fires on at least one breach.
    error = await _refused(db, rule(**base, consecutive_breaches=0))
    assert "ck_alert_rules_consecutive_breaches_range" in str(error)

    # The edges of both ranges and both notification channels are accepted.
    await _accepted(
        db,
        rule(
            **base,
            channels=["email", "slack"],
            consecutive_breaches=10,
            repeat_interval_seconds=60,
        ),
    )
    assert await _count(db, AlertRule) == 1


async def test_alert_rule_metric_is_limited_to_the_closed_vocabulary(db: AsyncSession) -> None:
    """``ck_alert_rules_metric_allowed`` admits the four rule metrics and ``host.alive``."""
    rule = sa.insert(AlertRule).values
    operator_metrics = (
        "cpu.usage_total",
        "mem.used_percent",
        "disk.used_percent",
        "process.present",
    )

    def values(name: str, metric: str) -> dict[str, object]:
        return {
            "name": name,
            "metric": metric,
            "comparison": "gt",
            "threshold": 90.0,
            "unit": "%",
            "severity": "critical",
        }

    # A stored metric outside the vocabulary would fail AlertRule response validation and turn
    # GET /alert-rules into a 500, so the database refuses to store one.
    for metric in ("cpu_percent", "cpu.usage", "process.absent", "host.down"):
        error = await _refused(db, rule(**values(f"refused-{metric}", metric)))
        assert "ck_alert_rules_metric_allowed" in str(error)

    # The four checks of plan 0.4.6 and the system-owned host.alive liveness metric are the
    # whole stored vocabulary, and the enum lists exactly those five.
    assert {member.value for member in Metric} == {*operator_metrics, "host.alive"}
    for index, metric in enumerate(operator_metrics):
        await _accepted(db, rule(**values(f"allowed-{index}", metric)))

    # host.alive is the metric the liveness worker owns: its rule is a presence check with no
    # threshold, unit or target, and the database accepts that row.
    await _accepted(
        db,
        rule(
            name="allowed-host-alive",
            metric="host.alive",
            comparison="absent",
            threshold=None,
            unit="",
            target="",
            severity="critical",
        ),
    )
    assert await _count(db, AlertRule) == 5


async def test_alert_rule_threshold_is_required_unless_the_rule_is_absent(
    db: AsyncSession,
) -> None:
    """``ck_alert_rules_threshold_required_unless_absent`` binds a threshold to non-absent rules."""
    rule = sa.insert(AlertRule).values
    base = {"severity": "critical"}

    # An ``absent`` rule compares presence, so it stores no threshold and is accepted as is.
    await _accepted(
        db,
        rule(
            **base,
            name="process-present",
            metric="process.present",
            comparison="absent",
            threshold=None,
            unit="",
            target="nginx.service",
        ),
    )

    # Every other comparison needs a number to compare against: a NULL there is refused rather
    # than coerced to zero, which would silently turn "no threshold" into "breach below 0".
    for comparison in ("gt", "lt"):
        error = await _refused(
            db,
            rule(
                **base,
                name=f"{comparison}-without-threshold",
                metric="cpu.usage_total",
                comparison=comparison,
                threshold=None,
                unit="%",
            ),
        )
        assert "ck_alert_rules_threshold_required_unless_absent" in str(error)

    # A threshold with a comparison that uses it is accepted alongside the absent rule.
    await _accepted(
        db,
        rule(
            **base,
            name="cpu-high",
            metric="cpu.usage_total",
            comparison="gt",
            threshold=90.0,
            unit="%",
        ),
    )
    assert await _count(db, AlertRule) == 2


async def test_hosts_without_an_id_get_distinct_ulids(db: AsyncSession) -> None:
    """``hosts.id`` is minted Python-side: two hosts created with no id get distinct ULIDs."""
    result = await db.execute(
        sa.insert(Host)
        .values([{"name": "ulid-a"}, {"name": "ulid-b"}])
        .returning(Host.id, Host.name)
    )
    rows = {row.name: row.id for row in result.all()}

    assert set(rows) == {"ulid-a", "ulid-b"}
    assert len(set(rows.values())) == 2
    for name, host_id in rows.items():
        assert len(host_id) == 26, f"{name} got a {len(host_id)}-character id"
        assert ULID_PATTERN.fullmatch(host_id), f"{name} got {host_id!r}, not a ULID"

    # The server defaults the schema declares apply on the same insert.
    status, interval = (
        await db.execute(
            sa.select(Host.status, Host.report_interval_seconds).where(Host.name == "ulid-a")
        )
    ).one()
    assert status == "pending"
    assert interval == 30


async def test_a_service_check_without_an_interval_takes_the_sixty_second_default(
    db: AsyncSession,
) -> None:
    """The server default is the cadence ``ServiceCheckCreate`` creates a check with."""
    host_id = await _host(db, "check-host")
    await _accepted(
        db, sa.insert(ServiceCheck).values(host_id=host_id, kind="tcp", target="127.0.0.1", port=80)
    )

    interval = await db.scalar(
        sa.select(ServiceCheck.interval_seconds).where(ServiceCheck.host_id == host_id)
    )

    # A seed- or worker-inserted row and one created through POST /hosts/{id}/service-checks
    # must probe at the same cadence: the create model defaults interval_seconds to 60.
    assert interval == 60
    assert await _count(db, ServiceCheck, ServiceCheck.host_id == host_id) == 1


async def test_deleting_a_host_cascades_its_child_rows(db: AsyncSession) -> None:
    """Every host-scoped table cascades from ``hosts.id``; configuration and peers survive."""
    host_id = await _host(db, "cascade-host")
    other_host_id = await _host(db, "survivor")
    rule_id = await _rule(db, "cascade-rule")
    target_id = await _deployment_target(db, host_id)
    source_id = await _log_source(db, host_id)
    service_id = (
        await db.execute(
            sa.insert(Service)
            .values(host_id=host_id, signature="nginx", display_name="nginx", unit="nginx.service")
            .returning(Service.id)
        )
    ).scalar_one()
    instance_id = (
        await db.execute(
            sa.insert(AlertInstance)
            .values(host_id=host_id, rule_id=rule_id, state="firing", severity="critical")
            .returning(AlertInstance.id)
        )
    ).scalar_one()

    await _accepted(
        db, sa.insert(HostToken).values(host_id=host_id, token_hash="digest", last_four="9f2c")
    )
    await _accepted(db, sa.insert(HostLabel).values(host_id=host_id, key="env", value="prod"))
    await _accepted(db, sa.insert(HostLabel).values(host_id=other_host_id, key="env", value="dev"))
    await _accepted(
        db, sa.insert(ServiceCheck).values(host_id=host_id, kind="tcp", target="127.0.0.1", port=80)
    )
    await _accepted(db, sa.insert(HostStatusEvent).values(host_id=host_id, status="up"))
    await _accepted(
        db,
        sa.insert(Deployment).values(
            host_id=host_id, target_id=target_id, kind="deploy", status="succeeded"
        ),
    )
    await _accepted(
        db,
        sa.insert(HostAction).values(
            host_id=host_id,
            action="container.restart",
            args_digest="0" * 64,
            args_summary="restart nginx",
            result="ok",
        ),
    )
    await _accepted(
        db, sa.insert(AlertRuleState).values(host_id=host_id, rule_id=rule_id, state="firing")
    )
    await _accepted(
        db, sa.insert(AlertRuleOverride).values(rule_id=rule_id, host_id=host_id, threshold=95.0)
    )
    # Rows one level further down: these cascade through their own parent, not from hosts.
    await _accepted(db, sa.insert(ServiceHealthEvent).values(service_id=service_id, status="ok"))
    await _accepted(db, sa.insert(AlertEvent).values(instance_id=instance_id, event_type="firing"))

    await db.execute(sa.delete(Host).where(Host.id == host_id))

    for model in (
        HostToken,
        LogSource,
        ServiceCheck,
        Service,
        HostStatusEvent,
        Deployment,
        HostAction,
        AlertInstance,
        AlertRuleState,
        AlertRuleOverride,
    ):
        remaining = await _count(db, model)
        assert remaining == 0, (
            f"{model.__tablename__} kept {remaining} row(s) after its host was deleted"
        )

    # Both grandchildren went with their parent rows.
    assert await _count(db, ServiceHealthEvent) == 0
    assert await _count(db, AlertEvent) == 0

    # No label of the deleted host is left; the other host's label is untouched.
    assert await _count(db, HostLabel, HostLabel.host_id == host_id) == 0
    assert await _count(db, HostLabel) == 1

    # The host row itself, the rule (not host-scoped) and the other host's label survive.
    assert await _count(db, Host) == 1
    assert await _count(db, AlertRule) == 1
    assert await _count(db, HostLabel, HostLabel.host_id == other_host_id) == 1
    assert await _count(db, DeploymentTarget) == 0
    assert await _count(db, LogSource, LogSource.host_id == host_id, LogSource.id == source_id) == 0


async def test_deleting_a_deployment_target_with_history_is_refused(db: AsyncSession) -> None:
    """``fk_deployments_target_id_deployment_targets`` RESTRICTs: history outlives its target."""
    host_id = await _host(db, "deploy-host")
    target_id = await _deployment_target(db, host_id)
    await _accepted(
        db,
        sa.insert(Deployment).values(
            host_id=host_id, target_id=target_id, kind="deploy", status="succeeded"
        ),
    )

    # The latest successful deployment per host is the rollback target and is retained
    # regardless of the retention window (plan 0.4.4), so removing the target it ran against
    # may not take that record with it.
    error = await _refused(db, sa.delete(DeploymentTarget).where(DeploymentTarget.id == target_id))
    assert "fk_deployments_target_id_deployment_targets" in str(error)
    assert await _count(db, Deployment) == 1
    assert await _count(db, DeploymentTarget) == 1

    # Deleting the host still removes the target and its deployment history together through
    # the cascade from hosts.id.
    await db.execute(sa.delete(Host).where(Host.id == host_id))
    assert await _count(db, Deployment) == 0
    assert await _count(db, DeploymentTarget) == 0


async def test_dropping_a_log_entries_day_partition_leaves_configuration_intact(
    db: AsyncSession,
) -> None:
    """Retention drops a day partition; with no foreign keys from log_entries nothing else moves."""
    host_id = await _host(db)
    rule_id = await _rule(db)
    source_id = await _log_source(db, host_id)
    target_id = await _deployment_target(db, host_id)
    await _add_day_partition(db)

    await _accepted(
        db,
        sa.insert(LogEntry).values(
            host_id=host_id,
            source_id=source_id,
            level="error",
            message="disk full",
            message_size=len("disk full"),
            ts=datetime(2026, 3, 1, 12, 0, tzinfo=UTC),
        ),
    )
    assert await _count(db, LogEntry) == 1

    await db.execute(sa.text("DROP TABLE log_entries_20260301"))

    # The day's lines are gone and the parent partitioned table remains for the next day.
    assert await _count(db, LogEntry) == 0
    assert (await db.scalar(sa.text("SELECT to_regclass('log_entries') IS NOT NULL"))) is True
    assert (await db.scalar(sa.text("SELECT to_regclass('log_entries_20260301') IS NULL"))) is True

    # Every configuration table keeps its rows: hosts, rules, log sources and deploy targets.
    assert await _count(db, Host) == 1
    assert await _count(db, AlertRule) == 1
    assert await _count(db, LogSource, LogSource.host_id == host_id, LogSource.id == source_id) == 1
    assert await _count(db, DeploymentTarget, DeploymentTarget.id == target_id) == 1
    assert rule_id > 0
    assert (
        await db.scalar(
            sa.text(
                "SELECT count(*) FROM information_schema.tables "
                "WHERE table_schema = current_schema() AND table_name = 'log_sources'"
            )
        )
    ) == 1


async def test_log_entries_level_is_limited_to_the_closed_vocabulary(db: AsyncSession) -> None:
    """``ck_log_entries_level_allowed`` holds the four canonical lowercase log levels."""
    host_id = await _host(db)
    source_id = await _log_source(db, host_id)
    await _add_day_partition(db)

    def line(level: str, hour: int) -> sa.Executable:
        return sa.insert(LogEntry).values(
            host_id=host_id,
            source_id=source_id,
            level=level,
            message="line",
            message_size=len("line"),
            ts=datetime(2026, 3, 1, hour, 0, tzinfo=UTC),
        )

    # The parser normalises the source's spelling to lowercase and the dashboard contract
    # closes the set, so an uppercase or unknown level is refused at the parent table instead
    # of being stored and later failing LogEntry validation on GET /logs.
    for level in ("ERROR", "trace", "warning"):
        error = await _refused(db, line(level, 1))
        assert "ck_log_entries_level_allowed" in str(error)

    # Every canonical level is accepted and lands in the attached day partition.
    assert {member.value for member in LogLevel} == {"debug", "info", "warn", "error"}
    for hour, level in enumerate(("debug", "info", "warn", "error"), start=2):
        await _accepted(db, line(level, hour))
    assert await _count(db, LogEntry) == 4


async def test_log_entries_rejects_an_explicit_id(db: AsyncSession) -> None:
    """``log_entries.id`` is GENERATED ALWAYS: a row cannot choose its own id."""
    host_id = await _host(db)
    source_id = await _log_source(db, host_id)
    await _add_day_partition(db)

    explicit = sa.text(
        "INSERT INTO log_entries (id, ts, host_id, source_id, level, message, message_size) "
        "VALUES (:id, '2026-03-01 12:00:00+00', :host_id, :source_id, 'error', 'disk full', 9)"
    ).bindparams(id=1, host_id=host_id, source_id=source_id)
    error = await _refused(db, explicit, DBAPIError)
    # PostgreSQL words the refusal for an ALWAYS identity column as a non-DEFAULT value.
    assert "non-DEFAULT value" in str(error)
    assert 'column "id"' in str(error)

    # The same insert without an id takes the sequence the identity column owns.
    generated = await db.scalar(
        sa.insert(LogEntry)
        .values(
            host_id=host_id,
            source_id=source_id,
            level="error",
            message="disk full",
            message_size=len("disk full"),
            ts=datetime(2026, 3, 1, 12, 0, tzinfo=UTC),
        )
        .returning(LogEntry.id)
    )
    assert isinstance(generated, int)
