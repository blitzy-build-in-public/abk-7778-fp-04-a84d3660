"""Base revision: the 21 non-log tables of the Fleetview control-plane schema.

``app.db.models`` is the authoritative source of this schema (plan 0.7.2) and this revision
transcribes it one-for-one: the same column types, nullability, server defaults, CHECK
vocabularies, foreign-key actions, unique constraints and constraint names, so ``alembic check``
at the head of the history reports no difference. Where the two ever disagree, ``models.py`` is
the contract and the migration is corrected, never the reverse.

The revision is schema-only. It inserts no row and moves no data: the admin account, the three
simulated hosts with their agent tokens, the four default alert rules, the service checks and
the deployment targets are written by ``python -m app.cli seed`` (plan 0.4.4), and the service
signature catalogue is code in ``app.services.discovery``. It installs no extension, creates no
partition and declares no native ``ENUM`` type — an enum-like column is a string carrying a
named ``CHECK``, so a new value is a reviewed migration rather than an ``ALTER TYPE`` and every
revision stays reversible.

Two groups of objects are deliberately left to the revisions that follow:

* ``log_entries`` — revision ``0002`` creates the day-partitioned table, the
  ``ensure_log_partition`` helper, the ``tsvector`` trigger and its GIN and paging indexes.
* ``ix_hosts_last_report_at``, ``ix_alert_events_created_at`` and the partial unique index
  ``uq_alert_instances_open`` — revision ``0003`` creates those three, which is why the three
  tables that own them carry their columns here without those indexes.

``downgrade()`` drops the tables in the exact reverse of the order that creates them, so
``upgrade`` → ``downgrade base`` → ``upgrade`` is repeatable.

Every ``CHECK`` name is passed through :class:`sqlalchemy.sql.elements.conv`. ``ck`` is the one
token of the metadata naming convention that rewrites an explicit name
(``ck_%(table_name)s_%(constraint_name)s``), so without the marker a fully rendered name would
be rendered a second time; with it the name in the DDL is exactly the one written here. Primary
keys, foreign keys, unique constraints and indexes carry their full names directly, because
those convention templates never re-apply to a named constraint.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql
from sqlalchemy.sql.elements import conv

revision = "0001"
down_revision: str | None = None
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    """Create the 21 non-log tables in foreign-key dependency order."""
    op.create_table(
        "users",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("email", sa.String(320), nullable=False),
        sa.Column("password_hash", sa.String(255), nullable=False),
        sa.Column("role", sa.String(16), nullable=False),
        sa.Column("is_active", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("last_login_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("id", name="pk_users"),
        sa.UniqueConstraint("email", name="uq_users_email"),
        sa.CheckConstraint(
            "role IN ('admin', 'operator', 'viewer')", name=conv("ck_users_role_allowed")
        ),
    )

    op.create_table(
        "hosts",
        # A 26-character ULID minted Python-side by app.schemas.common.new_ulid: PostgreSQL has
        # no ULID generator without an extension, and this value is also the InfluxDB tag, so it
        # carries no server default.
        sa.Column("id", sa.String(26), nullable=False),
        sa.Column("name", sa.String(64), nullable=False),
        sa.Column("status", sa.String(16), server_default=sa.text("'pending'"), nullable=False),
        # Backend receipt time of the last accepted report, never the host's own clock.
        sa.Column("last_report_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "report_interval_seconds",
            sa.Integer(),
            server_default=sa.text("30"),
            nullable=False,
        ),
        sa.Column("agent_version", sa.String(32), nullable=True),
        # backend_time - host_time in milliseconds as the agent last reported it; the read path
        # raises the clock-skew warning beyond 60 000, so no second flag column is stored.
        sa.Column("clock_offset_ms", sa.Integer(), nullable=True),
        sa.Column(
            "registered_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name="pk_hosts"),
        sa.UniqueConstraint("name", name="uq_hosts_name"),
        sa.CheckConstraint("name ~ '^[a-z0-9-]{1,64}$'", name=conv("ck_hosts_name_format")),
        sa.CheckConstraint(
            "status IN ('pending', 'up', 'degraded', 'down', 'auth_failed', 'disabled')",
            name=conv("ck_hosts_status_allowed"),
        ),
        sa.CheckConstraint(
            "report_interval_seconds > 0", name=conv("ck_hosts_report_interval_positive")
        ),
    )

    op.create_table(
        "sessions",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("user_id", sa.BigInteger(), nullable=False),
        # Secret-capable: the argon2id digest of the refresh token. The token itself exists only
        # in the HttpOnly cookie.
        sa.Column("refresh_hash", sa.String(255), nullable=False),
        sa.Column(
            "issued_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        # Null while the refresh token is live; a rotation or a logout sets it.
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("user_agent", sa.String(512), nullable=True),
        # 45 characters fits an IPv6 address in its longest text form.
        sa.Column("ip", sa.String(45), nullable=True),
        sa.PrimaryKeyConstraint("id", name="pk_sessions"),
        sa.UniqueConstraint("refresh_hash", name="uq_sessions_refresh_hash"),
        sa.ForeignKeyConstraint(
            ["user_id"], ["users.id"], name="fk_sessions_user_id_users", ondelete="CASCADE"
        ),
    )
    op.create_index("ix_sessions_user_id", "sessions", ["user_id"])

    op.create_table(
        "host_tokens",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("host_id", sa.String(26), nullable=False),
        # Secret-capable: the argon2id digest of the 32-byte agent token, peppered by the
        # backend. The token itself lives only on the host.
        sa.Column("token_hash", sa.String(255), nullable=False),
        sa.Column("last_four", sa.String(4), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("id", name="pk_host_tokens"),
        sa.UniqueConstraint("host_id", name="uq_host_tokens_host_id"),
        sa.ForeignKeyConstraint(
            ["host_id"], ["hosts.id"], name="fk_host_tokens_host_id_hosts", ondelete="CASCADE"
        ),
    )

    op.create_table(
        "host_labels",
        sa.Column("host_id", sa.String(26), nullable=False),
        sa.Column("key", sa.String(64), nullable=False),
        sa.Column("value", sa.String(256), nullable=False),
        sa.PrimaryKeyConstraint("host_id", "key", name="pk_host_labels"),
        sa.ForeignKeyConstraint(
            ["host_id"], ["hosts.id"], name="fk_host_labels_host_id_hosts", ondelete="CASCADE"
        ),
    )
    # The fleet label filter (GET /hosts?label=) and the host scope selector both read this.
    op.create_index("ix_host_labels_key_value", "host_labels", ["key", "value"])

    op.create_table(
        "log_sources",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("host_id", sa.String(26), nullable=False),
        sa.Column("name", sa.String(64), nullable=False),
        sa.Column("path", sa.Text(), nullable=False),
        # The agent re-checks path against this root before opening it, so a control-plane
        # mistake cannot turn the agent into a reader for an arbitrary path.
        sa.Column("allowed_root", sa.Text(), nullable=False),
        sa.Column("enabled", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.PrimaryKeyConstraint("id", name="pk_log_sources"),
        sa.UniqueConstraint("host_id", "name", name="uq_log_sources_host_id_name"),
        sa.ForeignKeyConstraint(
            ["host_id"], ["hosts.id"], name="fk_log_sources_host_id_hosts", ondelete="CASCADE"
        ),
    )

    op.create_table(
        "deployment_targets",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("host_id", sa.String(26), nullable=False),
        sa.Column("repo_path", sa.Text(), nullable=False),
        sa.Column("remote", sa.String(255), nullable=False),
        sa.Column("branch", sa.String(255), nullable=False),
        sa.Column("service_kind", sa.String(16), nullable=False),
        sa.Column("service_name", sa.String(255), nullable=False),
        sa.Column("compose_file", sa.Text(), nullable=True),
        sa.PrimaryKeyConstraint("id", name="pk_deployment_targets"),
        sa.ForeignKeyConstraint(
            ["host_id"],
            ["hosts.id"],
            name="fk_deployment_targets_host_id_hosts",
            ondelete="CASCADE",
        ),
        sa.CheckConstraint(
            "service_kind IN ('systemd', 'compose')",
            name=conv("ck_deployment_targets_service_kind_allowed"),
        ),
    )

    op.create_table(
        "service_checks",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("host_id", sa.String(26), nullable=False),
        sa.Column("kind", sa.String(16), nullable=False),
        sa.Column("target", sa.String(255), nullable=False),
        sa.Column("port", sa.Integer(), nullable=True),
        sa.Column("path", sa.String(2048), nullable=True),
        sa.Column("interval_seconds", sa.Integer(), server_default=sa.text("30"), nullable=False),
        sa.PrimaryKeyConstraint("id", name="pk_service_checks"),
        sa.ForeignKeyConstraint(
            ["host_id"],
            ["hosts.id"],
            name="fk_service_checks_host_id_hosts",
            ondelete="CASCADE",
        ),
        sa.CheckConstraint(
            "kind IN ('tcp', 'http', 'process')", name=conv("ck_service_checks_kind_allowed")
        ),
        sa.CheckConstraint("port BETWEEN 1 AND 65535", name=conv("ck_service_checks_port_range")),
        sa.CheckConstraint(
            "interval_seconds > 0", name=conv("ck_service_checks_interval_seconds_positive")
        ),
    )

    op.create_table(
        "alert_rules",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("name", sa.String(128), nullable=False),
        sa.Column("metric", sa.String(64), nullable=False),
        sa.Column("comparison", sa.String(8), nullable=False),
        # Nullable because an ``absent`` rule compares presence and carries no numeric threshold;
        # ck_alert_rules_threshold_required_unless_absent confines the null to that comparison, so
        # a missing threshold is never coerced to zero.
        sa.Column("threshold", sa.Float(), nullable=True),
        sa.Column("unit", sa.String(16), nullable=False),
        # Rule-level default target: the process name or systemd unit for an ``absent`` rule, the
        # empty string for a metric rule. A per-host override may replace it.
        sa.Column("target", sa.String(255), server_default=sa.text("''"), nullable=False),
        sa.Column(
            "consecutive_breaches", sa.Integer(), server_default=sa.text("2"), nullable=False
        ),
        sa.Column("severity", sa.String(16), nullable=False),
        sa.Column(
            "channels",
            postgresql.ARRAY(sa.Text()),
            server_default=sa.text("'{}'::text[]"),
            nullable=False,
        ),
        # Holds {"recipients": [email, ...]} for the email channel. Recipients only: no SMTP host,
        # credential or webhook URL is ever stored in the database (plan 0.4.7).
        sa.Column("channel_config", postgresql.JSONB(), nullable=True),
        sa.Column(
            "repeat_interval_seconds",
            sa.Integer(),
            server_default=sa.text("3600"),
            nullable=False,
        ),
        sa.Column("enabled", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.PrimaryKeyConstraint("id", name="pk_alert_rules"),
        sa.UniqueConstraint("name", name="uq_alert_rules_name"),
        sa.CheckConstraint(
            "metric IN ('cpu.usage_total', 'mem.used_percent', 'disk.used_percent', "
            "'process.present')",
            name=conv("ck_alert_rules_metric_allowed"),
        ),
        sa.CheckConstraint(
            "comparison IN ('gt', 'lt', 'absent')", name=conv("ck_alert_rules_comparison_allowed")
        ),
        sa.CheckConstraint(
            "comparison = 'absent' OR threshold IS NOT NULL",
            name=conv("ck_alert_rules_threshold_required_unless_absent"),
        ),
        sa.CheckConstraint(
            "consecutive_breaches BETWEEN 1 AND 10",
            name=conv("ck_alert_rules_consecutive_breaches_range"),
        ),
        sa.CheckConstraint(
            "severity IN ('warning', 'critical')", name=conv("ck_alert_rules_severity_allowed")
        ),
        sa.CheckConstraint(
            "channels <@ ARRAY['email','slack']::text[]",
            name=conv("ck_alert_rules_channels_allowed"),
        ),
        sa.CheckConstraint(
            "repeat_interval_seconds BETWEEN 60 AND 86400",
            name=conv("ck_alert_rules_repeat_interval_range"),
        ),
    )

    # A null column in an override means "inherit the rule": only what is set replaces the rule.
    op.create_table(
        "alert_rule_overrides",
        sa.Column("rule_id", sa.BigInteger(), nullable=False),
        sa.Column("host_id", sa.String(26), nullable=False),
        sa.Column("threshold", sa.Float(), nullable=True),
        sa.Column("consecutive_breaches", sa.Integer(), nullable=True),
        sa.Column("target", sa.String(255), nullable=True),
        sa.Column("enabled", sa.Boolean(), nullable=True),
        sa.PrimaryKeyConstraint("rule_id", "host_id", name="pk_alert_rule_overrides"),
        sa.ForeignKeyConstraint(
            ["rule_id"],
            ["alert_rules.id"],
            name="fk_alert_rule_overrides_rule_id_alert_rules",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["host_id"],
            ["hosts.id"],
            name="fk_alert_rule_overrides_host_id_hosts",
            ondelete="CASCADE",
        ),
        sa.CheckConstraint(
            "consecutive_breaches BETWEEN 1 AND 10",
            name=conv("ck_alert_rule_overrides_consecutive_breaches_range"),
        ),
    )

    op.create_table(
        "alert_rule_state",
        sa.Column("host_id", sa.String(26), nullable=False),
        sa.Column("rule_id", sa.BigInteger(), nullable=False),
        # Part of the key, so it carries the empty-string default rather than being nullable.
        sa.Column("target", sa.String(255), server_default=sa.text("''"), nullable=False),
        sa.Column("breach_count", sa.Integer(), server_default=sa.text("0"), nullable=False),
        # No CHECK on state: the plan names the column without fixing its value set, and
        # app.services.alerting is its only writer.
        sa.Column("state", sa.String(24), nullable=False),
        sa.Column("last_value", sa.Float(), nullable=True),
        sa.Column("last_evaluated_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("host_id", "rule_id", "target", name="pk_alert_rule_state"),
        sa.ForeignKeyConstraint(
            ["host_id"],
            ["hosts.id"],
            name="fk_alert_rule_state_host_id_hosts",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["rule_id"],
            ["alert_rules.id"],
            name="fk_alert_rule_state_rule_id_alert_rules",
            ondelete="CASCADE",
        ),
        sa.CheckConstraint(
            "breach_count >= 0", name=conv("ck_alert_rule_state_breach_count_non_negative")
        ),
    )

    # The partial unique index that keeps one open instance per (host, rule, target) is created
    # by revision 0003.
    op.create_table(
        "alert_instances",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("host_id", sa.String(26), nullable=False),
        sa.Column("rule_id", sa.BigInteger(), nullable=False),
        # The mount path for a disk rule, the process name or systemd unit for an ``absent`` rule,
        # the empty string for the host-level CPU and memory rules.
        sa.Column("target", sa.String(255), server_default=sa.text("''"), nullable=False),
        sa.Column("state", sa.String(16), server_default=sa.text("'pending'"), nullable=False),
        sa.Column("severity", sa.String(16), nullable=False),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("acknowledged_at", sa.DateTime(timezone=True), nullable=True),
        # Nullable and SET NULL: the incident record outlives the user who acknowledged it.
        sa.Column("acknowledged_by", sa.BigInteger(), nullable=True),
        sa.Column("resolved_at", sa.DateTime(timezone=True), nullable=True),
        # Orthogonal overlay: a silenced instance stays visible and sends nothing until this time.
        sa.Column("silenced_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column("silence_reason", sa.String(512), nullable=True),
        sa.PrimaryKeyConstraint("id", name="pk_alert_instances"),
        sa.ForeignKeyConstraint(
            ["host_id"],
            ["hosts.id"],
            name="fk_alert_instances_host_id_hosts",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["rule_id"],
            ["alert_rules.id"],
            name="fk_alert_instances_rule_id_alert_rules",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["acknowledged_by"],
            ["users.id"],
            name="fk_alert_instances_acknowledged_by_users",
            ondelete="SET NULL",
        ),
        sa.CheckConstraint(
            "state IN ('pending', 'firing', 'acknowledged', 'resolved')",
            name=conv("ck_alert_instances_state_allowed"),
        ),
        sa.CheckConstraint(
            "severity IN ('warning', 'critical')",
            name=conv("ck_alert_instances_severity_allowed"),
        ),
    )

    # ix_alert_events_created_at, the timeline's ordering index, is created by revision 0003.
    op.create_table(
        "alert_events",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("instance_id", sa.BigInteger(), nullable=False),
        sa.Column("event_type", sa.String(32), nullable=False),
        sa.Column("value", sa.Float(), nullable=True),
        # Nullable and SET NULL: the timeline keeps its events after a user row is removed.
        sa.Column("actor", sa.BigInteger(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name="pk_alert_events"),
        sa.ForeignKeyConstraint(
            ["instance_id"],
            ["alert_instances.id"],
            name="fk_alert_events_instance_id_alert_instances",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["actor"],
            ["users.id"],
            name="fk_alert_events_actor_users",
            ondelete="SET NULL",
        ),
    )

    op.create_table(
        "notification_state",
        sa.Column("instance_id", sa.BigInteger(), nullable=False),
        sa.Column("channel", sa.String(16), nullable=False),
        sa.Column("last_sent_at", sa.DateTime(timezone=True), nullable=True),
        # No CHECK on last_status: the plan names the column without fixing its value set, and
        # the notification dispatcher is its only writer.
        sa.Column("last_status", sa.String(16), nullable=True),
        sa.Column("suppressed_count", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.PrimaryKeyConstraint("instance_id", "channel", name="pk_notification_state"),
        sa.ForeignKeyConstraint(
            ["instance_id"],
            ["alert_instances.id"],
            name="fk_notification_state_instance_id_alert_instances",
            ondelete="CASCADE",
        ),
        sa.CheckConstraint(
            "channel IN ('email', 'slack')", name=conv("ck_notification_state_channel_allowed")
        ),
    )

    # Audit only: the deduplication decision reads notification_state, never this table.
    op.create_table(
        "notification_deliveries",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("instance_id", sa.BigInteger(), nullable=False),
        sa.Column("channel", sa.String(16), nullable=False),
        sa.Column("recipient", sa.String(320), nullable=True),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("attempts", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("sent_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("latency_ms", sa.Integer(), nullable=True),
        sa.PrimaryKeyConstraint("id", name="pk_notification_deliveries"),
        sa.ForeignKeyConstraint(
            ["instance_id"],
            ["alert_instances.id"],
            name="fk_notification_deliveries_instance_id_alert_instances",
            ondelete="CASCADE",
        ),
        sa.CheckConstraint(
            "channel IN ('email', 'slack')",
            name=conv("ck_notification_deliveries_channel_allowed"),
        ),
        sa.CheckConstraint(
            "status IN ('queued', 'sent', 'failed', 'suppressed')",
            name=conv("ck_notification_deliveries_status_allowed"),
        ),
    )

    # UNIQUE NULLS NOT DISTINCT is PostgreSQL 15+ (this stack runs 17.12) and is what keeps one
    # row per service on a host without systemd: a NULL unit means "no unit", so two NULLs collide
    # instead of being treated as distinct and a new row inserted on every report (plan 0.10.1).
    op.create_table(
        "services",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("host_id", sa.String(26), nullable=False),
        sa.Column("signature", sa.String(64), nullable=False),
        sa.Column("display_name", sa.String(128), nullable=False),
        # Null on a host without systemd, and on a signature matched from process or port alone.
        sa.Column("unit", sa.String(255), nullable=True),
        sa.Column(
            "first_seen_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "last_seen_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name="pk_services"),
        sa.UniqueConstraint(
            "host_id",
            "signature",
            "unit",
            name="uq_services_host_signature_unit",
            postgresql_nulls_not_distinct=True,
        ),
        sa.ForeignKeyConstraint(
            ["host_id"], ["hosts.id"], name="fk_services_host_id_hosts", ondelete="CASCADE"
        ),
    )

    op.create_table(
        "services_health_events",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("service_id", sa.BigInteger(), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("latency_ms", sa.Integer(), nullable=True),
        sa.Column("detail", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name="pk_services_health_events"),
        sa.ForeignKeyConstraint(
            ["service_id"],
            ["services.id"],
            name="fk_services_health_events_service_id_services",
            ondelete="CASCADE",
        ),
        sa.CheckConstraint(
            "status IN ('ok', 'degraded', 'down')",
            name=conv("ck_services_health_events_status_allowed"),
        ),
    )

    # An availability interval, and the sole input to contractual uptime: status holds only up or
    # down, so a host that is merely late never opens a downtime interval.
    op.create_table(
        "host_status_events",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("host_id", sa.String(26), nullable=False),
        sa.Column("status", sa.String(8), nullable=False),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        # Null while the interval is still open.
        sa.Column("ended_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("reason", sa.String(255), nullable=True),
        sa.PrimaryKeyConstraint("id", name="pk_host_status_events"),
        sa.ForeignKeyConstraint(
            ["host_id"],
            ["hosts.id"],
            name="fk_host_status_events_host_id_hosts",
            ondelete="CASCADE",
        ),
        sa.CheckConstraint(
            "status IN ('up', 'down')", name=conv("ck_host_status_events_status_allowed")
        ),
    )

    # Append-only: a rollback is a new row with kind='rollback', so no row is ever rewritten and
    # the latest successful deployment per host stays the rollback target (plan 0.4.4).
    op.create_table(
        "deployments",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("host_id", sa.String(26), nullable=False),
        # RESTRICT, not CASCADE: the latest successful deployment per host is the rollback target
        # and is retained regardless of the 180-day window, so deleting a target that a deployment
        # names must fail rather than silently drop that history. Deleting the host still removes
        # both rows, because deployments cascade from hosts.id.
        sa.Column("target_id", sa.BigInteger(), nullable=False),
        # Nullable and SET NULL: a deployment record outlives the user who requested it.
        sa.Column("requested_by", sa.BigInteger(), nullable=True),
        sa.Column("kind", sa.String(16), nullable=False),
        # NULL satisfies the two regex CHECKs below, so a sha not yet resolved passes them.
        sa.Column("from_sha", sa.String(40), nullable=True),
        sa.Column("to_sha", sa.String(40), nullable=True),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("output_excerpt", sa.Text(), nullable=True),
        sa.PrimaryKeyConstraint("id", name="pk_deployments"),
        sa.ForeignKeyConstraint(
            ["host_id"],
            ["hosts.id"],
            name="fk_deployments_host_id_hosts",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["target_id"],
            ["deployment_targets.id"],
            name="fk_deployments_target_id_deployment_targets",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["requested_by"],
            ["users.id"],
            name="fk_deployments_requested_by_users",
            ondelete="SET NULL",
        ),
        sa.CheckConstraint(
            "kind IN ('deploy', 'rollback')", name=conv("ck_deployments_kind_allowed")
        ),
        sa.CheckConstraint("from_sha ~ '^[0-9a-f]{40}$'", name=conv("ck_deployments_from_sha_hex")),
        sa.CheckConstraint("to_sha ~ '^[0-9a-f]{40}$'", name=conv("ck_deployments_to_sha_hex")),
        sa.CheckConstraint(
            "status IN ('running', 'succeeded', 'failed')",
            name=conv("ck_deployments_status_allowed"),
        ),
    )

    op.create_table(
        "host_actions",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("host_id", sa.String(26), nullable=False),
        # Nullable and SET NULL: the audit trail outlives the user account it names.
        sa.Column("user_id", sa.BigInteger(), nullable=True),
        sa.Column("action", sa.String(64), nullable=False),
        sa.Column("args_digest", sa.String(64), nullable=False),
        # Bounded and human-readable: never the raw request payload.
        sa.Column("args_summary", sa.Text(), nullable=False),
        sa.Column("result", sa.String(16), nullable=False),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        # Null while the action runs; a terminal session row is opened before it ends and closed
        # with its duration.
        sa.Column("duration_ms", sa.Integer(), nullable=True),
        sa.PrimaryKeyConstraint("id", name="pk_host_actions"),
        sa.ForeignKeyConstraint(
            ["host_id"],
            ["hosts.id"],
            name="fk_host_actions_host_id_hosts",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["user_id"],
            ["users.id"],
            name="fk_host_actions_user_id_users",
            ondelete="SET NULL",
        ),
        sa.CheckConstraint(
            "result IN ('ok', 'error', 'denied')", name=conv("ck_host_actions_result_allowed")
        ),
        sa.CheckConstraint(
            "char_length(args_summary) <= 500", name=conv("ck_host_actions_args_summary_length")
        ),
    )

    # (job, run_key) is the idempotency key of a periodic job; the surrogate id exists because the
    # retention worker deletes in bounded id batches.
    op.create_table(
        "job_runs",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("job", sa.String(64), nullable=False),
        sa.Column("run_key", sa.String(128), nullable=False),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("result", sa.Text(), nullable=True),
        sa.PrimaryKeyConstraint("id", name="pk_job_runs"),
        sa.UniqueConstraint("job", "run_key", name="uq_job_runs_job_run_key"),
    )


def downgrade() -> None:
    """Drop the tables of this revision, last-created first so no foreign key blocks a drop."""
    op.drop_table("job_runs")
    op.drop_table("host_actions")
    op.drop_table("deployments")
    op.drop_table("host_status_events")
    op.drop_table("services_health_events")
    op.drop_table("services")
    op.drop_table("notification_deliveries")
    op.drop_table("notification_state")
    op.drop_table("alert_events")
    op.drop_table("alert_instances")
    op.drop_table("alert_rule_state")
    op.drop_table("alert_rule_overrides")
    op.drop_table("alert_rules")
    op.drop_table("service_checks")
    op.drop_table("deployment_targets")
    op.drop_table("log_sources")
    op.drop_table("host_labels")
    op.drop_table("host_tokens")
    op.drop_table("sessions")
    op.drop_table("hosts")
    op.drop_table("users")
