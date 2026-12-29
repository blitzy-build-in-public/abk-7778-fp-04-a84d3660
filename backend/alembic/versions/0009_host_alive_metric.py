"""Admit the system-owned ``host.alive`` liveness metric in ``alert_rules.metric``.

Plan 0.4.6 requires a host whose last report is older than three intervals to get a
synthetic ``host_down`` alert. That alert needs a stored ``alert_rules`` row to open its
instances under, and the metric it names is one no agent report can observe: a silent
host, by definition, reports nothing. ``ck_alert_rules_metric_allowed`` from revision
``0001`` admitted only the four rule metrics a report is evaluated against
(``cpu.usage_total``, ``mem.used_percent``, ``disk.used_percent``, ``process.present``),
so the rule the liveness worker owns could not be stored at all.

This revision widens the check to those four plus ``host.alive`` — the spelling
``Metric.host_alive`` in ``app.db.models`` declares. The constraint is dropped and
re-created under the same name rather than altered in place: PostgreSQL has no ``ALTER
CONSTRAINT`` for a check expression, and the name is what ``alembic check`` and
``AlertRule.__table_args__`` compare. The four operator rule metrics remain the whole
vocabulary a request body may name (``AlertMetric`` in ``app.schemas.alerts``);
``host.alive`` is read-only vocabulary the liveness worker alone writes, and
``AlertRuleRead`` reads it back through ``AlertRuleMetric``.

The revision is schema-only: it creates no table, adds no column and no index, writes no
row and moves no data. Every statement carries a literal table, a literal constraint name
and a literal expression — nothing is interpolated in Python (plan 0.4.3's
no-interpolated-text rule, applied to the database). Adding the widened constraint
validates every existing row, which a row stored under the narrower vocabulary already
satisfies.

``downgrade()`` restores the four-value list of revision ``0001`` and **fails** with
SQLSTATE 23514 once any row with ``metric = 'host.alive'`` is stored. That is the intended
outcome: narrowing the vocabulary would have to rewrite or delete the system-owned
host_down rule, and that must be an operator's decision, never an implicit one — the same
rule ``0007_agent_version_width.py`` follows when it narrows a column.
"""

from __future__ import annotations

from alembic import op

revision = "0009"
down_revision: str | None = "0008"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    """Widen ``ck_alert_rules_metric_allowed`` to admit the ``host.alive`` liveness metric."""
    # AlertRule.__table_args__ declares the check as name="metric_allowed", which the
    # metadata naming convention renders as ck_alert_rules_metric_allowed; op.f marks the
    # rendered name as final so the ck_ naming template does not re-apply to it
    # (0001_initial.py's docstring explains the same requirement for conv). The expression
    # text is the one AlertRule.__table_args__ declares.
    op.drop_constraint(op.f("ck_alert_rules_metric_allowed"), "alert_rules", type_="check")
    op.create_check_constraint(
        op.f("ck_alert_rules_metric_allowed"),
        "alert_rules",
        "metric IN ('cpu.usage_total', 'mem.used_percent', 'disk.used_percent', "
        "'process.present', 'host.alive')",
    )


def downgrade() -> None:
    """Restore the four-value check of revision ``0001``; fails once a host.alive row exists."""
    # A stored metric = 'host.alive' row makes the narrowed constraint's validation fail with
    # SQLSTATE 23514 rather than silently rewriting the rule; see the module docstring.
    op.drop_constraint(op.f("ck_alert_rules_metric_allowed"), "alert_rules", type_="check")
    op.create_check_constraint(
        op.f("ck_alert_rules_metric_allowed"),
        "alert_rules",
        "metric IN ('cpu.usage_total', 'mem.used_percent', 'disk.used_percent', 'process.present')",
    )
