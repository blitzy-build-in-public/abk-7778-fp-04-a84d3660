"""The seven indexes the retention deletes and the alert list read need.

Revisions ``0001``-``0007`` build every table and the indexes that serve a host-scoped
read. Two hot statements still had no index to read by, so each scanned and sorted the
whole retained table:

* The hourly retention worker (``app/workers/retention.py``, plan 0.4.4) deletes the rows
  past each window in bounded batches of 10,000, as
  ``DELETE ... WHERE id IN (SELECT id ... WHERE <column> < cutoff [...] LIMIT 10000)``.
  Five of those predicates filter a column no index leads with, so every batch — and every
  further batch of the same run — sequential-scans the table: ``alert_instances``
  (``resolved_at < cutoff AND state = 'resolved'``, a 400-day table),
  ``notification_deliveries`` (``sent_at < cutoff``), ``notification_state``
  (``last_sent_at < cutoff``), ``services_health_events`` (``created_at < cutoff``; the
  existing ``ix_services_health_events_service_created`` leads with ``service_id`` and
  cannot serve it) and ``job_runs`` (``started_at < cutoff``). The predicates stay as
  written; the index is the fix.
* ``list_alerts`` (``GET /api/v1/alerts``, polled every 30 s) orders ``alert_instances`` by
  ``started_at DESC, id DESC`` before ``LIMIT 2000``, with or without a ``host_id`` filter.
  The table carried only its primary key and the partial unique ``uq_alert_instances_open``,
  neither of which serves that order over the 400-day history.

The seven indexes are:

* ``ix_alert_instances_started`` on ``alert_instances (started_at DESC, id DESC)`` —
  the unfiltered page of ``list_alerts``.
* ``ix_alert_instances_host_started`` on ``alert_instances (host_id, started_at DESC, id
  DESC)`` — the host-filtered form of the same page.
* ``ix_alert_instances_resolved_at`` on ``alert_instances (resolved_at) WHERE state =
  'resolved'`` — the retention delete's predicate; the partial clause keeps the open
  instances, which the delete never touches, out of the index.
* ``ix_notification_deliveries_sent_at`` on ``notification_deliveries (sent_at)`` — the
  30-day retention delete. A NULL ``sent_at`` is never deleted by the window and is simply
  absent from the index.
* ``ix_notification_state_last_sent_at`` on ``notification_state (last_sent_at)`` — the
  30-day retention delete, which the composite primary key cannot serve.
* ``ix_services_health_events_created_at`` on ``services_health_events (created_at)`` — the
  30-day retention delete. That delete excludes each service's newest event through a
  ``NOT IN`` subquery over a whole-table ``DISTINCT ON (service_id)`` select of ids, so its
  only ``service_id`` reference is that anti-join and nothing bounds the range scan by
  ``service_id``; the existing ``ix_services_health_events_service_created`` leads with
  ``service_id`` and cannot serve it.
* ``ix_job_runs_started_at`` on ``job_runs (started_at)`` — the 30-day retention delete,
  which the unique key on ``(job, run_key)`` cannot serve.

The construct and every name are transcribed from ``app.db.models`` — ``AlertInstance``,
``NotificationDelivery``, ``NotificationState``, ``ServiceHealthEvent`` and ``JobRun`` —
which is the metadata ``alembic check`` compares the migrated database against; where the
two ever disagree, the model is the contract and this file is corrected.

The revision is schema-only: it creates no table, adds no column and no ``CHECK``, writes
no row and moves no data. Each index is built with a plain ``CREATE INDEX`` rather than a
concurrent build: PostgreSQL refuses a concurrent index build inside a transaction block,
and Alembic runs every revision inside one, so the concurrent form would fail here rather
than help. Every statement carries a literal name, a literal table, a literal column list
and a literal predicate — nothing is interpolated in Python (plan 0.4.3's
no-interpolated-text rule, applied to the database).

``downgrade()`` drops exactly these seven indexes in the reverse of the order that creates
them, so ``upgrade head`` → ``downgrade 0007`` → ``upgrade head`` is repeatable.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0008"
down_revision: str | None = "0007"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    """Create the five retention and two alert-list indexes ``app.db.models`` declares."""
    # list_alerts pages the 400-day incident record in started_at DESC, id DESC order.
    op.create_index(
        "ix_alert_instances_started",
        "alert_instances",
        [sa.text("started_at DESC"), sa.text("id DESC")],
    )

    # The same page with the ?host_id= filter.
    op.create_index(
        "ix_alert_instances_host_started",
        "alert_instances",
        ["host_id", sa.text("started_at DESC"), sa.text("id DESC")],
    )

    # The retention delete of alert_instances: resolved_at < cutoff AND state = 'resolved'.
    # The predicate text is the one AlertInstance.__table_args__ declares.
    op.create_index(
        "ix_alert_instances_resolved_at",
        "alert_instances",
        ["resolved_at"],
        postgresql_where=sa.text("state = 'resolved'"),
    )

    # The 30-day retention delete of notification_deliveries: sent_at < cutoff.
    op.create_index(
        "ix_notification_deliveries_sent_at",
        "notification_deliveries",
        ["sent_at"],
    )

    # The 30-day retention delete of notification_state: last_sent_at < cutoff.
    op.create_index(
        "ix_notification_state_last_sent_at",
        "notification_state",
        ["last_sent_at"],
    )

    # The 30-day retention delete of services_health_events: created_at < cutoff.
    op.create_index(
        "ix_services_health_events_created_at",
        "services_health_events",
        ["created_at"],
    )

    # The 30-day retention delete of job_runs: started_at < cutoff.
    op.create_index("ix_job_runs_started_at", "job_runs", ["started_at"])


def downgrade() -> None:
    """Drop the seven indexes in the reverse of the order that creates them."""
    op.drop_index("ix_job_runs_started_at", table_name="job_runs")
    op.drop_index("ix_services_health_events_created_at", table_name="services_health_events")
    op.drop_index("ix_notification_state_last_sent_at", table_name="notification_state")
    op.drop_index("ix_notification_deliveries_sent_at", table_name="notification_deliveries")
    op.drop_index("ix_alert_instances_resolved_at", table_name="alert_instances")
    op.drop_index("ix_alert_instances_host_started", table_name="alert_instances")
    op.drop_index("ix_alert_instances_started", table_name="alert_instances")
