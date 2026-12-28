"""Query-shaped indexes for the uptime, service-health, audit and deployment reads.

Revisions ``0001``-``0003`` build the tables, the log partitions and the three indexes the
alert, liveness and timeline queries need. The four tables below were left with only their
primary keys, their foreign keys and their ``CHECK`` constraints, and PostgreSQL does not
index a foreign key column on its own, so each query that filters on ``host_id``,
``service_id`` or ``target_id`` and orders by a timestamp scanned the whole retained table.
Each index here is the physical shape of one query the product runs continuously:

* ``ix_services_health_events_service_created`` on
  ``services_health_events (service_id, created_at, id)`` — ``read_service_health``
  (``GET /services/{id}/health``) filters by ``service_id`` and a half-open ``created_at``
  window in ``created_at, id`` order, and service discovery reads the newest event per
  service in the reverse order; the table is retained 30 days (plan 0.4.4).
* ``ix_host_status_events_host_started`` on ``host_status_events (host_id, started_at DESC,
  id DESC)`` — every interval transition (``mark_up``, ``mark_down``,
  ``close_open_interval``), ``current_status``, ``intervals()`` and the status lookup of
  ``GET /hosts`` take the newest interval of one host in that order; the table is the
  contractual uptime record and is retained 400 days (plan 0.4.4).
* ``ix_host_status_events_open`` on ``host_status_events (host_id, started_at DESC, id DESC)
  WHERE ended_at IS NULL`` — ``_open_interval_row`` adds ``ended_at IS NULL`` and takes
  ``FOR UPDATE`` on the row it finds, which is the transition lock every accepted report and
  liveness tick serialises on; the partial predicate keeps the closed history out of the
  index so that lookup stays proportional to the open intervals, not to 400 days of them.
* ``ix_host_actions_started`` on ``host_actions (started_at DESC, id DESC)`` —
  ``list_actions`` pages the 180-day audit trail (plan 0.4.4) in that order on the opaque
  ``(started_at, id)`` cursor.
* ``ix_host_actions_host_started`` on ``host_actions (host_id, started_at DESC, id DESC)``
  — the same page with the ``?host_id=`` filter, which is the host-detail audit view.
* ``ix_host_actions_user_started`` on ``host_actions (user_id, started_at DESC, id DESC)``
  — the same page with the ``?user_id=`` filter.
* ``ix_deployments_host_target_started`` on ``deployments (host_id, target_id, started_at
  DESC, id DESC)`` — ``rollback_target`` runs on every deploy and every agent-offline
  attempt and asks for the newest succeeded deployment of one host and target with a
  ``to_sha``; it is also the rollback target the retention rule retains regardless
  (plan 0.4.4).
* ``ix_deployments_started`` on ``deployments (started_at DESC, id DESC)`` —
  ``list_deployments`` pages the 180-day history (plan 0.4.4) in that order, with or
  without a host filter.

The construct and every name are transcribed from ``app.db.models`` — ``ServiceHealthEvent``,
``HostStatusEvent``, ``HostAction`` and ``Deployment`` — which is the metadata
``alembic check`` compares the migrated database against; where the two ever disagree, the
model is the contract and this file is corrected.

The revision is schema-only: it creates no table, adds no column, no ``CHECK`` and no other
index, writes no row and moves no data. Each index is built with a plain ``CREATE INDEX``
rather than a concurrent build: PostgreSQL refuses a concurrent index build inside a
transaction block, and Alembic runs every revision inside one, so the concurrent form would
fail here rather than help. Every statement carries a literal name, a literal table and a
literal predicate — nothing is interpolated in Python (plan 0.4.3's no-interpolated-text
rule, applied to the database).

``downgrade()`` drops exactly these eight indexes in the reverse of the order that creates
them, so ``upgrade head`` → ``downgrade 0003`` → ``upgrade head`` and ``downgrade base`` →
``upgrade head`` are both repeatable.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0004"
down_revision: str | None = "0003"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    """Create the eight query-shaped indexes the four tables declare in ``app.db.models``."""
    # read_service_health (service_id + created_at window, created_at, id order) and discovery's
    # newest-event-per-service read, which walks the same index backwards.
    op.create_index(
        "ix_services_health_events_service_created",
        "services_health_events",
        ["service_id", "created_at", "id"],
    )

    # Every interval transition, current_status and the host status lookup read the newest
    # interval of one host in started_at DESC, id DESC order.
    op.create_index(
        "ix_host_status_events_host_started",
        "host_status_events",
        ["host_id", sa.text("started_at DESC"), sa.text("id DESC")],
    )

    # _open_interval_row's ended_at IS NULL lookup, locked FOR UPDATE on every accepted report.
    # The predicate text is the one HostStatusEvent.__table_args__ declares.
    op.create_index(
        "ix_host_status_events_open",
        "host_status_events",
        ["host_id", sa.text("started_at DESC"), sa.text("id DESC")],
        postgresql_where=sa.text("ended_at IS NULL"),
    )

    # list_actions pages the 180-day audit trail in started_at DESC, id DESC order on the
    # (started_at, id) cursor; this is the unfiltered fleet-wide page.
    op.create_index(
        "ix_host_actions_started",
        "host_actions",
        [sa.text("started_at DESC"), sa.text("id DESC")],
    )

    # The same page with the ?host_id= filter.
    op.create_index(
        "ix_host_actions_host_started",
        "host_actions",
        ["host_id", sa.text("started_at DESC"), sa.text("id DESC")],
    )

    # The same page with the ?user_id= filter.
    op.create_index(
        "ix_host_actions_user_started",
        "host_actions",
        ["user_id", sa.text("started_at DESC"), sa.text("id DESC")],
    )

    # rollback_target: the newest succeeded deployment of one host and target, asked on every
    # deploy and every agent-offline attempt.
    op.create_index(
        "ix_deployments_host_target_started",
        "deployments",
        ["host_id", "target_id", sa.text("started_at DESC"), sa.text("id DESC")],
    )

    # list_deployments pages the 180-day history in started_at DESC, id DESC order.
    op.create_index(
        "ix_deployments_started",
        "deployments",
        [sa.text("started_at DESC"), sa.text("id DESC")],
    )


def downgrade() -> None:
    """Drop the eight indexes in the reverse of the order that creates them."""
    op.drop_index("ix_deployments_started", table_name="deployments")
    op.drop_index("ix_deployments_host_target_started", table_name="deployments")
    op.drop_index("ix_host_actions_user_started", table_name="host_actions")
    op.drop_index("ix_host_actions_host_started", table_name="host_actions")
    op.drop_index("ix_host_actions_started", table_name="host_actions")
    op.drop_index("ix_host_status_events_open", table_name="host_status_events")
    op.drop_index("ix_host_status_events_host_started", table_name="host_status_events")
    op.drop_index("ix_services_health_events_service_created", table_name="services_health_events")
