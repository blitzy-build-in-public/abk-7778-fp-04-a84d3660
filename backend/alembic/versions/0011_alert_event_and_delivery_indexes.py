"""The indexes the alert retention cascade and the SLA firing check read by.

Revision ``0003_indexes.py`` gave ``alert_events`` the ``created_at`` index the incident
timeline orders by and revision ``0008_retention_and_alert_indexes.py`` gave
``notification_deliveries`` the ``sent_at`` index its 30-day delete reads by. Neither table
had an index on its ``instance_id`` foreign key, though both are ``ON DELETE CASCADE``
children of ``alert_instances``, and ``alert_events`` had none on ``event_type`` either.
Two paths paid for it on tables retained 400 days (plan 0.4.4):

* **The retention cascade.** The hourly retention worker (``app/workers/retention.py``,
  plan 0.7.4) deletes expired ``alert_instances`` rows in bounded batches of 10,000.
  PostgreSQL's referential trigger for ``ON DELETE CASCADE`` runs one
  ``DELETE FROM alert_events WHERE instance_id = $1`` — and one against
  ``notification_deliveries`` — per deleted parent row, so a single batch was up to
  10,000 sequential scans of each child table.
* **The SLA report's firing check.** ``app.services.sla`` counts an incident only for an
  ``alert_instances`` row that has a firing ``alert_events`` row (``firing``, or the bare
  ``alert_firing`` spelling earlier rows carry). The statement joins a lateral
  ``SELECT 1 FROM alert_events WHERE instance_id = alert_instances.id AND event_type IN
  (...) LIMIT 1`` per candidate instance, which is answered by the ``instance_id`` index
  rather than by scanning the whole retained event history on every
  ``GET /api/v1/reports/sla`` and ``GET /api/v1/incidents``.

The three indexes are:

* ``ix_alert_events_instance_id`` on ``alert_events (instance_id)`` — the cascade delete
  and the per-instance firing probe.
* ``ix_alert_events_event_type`` on ``alert_events (event_type)`` — the transition
  vocabulary the firing probe and any event-type reader filters on.
* ``ix_notification_deliveries_instance_id`` on ``notification_deliveries (instance_id)`` —
  the cascade delete of the delivery audit log.

The construct and every name are transcribed from ``app.db.models`` — ``AlertEvent`` and
``NotificationDelivery`` — which is the metadata ``alembic check`` compares the migrated
database against; where the two ever disagree, the model is the contract and this file is
corrected.

The revision is schema-only: it creates no table, adds no column and no ``CHECK``, writes
no row and moves no data. Each index is built with a plain ``CREATE INDEX`` rather than a
concurrent build: PostgreSQL refuses a concurrent index build inside a transaction block,
and Alembic runs every revision inside one, so the concurrent form would fail here rather
than help. Every statement carries a literal name, a literal table and a literal column
list — nothing is interpolated in Python (plan 0.4.3's no-interpolated-text rule, applied
to the database).

``downgrade()`` drops exactly these three indexes in the reverse of the order that creates
them, so ``upgrade head`` → ``downgrade 0010`` → ``upgrade head`` is repeatable.
"""

from __future__ import annotations

from alembic import op

revision = "0011"
down_revision: str | None = "0010"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    """Create the alert-event and notification-delivery instance indexes."""
    # The firing probe of the SLA report and the ON DELETE CASCADE delete of alert_events.
    op.create_index("ix_alert_events_instance_id", "alert_events", ["instance_id"])

    # The transition type the firing probe filters on.
    op.create_index("ix_alert_events_event_type", "alert_events", ["event_type"])

    # The ON DELETE CASCADE delete of notification_deliveries.
    op.create_index(
        "ix_notification_deliveries_instance_id", "notification_deliveries", ["instance_id"]
    )


def downgrade() -> None:
    """Drop the three indexes in the reverse of the order that creates them."""
    op.drop_index("ix_notification_deliveries_instance_id", table_name="notification_deliveries")
    op.drop_index("ix_alert_events_event_type", table_name="alert_events")
    op.drop_index("ix_alert_events_instance_id", table_name="alert_events")
