"""Head revision: the three query-shaping indexes of the Fleetview schema.

Revisions ``0001`` and ``0002`` build the tables and deliberately leave the three indexes
this revision adds to their owning columns, because each answers a question a running worker
or report asks continuously rather than one a table needs to exist (plan 0.4.4, "Migrations"):

* ``uq_alert_instances_open`` — a **partial unique** index on
  ``alert_instances (host_id, rule_id, target)`` under the predicate ``state <> 'resolved'``.
  It is what makes a repeat breach update the one open instance instead of opening a second
  (plan 0.4.6): PostgreSQL allows at most one row per ``(host, rule, target)`` in any state
  other than ``resolved``, while a resolved row falls outside the predicate and frees the key,
  so the next breach of the same rule opens a fresh instance. The unique violation it raises
  is what ``app/services/alerting.py`` converges on.
* ``ix_hosts_last_report_at`` — the liveness sweep of ``app/workers/liveness.py`` runs every
  15 seconds and compares each host's ``last_report_at`` against that host's own report
  interval (plan 0.7.4). Without this index that is a sequential scan of ``hosts`` four times
  a minute for the life of the process.
* ``ix_alert_events_created_at`` — ``GET /incidents`` with ``?from=&to=`` and the incident
  count of the SLA report in ``app/services/sla.py`` merge and order ``alert_events`` by
  ``created_at`` (plan 0.4.6, 0.7.3).

The construct and every name are transcribed from ``app.db.models`` — ``Host``,
``AlertInstance`` and ``AlertEvent`` — which is the metadata ``alembic check`` compares the
migrated database against; where the two ever disagree, the model is the contract and this
file is corrected.

The revision is schema-only: it creates no table, adds no column, no ``CHECK`` and no other
index, writes no row and moves no data. Each index is built with a plain ``CREATE INDEX``
rather than a concurrent build: PostgreSQL refuses a concurrent index build inside a
transaction block, and Alembic runs every revision inside one, so the concurrent form would
fail here rather than help. Every statement carries a literal name, a literal table and a
literal predicate — nothing is interpolated in Python (plan 0.4.3's no-interpolated-text
rule, applied to the database).

``downgrade()`` drops exactly these three indexes in the reverse of the order that creates
them, so ``upgrade head`` → ``downgrade 0002`` → ``upgrade head`` and ``downgrade base`` →
``upgrade head`` are both repeatable.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0003"
down_revision: str | None = "0002"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    """Create the three indexes the schema declares beyond revisions 0001 and 0002."""
    # Unique *and* partial on purpose: at most one row per (host, rule, target) may be in a
    # state other than resolved, so a repeated breach updates that one row instead of opening
    # a second instance, while a resolved row leaves the predicate and frees the key for the
    # next breach (plan 0.4.6). The predicate text is the one AlertInstance.__table_args__
    # declares. No concurrent build is attempted here: see the module docstring.
    op.create_index(
        "uq_alert_instances_open",
        "alert_instances",
        ["host_id", "rule_id", "target"],
        unique=True,
        postgresql_where=sa.text("state <> 'resolved'"),
    )

    # The liveness sweep compares every host's last_report_at against its own report interval
    # every 15 seconds (plan 0.7.4); without this index that is a sequential scan of hosts
    # four times a minute, forever.
    op.create_index("ix_hosts_last_report_at", "hosts", ["last_report_at"])

    # GET /incidents (?from=&to=) and the SLA report's incident count read alert_events in
    # created_at order (plan 0.4.6, 0.7.3).
    op.create_index("ix_alert_events_created_at", "alert_events", ["created_at"])


def downgrade() -> None:
    """Drop the three indexes in the reverse of the order that creates them."""
    op.drop_index("ix_alert_events_created_at", table_name="alert_events")
    op.drop_index("ix_hosts_last_report_at", table_name="hosts")
    op.drop_index("uq_alert_instances_open", table_name="alert_instances")
