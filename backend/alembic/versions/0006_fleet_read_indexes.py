"""The two indexes the fleet-wide reads of logs and availability need.

Revisions ``0001``-``0005`` build every table and the indexes that serve a host-scoped
read. Two fleet-wide reads have no ``host_id`` predicate to lead with, so every index on
the table they scan was unusable for them and each answered with a sequential scan of the
whole retained table plus a sort:

* ``ix_log_entries_ts_id`` on ``log_entries (ts DESC, id DESC)`` — ``GET /api/v1/logs``
  with no ``host_id`` filter, the fleet-wide Logs screen, pages the day-partitioned store
  with ``ORDER BY ts DESC, id DESC`` over the opaque ``(ts, id)`` cursor. The table carried
  only the primary key ``(id, ts)``, the GIN ``ix_log_entries_ts_search`` and
  ``ix_log_entries_host_ts_id (host_id, ts DESC, id DESC)``, so each page scanned every
  retained partition. ``log_entries`` is the RANGE-partitioned parent: an index created on
  it propagates to every existing day partition and to every partition a later
  ``ensure_log_partition`` call attaches, so this statement is the whole change and no
  partition is named here.
* ``ix_host_status_events_started`` on ``host_status_events (started_at, id)`` — the
  fleet-wide availability reads filter ``started_at`` with no ``host_id`` predicate:
  ``intervals()`` behind ``GET /api/v1/uptime`` and the window subquery of
  ``status_transitions()`` behind the fleet incident timeline. Both existing indexes over
  this table lead with ``host_id``, so the 400-day availability record was sequential-scanned
  for every fleet-wide window. The ascending order is the one those reads use — the window
  bound is ``started_at < end`` and the orders are ``started_at ASC, id ASC``.

The construct and every name are transcribed from ``app.db.models`` — ``LogEntry`` and
``HostStatusEvent`` — which is the metadata ``alembic check`` compares the migrated
database against; where the two ever disagree, the model is the contract and this file is
corrected.

The revision is schema-only: it creates no table, adds no column and no ``CHECK``, writes
no row and moves no data. Each index is built with a plain ``CREATE INDEX`` rather than a
concurrent build: PostgreSQL refuses a concurrent index build inside a transaction block,
and Alembic runs every revision inside one, so the concurrent form would fail here rather
than help. Every statement carries a literal name, a literal table and a literal column
list — nothing is interpolated in Python.

``downgrade()`` drops exactly these two indexes in the reverse of the order that creates
them, so ``upgrade head`` → ``downgrade 0005`` → ``upgrade head`` is repeatable.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0006"
down_revision: str | None = "0005"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    """Create the fleet-wide log page and availability indexes ``app.db.models`` declares."""
    # The fleet-wide page of GET /logs: every retained day partition in ts DESC, id DESC
    # order, with no host_id to lead with. On the partitioned parent, so every existing and
    # future day partition carries it.
    op.create_index(
        "ix_log_entries_ts_id",
        "log_entries",
        [sa.text("ts DESC"), sa.text("id DESC")],
    )

    # intervals() and status_transitions() read host_status_events by started_at with no
    # host_id predicate, filtered by started_at < end and ordered started_at, id.
    op.create_index(
        "ix_host_status_events_started",
        "host_status_events",
        ["started_at", "id"],
    )


def downgrade() -> None:
    """Drop the two indexes in the reverse of the order that creates them."""
    op.drop_index("ix_host_status_events_started", table_name="host_status_events")
    op.drop_index("ix_log_entries_ts_id", table_name="log_entries")
