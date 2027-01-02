"""The index the 400-day ``host_status_events`` retention delete reads by.

Revision ``0008_retention_and_alert_indexes.py`` gave the retention deletes of five tables
an index to read by, but the ``host_status_events`` window of plan 0.4.4 was keyed on
``started_at`` and its ``ix_host_status_events_started`` index served it. The window keys
on the interval's end instead: the SLA report (plan 0.4.6) derives available time from
the intervals overlapping its window, so a long-lived interval that closed inside the
window must survive even when it started more than 400 days ago. The hourly retention
worker (``app/workers/retention.py``) now deletes
``WHERE ended_at < cutoff AND ended_at IS NOT NULL``, a predicate none of
``ix_host_status_events_host_started``, ``ix_host_status_events_open`` or
``ix_host_status_events_started`` leads with, so every batch would sequential-scan the
400-day table.

This revision adds ``ix_host_status_events_ended_at`` on
``host_status_events (ended_at) WHERE ended_at IS NOT NULL`` — the shape of
``ix_alert_instances_resolved_at`` from revision ``0008``. The partial clause keeps the
open intervals (``ended_at IS NULL``), which the delete never touches, out of the index.

The construct and the name are transcribed from ``app.db.models`` —
``HostStatusEvent.__table_args__`` — which is the metadata ``alembic check`` compares the
migrated database against; where the two ever disagree, the model is the contract and this
file is corrected.

The revision is schema-only: it creates no table, adds no column and no ``CHECK``, writes
no row and moves no data. The index is built with a plain ``CREATE INDEX`` rather than a
concurrent build: PostgreSQL refuses a concurrent index build inside a transaction block,
and Alembic runs every revision inside one, so the concurrent form would fail here rather
than help. Every statement carries a literal name, a literal table, a literal column and a
literal predicate — nothing is interpolated in Python (plan 0.4.3's no-interpolated-text
rule, applied to the database).

``downgrade()`` drops exactly this index, so ``upgrade head`` → ``downgrade 0009`` →
``upgrade head`` is repeatable.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0010"
down_revision: str | None = "0009"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    """Create the partial ``ix_host_status_events_ended_at`` index the retention delete reads."""
    # The retention delete of host_status_events: ended_at < cutoff AND ended_at IS NOT NULL.
    # The predicate text is the one HostStatusEvent.__table_args__ declares.
    op.create_index(
        "ix_host_status_events_ended_at",
        "host_status_events",
        ["ended_at"],
        postgresql_where=sa.text("ended_at IS NOT NULL"),
    )


def downgrade() -> None:
    """Drop the ``ix_host_status_events_ended_at`` index."""
    op.drop_index("ix_host_status_events_ended_at", table_name="host_status_events")
