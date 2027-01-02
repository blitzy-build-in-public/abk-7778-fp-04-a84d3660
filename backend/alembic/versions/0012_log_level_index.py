"""The index a ``level=``-filtered log search needed to stop scanning the day partition.

Revisions ``0002``-``0006`` gave ``log_entries`` the GIN ``ix_log_entries_ts_search`` for
full-text terms, ``ix_log_entries_host_ts_id (host_id, ts DESC, id DESC)`` for the
host-scoped search and page, and ``ix_log_entries_ts_id (ts DESC, id DESC)`` for the
fleet-wide page. None of them, on the partitioned parent or on any day partition, included
the ``level`` column. A search carrying ``level=`` therefore had no index that could answer
the filter: the planner walked the whole partition in ``ts DESC, id DESC`` order on
``ix_log_entries_ts_id`` and discarded every non-matching row (50,936 rows removed at 50.9k
rows, 19.9 ms against 0.53 ms for the same search unfiltered), and the cost grew with the
partition.

``ix_log_entries_level_ts_id`` on ``log_entries (level, ts DESC, id DESC)`` leads with the
equality predicate ``level = :level`` that ``GET /api/v1/logs`` applies and continues in
the statement's own ``ORDER BY ts DESC, id DESC``, so a level-filtered page reads only
matching rows in the order it returns them; a ``level=`` search that also carries a term
combines this index with the GIN index through a bitmap AND and a small sort.
``log_entries`` is the RANGE-partitioned parent: an index created on it propagates to every
existing day partition and to every partition a later ``ensure_log_partition`` call
attaches, so this statement is the whole change and no partition is named here.

The construct and the name are transcribed from ``app.db.models`` — ``LogEntry`` — which is
the metadata ``alembic check`` compares the migrated database against; where the two ever
disagree, the model is the contract and this file is corrected.

The revision is schema-only: it creates no table, adds no column and no ``CHECK``, writes
no row and moves no data. The index is built with a plain ``CREATE INDEX`` rather than a
concurrent build: PostgreSQL refuses a concurrent index build inside a transaction block,
and Alembic runs every revision inside one, so the concurrent form would fail here rather
than help. The statement carries a literal name, a literal table and a literal column list
— nothing is interpolated in Python.

``downgrade()`` drops exactly this index, so ``upgrade head`` → ``downgrade 0011`` →
``upgrade head`` is repeatable.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0012"
down_revision: str | None = "0011"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    """Create the level-filtered log search index ``app.db.models`` declares."""
    # The level-filtered page of GET /logs: matching rows only, in the statement's own
    # ts DESC, id DESC order. On the partitioned parent, so every existing and future day
    # partition carries it.
    op.create_index(
        "ix_log_entries_level_ts_id",
        "log_entries",
        ["level", sa.text("ts DESC"), sa.text("id DESC")],
    )


def downgrade() -> None:
    """Drop the level-filtered log search index."""
    op.drop_index("ix_log_entries_level_ts_id", table_name="log_entries")
