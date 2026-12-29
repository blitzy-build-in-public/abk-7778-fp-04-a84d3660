"""Widen ``hosts.agent_version`` to 64 characters, the width the report contract publishes.

The published agent report contract admits 64 characters of ``agent_version``:
``app.schemas.agent.AgentReport.agent_version`` declares ``max_length=64`` and docs/api.md
publishes the field as "string, max 64 — stored on the host". The column was
``varchar(32)`` from revision ``0001``, which left the two sides disagreeing: the ingest
service clamped a longer version to its first 32 characters rather than failing the report
insert, so a valid report was accepted and ``GET /api/v1/hosts`` returned a version the
agent never sent. This revision widens the column to ``varchar(64)`` so the column, the
wire schema and the documentation state one width and the version is stored whole.

``0001_initial.py`` is deliberately left as historical DDL: the schema reaches its current
shape by applying every revision in order, so a correction to a column's width belongs in
the revision that changes it, never in the one that first created the table.

The revision is schema-only: it creates no table, adds no column and no index, writes no
row and moves no data. Both statements carry a literal table, column and type — nothing is
interpolated in Python.

``downgrade()`` returns the column to ``varchar(32)``, so ``upgrade head`` →
``downgrade 0006`` → ``upgrade head`` is repeatable. PostgreSQL re-checks every stored
value on the narrowing alter and fails with SQLSTATE 22001 naming the column when a host
already holds a version longer than 32 characters, which is the intended outcome: a
narrowing that would have to drop characters from a recorded value must be an operator's
decision, never an implicit truncation.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0007"
down_revision: str | None = "0006"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    """Widen ``hosts.agent_version`` to the 64 characters the report contract publishes."""
    # Host.agent_version declares sa.String(64) in app.db.models; existing rows are at most
    # 32 characters, so the widening copies no data and rewrites no row.
    op.alter_column(
        "hosts",
        "agent_version",
        existing_type=sa.String(32),
        type_=sa.String(64),
        existing_nullable=True,
    )


def downgrade() -> None:
    """Narrow ``hosts.agent_version`` back to the ``varchar(32)`` of revision ``0001``."""
    # Fails with SQLSTATE 22001 rather than truncating a version already stored at 33-64
    # characters; see the module docstring.
    op.alter_column(
        "hosts",
        "agent_version",
        existing_type=sa.String(64),
        type_=sa.String(32),
        existing_nullable=True,
    )
