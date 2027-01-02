"""Revision 0002: the day-partitioned ``log_entries`` store, its helpers and its search index.

Revision ``0001`` deliberately omits the log store: ``log_entries`` is the one table whose growth
is managed by dropping whole day partitions instead of deleting rows, so it arrives here in its
final shape. This revision creates, in order:

* the partitioned parent ``log_entries`` with ``PARTITION BY RANGE (ts)``, the composite primary
  key ``pk_log_entries (id, ts)`` and the level vocabulary ``ck_log_entries_level_allowed``;
* its two indexes, created on the parent because PostgreSQL propagates an index created on a
  partitioned table to every partition that exists then or is attached later:
  ``ix_log_entries_ts_search`` (GIN on ``ts_search``, the index the full-text search of
  ``GET /logs`` reads through) and ``ix_log_entries_host_ts_id`` (``host_id``, ``ts DESC``,
  ``id DESC``, the order and the opaque ``(ts, id)`` cursor page that plan 0.7.3 specifies);
* the partition helpers ``log_partition_name(target_date date)`` and
  ``ensure_log_partition(target_date date)`` — the only code anywhere that turns a date into
  partition DDL. ``ensure_log_partition`` resolves the ``log_entries`` parent by name through the
  session ``search_path`` and creates the day partition in that parent's own schema, never in
  whichever schema happens to lead the path;
* the trigger function ``log_entries_ts_search_vector()`` and the trigger
  ``trg_log_entries_ts_search``, which derive ``ts_search`` from ``message``;
* today's partition, in UTC, created by calling ``ensure_log_partition`` rather than by
  repeating its DDL.

The revision is schema-only: it inserts no row, moves no data and drops nothing. The log corpus
in ``fixtures/log-corpus.ndjson`` enters through the running product, and retention belongs to
``app/services/logs.py`` and ``app/workers/log_partitions.py`` — this revision schedules no job,
creates no partition beyond today's and never drops a partition.

Column types, nullability and the constraint and index names are transcribed from
``app.db.models.LogEntry``, which is the authority for this schema because it is the metadata
``alembic check`` compares the migrated database against: ``source_id`` is ``BIGINT``, ``level``
is ``VARCHAR(8)`` under ``ck_log_entries_level_allowed``, and neither column carries a server
default — the level vocabulary the parser writes is always supplied by the writer.

``log_entries`` carries **no foreign keys on purpose** (plan 0.7.2): ``host_id`` and
``source_id`` are plain reference values. Expiring a day is ``DROP TABLE``; a foreign key would
turn that statement into a cascade and a lock against the configuration tables it sits beside,
so the constraint is left out and retention stays a storage decision.

Day partitions are named ``log_entries_YYYYMMDD`` — ``log_entries_`` followed by the eight-digit
UTC day, as in ``log_entries_20260504`` — and that spelling is produced by the SQL function
``log_partition_name(date)`` alone. ``app/services/logs.py::drop_expired`` and
``app/workers/log_partitions.py`` validate and drop partitions by that name; deriving it a second
time in Python would be a second place for the convention to drift.

Every statement this revision runs is a static literal held in the module constants below: no
value is interpolated in Python, and the one dynamic statement inside ``ensure_log_partition`` is
quoted by the database itself with ``quote_ident`` and ``quote_literal`` — the database
counterpart of the plan's no-shell-text rule (0.4.3). ``downgrade()`` reverses the revision in
dependency order (trigger, trigger function, table, helpers), so ``upgrade`` → ``downgrade base``
→ ``upgrade`` is repeatable.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import context, op
from sqlalchemy.dialects import postgresql
from sqlalchemy.sql.elements import conv

revision = "0002"
down_revision: str | None = "0001"
branch_labels: str | None = None
depends_on: str | None = None

# The one place the day-partition name is derived: 'log_entries_' plus the UTC day in YYYYMMDD.
# STABLE rather than IMMUTABLE because to_char depends on the session's date formatting settings,
# and a caller that validated a partition name needs the same answer this function gives.
LOG_PARTITION_NAME_FUNCTION = """
CREATE OR REPLACE FUNCTION log_partition_name(target_date date) RETURNS text
    LANGUAGE sql STABLE
AS $function$
    SELECT 'log_entries_' || to_char(target_date, 'YYYYMMDD')
$function$
"""

# The only code that creates a partition. Idempotent in the sequential case (the to_regclass
# fast path issues no DDL at all once the partition exists) and in the concurrent one: the
# hourly worker, an ingest-time call and a manual SELECT may race, and the loser of that race
# gets duplicate_table, which is the outcome it wanted anyway. BEGIN ... EXCEPTION spans the
# EXECUTE as a subtransaction, so the loser rolls back only its own statement.
ENSURE_LOG_PARTITION_FUNCTION = """
CREATE OR REPLACE FUNCTION ensure_log_partition(target_date date) RETURNS void
    LANGUAGE plpgsql
AS $function$
DECLARE
    partition_name text;
    parent_schema text;
    qualified_partition text;
    day_start timestamptz;
    day_end timestamptz;
BEGIN
    IF target_date IS NULL THEN
        RAISE EXCEPTION 'ensure_log_partition requires a target date';
    END IF;

    -- The parent is resolved by name through the search path, and its own namespace is then
    -- carried explicitly into the existence test and the CREATE: an unqualified CREATE TABLE
    -- would place the partition in the creation namespace instead, which is where retention
    -- does not look for it once the two differ. It is resolved before log_partition_name, which
    -- lives beside the parent, so a search path that cannot see the parent reports that here
    -- rather than as an undefined log_partition_name.
    SELECT n.nspname INTO parent_schema
    FROM pg_class AS c
    JOIN pg_namespace AS n ON n.oid = c.relnamespace
    WHERE c.oid = to_regclass('log_entries');
    IF parent_schema IS NULL THEN
        RAISE EXCEPTION
            'ensure_log_partition requires log_entries to be visible in the search path';
    END IF;

    partition_name := log_partition_name(target_date);

    -- AT TIME ZONE 'UTC' is what makes the boundary the UTC day it names: a bare cast to
    -- timestamptz would read the naive timestamp in the session TimeZone, so a session anywhere
    -- else would create a partition covering a shifted day.
    day_start := (target_date::timestamp AT TIME ZONE 'UTC');
    day_end := ((target_date + 1)::timestamp AT TIME ZONE 'UTC');

    qualified_partition := quote_ident(parent_schema) || '.' || quote_ident(partition_name);

    IF to_regclass(qualified_partition) IS NULL THEN
        BEGIN
            EXECUTE 'CREATE TABLE ' || qualified_partition
                || ' PARTITION OF ' || quote_ident(parent_schema)
                || '.log_entries FOR VALUES FROM (' || quote_literal(day_start)
                || ') TO (' || quote_literal(day_end) || ')';
        EXCEPTION WHEN duplicate_table THEN
            NULL;
        END;
    END IF;
END;
$function$
"""

# The English text search configuration is fixed here because app/services/logs.py searches with
# websearch_to_tsquery('english', ...): a different configuration would silently make search miss
# the rows its own index covers.
TS_SEARCH_FUNCTION = """
CREATE OR REPLACE FUNCTION log_entries_ts_search_vector() RETURNS trigger
    LANGUAGE plpgsql
AS $function$
BEGIN
    NEW.ts_search := to_tsvector('english', coalesce(NEW.message, ''));
    RETURN NEW;
END;
$function$
"""

# Attached to the parent, not to each partition: a row trigger on a partitioned table is cloned
# to every partition that exists now and to every partition created later, so the day partitions
# retention creates never need the trigger added to them. UPDATE OF message keeps an update that
# does not touch the text from re-tokenising, while an insert still overwrites any ts_search the
# application supplied.
TS_SEARCH_TRIGGER = """
CREATE TRIGGER trg_log_entries_ts_search
    BEFORE INSERT OR UPDATE OF message ON log_entries
    FOR EACH ROW EXECUTE FUNCTION log_entries_ts_search_vector()
"""

# Today's partition, in UTC, through the helper: the revision repeats no DDL, and the day the
# first partition covers is a UTC day rather than the server's local one. Partitions beyond today
# are created by the hourly worker.
CREATE_TODAY_PARTITION = "SELECT ensure_log_partition((now() AT TIME ZONE 'utc')::date)"

DROP_TRIGGER = "DROP TRIGGER IF EXISTS trg_log_entries_ts_search ON log_entries"
DROP_TS_SEARCH_FUNCTION = "DROP FUNCTION IF EXISTS log_entries_ts_search_vector()"
DROP_ENSURE_PARTITION_FUNCTION = "DROP FUNCTION IF EXISTS ensure_log_partition(date)"
DROP_PARTITION_NAME_FUNCTION = "DROP FUNCTION IF EXISTS log_partition_name(date)"


def _run_sql(statement: str) -> None:
    """Run one static statement verbatim, online or offline.

    Online the text reaches the driver with no bind-parameter or percent interpretation, so a
    function body arrives exactly as written here. Offline (``alembic upgrade head --sql``, which
    ``backend/alembic/env.py`` implements) the bind is a MockConnection that has no
    ``exec_driver_sql``, so the same statement is emitted into the SQL script through
    ``op.execute`` instead of being executed. Neither path interpolates anything: every caller
    passes one of the module constants above, and those carry no trailing semicolon so that the
    offline script terminates each statement exactly once.
    """
    if context.is_offline_mode():
        op.execute(sa.text(statement))
    else:
        op.get_bind().exec_driver_sql(statement)


def upgrade() -> None:
    """Create the partitioned log store, its indexes, helpers, trigger and today's partition."""
    op.create_table(
        "log_entries",
        # GENERATED ALWAYS AS IDENTITY: the application never supplies an id, and a row that
        # tries to choose one is refused by the database (test_log_entries_rejects_an_explicit_id).
        sa.Column("id", sa.BigInteger(), sa.Identity(always=True), nullable=False),
        sa.Column("ts", sa.DateTime(timezone=True), nullable=False),
        # 26 characters, the width of hosts.id, and deliberately not a foreign key.
        sa.Column("host_id", sa.String(26), nullable=False),
        # FK-shaped and deliberately unconstrained: see the module docstring.
        sa.Column("source_id", sa.BigInteger(), nullable=False),
        sa.Column("level", sa.String(8), nullable=False),
        sa.Column("message", sa.Text(), nullable=False),
        sa.Column("message_size", sa.Integer(), nullable=False),
        # Derived by trg_log_entries_ts_search and never written by the application.
        sa.Column("ts_search", postgresql.TSVECTOR(), nullable=True),
        # The primary key includes the partition key ts because PostgreSQL requires every key of
        # a partitioned table to contain it, even though id alone is unique in practice. Declared
        # on the parent, it propagates to every partition created afterwards.
        sa.PrimaryKeyConstraint("id", "ts", name="pk_log_entries"),
        sa.CheckConstraint(
            "level IN ('debug', 'info', 'warn', 'error')",
            name=conv("ck_log_entries_level_allowed"),
        ),
        postgresql_partition_by="RANGE (ts)",
    )

    op.create_index(
        "ix_log_entries_ts_search", "log_entries", ["ts_search"], postgresql_using="gin"
    )
    op.create_index(
        "ix_log_entries_host_ts_id",
        "log_entries",
        ["host_id", sa.text("ts DESC"), sa.text("id DESC")],
    )

    _run_sql(LOG_PARTITION_NAME_FUNCTION)
    _run_sql(ENSURE_LOG_PARTITION_FUNCTION)
    _run_sql(TS_SEARCH_FUNCTION)
    _run_sql(TS_SEARCH_TRIGGER)
    _run_sql(CREATE_TODAY_PARTITION)


def downgrade() -> None:
    """Drop everything this revision creates, each dependent before what it depends on."""
    # The trigger depends on its function and both are dropped before the table they sit on:
    # the explicit DROP TRIGGER keeps the order visible instead of relying on the table drop.
    _run_sql(DROP_TRIGGER)
    _run_sql(DROP_TS_SEARCH_FUNCTION)
    # PostgreSQL drops every partition with the parent, so there is no loop over day partitions
    # here; looping would also fail once one of them had already expired.
    op.drop_table("log_entries")
    _run_sql(DROP_ENSURE_PARTITION_FUNCTION)
    _run_sql(DROP_PARTITION_NAME_FUNCTION)
