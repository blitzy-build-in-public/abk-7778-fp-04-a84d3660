"""Alembic migration environment for the Fleetview control plane.

``alembic -c backend/alembic.ini upgrade head`` is the first step of the backend
container's entrypoint (plan 0.4.1) and the only path that creates or changes the
PostgreSQL schema; ``backend/alembic/versions/*`` holds the DDL itself.

The DSN comes from :func:`app.settings.database_url_from_env` and nowhere else.
A schema migration needs that one variable alone, so this module never builds
the whole :class:`app.settings.Settings`: the JWT secret, the agent-token pepper
and the InfluxDB coordinates it would demand are values a migration never reads,
and a one-off ``alembic upgrade head`` against a restored database carries no
more than the DSN. ``backend/alembic.ini`` is committed to the repository, so it
carries neither ``sqlalchemy.url`` nor a credential, and ``app.settings`` is the
one place that validates and redacts the database URL (plan 0.4.7).
:attr:`app.db.models.Base.metadata` is the target metadata, so ``alembic check``
compares the ORM entities against the migrated database in either direction.

This module creates no table and inserts no row: the schema comes from the
revisions and reference data from ``python -m app.cli seed``. A ``create_all``
here would quietly diverge from the migration history and leave ``alembic check``
blind to the difference.
"""

from __future__ import annotations

import asyncio
from logging.config import fileConfig

import sqlalchemy as sa
from alembic import context
from alembic.runtime.environment import IncludeObjectFn
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from app.db.models import Base
from app.settings import database_url_from_env, redact

config = context.config
target_metadata = Base.metadata

if config.config_file_name is not None:
    # disable_existing_loggers stays False: inside the container this module runs
    # in the entrypoint's process before uvicorn starts, and the ini's logging
    # block must not silence the loggers already configured there.
    fileConfig(config.config_file_name, disable_existing_loggers=False)


def _partition_children(connection: Connection) -> frozenset[str]:
    """Names of the tables PostgreSQL holds as partitions of a metadata table.

    ``log_entries`` is declared ``PARTITION BY RANGE (ts)`` and its day partitions are
    created at runtime by ``ensure_log_partition(date)`` (revision 0002), never by a
    migration and never in ``Base.metadata``. Autogenerate compares every reflected table
    against the metadata, so without this set each existing day partition reads as a table
    to drop — the one operation retention is supposed to perform on its own schedule. The
    catalog answers which relations are partitions, so the ``log_entries_YYYYMMDD``
    spelling stays in ``log_partition_name(date)`` alone.
    """
    rows = connection.execute(
        sa.text(
            "SELECT parent.relname, child.relname "
            "FROM pg_inherits "
            "JOIN pg_class parent ON parent.oid = pg_inherits.inhparent "
            "JOIN pg_class child ON child.oid = pg_inherits.inhrelid "
            "WHERE pg_table_is_visible(child.oid)"
        )
    )
    return frozenset(child for parent, child in rows if parent in target_metadata.tables)


def _include_object(connection: Connection) -> IncludeObjectFn:
    """Build the autogenerate filter that leaves runtime-created partitions alone.

    A day partition carries the primary key, the trigger and the indexes PostgreSQL cloned
    onto it when it was attached. None of them comes from ``Base.metadata`` — the parent
    ``log_entries`` declares them and the database propagated them — so excluding the
    partition table is what keeps its indexes out of a generated revision too.

    The catalog is read on the first call, never when the filter is built: that call is
    autogenerate comparing the reflected tables, which happens inside
    ``context.run_migrations()`` and so inside the migration transaction. A statement run
    before ``context.configure()`` would autobegin SQLAlchemy's transaction, Alembic would
    take the transaction it finds for an externally managed one, and the whole migration
    would be rolled back when the connection closes.
    """
    partitions: frozenset[str] | None = None

    def include_object(
        object_: object, name: str | None, type_: str, reflected: bool, compare_to: object
    ) -> bool:
        nonlocal partitions
        if not (reflected and type_ == "table"):
            return True
        if partitions is None:
            partitions = _partition_children(connection)
        return name not in partitions

    return include_object


def do_run_migrations(connection: Connection) -> None:
    """Run the pending revisions on ``connection``.

    ``render_as_batch`` is False on purpose: batch mode recreates a table through
    create/copy/drop for dialects without real ``ALTER TABLE`` support (SQLite),
    and PostgreSQL alters in place. Turning it on rewrites every generated
    statement for no gain. Type and server-default comparison stay on, which is
    what lets ``alembic check`` see a changed column type or default.

    Nothing may execute on ``connection`` before ``context.configure()``: that call
    records whether the connection is already in a transaction, and a statement run
    first — even the SELECT behind the partition filter — autobegins one that Alembic
    then never commits, leaving every revision applied and then rolled back on close.
    """
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        compare_type=True,
        compare_server_default=True,
        include_schemas=False,
        render_as_batch=False,
        include_object=_include_object(connection),
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_offline(dsn: str) -> None:
    """Emit the migrations as SQL for ``alembic upgrade head --sql``.

    Nothing connects: the URL is passed so Alembic picks the PostgreSQL dialect
    to compile DDL against, never to build a connection from, and it is not
    interpolated into the emitted statements, so the SQL carries no host, user
    or password.
    """
    context.configure(
        url=dsn,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        compare_type=True,
        compare_server_default=True,
        include_schemas=False,
        render_as_batch=False,
    )
    with context.begin_transaction():
        context.run_migrations()


async def run_async_migrations(dsn: str) -> None:
    """Apply the migrations online on an engine built here for the run.

    The engine comes from the migration DSN with :class:`sqlalchemy.pool.NullPool`
    rather than from :func:`app.db.session.get_engine`: that module builds its
    pool from the whole runtime :class:`app.settings.Settings`, which a migration
    must not require. The run opens one connection and exits, so pooling it would
    only keep an idle connection open for nothing. Disposing in ``finally``
    releases the migration connection whether the run succeeded or raised, so
    nothing is left open when uvicorn starts in the same container (plan 0.4.1).
    """
    connectable = create_async_engine(dsn, poolclass=NullPool)
    try:
        async with connectable.connect() as connection:
            await connection.run_sync(do_run_migrations)
    finally:
        await connectable.dispose()


def run_migrations_online(dsn: str) -> None:
    """Drive the async runner from Alembic's synchronous entry point."""
    asyncio.run(run_async_migrations(dsn))


try:
    # Resolved inside the guard so a missing or malformed FLEETVIEW_DATABASE_URL
    # takes the same single redacted failure line as a failed connection or a
    # failed revision.
    _dsn = database_url_from_env()
    # alembic.ini is read by configparser, where "%" opens an interpolation
    # directive and a URL-encoded password routinely contains one: storing the value
    # unescaped raises InterpolationSyntaxError before any connection is attempted.
    # Only the Config holds the escaped form; the runners use the raw DSN.
    config.set_main_option("sqlalchemy.url", _dsn.replace("%", "%%"))
    if context.is_offline_mode():
        run_migrations_offline(_dsn)
    else:
        run_migrations_online(_dsn)
except Exception as error:
    # Plan 0.4.7: the database URL is environment-only and its password may never
    # appear in an error message. Driver and SQLAlchemy failures carry the target
    # and the engine representation, so the text is redacted and the original
    # exception is dropped with `from None` — a chained traceback would print the
    # very URL the redaction just removed.
    raise RuntimeError(f"database migration failed: {redact(str(error))}") from None
