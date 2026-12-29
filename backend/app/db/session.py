"""The control plane's async PostgreSQL engine and its two session access paths.

This is the only place Fleetview builds its long-lived database engine. Every
router, service, worker and CLI command reaches PostgreSQL through
:func:`get_session` (the request-scoped dependency FastAPI injects) or
:func:`session_scope` (the block a worker or a command opens for itself), so the
driver, the pool sizing and the connection health check are decided once for the
whole process. The Alembic migration runner in ``backend/alembic/env.py`` is the
one exception: a one-off schema run builds its own short-lived NullPool engine
from ``FLEETVIEW_DATABASE_URL`` alone, so a restore needs no runtime
configuration. There is no second long-lived engine and no synchronous driver:
asyncpg is the only PostgreSQL driver the runtime manifest installs, and
SQLAlchemy is used through its asyncio extension.

Nothing is built at import time. ``backend/Dockerfile`` verifies the image with
``python -c "import app.main"``, and the application must import without
touching a store; the engine is therefore created lazily on the first call that
needs it, from the configuration in :mod:`app.settings`. This module reads no
environment variable itself.

Schema creation is not here either: ``alembic upgrade head`` in the image
entrypoint owns the schema, so this module neither imports ``app.db.models``
nor calls ``create_all``.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from sqlalchemy import exc as sqlalchemy_exc
from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.schemas.common import AppError, ErrorCode
from app.settings import get_settings, redact

__all__ = [
    "HEALTH_TIMEOUT",
    "MAX_OVERFLOW",
    "POOL_RECYCLE",
    "POOL_SIZE",
    "POOL_TIMEOUT",
    "check_database",
    "database_unavailable",
    "dispose_engine",
    "get_engine",
    "get_session",
    "get_sessionmaker",
    "session_scope",
]

logger = logging.getLogger(__name__)

# Pool sizing. One uvicorn process owns agent ingest, alert evaluation, the
# notification workers and the HTTP API on a single event loop (plan 0.3.2,
# 0.9.2), so a bounded pool of ten connections with twenty overflow slots
# carries 200 hosts' writes alongside the dashboard's reads without letting a
# burst of slow queries fan out into unbounded connections. The checkout
# timeout fails a starved request quickly instead of queueing it until the
# client has given up.
POOL_SIZE = 10
MAX_OVERFLOW = 20
POOL_TIMEOUT = 10.0
# PostgreSQL restarts and idle-connection reapers (a proxy, the server's own
# idle timeout) close connections the pool still believes are open. Recycling
# every thirty minutes bounds how long a stale connection can be handed out, and
# pre-ping — enabled in `_build_engine` — turns the remaining cases into a
# silent reconnect instead of a failed request.
POOL_RECYCLE = 1800
# A database that cannot answer `SELECT 1` within two seconds is one the
# operator needs to hear about; waiting longer only hides the outage behind the
# probe that was meant to report it.
HEALTH_TIMEOUT = 2.0

# The driver a DSN must select. asyncpg is the only PostgreSQL driver this
# build installs, so a DSN naming another driver is refused up front rather
# than handed to create_async_engine to fail on the first query.
_ASYNC_SCHEME = "postgresql+asyncpg"
# Schemes an environment file may carry before normalisation: the compose file
# and .env.example hold a plain PostgreSQL URL because every PostgreSQL tool
# understands that spelling, while the async engine needs the driver-qualified
# one.
_POSTGRES_SCHEMES = frozenset({"postgresql", "postgres"})
# The session name PostgreSQL shows in pg_stat_activity, so an operator reading
# the server during an incident can tell control-plane connections from any
# other client. It is a PostgreSQL setting rather than a new environment
# variable: the plan's environment contract is closed.
_APPLICATION_NAME = "fleetview-backend"

# The failures that mean PostgreSQL could not be reached or could not answer at all. The
# SQLAlchemy classes cover a connection lost mid-session — asyncpg's
# PostgresConnectionError arrives wrapped as OperationalError and asyncpg's InterfaceError
# as InterfaceError — and a pool that could not lend a connection in time, which raises
# the pool's own TimeoutError rather than the builtin. The raw OSError subclasses
# (ConnectionRefusedError, ConnectionResetError, socket.gaierror — and the builtin
# TimeoutError, an OSError since Python 3.10) are in the list because the asyncpg dialect
# does not wrap a failure to connect at all: the driver's own exception escapes the engine
# unwrapped, so a list naming only SQLAlchemy's classes would let every refused connection
# through as an unhandled error. Nothing else is a connectivity failure: IntegrityError,
# ProgrammingError, AppError and every ordinary defect stay outside.
_UNAVAILABLE_ERRORS = (
    sqlalchemy_exc.OperationalError,
    sqlalchemy_exc.InterfaceError,
    sqlalchemy_exc.TimeoutError,
    sqlalchemy_exc.DisconnectionError,
    OSError,
    TimeoutError,
)

# The one sentence an unreachable relational store answers with. Fixed text because a
# driver's message can name the target and the DSN holds the password (plan 0.14.1).
_DATABASE_UNAVAILABLE_MESSAGE = "the relational store is unavailable"

# One engine and one session factory per process, built on first use. The lock
# guards both because the seed CLI and the test suite can reach this module
# from a thread other than the event loop's.
_engine: AsyncEngine | None = None
_sessionmaker: async_sessionmaker[AsyncSession] | None = None
_lock = threading.Lock()


def _async_dsn(url: str) -> str:
    """Return ``url`` with the asyncpg driver selected, refusing any other store.

    A DSN that already names ``postgresql+asyncpg`` is returned unchanged; the
    ``postgresql://`` and ``postgres://`` spellings are rewritten to it; every
    other value — another database product, another driver such as
    ``postgresql+psycopg://``, or text that is not a URL at all — raises
    :class:`AppError` without echoing the value, which carries the database
    password.
    """
    candidate = url.strip()
    scheme, separator, remainder = candidate.partition("://")
    if separator and remainder:
        named = scheme.lower()
        if named == _ASYNC_SCHEME:
            return candidate
        if named in _POSTGRES_SCHEMES:
            return f"{_ASYNC_SCHEME}://{remainder}"
    raise AppError(
        code=ErrorCode.validation_error,
        message="FLEETVIEW_DATABASE_URL must be a PostgreSQL DSN",
    )


def _build_engine() -> AsyncEngine:
    """Build the engine from the current settings; called once per engine.

    Creating an engine does not connect: asyncpg opens its first connection
    when a session or a health probe asks for one, which is what keeps
    ``import app.db.session`` free of network activity.
    """
    settings = get_settings()
    engine = create_async_engine(
        _async_dsn(settings.database_url),
        pool_size=POOL_SIZE,
        max_overflow=MAX_OVERFLOW,
        pool_timeout=POOL_TIMEOUT,
        pool_recycle=POOL_RECYCLE,
        pool_pre_ping=True,
        echo=False,
        connect_args={"server_settings": {"application_name": _APPLICATION_NAME}},
    )
    # One line per engine, and the target appears only in the redacted form the
    # settings module provides: the real DSN holds the database password and
    # must never reach a log line.
    logger.info(
        "PostgreSQL engine created: pool_size=%d max_overflow=%d target=%s",
        POOL_SIZE,
        MAX_OVERFLOW,
        settings.database_url_safe,
    )
    return engine


def get_engine() -> AsyncEngine:
    """Return the process-wide async engine, building it on first use.

    Cached and idempotent: every caller receives the same instance, so the API,
    the workers and the CLI share one pool and one driver. The engine is built
    from :meth:`app.settings.Settings.database_url` on the first call and is
    rebuilt only after :func:`dispose_engine` has cleared the cache.
    """
    global _engine
    engine = _engine
    if engine is not None:
        return engine
    with _lock:
        if _engine is None:
            _engine = _build_engine()
        return _engine


def get_sessionmaker() -> async_sessionmaker[AsyncSession]:
    """Return the cached factory that opens sessions on the shared engine.

    ``expire_on_commit=False`` is load-bearing rather than cosmetic: services
    return ORM rows and publish them after committing, and with the default
    ``expire_on_commit=True`` the first attribute read after a commit would
    trigger a lazy refresh, which the async engine cannot perform implicitly and
    which raises ``MissingGreenlet``.
    """
    global _sessionmaker
    factory = _sessionmaker
    if factory is not None:
        return factory
    # The engine is resolved before the lock is taken: get_engine() acquires
    # the same non-reentrant lock, so holding it across that call would
    # deadlock this thread.
    engine = get_engine()
    with _lock:
        if _sessionmaker is None:
            _sessionmaker = async_sessionmaker(bind=engine, expire_on_commit=False)
        return _sessionmaker


async def _rollback_quietly(session: AsyncSession) -> None:
    """Roll ``session`` back without letting a rollback failure mask the cause.

    The rollback runs while another exception is already propagating. If the
    connection dropped — a common reason the statement failed in the first
    place — the rollback can fail too, and that second failure must not replace
    the first: the caller sees the original error, and the session's context
    manager still discards the broken connection. Only the exception class is
    logged; a driver message can carry connection details.
    """
    try:
        await session.rollback()
    except Exception as error:
        logger.warning(
            "Session rollback failed while handling an error (%s); the connection is discarded",
            type(error).__name__,
        )


async def get_session() -> AsyncIterator[AsyncSession]:
    """Yield the request-scoped session the FastAPI dependency injects.

    Re-exported by ``app.api.deps``; nothing here imports FastAPI, so a worker
    or the CLI can import this module without an application to hang it on.

    The dependency deliberately does not commit. A request that performs
    several independent writes commits each at the boundary its service chose,
    and one that only reads has nothing to commit. Any exception — including
    cancellation when a client disconnects — rolls the transaction back before
    the context manager closes the session, so a failed request can neither
    leave a transaction open nor return a connection with work in doubt to the
    pool.
    """
    async with get_sessionmaker()() as session:
        try:
            yield session
        except BaseException:
            await _rollback_quietly(session)
            raise


@asynccontextmanager
async def session_scope() -> AsyncIterator[AsyncSession]:
    """Open a session that commits on a clean exit, for workers and the CLI.

    The counterpart of :func:`get_session` for code with no request to hang a
    transaction boundary on (plan 0.7.4: every worker loop opens its own
    session this way, never through the request dependency). A normal exit
    commits; an exception rolls the transaction back and is re-raised
    unchanged; the session is closed on both paths. A commit that itself fails
    takes the same rollback path, so the block never leaves an open transaction
    behind. Sessions are safe to nest, and using one from a task that never ran
    a request needs nothing extra.
    """
    async with get_sessionmaker()() as session:
        try:
            yield session
            await session.commit()
        except BaseException:
            await _rollback_quietly(session)
            raise


async def _select_one() -> None:
    """Run ``SELECT 1`` on a pooled connection; the body of the health probe."""
    async with get_engine().connect() as connection:
        await connection.execute(text("SELECT 1"))


async def check_database() -> bool:
    """Return ``True`` when PostgreSQL answers ``SELECT 1`` through the pool.

    The probe reuses the cached engine instead of building one of its own, so
    it is cheap and exercises the same pool, driver and credentials the API
    uses. Both the connection checkout and the query sit inside
    :data:`HEALTH_TIMEOUT`, so a server that accepts the socket and then stalls
    is reported unreachable instead of hanging ``GET /healthz``.

    Never raises: a failed probe is the ``False`` that ``/healthz`` and
    ``/system/health`` report as the database component. The single WARNING
    carries the exception class and the redacted message only — a driver error
    can name the target, and the DSN holds the password.
    """
    try:
        await asyncio.wait_for(_select_one(), timeout=HEALTH_TIMEOUT)
    except Exception as error:
        logger.warning(
            "Database health check failed: %s: %s",
            type(error).__name__,
            redact(str(error)),
        )
        return False
    return True


def database_unavailable(error: BaseException) -> AppError | None:
    """Return the ``503 storage_unavailable`` refusal when ``error`` is a store outage.

    ``error`` is whatever a session call raised. A PostgreSQL connectivity failure is
    answered with one fixed :class:`AppError` — code ``storage_unavailable`` at ``503`` —
    so a route reports the relational store as unavailable instead of letting a driver
    exception reach the unhandled-error handler as ``500 internal_error`` (plan 0.3.3,
    0.14.1: an unreachable store is a distinct, visible state, and a ``5xx`` is what sends
    the agent back to its spool or its log ring to retry). The message is one fixed
    sentence: a driver error can name the target and the DSN holds the password, so
    nothing the exception said is echoed.

    Every other error returns ``None`` and the caller re-raises it unchanged: an
    :class:`AppError` a service already chose (the log store's missing partition, the
    ``404`` for an unknown source), an ``IntegrityError`` or ``ProgrammingError`` from the
    schema, and any programming defect (``RuntimeError``, ``ValueError``) must never be
    reported as an outage.

    :func:`check_database` is the other reader of the same failures: it asks whether the
    store answers at all, while this classifies an error that already happened.
    """
    if isinstance(error, AppError) or not isinstance(error, _UNAVAILABLE_ERRORS):
        return None
    return AppError(
        code=ErrorCode.storage_unavailable,
        message=_DATABASE_UNAVAILABLE_MESSAGE,
        status_code=503,
    )


async def dispose_engine() -> None:
    """Dispose the cached engine and forget it, so the next use rebuilds it.

    Called from the application lifespan's shutdown during the SIGTERM drain
    and by the test suite between data-source changes. The caches are cleared
    under the lock before the await, so a concurrent caller builds a fresh
    engine rather than receiving the one being torn down, and the next
    :func:`get_engine` reads the settings again. A no-op when nothing was ever
    built, so calling it twice — or at all, in a process that only imported
    this module — is safe.
    """
    global _engine, _sessionmaker
    with _lock:
        engine = _engine
        _engine = None
        _sessionmaker = None
    if engine is not None:
        await engine.dispose()
