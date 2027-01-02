"""Unit tests for ``app.db.session``: the control plane's PostgreSQL engines and sessions.

``app/db/session.py`` owns the async engine, the session factory and the two session access
paths every router, service, worker and CLI command reaches PostgreSQL through. Its module
docstring is the contract this suite pins:

* **The public surface.** ``__all__`` names the twelve exported symbols and the pool and
  health constants are the sizing the module documents, so a change to the pool is a
  deliberate edit here rather than a silent drift.
* **Import purity.** Importing the module needs no ``FLEETVIEW_*`` variable, builds no
  engine, opens no connection and pulls in no web framework: the image verifies itself with
  ``python -c "import app.main"`` and the application must import without touching a store.
* **DSN normalisation.** ``_async_dsn`` keeps an already-asyncpg DSN, strips surrounding
  whitespace, rewrites the ``postgresql://`` and ``postgres://`` spellings an environment
  file carries, and refuses every other store, driver or non-URL text with
  ``AppError(validation_error, 400)`` without echoing the value — which carries the
  database password (AAP 0.4.7).
* **Lazy construction.** ``get_engine`` builds the engine on first use from the current
  settings with the pinned pool sizing and the ``fleetview-backend`` application name,
  caches it, and rebuilds only after ``dispose_engine``. The one INFO line names the
  redacted target and never the password. Both double-checked-lock branches are exercised
  deterministically by a lock double whose acquisition publishes what a concurrent winner
  would have built.
* **The probe's own pool.** ``check_database`` reaches PostgreSQL through a second engine of
  its own — two connections, no overflow, ``HEALTH_TIMEOUT`` as the checkout timeout and the
  same pre-ping, recycle and application name as the application engine — so an ingest burst
  holding every application connection cannot turn the readiness probe into a false
  "PostgreSQL unreachable". It is built lazily from the same settings, is a distinct engine
  from ``get_engine()``, and answers ``True`` even when the application engine cannot lend a
  connection at all.
* **The session contract.** ``get_session`` never commits and rolls back on any exception,
  cancellation included; ``session_scope`` commits once on a clean exit and rolls back on a
  failed block or a failed commit; a rollback that itself fails never masks the original
  error and is logged by exception class only, because a driver message can carry
  connection details.
* **The health probe and shutdown.** ``check_database`` answers ``True`` or ``False`` within
  ``HEALTH_TIMEOUT``, never raises, and logs a single WARNING naming the exception class and
  the redacted message; ``dispose_engine`` clears both engine caches and the session factory
  under the lock, disposes both engines, and is a no-op when nothing was built.
* **PostgreSQL outage classification.** ``database_unavailable`` turns a connectivity
  failure — SQLAlchemy's ``OperationalError``, ``InterfaceError``, ``TimeoutError`` and
  ``DisconnectionError``, and the raw ``OSError`` subclasses the asyncpg dialect lets
  escape unwrapped — into ``AppError(storage_unavailable, 503)`` with one fixed message,
  and returns ``None`` for every other error so a chosen ``AppError`` or a defect is never
  reported as an outage (AAP 0.3.3, 0.14.1).

Nothing here opens a socket, touches a real PostgreSQL server or sleeps on the wall clock
beyond the 0.01-second probe timeout. The engine constructor and the health probe's
connection are replaced by doubles that record the calls they see, and the two real engines
the suite builds point at a port nothing listens on — ``create_async_engine`` does not
connect. An autouse fixture clears ``_engine``, ``_probe_engine`` and ``_sessionmaker``
around every test, so no test depends on another's order.
"""

from __future__ import annotations

import asyncio
import logging
import os
import socket
import subprocess
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import exc as sqlalchemy_exc
from sqlalchemy.ext.asyncio import AsyncEngine

import app.db.session as session_module
from app.schemas.common import AppError, ErrorCode

# Credential-shaped values are assembled at run time so no literal secret sits in the file.
_DB_PASSWORD = "unit-" + "db-" + "pw"
_ASYNC_DSN = f"postgresql+asyncpg://fleetview:{_DB_PASSWORD}@127.0.0.1:5432/fleetview"
_PLAIN_DSN = f"postgresql://fleetview:{_DB_PASSWORD}@127.0.0.1:5432/fleetview"
_SAFE_DSN = "postgresql+asyncpg://fleetview:***@127.0.0.1:5432/fleetview"
# Port 1 has nothing listening. Constructing the engine opens no connection, so the real
# engine case stays offline while still exercising the asyncpg dialect and its queue pool.
_UNREACHABLE_DSN = f"postgresql+asyncpg://fleetview:{_DB_PASSWORD}@127.0.0.1:1/fleetview"
_UNREACHABLE_SAFE_DSN = "postgresql+asyncpg://fleetview:***@127.0.0.1:1/fleetview"

# The refusal text ``_async_dsn`` raises for a DSN naming another store or driver.
_DSN_REFUSAL = "FLEETVIEW_DATABASE_URL must be a PostgreSQL DSN"

# The twelve exported names, in the order the module lists them.
_EXPECTED_ALL = [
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

# The keyword arguments the module's sizing constants and application name pin.
_POOL_KWARGS = {
    "pool_size": 10,
    "max_overflow": 20,
    "pool_timeout": 10.0,
    "pool_recycle": 1800,
    "pool_pre_ping": True,
    "echo": False,
    "connect_args": {"server_settings": {"application_name": "fleetview-backend"}},
}

# The probe pool's sizing: a couple of connections, no overflow, and the probe's own
# timeout as the checkout budget, so a stalled connection is abandoned on schedule.
_PROBE_POOL_KWARGS = {
    "pool_size": 2,
    "max_overflow": 0,
    "pool_timeout": 2.0,
    "pool_recycle": 1800,
    "pool_pre_ping": True,
    "echo": False,
    "connect_args": {"server_settings": {"application_name": "fleetview-backend"}},
}


# --- Isolation and doubles ------------------------------------------------------


async def _clear_caches() -> None:
    """Clear every module cache, disposing a real engine on the loop that built it."""
    engine = session_module._engine
    probe_engine = session_module._probe_engine
    session_module._engine = None
    session_module._probe_engine = None
    session_module._sessionmaker = None
    if isinstance(engine, AsyncEngine):
        await engine.dispose()
    if isinstance(probe_engine, AsyncEngine):
        await probe_engine.dispose()


@pytest.fixture(autouse=True)
async def _reset_session_caches() -> AsyncIterator[None]:
    """Contract item 11: no test inherits another's engine, probe engine or factory."""
    await _clear_caches()
    yield
    await _clear_caches()


def _settings(configured: str = _ASYNC_DSN, safe: str = _SAFE_DSN) -> SimpleNamespace:
    """Return the two settings attributes both engine builders read."""
    return SimpleNamespace(database_url=configured, database_url_safe=safe)


def _record_engine_builds(
    monkeypatch: pytest.MonkeyPatch, engine: object
) -> list[tuple[str, dict[str, object]]]:
    """Replace ``create_async_engine`` with a double that records every call it sees."""
    calls: list[tuple[str, dict[str, object]]] = []

    def _create(dsn: str, **kwargs: object) -> object:
        calls.append((dsn, kwargs))
        return engine

    monkeypatch.setattr(session_module, "create_async_engine", _create)
    return calls


def _install_session_factory(monkeypatch: pytest.MonkeyPatch, session: _FakeSession) -> None:
    """Make ``get_sessionmaker()`` return a factory that opens ``session``."""

    def _factory() -> _FakeSession:
        return session

    monkeypatch.setattr(session_module, "get_sessionmaker", lambda: _factory)


class _RacingLock:
    """A lock double whose acquisition publishes what a concurrent winner would have built.

    ``get_engine`` and ``get_sessionmaker`` both re-check their cache inside the lock; the
    first thread through builds, so the second finds the first one's object already there.
    Setting the attribute on entry reproduces exactly that interleaving without threads.
    """

    def __init__(self, attribute: str, value: object) -> None:
        self._attribute = attribute
        self._value = value
        self.entries = 0

    def __enter__(self) -> None:
        self.entries += 1
        setattr(session_module, self._attribute, self._value)

    def __exit__(self, *exception: object) -> None:
        return None


class _FakeSession:
    """A session double recording the transaction calls the module makes on it."""

    def __init__(
        self,
        *,
        commit_error: Exception | None = None,
        rollback_error: Exception | None = None,
    ) -> None:
        self.calls: list[str] = []
        self._commit_error = commit_error
        self._rollback_error = rollback_error

    async def __aenter__(self) -> _FakeSession:
        self.calls.append("enter")
        return self

    async def __aexit__(self, *exception: object) -> None:
        self.calls.append("close")

    async def commit(self) -> None:
        self.calls.append("commit")
        if self._commit_error is not None:
            raise self._commit_error

    async def rollback(self) -> None:
        self.calls.append("rollback")
        if self._rollback_error is not None:
            raise self._rollback_error


class _RecordingConnection:
    """A connection double that records the SQL it executes, optionally failing."""

    def __init__(self, statements: list[str], error: Exception | None = None) -> None:
        self.statements = statements
        self._error = error

    async def execute(self, statement: object) -> None:
        self.statements.append(str(statement))
        if self._error is not None:
            raise self._error


class _ConnectContext:
    """The async context manager ``engine.connect()`` returns."""

    def __init__(self, connection: _RecordingConnection) -> None:
        self._connection = connection
        self.entered = 0
        self.exited = 0

    async def __aenter__(self) -> _RecordingConnection:
        self.entered += 1
        return self._connection

    async def __aexit__(self, *exception: object) -> None:
        self.exited += 1


class _ProbeEngine:
    """The engine double the health probe reaches through ``_get_probe_engine``."""

    def __init__(self, error: Exception | None = None) -> None:
        self.statements: list[str] = []
        self.contexts: list[_ConnectContext] = []
        self._error = error

    def connect(self) -> _ConnectContext:
        context = _ConnectContext(_RecordingConnection(self.statements, self._error))
        self.contexts.append(context)
        return context


class _DisposableEngine:
    """An engine double recording how many times ``dispose`` was awaited."""

    def __init__(self) -> None:
        self.disposals = 0

    async def dispose(self) -> None:
        self.disposals += 1


# --- The public surface ---------------------------------------------------------


def test_dunder_all_lists_the_twelve_exported_names() -> None:
    """Contract item 1: the module exports exactly the documented surface, in order."""
    assert session_module.__all__ == _EXPECTED_ALL


def test_every_exported_name_resolves_on_the_module() -> None:
    """Contract item 1: nothing in ``__all__`` is a stale name."""
    missing = [name for name in session_module.__all__ if not hasattr(session_module, name)]
    assert missing == []


def test_pool_and_health_constants_are_the_stated_values() -> None:
    """Contract item 1: the pool sizing and the probe timeout are the documented numbers."""
    assert session_module.POOL_SIZE == 10
    assert session_module.MAX_OVERFLOW == 20
    assert session_module.POOL_TIMEOUT == 10.0
    assert session_module.POOL_RECYCLE == 1800
    assert session_module.HEALTH_TIMEOUT == 2.0


# --- Contract item 2: import purity ---------------------------------------------


def test_import_needs_no_environment_and_builds_no_engine() -> None:
    """Contract item 2: the module imports with no ``FLEETVIEW_*`` set and builds nothing.

    Run in a subprocess so the parent suite's ``sys.modules`` is untouched and no other
    test's configuration can mask a regression here. The engine constructor is replaced
    before the import, so an engine built at import time would raise.
    """
    backend_root = Path(__file__).resolve().parents[2]
    environment = {
        key: value for key, value in os.environ.items() if not key.startswith("FLEETVIEW_")
    }
    script = (
        "import sys\n"
        "import sqlalchemy.ext.asyncio as asyncio_extension\n"
        "built = []\n"
        "def _refuse(*args, **kwargs):\n"
        "    built.append((args, kwargs))\n"
        "    raise AssertionError('app.db.session built an engine while importing')\n"
        "asyncio_extension.create_async_engine = _refuse\n"
        "import app.db.session as session\n"
        "assert session.create_async_engine is _refuse, 'the module kept its own reference'\n"
        "assert session._engine is None, 'an engine was built at import'\n"
        "assert session._probe_engine is None, 'a probe engine was built at import'\n"
        "assert session._sessionmaker is None, 'a session factory was built at import'\n"
        "assert 'fastapi' not in sys.modules, 'importing the module pulled in FastAPI'\n"
        "assert built == [], built\n"
        "print(session.__name__, len(session.__all__))\n"
    )
    result = subprocess.run(  # noqa: S603 - fixed argv against this interpreter, no shell
        [sys.executable, "-c", script],
        cwd=backend_root,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "app.db.session 12"


# --- Contract item 3: DSN normalisation -----------------------------------------


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        (_ASYNC_DSN, _ASYNC_DSN),
        (f"  {_ASYNC_DSN}\n", _ASYNC_DSN),
        (
            f"PostgreSQL+AsyncPG://fleetview:{_DB_PASSWORD}@host/db",
            f"PostgreSQL+AsyncPG://fleetview:{_DB_PASSWORD}@host/db",
        ),
        (
            f"postgresql://fleetview:{_DB_PASSWORD}@host/db",
            f"postgresql+asyncpg://fleetview:{_DB_PASSWORD}@host/db",
        ),
        (
            f"postgres://fleetview:{_DB_PASSWORD}@host/db",
            f"postgresql+asyncpg://fleetview:{_DB_PASSWORD}@host/db",
        ),
        (
            f"POSTGRES://fleetview:{_DB_PASSWORD}@host/db",
            f"postgresql+asyncpg://fleetview:{_DB_PASSWORD}@host/db",
        ),
    ],
)
def test_async_dsn_selects_the_asyncpg_driver(url: str, expected: str) -> None:
    """An asyncpg DSN is returned as given, a plain PostgreSQL DSN is rewritten."""
    assert session_module._async_dsn(url) == expected


@pytest.mark.parametrize(
    "url",
    [
        f"mysql://fleetview:{_DB_PASSWORD}@127.0.0.1:3306/fleetview",
        f"postgresql+psycopg://fleetview:{_DB_PASSWORD}@127.0.0.1:5432/fleetview",
        "postgresql://",
        "postgresql:/host/db",
        "postgresql+asyncpg://",
        "",
        "not a url",
    ],
)
def test_async_dsn_refuses_anything_but_a_postgresql_dsn(url: str) -> None:
    """Another store, another driver or non-URL text is refused without echoing the value."""
    with pytest.raises(AppError) as excinfo:
        session_module._async_dsn(url)

    error = excinfo.value
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 400
    assert error.message == _DSN_REFUSAL
    assert error.details == {}
    for rendered in (error.message, str(error), str(error.details)):
        assert _DB_PASSWORD not in rendered
        if url:
            assert url not in rendered


# --- Contract item 4: lazy engine construction ----------------------------------


@pytest.mark.parametrize(
    ("configured", "expected_dsn"),
    [
        (_ASYNC_DSN, _ASYNC_DSN),
        (_PLAIN_DSN, _ASYNC_DSN),
        (f"  {_PLAIN_DSN}  ", _ASYNC_DSN),
    ],
)
def test_get_engine_builds_one_engine_with_the_pinned_pool(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    configured: str,
    expected_dsn: str,
) -> None:
    """First use builds the engine from the current settings with the pinned pool sizing."""
    monkeypatch.setattr(session_module, "get_settings", lambda: _settings(configured))
    engine = object()
    calls = _record_engine_builds(monkeypatch, engine)
    caplog.set_level(logging.INFO, logger="app.db.session")

    built = session_module.get_engine()

    assert built is engine
    assert calls == [(expected_dsn, _POOL_KWARGS)]
    assert session_module.get_engine() is engine
    assert len(calls) == 1
    messages = [
        record.getMessage()
        for record in caplog.records
        if record.name == "app.db.session" and record.levelno == logging.INFO
    ]
    assert messages == [
        f"PostgreSQL engine created: pool_size=10 max_overflow=20 target={_SAFE_DSN}"
    ]
    assert _DB_PASSWORD not in messages[0]


async def test_get_engine_returns_a_lazy_real_engine_with_the_pinned_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Constructing the real engine opens no connection, and its pool carries the sizing."""
    monkeypatch.setattr(
        session_module,
        "get_settings",
        lambda: _settings(_UNREACHABLE_DSN, _UNREACHABLE_SAFE_DSN),
    )

    engine = session_module.get_engine()

    assert isinstance(engine, AsyncEngine)
    pool = engine.pool
    assert pool.size() == 10
    assert pool._max_overflow == 20
    assert pool._timeout == 10.0
    assert pool._recycle == 1800
    assert pool._pre_ping is True
    assert pool.checkedout() == 0
    assert session_module.get_engine() is engine

    await session_module.dispose_engine()
    assert session_module._engine is None


def test_get_engine_refuses_a_non_postgresql_dsn_and_leaves_the_cache_empty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A refused DSN builds nothing; a later call with good settings still builds."""
    refused = f"mysql://fleetview:{_DB_PASSWORD}@127.0.0.1:3306/fleetview"
    refused_safe = "mysql://fleetview:***@127.0.0.1:3306/fleetview"
    monkeypatch.setattr(session_module, "get_settings", lambda: _settings(refused, refused_safe))
    engine = object()
    calls = _record_engine_builds(monkeypatch, engine)

    with pytest.raises(AppError) as excinfo:
        session_module.get_engine()

    error = excinfo.value
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 400
    assert error.message == _DSN_REFUSAL
    assert _DB_PASSWORD not in str(error)
    assert calls == []
    assert session_module._engine is None
    assert session_module._sessionmaker is None

    monkeypatch.setattr(session_module, "get_settings", lambda: _settings())
    assert session_module.get_engine() is engine
    assert len(calls) == 1


def test_get_engine_returns_the_engine_a_concurrent_builder_published(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The re-check inside the lock returns the winner's engine without building another."""
    winner = object()
    lock = _RacingLock("_engine", winner)
    monkeypatch.setattr(session_module, "_lock", lock)

    def _refuse() -> object:
        raise AssertionError("_build_engine ran after another thread published an engine")

    monkeypatch.setattr(session_module, "_build_engine", _refuse)

    assert session_module.get_engine() is winner
    assert lock.entries == 1


# --- The probe engine: a pool of its own for the readiness probe ----------------


@pytest.mark.parametrize(
    ("configured", "expected_dsn"),
    [
        (_ASYNC_DSN, _ASYNC_DSN),
        (_PLAIN_DSN, _ASYNC_DSN),
        (f"  {_PLAIN_DSN}  ", _ASYNC_DSN),
    ],
)
def test_get_probe_engine_builds_one_engine_with_its_own_small_pool(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    configured: str,
    expected_dsn: str,
) -> None:
    """The probe engine is built lazily from the settings with the probe pool sizing."""
    monkeypatch.setattr(session_module, "get_settings", lambda: _settings(configured))
    engine = object()
    calls = _record_engine_builds(monkeypatch, engine)
    caplog.set_level(logging.INFO, logger="app.db.session")

    built = session_module._get_probe_engine()

    assert built is engine
    assert calls == [(expected_dsn, _PROBE_POOL_KWARGS)]
    assert session_module._get_probe_engine() is engine
    assert len(calls) == 1
    messages = [
        record.getMessage()
        for record in caplog.records
        if record.name == "app.db.session" and record.levelno == logging.INFO
    ]
    assert messages == [
        f"PostgreSQL health probe engine created: pool_size=2 max_overflow=0 target={_SAFE_DSN}"
    ]
    assert _DB_PASSWORD not in messages[0]


async def test_get_probe_engine_returns_a_real_engine_distinct_from_the_application_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The probe pool is its own engine, sized so a saturated application pool cannot starve it."""
    monkeypatch.setattr(
        session_module,
        "get_settings",
        lambda: _settings(_UNREACHABLE_DSN, _UNREACHABLE_SAFE_DSN),
    )

    probe = session_module._get_probe_engine()
    application = session_module.get_engine()

    assert isinstance(probe, AsyncEngine)
    assert probe is not application
    pool = probe.pool
    assert pool.size() == 2
    assert pool._max_overflow == 0
    assert pool._timeout == 2.0
    assert pool._recycle == 1800
    assert pool._pre_ping is True
    assert pool.checkedout() == 0
    assert session_module._get_probe_engine() is probe

    await session_module.dispose_engine()
    assert session_module._engine is None
    assert session_module._probe_engine is None


def test_get_probe_engine_returns_the_engine_a_concurrent_builder_published(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The re-check inside the lock returns the winner's probe engine without building one."""
    winner = object()
    lock = _RacingLock("_probe_engine", winner)
    monkeypatch.setattr(session_module, "_lock", lock)

    def _refuse() -> object:
        raise AssertionError(
            "_build_probe_engine ran after another thread published a probe engine"
        )

    monkeypatch.setattr(session_module, "_build_probe_engine", _refuse)

    assert session_module._get_probe_engine() is winner
    assert lock.entries == 1


# --- Contract item 5: the cached session factory --------------------------------


def test_get_sessionmaker_caches_a_factory_on_the_shared_engine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The factory binds the shared engine and keeps rows usable after a commit."""
    engine = object()
    monkeypatch.setattr(session_module, "_engine", engine)

    factory = session_module.get_sessionmaker()

    assert factory.kw["bind"] is engine
    assert factory.kw["expire_on_commit"] is False
    assert session_module.get_sessionmaker() is factory


def test_get_sessionmaker_returns_the_factory_a_concurrent_builder_published(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The re-check inside the lock returns the winner's factory without building another."""
    monkeypatch.setattr(session_module, "_engine", object())
    winner = object()
    lock = _RacingLock("_sessionmaker", winner)
    monkeypatch.setattr(session_module, "_lock", lock)

    def _refuse(*args: object, **kwargs: object) -> object:
        raise AssertionError("async_sessionmaker ran after another thread published a factory")

    monkeypatch.setattr(session_module, "async_sessionmaker", _refuse)

    assert session_module.get_sessionmaker() is winner
    assert lock.entries == 1


# --- Contract item 6: get_session, the request-scoped dependency ----------------


async def test_get_session_yields_without_committing(monkeypatch: pytest.MonkeyPatch) -> None:
    """A normal run yields the session and closes it without a commit or a rollback."""
    session = _FakeSession()
    _install_session_factory(monkeypatch, session)

    handler = session_module.get_session()
    assert await anext(handler) is session
    with pytest.raises(StopAsyncIteration):
        await anext(handler)

    assert session.calls == ["enter", "close"]


async def test_get_session_rolls_back_and_reraises_the_error_thrown_in(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An exception thrown into the generator is rolled back and propagates unchanged."""
    session = _FakeSession()
    _install_session_factory(monkeypatch, session)
    error = RuntimeError("boom")

    handler = session_module.get_session()
    assert await anext(handler) is session
    with pytest.raises(RuntimeError) as excinfo:
        await handler.athrow(error)

    assert excinfo.value is error
    assert session.calls == ["enter", "rollback", "close"]


async def test_get_session_rolls_back_and_reraises_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation is a ``BaseException`` and still takes the rollback path."""
    session = _FakeSession()
    _install_session_factory(monkeypatch, session)
    cancellation = asyncio.CancelledError()

    handler = session_module.get_session()
    assert await anext(handler) is session
    with pytest.raises(asyncio.CancelledError) as excinfo:
        await handler.athrow(cancellation)

    assert excinfo.value is cancellation
    assert session.calls == ["enter", "rollback", "close"]


async def test_get_session_keeps_the_original_error_when_rollback_fails(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A failing rollback never masks the original error and logs only the exception class."""
    rollback_error = BrokenPipeError("connection lost to " + _ASYNC_DSN)
    session = _FakeSession(rollback_error=rollback_error)
    _install_session_factory(monkeypatch, session)
    original = RuntimeError("boom")

    handler = session_module.get_session()
    assert await anext(handler) is session
    with (
        caplog.at_level(logging.WARNING, logger="app.db.session"),
        pytest.raises(RuntimeError) as excinfo,
    ):
        await handler.athrow(original)

    assert excinfo.value is original
    assert session.calls == ["enter", "rollback", "close"]
    warnings = [record for record in caplog.records if record.name == "app.db.session"]
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "Session rollback failed while handling an error (BrokenPipeError)" in message
    assert "connection lost" not in message
    assert _DB_PASSWORD not in message


# --- Contract item 7: session_scope, the worker transaction boundary ------------


async def test_session_scope_commits_once_on_a_clean_exit(monkeypatch: pytest.MonkeyPatch) -> None:
    """A clean block commits exactly once and closes the session."""
    session = _FakeSession()
    _install_session_factory(monkeypatch, session)

    async with session_module.session_scope() as handed:
        assert handed is session

    assert session.calls == ["enter", "commit", "close"]


async def test_session_scope_rolls_back_and_reraises_the_block_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An exception inside the block rolls back, re-raises the same object and never commits."""
    session = _FakeSession()
    _install_session_factory(monkeypatch, session)
    error = RuntimeError("boom")

    with pytest.raises(RuntimeError) as excinfo:
        async with session_module.session_scope():
            raise error

    assert excinfo.value is error
    assert session.calls == ["enter", "rollback", "close"]


async def test_session_scope_rolls_back_and_reraises_a_failing_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A commit that itself fails takes the rollback path with the commit's exception."""
    failure = RuntimeError("commit failed")
    session = _FakeSession(commit_error=failure)
    _install_session_factory(monkeypatch, session)

    with pytest.raises(RuntimeError) as excinfo:
        async with session_module.session_scope():
            pass

    assert excinfo.value is failure
    assert session.calls == ["enter", "commit", "rollback", "close"]


async def test_session_scope_keeps_the_block_error_when_rollback_fails(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A failing rollback still propagates the block's error and logs only the class name."""
    rollback_error = BrokenPipeError("connection lost to " + _ASYNC_DSN)
    session = _FakeSession(rollback_error=rollback_error)
    _install_session_factory(monkeypatch, session)
    error = RuntimeError("boom")

    with (
        caplog.at_level(logging.WARNING, logger="app.db.session"),
        pytest.raises(RuntimeError) as excinfo,
    ):
        async with session_module.session_scope():
            raise error

    assert excinfo.value is error
    assert session.calls == ["enter", "rollback", "close"]
    warnings = [record for record in caplog.records if record.name == "app.db.session"]
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "Session rollback failed while handling an error (BrokenPipeError)" in message
    assert "connection lost" not in message
    assert _DB_PASSWORD not in message


async def test_session_scope_rolls_back_and_reraises_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation inside the block rolls back and propagates unchanged."""
    session = _FakeSession()
    _install_session_factory(monkeypatch, session)
    cancellation = asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError) as excinfo:
        async with session_module.session_scope():
            raise cancellation

    assert excinfo.value is cancellation
    assert session.calls == ["enter", "rollback", "close"]


# --- Contract item 8: _rollback_quietly -----------------------------------------


async def test_rollback_quietly_awaits_rollback_and_logs_nothing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A rollback that succeeds is awaited and produces no log record."""
    session = _FakeSession()

    with caplog.at_level(logging.WARNING, logger="app.db.session"):
        await session_module._rollback_quietly(session)

    assert session.calls == ["rollback"]
    assert caplog.records == []


async def test_rollback_quietly_swallows_the_failure_and_logs_only_the_class(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A failing rollback neither raises nor writes the driver's message to the log."""
    failure = BrokenPipeError("connection lost to " + _ASYNC_DSN)
    session = _FakeSession(rollback_error=failure)

    with caplog.at_level(logging.WARNING, logger="app.db.session"):
        await session_module._rollback_quietly(session)

    assert session.calls == ["rollback"]
    assert len(caplog.records) == 1
    record = caplog.records[0]
    assert record.name == "app.db.session"
    assert record.levelno == logging.WARNING
    message = record.getMessage()
    assert "Session rollback failed while handling an error (BrokenPipeError)" in message
    assert "connection lost" not in message
    assert _DB_PASSWORD not in message


# --- Contract item 9: _select_one and check_database ----------------------------


async def test_select_one_executes_select_1_on_a_probe_pooled_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The probe body runs ``SELECT 1`` on a connection the probe engine's ``connect()`` lends."""
    engine = _ProbeEngine()
    monkeypatch.setattr(session_module, "_get_probe_engine", lambda: engine)

    await session_module._select_one()

    assert engine.statements == ["SELECT 1"]
    assert [(context.entered, context.exited) for context in engine.contexts] == [(1, 1)]


async def test_check_database_answers_true_and_warns_nothing_on_success(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A successful probe reports the database healthy and logs no warning."""
    engine = _ProbeEngine()
    monkeypatch.setattr(session_module, "_get_probe_engine", lambda: engine)

    with caplog.at_level(logging.WARNING, logger="app.db.session"):
        healthy = await session_module.check_database()

    assert healthy is True
    assert engine.statements == ["SELECT 1"]
    assert caplog.records == []


async def test_check_database_answers_true_while_the_application_engine_cannot_connect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The probe answers for PostgreSQL, not for the application pool: it never queues there."""

    def _saturated() -> AsyncEngine:
        raise AssertionError("the health probe reached for the application engine")

    monkeypatch.setattr(session_module, "get_engine", _saturated)
    monkeypatch.setattr(session_module, "_get_probe_engine", lambda: _ProbeEngine())

    assert await session_module.check_database() is True


async def test_check_database_answers_false_and_logs_the_redacted_dsn_on_failure(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A failing probe answers ``False`` and logs one WARNING with the password redacted."""
    engine = _ProbeEngine(error=RuntimeError("could not connect " + _ASYNC_DSN))
    monkeypatch.setattr(session_module, "_get_probe_engine", lambda: engine)

    with caplog.at_level(logging.WARNING, logger="app.db.session"):
        healthy = await session_module.check_database()

    assert healthy is False
    warnings = [record for record in caplog.records if record.name == "app.db.session"]
    assert len(warnings) == 1
    assert warnings[0].levelno == logging.WARNING
    message = warnings[0].getMessage()
    assert message == (
        "Database health check failed: RuntimeError: could not connect "
        "postgresql+asyncpg://fleetview:***@127.0.0.1:5432/fleetview"
    )
    assert _DB_PASSWORD not in message


async def test_check_database_answers_false_when_the_probe_times_out(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A stalled probe is abandoned at ``HEALTH_TIMEOUT`` and reported as a timeout."""

    async def _stalled_probe() -> None:
        await asyncio.sleep(1)

    monkeypatch.setattr(session_module, "HEALTH_TIMEOUT", 0.01)
    monkeypatch.setattr(session_module, "_select_one", _stalled_probe)

    with caplog.at_level(logging.WARNING, logger="app.db.session"):
        healthy = await session_module.check_database()

    assert healthy is False
    warnings = [record for record in caplog.records if record.name == "app.db.session"]
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert message.startswith("Database health check failed: TimeoutError:")


# --- Contract item 10: dispose_engine -------------------------------------------


async def test_dispose_engine_is_a_no_op_when_nothing_was_built() -> None:
    """Calling it twice, or at all in a process that never built an engine, is safe."""
    await session_module.dispose_engine()
    await session_module.dispose_engine()

    assert session_module._engine is None
    assert session_module._probe_engine is None
    assert session_module._sessionmaker is None


async def test_dispose_engine_disposes_clears_and_lets_the_next_call_rebuild(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both cached engines are disposed, every cache cleared, and the next use builds afresh."""
    engine = _DisposableEngine()
    probe_engine = _DisposableEngine()
    monkeypatch.setattr(session_module, "_engine", engine)
    monkeypatch.setattr(session_module, "_probe_engine", probe_engine)
    monkeypatch.setattr(session_module, "_sessionmaker", object())

    await session_module.dispose_engine()

    assert engine.disposals == 1
    assert probe_engine.disposals == 1
    assert session_module._engine is None
    assert session_module._probe_engine is None
    assert session_module._sessionmaker is None

    await session_module.dispose_engine()
    assert engine.disposals == 1
    assert probe_engine.disposals == 1

    fresh = object()
    calls = _record_engine_builds(monkeypatch, fresh)
    monkeypatch.setattr(session_module, "get_settings", lambda: _settings())
    assert session_module.get_engine() is fresh
    assert session_module._get_probe_engine() is fresh
    assert len(calls) == 2


# --- PostgreSQL outage classification -------------------------------------------


@pytest.mark.parametrize(
    "error",
    [
        ConnectionRefusedError(111, "Connection refused"),
        ConnectionRefusedError(f"cannot reach {_ASYNC_DSN}"),
        ConnectionResetError(104, "Connection reset by peer"),
        socket.gaierror(-5, "No address associated with hostname"),
        TimeoutError("timed out waiting for the server"),
        sqlalchemy_exc.OperationalError(
            "SELECT 1", {}, ConnectionRefusedError(111, "Connection refused")
        ),
        sqlalchemy_exc.InterfaceError("SELECT 1", {}, ConnectionResetError(104, "reset")),
        sqlalchemy_exc.TimeoutError("QueuePool limit of size 10 overflow 20 reached"),
        sqlalchemy_exc.DisconnectionError("connection invalidated"),
    ],
    ids=[
        "connection-refused",
        "connection-refused-carrying-dsn",
        "connection-reset",
        "dns-failure",
        "builtin-timeout",
        "operational-error",
        "interface-error",
        "pool-timeout",
        "disconnection-error",
    ],
)
def test_database_unavailable_answers_503_for_a_connectivity_failure(
    error: BaseException,
) -> None:
    """Every connectivity class the classifier names becomes one ``503 storage_unavailable``."""
    unavailable = session_module.database_unavailable(error)

    assert isinstance(unavailable, AppError)
    assert unavailable.code is ErrorCode.storage_unavailable
    assert unavailable.status_code == 503
    assert unavailable.details == {}
    # One fixed sentence, so a driver message naming the target or the DSN is never echoed.
    assert unavailable.message == "the relational store is unavailable"


@pytest.mark.parametrize(
    "error",
    [
        AppError(code=ErrorCode.not_found, message="log source not found", status_code=404),
        AppError(
            code=ErrorCode.storage_unavailable,
            message="log partition missing",
            status_code=503,
        ),
        sqlalchemy_exc.IntegrityError("INSERT ...", {}, Exception("no partition for the row")),
        sqlalchemy_exc.ProgrammingError("SELECT ...", {}, Exception("syntax error at or near")),
        RuntimeError("could not connect " + _ASYNC_DSN),
        ValueError("bad value"),
    ],
    ids=[
        "chosen-404",
        "chosen-503",
        "integrity-error",
        "programming-error",
        "runtime-error",
        "value-error",
    ],
)
def test_database_unavailable_leaves_every_other_error_alone(error: BaseException) -> None:
    """A chosen ``AppError`` and every defect stay ``None``, so no bug is masked as an outage."""
    assert session_module.database_unavailable(error) is None
