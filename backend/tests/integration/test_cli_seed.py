"""Integration tests for ``app.cli``: seed, create-user and rotate-token on PostgreSQL.

``python -m app.cli seed`` is the compose seed job's entrypoint (plan 0.4.1, 0.10.1), and
what it must produce cannot be proved without a real PostgreSQL: the unique constraints on
``hosts.name``, ``host_tokens.host_id`` and ``alert_rules.name``, the JSONB
``channel_config`` column, the text-array ``channels`` column and the ULID check on
``hosts.id`` are all the database's. Every test therefore runs the CLI's own ``main``
against a throwaway database holding the whole ``Base.metadata`` schema, dropped on the way
out; the CLI is pointed at it through ``FLEETVIEW_DATABASE_URL`` and the rest of the
settings it reads, and each run goes through the real settings load and the real engine.

What is asserted here:

* One seed run creates exactly the bootstrap administrator, three hosts named the
  fixture names, three host tokens, the five alert rules — the four default operator
  rules plus the system-owned host-down rule the liveness sweep opens — with their exact
  thresholds, three service checks, three deployment targets and six log sources — ids
  1..6 in host order (sim-host-a: app 1, access 2; sim-host-b: 3, 4; sim-host-c: 5, 6),
  the numbering deploy/simhost/entrypoint.sh renders into the agents' configuration —
  plus the two seed-volume files per host (the token file at mode 0600, the token
  verifying against the stored digest).
* A second run creates nothing and changes nothing: same ids, same token digests, same
  row counts, same files.
* An unusable agent credential — a missing token file, a stale token file or a revoked
  token row — is reissued on the next run, the file is rewritten, and a host left
  ``auth_failed`` returns to ``pending``.
* The administrator pair unset skips the administrator with a warning and still exits 0;
  an existing administrator is left untouched whatever its role or password digest.
* ``create-user`` creates an account (role defaulting to viewer, password read from a
  non-interactive stdin), refuses a duplicate address and echoes no password.
* ``rotate-token`` accepts a host name or ULID id, replaces the digest, upserts a missing
  token row, refuses an unknown host, prints the new plaintext token alone on stdout, and
  lifts a host left ``auth_failed`` back to ``pending`` while every other status stands.
* An unwritable seed directory fails cleanly, non-zero, before any row is inserted.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is unset,
so a unit-only run needs no database. Every test creates its own throwaway database, sets
its own environment, clears the settings cache and restores the process-global logging
state on both sides, so no test depends on another's order or on the host environment.
"""

from __future__ import annotations

import asyncio
import io
import logging
import os
import re
import stat
import sys
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

import app.cli as cli
import app.settings as settings_module
from app.db import session as session_module
from app.db.models import (
    AlertRule,
    Base,
    DeploymentTarget,
    Host,
    HostToken,
    LogSource,
    ServiceCheck,
    User,
)
from app.security.passwords import hash_password, verify_password
from app.security.tokens import verify_agent_token
from app.settings import reset_settings_cache

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (plan 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

# A host id is a 26-character uppercase Crockford ULID (app.schemas.common.new_ulid).
ULID_PATTERN = re.compile(r"^[0-9A-HJKMNP-TV-Z]{26}$")

# Credential-shaped values are assembled at run time so no literal secret sits in this
# file; these are test values for a throwaway database, never deployed secrets.
_JWT_SECRET = "cli-seed-" + "jwt-" + "x" * 32
_PEPPER = "cli-seed-" + "pepper-" + "x" * 32
_ADMIN_EMAIL = "admin@fleetview.local"
_ADMIN_PASSWORD = "cli-seed-" + "admin-pw"
_USER_PASSWORD = "cli-seed-" + "user-pw"
_STDIN_PASSWORD = "cli-seed-" + "stdin-pw"

# Clone-local ports only: the settings validator wants absolute URLs, and nothing listens
# on them in this suite.
_INFLUX_URL = "http://127.0.0.1:20062"
_PUBLIC_URL = "http://127.0.0.1:20060"

# Every optional key is cleared before a test sets its own, so a value in the ambient
# environment cannot change what the settings model accepts.
_CLEARED_KEYS = (
    "FLEETVIEW_SMTP_HOST",
    "FLEETVIEW_SMTP_PORT",
    "FLEETVIEW_SMTP_STARTTLS",
    "FLEETVIEW_SMTP_USERNAME",
    "FLEETVIEW_SMTP_PASSWORD",
    "FLEETVIEW_SMTP_FROM",
    "FLEETVIEW_SLACK_WEBHOOK_URL",
    "FLEETVIEW_CORS_ORIGINS",
    "FLEETVIEW_LOG_RETENTION_DAYS",
    "FLEETVIEW_INFLUX_BUCKET_RAW",
    "FLEETVIEW_INFLUX_BUCKET_5M",
    "FLEETVIEW_INFLUX_BUCKET_1H",
)

# The five alert rules the seed run ensures, in name order: the four operator rules the
# request and plan 0.4.6 state, plus the system-owned rule behind the synthetic
# host_down alert (plan 0.4.6).
_EXPECTED_RULES: tuple[tuple[object, ...], ...] = (
    (
        "CPU above 90%",
        "cpu.usage_total",
        "gt",
        90.0,
        "%",
        "",
        2,
        "critical",
        ("email", "slack"),
        {"recipients": ["ops@fleetview.local"]},
        3600,
        True,
    ),
    (
        "Disk above 85%",
        "disk.used_percent",
        "gt",
        85.0,
        "%",
        "",
        2,
        "critical",
        ("email", "slack"),
        {"recipients": ["ops@fleetview.local"]},
        3600,
        True,
    ),
    (
        "Host down",
        "host.alive",
        "absent",
        None,
        "",
        "",
        1,
        "critical",
        ("email", "slack"),
        {"recipients": ["ops@fleetview.local"]},
        3600,
        True,
    ),
    (
        "Memory above 95%",
        "mem.used_percent",
        "gt",
        95.0,
        "%",
        "",
        2,
        "critical",
        ("email", "slack"),
        {"recipients": ["ops@fleetview.local"]},
        3600,
        True,
    ),
    (
        "Process not running",
        "process.present",
        "absent",
        None,
        "",
        "redis-server",
        2,
        "critical",
        ("email", "slack"),
        {"recipients": ["ops@fleetview.local"]},
        3600,
        True,
    ),
)


def _database_url() -> str:
    """Return the async DSN of the test server, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the CLI integration tests need a real PostgreSQL")
    scheme, separator, remainder = raw.partition("://")
    if separator == "" or remainder == "":
        pytest.skip(f"{DSN_ENV} is not a PostgreSQL DSN: cannot run the integration suite")
    if scheme == "postgresql+asyncpg":
        return raw
    if scheme in {"postgresql", "postgres"}:
        return f"postgresql+asyncpg://{remainder}"
    pytest.skip(f"{DSN_ENV} names another driver: the integration suite needs PostgreSQL")


def _with_database(dsn: str, database: str) -> str:
    """Return ``dsn`` pointed at another database on the same server."""
    return make_url(dsn).set(database=database).render_as_string(hide_password=False)


# ------------------------------------------------------------------------------- harness


@dataclass
class _Database:
    """The throwaway database one test's CLI runs against."""

    dsn: str
    seed_dir: Path


@dataclass(frozen=True)
class _Snapshot:
    """Every row the three CLI commands can write, in a deterministic order."""

    users: tuple[tuple[str, str, bool, str], ...]
    hosts: tuple[tuple[str, str, str, int], ...]
    tokens: tuple[tuple[str, str, str, object], ...]
    rules: tuple[tuple[object, ...], ...]
    checks: tuple[tuple[str, str, str, int | None, str | None, int], ...]
    targets: tuple[tuple[str, str, str, str, str, str, str | None], ...]
    log_sources: tuple[tuple[int, str, str, str, str, bool], ...]


async def _admin_statement(dsn: str, statement: str) -> None:
    """Run one database-level statement (CREATE/DROP DATABASE) in autocommit."""
    engine = create_async_engine(dsn, poolclass=NullPool, isolation_level="AUTOCOMMIT")
    try:
        async with engine.connect() as connection:
            await connection.execute(sa.text(statement))
    finally:
        await engine.dispose()


async def _create_schema(dsn: str) -> None:
    """Build the whole ORM metadata into the throwaway database."""
    engine = create_async_engine(dsn, poolclass=NullPool)
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
    finally:
        await engine.dispose()


async def _snapshot(dsn: str) -> _Snapshot:
    """Read every row the CLI manages, ordered so two runs compare field by field."""
    engine = create_async_engine(dsn, poolclass=NullPool)
    try:
        factory = async_sessionmaker(bind=engine, expire_on_commit=False)
        async with factory() as session:
            users = tuple(
                (row.email, row.role, row.is_active, row.password_hash)
                for row in (await session.scalars(sa.select(User).order_by(User.email))).all()
            )
            hosts = tuple(
                (row.id, row.name, row.status, row.report_interval_seconds)
                for row in (await session.scalars(sa.select(Host).order_by(Host.name))).all()
            )
            tokens = tuple(
                (row.host_id, row.token_hash, row.last_four, row.revoked_at)
                for row in (
                    await session.scalars(sa.select(HostToken).order_by(HostToken.host_id))
                ).all()
            )
            rules = tuple(
                (
                    row.name,
                    row.metric,
                    row.comparison,
                    row.threshold,
                    row.unit,
                    row.target,
                    row.consecutive_breaches,
                    row.severity,
                    tuple(row.channels),
                    row.channel_config,
                    row.repeat_interval_seconds,
                    row.enabled,
                )
                for row in (
                    await session.scalars(sa.select(AlertRule).order_by(AlertRule.name))
                ).all()
            )
            checks = tuple(
                (row.host_id, row.kind, row.target, row.port, row.path, row.interval_seconds)
                for row in (
                    await session.scalars(
                        sa.select(ServiceCheck).order_by(ServiceCheck.host_id, ServiceCheck.id)
                    )
                ).all()
            )
            targets = tuple(
                (
                    row.host_id,
                    row.repo_path,
                    row.remote,
                    row.branch,
                    row.service_kind,
                    row.service_name,
                    row.compose_file,
                )
                for row in (
                    await session.scalars(
                        sa.select(DeploymentTarget).order_by(
                            DeploymentTarget.host_id, DeploymentTarget.id
                        )
                    )
                ).all()
            )
            log_sources = tuple(
                (row.id, row.host_id, row.name, row.path, row.allowed_root, row.enabled)
                for row in (
                    await session.scalars(sa.select(LogSource).order_by(LogSource.id))
                ).all()
            )
    finally:
        await engine.dispose()
    return _Snapshot(
        users=users,
        hosts=hosts,
        tokens=tokens,
        rules=rules,
        checks=checks,
        targets=targets,
        log_sources=log_sources,
    )


async def _mutate(dsn: str, statement: sa.Executable) -> None:
    """Apply one write to the throwaway database and commit it."""
    engine = create_async_engine(dsn, poolclass=NullPool)
    try:
        async with engine.begin() as connection:
            await connection.execute(statement)
    finally:
        await engine.dispose()


def _read(database: _Database) -> _Snapshot:
    """Return the current rows of ``database``."""
    return asyncio.run(_snapshot(database.dsn))


def _write(database: _Database, statement: sa.Executable) -> None:
    """Apply one write to ``database``."""
    asyncio.run(_mutate(database.dsn, statement))


@pytest.fixture(autouse=True)
def _restore_logging_state() -> Iterator[None]:
    """Put back the process-global logging state ``cli.main`` changes.

    Every command that reaches configuration calls ``app.settings.install_log_redaction``
    (through ``cli._load_settings``), which replaces the process log-record factory and
    attaches its filter to the root logger, the named loggers and their handlers. Left in
    place, a later test in the same pytest process would snapshot the redacting factory as
    its "previous" factory and chain the filter onto itself — recursion on every log
    record it then builds — so the suite would depend on file order (plan 0.14.2). The
    snapshot mirrors the one tests/unit/test_settings_redaction.py takes for its module.
    """
    factory = logging.getLogRecordFactory()
    loggers = {name: logging.getLogger(name) for name in settings_module._REDACTED_LOGGER_NAMES}
    snapshot = {
        name: (list(logger.handlers), list(logger.filters), logger.level, logger.propagate)
        for name, logger in loggers.items()
    }
    handler_filters = [
        (handler, list(handler.filters))
        for handlers, _, _, _ in snapshot.values()
        for handler in handlers
    ]
    yield
    logging.setLogRecordFactory(factory)
    for handler, filters in handler_filters:
        handler.filters = filters
    for name, (handlers, filters, level, propagate) in snapshot.items():
        logger = logging.getLogger(name)
        logger.handlers = handlers
        logger.filters = filters
        logger.setLevel(level)
        logger.propagate = propagate


@pytest.fixture
def database(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[_Database]:
    """Create a throwaway database with the full schema and point the CLI's settings at it.

    The database is created from the maintenance ``postgres`` database, built with
    ``Base.metadata.create_all`` and dropped with ``FORCE`` afterwards. The settings cache
    and the shared engine are both reset around the test, so the CLI's first call builds
    its engine against this database and no other test inherits either state.
    """
    server_dsn = _database_url()
    database_name = f"fleetview_cli_test_{uuid.uuid4().hex[:12]}"
    maintenance_dsn = _with_database(server_dsn, "postgres")
    asyncio.run(_admin_statement(maintenance_dsn, f'CREATE DATABASE "{database_name}"'))
    test_dsn = _with_database(server_dsn, database_name)
    asyncio.run(_create_schema(test_dsn))

    for key in _CLEARED_KEYS:
        monkeypatch.delenv(key, raising=False)
    for key, value in {
        "FLEETVIEW_JWT_SECRET": _JWT_SECRET,
        "FLEETVIEW_AGENT_TOKEN_PEPPER": _PEPPER,
        "FLEETVIEW_DATABASE_URL": test_dsn,
        "FLEETVIEW_INFLUX_URL": _INFLUX_URL,
        "FLEETVIEW_INFLUX_TOKEN": "cli-seed-influx-token",
        "FLEETVIEW_INFLUX_ORG": "fleetview",
        "FLEETVIEW_PUBLIC_URL": _PUBLIC_URL,
        "FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL": _ADMIN_EMAIL,
        "FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD": _ADMIN_PASSWORD,
    }.items():
        monkeypatch.setenv(key, value)
    reset_settings_cache()
    asyncio.run(session_module.dispose_engine())
    try:
        yield _Database(dsn=test_dsn, seed_dir=tmp_path / "seed")
    finally:
        asyncio.run(session_module.dispose_engine())
        monkeypatch.undo()
        reset_settings_cache()
        asyncio.run(
            _admin_statement(
                maintenance_dsn, f'DROP DATABASE IF EXISTS "{database_name}" WITH (FORCE)'
            )
        )


def _seed(database: _Database) -> int:
    """Run ``python -m app.cli seed --seed-dir <tmp>`` and return the exit code."""
    return cli.main(["seed", "--seed-dir", str(database.seed_dir)])


def _files(database: _Database) -> dict[str, str]:
    """Return every seed-volume file's content, keyed by file name."""
    return {
        path.name: path.read_text(encoding="utf-8")
        for path in sorted(database.seed_dir.iterdir())
        if path.is_file()
    }


class _UniqueViolation(Exception):
    """A driver error carrying PostgreSQL's unique_violation SQLSTATE (23505)."""

    pgcode = "23505"


class _CheckViolation(Exception):
    """A driver error carrying PostgreSQL's check_violation SQLSTATE (23514)."""

    pgcode = "23514"


def _integrity_error(orig: Exception) -> sa.exc.IntegrityError:
    """Build the integrity error SQLAlchemy raises for one failing statement."""
    return sa.exc.IntegrityError("INSERT INTO users", {}, orig)


# ---------------------------------------------------------------------------------- seed


def test_seed_creates_the_reference_data_and_is_idempotent(
    database: _Database, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _seed(database) == 0
    first_output = capsys.readouterr()

    snapshot = _read(database)
    assert len(snapshot.users) == 1
    email, role, active, digest = snapshot.users[0]
    assert (email, role, active) == (_ADMIN_EMAIL, "admin", True)
    assert verify_password(_ADMIN_PASSWORD, digest)

    assert [row[1] for row in snapshot.hosts] == list(cli.SIMULATED_HOST_NAMES)
    for host_id, _, status, interval in snapshot.hosts:
        assert ULID_PATTERN.fullmatch(host_id)
        assert status == "pending"
        assert interval == 30
    assert len(snapshot.tokens) == 3
    assert {row[0] for row in snapshot.tokens} == {row[0] for row in snapshot.hosts}
    assert snapshot.rules == _EXPECTED_RULES
    assert len(snapshot.checks) == 3
    for host_id, kind, target, port, path, interval in snapshot.checks:
        assert host_id in {row[0] for row in snapshot.hosts}
        assert (kind, target, port, path, interval) == ("http", "127.0.0.1", 8080, "/health", 60)
    assert len(snapshot.targets) == 3
    for (
        host_id,
        repo_path,
        remote,
        branch,
        service_kind,
        service_name,
        compose_file,
    ) in snapshot.targets:
        assert host_id in {row[0] for row in snapshot.hosts}
        assert (repo_path, remote, branch, service_kind, service_name, compose_file) == (
            "/srv/app",
            "origin",
            "main",
            "compose",
            "demo",
            "/srv/app/docker-compose.yml",
        )

    # Six log sources, two per host, numbered 1..6 in host order with app before access:
    # deploy/simhost/entrypoint.sh renders exactly this table into each simulated host's
    # agent configuration, and deploy/simhost/agent.yaml follows the same two paths.
    host_ids = {name: host_id for host_id, name, _, _ in snapshot.hosts}
    assert snapshot.log_sources == tuple(
        (
            index,
            host_ids[name],
            source_name,
            f"/var/log/fleetview/{source_name}.log",
            "/var/log/fleetview",
            True,
        )
        for index, (name, source_name) in enumerate(
            [
                (name, source_name)
                for name in cli.SIMULATED_HOST_NAMES
                for source_name in ("app", "access")
            ],
            start=1,
        )
    )

    # The seed volume holds one host id and one agent token per host, and each token
    # verifies against the digest the database stored for that host.
    token_files = {
        name: (database.seed_dir / f"{name}.token").read_text(encoding="utf-8")
        for _, name, _, _ in snapshot.hosts
    }
    token_paths = {name: database.seed_dir / f"{name}.token" for _, name, _, _ in snapshot.hosts}
    digests = {row[0]: row[1] for row in snapshot.tokens}
    for host_id, name, _, _ in snapshot.hosts:
        assert (database.seed_dir / f"{name}.host_id").read_text(encoding="utf-8") == f"{host_id}\n"
        raw = token_files[name]
        assert raw.endswith("\n") and raw.count("\n") == 1
        token = raw.rstrip("\n")
        assert token != ""
        assert stat.S_IMODE(token_paths[name].stat().st_mode) == 0o600
        row = next(row for row in snapshot.tokens if row[0] == host_id)
        assert row[2] == token[-4:]
        assert row[3] is None
        assert verify_agent_token(token, digests[host_id], pepper=_PEPPER)

    # The summary names what it created and never prints a credential.
    printed = first_output.out + first_output.err
    for name in cli.SIMULATED_HOST_NAMES:
        assert f"created host {name}" in printed
        for source_name in ("app", "access"):
            assert (
                f"created the {source_name} log source "
                f"/var/log/fleetview/{source_name}.log for host {name}"
            ) in printed
    assert "seed summary:" in printed
    assert "administrators created=1 kept=0" in printed
    assert "hosts created=3 kept=0" in printed
    assert "alert rules created=5 kept=0" in printed
    assert "service checks created=3 kept=0" in printed
    assert "deployment targets created=3 kept=0" in printed
    assert "log sources created=6 kept=0" in printed
    assert _ADMIN_PASSWORD not in printed
    assert _PEPPER not in printed
    assert "$argon2id$" not in printed
    for raw in token_files.values():
        assert raw.rstrip("\n") not in printed

    files_before = _files(database)
    # The second run creates nothing: same rows, same ids, same digests, same files.
    assert _seed(database) == 0
    second_output = capsys.readouterr()
    assert _read(database) == snapshot
    assert _files(database) == files_before
    assert "hosts created=0 kept=3" in second_output.out
    assert "agent tokens reissued=0" in second_output.out
    assert "alert rules created=0 kept=5" in second_output.out
    assert "service checks created=0 kept=3" in second_output.out
    assert "deployment targets created=0 kept=3" in second_output.out
    assert "log sources created=0 kept=6" in second_output.out
    assert "created host" not in second_output.out
    assert "created the app log source" not in second_output.out
    assert "created the access log source" not in second_output.out


@pytest.mark.parametrize("damage", ["token-file-missing", "token-file-mismatch", "token-revoked"])
def test_seed_repairs_an_unusable_agent_credential(
    database: _Database,
    damage: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert _seed(database) == 0
    capsys.readouterr()
    before = _read(database)
    host_id, host_name, _, _ = before.hosts[0]
    assert host_name == "sim-host-a"
    old_hash = next(row[1] for row in before.tokens if row[0] == host_id)
    token_path = database.seed_dir / f"{host_name}.token"
    old_token = token_path.read_text(encoding="utf-8").rstrip("\n")
    host_id_path = database.seed_dir / f"{host_name}.host_id"
    if damage == "token-file-missing":
        token_path.unlink()
    elif damage == "token-file-mismatch":
        token_path.write_text("stale-token-value\n", encoding="utf-8")
    else:
        _write(
            database,
            sa.update(HostToken)
            .where(HostToken.host_id == host_id)
            .values(revoked_at=sa.func.now()),
        )
        _write(
            database,
            sa.update(Host).where(Host.id == host_id).values(status="auth_failed"),
        )

    assert _seed(database) == 0
    output = capsys.readouterr().out
    after = _read(database)
    row = next(row for row in after.tokens if row[0] == host_id)
    assert row[1] != old_hash
    assert row[3] is None
    raw = token_path.read_text(encoding="utf-8")
    assert raw.endswith("\n") and raw.count("\n") == 1
    new_token = raw.rstrip("\n")
    assert new_token != old_token
    assert row[2] == new_token[-4:]
    assert stat.S_IMODE(token_path.stat().st_mode) == 0o600
    assert verify_agent_token(new_token, row[1], pepper=_PEPPER)
    assert not verify_agent_token(old_token, row[1], pepper=_PEPPER)
    # The host keeps its id, its id file and a usable pending status; its siblings keep
    # their digests untouched.
    assert [snapshot_host[0] for snapshot_host in after.hosts] == [
        snapshot_host[0] for snapshot_host in before.hosts
    ]
    assert host_id_path.read_text(encoding="utf-8") == f"{host_id}\n"
    assert {name: status for _, name, status, _ in after.hosts}[host_name] == "pending"
    assert "agent tokens reissued=1" in output
    for before_row in before.tokens:
        if before_row[0] != host_id:
            assert next(row for row in after.tokens if row[0] == before_row[0]) == before_row
    if damage == "token-revoked":
        assert f"host {host_name} was auth_failed: returned to pending" in output


def test_seed_repeats_its_pass_after_a_unique_violation(
    database: _Database,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A collision with another writer on a natural key is a retry, not a failure.

    Two seed runs at once — or the liveness sweep creating the system-owned host-down rule
    while the seed does — both read a row as absent and then insert it, so the second
    insert fails on the unique constraint. The whole pass is one transaction, so nothing of
    this run reached the database and the pass is repeated, keeping what the other writer
    committed.
    """
    original = cli._seed_administrator
    attempts: list[int] = []

    async def _collide_once(session: AsyncSession, settings: object, summary: object) -> None:
        attempts.append(1)
        if len(attempts) == 1:
            raise _integrity_error(_UniqueViolation())
        await original(session, settings, summary)  # type: ignore[arg-type]

    monkeypatch.setattr(cli, "_seed_administrator", _collide_once)
    with caplog.at_level(logging.WARNING, logger="app.cli"):
        assert _seed(database) == 0
    assert len(attempts) == 2
    assert "collided with a concurrent writer" in caplog.text
    output = capsys.readouterr().out
    # The summary describes the pass that committed, not the one that was rolled back.
    assert "administrators created=1 kept=0" in output
    assert "hosts created=3 kept=0" in output
    assert "log sources created=6 kept=0" in output
    snapshot = _read(database)
    assert len(snapshot.users) == 1
    assert [row[1] for row in snapshot.hosts] == list(cli.SIMULATED_HOST_NAMES)
    assert len(snapshot.tokens) == 3
    assert len(snapshot.log_sources) == 6


def test_seed_reports_a_collision_that_does_not_clear(
    database: _Database,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A collision on both attempts exits non-zero and leaves nothing behind."""

    async def _always_collide(session: AsyncSession, settings: object, summary: object) -> None:
        raise _integrity_error(_UniqueViolation())

    monkeypatch.setattr(cli, "_seed_administrator", _always_collide)
    assert _seed(database) == 1
    captured = capsys.readouterr()
    assert "run seed again" in captured.err
    assert "Traceback" not in captured.err
    snapshot = _read(database)
    assert snapshot.users == ()
    assert snapshot.hosts == ()
    assert snapshot.rules == ()


def test_seed_lets_a_non_unique_integrity_error_propagate(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A check the seed's own values break is a defect, never reported as a collision."""

    async def _violate_check(session: AsyncSession, settings: object, summary: object) -> None:
        raise _integrity_error(_CheckViolation())

    monkeypatch.setattr(cli, "_seed_administrator", _violate_check)
    with pytest.raises(sa.exc.IntegrityError):
        _seed(database)
    snapshot = _read(database)
    assert snapshot.users == ()
    assert snapshot.hosts == ()


def test_seed_skips_the_administrator_when_the_bootstrap_pair_is_unset(
    database: _Database,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.delenv("FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL", raising=False)
    monkeypatch.delenv("FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD", raising=False)
    reset_settings_cache()
    with caplog.at_level(logging.WARNING, logger="app.cli"):
        assert _seed(database) == 0
    assert "skipping the bootstrap administrator" in caplog.text
    output = capsys.readouterr().out
    assert "skipped the bootstrap administrator" in output
    snapshot = _read(database)
    assert snapshot.users == ()
    assert len(snapshot.hosts) == 3
    assert len(snapshot.tokens) == 3
    assert snapshot.rules == _EXPECTED_RULES
    assert len(snapshot.checks) == 3
    assert len(snapshot.targets) == 3
    assert len(snapshot.log_sources) == 6


def test_seed_leaves_an_existing_administrator_untouched(
    database: _Database, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _seed(database) == 0
    capsys.readouterr()
    changed_hash = hash_password("another-admin-password")
    _write(
        database,
        sa.update(User)
        .where(User.email == _ADMIN_EMAIL)
        .values(role="operator", password_hash=changed_hash),
    )
    assert _seed(database) == 0
    output = capsys.readouterr().out
    assert "already exists: left unchanged" in output
    assert "administrators created=0 kept=1" in output
    assert _read(database).users == ((_ADMIN_EMAIL, "operator", True, changed_hash),)


def test_seed_leaves_an_existing_log_source_untouched(
    database: _Database, capsys: pytest.CaptureFixture[str]
) -> None:
    """A log source an administrator repathed or disabled is kept, never duplicated.

    ``log_sources`` is unique on ``(host_id, name)``, so the seed matches a host's sources
    on that pair: a row the administrator changed is left exactly as they made it rather
    than duplicated or reverted, and the run counts it as kept.
    """
    assert _seed(database) == 0
    capsys.readouterr()
    host_id, host_name, _, _ = _read(database).hosts[0]
    assert host_name == "sim-host-a"
    _write(
        database,
        sa.update(LogSource)
        .where(LogSource.host_id == host_id, LogSource.name == "app")
        .values(path="/var/log/fleetview/renamed.log", enabled=False),
    )
    edited = _read(database)
    edited_rows = [row for row in edited.log_sources if row[1] == host_id]
    assert [(row[2], row[3], row[4], row[5]) for row in edited_rows] == [
        ("app", "/var/log/fleetview/renamed.log", "/var/log/fleetview", False),
        ("access", "/var/log/fleetview/access.log", "/var/log/fleetview", True),
    ]

    assert _seed(database) == 0
    output = capsys.readouterr().out
    assert "log sources created=0 kept=6" in output
    assert "created the app log source" not in output
    # No row added, none renumbered and none rewritten back to the seeded values.
    assert _read(database) == edited
    assert [row[0] for row in edited.log_sources] == [1, 2, 3, 4, 5, 6]


def test_seed_fails_cleanly_when_the_seed_directory_cannot_be_written(
    database: _Database, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    blocker = tmp_path / "not-a-directory"
    blocker.write_text("blocking file\n", encoding="utf-8")
    unwritable = blocker / "seed"
    assert cli.main(["seed", "--seed-dir", str(unwritable)]) == 1
    captured = capsys.readouterr()
    assert str(unwritable) in captured.err
    assert "cannot be created" in captured.err
    snapshot = _read(database)
    assert snapshot.users == ()
    assert snapshot.hosts == ()
    assert snapshot.rules == ()
    assert snapshot.log_sources == ()


# --------------------------------------------------------------------------- create-user


def test_create_user_creates_an_account_and_refuses_a_duplicate(
    database: _Database, capsys: pytest.CaptureFixture[str]
) -> None:
    assert (
        cli.main(
            [
                "create-user",
                "--email",
                "ops@fleetview.local",
                "--role",
                "operator",
                "--password",
                _USER_PASSWORD,
            ]
        )
        == 0
    )
    captured = capsys.readouterr()
    assert "ops@fleetview.local" in captured.out
    assert "operator" in captured.out
    assert _USER_PASSWORD not in captured.out + captured.err
    snapshot = _read(database)
    assert len(snapshot.users) == 1
    email, role, active, digest = snapshot.users[0]
    assert (email, role, active) == ("ops@fleetview.local", "operator", True)
    assert verify_password(_USER_PASSWORD, digest)

    # A duplicate address differing only in case is refused and adds no row.
    assert (
        cli.main(
            [
                "create-user",
                "--email",
                "OPS@Fleetview.Local",
                "--role",
                "admin",
                "--password",
                _USER_PASSWORD,
            ]
        )
        == 1
    )
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "already exists" in captured.err
    assert _USER_PASSWORD not in captured.err
    assert _read(database).users == snapshot.users


def test_create_user_defaults_to_viewer_and_reads_the_password_from_stdin(
    database: _Database,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(sys, "stdin", io.StringIO(_STDIN_PASSWORD + "\n"))
    assert cli.main(["create-user", "--email", "viewer@fleetview.local"]) == 0
    captured = capsys.readouterr()
    assert "viewer@fleetview.local" in captured.out
    assert "viewer" in captured.out
    assert _STDIN_PASSWORD not in captured.out + captured.err
    assert len(_read(database).users) == 1
    email, role, active, digest = _read(database).users[0]
    assert (email, role, active) == ("viewer@fleetview.local", "viewer", True)
    assert verify_password(_STDIN_PASSWORD, digest)


# -------------------------------------------------------------------------- rotate-token


def test_rotate_token_replaces_the_digest_and_prints_only_the_new_token(
    database: _Database, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _seed(database) == 0
    capsys.readouterr()
    before = _read(database)
    host_id, host_name, _, _ = before.hosts[0]
    old_hash = next(row[1] for row in before.tokens if row[0] == host_id)
    old_token = (database.seed_dir / f"{host_name}.token").read_text(encoding="utf-8").rstrip("\n")

    assert cli.main(["rotate-token", host_name]) == 0
    captured = capsys.readouterr()
    lines = captured.out.splitlines()
    assert len(lines) == 1
    new_token = lines[0]
    assert new_token != ""
    assert " " not in new_token
    assert host_name in captured.err
    assert new_token not in captured.err

    after = _read(database)
    row = next(row for row in after.tokens if row[0] == host_id)
    assert row[1] != old_hash
    assert row[2] == new_token[-4:]
    assert row[3] is None
    assert verify_agent_token(new_token, row[1], pepper=_PEPPER)
    assert not verify_agent_token(old_token, row[1], pepper=_PEPPER)
    # Rotation rewrote only the credential: hosts and configuration are untouched.
    assert after.hosts == before.hosts
    assert after.users == before.users
    assert after.rules == before.rules


def test_rotate_token_rewrites_the_seed_volume_token_file(
    database: _Database, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """``--seed-dir`` writes the new plaintext where a simulated host reads it.

    A simulated host takes its credential from the seed volume, so a rotation that left the
    file alone would hand the host a token the database no longer accepts. The file is
    written mode 0600, as the seed writes it, and the printed token is the one it holds.
    """
    assert _seed(database) == 0
    capsys.readouterr()
    before = _read(database)
    host_id, host_name, _, _ = before.hosts[0]
    volume = tmp_path / "volume"
    volume.mkdir()

    assert cli.main(["rotate-token", host_name, "--seed-dir", str(volume)]) == 0
    captured = capsys.readouterr()
    lines = captured.out.splitlines()
    assert len(lines) == 1
    new_token = lines[0]
    token_path = volume / f"{host_name}.token"
    assert token_path.read_text(encoding="utf-8") == f"{new_token}\n"
    assert stat.S_IMODE(token_path.stat().st_mode) == 0o600
    assert str(token_path) in captured.err
    assert new_token not in captured.err
    row = next(row for row in _read(database).tokens if row[0] == host_id)
    assert verify_agent_token(new_token, row[1], pepper=_PEPPER)
    # Only the token file is written: the host id the volume already holds is unchanged.
    assert [path.name for path in sorted(volume.iterdir())] == [token_path.name]


def test_rotate_token_refuses_a_missing_seed_directory(
    database: _Database, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A seed directory that does not exist is refused before anything is rotated."""
    assert _seed(database) == 0
    capsys.readouterr()
    before = _read(database)
    _, host_name, _, _ = before.hosts[0]
    missing = tmp_path / "absent"

    assert cli.main(["rotate-token", host_name, "--seed-dir", str(missing)]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert str(missing) in captured.err
    assert not missing.exists()
    assert _read(database) == before


def test_rotate_token_accepts_a_host_id_and_upserts_a_missing_token_row(
    database: _Database, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _seed(database) == 0
    capsys.readouterr()
    before = _read(database)
    host_id, host_name, _, _ = before.hosts[1]
    assert host_name == "sim-host-b"
    _write(database, sa.delete(HostToken).where(HostToken.host_id == host_id))

    assert cli.main(["rotate-token", host_id]) == 0
    captured = capsys.readouterr()
    lines = captured.out.splitlines()
    assert len(lines) == 1
    token = lines[0]
    assert host_name in captured.err
    after = _read(database)
    assert len(after.tokens) == 3
    row = next(row for row in after.tokens if row[0] == host_id)
    assert row[1] != ""
    assert row[2] == token[-4:]
    assert row[3] is None
    assert verify_agent_token(token, row[1], pepper=_PEPPER)


def test_rotate_token_refuses_an_unknown_host(
    database: _Database, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _seed(database) == 0
    capsys.readouterr()
    before = _read(database)
    assert cli.main(["rotate-token", "no-such-host"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "no host" in captured.err
    assert _read(database) == before


@pytest.mark.parametrize(
    ("status", "expected_status"),
    [("auth_failed", "pending"), ("disabled", "disabled")],
)
def test_rotate_token_lifts_auth_failed_and_leaves_other_statuses(
    database: _Database,
    status: str,
    expected_status: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert _seed(database) == 0
    capsys.readouterr()
    before = _read(database)
    host_id, host_name, _, _ = before.hosts[0]
    _write(database, sa.update(Host).where(Host.id == host_id).values(status=status))

    assert cli.main(["rotate-token", host_name]) == 0
    captured = capsys.readouterr()
    lines = captured.out.splitlines()
    assert len(lines) == 1
    assert host_name in captured.err
    assert lines[0] not in captured.err

    after = _read(database)
    statuses = {name: host_status for _, name, host_status, _ in after.hosts}
    before_statuses = {name: host_status for _, name, host_status, _ in before.hosts}
    assert statuses.pop(host_name) == expected_status
    before_statuses.pop(host_name)
    assert statuses == before_statuses
    row = next(row for row in after.tokens if row[0] == host_id)
    assert row[1] != ""
    assert row[2] == lines[0][-4:]
    assert row[3] is None
    assert verify_agent_token(lines[0], row[1], pepper=_PEPPER)
