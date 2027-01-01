"""Integration tests for ``app.cli``: seed, create-user and rotate-token on PostgreSQL.

``python -m app.cli seed`` is the compose seed job's entrypoint (plan 0.4.1, 0.10.1), and
what it must produce cannot be proved without a real PostgreSQL: the unique constraints on
``hosts.name``, ``host_tokens.host_id`` and ``alert_rules.name``, the JSONB
``channel_config`` column, the text-array ``channels`` column and the ULID check on
``hosts.id`` are all the database's. Every test therefore runs the CLI's own ``main``
against the migrated test schema of ``tests/conftest.py``, truncated around every test; the
CLI is pointed at it through ``FLEETVIEW_DATABASE_URL`` and the rest of the settings it
reads, and each run goes through the real settings load and the real engine.

What is asserted here:

* One seed run creates exactly the bootstrap administrator, three hosts named the
  fixture names, three host tokens, the five alert rules — the four default operator
  rules plus the system-owned host-down rule the liveness sweep opens — with their exact
  thresholds, three service checks, three deployment targets and six log sources — ids
  1..6 in host order (sim-host-a: app 1, access 2; sim-host-b: 3, 4; sim-host-c: 5, 6) on
  a fresh database — plus the three seed-volume files per host: the token file at mode
  0600 whose token verifies against the stored digest, the host id file, and the row-id
  file at mode 0644 naming that host's own ``log_sources.id`` values and
  ``deployment_targets.id``, which is what deploy/simhost/entrypoint.sh renders into the
  agent's configuration.
* A second run creates nothing and changes nothing: same ids, same token digests, same
  row counts, same files.
* An unusable agent credential — a missing token file, a stale token file or a revoked
  token row — is reissued on the next run, the file is rewritten, and a host left
  ``auth_failed`` returns to ``pending``.
* Rows created before the seed shift the identity ids the seeded rows receive, and each
  simulated host's row-id file still carries its own rows' ids rather than a fixed
  numbering; a stale row-id file is rewritten with the ids the database holds.
* The administrator pair unset skips the administrator with a warning and still exits 0;
  an existing administrator is left untouched whatever its role or password digest.
* ``create-user`` creates an account (role defaulting to viewer, password read from a
  non-interactive stdin), refuses a duplicate address and echoes no password.
* ``rotate-token`` accepts a host name or ULID id, replaces the digest, upserts a missing
  token row, refuses an unknown host, prints the new plaintext token alone on stdout, and
  lifts a host left ``auth_failed`` back to ``pending`` while every other status stands.
* An unwritable seed directory fails cleanly, non-zero, before any row is inserted.

The harness is the shared one in ``tests/conftest.py``: the schema is the one the Alembic
migrations build and it is truncated before every test, and conftest's session environment
supplies the configuration the CLI's settings load validates. Each test sets the bootstrap
administrator pair, the signing key and the token pepper, clears the settings cache and
restores the process-global logging state on both sides, so no test depends on another's
order or on the host environment.
"""

from __future__ import annotations

import asyncio
import io
import logging
import re
import stat
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

import app.cli as cli
import app.settings as settings_module
from app.db.models import (
    AlertRule,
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

# A host id is a 26-character uppercase Crockford ULID (app.schemas.common.new_ulid).
ULID_PATTERN = re.compile(r"^[0-9A-HJKMNP-TV-Z]{26}$")

# The ULID of the host a test creates before the seed runs, so the seeded log sources and
# deployment targets do not receive the ids a fresh database would hand them.
_PREEXISTING_HOST_ID = "01J9Z6PRE3XSTH0STA00000000"

# Credential-shaped values are assembled at run time so no literal secret sits in this
# file; these are test values for one test run, never deployed secrets.
_JWT_SECRET = "cli-seed-" + "jwt-" + "x" * 32
_PEPPER = "cli-seed-" + "pepper-" + "x" * 32
_ADMIN_EMAIL = "admin@fleetview.local"
_ADMIN_PASSWORD = "cli-seed-" + "admin-pw"
_USER_PASSWORD = "cli-seed-" + "user-pw"
_STDIN_PASSWORD = "cli-seed-" + "stdin-pw"
_FILE_PASSWORD = "cli-seed-" + "file-pw"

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


# ------------------------------------------------------------------------------- harness


@dataclass
class _Database:
    """The test schema's DSN and the seed volume one test's CLI runs against."""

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
    targets: tuple[tuple[int, str, str, str, str, str, str, str | None], ...]
    log_sources: tuple[tuple[int, str, str, str, str, bool], ...]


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
                    row.id,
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


def _expected_ids_file(snapshot: _Snapshot, host_id: str) -> str:
    """Return the row-id file a host's entrypoint reads, built from the rows in the database.

    The three ``key=value`` lines are written out literally here rather than rendered by
    ``app.cli``'s own helper, so the assertion compares what the seed published with what
    the database holds for that host: its own two ``log_sources.id`` values, app before
    access, and its own ``deployment_targets.id``.
    """
    source_ids = {row[2]: row[0] for row in snapshot.log_sources if row[1] == host_id}
    target_id = next(row[0] for row in snapshot.targets if row[1] == host_id)
    return (
        f"log_source_app_id={source_ids['app']}\n"
        f"log_source_access_id={source_ids['access']}\n"
        f"deployment_target_id={target_id}\n"
    )


@pytest.fixture(autouse=True)
def _restore_logging_state() -> Iterator[None]:
    """Put back the process-global logging state ``cli.main`` changes.

    Every command that reaches configuration calls ``app.settings.install_log_redaction``
    through ``cli._load_settings``, and that call installs a redacting log-record factory
    for the whole process and attaches its ``RedactionFilter`` to the root logger, to the
    loggers in ``app.settings._REDACTED_LOGGER_NAMES`` and to the handlers they hold.
    ``reset_singletons`` in ``tests/conftest.py`` puts the interpreter's log-record
    factory back around every test, but it does not undo the rest — the loggers' handlers,
    filters, level and propagation stay as the CLI left them, and so do the handlers' own
    filter lists. This fixture snapshots all of those on the way in and restores them on
    the way out, so no change outlives the test that caused it and the suite does not
    depend on file order (plan 0.14.2); the snapshot mirrors the one
    ``tests/unit/test_settings_redaction.py`` takes for its module. Restoring the factory
    here is hygiene rather than protection against recursion: ``install_log_redaction``
    builds a fresh closure around the factory it finds on each install, and that closure
    calls its own delegate, so the chain ends at the interpreter's factory and can never
    call itself.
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
def database(
    db_session: AsyncSession,
    test_database_url: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[_Database]:
    """The migrated test schema, a seed volume and the environment the CLI reads.

    The schema is the one the Alembic migrations build and ``db_session`` puts it and its
    truncation in this fixture's closure, so every CLI test starts from empty tables. The
    CLI loads its own settings from the process environment and opens its own engine, so the
    keys it depends on are set here: the DSN of that schema, the signing key and token
    pepper the assertions verify against, and the bootstrap administrator pair the seed
    creates. The settings cache is cleared on both sides so no test inherits either state.
    """
    del db_session
    monkeypatch.setenv("FLEETVIEW_DATABASE_URL", test_database_url)
    monkeypatch.setenv("FLEETVIEW_JWT_SECRET", _JWT_SECRET)
    monkeypatch.setenv("FLEETVIEW_AGENT_TOKEN_PEPPER", _PEPPER)
    monkeypatch.setenv("FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL", _ADMIN_EMAIL)
    monkeypatch.setenv("FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD", _ADMIN_PASSWORD)
    reset_settings_cache()
    try:
        yield _Database(dsn=test_database_url, seed_dir=tmp_path / "seed")
    finally:
        monkeypatch.undo()
        reset_settings_cache()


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
        target_id,
        host_id,
        repo_path,
        remote,
        branch,
        service_kind,
        service_name,
        compose_file,
    ) in snapshot.targets:
        assert host_id in {row[0] for row in snapshot.hosts}
        assert target_id >= 1
        assert (repo_path, remote, branch, service_kind, service_name, compose_file) == (
            "/srv/app",
            "origin",
            "main",
            "compose",
            "demo",
            "/srv/app/docker-compose.yml",
        )

    # Six log sources, two per host, numbered 1..6 in host order with app before access on a
    # fresh database: the ids are PostgreSQL's to assign, so each host's row-id file below
    # carries the ids its own rows hold for deploy/simhost/entrypoint.sh to render, and
    # deploy/simhost/agent.yaml follows the same two paths.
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

    # The seed volume holds one host id, one agent token and one row-id file per host: each
    # token verifies against the digest the database stored for that host, and each row-id
    # file names the log_sources.id values and deployment_targets.id that host's own rows
    # hold, which deploy/simhost/entrypoint.sh renders into the agent configuration.
    token_files = {
        name: (database.seed_dir / f"{name}.token").read_text(encoding="utf-8")
        for _, name, _, _ in snapshot.hosts
    }
    token_paths = {name: database.seed_dir / f"{name}.token" for _, name, _, _ in snapshot.hosts}
    digests = {row[0]: row[1] for row in snapshot.tokens}
    for host_id, name, _, _ in snapshot.hosts:
        assert (database.seed_dir / f"{name}.host_id").read_text(encoding="utf-8") == f"{host_id}\n"
        row_ids_path = database.seed_dir / f"{name}.ids"
        assert row_ids_path.read_text(encoding="utf-8") == _expected_ids_file(snapshot, host_id)
        assert stat.S_IMODE(row_ids_path.stat().st_mode) == 0o644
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
    # The administrator is named by role only: ``users.email`` is personal data and the
    # seed job's console output is the seed container's log.
    assert "created the administrator account (role admin)" in printed
    assert _ADMIN_EMAIL not in printed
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
    assert "administrator account (role operator) already exists: left unchanged" in output
    assert "administrators created=0 kept=1" in output
    assert _ADMIN_EMAIL not in output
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


def test_seed_publishes_each_hosts_own_row_ids_whatever_earlier_rows_exist(
    database: _Database, capsys: pytest.CaptureFixture[str]
) -> None:
    """Rows created before the seed shift the ids, and each host still renders its own.

    ``log_sources.id`` and ``deployment_targets.id`` are PostgreSQL identity columns, so a
    host with a log source and a deployment target created before the seed — one added in
    the dashboard, say — moves every id the seed's own inserts receive. The ids are
    published into the seed volume's ``<host-name>.ids`` file, which is what
    deploy/simhost/entrypoint.sh parses into the agent configuration, so each simulated
    host names the rows the database holds for it alone rather than a fixed numbering.
    """
    _write(
        database,
        sa.insert(Host).values(id=_PREEXISTING_HOST_ID, name="preexisting-host"),
    )
    _write(
        database,
        sa.insert(LogSource).values(
            host_id=_PREEXISTING_HOST_ID,
            name="early",
            path="/var/log/early.log",
            allowed_root="/var/log",
            enabled=True,
        ),
    )
    _write(
        database,
        sa.insert(DeploymentTarget).values(
            host_id=_PREEXISTING_HOST_ID,
            repo_path="/srv/early",
            remote="origin",
            branch="main",
            service_kind="compose",
            service_name="early",
        ),
    )
    assert ULID_PATTERN.fullmatch(_PREEXISTING_HOST_ID)

    assert _seed(database) == 0
    capsys.readouterr()
    snapshot = _read(database)

    # The pre-existing rows took ids 1, so every seeded row's id is shifted off the numbering
    # a fresh database hands out, and each simulated host still names its own rows.
    early_source = next(row for row in snapshot.log_sources if row[1] == _PREEXISTING_HOST_ID)
    early_target = next(row for row in snapshot.targets if row[1] == _PREEXISTING_HOST_ID)
    assert (early_source[0], early_target[0]) == (1, 1)
    host_ids = {name: host_id for host_id, name, _, _ in snapshot.hosts}
    for name in cli.SIMULATED_HOST_NAMES:
        host_id = host_ids[name]
        source_ids = {row[2]: row[0] for row in snapshot.log_sources if row[1] == host_id}
        target_id = next(row[0] for row in snapshot.targets if row[1] == host_id)
        assert source_ids["app"] > early_source[0]
        assert source_ids["access"] > early_source[0]
        assert source_ids["app"] != source_ids["access"]
        assert target_id > early_target[0]
        assert (database.seed_dir / f"{name}.ids").read_text(encoding="utf-8") == (
            _expected_ids_file(snapshot, host_id)
        )


def test_seed_rewrites_a_stale_row_ids_file(
    database: _Database, capsys: pytest.CaptureFixture[str]
) -> None:
    """A row-id file that does not match the database is rewritten from the rows themselves.

    A seed volume restored beside a database whose identity sequences moved on, or a
    truncated file, would otherwise leave the agent naming rows that are not its own — the
    backend refuses such a log batch with 404 — so the next seed run rewrites the file the
    way it rewrites a mismatched host id file.
    """
    assert _seed(database) == 0
    capsys.readouterr()
    snapshot = _read(database)
    host_ids = {name: host_id for host_id, name, _, _ in snapshot.hosts}
    stale_path = database.seed_dir / "sim-host-b.ids"
    stale_path.write_text(
        "log_source_app_id=1\nlog_source_access_id=2\ndeployment_target_id=1\n",
        encoding="utf-8",
    )
    missing_path = database.seed_dir / "sim-host-c.ids"
    missing_path.unlink()

    assert _seed(database) == 0
    capsys.readouterr()
    assert _read(database) == snapshot
    for name in ("sim-host-b", "sim-host-c"):
        path = database.seed_dir / f"{name}.ids"
        assert path.read_text(encoding="utf-8") == _expected_ids_file(snapshot, host_ids[name])
        assert stat.S_IMODE(path.stat().st_mode) == 0o644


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
    database: _Database,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(sys, "stdin", io.StringIO(_USER_PASSWORD + "\n"))
    assert (
        cli.main(
            [
                "create-user",
                "--email",
                "ops@fleetview.local",
                "--role",
                "operator",
                "--password",
                "-",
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
    monkeypatch.setattr(sys, "stdin", io.StringIO(_USER_PASSWORD + "\n"))
    assert (
        cli.main(
            [
                "create-user",
                "--email",
                "OPS@Fleetview.Local",
                "--role",
                "admin",
                "--password",
                "-",
            ]
        )
        == 1
    )
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "already exists" in captured.err
    assert _USER_PASSWORD not in captured.err
    assert _read(database).users == snapshot.users


def test_create_user_reads_the_password_from_a_file(
    database: _Database, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """``--password @PATH`` provisions a password without putting it on argv."""
    secret = tmp_path / "viewer.pw"
    secret.write_text(_FILE_PASSWORD + "\n", encoding="utf-8")
    assert (
        cli.main(["create-user", "--email", "file@fleetview.local", "--password", f"@{secret}"])
        == 0
    )
    captured = capsys.readouterr()
    assert "file@fleetview.local" in captured.out
    assert _FILE_PASSWORD not in captured.out + captured.err
    email, role, active, digest = _read(database).users[0]
    assert (email, role, active) == ("file@fleetview.local", "viewer", True)
    assert verify_password(_FILE_PASSWORD, digest)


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
