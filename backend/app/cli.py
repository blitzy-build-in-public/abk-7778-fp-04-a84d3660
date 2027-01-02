"""The control-plane CLI: the four commands one process needs (plan 0.8.1, 0.8.2).

``python -m app.cli <command>`` is how the control plane is started and provisioned:

* ``serve`` runs ``app.main:app`` under uvicorn with the WebSocket keepalive the
  agent channel contract fixes (plan 0.7.3) and the log level the operator asks for.
* ``seed`` creates the reference data the composed stack cannot boot without
  (plan 0.4.4, 0.10.1): the bootstrap administrator from
  ``FLEETVIEW_BOOTSTRAP_ADMIN_*``, the three simulated hosts with their agent
  tokens, the four default alert rules plus the system-owned host-down rule the
  liveness sweep opens, one service check, one deployment target
  and the two log sources per host, and the three seed-volume files per host the
  simulated hosts render their identity from: the host id, the agent token and the
  control-plane row ids of that host's own log sources and deployment target. The
  compose seed job runs it on every ``make up``, so it is idempotent: a row that
  already exists is left untouched.
* ``create-user`` creates one local dashboard account. Its password comes from an
  interactive prompt, a non-interactive stdin or ``--password @PATH``; a literal password
  is never accepted as a command-line value, because argv is readable in the process
  table and in shell history for the life of the command.
* ``rotate-token`` replaces one host's agent token, prints the plaintext once and,
  given ``--seed-dir``, rewrites that host's token file in the seed volume.

Three invariants hold for every command:

* **Configuration comes only from :mod:`app.settings`** (plan 0.4.7, 0.14.1).
  Nothing here reads ``os.environ``; :func:`app.settings.get_settings` validates
  the whole environment and a malformed value is reported as one line naming the
  variable instead of a traceback inside a server lifespan.
* **No secret is printed** (plan 0.4.7). The bootstrap administrator's password,
  the agent-token pepper, the JWT secret, the database password and the SMTP and
  Slack credentials never reach stdout, stderr or a log record;
  :func:`app.settings.install_log_redaction` is armed as soon as the settings
  load. The one credential written to stdout is the plaintext token
  ``rotate-token`` exists to hand back, and ``seed`` writes its tokens only into
  the seed volume with mode ``0600``.
* **Importing this module does nothing.** No setting is read, no engine is built
  and no store is contacted until a command runs, which keeps ``import app.cli``
  valid inside an image build and in a unit test with no environment.

The database commands open their session with
:func:`app.db.session.session_scope` — which commits on a clean exit and rolls
back on an exception — and dispose the engine before the process exits, so a
one-shot run leaves no pooled connection behind.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import getpass
import ipaddress
import logging
import os
import sys
import tempfile
from collections.abc import Callable, Coroutine, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Final

import uvicorn
from pydantic import ValidationError
from sqlalchemy import func, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.agent_hub.protocol import PONG_TIMEOUT, SERVER_PING_INTERVAL
from app.db import session as db_session
from app.db.models import (
    AlertRule,
    DeploymentTarget,
    Host,
    HostStatus,
    HostToken,
    LogSource,
    ServiceCheck,
    User,
)
from app.schemas.alerts import (
    AlertComparison,
    AlertMetric,
    AlertRuleCreate,
    ChannelConfig,
)
from app.schemas.common import new_ulid
from app.schemas.deployments import DeploymentTargetCreate
from app.schemas.hosts import LogSourceCreate, ServiceCheckCreate
from app.schemas.users import ROLES, UserCreate
from app.security.passwords import hash_password
from app.security.tokens import MintedAgentToken, mint_agent_token, verify_agent_token
from app.services import alerting
from app.settings import Settings, get_settings, install_log_redaction, redact

__all__ = [
    "DEFAULT_ALERT_RULES",
    "DEFAULT_DEPLOYMENT_TARGET",
    "DEFAULT_LOG_SOURCES",
    "DEFAULT_SEED_DIR",
    "DEFAULT_SERVICE_CHECK",
    "SIMULATED_HOST_NAMES",
    "build_parser",
    "main",
]

logger = logging.getLogger(__name__)

# The ASGI application uvicorn imports by module path (plan 0.8.1). The string keeps
# `import app.cli` from importing the whole application graph and leaves the import to
# the server, exactly as `uvicorn app.main:app` does.
ASGI_APP: Final[str] = "app.main:app"

# Where the compose file mounts the seed volume (deploy/compose/docker-compose.yml). One
# file per host name and role: `<seed_dir>/<host>.host_id`, `<seed_dir>/<host>.token` and
# `<seed_dir>/<host>.ids`, the last naming the control-plane rows of that host's own log
# sources and deployment target.
DEFAULT_SEED_DIR: Final[str] = "/seed"
_HOST_ID_FILE_SUFFIX: Final[str] = ".host_id"
_AGENT_CREDENTIAL_SUFFIX: Final[str] = ".token"
_HOST_ROW_IDS_FILE_SUFFIX: Final[str] = ".ids"
# The credential file is private to its owner; the host id and row-id files name rows rather
# than grant access, so they are world-readable.
_HOST_ID_FILE_MODE: Final[int] = 0o644
_AGENT_CREDENTIAL_MODE: Final[int] = 0o600
_HOST_ROW_IDS_FILE_MODE: Final[int] = 0o644

# The three hosts the composed stack runs (plan 0.4.1, 0.10.1). fixtures/
# topology-expected.json matches host nodes by name and never states ULID ids, so these
# spellings are a fixture contract rather than a convenience.
SIMULATED_HOST_NAMES: Final[tuple[str, ...]] = ("sim-host-a", "sim-host-b", "sim-host-c")

# The agent's default report cadence, the hosts table's server default (plan 0.4.2).
_HOST_REPORT_INTERVAL_SECONDS: Final[int] = 30

# The seed is one transaction and another writer can win a natural key between this run's
# read and its insert, so a pass is attempted twice before the collision is reported.
_SEED_ATTEMPTS: Final[int] = 2
# PostgreSQL's unique_violation SQLSTATE: the only integrity error such a collision leaves.
_UNIQUE_VIOLATION: Final[str] = "23505"

# The serve defaults, overridable on the command line. The bind address is the IPv4
# unspecified address: every port the container publishes (plan 0.10.1 maps 8000) is
# forwarded to the container interface, so a server bound only to loopback inside the
# container would be unreachable from the host. It is written as the address object it
# is, so the deliberate container default is not read as an accidental exposure.
_DEFAULT_SERVE_HOST: Final[str] = str(ipaddress.IPv4Address(0))
_DEFAULT_SERVE_PORT: Final[int] = 8000

# The levels ``serve --log-level`` accepts and the standard-library level each selects.
# ``app.main.install_configured_logging`` only ever *raises* the root level to its own INFO
# floor, so a level chosen here before the server starts — ``debug`` in particular — is what
# the whole process logs at. uvicorn takes the name as it stands for its own loggers.
_SERVE_LOG_LEVELS: Final[dict[str, int]] = {
    "debug": logging.DEBUG,
    "info": logging.INFO,
    "warning": logging.WARNING,
    "error": logging.ERROR,
}
_DEFAULT_SERVE_LOG_LEVEL: Final[str] = "info"

# The defaults every seeded alert rule shares (plan 0.4.6): two consecutive breaches
# (about 60 s of sustained breach at the 30 s cadence), severity critical, both channels
# so the local stack exercises Mailpit and the Slack stub (plan 0.10.2 row 4), a repeat
# suppressed for an hour, and the recipient the email channel addresses.
_DEFAULT_CONSECUTIVE_BREACHES: Final[int] = 2
_DEFAULT_REPEAT_INTERVAL_SECONDS: Final[int] = 3600
_ALERT_RECIPIENT: Final[str] = "ops@fleetview.local"
_BOOTSTRAP_ADMIN_ROLE: Final[str] = "admin"

# ``create-user --password`` names a password *source* and never carries the password
# itself: a literal on argv is readable in the process table, in shell history and in every
# `ps` listing for the life of the command (CWE-214). ``-`` reads one line from stdin and
# ``@PATH`` reads the password from the file at PATH.
_CREDENTIAL_SOURCE_STDIN: Final[str] = "-"
_CREDENTIAL_SOURCE_FILE_PREFIX: Final[str] = "@"


class _CliError(Exception):
    """A failure the operator can fix, reported as one line on stderr.

    Raised for an unusable configuration, an unwritable seed directory, a duplicate
    email, an unknown host or a password mismatch — the cases where a traceback would
    tell the operator less than the sentence it wraps. Any other exception is a defect
    and is left to propagate.
    """


def _default_rule(
    name: str,
    *,
    metric: AlertMetric,
    comparison: AlertComparison,
    threshold: float | None,
    unit: str,
    target: str,
) -> AlertRuleCreate:
    """Build one of the four default rules through the API's own create contract.

    Validating the seeded definitions with :class:`AlertRuleCreate` is what keeps them
    inside the bounds the API enforces (plan 0.4.6, 0.7.2): the threshold range for the
    metric, ``absent`` only on ``process.present`` with a non-blank target, the
    recipients the email channel requires, the breach count and the repeat interval.
    """
    return AlertRuleCreate(
        name=name,
        metric=metric,
        comparison=comparison,
        threshold=threshold,
        unit=unit,
        target=target,
        consecutive_breaches=_DEFAULT_CONSECUTIVE_BREACHES,
        severity="critical",
        channels=["email", "slack"],
        channel_config=ChannelConfig(recipients=[_ALERT_RECIPIENT]),
        repeat_interval_seconds=_DEFAULT_REPEAT_INTERVAL_SECONDS,
        enabled=True,
    )


# The request's four checks as rules (plan 0.4.6). The rule-level `target` of the three
# metric rules is empty because the CPU and memory rules are host-level and the disk rule
# opens one instance per mount path; the process rule names the redis-server process the
# simulated hosts run. The alert channels are declared by the literal below, which is why
# the ChannelConfig carries a recipient list: an email rule with nobody to address is
# refused at save time.
DEFAULT_ALERT_RULES: Final[tuple[AlertRuleCreate, ...]] = (
    _default_rule(
        "CPU above 90%",
        metric="cpu.usage_total",
        comparison="gt",
        threshold=90.0,
        unit="%",
        target="",
    ),
    _default_rule(
        "Disk above 85%",
        metric="disk.used_percent",
        comparison="gt",
        threshold=85.0,
        unit="%",
        target="",
    ),
    _default_rule(
        "Memory above 95%",
        metric="mem.used_percent",
        comparison="gt",
        threshold=95.0,
        unit="%",
        target="",
    ),
    _default_rule(
        "Process not running",
        metric="process.present",
        comparison="absent",
        threshold=None,
        unit="",
        target="redis-server",
    ),
)

# One http health check per host against the nginx instance every simulated host runs on
# port 8080 (plan 0.10.1): deploy/simhost/nginx.conf answers `GET /health` for exactly
# this check. The 60 s cadence is the schema's default, stated here so the seeded row is
# readable in one place.
DEFAULT_SERVICE_CHECK: Final[ServiceCheckCreate] = ServiceCheckCreate(
    kind="http",
    target="127.0.0.1",
    port=8080,
    path="/health",
    interval_seconds=60,
)

# One deployment target per host, on the compose path (plan 0.4.3, 0.10.1): the simulated
# hosts have no systemd, deploy/simhost/seed-repo.sh builds the checkout at /srv/app with
# the bare remote /srv/git/demo.git and a compose service named `demo`, and a deploy
# restarts that service with `docker compose up -d --no-deps demo`.
DEFAULT_DEPLOYMENT_TARGET: Final[DeploymentTargetCreate] = DeploymentTargetCreate(
    repo_path="/srv/app",
    remote="origin",
    branch="main",
    service_kind="compose",
    service_name="demo",
    compose_file="/srv/app/docker-compose.yml",
)

# The two files each simulated host's `loggen.sh` writes and `logrotate` rotates
# (plan 0.10.1), in the order the agent configuration numbers them: deploy/simhost/agent.yaml
# follows the same two paths under the same single root, and deploy/simhost/entrypoint.sh
# renders the control-plane ids of these rows into it, so the seeded rows are what makes
# `POST /api/v1/agent/logs` accept the host's batches at all. The names are the source
# tokens fixtures/log-corpus.ndjson carries, so a searched line reports `app` or `access`.
# Each definition is validated through :class:`LogSourceCreate`, which judges the path
# against the root with the same allowlist the API applies.
DEFAULT_LOG_SOURCES: Final[tuple[LogSourceCreate, ...]] = (
    LogSourceCreate(
        name="app",
        path="/var/log/fleetview/app.log",
        allowed_root="/var/log/fleetview",
        enabled=True,
    ),
    LogSourceCreate(
        name="access",
        path="/var/log/fleetview/access.log",
        allowed_root="/var/log/fleetview",
        enabled=True,
    ),
)


@dataclass(slots=True)
class _SeedSummary:
    """What one seed run created, kept or reissued, and the lines to print.

    Counts and names only: a summary is stdout and must never carry a token, a hash or
    a password (plan 0.4.7).
    """

    admins_created: int = 0
    admins_kept: int = 0
    admin_skipped: bool = False
    hosts_created: int = 0
    hosts_kept: int = 0
    tokens_reissued: int = 0
    rules_created: int = 0
    rules_kept: int = 0
    checks_created: int = 0
    checks_kept: int = 0
    targets_created: int = 0
    targets_kept: int = 0
    log_sources_created: int = 0
    log_sources_kept: int = 0
    notes: list[str] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class _SeedFile:
    """One seed-volume file to write once the database transaction has committed."""

    path: Path
    content: str
    mode: int


# ---------------------------------------------------------------------------- parser


def _port_number(value: str) -> int:
    """Parse a TCP port for ``--port``, refusing anything outside 1-65535."""
    try:
        port = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"invalid port: {value}") from None
    if not 1 <= port <= 65535:
        raise argparse.ArgumentTypeError("port must be between 1 and 65535")
    return port


def build_parser() -> argparse.ArgumentParser:
    """Return the argument parser for the four commands (plan 0.8.1, 0.8.2).

    Built fresh on every call so a test can drive it without shared mutable state, and
    free of side effects: parsing ``--help`` reads no setting and opens no connection.
    """
    parser = argparse.ArgumentParser(
        prog="python -m app.cli",
        description=(
            "Fleetview control-plane commands: serve the API, seed the reference data, "
            "create a dashboard user and rotate a host's agent token."
        ),
    )
    commands = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")

    serve = commands.add_parser(
        "serve",
        help="run the ASGI application under uvicorn",
        description=(
            "Run app.main:app under uvicorn with the WebSocket keepalive the agent channel "
            "contract fixes (plan 0.7.3). Migrations are not run here: the image entrypoint "
            "runs `alembic upgrade head` before the server starts, and that is the only "
            "migration path."
        ),
    )
    serve.add_argument("--host", default=_DEFAULT_SERVE_HOST, help="interface to bind")
    serve.add_argument(
        "--port",
        type=_port_number,
        default=_DEFAULT_SERVE_PORT,
        help="TCP port to listen on",
    )
    serve.add_argument(
        "--log-level",
        choices=tuple(_SERVE_LOG_LEVELS),
        default=_DEFAULT_SERVE_LOG_LEVEL,
        help="level the server and the application's own records log at",
    )
    serve.set_defaults(handler=_serve_command)

    seed = commands.add_parser(
        "seed",
        help="create the bootstrap administrator, hosts, rules and host configuration",
        description=(
            "Idempotently create the reference data the composed stack needs and write each "
            "host's id and agent token into the seed volume."
        ),
    )
    seed.add_argument(
        "--seed-dir",
        default=DEFAULT_SEED_DIR,
        help="directory the host id and agent token files are written to",
    )
    seed.set_defaults(handler=_seed_command)

    create_user = commands.add_parser(
        "create-user",
        help="create one dashboard account",
        description="Create a local dashboard account with an argon2id password digest.",
    )
    create_user.add_argument("--email", required=True, help="account email address")
    create_user.add_argument("--role", choices=ROLES, default="viewer", help="dashboard role")
    create_user.add_argument(
        "--password",
        default=None,
        metavar="SOURCE",
        help=(
            "account password source (12 characters or more): '-' reads one line from stdin "
            "and '@PATH' reads the file at PATH, since a literal password on the command line "
            "would be visible in the process table and shell history; prompted for twice or "
            "read from a non-interactive stdin when omitted"
        ),
    )
    create_user.set_defaults(handler=_create_user_command)

    rotate = commands.add_parser(
        "rotate-token",
        help="mint a new agent token for one host and print it once",
        description=(
            "Replace a host's agent token digest and print the new plaintext token on "
            "stdout as a single line."
        ),
    )
    rotate.add_argument("host", metavar="HOST", help="the host's name or its ULID id")
    rotate.add_argument(
        "--seed-dir",
        default=None,
        help=(
            "also write the new token to <host>.token in this directory, the seed volume a "
            "simulated host reads its credential from"
        ),
    )
    rotate.set_defaults(handler=_rotate_token_command)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the command named by ``argv`` (``sys.argv[1:]`` when ``None``).

    Returns the process exit code: 0 on success and 1 for a :class:`_CliError` whose
    message is printed to stderr. A malformed command line or ``--help`` is argparse's
    ``SystemExit``, raised before any configuration is read.
    """
    parser = build_parser()
    args = parser.parse_args(argv)
    handler: Callable[[argparse.Namespace], int] = args.handler
    try:
        return handler(args)
    except _CliError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1


# ------------------------------------------------------------------------- shared seams


def _describe_validation_error(error: ValidationError) -> str:
    """Render a pydantic error as ``field: message`` pairs without echoing the input.

    ``Settings`` hides the input in its own errors, and the account contract can report a
    rejected password; this formatter reads only the location and the rule message, so a
    rejected value — a password, a DSN — never reaches a terminal or a log line
    (plan 0.4.7).
    """
    parts: list[str] = []
    for entry in error.errors():
        location = ".".join(str(part) for part in entry.get("loc", ())) or "value"
        message = str(entry.get("msg", "is invalid"))
        parts.append(f"{location}: {message}")
    return redact("; ".join(parts))


def _load_settings() -> Settings:
    """Return the validated process configuration and arm log redaction.

    The settings load is the one place the environment is judged (plan 0.4.7): a
    missing secret or a malformed URL is reported as a single line naming the variable,
    never as the traceback a store would raise later. :func:`install_log_redaction` runs
    immediately after, so any record the command emits carries no credential.
    """
    try:
        settings = get_settings()
    except ValidationError as error:
        raise _CliError(f"invalid configuration: {_describe_validation_error(error)}") from None
    install_log_redaction()
    return settings


async def _dispose_after(command: Coroutine[object, object, int]) -> int:
    """Await one database command and dispose the engine whatever its outcome."""
    try:
        return await command
    finally:
        await db_session.dispose_engine()


def _run_in_loop(command: Coroutine[object, object, int]) -> int:
    """Run one database command on its own event loop.

    Every subcommand is a whole process that opens the pool on first use, so the
    command owns its loop and :func:`_dispose_after` releases the engine before the
    process exits.
    """
    return asyncio.run(_dispose_after(command))


def _now() -> datetime:
    """Return the current instant in UTC, the only clock this module reads."""
    return datetime.now(tz=UTC)


# ------------------------------------------------------------------------------- serve


def _serve_command(args: argparse.Namespace) -> int:
    """Resolve the configuration, then hand the process to uvicorn.

    :func:`app.settings.get_settings` runs first so a malformed environment fails here
    with one line naming the variable, instead of raising inside the lifespan after the
    server has started listening. No root log handler is configured: ``app.main``'s
    lifespan owns the JSON root handler, and one installed earlier would duplicate every
    record.

    The WebSocket keepalive numbers come from :mod:`app.agent_hub.protocol`, which
    states them as the single source of the server's ping and pong timeout (plan 0.7.3),
    so uvicorn and the registry cannot drift apart. The log level is set on the root
    logger here, before the application starts: the lifespan's own configuration only
    raises the root level to its INFO floor, so ``--log-level debug`` survives it.
    """
    _load_settings()
    log_level = str(args.log_level)
    logging.getLogger().setLevel(_SERVE_LOG_LEVELS[log_level])
    uvicorn.run(
        ASGI_APP,
        host=str(args.host),
        port=int(args.port),
        log_level=log_level,
        ws_ping_interval=SERVER_PING_INTERVAL,
        ws_ping_timeout=PONG_TIMEOUT,
    )
    return 0


# -------------------------------------------------------------------------------- seed


def _prepare_seed_dir(seed_dir: Path) -> None:
    """Create the seed directory and prove it can be written to.

    The compose seed job mounts a named volume at ``/seed``; outside compose the
    directory may not exist yet. A directory that cannot be created or written is
    reported as a :class:`_CliError` before any row is inserted, so a failed run leaves
    the database untouched rather than half-seeded with no files to show for it.
    """
    try:
        seed_dir.mkdir(parents=True, exist_ok=True)
    except OSError as error:
        reason = error.strerror or str(error)
        raise _CliError(f"seed directory {seed_dir} cannot be created: {reason}") from None
    if not seed_dir.is_dir():
        raise _CliError(f"seed directory {seed_dir} is not a directory")
    try:
        descriptor, probe_name = tempfile.mkstemp(dir=seed_dir, prefix=".seed-probe-")
    except OSError as error:
        reason = error.strerror or str(error)
        raise _CliError(f"seed directory {seed_dir} is not writable: {reason}") from None
    os.close(descriptor)
    with contextlib.suppress(OSError):
        os.unlink(probe_name)


def _write_seed_file(path: Path, content: str, mode: int) -> None:
    """Write one seed-volume file atomically with the requested permission mode.

    The content is written to a temporary file in the same directory, flushed to disk
    and moved onto ``path`` with :func:`os.replace`, so an agent reading the volume can
    never observe a half-written id or token. The mode is applied to the descriptor
    before the move, so a credential never exists on disk world-readable for even an
    instant.
    """
    descriptor, temp_name = tempfile.mkstemp(
        dir=path.parent, prefix=f".{path.name}.", suffix=".tmp"
    )
    owned = True
    try:
        os.fchmod(descriptor, mode)
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            owned = False
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp_name, path)
    except BaseException:
        if owned:
            os.close(descriptor)
        with contextlib.suppress(OSError):
            os.unlink(temp_name)
        raise


def _read_seed_file(path: Path) -> str | None:
    """Return the whole text of one seed-volume file, or ``None`` when it cannot be read.

    A missing or undecodable file is treated as absent: the caller then writes the content
    it holds, which is the repair a partially written volume needs.
    """
    try:
        return path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return None


def _read_seed_value(path: Path) -> str | None:
    """Return the single value a seed-volume file holds, or ``None`` when unusable.

    A missing, unreadable, empty or multi-line file is treated as absent: the caller
    then rewrites it, which is the repair a partially written volume needs. The value's
    trailing newline is stripped, so a token written with one compares equal to the
    same token read back.
    """
    content = _read_seed_file(path)
    if content is None:
        return None
    value = content.rstrip("\r\n")
    if not value or "\n" in value or "\r" in value:
        return None
    return value


def _mint_token(settings: Settings) -> MintedAgentToken:
    """Mint one host token bound to the configured pepper.

    Kept synchronous and handed to ``asyncio.to_thread`` by its callers: argon2id holds
    the calling thread for tens of milliseconds, and nothing here may block the event
    loop (plan 0.14.1).
    """
    return mint_agent_token(pepper=settings.agent_token_pepper)


def _verify_token(settings: Settings, token: str, token_hash: str) -> bool:
    """Return ``True`` only when ``token`` matches the stored digest under the pepper."""
    return verify_agent_token(token, token_hash, pepper=settings.agent_token_pepper)


def _user_create_payload(email: str, role: str, password: str) -> UserCreate:
    """Validate one account request through the API's own contract.

    :class:`UserCreate` is the single definition of the email rule (including the
    reserved-domain waiver the local stack needs), the role vocabulary and the 12..256
    password bounds, so ``create-user`` and ``POST /users`` cannot drift apart
    (plan 0.7.2, 0.4.7).
    """
    try:
        return UserCreate.model_validate({"email": email, "role": role, "password": password})
    except ValidationError as error:
        raise _CliError(_describe_validation_error(error)) from None


async def _seed_administrator(
    session: AsyncSession, settings: Settings, summary: _SeedSummary
) -> None:
    """Create the bootstrap administrator when configured and not already present.

    The pair comes from ``FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL`` and
    ``FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD``, which only this command reads (plan 0.4.7);
    the settings model already refuses one without the other and validates the address
    and the password floor, and the account is re-validated here through
    :class:`UserCreate`. Both unset is the documented steady state once the
    administrator exists, so it is a warning and a skipped row rather than a failure.
    An existing email is left exactly as it is — password digest and role included — so
    a later seed run cannot undo an administrator's password change.

    The notes this adds to the summary name the account by role only: ``users.email`` is
    personal data and the summary is the seed job's console output — the container log —
    so the address never reaches it, on a creation or on a kept row either.
    """
    email = settings.bootstrap_admin_email
    password = settings.bootstrap_admin_password
    if email is None and password is None:
        logger.warning(
            "FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL and FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD are "
            "unset: skipping the bootstrap administrator"
        )
        summary.admin_skipped = True
        return
    if email is None or password is None:
        raise _CliError(
            "the bootstrap administrator needs both FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL and "
            "FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD"
        )
    payload = _user_create_payload(email, _BOOTSTRAP_ADMIN_ROLE, password)
    existing_role = await session.scalar(
        select(User.role).where(func.lower(User.email) == payload.email.lower())
    )
    if existing_role is not None:
        summary.admins_kept += 1
        summary.notes.append(
            f"administrator account (role {existing_role}) already exists: left unchanged"
        )
        return
    password_hash = await asyncio.to_thread(hash_password, payload.password)
    session.add(
        User(
            email=payload.email,
            role=payload.role,
            is_active=True,
            password_hash=password_hash,
        )
    )
    summary.admins_created += 1
    summary.notes.append(f"created the administrator account (role {payload.role})")


async def _seed_host(
    session: AsyncSession,
    settings: Settings,
    name: str,
    seed_dir: Path,
    summary: _SeedSummary,
    writes: list[_SeedFile],
) -> Host:
    """Ensure one simulated host, its agent token and its two seed-volume files.

    A host that does not exist yet is created exactly as ``POST /hosts`` creates one
    (plan 0.4.2): a fresh ULID, status ``pending``, the 30 s report interval and a
    ``host_tokens`` row holding only the argon2id digest and the last four characters of
    the minted token. The plaintext goes into the seed volume and nowhere else.

    A host that already exists is left alone when its token row is present and
    unrevoked and the token file still verifies against the stored digest: re-running
    the seed job must not invalidate the credential a running agent holds, nor rewrite
    the file the agent read. Otherwise the token is re-minted and the row rewritten
    exactly as rotation rewrites it in :mod:`app.api.routes_hosts` — new digest, new
    last four characters, fresh ``created_at``, no revocation — the token file is
    rewritten, and a host left ``auth_failed`` by the failed token returns to
    ``pending`` so the repaired credential is accepted. The host id file is written
    whenever it is missing or does not match the host's current id.
    """
    token_path = seed_dir / f"{name}{_AGENT_CREDENTIAL_SUFFIX}"
    host_id_path = seed_dir / f"{name}{_HOST_ID_FILE_SUFFIX}"
    host = await session.scalar(select(Host).where(Host.name == name))
    if host is None:
        host = Host(
            id=new_ulid(),
            name=name,
            status=HostStatus.pending.value,
            report_interval_seconds=_HOST_REPORT_INTERVAL_SECONDS,
        )
        session.add(host)
        # The host is flushed first so the token row's foreign key names a row the
        # database already holds, whichever order the unit of work would pick.
        await session.flush()
        minted = await asyncio.to_thread(_mint_token, settings)
        session.add(
            HostToken(host_id=host.id, token_hash=minted.token_hash, last_four=minted.last_four)
        )
        writes.append(_SeedFile(token_path, f"{minted.token}\n", _AGENT_CREDENTIAL_MODE))
        writes.append(_SeedFile(host_id_path, f"{host.id}\n", _HOST_ID_FILE_MODE))
        summary.hosts_created += 1
        summary.notes.append(f"created host {name}")
        return host

    token_row = await session.scalar(select(HostToken).where(HostToken.host_id == host.id))
    existing_token = await asyncio.to_thread(_read_seed_value, token_path)
    keep_token = (
        token_row is not None
        and token_row.revoked_at is None
        and existing_token is not None
        and await asyncio.to_thread(_verify_token, settings, existing_token, token_row.token_hash)
    )
    # The host row already existed whichever way the token goes, so the run kept it:
    # reissuing the credential repairs the host rather than creating it.
    summary.hosts_kept += 1
    if keep_token:
        summary.notes.append(f"kept host {name} (agent token unchanged)")
    else:
        minted = await asyncio.to_thread(_mint_token, settings)
        now = _now()
        if token_row is None:
            session.add(
                HostToken(
                    host_id=host.id,
                    token_hash=minted.token_hash,
                    last_four=minted.last_four,
                    created_at=now,
                )
            )
        else:
            token_row.token_hash = minted.token_hash
            token_row.last_four = minted.last_four
            token_row.created_at = now
            token_row.revoked_at = None
        if host.status == HostStatus.auth_failed.value:
            host.status = HostStatus.pending.value
            summary.notes.append(f"host {name} was auth_failed: returned to pending")
        writes.append(_SeedFile(token_path, f"{minted.token}\n", _AGENT_CREDENTIAL_MODE))
        summary.tokens_reissued += 1
        summary.notes.append(f"reissued the agent token for host {name}")

    existing_host_id = await asyncio.to_thread(_read_seed_value, host_id_path)
    if existing_host_id != host.id:
        writes.append(_SeedFile(host_id_path, f"{host.id}\n", _HOST_ID_FILE_MODE))
    return host


async def _seed_service_check(session: AsyncSession, host: Host, summary: _SeedSummary) -> None:
    """Create the host's default HTTP health check when no identical row exists.

    One ``http`` check per host against the nginx instance each simulated host runs on
    port 8080 (plan 0.10.1): deploy/simhost/nginx.conf answers ``/health`` for it. The
    row is compared on kind, target, port and path, so a check an administrator edited
    in the dashboard is never duplicated or reverted by a later seed run.
    """
    check = DEFAULT_SERVICE_CHECK
    existing = await session.scalar(
        select(ServiceCheck.id).where(
            ServiceCheck.host_id == host.id,
            ServiceCheck.kind == check.kind,
            ServiceCheck.target == check.target,
            ServiceCheck.port == check.port,
            ServiceCheck.path == check.path,
        )
    )
    if existing is not None:
        summary.checks_kept += 1
        return
    session.add(
        ServiceCheck(
            host_id=host.id,
            kind=check.kind,
            target=check.target,
            port=check.port,
            path=check.path,
            interval_seconds=check.interval_seconds,
        )
    )
    summary.checks_created += 1
    summary.notes.append(
        f"created the {check.kind} service check {check.target}:{check.port}{check.path} "
        f"for host {host.name}"
    )


async def _seed_deployment_target(session: AsyncSession, host: Host, summary: _SeedSummary) -> int:
    """Ensure the host's default compose deployment target exists and return its row id.

    The simulated hosts have no systemd, so their deployment target takes the compose
    path (plan 0.4.3, 0.10.1): the fixture checkout at ``/srv/app`` tracks ``origin``'s
    ``main`` and a deploy restarts the ``demo`` service declared in
    ``/srv/app/docker-compose.yml``, the repository deploy/simhost/seed-repo.sh builds.
    The row is compared on host, repository path, remote, branch, service kind and
    service name, so a target an administrator edited is never duplicated or reverted.

    The id is returned for both paths — the kept row's ``deployment_targets.id`` and the
    identity id PostgreSQL assigns the inserted row once it is flushed — because it is the
    id the host's agent names in a deploy request and the one
    :func:`_host_row_ids_content` publishes into the seed volume. It cannot be restated by
    the simulated host: any row created before the seed shifts the sequence.
    """
    target = DEFAULT_DEPLOYMENT_TARGET
    existing = await session.scalar(
        select(DeploymentTarget.id).where(
            DeploymentTarget.host_id == host.id,
            DeploymentTarget.repo_path == target.repo_path,
            DeploymentTarget.remote == target.remote,
            DeploymentTarget.branch == target.branch,
            DeploymentTarget.service_kind == target.service_kind,
            DeploymentTarget.service_name == target.service_name,
        )
    )
    if existing is not None:
        summary.targets_kept += 1
        return existing
    row = DeploymentTarget(
        host_id=host.id,
        repo_path=target.repo_path,
        remote=target.remote,
        branch=target.branch,
        service_kind=target.service_kind,
        service_name=target.service_name,
        compose_file=target.compose_file,
    )
    session.add(row)
    # Flushed now so the row's identity id is known before the seed publishes it into the
    # volume; the transaction still commits every row or none.
    await session.flush()
    summary.targets_created += 1
    summary.notes.append(
        f"created the {target.service_kind} deployment target {target.repo_path} "
        f"({target.service_name}) for host {host.name}"
    )
    return row.id


async def _seed_log_sources(
    session: AsyncSession, host: Host, summary: _SeedSummary
) -> dict[str, int]:
    """Ensure the host's two log sources exist and return their row ids by source name.

    The rows are what the host's agent ships lines against: deploy/simhost/agent.yaml
    follows ``/var/log/fleetview/app.log`` and ``access.log`` under the one root
    ``/var/log/fleetview`` (plan 0.10.1), and the backend accepts a log batch only when an
    enabled ``log_sources`` row matches the host and the batch's ``source_id`` (plan 0.7.2).

    Each row is matched on ``(host_id, name)`` — the table's unique constraint — so a source
    an administrator repathed or disabled is kept exactly as it is, never duplicated and
    never reverted.

    The ids are ``log_sources.id`` as PostgreSQL holds them for this host's own rows: the
    kept row's id, or the identity id the inserted row receives when it is flushed. They are
    published into the seed volume as ``<host-name>.ids`` by :func:`_host_row_ids_content`,
    so each simulated host renders the rows that are its own whatever numbering the identity
    sequences hand out — a row inserted before the seed shifts every id the seed's inserts
    receive, which is why no numbering can be restated in the image.
    """
    row_ids: dict[str, int] = {}
    for source in DEFAULT_LOG_SOURCES:
        existing = await session.scalar(
            select(LogSource.id).where(
                LogSource.host_id == host.id,
                LogSource.name == source.name,
            )
        )
        if existing is not None:
            summary.log_sources_kept += 1
            row_ids[source.name] = existing
            continue
        row = LogSource(
            host_id=host.id,
            name=source.name,
            path=source.path,
            allowed_root=source.allowed_root,
            enabled=source.enabled,
        )
        session.add(row)
        await session.flush()
        row_ids[source.name] = row.id
        summary.log_sources_created += 1
        summary.notes.append(
            f"created the {source.name} log source {source.path} for host {host.name}"
        )
    return row_ids


def _host_row_ids_content(log_source_ids: dict[str, int], deployment_target_id: int) -> str:
    """Render one host's control-plane row ids as the seed volume's ``<host>.ids`` file.

    One ``key=value`` line per row, keys fixed by the agent configuration's placeholders:
    ``log_source_<name>_id`` for each source in :data:`DEFAULT_LOG_SOURCES` order — so
    ``log_source_app_id`` then ``log_source_access_id`` — and then
    ``deployment_target_id``, with a trailing newline on every line.
    deploy/simhost/entrypoint.sh parses exactly these keys as positive decimal integers and
    refuses any other key, value or line.
    """
    lines = [
        f"log_source_{source.name}_id={log_source_ids[source.name]}"
        for source in DEFAULT_LOG_SOURCES
    ]
    lines.append(f"deployment_target_id={deployment_target_id}")
    return "".join(f"{line}\n" for line in lines)


def _queue_host_row_ids(
    seed_dir: Path,
    name: str,
    log_source_ids: dict[str, int],
    deployment_target_id: int,
    writes: list[_SeedFile],
) -> None:
    """Queue this host's row-id file unless the volume already holds exactly that content.

    Mirrors how :func:`_seed_host` writes the host id file only when it is missing or does
    not match: a second seed run whose rows kept their ids leaves the file it already
    published untouched, and a stale or truncated file — a volume restored beside a
    reseeded database, say — is rewritten with the ids the database holds now, so the host
    never renders rows that are not its own.
    """
    content = _host_row_ids_content(log_source_ids, deployment_target_id)
    path = seed_dir / f"{name}{_HOST_ROW_IDS_FILE_SUFFIX}"
    if _read_seed_file(path) == content:
        return
    writes.append(_SeedFile(path, content, _HOST_ROW_IDS_FILE_MODE))


def _alert_rule_row(payload: AlertRuleCreate) -> AlertRule:
    """Build the ``alert_rules`` row a validated create body describes.

    The column mapping is the one :func:`app.services.alerting.create_rule` uses, so a
    seeded rule and a rule created through the API are the same row: ``channel_config``
    is stored as plain JSON carrying recipients only, never an SMTP or Slack endpoint,
    and ``channels`` as a list written into the text array.
    """
    return AlertRule(
        name=payload.name,
        metric=payload.metric,
        comparison=payload.comparison,
        threshold=payload.threshold,
        unit=payload.unit,
        target=payload.target,
        consecutive_breaches=payload.consecutive_breaches,
        severity=payload.severity,
        channels=list(payload.channels),
        channel_config=(
            payload.channel_config.model_dump() if payload.channel_config is not None else None
        ),
        repeat_interval_seconds=payload.repeat_interval_seconds,
        enabled=payload.enabled,
    )


async def _seed_alert_rules(session: AsyncSession, summary: _SeedSummary) -> None:
    """Create the four operator rules and the host-down rule when their names are absent.

    ``alert_rules.name`` is unique, and a rule that already exists is kept exactly as it
    is: seeding never overwrites a configuration row a human owns. The four operator
    definitions are validated through :class:`AlertRuleCreate` in :func:`_default_rule`,
    so a seeded rule is one the API itself would have accepted; the fifth, system-owned
    rule behind the synthetic host_down alert (plan 0.4.6) is created by
    :func:`app.services.alerting.get_or_create_host_down_rule` — the same helper the
    liveness sweep calls — because no request body may name its ``host.alive`` metric.
    """
    for rule in DEFAULT_ALERT_RULES:
        existing = await session.scalar(select(AlertRule.id).where(AlertRule.name == rule.name))
        if existing is not None:
            summary.rules_kept += 1
            summary.notes.append(f'kept the alert rule "{rule.name}" (already present)')
            continue
        session.add(_alert_rule_row(rule))
        summary.rules_created += 1
        summary.notes.append(f'created the alert rule "{rule.name}"')

    host_down_name = alerting.HOST_DOWN_RULE_NAME
    existing_host_down = await session.scalar(
        select(AlertRule.id).where(AlertRule.name == host_down_name)
    )
    if existing_host_down is not None:
        summary.rules_kept += 1
        summary.notes.append(f'kept the alert rule "{host_down_name}" (already present)')
        return
    await alerting.get_or_create_host_down_rule(session)
    summary.rules_created += 1
    summary.notes.append(f'created the alert rule "{host_down_name}"')


def _report_seed_summary(summary: _SeedSummary) -> None:
    """Print what the seed run created and kept: names and counts only.

    Tokens, digests and passwords are never part of a summary line (plan 0.4.7): the one
    place a seeded token exists in plaintext is the 0600 token file.
    """
    for note in summary.notes:
        print(f"seed: {note}")
    if summary.admin_skipped:
        print(
            "seed: skipped the bootstrap administrator "
            "(FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL and FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD are unset)"
        )
    print(
        "seed summary: "
        f"administrators created={summary.admins_created} kept={summary.admins_kept} | "
        f"hosts created={summary.hosts_created} kept={summary.hosts_kept} | "
        f"agent tokens reissued={summary.tokens_reissued} | "
        f"alert rules created={summary.rules_created} kept={summary.rules_kept} | "
        f"service checks created={summary.checks_created} kept={summary.checks_kept} | "
        f"deployment targets created={summary.targets_created} kept={summary.targets_kept} | "
        f"log sources created={summary.log_sources_created} kept={summary.log_sources_kept}"
    )


def _is_unique_violation(error: IntegrityError) -> bool:
    """Return ``True`` when ``error`` is PostgreSQL's unique violation (SQLSTATE 23505).

    Only that code means "another writer created this row first". A check constraint the
    seed's own values break is a defect in this file, so the caller re-raises it rather
    than retrying and reporting it as a collision.
    """
    return getattr(error.orig, "pgcode", None) == _UNIQUE_VIOLATION


async def _seed_once(
    settings: Settings,
    seed_dir: Path,
    summary: _SeedSummary,
    writes: list[_SeedFile],
) -> None:
    """Make one pass over the reference data in a single transaction.

    The summary and the seed-volume file list are filled in as the pass goes; nothing is
    written to the volume here, so a pass that fails leaves neither a row nor a file behind.
    The row-id file is queued from the ids the pass's own rows carry in this transaction,
    which is why its write waits for the commit like the token and host id files do.
    """
    async with db_session.session_scope() as session:
        await _seed_administrator(session, settings, summary)
        for name in SIMULATED_HOST_NAMES:
            host = await _seed_host(session, settings, name, seed_dir, summary, writes)
            await _seed_service_check(session, host, summary)
            deployment_target_id = await _seed_deployment_target(session, host, summary)
            log_source_ids = await _seed_log_sources(session, host, summary)
            _queue_host_row_ids(seed_dir, name, log_source_ids, deployment_target_id, writes)
        await _seed_alert_rules(session, summary)


async def _seed(settings: Settings, seed_dir: Path) -> int:
    """Create the reference data the composed stack needs and report what it did.

    Everything is written inside one :func:`app.db.session.session_scope` block, so the
    run commits as a unit or not at all; the seed-volume files are written only after
    that commit, so the volume never advertises a token the database did not store. A
    second run creates no row, keeps every existing host id and token digest, and leaves
    the files it already verified untouched.

    Two seed runs started at once — or the liveness sweep creating the system-owned
    host-down rule while this one does — both read a row as absent and then insert it, and
    the second insert fails on the unique constraint. Such a run left nothing of its own
    behind (the whole pass is one transaction), so it is repeated once from a clean
    transaction, where every row the other writer committed is found by its natural key
    and kept rather than inserted again.
    """
    await asyncio.to_thread(_prepare_seed_dir, seed_dir)
    summary = _SeedSummary()
    writes: list[_SeedFile] = []
    for attempt in range(1, _SEED_ATTEMPTS + 1):
        try:
            await _seed_once(settings, seed_dir, summary, writes)
            break
        except IntegrityError as error:
            if not _is_unique_violation(error):
                raise
            if attempt == _SEED_ATTEMPTS:
                raise _CliError(
                    "another writer kept creating the same rows; run seed again"
                ) from None
            logger.warning(
                "seed collided with a concurrent writer on a unique key; retrying the pass"
            )
            summary = _SeedSummary()
            writes = []
    for pending in writes:
        try:
            await asyncio.to_thread(_write_seed_file, pending.path, pending.content, pending.mode)
        except OSError as error:
            reason = error.strerror or str(error)
            raise _CliError(f"cannot write the seed file {pending.path}: {reason}") from None
    _report_seed_summary(summary)
    return 0


def _seed_command(args: argparse.Namespace) -> int:
    """Resolve the configuration and run the idempotent seed (plan 0.4.4, 0.10.1)."""
    settings = _load_settings()
    return _run_in_loop(_seed(settings, Path(str(args.seed_dir))))


# ------------------------------------------------------------------------- create-user


def _read_password() -> str:
    """Return the account password from stdin or an interactive prompt.

    A non-TTY stdin is the scripted case (``... | python -m app.cli create-user``): one
    line is read, so the value never needs quoting or exposure in argv. A terminal is
    prompted twice so a typo cannot lock the new account behind an unknown password; the
    two entries must match.
    """
    if sys.stdin is not None and not sys.stdin.isatty():
        return sys.stdin.readline().rstrip("\r\n")
    first = getpass.getpass("Password: ")
    second = getpass.getpass("Repeat password: ")
    if first != second:
        raise _CliError("passwords do not match")
    return first


def _read_password_from_stdin() -> str:
    """Return one password line from stdin, never echoed when stdin is a terminal.

    This is the ``--password -`` source: the value is piped or typed, so unlike an argv
    value it never appears in the process table or in shell history.
    """
    if sys.stdin is not None and not sys.stdin.isatty():
        return sys.stdin.readline().rstrip("\r\n")
    return getpass.getpass("Password: ")


def _read_password_from_file(path: str) -> str:
    """Return the account password held in ``path`` (the ``--password @PATH`` source).

    The file's whole content is the password with only its trailing line break removed,
    so a secret provisioned as a one-line file reads back exactly. A failure names the
    path and the OS reason and never the content.
    """
    if not path:
        raise _CliError(
            "--password @PATH needs a file path, for example --password @/run/secrets/admin"
        )
    try:
        content = Path(path).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        reason = error.strerror if isinstance(error, OSError) and error.strerror else str(error)
        raise _CliError(f"cannot read the password file {path}: {reason}") from None
    return content.rstrip("\r\n")


def _password_from_source(source: str) -> str:
    """Resolve the ``create-user --password SOURCE`` argument to the password it names.

    Only a source is accepted: ``-`` reads stdin and ``@PATH`` reads a file. A literal is
    refused outright — accepting one would put the plaintext in the process table, in
    shell history and in any ``ps`` record for the life of the command (CWE-214) — and the
    refusal never repeats the value it was given.
    """
    if source == _CREDENTIAL_SOURCE_STDIN:
        return _read_password_from_stdin()
    if source.startswith(_CREDENTIAL_SOURCE_FILE_PREFIX):
        return _read_password_from_file(source[len(_CREDENTIAL_SOURCE_FILE_PREFIX) :])
    raise _CliError(
        "a password must not be given as a command-line value: it would be visible in the "
        "process table, shell history and ps output; pass --password - to read it from "
        "stdin, --password @PATH to read it from a file, or omit --password to be prompted"
    )


async def _create_user(payload: UserCreate) -> int:
    """Insert one validated account, refusing an email that is already taken.

    The duplicate check compares lower-cased addresses because the API treats an address
    case-insensitively on login and on ``POST /users``: a second row differing only in
    case would be unreachable, so it is refused here as well as by the unique constraint
    on ``users.email``. The password is hashed in a worker thread — argon2id holds its
    caller for tens of milliseconds — and only the address and role are printed.
    """
    try:
        async with db_session.session_scope() as session:
            existing = await session.scalar(
                select(User.id).where(func.lower(User.email) == payload.email.lower())
            )
            if existing is not None:
                raise _CliError(f"a user with the email {payload.email} already exists")
            password_hash = await asyncio.to_thread(hash_password, payload.password)
            session.add(
                User(
                    email=payload.email,
                    role=payload.role,
                    is_active=True,
                    password_hash=password_hash,
                )
            )
    except IntegrityError:
        raise _CliError(f"a user with the email {payload.email} already exists") from None
    print(f"created user {payload.email} with role {payload.role}")
    return 0


def _create_user_command(args: argparse.Namespace) -> int:
    """Create one dashboard account from the command line.

    The account is validated through :class:`UserCreate` before anything else, so a
    malformed address, an unknown role or a password outside 12..256 characters fails
    with the field's own message without opening a database connection. The plaintext
    password — read from a prompt, from stdin or from ``--password @PATH``, never from a
    command-line value (CWE-214) — is handed to
    :func:`app.security.passwords.hash_password` and never echoed (plan 0.4.7).
    """
    password = (
        _password_from_source(str(args.password)) if args.password is not None else _read_password()
    )
    payload = _user_create_payload(str(args.email), str(args.role), password)
    _load_settings()
    return _run_in_loop(_create_user(payload))


# ------------------------------------------------------------------------ rotate-token


async def _rotate_token(settings: Settings, identifier: str, seed_dir: Path | None) -> int:
    """Replace one host's token digest and print the new plaintext exactly once.

    The row rewrite matches ``POST /hosts/{id}/token`` in :mod:`app.api.routes_hosts`:
    ``host_tokens.host_id`` is unique, so the host's one row receives the new digest, the
    new last four characters, a fresh creation time and no revocation, and a host without
    a row gets one because rotation must always leave a usable credential. As in that
    route, a host left ``auth_failed`` returns to ``pending`` in the same transaction:
    ``app.api.deps`` writes the revocation and ``hosts.status = 'auth_failed'`` together,
    so clearing only the revocation would leave a host whose new credential is accepted
    still reading ``auth_failed`` in the dashboard, which tells an operator to rotate the
    token it has just rotated; ``pending`` is where a new host starts and where its next
    accepted report makes it ``up`` (plan 0.4.2). Every other status stands — ``disabled``
    in particular stays ``disabled``, because only ``PATCH /hosts/{id}`` with
    ``disabled: false`` re-enables a host. The plaintext token is the only thing printed
    to stdout, so a script can capture it; the human-facing status goes to stderr
    (plan 0.4.2).

    With ``seed_dir`` the new plaintext also replaces the host's token file in the seed
    volume, mode ``0600``, which is where a simulated host reads its credential from
    (plan 0.10.1). The token is printed before the file is written, so a rotation whose
    file write fails still hands the operator the one credential the database now holds.
    """
    now = _now()
    async with db_session.session_scope() as session:
        host = await session.scalar(
            select(Host).where(or_(Host.id == identifier, Host.name == identifier))
        )
        if host is None:
            raise _CliError(f"no host has the name or id {identifier}")
        minted = await asyncio.to_thread(_mint_token, settings)
        token_row = await session.scalar(select(HostToken).where(HostToken.host_id == host.id))
        if token_row is None:
            session.add(
                HostToken(
                    host_id=host.id,
                    token_hash=minted.token_hash,
                    last_four=minted.last_four,
                    created_at=now,
                )
            )
        else:
            token_row.token_hash = minted.token_hash
            token_row.last_four = minted.last_four
            token_row.created_at = now
            token_row.revoked_at = None
        # ``app.api.deps`` writes the revocation and ``hosts.status = 'auth_failed'``
        # together, so lifting the revocation on its own would leave a host whose new
        # credential is accepted still reading auth_failed in the dashboard, which tells
        # an operator to rotate the token it has just rotated (plan 0.4.2). 'pending' is
        # where a new host starts and where its next accepted report makes it 'up'. A
        # host in any other status keeps it: 'disabled' in particular is reversed only by
        # PATCH /hosts/{id} with disabled: false, never by a rotation.
        if host.status == HostStatus.auth_failed.value:
            host.status = HostStatus.pending.value
        host_name = host.name
    # After the commit, and as the only line on stdout: this is the one place the CLI
    # emits a credential, and it exists so `TOKEN=$(python -m app.cli rotate-token ...)`
    # captures nothing else.
    print(minted.token)
    print(f"rotated the agent token for host {host_name}", file=sys.stderr)
    if seed_dir is not None:
        token_path = seed_dir / f"{host_name}{_AGENT_CREDENTIAL_SUFFIX}"
        try:
            await asyncio.to_thread(
                _write_seed_file, token_path, f"{minted.token}\n", _AGENT_CREDENTIAL_MODE
            )
        except OSError as error:
            reason = error.strerror or str(error)
            raise _CliError(
                f"the token was rotated but the seed file {token_path} could not be written: "
                f"{reason}"
            ) from None
        print(f"wrote the agent token file {token_path}", file=sys.stderr)
    return 0


def _rotate_token_command(args: argparse.Namespace) -> int:
    """Rotate one host's agent token, naming the host by name or by ULID id."""
    identifier = str(args.host).strip()
    if not identifier:
        raise _CliError("HOST must name a host by name or ULID id")
    seed_dir = Path(str(args.seed_dir)) if args.seed_dir is not None else None
    # The seed volume is a directory the operator already mounted or created; a path this
    # command would have to create is far more likely a typo than an intended destination,
    # and nothing has been rotated yet, so it is refused before the database is touched.
    if seed_dir is not None and not seed_dir.is_dir():
        raise _CliError(f"seed directory {seed_dir} is not a directory")
    settings = _load_settings()
    return _run_in_loop(_rotate_token(settings, identifier, seed_dir))


if __name__ == "__main__":
    raise SystemExit(main())
