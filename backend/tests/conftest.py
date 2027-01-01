"""The fixture layer for the Fleetview backend test suite.

Everything under ``tests/unit`` and ``tests/integration`` builds on this module: the
configuration the application reads, a real PostgreSQL schema built by the real
migrations, the two boundary doubles the plan allows (InfluxDB and the agent control
channel), an HTTP client over FastAPI's own transport, and the factories that build
identity, hosts, rules and reports.

**Determinism (plan 0.14.2).** Tests are deterministic — fixed seeds, an injected
clock, fixture data — so a failure is a defect rather than a flake. This file is where
that is enforced: the application environment is pinned once per session and restored
afterwards, the schema is built by the migrations the product ships, application data
is reset around every test, every process-wide singleton is reset around every test,
and the background loops the lifespan starts are prevented from ticking while an
assertion runs. No test moves time with ``asyncio.sleep``: take the ``clock`` fixture.

**Fakes at the boundary, never of the unit under test.** The database is real. InfluxDB
is faked only at ``app.influx.client.get_influx`` and the agent control channel only at
``app.agent_hub.registry.registry`` — both are *network peers*, not the code being
tested, so a service, a router, the frame protocol, the ticket store and the audit trail
above them stay real. A test through ``client`` therefore still proves that a container
action is validated, turned into the right frame and audited. Nothing here patches a
router body, a service function, a schema validator, ``argon2`` or ``PyJWT``.

**Patch where the symbol is used, not only where it is defined.** Several modules bind
a collaborator by name — ``from app.influx.client import get_influx`` in
``app/api/routes_hosts.py`` and ``app/services/ingest.py``, and
``from app.agent_hub.registry import registry`` in ``app/api/routes_hosts.py``,
``app/services/actions.py`` and ``app/services/deployments.py`` — so replacing the
attribute in the defining module is not enough for those callers. ``_BindingPatcher``
therefore discovers the bindings by scanning ``sys.modules`` for modules under ``app``
whose attribute *is* the object being replaced, rather than holding a hand-written list
that would go stale the next time a module imports one of them. Patch the same way in a
test: catch it at the boundary through ``fake_influx``/``fake_registry``, or use
``_BindingPatcher`` when a test must replace a named import itself.

**Two documented deviations from the obvious harness**, both forced by the pinned
dependencies:

1. *The lifespan is entered by hand.* ``httpx.ASGITransport`` speaks HTTP and never runs
   the ASGI ``lifespan`` protocol, and ``asgi-lifespan`` is not in the pinned manifests.
   The ``lifespan`` fixture therefore enters ``app.router.lifespan_context(app)``
   explicitly. That is what starts the notification workers, the scheduler and the
   InfluxDB bootstrap, which is why ``fake_influx`` absorbs ``ensure_buckets()`` and
   ``ensure_tasks()`` and why ``no_background_loops`` keeps the loops from ticking.
2. *WebSocket routes are driven through ``FakeWebSocket``.* ``httpx`` cannot open a
   WebSocket. Starlette's synchronous ``TestClient`` can, but it runs the application in
   another thread on its own event loop, and an ``AsyncEngine``/asyncpg pool created on
   the pytest loop cannot be used from that loop — every database call would raise
   "attached to a different loop". ``run_ws_handler`` instead awaits the real router
   coroutine on the pytest loop with a doubled socket, so the real handler, the real
   ticket consumption and the real close codes (``4401``, ``4403``, ``4408``) are all
   exercised; only the transport is doubled. Do not "fix" this back into a
   ``TestClient``.

**Transaction-rollback isolation was rejected.** The application opens its own sessions
from its own factory — ``app.db.session.session_scope()`` in the workers and
``app/cli.py``, a per-request session from ``get_session()`` — so a rollback-only scheme
could not wrap them without replacing the session factory the code under test uses,
which is mocking the unit under test. Truncation around every test is the honest
equivalent and is what makes the tests order-independent.

**Fixture index.** Fixtures are requested by name; helpers are importable from this
module (``tests`` is a package, so ``from tests.conftest import login`` works).

Environment and configuration
    ``base_env`` (session, autouse) — pins the whole AAP 0.4.7 environment for the run.
    ``test_database_url`` (session) — the DSN the database fixtures use.
    ``settings`` (session) — the validated ``Settings`` built from that environment.
    ``settings_factory`` (function) — builds a ``Settings`` with named overrides so a
    validation case can construct an invalid one without mutating global state.
    ``secrets_are_obviously_fake`` (session, autouse) — fails the run if a credential
    that is not unmistakably a test value is pasted into this file.

Database (real PostgreSQL, real migrations)
    ``schema`` (autouse, async) — runs ``alembic upgrade head`` once per DSN and asserts
    the fingerprint of the schema the plan depends on; a no-op for a test that asks for
    no database fixture.
    ``db_engine`` (async, per test) — a NullPool engine on the test DSN. Every async
    fixture here is function-scoped, because ``backend/pyproject.toml`` pins
    ``asyncio_default_fixture_loop_scope = "function"``: a session-scoped async fixture
    would run on a different loop than the asyncpg connections of the tests it serves.
    ``db_session`` (async) — one ``AsyncSession`` for the test, closed in teardown.
    ``db_clean`` (autouse, async) — one ``TRUNCATE ... RESTART IDENTITY CASCADE`` before
    each database-backed test.
    ``db_keep`` — requests that ``db_clean`` leave the data alone.

Boundary doubles
    ``fake_influx`` — a ``FakeInflux`` installed at the InfluxDB boundary.
    ``fake_registry`` — a ``FakeAgentRegistry`` installed at the agent-channel boundary.
    ``fake_websocket`` / ``FakeWebSocket`` — a doubled browser socket.
    ``run_ws_handler(handler, websocket, **kwargs)``, ``assert_close_code(ws, code)``.

Application and HTTP
    ``app_instance`` — ``app.main.create_app(settings=settings)`` with the session
    overrides and the fakes installed; the lifespan is *not* entered.
    ``lifespan`` (async) — enters and exits ``app.router.lifespan_context``.
    ``client`` (async) — ``httpx.AsyncClient`` over ``ASGITransport``, inside the lifespan.
    ``client_no_lifespan`` (async) — the same client without the lifespan.
    ``no_background_loops`` (autouse) — records and suppresses the loops the lifespan
    starts; ``.lifespan_started`` tells a wiring test the start was reached.
    ``reset_singletons`` (autouse) — resets every process-wide singleton around a test.

Identity, roles and tickets
    ``make_user`` (async factory) — creates a ``users`` row with a real argon2id hash.
    ``users`` — ``await users.admin()`` / ``.operator()`` / ``.viewer()``, created lazily.
    ``auth_headers`` (async factory), ``admin_headers``, ``operator_headers``,
    ``viewer_headers`` — ``{"Authorization": "Bearer <access token>"}`` from the real
    ``create_access_token``.
    ``login(client, email, password)``, ``refresh_cookie(response)`` — the login call and
    its cookie, so a test asserts the cookie flags rather than assuming them.
    ``mint_ticket`` / ``mint_ticket_for_other_user`` (async fixtures) — mint through
    ``POST /api/v1/stream/tickets`` so the real role check runs.
    ``open_terminal_session`` (async fixture) — the session-creation call whose response
    carries the terminal's ticket.
    ``agent_headers(host, token)``, ``wrong_agent_headers(host)`` — the agent credential
    path, and a credential that must be refused.

Domain data and time
    ``make_host`` — ``(host, agent_token_plaintext)``, hashed exactly as ``POST /hosts``
    does. ``make_alert_rule``, ``make_alert_rule_override``, ``make_deployment_target``,
    ``make_log_source``, ``make_service_check``, ``make_status_interval``.
    ``make_report`` / ``make_inventory`` — a valid ``AgentReport`` and its inventory half.
    ``clock`` — a fixed aware UTC instant with ``advance(seconds)`` and ``set(when)``.
    ``run_job_once`` (async) — runs one named scheduler job's tick exactly once.

**What this file deliberately does not do.** No schema creation through
``Base.metadata.create_all`` (the partial alert index, the partition helper and the
``tsvector`` trigger must be the ones production has). No ``TestClient``. No
transaction-rollback isolation. No real InfluxDB, SMTP server, Slack receiver or Docker
daemon: nothing here may need them. No marker registration and no marker use —
``--strict-markers`` is on and ``backend/pyproject.toml`` owns the runner configuration,
so this file adds no ``pytest.ini``, no ``tox.ini``, no ``setup.cfg`` and no
``[tool.pytest]`` block. No event-loop fixture: ``asyncio_mode = "auto"`` plus
``asyncio_default_fixture_loop_scope = "function"`` means plain ``async def`` fixtures
work and an ``event_loop`` override would warn (and ``filterwarnings = error`` would turn
that warning into a failure). No ``asyncio.sleep``-based timing.
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import logging
import os
import re
import sys
import time
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

try:  # pragma: no cover - which branch runs depends on how pytest was invoked
    import app
except ImportError:  # pragma: no cover - only when ``app`` is not importable yet
    # The suite is documented to run both as ``cd backend && pytest tests/...`` and as
    # ``pytest backend/tests/...`` from the repository root. ``pythonpath = ["."]`` in
    # backend/pyproject.toml covers both, and this guard covers a caller that reached
    # this file with neither, using the same rule and nothing else: no environment read
    # happens at import time.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    import app  # noqa: F401 - the import is the guard's whole purpose

import httpx
import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config as AlembicConfig
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool
from starlette.datastructures import URL, Address, Headers, QueryParams, State
from starlette.requests import cookie_parser
from starlette.websockets import WebSocketDisconnect, WebSocketState

from app import main as app_main
from app import settings as settings_module
from app.agent_hub import protocol as hub_protocol
from app.agent_hub import registry as hub_registry
from app.db import models
from app.db import session as db_session_module
from app.influx import client as influx_client
from app.schemas.agent import (
    AgentReport,
    ConnectionInfo,
    ContainerInfo,
    CpuMetrics,
    DiskMetrics,
    InterfaceInfo,
    InventoryBlock,
    ListeningPort,
    LogSourceInfo,
    MemMetrics,
    MetricsBlock,
    NetMetrics,
    ProcessInfo,
    ServiceCheckResult,
    ServiceSignalIn,
    SystemdUnit,
)
from app.schemas.common import AppError, ErrorCode, new_ulid
from app.security import jwt as jwt_security
from app.security import passwords, ratelimit, tickets, tokens
from app.security.allowlist import validate_host_name
from app.services import (
    actions,
    alerting,
    config_sync,
    deployments,
    discovery,
    ingest,
    logs,
    realtime,
    topology,
)
from app.services import notifications as notifications_service
from app.settings import Settings, get_settings, redact, reset_settings_cache
from app.workers import scheduler as scheduler_module
from app.workers import topology_worker

__all__ = [
    "BASE_ENV",
    "SECRET_ENV_KEYS",
    "BackgroundLoops",
    "Clock",
    "FakeAgentRegistry",
    "FakeInflux",
    "FakeStreamHandle",
    "FakeWebSocket",
    "Users",
    "agent_headers",
    "assert_close_code",
    "login",
    "mint_ticket",
    "refresh_cookie",
    "run_ws_handler",
    "wrong_agent_headers",
]

# ---------------------------------------------------------------------------------------
# Test values. Every credential-shaped constant below is unmistakably a test value: it
# carries the ``test-`` prefix and the words ``not-a-real``, so a reviewer, a secret
# scanner and the ``secrets_are_obviously_fake`` guard can all tell it from a real one.
# The environment *keys* are the real names from plan 0.4.7, because ``app.settings``
# reads them.
# ---------------------------------------------------------------------------------------

TEST_JWT_SECRET = "test-jwt-secret-not-a-real-key-0000000000000000"
TEST_AGENT_TOKEN_PEPPER = "test-agent-token-pepper-not-a-real-key-0000"
TEST_INFLUX_TOKEN = "test-influx-token-not-a-real-one"
TEST_SLACK_WEBHOOK_URL = (
    "https://hooks.slack.test/services/T00000000/B00000000/test-webhook-not-a-real"
)
TEST_SMTP_USERNAME = "test-smtp-user-not-a-real"
TEST_SMTP_PASSWORD = "test-smtp-password-not-a-real"
TEST_BOOTSTRAP_ADMIN_EMAIL = "admin@example.test"
TEST_BOOTSTRAP_ADMIN_PASSWORD = "test-bootstrap-admin-not-a-real-pw"
TEST_USER_PASSWORD = "test-user-password-not-a-real-0000"
TEST_ALERT_RECIPIENT = "oncall@example.test"

#: The environment every test runs in, keyed by the real AAP 0.4.7 variable names.
#: ``FLEETVIEW_DATABASE_URL`` is resolved separately (see ``base_env``), and
#: ``FLEETVIEW_SMTP_USERNAME``/``FLEETVIEW_SMTP_PASSWORD`` are deliberately absent so the
#: local-relay path is the default; ``settings_factory`` re-adds them for the
#: "channel enabled with credentials" case.
BASE_ENV: dict[str, str] = {
    "FLEETVIEW_JWT_SECRET": TEST_JWT_SECRET,
    "FLEETVIEW_AGENT_TOKEN_PEPPER": TEST_AGENT_TOKEN_PEPPER,
    "FLEETVIEW_INFLUX_URL": "http://localhost:8086",
    "FLEETVIEW_INFLUX_TOKEN": TEST_INFLUX_TOKEN,
    "FLEETVIEW_INFLUX_ORG": "fleetview-test",
    "FLEETVIEW_INFLUX_BUCKET_RAW": "fleetview_raw",
    "FLEETVIEW_INFLUX_BUCKET_5M": "fleetview_5m",
    "FLEETVIEW_INFLUX_BUCKET_1H": "fleetview_1h",
    "FLEETVIEW_SMTP_HOST": "localhost",
    "FLEETVIEW_SMTP_PORT": "1025",
    "FLEETVIEW_SMTP_STARTTLS": "false",
    "FLEETVIEW_SMTP_FROM": "fleetview@example.test",
    "FLEETVIEW_SLACK_WEBHOOK_URL": TEST_SLACK_WEBHOOK_URL,
    "FLEETVIEW_LOG_RETENTION_DAYS": "14",
    "FLEETVIEW_PTY_MAX_SESSION_SECONDS": "28800",
    "FLEETVIEW_PUBLIC_URL": "http://localhost:8000",
    "FLEETVIEW_CORS_ORIGINS": "http://localhost:5173",
    "FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL": TEST_BOOTSTRAP_ADMIN_EMAIL,
    "FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD": TEST_BOOTSTRAP_ADMIN_PASSWORD,
}

#: The variables in :data:`BASE_ENV` whose value is a credential or an endpoint that
#: carries one. ``secrets_are_obviously_fake`` reads this list, and so does anything
#: that needs to redact the environment it reports.
SECRET_ENV_KEYS: tuple[str, ...] = (
    "FLEETVIEW_JWT_SECRET",
    "FLEETVIEW_AGENT_TOKEN_PEPPER",
    "FLEETVIEW_INFLUX_TOKEN",
    "FLEETVIEW_SLACK_WEBHOOK_URL",
    "FLEETVIEW_SMTP_USERNAME",
    "FLEETVIEW_SMTP_PASSWORD",
    "FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD",
)

#: Longest credential a test value may be. Real secrets are long random strings; a value
#: past this bound in a file that documents ``not-a-real`` constants is not a test value.
_MAX_TEST_SECRET_LENGTH = 80

#: The marker pair every secret-shaped test value must carry.
_FAKE_SECRET_MARKERS = ("test-", "not-a-real")

#: A run of base64/url-safe characters long enough to be a credential or a key blob.
_BASE64_BLOB = re.compile(r"[A-Za-z0-9+/=_-]{32,}")

_BACKEND_ROOT = Path(__file__).resolve().parents[1]
_ALEMBIC_INI = _BACKEND_ROOT / "alembic.ini"

#: The DSN used when neither a test-only variable nor ``FLEETVIEW_DATABASE_URL`` names a
#: database. ``fleetview_test`` rather than the default ``fleetview`` database on purpose:
#: ``db_clean`` truncates what it connects to, so a run that exported nothing never lands
#: on the database a local stack seeds. CI and the documented local run export
#: ``FLEETVIEW_DATABASE_URL``, and the fixtures use that database.
_DEFAULT_TEST_DSN = "postgresql+asyncpg://fleetview:fleetview@localhost:5432/fleetview_test"

#: Variables consulted for the test DSN, in order. The first two are the test-only names;
#: the third is the DSN the running product uses, so a CI job that sets only that one
#: still has a database for the fixtures below.
_DATABASE_URL_VARIABLES = (
    "FLEETVIEW_TEST_DATABASE_URL",
    "TEST_DATABASE_URL",
    "FLEETVIEW_DATABASE_URL",
)

#: The partial unique index on open alert instances (plan 0.7.2, revision 0003). A schema
#: without it would let a second instance open for one ``(host, rule, target)``, so its
#: absence is a broken migration rather than a missing nicety.
_OPEN_ALERT_INDEX = "uq_alert_instances_open"

#: Tables the truncation must leave alone: Alembic's own bookkeeping, and the partition
#: children (which ``TRUNCATE`` on the parent already covers).
_TRUNCATE_EXCLUDED = frozenset({"alembic_version"})

_DATABASE_FIXTURE_NAMES = frozenset({"db_engine", "db_session", "app_instance"})

_ROLES: tuple[str, ...] = ("admin", "operator", "viewer")

_host_sequence = itertools.count(1)
_user_sequence = itertools.count(1)
_rule_sequence = itertools.count(1)


def _configured_database_url() -> str | None:
    """Return the DSN the run exported, or ``None`` when no variable names one.

    ``FLEETVIEW_TEST_DATABASE_URL`` wins, then ``TEST_DATABASE_URL``, then
    ``FLEETVIEW_DATABASE_URL``. The built-in default is deliberately not part of this
    answer: the integration modules skip themselves on an unset ``FLEETVIEW_DATABASE_URL``,
    so a run that exported nothing must come back empty-handed here.
    """
    for variable in _DATABASE_URL_VARIABLES:
        value = os.environ.get(variable, "").strip()
        if value:
            return value
    return None


def _resolve_test_database_url() -> str:
    """Return the DSN the database fixtures connect to.

    The exported DSN :func:`_configured_database_url` names, else the built-in
    ``fleetview_test`` DSN. Every database fixture opens its connection with the returned
    DSN and ``db_clean`` truncates the tables in it.
    """
    return _configured_database_url() or _DEFAULT_TEST_DSN


def _database_fixture_hint(dsn: str) -> str:
    """Return the command that creates the database ``dsn`` names, for an error message.

    One sentence an operator can paste: the throwaway container the clone instructions
    publish, with the database created beside the default one ``POSTGRES_DB`` makes. The
    fixtures resolve their DSN from ``FLEETVIEW_TEST_DATABASE_URL``, then
    ``TEST_DATABASE_URL``, then ``FLEETVIEW_DATABASE_URL``, then the built-in
    ``fleetview_test`` DSN.
    """
    return (
        "Start a PostgreSQL 17 service container for the suite and point "
        "FLEETVIEW_TEST_DATABASE_URL, TEST_DATABASE_URL or FLEETVIEW_DATABASE_URL at it "
        "(the first of the three that is set wins), for example:\n"
        "  docker run -d --name fleetview-test-pg -e POSTGRES_USER=fleetview "
        "-e POSTGRES_PASSWORD=fleetview -e POSTGRES_DB=fleetview_test "
        "-p 5432:5432 postgres:17.12-alpine3.25\n"
        "  export FLEETVIEW_TEST_DATABASE_URL="
        "postgresql+asyncpg://fleetview:fleetview@127.0.0.1:5432/fleetview_test\n"
        f"(the fixtures would connect to {dsn})"
    )


# ---------------------------------------------------------------------------------------
# Phase 2 — environment and settings
# ---------------------------------------------------------------------------------------


@pytest.fixture(scope="session", autouse=True)
def base_env() -> Iterator[None]:
    """Pin the whole AAP 0.4.7 environment for the session, then restore it.

    ``app.settings`` is the only configuration source in the product, and it reads the
    process environment, so the environment is what a test configures. The values are
    written to ``os.environ`` directly rather than through ``monkeypatch``: this fixture
    is session-scoped and ``monkeypatch`` is function-scoped, and every variable written
    here is restored in the teardown below.

    ``FLEETVIEW_DATABASE_URL`` keeps a value the operator already exported — that is the
    database the existing integration modules read for themselves — and takes a test-only
    DSN (``FLEETVIEW_TEST_DATABASE_URL`` or ``TEST_DATABASE_URL``) when one was exported
    and it was not. When no DSN variable was exported it stays unset, because those
    integration modules skip themselves on an unset ``FLEETVIEW_DATABASE_URL`` (README.md,
    Makefile); the fixtures that build ``Settings`` supply the resolved DSN themselves.
    """
    previous: dict[str, str | None] = {}

    def _set(key: str, value: str) -> None:
        previous[key] = os.environ.get(key)
        os.environ[key] = value

    try:
        for key, value in BASE_ENV.items():
            _set(key, value)
        if not os.environ.get("FLEETVIEW_DATABASE_URL", "").strip():
            exported = _configured_database_url()
            if exported is not None:
                _set("FLEETVIEW_DATABASE_URL", exported)
        # The first get_settings() of the session must see the values above, and no
        # cached configuration from before them may survive.
        reset_settings_cache()
        yield
    finally:
        for key, old in previous.items():
            if old is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = old
        reset_settings_cache()


@pytest.fixture(scope="session")
def test_database_url() -> str:
    """The DSN the database fixtures use, resolved as the module's resolver documents.

    ``FLEETVIEW_TEST_DATABASE_URL`` first, then ``TEST_DATABASE_URL``, then the
    ``FLEETVIEW_DATABASE_URL`` the run exported (CI and the documented local run), then
    the built-in ``fleetview_test`` DSN.
    """
    return _resolve_test_database_url()


@pytest.fixture(scope="session", autouse=True)
def secrets_are_obviously_fake() -> None:
    """Refuse a run whose fixture environment carries a credential that may be real.

    The guard exists for one failure mode: a real token pasted into this file would
    otherwise be committed and printed in a CI log. It checks the two things that make a
    value unmistakably fake — the ``test-``/``not-a-real`` markers and a length no real
    secret in this suite would have — plus a coarse entropy smell: no run of base64
    characters long enough to be a key may appear outside a value already marked.
    """
    for key in SECRET_ENV_KEYS:
        value = BASE_ENV.get(key)
        if value is None:
            continue
        for marker in _FAKE_SECRET_MARKERS:
            assert marker in value, (
                f"{key} in tests/conftest.py carries no {marker!r} marker, so the suite "
                "cannot tell it from a real credential"
            )
        assert len(value) <= _MAX_TEST_SECRET_LENGTH, (
            f"{key} is longer than {_MAX_TEST_SECRET_LENGTH} characters, which no marked "
            "test value needs"
        )
        # The markers are stripped before the entropy smell: a marked value is allowed
        # to look random, an unmarked one is not.
        blob = _BASE64_BLOB.search(value.replace("not-a-real", ""))
        assert blob is None or "test-" in value, (
            f"{key} holds what looks like a real base64 credential"
        )


@pytest.fixture(scope="session")
def settings(base_env: None, test_database_url: str) -> Settings:
    """The validated ``Settings`` the whole session runs against.

    Taken from :func:`app.settings.get_settings` rather than built again, so the object
    every fixture and every test shares is the one the application would resolve for
    itself. Nothing below re-reads ``os.environ``: configuration arrives through this
    fixture or through ``get_settings()``.

    ``Settings`` demands a database DSN, and a run that exported none leaves
    ``FLEETVIEW_DATABASE_URL`` unset so the integration modules skip themselves; the
    resolved test DSN is therefore written for the build and the environment put back.
    """
    previous = os.environ.get("FLEETVIEW_DATABASE_URL")
    if not (previous or "").strip():
        os.environ["FLEETVIEW_DATABASE_URL"] = test_database_url
    try:
        reset_settings_cache()
        return get_settings()
    finally:
        if not (previous or "").strip():
            if previous is None:
                os.environ.pop("FLEETVIEW_DATABASE_URL", None)
            else:
                os.environ["FLEETVIEW_DATABASE_URL"] = previous


def _environment_key(field_name: str) -> str:
    """Return the ``FLEETVIEW_*`` variable that configures ``Settings.<field_name>``.

    Read off the model's ``validation_alias`` instead of keeping a second transcription of
    plan 0.4.7 in this file: a field added to ``Settings`` becomes addressable here
    without an edit.
    """
    alias = Settings.model_fields[field_name].validation_alias
    if not isinstance(alias, str):
        raise RuntimeError(
            f"Settings.{field_name} declares no single environment variable, so it cannot "
            "be overridden through settings_factory"
        )
    return alias


@pytest.fixture
def settings_factory(base_env: None) -> Callable[..., Settings]:
    """Build a ``Settings`` from the session environment with named overrides applied.

    Keywords are either a ``Settings`` field name (``jwt_secret``) or a full environment
    key (``FLEETVIEW_JWT_SECRET``); a value of ``None`` removes the variable for the
    build. Only the named variables change, and the environment is restored before this
    function returns, so a validation case can construct an invalid configuration and the
    process configuration is never left mutated. A ``ValueError``/``ValidationError``
    propagates with the variable's name in it, which is what ``app.settings`` promises
    and what ``unit/test_settings*.py`` asserts.

    When the run exported no database DSN — which leaves ``FLEETVIEW_DATABASE_URL`` unset
    so the integration modules skip themselves — the build takes the resolved test DSN
    unless the case names the database itself, so a case about another field still
    validates that field.
    """

    def _build(**overrides: object) -> Settings:
        saved: dict[str, str | None] = {}
        try:
            if (
                not os.environ.get("FLEETVIEW_DATABASE_URL", "").strip()
                and "FLEETVIEW_DATABASE_URL" not in overrides
                and "database_url" not in overrides
            ):
                saved["FLEETVIEW_DATABASE_URL"] = os.environ.get("FLEETVIEW_DATABASE_URL")
                os.environ["FLEETVIEW_DATABASE_URL"] = _resolve_test_database_url()
            for name, value in overrides.items():
                key = name if name.startswith("FLEETVIEW_") else _environment_key(name)
                saved[key] = os.environ.get(key)
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = str(value)
            reset_settings_cache()
            return Settings()
        finally:
            for key, old in saved.items():
                if old is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = old
            reset_settings_cache()

    return _build


# ---------------------------------------------------------------------------------------
# Phase 3 — a real PostgreSQL, built by the real migrations
# ---------------------------------------------------------------------------------------

# The DSN the schema was built for. Running the migrations is the expensive part of a
# session, so they run once; recording which DSN they ran against means a test that
# switches database gets the schema it needs instead of trusting the note above.
_schema_dsn: str | None = None


def _needs_database(request: pytest.FixtureRequest) -> bool:
    """Whether the requesting test asks for anything that reads or writes PostgreSQL.

    The schema build and the truncation are autouse, and a unit test must not need a
    database — ``pytest tests/unit`` is documented to run without one. Both therefore act
    only where the test's own fixture closure names a database-backed fixture, which
    includes every fixture of this file that opens a session.
    """
    return bool(_DATABASE_FIXTURE_NAMES & set(request.fixturenames))


@dataclass(frozen=True)
class _LoggingSnapshot:
    """The logging state the in-process migration must not leave behind.

    ``alembic/env.py`` calls ``fileConfig`` on its ini, which replaces the root logger's
    handlers and level; a later test that asserts on log records would inherit them.
    """

    root_level: int
    root_handlers: tuple[logging.Handler, ...]
    named: tuple[tuple[str, int, tuple[logging.Handler, ...]], ...]


_NAMED_LOGGERS = ("sqlalchemy.engine", "alembic")


def _snapshot_logging() -> _LoggingSnapshot:
    """Record the root logger and the two loggers ``alembic.ini`` configures."""
    root = logging.getLogger()
    named = tuple(
        (name, logging.getLogger(name).level, tuple(logging.getLogger(name).handlers))
        for name in _NAMED_LOGGERS
    )
    return _LoggingSnapshot(root.level, tuple(root.handlers), named)


def _restore_logging(snapshot: _LoggingSnapshot) -> None:
    """Put the recorded handlers and levels back, replacing whatever the migration left."""
    root = logging.getLogger()
    root.handlers[:] = list(snapshot.root_handlers)
    root.setLevel(snapshot.root_level)
    for name, level, handlers in snapshot.named:
        logger = logging.getLogger(name)
        logger.handlers[:] = list(handlers)
        logger.setLevel(level)


#: The loggers the application lifespan's logging setup touches. ``configure_logging``
#: attaches its JSON handler to the root logger and may raise its level;
#: ``app.settings.install_log_redaction`` attaches its filter to the root logger, to the
#: loggers in ``app.settings._REDACTED_LOGGER_NAMES`` and to the handlers they hold. The
#: application loggers are named beside those so a handler a test attached to one of them
#: comes back with the filter list it had.
_LIFESPAN_LOGGER_NAMES: tuple[str, ...] = (
    "",
    "uvicorn",
    "uvicorn.error",
    "uvicorn.access",
    "uvicorn.asgi",
    "sqlalchemy.engine",
    "influxdb_client",
    "httpx",
    "aiosmtplib",
    "app",
    "app.api",
    "app.services",
    "app.workers",
)


@dataclass(frozen=True)
class _ProcessLogging:
    """The process-global logging state the application lifespan replaces.

    Two of the lifespan's startup steps rewrite process state rather than something a
    fixture owns: ``app.main.configure_logging`` attaches the JSON handler to the root
    logger, and ``app.settings.install_log_redaction`` installs its log-record factory over
    the one it replaced and keeps that replaced factory as its delegate. Neither is undone
    by the lifespan's shutdown, and both outlive the test that entered it.

    The fixture below therefore snapshots this state before the lifespan and puts it back
    afterwards, so a later test that inspects or extends the record-factory chain starts
    from the state the process began in, whatever a previous test's lifespan installed.
    """

    record_factory: Any
    record_factory_delegate: Any
    loggers: tuple[
        tuple[str, int, bool, tuple[logging.Handler, ...], tuple[logging.Filter, ...]], ...
    ]
    handler_filters: tuple[tuple[logging.Handler, tuple[logging.Filter, ...]], ...]


def _snapshot_process_logging() -> _ProcessLogging:
    """Record every logging attribute the lifespan's setup may replace."""
    loggers: list[
        tuple[str, int, bool, tuple[logging.Handler, ...], tuple[logging.Filter, ...]]
    ] = []
    handler_filters: dict[int, tuple[logging.Handler, tuple[logging.Filter, ...]]] = {}
    for name in _LIFESPAN_LOGGER_NAMES:
        logger = logging.getLogger(name)
        loggers.append(
            (name, logger.level, logger.propagate, tuple(logger.handlers), tuple(logger.filters))
        )
        for handler in logger.handlers:
            handler_filters.setdefault(id(handler), (handler, tuple(handler.filters)))
    return _ProcessLogging(
        record_factory=logging.getLogRecordFactory(),
        # The delegate is the factory ``install_log_redaction`` chips away from the one it
        # installed, so restoring the factory alone would leave the redacting factory's
        # replacement pointing at a wrapper the restored factory no longer leads to.
        record_factory_delegate=settings_module._record_factory_delegate,
        loggers=tuple(loggers),
        handler_filters=tuple(handler_filters.values()),
    )


def _restore_process_logging(snapshot: _ProcessLogging) -> None:
    """Put back the record factory, its delegate, the loggers and the handler filters."""
    settings_module._record_factory_delegate = snapshot.record_factory_delegate
    logging.setLogRecordFactory(snapshot.record_factory)
    for name, level, propagate, handlers, filters in snapshot.loggers:
        logger = logging.getLogger(name)
        logger.setLevel(level)
        logger.propagate = propagate
        logger.handlers[:] = list(handlers)
        logger.filters[:] = list(filters)
    for handler, filters in snapshot.handler_filters:
        handler.filters[:] = list(filters)


async def _probe_database(dsn: str) -> None:
    """``SELECT 1`` against ``dsn``, refusing loudly rather than skipping.

    A skip would let the suite pass against nothing — the coverage gates would report
    full marks for a run that executed no database test — which is the failure mode plan
    0.14.2 exists to prevent. The message names the variable and the command that fixes
    it, and the DSN it prints goes through :func:`app.settings.redact` because it carries
    a password.
    """
    engine = create_async_engine(dsn, poolclass=NullPool)
    try:
        async with engine.connect() as connection:
            await connection.execute(sa.text("SELECT 1"))
    except Exception as error:
        raise RuntimeError(
            "the database fixtures in tests/conftest.py need a real PostgreSQL: "
            f"{type(error).__name__} connecting to {redact(dsn)}. "
            f"{_database_fixture_hint(redact(dsn))}"
        ) from None
    finally:
        await engine.dispose()


def _upgrade_to_head(dsn: str) -> None:
    """Run ``alembic upgrade head`` against ``dsn`` through the repository's own ini.

    ``alembic/env.py`` resolves its DSN from :func:`app.settings.database_url_from_env` —
    the environment, not ``sqlalchemy.url`` — and overwrites the config's value with it,
    so the caller sets ``FLEETVIEW_DATABASE_URL`` around this call. The ini is read from
    ``backend/`` because ``script_location`` and ``prepend_sys_path`` resolve from its own
    directory, which is what makes the same file work from the repository root and from
    the runtime image.
    """
    config = AlembicConfig(str(_ALEMBIC_INI))
    escaped = dsn.replace("%", "%%")
    config.set_main_option("sqlalchemy.url", escaped)
    command.upgrade(config, "head")


async def _assert_schema_fingerprint(dsn: str) -> None:
    """Assert the three schema facts the plan's behaviour depends on.

    A drifted schema fails here, on the way in, instead of surfacing as an obscure failure
    in the middle of a test: the partial unique index that keeps one open alert instance
    per ``(host, rule, target)``, the partitioned ``log_entries`` parent, and the
    ``ensure_log_partition(date)`` helper the ingest path and the partition worker both
    call.
    """
    engine = create_async_engine(dsn, poolclass=NullPool)
    try:
        async with engine.connect() as connection:
            indexdef = (
                await connection.execute(
                    sa.text("SELECT indexdef FROM pg_indexes WHERE indexname = :name"),
                    {"name": _OPEN_ALERT_INDEX},
                )
            ).scalar_one_or_none()
            assert indexdef is not None, (
                f"the partial unique index {_OPEN_ALERT_INDEX} is missing: the migrations "
                "did not reach head, or revision 0003 was altered"
            )
            assert "state" in indexdef and "resolved" in indexdef, (
                f"{_OPEN_ALERT_INDEX} is not partial on state <> 'resolved': {indexdef}"
            )
            parent = (
                await connection.execute(sa.text("SELECT to_regclass('log_entries')::text"))
            ).scalar_one()
            assert parent is not None, "the partitioned log_entries parent table is missing"
            await connection.execute(sa.text("SELECT ensure_log_partition(CURRENT_DATE)"))
            await connection.commit()
    finally:
        await engine.dispose()


async def _create_schema(dsn: str) -> None:
    """Probe, migrate and fingerprint one database.

    The migrations run in a worker thread because Alembic's ``env.py`` drives its own
    event loop with ``asyncio.run``, which cannot be called from the running one.
    """
    await _probe_database(dsn)
    saved = os.environ.get("FLEETVIEW_DATABASE_URL")
    snapshot = _snapshot_logging()
    os.environ["FLEETVIEW_DATABASE_URL"] = dsn
    try:
        await asyncio.to_thread(_upgrade_to_head, dsn)
    finally:
        if saved is None:
            os.environ.pop("FLEETVIEW_DATABASE_URL", None)
        else:
            os.environ["FLEETVIEW_DATABASE_URL"] = saved
        _restore_logging(snapshot)
    await _assert_schema_fingerprint(dsn)


@pytest.fixture(autouse=True)
async def schema(request: pytest.FixtureRequest, test_database_url: str) -> AsyncIterator[None]:
    """Build the schema once per session with the real migrations, for database tests.

    Session-scoped work in a function-scoped fixture on purpose: ``backend/pyproject.toml``
    pins ``asyncio_default_fixture_loop_scope = "function"``, so a session-scoped *async*
    fixture would run on a different event loop than the asyncpg connections of the tests
    it serves. The work happens once because the DSN it ran for is remembered.

    A test whose closure names no database fixture is untouched, which is what keeps
    ``pytest tests/unit`` runnable with no PostgreSQL.
    """
    global _schema_dsn
    if _needs_database(request) and _schema_dsn != test_database_url:
        await _create_schema(test_database_url)
        _schema_dsn = test_database_url
    yield


@pytest.fixture
async def db_engine(schema: None, test_database_url: str) -> AsyncIterator[AsyncEngine]:
    """A NullPool async engine on the test database, disposed when the test ends.

    ``NullPool`` opens a connection per checkout rather than pooling one, which keeps a
    connection from outliving the event loop that opened it and makes the truncation below
    cheap: there is no pooled connection to invalidate.

    Application code under test resolves its configuration through ``get_settings()``,
    which needs ``FLEETVIEW_DATABASE_URL``. A run that exported no DSN leaves that
    variable unset so the integration modules skip themselves, so for the duration of the
    test that holds this engine it is pointed at the same test DSN and put back after.
    """
    previous = os.environ.get("FLEETVIEW_DATABASE_URL")
    seeded = not (previous or "").strip()
    if seeded:
        os.environ["FLEETVIEW_DATABASE_URL"] = test_database_url
        reset_settings_cache()
    engine = create_async_engine(test_database_url, poolclass=NullPool)
    try:
        yield engine
    finally:
        await engine.dispose()
        if seeded:
            if previous is None:
                os.environ.pop("FLEETVIEW_DATABASE_URL", None)
            else:
                os.environ["FLEETVIEW_DATABASE_URL"] = previous
            reset_settings_cache()


@pytest.fixture
async def db_session(db_engine: AsyncEngine) -> AsyncIterator[AsyncSession]:
    """One ``AsyncSession`` for the test, with the application's ``expire_on_commit``.

    ``expire_on_commit=False`` matches ``app.db.session.get_sessionmaker``: services return
    ORM rows after committing, and an expiring commit would make the first attribute read
    attempt a lazy refresh the async engine cannot perform.

    The teardown closes the session through :func:`_close_db_session`, which waits for a
    transaction still in flight on it to settle: the application shares this session, so a
    task it left winding down can be committing on it when the fixture finalises.
    """
    factory = async_sessionmaker(bind=db_engine, expire_on_commit=False)
    session = factory()
    try:
        yield session
    finally:
        await _close_db_session(session)


#: How long ``db_session``'s teardown gives a transaction still in flight on the session
#: to settle before the close is attempted once more and allowed to raise. The wait only
#: happens in the race it exists for — a task the application left winding down is inside
#: a ``commit()`` — so a teardown that finds the session idle pays nothing.
_SESSION_CLOSE_SETTLE_SECONDS = 2.0

#: One turn of the event loop between close attempts, long enough for the loop to poll
#: and dispatch the I/O that completes the commit being unwound.
_SESSION_CLOSE_SETTLE_TURN_SECONDS = 0.005


async def _close_db_session(session: AsyncSession) -> None:
    """Close the test's session once no transaction on it is still in flight.

    ``app_instance`` points the application's ``session_scope()`` at this one session, so
    a task the application left winding down — a shutdown step cancelled at its budget, a
    worker or presence task it gave up on — can still be inside a ``commit()`` when this
    fixture finalises. SQLAlchemy refuses to close a session whose commit is in progress
    (``IllegalStateChangeError``), and that commit moves on over later turns of the event
    loop: the guard rejects the close before changing anything, so yielding to the loop
    and closing again once the transaction has settled is what makes the teardown
    deterministic (plan 0.14.2).

    The wait is bounded, and it hides nothing: a session whose transaction never settles
    is closed anyway after the deadline and the close raises whatever state is left.
    """
    deadline = time.monotonic() + _SESSION_CLOSE_SETTLE_SECONDS
    while True:
        try:
            await session.close()
            return
        except sa.exc.IllegalStateChangeError:
            if time.monotonic() >= deadline:
                raise
            await asyncio.sleep(_SESSION_CLOSE_SETTLE_TURN_SECONDS)


def _truncate_statement() -> sa.TextClause:
    """The single statement that empties every application table.

    The table list comes from the ORM metadata rather than from a written-out list, so a
    table added to the product is covered without an edit here. ``TRUNCATE`` on the
    ``log_entries`` parent covers its day partitions too, and ``CASCADE`` makes the order
    of the identifiers irrelevant.
    """
    names = [
        f'"{table.name}"'
        for table in models.Base.metadata.sorted_tables
        if table.name not in _TRUNCATE_EXCLUDED
    ]
    return sa.text(f"TRUNCATE TABLE {', '.join(names)} RESTART IDENTITY CASCADE")


@pytest.fixture(autouse=True)
async def db_clean(
    request: pytest.FixtureRequest, schema: None, test_database_url: str
) -> AsyncIterator[None]:
    """Empty every application table before a database-backed test runs.

    Truncation rather than transaction rollback: see the module docstring. Before the test
    rather than after it, so the data a failing test left behind is the next test's
    starting point for one call and a passing test never sees its predecessor's rows.

    The truncation opens an engine of its own instead of borrowing ``db_session``: a
    fixture cannot resolve an async fixture through ``request.getfixturevalue`` — pytest-
    asyncio runs each async fixture's setup on its own runner, which refuses to start while
    the loop of the fixture asking is already running. An engine costs nothing until it
    connects, and it keeps this fixture independent of the order the test's own fixtures are
    built in.

    Request ``db_keep`` to opt out, for a test that needs a preloaded row set written once.
    """
    if _needs_database(request) and "db_keep" not in request.fixturenames:
        engine = create_async_engine(test_database_url, poolclass=NullPool)
        try:
            async with engine.begin() as connection:
                await connection.execute(_truncate_statement())
        finally:
            await engine.dispose()
    yield


@pytest.fixture
def db_keep() -> None:
    """Opt out of ``db_clean`` for one test: request this beside your database fixtures.

    The escape hatch exists for a test that needs a row set built before it runs — a
    module-scoped fixture of its own, say. Every other test relies on the truncation,
    which is what makes the suite order-independent.
    """
    return None


def _session_scope_replacement(session: AsyncSession) -> Callable[[], Any]:
    """Return a ``session_scope``-shaped factory that yields ``session``.

    Code that opens its own session — ``app.services.actions``, the audit trail, the
    workers, ``app.main``'s uptime repair — reaches it through
    ``app.db.session.session_scope()``. Replacing it with a scope over the test's session
    is what makes those writes visible to the test's assertion, and keeps the transaction
    boundary the real one has: commit on a clean exit, roll back on the way out of an
    exception.
    """

    @asynccontextmanager
    async def _scope() -> AsyncIterator[AsyncSession]:
        try:
            yield session
            await session.commit()
        except BaseException:
            with contextlib.suppress(Exception):
                await session.rollback()
            raise

    return _scope


def _override_request_session(application: FastAPI, session: AsyncSession) -> None:
    """Point the request-scoped session dependency at the test's session.

    ``app/api/deps.py`` re-exports ``app.db.session.get_session`` and every router takes it
    through that re-export, so the dependency key is the function itself, which is
    object-identical in both modules.
    """

    async def _dependency() -> AsyncIterator[AsyncSession]:
        yield session

    application.dependency_overrides[db_session_module.get_session] = _dependency


# ---------------------------------------------------------------------------------------
# Patching a collaborator that other modules imported by name
# ---------------------------------------------------------------------------------------


class _BindingPatcher:
    """Replace module attributes and put every one of them back, in reverse order.

    Deliberately not the ``monkeypatch`` fixture: the restore order has to be explicit.
    A fake must be removed *before* the module's own reset hook runs, because a reset hook
    such as ``app.influx.client.reset_influx_cache`` calls ``cache_clear()`` on whatever its
    module holds under the name — which is the fake, not the lru-cached function, while it
    is installed.
    """

    def __init__(self) -> None:
        self._undo: list[tuple[Any, str, Any]] = []

    def set(self, target: Any, attribute: str, value: Any) -> None:
        """Replace ``target.attribute`` and remember what stood there.

        ``target`` is usually a module, and is a class when the attribute is a method —
        ``app.workers.scheduler.Scheduler.start`` is replaced that way.
        """
        self._undo.append((target, attribute, getattr(target, attribute)))
        setattr(target, attribute, value)

    def replace_every_binding(self, original: Any, attribute: str, value: Any) -> list[str]:
        """Also replace ``attribute`` in every ``app`` module that bound it by name.

        ``from app.influx.client import get_influx`` and ``from app.agent_hub.registry
        import registry`` copy the reference into the importing module, so replacing the
        attribute in the defining module alone leaves those callers on the real object.
        The bindings are discovered across ``sys.modules`` instead of from a written-out
        list, which keeps working when a module adds the import.

        The match is by object identity *or* by declared type, because a reset hook
        (``reset_registry()``, which ``reset_singletons`` calls before every test) rebinds
        the singleton in its own module: from then on the module attribute and the aliases
        an importer holds are two different objects of the same type, and matching on
        identity alone would silently leave the aliases on the old one.
        """
        patched: list[str] = []
        for module in list(sys.modules.values()):
            name = getattr(module, "__name__", None)
            if not isinstance(name, str) or not (name == "app" or name.startswith("app.")):
                continue
            candidate = getattr(module, attribute, None)
            if candidate is None or candidate is value:
                continue
            if candidate is original or type(candidate) is type(original):
                self.set(module, attribute, value)
                patched.append(name)
        return patched

    def restore(self) -> None:
        """Put every replaced attribute back; idempotent."""
        for module, attribute, original in reversed(self._undo):
            setattr(module, attribute, original)
        self._undo.clear()


def _storage_unavailable(message: str = "the time-series store is unavailable") -> AppError:
    """The ``503 storage_unavailable`` a failed store boundary raises (plan 0.3.3)."""
    return AppError(code=ErrorCode.storage_unavailable, message=message, status_code=503)


def _agent_offline(host_id: str) -> AppError:
    """The ``503 agent_offline`` a host with no control channel raises."""
    return AppError(
        code=ErrorCode.agent_offline,
        message="agent offline",
        status_code=503,
        details={"host_id": host_id},
    )


def _agent_error(message: str) -> AppError:
    """The ``502 agent_error`` an agent refusal or stream failure raises."""
    return AppError(code=ErrorCode.agent_error, message=message, status_code=502)


# ---------------------------------------------------------------------------------------
# Phase 4 — InfluxDB, faked at app.influx.client.get_influx
# ---------------------------------------------------------------------------------------


class FakeInflux:
    """A stand-in for :class:`app.influx.client.InfluxStore` at the store boundary.

    Every write the application makes is recorded, so an integration test can prove that
    evaluation ran before the write (make ``write_samples`` fail and the alert transition
    and delivery row still exist) and that a duplicate report still writes its samples at
    its original ``collected_at``. Queries are recorded verbatim and answered from a
    scripted list, so a chart test states the records it expects without a Flux parser.

    The fake never reads, stores or prints the InfluxDB token: the token belongs to the
    store, and a fake that held one would be a place for a credential to leak from.
    """

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings
        self.batches: list[list[Any]] = []
        self.queries: list[str] = []
        self.ensure_buckets_calls = 0
        self.ensure_tasks_calls = 0
        self.healthy = True
        self.bootstrap_error: str | None = None
        self.closed = False
        self._failing = False
        self._responses: list[tuple[str, list[Any]]] = []
        self._errors: list[tuple[str, AppError]] = []

    # --- the store surface the application calls -------------------------------------
    def build_points(self, report: AgentReport) -> list[Any]:
        """Delegate to the real builder: point construction is production logic."""
        return influx_client.build_points(report)

    async def write_samples(self, points: Sequence[Any]) -> None:
        """Record one batch, or fail with ``storage_unavailable`` while failing."""
        if self._failing:
            raise _storage_unavailable()
        self.batches.append(list(points))

    async def query(self, flux: str) -> list[Any]:
        """Answer from the scripted list, or fail with ``storage_unavailable``."""
        self.queries.append(flux)
        if self._failing:
            raise _storage_unavailable()
        for index, (substring, error) in enumerate(self._errors):
            if substring in flux:
                del self._errors[index]
                raise error
        for index, (substring, records) in enumerate(self._responses):
            if substring in flux:
                del self._responses[index]
                return list(records)
        return []

    async def ping(self) -> bool:
        """Report the settable ``healthy`` flag the health probe reads."""
        return self.healthy

    async def ensure_buckets(self) -> bool:
        """Count the bootstrap call; fail it while ``fail()`` is in force."""
        self.ensure_buckets_calls += 1
        if self._failing:
            self.bootstrap_error = "buckets are not ready"
            return False
        return True

    async def ensure_tasks(self) -> bool:
        """Count the rollup-task bootstrap; fail it while ``fail()`` is in force."""
        self.ensure_tasks_calls += 1
        if self._failing:
            self.bootstrap_error = "rollup tasks are not ready"
            return False
        return True

    async def close(self) -> None:
        """Record that the lifespan closed the store."""
        self.closed = True

    # --- test controls ---------------------------------------------------------------
    def fail(self, storage: bool = True) -> None:
        """Make ``write_samples``/``query`` raise ``storage_unavailable`` until recovery."""
        self._failing = storage
        self.healthy = not storage

    def recover(self) -> None:
        """Undo :meth:`fail` and clear the bootstrap failure."""
        self._failing = False
        self.healthy = True
        self.bootstrap_error = None

    def queue_response(self, flux_substring: str, records: Sequence[Any]) -> None:
        """Answer the next query containing ``flux_substring`` with ``records``."""
        self._responses.append((flux_substring, list(records)))

    def queue_error(self, flux_substring: str, error: AppError | None = None) -> None:
        """Raise for the next query containing ``flux_substring``."""
        self._errors.append((flux_substring, error or _storage_unavailable()))


@pytest.fixture
def fake_influx(settings: Settings) -> Iterator[FakeInflux]:
    """Install one :class:`FakeInflux` at the InfluxDB boundary for the test.

    ``get_influx`` is the only door to the store — every router, service and worker reaches
    it through ``app.influx.client.get_influx`` — so replacing it, together with the two
    modules that imported the name directly, keeps the token and the aiohttp session out of
    the test entirely. The lifespan's ``ensure_buckets()``/``ensure_tasks()`` land here,
    which is what lets a test assert the bootstrap ran without an InfluxDB.
    """
    fake = FakeInflux(settings)
    patcher = _BindingPatcher()
    original = influx_client.get_influx
    try:
        patcher.set(influx_client, "get_influx", lambda: fake)
        patcher.replace_every_binding(original, "get_influx", lambda: fake)
        yield fake
    finally:
        patcher.restore()
        influx_client.reset_influx_cache()


# ---------------------------------------------------------------------------------------
# Phase 5 — the agent control channel, faked at app.agent_hub.registry.registry
# ---------------------------------------------------------------------------------------


@dataclass
class _Expectation:
    """One canned answer: a response payload, or the message of an agent error."""

    key: str
    payload: dict[str, Any] | None = None
    message: str | None = None
    delay: float = 0.0


@dataclass
class _StreamScript:
    """One canned stream: the frames it yields, then an optional error."""

    key: str
    frames: list[Any] = field(default_factory=list)
    error: AppError | None = None
    dropped: int = 0


class FakeStreamHandle:
    """A stand-in for :class:`app.agent_hub.registry.StreamHandle`.

    ``recv()`` hands over the scripted frames in order and then ``None``, exactly as a real
    stream that reached ``stream.end``; a scripted ``stream.error`` raises the
    ``502 agent_error`` the real handle raises. ``dropped`` counts frames the fake
    discarded, so a test can assert the bounded-queue accounting a log or PTY stream does.
    """

    def __init__(
        self,
        *,
        stream_id: str,
        op: str,
        host_id: str,
        frames: Sequence[Any] = (),
        error: AppError | None = None,
        dropped: int = 0,
    ) -> None:
        self.stream_id = stream_id
        self.op = op
        self.host_id = host_id
        self.dropped = dropped
        self.closed = False
        self.control_frames: list[Any] = []
        self._pending: deque[Any] = deque(frames)
        self._error = error

    async def recv(self) -> Any:
        """Return the next scripted frame, raise a scripted failure, or end as ``None``."""
        if self._pending:
            return self._pending.popleft()
        if self._error is not None:
            error, self._error = self._error, None
            raise error
        return None

    async def aclose(self, *, notify_agent: bool = True) -> None:
        """Close the handle: nothing is left to read and no more frames arrive."""
        self.closed = True
        self._pending.clear()

    async def send_control(self, op: str, payload: Mapping[str, Any] | None = None) -> None:
        """Record a control frame the application sent on this stream."""
        self.control_frames.append(hub_protocol.stream_control_frame(op, self.stream_id, payload))


class FakeAgentRegistry:
    """A stand-in for :class:`app.agent_hub.registry.AgentRegistry` at the channel boundary.

    A boundary double for a network peer, not a stub of the unit under test: the router, the
    service, the frame protocol and the audit trail above it all stay real, so a test still
    proves that ``docker.start`` is built correctly, validated and audited.

    What a request answers is scripted with :meth:`expect` / :meth:`expect_error`. A host
    answers unless :meth:`expect_offline` names it, and ``connected`` is what
    ``is_connected``, ``connected_hosts`` and :meth:`stats` report — the two are separate so
    a test can script an action without having to pretend a socket is up, and can still
    drive ``GET /system/health``'s ``agent_channels`` component either way.
    """

    def __init__(self) -> None:
        self.sent: list[tuple[str, Any]] = []
        self.connected: set[str] = set()
        self.handles: list[FakeStreamHandle] = []
        self.presence_listener: Any = None
        self.closed_all: list[str] = []
        self._expectations: list[_Expectation] = []
        self._streams: list[_StreamScript] = []
        self._offline: set[str] = set()

    # --- the registry surface the application calls ----------------------------------
    def register(self, host_id: str, ws: Any = None, agent_version: str = "") -> Any:
        """Mark ``host_id`` connected, as a completed channel handshake would."""
        self.connected.add(host_id)
        self._offline.discard(host_id)
        return ws

    def unregister(self, host_id: str, reason: str = "closed", *, connection: Any = None) -> None:
        """Mark ``host_id`` disconnected."""
        del connection
        self.connected.discard(host_id)

    async def request(self, host_id: str, frame: Any, timeout: float = 30.0) -> Any:  # noqa: ASYNC109
        """Record the frame and answer it from the scripted expectations."""
        del timeout
        self.sent.append((host_id, frame))
        if host_id in self._offline:
            raise _agent_offline(host_id)
        key = _frame_key(frame)
        for index, expectation in enumerate(self._expectations):
            if expectation.key not in {key, frame.type.value, ""}:
                continue
            del self._expectations[index]
            if expectation.delay > 0:
                await asyncio.sleep(expectation.delay)
            if expectation.message is not None:
                raise _agent_error(expectation.message)
            return hub_protocol.Frame(
                type=hub_protocol.FrameType.RESPONSE,
                id=frame.id,
                payload=dict(expectation.payload or {}),
            )
        raise _agent_error(f"no scripted response for {key!r}")

    def open_stream(self, host_id: str, frame: Any) -> FakeStreamHandle:
        """Record the ``stream.open`` frame and return a handle over a scripted stream."""
        self.sent.append((host_id, frame))
        if host_id in self._offline:
            raise _agent_offline(host_id)
        key = _frame_key(frame)
        script = _StreamScript(key=key)
        for index, candidate in enumerate(self._streams):
            if candidate.key in {key, ""}:
                script = self._streams.pop(index)
                break
        handle = FakeStreamHandle(
            stream_id=frame.stream_id or new_ulid(),
            op=key,
            host_id=host_id,
            frames=script.frames,
            error=script.error,
            dropped=script.dropped,
        )
        self.handles.append(handle)
        return handle

    def is_connected(self, host_id: str) -> bool:
        """Whether :meth:`register` marked ``host_id`` connected."""
        return host_id in self.connected

    def connected_hosts(self) -> list[str]:
        """The hosts whose channels the fake holds, in a stable order."""
        return sorted(self.connected)

    def open_stream_count(self, host_id: str) -> int:
        """How many handles are still open for ``host_id``."""
        return sum(1 for handle in self.handles if handle.host_id == host_id and not handle.closed)

    async def aclose_host(self, host_id: str, reason: str = "closed", code: int = 1001) -> None:
        """Close every handle of ``host_id``, as a dropped channel would."""
        del reason, code
        for handle in self.handles:
            if handle.host_id == host_id:
                await handle.aclose()

    async def close_all(self, reason: str = "backend_restart") -> None:
        """Close every handle; the lifespan's shutdown calls this."""
        self.closed_all.append(reason)
        for handle in self.handles:
            await handle.aclose()
        self.connected.clear()

    async def reap_dead_connections(self, now: float | None = None) -> list[str]:
        """Answer the ``agent_channels`` job tick: nothing is stale in a fake."""
        del now
        return []

    def set_presence_listener(self, listener: Any) -> None:
        """Record the listener ``app.main`` installs at startup."""
        self.presence_listener = listener

    def stats(self) -> dict[str, int]:
        """Counts in the shape ``GET /system/health`` reads."""
        return {
            "connected": len(self.connected),
            "pending_requests": 0,
            "open_streams": sum(1 for handle in self.handles if not handle.closed),
        }

    # --- test controls ---------------------------------------------------------------
    def expect(
        self,
        frame_type: str,
        response_payload: Mapping[str, Any] | None = None,
        delay: float = 0.0,
    ) -> None:
        """Queue the ``response`` payload for the next request naming ``frame_type``.

        ``frame_type`` matches a request's ``op`` (``"docker.list"``) or its frame type
        (``"config.sync"``). ``delay`` exists for a case that measures what a slow agent
        does; it defaults to zero, which never sleeps.
        """
        self._expectations.append(
            _Expectation(key=frame_type, payload=dict(response_payload or {}), delay=delay)
        )

    def expect_error(self, frame_type: str, message: str = "agent refused the request") -> None:
        """Queue an agent refusal for the next request naming ``frame_type``."""
        self._expectations.append(_Expectation(key=frame_type, message=message))

    def expect_offline(self, host_id: str) -> None:
        """Make ``request``/``open_stream`` for ``host_id`` raise ``agent_offline``."""
        self._offline.add(host_id)
        self.connected.discard(host_id)

    def script_stream(
        self,
        frame_type: str,
        frames: Sequence[Mapping[str, Any]],
        *,
        error: str | None = None,
        dropped: int = 0,
    ) -> None:
        """Queue a stream for the next ``open_stream`` naming ``frame_type``.

        Each item of ``frames`` becomes a ``stream.data`` frame carrying it as the payload,
        and a ``stream.end`` frame closes the stream. ``error`` replaces that clean ending
        with the agent's ``stream.error``, which the handle raises as ``agent_error``.
        """
        stream_id = new_ulid()
        built = [
            hub_protocol.Frame(
                type=hub_protocol.FrameType.STREAM_DATA,
                stream_id=stream_id,
                seq=index,
                payload=dict(payload),
            )
            for index, payload in enumerate(frames, start=1)
        ]
        if error is None:
            built.append(
                hub_protocol.Frame(
                    type=hub_protocol.FrameType.STREAM_END, stream_id=stream_id, payload={}
                )
            )
        self._streams.append(
            _StreamScript(
                key=frame_type,
                frames=built,
                error=_agent_error(error) if error is not None else None,
                dropped=dropped,
            )
        )


def _frame_key(frame: Any) -> str:
    """Return the name an expectation matches a frame on: its ``op``, else its type."""
    payload = getattr(frame, "payload", None)
    if isinstance(payload, Mapping):
        op = payload.get("op")
        if isinstance(op, str) and op:
            return op
    return str(frame.type)


@pytest.fixture
def fake_registry(settings: Settings) -> Iterator[FakeAgentRegistry]:
    """Install one :class:`FakeAgentRegistry` at the agent-channel boundary for the test.

    ``registry`` is replaced in :mod:`app.agent_hub.registry` and in the three modules that
    imported it by name (``app/api/routes_hosts.py``, ``app/services/actions.py``,
    ``app/services/deployments.py``); callers that go through ``hub_registry.registry`` —
    the agent routes, ``app/main.py`` and the workers — see it through the module
    attribute. ``reset_registry()`` runs after the restore so the next test inherits an
    empty registry.
    """
    fake = FakeAgentRegistry()
    patcher = _BindingPatcher()
    original = hub_registry.registry
    try:
        patcher.set(hub_registry, "registry", fake)
        patcher.replace_every_binding(original, "registry", fake)
        yield fake
    finally:
        patcher.restore()
        hub_registry.reset_registry()


# ---------------------------------------------------------------------------------------
# Phase 6 — driving the real WebSocket routes without a TestClient
# ---------------------------------------------------------------------------------------


#: What the peer hanging up looks like inside a scripted inbound queue: ``receive`` reports
#: it as ASGI's ``websocket.disconnect`` message and ``receive_json``/``receive_text`` raise
#: ``WebSocketDisconnect``, which is how each of them ends in production.
_PEER_DISCONNECTED: Any = object()


class FakeWebSocket:
    """The slice of ``starlette.websockets.WebSocket`` the socket routes use.

    Starlette's own container types are used for ``query_params``, ``headers``, ``url``,
    ``cookies``, ``client`` and ``state`` so a route reads ``websocket.query_params.get("ticket")``,
    ``websocket.headers.get("authorization")``, ``websocket.url.path``,
    ``websocket.cookies.get(name)``, ``websocket.client.host`` and ``websocket.state.user``
    exactly as it does in production. ``url`` is a ``URL`` rather than its text, because a
    refusal path logs ``websocket.url.path``; ``cookies`` is parsed from the ``cookie`` header
    with Starlette's own parser, because a socket has no request object to read them from.

    The two connection states are Starlette's ``WebSocketState`` members, not booleans: a
    router that must accept a socket before refusing it reads ``client_state`` to decide
    whether the handshake has already happened (``app.api.deps._deny`` and
    ``app.api.routes_terminals._refuse`` both do).

    ``receive`` answers in ASGI's shape — the next scripted inbound item as a
    ``websocket.receive`` message, and ``{"type": "websocket.disconnect", "code": 1000}`` once
    the script is spent, which is what Starlette's own ``WebSocket.receive`` returns after the
    client hangs up. A route whose read loop tests ``message["type"]``
    (``app.api.routes_terminals``) therefore ends the way it does in production.
    ``receive_json`` and ``receive_text`` keep the contract the handlers that call them expect
    and raise ``WebSocketDisconnect`` once the queue is empty.

    A socket that must stay connected while something other than the browser ends the
    conversation is built with ``hold_open=True``: ``receive`` then waits for :meth:`push` (or
    :meth:`disconnect`) instead of reporting a disconnect, so the agent decides the ending.
    """

    def __init__(
        self,
        *,
        query: Mapping[str, str] | str | None = None,
        headers: Mapping[str, str] | None = None,
        inbound: Sequence[Any] | None = None,
        client: tuple[str, int] = ("127.0.0.1", 51820),
        path: str = "/",
        hold_open: bool = False,
    ) -> None:
        self.query_params = QueryParams(query or "")
        self.headers = Headers(dict(headers or {}))
        self.client = Address(host=client[0], port=client[1])
        self.url = URL(f"ws://test{path}")
        self.path = path
        self.cookies: dict[str, str] = cookie_parser(self.headers.get("cookie", ""))
        # The routers stash the authenticated user on ``websocket.state`` — the ticket
        # dependency sets ``state.user`` — so the double carries the same attribute and a
        # test assigns it after resolving the credential the way the dependency would.
        self.state = State()
        self.scope = {"type": "websocket", "path": path, "headers": []}
        self.accepted = False
        self.client_state = WebSocketState.CONNECTING
        self.application_state = WebSocketState.CONNECTING
        self.close_code: int | None = None
        self.close_reason: str | None = None
        self.sent: list[Any] = []
        self._inbound: deque[Any] = deque(inbound or ())
        self._arrivals: asyncio.Queue[Any] = asyncio.Queue()
        self._hold_open = hold_open

    async def accept(self, subprotocol: str | None = None) -> None:
        """Record the handshake acceptance."""
        del subprotocol
        self.accepted = True
        self.client_state = WebSocketState.CONNECTED
        self.application_state = WebSocketState.CONNECTED

    async def send_json(self, payload: Any) -> None:
        """Record one outbound JSON frame."""
        self.sent.append(payload)

    async def send_text(self, text: str) -> None:
        """Record one outbound text frame, parsed so an assertion reads a mapping."""
        self.sent.append(json.loads(text))

    async def receive_json(self) -> Any:
        """Return the next scripted inbound frame, or disconnect when the script is spent."""
        item = await self._next_item()
        if item is _PEER_DISCONNECTED:
            raise WebSocketDisconnect(1000)
        return json.loads(item) if isinstance(item, str) else item

    async def receive_text(self) -> str:
        """Return the next scripted inbound frame as text, or disconnect when spent."""
        item = await self._next_item()
        if item is _PEER_DISCONNECTED:
            raise WebSocketDisconnect(1000)
        return item if isinstance(item, str) else json.dumps(item)

    async def receive(self) -> Any:
        """Return the next inbound frame in ASGI's shape, for a handler that reads it raw."""
        item = await self._next_item()
        if item is _PEER_DISCONNECTED:
            self.client_state = WebSocketState.DISCONNECTED
            return {"type": "websocket.disconnect", "code": 1000}
        if isinstance(item, bytes):
            return {"type": "websocket.receive", "bytes": item}
        text = item if isinstance(item, str) else json.dumps(item)
        return {"type": "websocket.receive", "text": text}

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        """Record the close code and reason the handler chose."""
        self.close_code = code
        self.close_reason = reason
        self.application_state = WebSocketState.DISCONNECTED

    def push(self, item: Any) -> None:
        """Queue one inbound item for a socket built with ``hold_open=True``."""
        self._arrivals.put_nowait(item)

    def disconnect(self) -> None:
        """Queue the peer hanging up, which the next ``receive`` reports as a disconnect."""
        self._arrivals.put_nowait(_PEER_DISCONNECTED)

    async def _next_item(self) -> Any:
        """Return the next inbound item: the script, then a held-open socket's arrivals."""
        if self._inbound:
            return self._inbound.popleft()
        if self._hold_open and self.client_state is not WebSocketState.DISCONNECTED:
            return await self._arrivals.get()
        return _PEER_DISCONNECTED


@pytest.fixture
def fake_websocket() -> Callable[..., FakeWebSocket]:
    """Return a factory for a configured :class:`FakeWebSocket`.

    ``fake_websocket(query={"ticket": value}, inbound=[...])`` is the shape a ticket test
    needs: the query string the browser would present and the frames the client would send.
    ``hold_open=True`` keeps the socket connected after the scripted frames run out, so a test
    can let the far side end the conversation.
    """

    def _build(
        *,
        query: Mapping[str, str] | str | None = None,
        headers: Mapping[str, str] | None = None,
        inbound: Sequence[Any] | None = None,
        client: tuple[str, int] = ("127.0.0.1", 51820),
        path: str = "/",
        hold_open: bool = False,
    ) -> FakeWebSocket:
        return FakeWebSocket(
            query=query,
            headers=headers,
            inbound=inbound,
            client=client,
            path=path,
            hold_open=hold_open,
        )

    return _build


async def run_ws_handler(
    handler: Callable[..., Any], websocket: FakeWebSocket, **kwargs: Any
) -> Any:
    """Await one WebSocket route coroutine on the pytest event loop.

    The deliberate replacement for ``TestClient``: it runs the real handler, so the real
    ticket consumption, the real frame handling and the real close codes are exercised, and
    only the transport is doubled. ``TestClient`` would run the application on its own loop
    in another thread, where the asyncpg connection of a pytest-loop engine cannot be used.
    """
    return await handler(websocket, **kwargs)


def assert_close_code(websocket: FakeWebSocket, code: int) -> None:
    """Assert the close code a socket handler chose, with the reason in the failure text."""
    assert websocket.close_code == code, (
        f"expected close code {code}, got {websocket.close_code} "
        f"(reason: {websocket.close_reason!r})"
    )


# ---------------------------------------------------------------------------------------
# Phase 10 — the process-wide background loops and singletons
# ---------------------------------------------------------------------------------------


@dataclass
class BackgroundLoops:
    """What the lifespan asked to start, and whether the start was actually performed.

    ``scheduler_starts`` and ``notification_starts`` count the calls the lifespan made;
    ``lifespan_started`` is the flag a wiring test reads to prove the start was reached.
    While ``armed`` — which the ``lifespan`` fixture sets — the starts are recorded and not
    performed, so no 15 s sweep can fire in the middle of an assertion.
    """

    scheduler_starts: int = 0
    notification_starts: int = 0
    armed: bool = False

    @property
    def lifespan_started(self) -> bool:
        """Whether the lifespan reached ``scheduler.start()``."""
        return self.scheduler_starts > 0


@pytest.fixture(autouse=True)
def no_background_loops() -> Iterator[BackgroundLoops]:
    """Record the loop starts the lifespan makes, and suppress them while armed.

    Two entry points are wrapped rather than their classes replaced: the application
    lifecycle starts its loops with ``app.workers.scheduler.Scheduler.start`` (the method
    ``scheduler.start()`` ends up in) and ``app.services.notifications.start``. Both are
    patched to record the call and, **only while armed**, to return without starting a
    timer.

    Unarmed they delegate, which is what keeps the two kinds of test that must see the real
    behaviour working: ``tests/unit/test_workers_scheduler.py`` drives ``Scheduler.start``
    directly, and the modules that enter ``app.router.lifespan_context`` themselves patch
    the loops for their own purposes. Arming is the ``lifespan``/``client`` fixture's job,
    so suppression happens exactly where this file opened the lifespan.

    One honest consequence: with the dispatcher's start suppressed,
    ``app.services.notifications.health()`` sees an enabled channel with no running worker, so
    ``GET /healthz`` answers ``workers.ok = False`` inside a neutralised lifespan. A test that
    asserts the healthy shape of the workers starts the dispatcher itself with
    ``await notifications.start()``; ``/system/health``'s channel and store components are
    unaffected.
    """
    state = BackgroundLoops()
    patcher = _BindingPatcher()
    original_scheduler_start = scheduler_module.Scheduler.start
    original_notifications_start = notifications_service.start

    async def _start_scheduler(instance: Any, *args: Any, **kwargs: Any) -> Any:
        state.scheduler_starts += 1
        if state.armed:
            return None
        return await original_scheduler_start(instance, *args, **kwargs)

    async def _start_notifications(*args: Any, **kwargs: Any) -> Any:
        state.notification_starts += 1
        if state.armed:
            return None
        return await original_notifications_start(*args, **kwargs)

    patcher.set(scheduler_module.Scheduler, "start", _start_scheduler)
    patcher.set(notifications_service, "start", _start_notifications)
    try:
        yield state
    finally:
        state.armed = False
        patcher.restore()


def _rebind_app_aliases(attribute: str, value: Any) -> None:
    """Point every ``app`` module's alias of a reset singleton at the fresh object.

    ``reset_registry()`` rebinds ``app.agent_hub.registry.registry``, which leaves the three
    modules that imported it by name — ``app/api/routes_hosts.py``,
    ``app/services/actions.py``, ``app/services/deployments.py`` — holding the previous
    registry. One process with two registries would answer host routes from one and agent
    routes from the other, so the aliases are re-pointed here, before any test runs.
    """
    for module in list(sys.modules.values()):
        name = getattr(module, "__name__", None)
        if not isinstance(name, str) or not (name == "app" or name.startswith("app.")):
            continue
        candidate = getattr(module, attribute, None)
        if candidate is not None and candidate is not value and type(candidate) is type(value):
            setattr(module, attribute, value)


async def _reset_process_singletons() -> None:
    """Reset every process-wide singleton this application keeps.

    A leaked singleton is the classic source of an order-dependent failure: the rate
    limiter's buckets, the ticket table, the alert hub's subscribers, the agent registry's
    connections, the topology snapshot and the inventories behind it, the topology
    worker's refresh time and failure flag, the InfluxDB store and the scheduler are all
    module state that outlives a test, so each one is reset rather than left to the next
    test's luck. The service modules' own process state is cleared beside them: the
    cached container listings and open terminal sessions of ``actions``, the deployment
    run tasks and frame broadcasts of ``deployments``, the alert evaluator's in-flight
    claims in ``alerting``, the queues, breakers and worker tasks of ``notifications``,
    the per-host detected ports of ``discovery`` and the tail subscribers and last
    partition gap of ``logs``. The configuration cache, the ingest dedupe window and its
    published stage failures, the agent-token failure counter, the log-record factory and
    the database engine are cleared here for the same reason.
    """
    # The configuration cache first: everything below may resolve settings.
    reset_settings_cache()
    influx_client.reset_influx_cache()
    hub_registry.reset_registry()
    _rebind_app_aliases("registry", hub_registry.registry)
    realtime.reset_hub()
    # Ingest holds its dedupe window, a test's evaluator hook and both stage failure records
    # in module state, and a recorded failure stays published on the health report for
    # ``STAGE_FAILURE_VISIBILITY_SECONDS``. A test that provokes a failing ingest savepoint
    # would otherwise leave the ``workers`` component false for every test that follows it.
    ingest.reset_ingest_state()
    tickets.reset_tickets()
    ratelimit.reset_limiter()
    scheduler_module.reset_scheduler()
    # The topology graph and the clock that keeps it fresh are process state too. The
    # snapshot, its inventories and metadata and the worker's refresh time, failure flag
    # and injected clock all live in module globals, so a graph one test built would
    # otherwise be the graph the next test reads from ``GET /api/v1/topology``, and a
    # failure record left on the worker would leave the next test's snapshot reported
    # stale before its first refresh.
    topology.reset_topology()
    topology_worker.reset_topology_worker()
    # The service modules keep process state of their own: cached container listings and
    # open terminal sessions, the alert evaluator's in-flight claims, notification queues,
    # breakers and worker tasks, deployment run tasks and frame broadcasts, the ports each
    # host was last seen listening on, and the log tail's subscribers and last partition
    # gap. A test that leaves any of it behind would answer the next test with something it
    # never created — sharpest for deployments, because ``db_clean`` truncates with
    # ``RESTART IDENTITY``, so a deployment id repeats and a broadcast left behind would
    # answer the new run's subscribers. In-flight runs are cancelled through the module's
    # own shutdown hook first, so they record their failure while the database is still
    # there, and only then is the rest forgotten.
    actions.reset_actions_state()
    await deployments.cancel_all()
    deployments.reset_deployments_state()
    alerting.reset_alerting()
    await notifications_service.cancel_workers()
    notifications_service.reset_notifications()
    discovery.reset_discovery_state()
    logs.reset_logs_state()
    # The outcome of each host's last ``config.sync`` push lives in process memory keyed by
    # host id, so an outcome one test recorded would otherwise still answer the next test's
    # host detail: ``db_clean`` truncates with ``RESTART IDENTITY`` and host ids are freshly
    # minted ULIDs, but a test that records against a fixed id would carry it across.
    config_sync.reset()
    # The five-failure agent-token revocation counter is process state too.
    tokens.auth_failures.reset_all()
    # The log-record factory is process state as well: the application lifespan installs
    # ``app.settings.install_log_redaction``, which replaces ``logging.setLogRecordFactory``
    # with a factory chained to the previous one and never uninstalls it, so the redacting
    # factory and its filters would otherwise still stand for whichever test runs next.
    # Putting the interpreter's own factory back means a test that inspects or extends the
    # chain starts from the state the process began in, whatever a previous test's lifespan
    # installed.
    logging.setLogRecordFactory(logging.LogRecord)
    # The application engine is built from the settings cache and bound to the loop that
    # built it, so it never outlives the test that opened it. A failure here is not fatal:
    # the next use rebuilds the pool, and this is a hygiene step rather than a check.
    with contextlib.suppress(Exception):
        await db_session_module.dispose_engine()


@pytest.fixture(autouse=True)
async def reset_singletons() -> AsyncIterator[None]:
    """Reset every process-wide singleton before and after each test.

    Before as well as after, so a test starts from a known state whatever a previous
    test's failure left behind.
    """
    await _reset_process_singletons()
    try:
        yield
    finally:
        await _reset_process_singletons()


# ---------------------------------------------------------------------------------------
# Phase 7 — the application, its lifespan and the HTTP client
# ---------------------------------------------------------------------------------------


@pytest.fixture
def app_instance(
    settings: Settings,
    db_session: AsyncSession,
    fake_influx: FakeInflux,
    fake_registry: FakeAgentRegistry,
) -> Iterator[FastAPI]:
    """Build the real application for the test, with fakes at the boundaries only.

    ``app.main.create_app(settings=settings)`` is the factory uvicorn's entry point uses, so
    the route table, the exception handlers, the middleware and the SPA mount are the
    application's own. What the test replaces is exactly what a test may replace: the
    request-scoped session dependency, the ``session_scope()`` factory the services and the
    CLI open their own sessions through, and the two network peers (InfluxDB and the agent
    channel) — installed by ``fake_influx`` and ``fake_registry``.

    The lifespan is **not** entered here: a test that only inspects the route table or the
    OpenAPI document should not pay for the workers. Request ``lifespan`` or ``client``
    when the test wants them.
    """
    application = app_main.create_app(settings=settings)
    _override_request_session(application, db_session)
    patcher = _BindingPatcher()
    original_scope = db_session_module.session_scope
    replacement_scope = _session_scope_replacement(db_session)
    try:
        patcher.set(db_session_module, "session_scope", replacement_scope)
        patcher.replace_every_binding(original_scope, "session_scope", replacement_scope)
        yield application
    finally:
        patcher.restore()
        application.dependency_overrides.clear()


@pytest.fixture
async def lifespan(
    app_instance: FastAPI, no_background_loops: BackgroundLoops
) -> AsyncIterator[BackgroundLoops]:
    """Enter the application lifespan for the test and leave it deterministically.

    The explicit replacement for ``httpx.ASGITransport``'s missing lifespan support (see the
    module docstring). Startup runs the InfluxDB bootstrap against ``fake_influx``, the
    startup steps that need PostgreSQL against the test database, and the loop starts
    against ``no_background_loops``, which is armed for the duration so nothing ticks.
    Shutdown runs the same bounded sequence ``GET /healthz`` relies on.

    Yields the :class:`BackgroundLoops` record, so a wiring test can assert the lifespan
    reached ``scheduler.start()``.

    The process-global logging state the startup steps replace is snapshotted on the way in
    and put back on the way out (see :class:`_ProcessLogging`): the rest of the suite runs
    in the same process, and the lifespan never uninstalls the factory it installed or the
    delegate beside it. The chain is acyclic — each install builds its own closure over
    the delegate it found, so a later test that wraps the installed factory does not
    recurse — and the restore is what leaves the process's logging state as found.
    ``reset_singletons`` puts the interpreter's factory back around every test as well.
    """
    no_background_loops.armed = True
    logging_before = _snapshot_process_logging()
    try:
        async with app_instance.router.lifespan_context(app_instance):
            yield no_background_loops
    finally:
        no_background_loops.armed = False
        _restore_process_logging(logging_before)


@pytest.fixture
async def client(
    lifespan: BackgroundLoops, app_instance: FastAPI
) -> AsyncIterator[httpx.AsyncClient]:
    """The HTTP client nearly every integration test uses: ASGI transport, lifespan entered.

    ``base_url="http://test"`` is what lets a test write ``client.get("/api/v1/hosts")``; the
    SPA routes are still reachable as the browser sees them. The client is closed before the
    lifespan exits, so an in-flight request never outlives the workers it needed.
    """
    del lifespan
    transport = httpx.ASGITransport(app=app_instance)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http_client:
        yield http_client


@pytest.fixture
async def client_no_lifespan(app_instance: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    """The same client without the lifespan, for a unit-ish check of a route.

    Nothing is started: no notification workers, no scheduler, no InfluxDB bootstrap. A test
    that only needs the route table, the error envelope or a store-outage path takes this
    one rather than paying for the startup.
    """
    transport = httpx.ASGITransport(app=app_instance)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http_client:
        yield http_client


# ---------------------------------------------------------------------------------------
# Phase 8 — identity, roles, tickets and the agent credential
# ---------------------------------------------------------------------------------------

#: The header an agent presents beside its bearer token (``app.api.deps.AGENT_HOST_HEADER``).
AGENT_HOST_HEADER = "X-Fleetview-Host-Id"

#: An agent token that names no host — the credential a rejection case presents.
TEST_WRONG_AGENT_TOKEN = "test-wrong-agent-token-not-a-real-one"


def _bearer(token: str) -> dict[str, str]:
    """Return the ``Authorization`` header a dashboard client sends."""
    return {"Authorization": f"Bearer {token}"}


class Users:
    """Lazily created ``admin``, ``operator`` and ``viewer`` rows for one test.

    Each role is built once per test and reused, so a test that needs all three does not
    pay for six argon2id hashes. ``users.admin()`` is a coroutine because creating a row
    means hashing a password and committing it, and neither can happen in a property.
    """

    def __init__(self, make_user: Callable[..., Any]) -> None:
        self._make_user = make_user
        self._by_role: dict[str, Any] = {}

    async def get(self, role: str) -> Any:
        """Return the row for ``role``, creating it the first time it is asked for."""
        if role not in _ROLES:
            raise ValueError(f"role must be one of {', '.join(_ROLES)}; got {role!r}")
        if role not in self._by_role:
            self._by_role[role] = await self._make_user(role)
        return self._by_role[role]

    async def admin(self) -> Any:
        """The admin row."""
        return await self.get("admin")

    async def operator(self) -> Any:
        """The operator row."""
        return await self.get("operator")

    async def viewer(self) -> Any:
        """The viewer row."""
        return await self.get("viewer")


@pytest.fixture
def make_user(db_session: AsyncSession) -> Callable[..., Any]:
    """Return an async factory that creates one ``users`` row.

    The password is hashed with the real :func:`app.security.passwords.hash_password`, so a
    test that logs in exercises the same argon2id verification production runs. Addresses
    are on the reserved ``.test`` TLD and passwords carry the ``not-a-real`` marker.
    """

    async def _make_user(
        role: str = "admin",
        *,
        email: str | None = None,
        password: str | None = None,
        is_active: bool = True,
    ) -> Any:
        address = email or f"{role}-{next(_user_sequence)}@example.test"
        user = models.User(
            email=address,
            password_hash=passwords.hash_password(password or TEST_USER_PASSWORD),
            role=role,
            is_active=is_active,
        )
        db_session.add(user)
        await db_session.commit()
        await db_session.refresh(user)
        return user

    return _make_user


@pytest.fixture
def users(make_user: Callable[..., Any]) -> Users:
    """The lazily created rows of each role: ``await users.admin()`` and friends."""
    return Users(make_user)


@pytest.fixture
def auth_headers(users: Users) -> Callable[..., Awaitable[dict[str, str]]]:
    """Return an async factory producing a bearer header for a role name or a user row.

    The token is minted by the real :func:`app.security.jwt.create_access_token`, never
    fabricated here, so a change to the claim shape breaks the suite instead of passing it.
    """

    async def _auth_headers(who: Any) -> dict[str, str]:
        user = who if isinstance(who, models.User) else await users.get(str(who))
        # ``create_access_token`` returns the token with its lifetime in seconds, which is
        # the ``expires_in`` a login response carries (plan 0.7.3); the header needs the
        # token alone.
        token, _expires_in = jwt_security.create_access_token(user.id, user.role)
        return _bearer(token)

    return _auth_headers


@pytest.fixture
async def admin_headers(auth_headers: Callable[..., Awaitable[dict[str, str]]]) -> dict[str, str]:
    """The bearer header of the admin user."""
    return await auth_headers("admin")


@pytest.fixture
async def operator_headers(
    auth_headers: Callable[..., Awaitable[dict[str, str]]],
) -> dict[str, str]:
    """The bearer header of the operator user."""
    return await auth_headers("operator")


@pytest.fixture
async def viewer_headers(auth_headers: Callable[..., Awaitable[dict[str, str]]]) -> dict[str, str]:
    """The bearer header of the viewer user."""
    return await auth_headers("viewer")


async def login(client: httpx.AsyncClient, email: str, password: str) -> httpx.Response:
    """Post ``/api/v1/auth/login`` and return the raw response.

    The response is returned rather than its token so a test can assert the cookie flags
    (``HttpOnly``, ``Secure``, ``SameSite``, ``path``) and the status code of a refused
    login, which is what ``tests/integration/test_routes_auth.py`` reads.
    """
    return await client.post("/api/v1/auth/login", json={"email": email, "password": password})


def refresh_cookie(response: httpx.Response) -> str | None:
    """Return the refresh cookie's value from a login or refresh response, if it set one."""
    return response.cookies.get(jwt_security.REFRESH_COOKIE_NAME)


@pytest.fixture
def mint_ticket(client: httpx.AsyncClient) -> Callable[..., Any]:
    """Return an async factory that mints a single-use ticket through the real endpoint.

    Going through ``POST /api/v1/stream/tickets`` is the point: the role check for the
    surface the ticket is for runs there, so a test that mints a ``logs`` ticket as a viewer
    sees the ``403`` the dashboard would see, instead of a ticket the socket later refuses.
    """

    async def _mint_ticket(
        resource: str = "stream",
        params: Mapping[str, Any] | None = None,
        *,
        headers: Mapping[str, str] | None = None,
    ) -> str:
        body = {"resource": resource, "params": dict(params or {})}
        response = await client.post("/api/v1/stream/tickets", json=body, headers=headers or {})
        assert response.status_code == 201, (
            f"POST /api/v1/stream/tickets answered {response.status_code}: {response.text}"
        )
        return str(response.json()["ticket"])

    return _mint_ticket


@pytest.fixture
def mint_ticket_for_other_user(
    client: httpx.AsyncClient, mint_ticket: Callable[..., Any], users: Users
) -> Callable[..., Any]:
    """Return an async factory that mints a ticket for a *different* user than the presenter.

    The ``4403`` case: a ticket is bound to the caller who minted it, so a valid ticket
    presented by another account must be refused. The role defaults to ``viewer``, the
    lowest that may reach the dashboard stream.
    """

    async def _mint_for_other_user(
        resource: str = "stream",
        params: Mapping[str, Any] | None = None,
        *,
        role: str = "viewer",
    ) -> str:
        other = await users.get(role)
        token, _expires_in = jwt_security.create_access_token(other.id, other.role)
        return str(await mint_ticket(resource, params, headers=_bearer(token)))

    return _mint_for_other_user


@pytest.fixture
def open_terminal_session(client: httpx.AsyncClient) -> Callable[..., Any]:
    """Return an async factory that opens a shell session and returns its creation body.

    The terminal's ticket comes from this call and is bound to the session id (plan 0.4.5),
    so a test that joins ``/api/v1/terminals/{session_id}`` uses the ``ticket`` this
    response carries rather than minting one of its own.
    """

    async def _open(
        host_id: str,
        *,
        headers: Mapping[str, str],
        cols: int = 80,
        rows: int = 24,
    ) -> dict[str, Any]:
        response = await client.post(
            f"/api/v1/hosts/{host_id}/terminal/sessions",
            json={"cols": cols, "rows": rows},
            headers=headers,
        )
        assert response.status_code == 201, (
            f"POST /api/v1/hosts/{host_id}/terminal/sessions answered "
            f"{response.status_code}: {response.text}"
        )
        body: dict[str, Any] = response.json()
        return body

    return _open


def agent_headers(host: Any, token: str) -> dict[str, str]:
    """Return the credential headers an agent presents: bearer token plus host id.

    ``host`` may be a ``Host`` row or a host id. Agent routes live under ``/api/v1/agent/*``
    and accept only this scheme: a dashboard JWT presented here is refused, and an agent
    token presented to a dashboard route is refused, which is the separation plan 0.4.2
    requires.
    """
    host_id = host if isinstance(host, str) else host.id
    return {"Authorization": f"Bearer {token}", AGENT_HOST_HEADER: host_id}


def wrong_agent_headers(host: Any) -> dict[str, str]:
    """Return a well-formed agent credential whose token verifies against no host."""
    return agent_headers(host, TEST_WRONG_AGENT_TOKEN)


# ---------------------------------------------------------------------------------------
# Phase 9 — domain factories, the report builder and the clock
# ---------------------------------------------------------------------------------------


@pytest.fixture
def make_host(db_session: AsyncSession) -> Callable[..., Any]:
    """Return an async factory that creates a host and its one-time agent token.

    The token is minted with the real :func:`app.security.tokens.mint_agent_token` and only
    its argon2id hash and last four characters are stored, exactly as ``POST /hosts`` does,
    so a test that asserts "the plaintext is returned once and never again" is proving
    something about the real storage. Returns ``(host, agent_token_plaintext)``.

    Names come from a counter, so two hosts in one test never collide on the unique name
    index whatever the test calls them.
    """

    async def _make_host(
        *,
        name: str | None = None,
        labels: Mapping[str, str] | None = None,
        status: str = "up",
        report_interval_seconds: int = 30,
        clock_offset_ms: int | None = 0,
        last_report_at: datetime | None = None,
        agent_version: str | None = "1.0.0-test",
    ) -> tuple[Any, str]:
        host_name = validate_host_name(name) if name is not None else f"web-{next(_host_sequence)}"
        host = models.Host(
            id=new_ulid(),
            name=host_name,
            status=status,
            report_interval_seconds=report_interval_seconds,
            clock_offset_ms=clock_offset_ms,
            last_report_at=last_report_at,
            agent_version=agent_version,
        )
        minted = tokens.mint_agent_token()
        db_session.add(host)
        await db_session.flush()
        db_session.add(
            models.HostToken(
                host_id=host.id,
                token_hash=minted.token_hash,
                last_four=minted.last_four,
            )
        )
        for key, value in (labels or {}).items():
            db_session.add(models.HostLabel(host_id=host.id, key=key, value=value))
        await db_session.commit()
        await db_session.refresh(host)
        return host, minted.token

    return _make_host


@pytest.fixture
def make_alert_rule(db_session: AsyncSession) -> Callable[..., Any]:
    """Return an async factory that creates one ``alert_rules`` row.

    The defaults are the request's own four checks: CPU above 90 %, disk above 85 %, memory
    above 95 % and a process that is not running, each with ``consecutive_breaches = 2``
    (about 60 s at the 30 s cadence), severity ``critical``, a one-hour repeat interval and
    the email channel with a recipient, because a rule that notifies by email with nobody to
    address is refused at save time.
    """

    async def _make_alert_rule(
        *,
        name: str | None = None,
        metric: str = "cpu.usage_total",
        comparison: str = "gt",
        threshold: float | None = 90.0,
        unit: str = "%",
        target: str = "",
        consecutive_breaches: int = 2,
        severity: str = "critical",
        channels: Sequence[str] = ("email",),
        recipients: Sequence[str] = (TEST_ALERT_RECIPIENT,),
        repeat_interval_seconds: int = 3600,
        enabled: bool = True,
    ) -> Any:
        rule = models.AlertRule(
            name=name or f"rule-{next(_rule_sequence)}",
            metric=metric,
            comparison=comparison,
            threshold=threshold,
            unit=unit,
            target=target,
            consecutive_breaches=consecutive_breaches,
            severity=severity,
            channels=list(channels),
            channel_config={"recipients": list(recipients)} if recipients else None,
            repeat_interval_seconds=repeat_interval_seconds,
            enabled=enabled,
        )
        db_session.add(rule)
        await db_session.commit()
        await db_session.refresh(rule)
        return rule

    return _make_alert_rule


@pytest.fixture
def make_alert_rule_override(db_session: AsyncSession) -> Callable[..., Any]:
    """Return an async factory that creates one per-host override of a rule."""

    async def _make_override(
        rule: Any,
        host: Any,
        *,
        threshold: float | None = None,
        consecutive_breaches: int | None = None,
        target: str | None = None,
        enabled: bool | None = None,
    ) -> Any:
        override = models.AlertRuleOverride(
            rule_id=rule.id,
            host_id=host.id if not isinstance(host, str) else host,
            threshold=threshold,
            consecutive_breaches=consecutive_breaches,
            target=target,
            enabled=enabled,
        )
        db_session.add(override)
        await db_session.commit()
        await db_session.refresh(override)
        return override

    return _make_override


@pytest.fixture
def make_deployment_target(db_session: AsyncSession) -> Callable[..., Any]:
    """Return an async factory that creates one ``deployment_targets`` row.

    Defaults follow the simulated hosts (plan 0.10.1): the checkout at ``/srv/app``, the
    ``compose`` service path, since a container host has no systemd to restart.
    """

    async def _make_target(
        host: Any,
        *,
        repo_path: str = "/srv/app",
        remote: str = "origin",
        branch: str = "main",
        service_kind: str = "compose",
        service_name: str = "demo",
        compose_file: str | None = "/srv/app/docker-compose.yml",
    ) -> Any:
        target = models.DeploymentTarget(
            host_id=host.id if not isinstance(host, str) else host,
            repo_path=repo_path,
            remote=remote,
            branch=branch,
            service_kind=service_kind,
            service_name=service_name,
            compose_file=compose_file,
        )
        db_session.add(target)
        await db_session.commit()
        await db_session.refresh(target)
        return target

    return _make_target


@pytest.fixture
def make_log_source(db_session: AsyncSession) -> Callable[..., Any]:
    """Return an async factory that creates one ``log_sources`` row.

    The path sits under ``allowed_root`` because that is the pair the agent re-validates:
    a source whose path escapes its root is one the agent refuses to open.
    """

    async def _make_source(
        host: Any,
        *,
        name: str = "app",
        path: str = "/var/log/fleetview/app.log",
        allowed_root: str = "/var/log/fleetview",
        enabled: bool = True,
    ) -> Any:
        source = models.LogSource(
            host_id=host.id if not isinstance(host, str) else host,
            name=name,
            path=path,
            allowed_root=allowed_root,
            enabled=enabled,
        )
        db_session.add(source)
        await db_session.commit()
        await db_session.refresh(source)
        return source

    return _make_source


@pytest.fixture
def make_service_check(db_session: AsyncSession) -> Callable[..., Any]:
    """Return an async factory that creates one ``service_checks`` row."""

    async def _make_check(
        host: Any,
        *,
        kind: str = "http",
        target: str = "127.0.0.1",
        port: int | None = 8080,
        path: str | None = "/health",
        interval_seconds: int = 60,
    ) -> Any:
        check = models.ServiceCheck(
            host_id=host.id if not isinstance(host, str) else host,
            kind=kind,
            target=target,
            port=port,
            path=path,
            interval_seconds=interval_seconds,
        )
        db_session.add(check)
        await db_session.commit()
        await db_session.refresh(check)
        return check

    return _make_check


@pytest.fixture
def make_status_interval(db_session: AsyncSession) -> Callable[..., Any]:
    """Return an async factory that creates one ``host_status_events`` row.

    An interval with no ``ended_at`` is the open one an SLA report reads as still in
    progress, so the default leaves it open unless the caller closes it. The default
    ``started_at`` is an hour before the real clock so the row lands inside the product's
    own default report windows; pass ``started_at`` — or take ``clock`` — for any assertion
    about a time.
    """

    async def _make_interval(
        host: Any,
        *,
        status: str = "up",
        started_at: datetime | None = None,
        ended_at: datetime | None = None,
        reason: str | None = None,
    ) -> Any:
        event = models.HostStatusEvent(
            host_id=host.id if not isinstance(host, str) else host,
            status=status,
            started_at=started_at or datetime.now(UTC) - timedelta(hours=1),
            ended_at=ended_at,
            reason=reason,
        )
        db_session.add(event)
        await db_session.commit()
        await db_session.refresh(event)
        return event

    return _make_interval


# --- the report builder ----------------------------------------------------------------


def _cpu_metrics(used_percent: float) -> CpuMetrics:
    """Turn a total CPU utilisation into the five fields a report carries.

    ``usage_total`` is never stored: it is derived as ``100 - usage_idle`` at evaluation
    (plan 0.4.6). Converting here keeps that derivation honest — a test that asks for 91 %
    busy produces a report the evaluator reads as 91 %.
    """
    used = min(max(used_percent, 0.0), 100.0)
    user = round(used * 0.6, 2)
    system = round(used * 0.3, 2)
    return CpuMetrics(
        usage_user=user,
        usage_system=system,
        usage_idle=round(100.0 - used, 2),
        usage_iowait=round(max(used - user - system, 0.0), 2),
        usage_steal=0.0,
    )


def _mem_metrics(used_percent: float, total_bytes: int = 8 * 1024**3) -> MemMetrics:
    """Turn a memory percentage into the six fields a report carries."""
    used = int(total_bytes * min(max(used_percent, 0.0), 100.0) / 100.0)
    return MemMetrics(
        used_percent=used_percent,
        used_bytes=used,
        available_bytes=total_bytes - used,
        total_bytes=total_bytes,
        cached_bytes=total_bytes // 10,
        swap_used_percent=0.0,
    )


def _default_disks() -> list[dict[str, Any]]:
    """One root filesystem, comfortably under every threshold."""
    return [
        {
            "device": "/dev/vda1",
            "path": "/",
            "fstype": "ext4",
            "used_percent": 50.0,
            "used_bytes": 20 * 1024**3,
            "free_bytes": 20 * 1024**3,
            "total_bytes": 40 * 1024**3,
            "inodes_free": 1_000_000,
        }
    ]


def _default_nets() -> list[dict[str, Any]]:
    """One ethernet interface with a steady rate."""
    return [
        {
            "interface": "eth0",
            "recv_bps": 1_048_576.0,
            "sent_bps": 524_288.0,
            "recv_errors": 0,
            "sent_errors": 0,
        }
    ]


@pytest.fixture
def make_inventory() -> Callable[..., InventoryBlock]:
    """Return a factory that builds the inventory half of a report.

    ``systemd`` defaults to ``False``, which is the simulated host's reality (plan 0.10.1):
    a container has no systemd, so service discovery runs on process and listening-port
    signatures and a discovered service carries no unit name. Every other list defaults to
    empty, so a test names only the facts its behaviour depends on.
    """

    def _make_inventory(
        *,
        hostname: str = "sim-host-a",
        fqdn: str | None = "sim-host-a.example.test",
        os: str = "Debian GNU/Linux 13 (trixie)",
        kernel: str = "6.12.9-amd64",
        arch: str = "amd64",
        boot_time: datetime | None = None,
        uptime_seconds: int = 86_400,
        load1: float = 1.42,
        load5: float = 1.18,
        load15: float = 0.96,
        interfaces: Sequence[Mapping[str, Any]] = (),
        listening_ports: Sequence[Mapping[str, Any]] = (),
        connections: Sequence[Mapping[str, Any]] = (),
        processes: Sequence[Mapping[str, Any]] = (),
        units: Sequence[Mapping[str, Any]] = (),
        containers: Sequence[Mapping[str, Any]] = (),
        log_sources: Sequence[Mapping[str, Any]] = (),
        systemd: bool = False,
        container_runtime_error: str | None = None,
    ) -> InventoryBlock:
        return InventoryBlock(
            hostname=hostname,
            fqdn=fqdn,
            os=os,
            kernel=kernel,
            arch=arch,
            boot_time=boot_time or datetime(2026, 4, 28, 3, 11, 2, tzinfo=UTC),
            uptime_seconds=uptime_seconds,
            load1=load1,
            load5=load5,
            load15=load15,
            interfaces=[InterfaceInfo(**dict(item)) for item in interfaces],
            listening_ports=[ListeningPort(**dict(item)) for item in listening_ports],
            connections=[ConnectionInfo(**dict(item)) for item in connections],
            processes=[ProcessInfo(**dict(item)) for item in processes],
            units=[SystemdUnit(**dict(item)) for item in units],
            containers=[ContainerInfo(**dict(item)) for item in containers],
            log_sources=[
                LogSourceInfo(
                    id=str(item["id"]),
                    path=str(item["path"]),
                    size_bytes=int(item.get("size_bytes", 0)),
                    inode=item.get("inode"),
                )
                for item in log_sources
            ],
            systemd=systemd,
            container_runtime_error=container_runtime_error,
        )

    return _make_inventory


@pytest.fixture
def make_report(make_inventory: Callable[..., InventoryBlock]) -> Callable[..., AgentReport]:
    """Return a factory that builds a valid :class:`app.schemas.agent.AgentReport`.

    The model is returned rather than a dict so the wire contract validates every report a
    test sends: ``.model_dump(mode="json")`` is the body, and a field named wrongly here is
    a validation error rather than a silent default.

    ``cpu_used_percent`` is converted to ``usage_idle`` internally, so the derived
    ``usage_total`` the evaluator reads is the number the test asked for. Passing
    ``cpu_used_percent=None`` omits the ``cpu`` block, which is what a report from a host
    whose first collection had no CPU reading looks like.

    Every other argument names one part of the report, so the cases the tests need —
    a second mounted filesystem, a ``tmpfs`` mount, a process missing from the table, a host
    with systemd — are expressible without editing this file.
    """

    def _make_report(
        host_id: Any,
        *,
        schema_version: int = 1,
        sequence: int = 1,
        collected_at: datetime | None = None,
        interval_seconds: int = 30,
        clock_offset_ms: int = 0,
        agent_version: str = "1.0.0-test",
        cpu_used_percent: float | None = 10.0,
        mem_used_percent: float = 40.0,
        disk: Sequence[Mapping[str, Any]] | None = None,
        net: Sequence[Mapping[str, Any]] | None = None,
        inventory: InventoryBlock | None = None,
        processes: Sequence[Mapping[str, Any]] | None = None,
        listening_ports: Sequence[Mapping[str, Any]] | None = None,
        connections: Sequence[Mapping[str, Any]] | None = None,
        units: Sequence[Mapping[str, Any]] | None = None,
        containers: Sequence[Mapping[str, Any]] | None = None,
        services: Sequence[Mapping[str, Any]] | None = None,
        systemd: bool = False,
        spool_dropped: int = 0,
    ) -> AgentReport:
        resolved_inventory = inventory or make_inventory(
            processes=processes or (),
            listening_ports=listening_ports or (),
            connections=connections or (),
            units=units or (),
            containers=containers or (),
            systemd=systemd,
        )
        return AgentReport(
            schema_version=schema_version,
            host_id=host_id if isinstance(host_id, str) else host_id.id,
            sequence=sequence,
            collected_at=collected_at or datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC),
            interval_seconds=interval_seconds,
            clock_offset_ms=clock_offset_ms,
            agent_version=agent_version,
            metrics=MetricsBlock(
                cpu=None if cpu_used_percent is None else _cpu_metrics(cpu_used_percent),
                mem=_mem_metrics(mem_used_percent),
                disk=[DiskMetrics(**dict(item)) for item in (disk or _default_disks())],
                net=[NetMetrics(**dict(item)) for item in (net or _default_nets())],
            ),
            inventory=resolved_inventory,
            services=[
                ServiceSignalIn(
                    signature=str(item["signature"]),
                    unit=item.get("unit"),
                    state=str(item.get("state", "")),
                    ports=[int(port) for port in item.get("ports", ())],
                    checks=[
                        ServiceCheckResult(**dict(check)) if isinstance(check, Mapping) else check
                        for check in item.get("checks", ())
                    ],
                )
                for item in (services or ())
            ],
            spool_dropped=spool_dropped,
        )

    return _make_report


# --- the clock -------------------------------------------------------------------------


@dataclass
class Clock:
    """A fixed aware UTC instant every time-sensitive test injects.

    ``report_interval_seconds`` staleness, breach windows, ticket expiry, rate-limit windows
    and retention cut-offs are all functions of time, and a test that waited for the real
    clock would be slow and flaky. Move this instead: ``clock.advance(90)`` is the ninety
    seconds a host has been silent, with no sleep anywhere.
    """

    now: datetime = field(default_factory=lambda: datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC))

    def advance(self, seconds: float) -> datetime:
        """Move the clock forward by ``seconds`` and return the new instant."""
        self.now = self.now + timedelta(seconds=seconds)
        return self.now

    def set(self, when: datetime) -> datetime:
        """Set the clock to ``when``; a naive value is refused rather than guessed at."""
        if when.tzinfo is None:
            raise ValueError("Clock.set needs an aware datetime")
        self.now = when.astimezone(UTC)
        return self.now


@pytest.fixture
def clock() -> Clock:
    """A fixed aware UTC clock, fresh for each test."""
    return Clock()


# --- running one worker tick on purpose ------------------------------------------------


@pytest.fixture
def run_job_once() -> Callable[..., Any]:
    """Return an async function that runs one named scheduler job's tick exactly once.

    The scheduler itself never ticks during a test — ``no_background_loops`` sees to that —
    so a worker is exercised deliberately: ``await run_job_once("liveness")`` runs the
    process-wide scheduler's registered job of that name through
    :meth:`app.workers.scheduler.Scheduler.run_once`, so what the tick did lands on the
    ``Job`` record :func:`app.workers.scheduler.status` — and therefore
    ``GET /api/v1/system/health`` and ``GET /healthz`` — publish, rather than on a record
    thrown away. The tick opens its own session through
    ``app.db.session.session_scope()``, which ``app_instance`` has already pointed at the
    test session, so the rows it writes are the ones the assertion reads.

    The tick itself is taken from :func:`app.workers.scheduler.default_jobs` on every call,
    because the registered job bound its tick when ``reset_scheduler()`` built it: a test
    that rebinds a worker's module-level ``run`` (``test_uptime_sla.py`` injects a clock
    that way) would otherwise tick the function the module held before the patch. A name no
    job carries raises the ``ValueError`` ``run_once`` raises, naming the registered jobs.
    """

    async def _run_job_once(name: str) -> Any:
        scheduler = scheduler_module.scheduler
        ticks = {job.name: job.tick for job in scheduler_module.default_jobs()}
        registered = next((job for job in scheduler.jobs() if job.name == name), None)
        if registered is not None and name in ticks:
            registered.tick = ticks[name]
        return await scheduler.run_once(name)

    return _run_job_once
