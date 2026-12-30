"""Integration tests for ``app.api.routes_agent`` against a real PostgreSQL 17 instance.

What is asserted here is the agent-facing contract plan 0.7.3 and plan 0.4.2 publish, over
the router's own three routes: ``POST /api/v1/agent/reports`` answers ``202`` with the
``ReportAck`` body and moves the host's last-seen state, ``POST /api/v1/agent/logs``
answers ``202`` with no body and stores the batch, and ``WSS /api/v1/agent/channel``
authenticates from the upgrade headers, registers the socket in
``app.agent_hub.registry`` and answers the agent's application-level ``ping`` with a
``pong``.

The credential is the agent's and only the agent's. A request with no ``Authorization``
header, with a wrong token and with a dashboard access JWT is refused ``401`` with the
uniform envelope, and the channel refuses the same three cases with plan 0.7.3's
close code ``1008``: the socket is accepted and then closed, because a close code
reaches the peer only on an established WebSocket. A body naming a
host other than the one the token authenticates is refused ``403`` and writes nothing.

The harness follows ``tests/integration/test_routes_hosts.py``: a small FastAPI
application carrying the router under ``/api/v1``, the project's ``AppError`` handler
rendered as the uniform envelope at the error's status code, ``get_session`` overridden
with the test's session, agent tokens minted with the real ``mint_agent_token`` under a
stubbed pepper, and HTTP requests issued through ``httpx.ASGITransport``. The control
channel is driven by calling the application's ASGI callable directly with a websocket
scope, so the message sequence itself is asserted on the test's own event loop.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is unset,
so a unit-only run needs no database. Every test works in its own throwaway schema
holding the whole ORM metadata, dropped on the way out, and nothing here reaches
InfluxDB: the store is faked at ``app.services.ingest.get_influx`` and the alert
evaluator is a recorder installed through ``app.services.ingest.set_evaluator`` so the
test observes what ingest hands the evaluator without needing a rule set; when no
recorder is installed, ingest resolves ``app.services.alerting.evaluate_report``.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
import sqlalchemy as sa
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

import app.settings as settings_module
from app.agent_hub import registry as hub_registry
from app.agent_hub.protocol import CLOSE_AUTH_FAILED
from app.api import deps as deps_module
from app.api import routes_agent
from app.api.deps import AGENT_HOST_HEADER, AGENT_LOGS_LIMIT, AGENT_REPORTS_LIMIT
from app.db.models import (
    Base,
    Host,
    HostStatusEvent,
    HostToken,
    JobRun,
    LogEntry,
    LogSource,
    Service,
    User,
)
from app.db.session import get_session
from app.schemas.common import AppError, ErrorCode
from app.security import jwt as jwt_module
from app.security import tokens as tokens_module
from app.security.jwt import create_access_token
from app.security.ratelimit import Limiter, reset_limiter
from app.security.tokens import auth_failures, mint_agent_token
from app.services import ingest, realtime, topology

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_NAME = "sim-host-a"
OTHER_HOST_NAME = "sim-host-b"
SOURCE_NAME = "nginx-access"
SOURCE_PATH = "/var/log/nginx/access.log"
SOURCE_ROOT = "/var/log"
DISABLED_SOURCE_NAME = "nginx-error"
DISABLED_SOURCE_PATH = "/var/log/nginx/error.log"

# Assembled at run time so no credential-shaped literal sits in this file; these are test
# signing values, never deployed secrets.
SECRET = "integration-agent" + "-secret" * 8
TOKEN_PEPPER = "integration-agent" + "-pepper" * 8

# The report the tests post, as the agent's own JSON (plan 0.4.2).
REPORT_AGENT_VERSION = "1.0.0"
REPORT_CLOCK_OFFSET_MS = 1_250
REPORT_INTERVAL_SECONDS = 30


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the agent route tests need a real PostgreSQL")
    scheme, separator, remainder = raw.partition("://")
    if separator == "" or remainder == "":
        pytest.skip(f"{DSN_ENV} is not a PostgreSQL DSN: cannot run the integration suite")
    if scheme == "postgresql+asyncpg":
        return raw
    if scheme in {"postgresql", "postgres"}:
        return f"postgresql+asyncpg://{remainder}"
    pytest.skip(f"{DSN_ENV} names another driver: the integration suite needs PostgreSQL")


@dataclass
class _Database:
    """The session and the rows one test works with."""

    session: AsyncSession
    engine: AsyncEngine
    host_id: str
    host_token: str
    other_host_id: str
    other_host_token: str
    source_id: int
    disabled_source_id: int
    user_id: int


class _RecordingInflux:
    """Stands in for ``app.influx.client.InfluxStore`` at the one method ingest calls."""

    def __init__(self) -> None:
        self.writes: list[list[Any]] = []

    async def write_samples(self, points: list[Any]) -> None:
        """Record the batch the report produced, as the store would send it."""
        self.writes.append(list(points))


class _RecordingEvaluator:
    """Stands in for ``app.services.alerting.evaluate_report``, recording the host id and
    sequence of every report ingest hands to its evaluator.
    """

    def __init__(self) -> None:
        self.calls: list[tuple[str, int]] = []

    async def __call__(
        self,
        host: Host,
        report: Any,
        *,
        session: AsyncSession,
        now: datetime | None = None,
    ) -> None:
        """Remember the report the ingest path handed over."""
        self.calls.append((host.id, report.sequence))


@pytest.fixture(autouse=True)
def _process_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind the configuration the token helpers read to a stub, never the environment."""
    stub = SimpleNamespace(jwt_secret=SECRET, agent_token_pepper=TOKEN_PEPPER)
    monkeypatch.setattr(settings_module, "get_settings", lambda: stub)
    monkeypatch.setattr(jwt_module, "get_settings", lambda: stub)
    monkeypatch.setattr(tokens_module, "get_settings", lambda: stub)


@pytest.fixture(autouse=True)
def _clean_process_state() -> Iterator[None]:
    """Clear every process-wide table these routes touch around each test."""
    reset_limiter()
    auth_failures.reset_all()
    hub_registry.reset_registry()
    realtime.reset_hub()
    topology.reset_topology()
    ingest.reset_ingest_state()
    ingest.set_evaluator(None)
    yield
    reset_limiter()
    auth_failures.reset_all()
    hub_registry.reset_registry()
    realtime.reset_hub()
    topology.reset_topology()
    ingest.reset_ingest_state()
    ingest.set_evaluator(None)


@pytest.fixture
async def database() -> AsyncIterator[_Database]:
    """Yield a session in a private schema holding the whole ORM metadata and its rows."""
    dsn = _database_url()
    schema_name = f"routes_agent_test_{uuid.uuid4().hex[:12]}"
    admin_engine = create_async_engine(dsn, poolclass=NullPool)
    try:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'CREATE SCHEMA "{schema_name}"'))
        engine = create_async_engine(
            dsn,
            poolclass=NullPool,
            connect_args={"server_settings": {"search_path": schema_name}},
        )
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            factory = async_sessionmaker(bind=engine, expire_on_commit=False)
            async with factory() as session:
                host = Host(name=HOST_NAME)
                other = Host(name=OTHER_HOST_NAME)
                user = User(
                    email="admin@fleetview.test",
                    password_hash="not-a-password-digest",
                    role="admin",
                    is_active=True,
                )
                session.add_all([host, other, user])
                await session.flush()
                first = mint_agent_token(pepper=TOKEN_PEPPER)
                second = mint_agent_token(pepper=TOKEN_PEPPER)
                session.add_all(
                    [
                        HostToken(
                            host_id=host.id,
                            token_hash=first.token_hash,
                            last_four=first.last_four,
                        ),
                        HostToken(
                            host_id=other.id,
                            token_hash=second.token_hash,
                            last_four=second.last_four,
                        ),
                    ]
                )
                source = LogSource(
                    host_id=host.id,
                    name=SOURCE_NAME,
                    path=SOURCE_PATH,
                    allowed_root=SOURCE_ROOT,
                    enabled=True,
                )
                disabled = LogSource(
                    host_id=host.id,
                    name=DISABLED_SOURCE_NAME,
                    path=DISABLED_SOURCE_PATH,
                    allowed_root=SOURCE_ROOT,
                    enabled=False,
                )
                session.add_all([source, disabled])
                await session.commit()
                await _create_log_partition(session, NOW.date())
                yield _Database(
                    session=session,
                    engine=engine,
                    host_id=host.id,
                    host_token=first.token,
                    other_host_id=other.id,
                    other_host_token=second.token,
                    source_id=int(source.id),
                    disabled_source_id=int(disabled.id),
                    user_id=int(user.id),
                )
        finally:
            await engine.dispose()
    finally:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
        await admin_engine.dispose()


async def _create_log_partition(session: AsyncSession, day: date) -> None:
    """Create the ``log_entries`` day partition for ``day``, as migration 0002 does.

    ``app.services.logs.store`` refuses to rewrite a line's timestamp into a partition
    that does not exist, so the route's success path needs one; the trigger that fills
    ``ts_search`` is irrelevant here, because nothing in this suite searches the text.
    """
    name = f"log_entries_{day:%Y%m%d}"
    start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    stop = start + timedelta(days=1)
    await session.execute(
        sa.text(
            f'CREATE TABLE IF NOT EXISTS "{name}" PARTITION OF log_entries '
            f"FOR VALUES FROM ('{start.isoformat()}') TO ('{stop.isoformat()}')"
        )
    )
    await session.commit()


# --------------------------------------------------------------------------- harness


async def _app_error_response(_request: Request, error: AppError) -> JSONResponse:
    """Render an ``AppError`` as the uniform envelope at its status code, as ``app.main`` does.

    ``AppError.http_response`` is what puts ``Retry-After`` on a ``429``: the limiter
    carries the wait in ``details["retry_after"]`` and the API promises it as a header, so
    a harness that built the body itself would hide the header the routes rely on.
    """
    rendered = error.http_response()
    return JSONResponse(
        status_code=rendered.status_code,
        content=rendered.body,
        headers=rendered.headers,
    )


def _build_app(session: AsyncSession) -> FastAPI:
    """Build a FastAPI app carrying the router, the error handler and the session override."""
    app = FastAPI()
    app.include_router(routes_agent.router, prefix="/api/v1")
    app.add_exception_handler(AppError, _app_error_response)
    app.dependency_overrides[get_session] = lambda: session
    return app


async def _request(
    app: FastAPI,
    method: str,
    path: str,
    *,
    payload: dict[str, object] | None = None,
    headers: dict[str, str] | None = None,
) -> httpx.Response:
    """Issue one request against the test app over ASGI, opening no socket."""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        return await client.request(method, path, json=payload, headers=headers)


def _agent_headers(database: _Database, *, token: str | None = None) -> dict[str, str]:
    """Return the headers an agent presents on every ingest request (plan 0.4.2)."""
    return {
        "Authorization": f"Bearer {token if token is not None else database.host_token}",
        AGENT_HOST_HEADER: database.host_id,
    }


def _report(
    host_id: str,
    sequence: int,
    *,
    collected_at: datetime = NOW,
    clock_offset_ms: int = REPORT_CLOCK_OFFSET_MS,
) -> dict[str, Any]:
    """Return one report body in the exact JSON shape ``AgentReport`` reads."""
    return {
        "schema_version": 1,
        "host_id": host_id,
        "sequence": sequence,
        "collected_at": collected_at.isoformat(),
        "interval_seconds": REPORT_INTERVAL_SECONDS,
        "clock_offset_ms": clock_offset_ms,
        "agent_version": REPORT_AGENT_VERSION,
        "metrics": {
            "cpu": {
                "usage_user": 41.2,
                "usage_system": 12.7,
                "usage_idle": 44.9,
                "usage_iowait": 1.1,
                "usage_steal": 0.0,
            },
            "mem": {
                "used_percent": 63.4,
                "used_bytes": 4_257_218_560,
                "available_bytes": 2_458_353_664,
                "total_bytes": 8_323_203_072,
                "cached_bytes": 1_752_207_360,
                "swap_used_percent": 2.0,
            },
            "disk": [],
            "net": [],
        },
        "inventory": {"hostname": HOST_NAME, "systemd": False},
        "services": [],
        "spool_dropped": 0,
    }


def _log_batch(host_id: str, source_id: int, *, dropped: int = 0) -> dict[str, Any]:
    """Return one log batch body in the exact JSON shape ``AgentLogBatch`` reads."""
    return {
        "schema_version": 1,
        "host_id": host_id,
        "source_id": source_id,
        "sent_at": NOW.isoformat(),
        "dropped": dropped,
        "lines": [
            {"ts": NOW.isoformat(), "level": "info", "message": "GET /healthz 200"},
            {
                "ts": (NOW + timedelta(seconds=1)).isoformat(),
                "level": "error",
                "message": "payment-gateway timeout",
            },
        ],
    }


# --------------------------------------------------------------------------- reports


async def test_a_report_is_accepted_and_moves_the_hosts_last_seen_state(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``202`` with ``{"accepted": true, "duplicate": false}`` and the host row updated."""
    influx = _RecordingInflux()
    monkeypatch.setattr(ingest, "get_influx", lambda: influx)
    ingest.set_evaluator(_RecordingEvaluator())
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        "/api/v1/agent/reports",
        payload=_report(database.host_id, 41),
        headers=_agent_headers(database),
    )

    assert response.status_code == 202
    assert response.json() == {"accepted": True, "duplicate": False}
    assert len(influx.writes) == 1
    host = await database.session.get(Host, database.host_id)
    assert host is not None
    assert host.last_report_at is not None
    assert host.last_report_at > NOW
    assert host.report_interval_seconds == REPORT_INTERVAL_SECONDS
    assert host.clock_offset_ms == REPORT_CLOCK_OFFSET_MS
    assert host.agent_version == REPORT_AGENT_VERSION
    assert host.status == "up"
    intervals = (
        (
            await database.session.execute(
                select(HostStatusEvent).where(HostStatusEvent.host_id == database.host_id)
            )
        )
        .scalars()
        .all()
    )
    assert [(row.status, row.ended_at) for row in intervals] == [("up", None)]


async def test_a_clock_offset_outside_int32_is_refused_422_and_writes_nothing(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A value ``hosts.clock_offset_ms`` cannot hold is ``422``, never a ``500`` at commit.

    The column is a 32-bit integer: an unbounded report reached the host row's UPDATE
    and failed there, answering 500, and every later report from that host failed the
    same way. The schema now refuses the value before any write, so the host row keeps
    its pre-report state and no interval opens.
    """
    influx = _RecordingInflux()
    monkeypatch.setattr(ingest, "get_influx", lambda: influx)
    evaluator = _RecordingEvaluator()
    ingest.set_evaluator(evaluator)
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        "/api/v1/agent/reports",
        payload=_report(database.host_id, 51, clock_offset_ms=2**31),
        headers=_agent_headers(database),
    )

    assert response.status_code == 422
    host = await database.session.get(Host, database.host_id)
    assert host is not None
    await database.session.refresh(host)
    assert host.clock_offset_ms is None
    assert host.last_report_at is None
    assert host.status == "pending"
    assert influx.writes == []
    assert evaluator.calls == []
    events = (
        (
            await database.session.execute(
                select(HostStatusEvent).where(HostStatusEvent.host_id == database.host_id)
            )
        )
        .scalars()
        .all()
    )
    assert events == []


async def test_a_service_unit_past_its_column_is_refused_422_and_writes_nothing(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A ``unit`` longer than ``services.unit``'s ``VARCHAR(255)`` is ``422``, not a failed upsert.

    Discovery writes a signal's signature and unit into the ``services`` row verbatim, so
    an unbounded report failed that insert with a ``DataError`` inside ingest's discovery
    savepoint: the report still answered ``202``, the failure was recorded as a
    ``job_runs`` row for ``ingest_discovery``, and every later report from the same host
    failed the identical way, freezing its discovered-service inventory. The schema now
    refuses the value before any write, so the report leaves no trace at all.
    """
    influx = _RecordingInflux()
    monkeypatch.setattr(ingest, "get_influx", lambda: influx)
    evaluator = _RecordingEvaluator()
    ingest.set_evaluator(evaluator)
    app = _build_app(database.session)
    payload = _report(database.host_id, 52)
    payload["services"] = [{"signature": "nginx", "unit": "u" * 300}]

    response = await _request(
        app,
        "POST",
        "/api/v1/agent/reports",
        payload=payload,
        headers=_agent_headers(database),
    )

    assert response.status_code == 422
    assert [(error["type"], error["loc"]) for error in response.json()["detail"]] == [
        ("string_too_long", ["body", "services", 0, "unit"])
    ]
    host = await database.session.get(Host, database.host_id)
    assert host is not None
    await database.session.refresh(host)
    assert host.last_report_at is None
    assert host.status == "pending"
    assert influx.writes == []
    assert evaluator.calls == []
    job_runs = (
        (
            await database.session.execute(
                select(JobRun).where(JobRun.job == ingest.JOB_INGEST_DISCOVERY)
            )
        )
        .scalars()
        .all()
    )
    assert job_runs == []
    services = (
        (await database.session.execute(select(Service).where(Service.host_id == database.host_id)))
        .scalars()
        .all()
    )
    assert services == []


async def test_a_retried_sequence_is_a_duplicate_and_skips_evaluation(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The second post of one sequence is a duplicate, evaluated once, written twice."""
    influx = _RecordingInflux()
    monkeypatch.setattr(ingest, "get_influx", lambda: influx)
    evaluator = _RecordingEvaluator()
    ingest.set_evaluator(evaluator)
    app = _build_app(database.session)

    first = await _request(
        app,
        "POST",
        "/api/v1/agent/reports",
        payload=_report(database.host_id, 7),
        headers=_agent_headers(database),
    )
    second = await _request(
        app,
        "POST",
        "/api/v1/agent/reports",
        payload=_report(database.host_id, 7),
        headers=_agent_headers(database),
    )

    assert first.status_code == 202
    assert first.json() == {"accepted": True, "duplicate": False}
    assert second.status_code == 202
    assert second.json() == {"accepted": True, "duplicate": True}
    assert evaluator.calls == [(database.host_id, 7)]
    assert len(influx.writes) == 2


async def test_a_report_naming_another_host_is_refused_403(database: _Database) -> None:
    """A body that names a host other than the authenticated one writes nothing."""
    ingest.set_evaluator(_RecordingEvaluator())
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        "/api/v1/agent/reports",
        payload=_report(database.other_host_id, 1),
        headers=_agent_headers(database),
    )

    assert response.status_code == 403
    assert response.json()["error"]["code"] == ErrorCode.forbidden.value
    other = await database.session.get(Host, database.other_host_id)
    assert other is not None
    assert other.last_report_at is None
    assert other.status == "pending"


async def test_a_missing_dashboard_or_wrong_agent_credential_is_refused_401(
    database: _Database,
) -> None:
    """No header, a dashboard JWT and a wrong token are the one ``401`` of the agent scheme."""
    app = _build_app(database.session)
    body = _report(database.host_id, 1)
    access_token, _expires_in = create_access_token(user_id=database.user_id, role="admin")

    missing = await _request(app, "POST", "/api/v1/agent/reports", payload=body)
    dashboard = await _request(
        app,
        "POST",
        "/api/v1/agent/reports",
        payload=body,
        headers={
            "Authorization": f"Bearer {access_token}",
            AGENT_HOST_HEADER: database.host_id,
        },
    )
    wrong = await _request(
        app,
        "POST",
        "/api/v1/agent/reports",
        payload=body,
        headers=_agent_headers(database, token="not-the-hosts-token"),
    )

    for response in (missing, dashboard, wrong):
        assert response.status_code == 401
        assert response.json()["error"]["code"] == ErrorCode.unauthorized.value
    host = await database.session.get(Host, database.host_id)
    assert host is not None
    assert host.last_report_at is None


async def test_the_report_limit_is_ten_per_minute_per_host(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The eleventh report of one minute is ``429`` with ``Retry-After``."""
    monkeypatch.setattr(ingest, "get_influx", lambda: _RecordingInflux())
    ingest.set_evaluator(_RecordingEvaluator())
    app = _build_app(database.session)

    for sequence in range(10):
        accepted = await _request(
            app,
            "POST",
            "/api/v1/agent/reports",
            payload=_report(database.host_id, sequence),
            headers=_agent_headers(database),
        )
        assert accepted.status_code == 202

    throttled = await _request(
        app,
        "POST",
        "/api/v1/agent/reports",
        payload=_report(database.host_id, 10),
        headers=_agent_headers(database),
    )

    assert throttled.status_code == 429
    assert throttled.json()["error"]["code"] == ErrorCode.rate_limited.value
    assert int(throttled.headers["Retry-After"]) >= 1


def _freeze_limiter(monkeypatch: pytest.MonkeyPatch) -> None:
    """Install a limiter whose clock never advances, so one burst is judged exactly.

    The limiter refills continuously — one log batch a second, one report every six
    seconds — so a burst of sixty log batches that takes a couple of seconds over HTTP
    refills as it runs and would never exhaust its allowance. A frozen clock makes the
    burst the exact test of the published budget, as the unit tests do with their
    injected clock. ``rate_limit`` reads ``app.api.deps.limiter`` at call time, so
    replacing it here covers every route in the test.
    """
    monkeypatch.setattr(deps_module, "limiter", Limiter(clock=lambda: 1_000.0))


async def test_a_host_at_its_report_ceiling_still_ships_its_log_batches(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Spending the report allowance leaves the log-batch allowance intact (plan 0.7.3).

    The two ingest routes are published as two budgets for one host — 10 reports/min and
    60 log batches/min — so a host refused its eleventh report is still accepted on its
    next log batch rather than drawing both from one bucket.
    """
    monkeypatch.setattr(ingest, "get_influx", lambda: _RecordingInflux())
    ingest.set_evaluator(_RecordingEvaluator())
    _freeze_limiter(monkeypatch)
    app = _build_app(database.session)

    for sequence in range(AGENT_REPORTS_LIMIT[0]):
        accepted = await _request(
            app,
            "POST",
            "/api/v1/agent/reports",
            payload=_report(database.host_id, sequence),
            headers=_agent_headers(database),
        )
        assert accepted.status_code == 202
    throttled = await _request(
        app,
        "POST",
        "/api/v1/agent/reports",
        payload=_report(database.host_id, AGENT_REPORTS_LIMIT[0]),
        headers=_agent_headers(database),
    )
    assert throttled.status_code == 429

    batch = await _request(
        app,
        "POST",
        "/api/v1/agent/logs",
        payload=_log_batch(database.host_id, database.source_id),
        headers=_agent_headers(database),
    )

    assert batch.status_code == 202


async def test_the_log_batch_limit_is_enforced_on_its_own_budget(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Sixty log batches in a minute pass; the sixty-first is ``429`` with ``Retry-After``."""
    _freeze_limiter(monkeypatch)
    app = _build_app(database.session)

    for _ in range(AGENT_LOGS_LIMIT[0]):
        accepted = await _request(
            app,
            "POST",
            "/api/v1/agent/logs",
            payload=_log_batch(database.host_id, database.source_id),
            headers=_agent_headers(database),
        )
        assert accepted.status_code == 202

    throttled = await _request(
        app,
        "POST",
        "/api/v1/agent/logs",
        payload=_log_batch(database.host_id, database.source_id),
        headers=_agent_headers(database),
    )

    assert throttled.status_code == 429
    assert throttled.json()["error"]["code"] == ErrorCode.rate_limited.value
    assert int(throttled.headers["Retry-After"]) >= 1


async def test_a_host_that_spent_its_log_batches_can_still_report(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Draining the log-batch allowance leaves the report allowance untouched."""
    influx = _RecordingInflux()
    monkeypatch.setattr(ingest, "get_influx", lambda: influx)
    ingest.set_evaluator(_RecordingEvaluator())
    _freeze_limiter(monkeypatch)
    app = _build_app(database.session)

    for _ in range(AGENT_LOGS_LIMIT[0]):
        accepted = await _request(
            app,
            "POST",
            "/api/v1/agent/logs",
            payload=_log_batch(database.host_id, database.source_id),
            headers=_agent_headers(database),
        )
        assert accepted.status_code == 202
    throttled = await _request(
        app,
        "POST",
        "/api/v1/agent/logs",
        payload=_log_batch(database.host_id, database.source_id),
        headers=_agent_headers(database),
    )
    assert throttled.status_code == 429

    report = await _request(
        app,
        "POST",
        "/api/v1/agent/reports",
        payload=_report(database.host_id, 1),
        headers=_agent_headers(database),
    )

    assert report.status_code == 202
    assert report.json() == {"accepted": True, "duplicate": False}
    assert len(influx.writes) == 1


# ------------------------------------------------------------------------------ logs


async def test_a_log_batch_is_accepted_with_no_body(database: _Database) -> None:
    """``202`` with an empty body, and the lines are in ``log_entries`` for the host."""
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        "/api/v1/agent/logs",
        payload=_log_batch(database.host_id, database.source_id, dropped=3),
        headers=_agent_headers(database),
    )

    assert response.status_code == 202
    assert response.content == b""
    stored = (
        await database.session.execute(
            select(func.count())
            .select_from(LogEntry)
            .where(LogEntry.host_id == database.host_id)
            .where(LogEntry.source_id == database.source_id)
        )
    ).scalar_one()
    assert stored == 2


async def test_a_log_batch_for_a_disabled_or_unknown_source_is_refused_404(
    database: _Database,
) -> None:
    """A source the host does not have, or one an administrator disabled, stores nothing."""
    app = _build_app(database.session)

    disabled = await _request(
        app,
        "POST",
        "/api/v1/agent/logs",
        payload=_log_batch(database.host_id, database.disabled_source_id),
        headers=_agent_headers(database),
    )
    unknown = await _request(
        app,
        "POST",
        "/api/v1/agent/logs",
        payload=_log_batch(database.host_id, 987_654),
        headers=_agent_headers(database),
    )

    for response in (disabled, unknown):
        assert response.status_code == 404
        assert response.json()["error"]["code"] == ErrorCode.not_found.value
    stored = (
        await database.session.execute(select(func.count()).select_from(LogEntry))
    ).scalar_one()
    assert stored == 0


async def test_a_log_batch_naming_another_host_is_refused_403(database: _Database) -> None:
    """A batch carrying another host's id cannot write into that host's source."""
    app = _build_app(database.session)

    response = await _request(
        app,
        "POST",
        "/api/v1/agent/logs",
        payload=_log_batch(database.other_host_id, database.source_id),
        headers=_agent_headers(database),
    )

    assert response.status_code == 403
    assert response.json()["error"]["code"] == ErrorCode.forbidden.value
    stored = (
        await database.session.execute(select(func.count()).select_from(LogEntry))
    ).scalar_one()
    assert stored == 0


# --------------------------------------------------------------------------- channel


class _ChannelPeer:
    """An ASGI websocket peer that feeds inbound messages and records what is sent."""

    def __init__(self) -> None:
        self.inbound: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.sent: list[dict[str, Any]] = []
        self.accepted = asyncio.Event()

    async def receive(self) -> dict[str, Any]:
        """Return the next inbound ASGI message a test pushed."""
        return await self.inbound.get()

    async def send(self, message: dict[str, Any]) -> None:
        """Record one outbound ASGI message and note the handshake's acceptance."""
        self.sent.append(message)
        if message["type"] == "websocket.accept":
            self.accepted.set()

    async def push(self, message: dict[str, Any]) -> None:
        """Hand one inbound ASGI message to the application."""
        await self.inbound.put(message)


def _channel_scope(host_id: str | None, token: str | None) -> dict[str, Any]:
    """Return the websocket scope one agent's upgrade request arrives in."""
    headers = [
        (b"host", b"testserver"),
        (b"connection", b"upgrade"),
        (b"sec-websocket-version", b"13"),
    ]
    if host_id is not None:
        headers.append((AGENT_HOST_HEADER.lower().encode(), host_id.encode()))
    if token is not None:
        headers.append((b"authorization", f"Bearer {token}".encode()))
    return {
        "type": "websocket",
        "asgi": {"version": "3.0", "spec_version": "2.4"},
        "http_version": "1.1",
        "scheme": "ws",
        "path": "/api/v1/agent/channel",
        "raw_path": b"/api/v1/agent/channel",
        "root_path": "",
        "query_string": b"",
        "headers": headers,
        "client": ("127.0.0.1", 50000),
        "server": ("testserver", 80),
        "subprotocols": [],
        "state": {},
        "extensions": {},
    }


async def _wait_for(predicate: Callable[[], bool], *, budget_ms: int = 5_000) -> None:
    """Wait until ``predicate()`` is true, failing the test if it never becomes true."""
    deadline = asyncio.get_running_loop().time() + budget_ms / 1_000
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("timed out waiting for the channel to respond")
        await asyncio.sleep(0.005)


def _texts(sent: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return the JSON payloads of every ``websocket.send`` message, in order."""
    return [json.loads(message["text"]) for message in sent if message["type"] == "websocket.send"]


async def test_an_unauthenticated_channel_is_closed_with_1008(
    database: _Database,
) -> None:
    """No credential is an accept followed by plan 0.7.3's ``1008``, nothing registered."""
    app = _build_app(database.session)
    peer = _ChannelPeer()
    await peer.push({"type": "websocket.connect"})

    await app(_channel_scope(database.host_id, None), peer.receive, peer.send)

    assert [message["type"] for message in peer.sent] == ["websocket.accept", "websocket.close"]
    assert peer.sent[1]["code"] == CLOSE_AUTH_FAILED
    assert peer.sent[1]["reason"] == "agent authentication failed"
    assert hub_registry.registry.stats()["connected"] == 0
    assert not hub_registry.registry.is_connected(database.host_id)


async def test_an_authenticated_channel_registers_answers_ping_and_unregisters(
    database: _Database,
) -> None:
    """The channel joins the registry, answers a ``ping`` with a ``pong`` and leaves it."""
    app = _build_app(database.session)
    peer = _ChannelPeer()
    await peer.push({"type": "websocket.connect"})

    task = asyncio.create_task(
        app(_channel_scope(database.host_id, database.host_token), peer.receive, peer.send)
    )
    try:
        await asyncio.wait_for(peer.accepted.wait(), timeout=5)
        await _wait_for(lambda: hub_registry.registry.stats()["connected"] == 1)
        assert hub_registry.registry.is_connected(database.host_id)

        await peer.push(
            {
                "type": "websocket.receive",
                "text": json.dumps(
                    {"id": "01JQ8Z6T9K4M2X5V7B1C3D5E7F", "type": "ping", "payload": {}}
                ),
            }
        )
        await _wait_for(lambda: bool(_texts(peer.sent)))
        assert _texts(peer.sent)[0] == {
            "id": "01JQ8Z6T9K4M2X5V7B1C3D5E7F",
            "type": "pong",
            "payload": {},
        }

        await peer.push({"type": "websocket.disconnect", "code": 1000})
        await asyncio.wait_for(task, timeout=5)
    finally:
        if not task.done():
            # End the socket the way a peer does instead of cancelling the handler: a
            # cancellation inside its transaction would leave the shared test session in
            # a half-rolled-back state for the fixture's teardown.
            await peer.push({"type": "websocket.disconnect", "code": 1000})
            with contextlib.suppress(asyncio.TimeoutError, Exception):
                await asyncio.wait_for(task, timeout=5)
    assert hub_registry.registry.stats()["connected"] == 0


async def test_a_channel_with_a_wrong_token_is_closed_with_1008(database: _Database) -> None:
    """A wrong agent token opens no channel: the socket closes ``1008`` and the failure counts."""
    app = _build_app(database.session)
    peer = _ChannelPeer()
    await peer.push({"type": "websocket.connect"})

    await app(_channel_scope(database.host_id, "not-the-hosts-token"), peer.receive, peer.send)

    assert [message["type"] for message in peer.sent] == ["websocket.accept", "websocket.close"]
    assert peer.sent[1]["code"] == CLOSE_AUTH_FAILED
    assert peer.sent[1]["reason"] == "agent authentication failed"
    assert hub_registry.registry.stats()["connected"] == 0
    assert not hub_registry.registry.is_connected(database.host_id)
    assert auth_failures.failures(database.host_id) == 1


# -------------------------------------------------------------------- disabled host
#
# ``PATCH /hosts/{id}`` with ``disabled: true`` sets ``hosts.status`` and leaves the
# ``host_tokens`` row intact, so the enforcement has to live in agent authentication: a
# disabled host's valid token is refused the same ``401`` (and the channel the same
# ``1008``), the refusal is not counted, and the token still works once the host is
# re-enabled.


async def _set_host_status(database: _Database, status: str) -> None:
    """Set the host row's status and commit it, as ``PATCH /hosts/{id}`` does."""
    host = await database.session.get(Host, database.host_id)
    assert host is not None
    host.status = status
    await database.session.commit()


async def _host_token_row(database: _Database) -> HostToken:
    """Return the host's single ``host_tokens`` row, re-read from the database."""
    return (
        await database.session.execute(
            select(HostToken).where(HostToken.host_id == database.host_id)
        )
    ).scalar_one()


def _uniform_refusal() -> dict[str, Any]:
    """Return the one ``401`` envelope every refused agent credential answers."""
    return {
        "error": {
            "code": ErrorCode.unauthorized.value,
            "message": "agent authentication failed",
            "details": {},
        }
    }


async def test_a_disabled_host_is_refused_401_on_both_ingest_routes(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A disabled host's valid token stores nothing on either route and counts no failure."""
    influx = _RecordingInflux()
    monkeypatch.setattr(ingest, "get_influx", lambda: influx)
    ingest.set_evaluator(_RecordingEvaluator())
    await _set_host_status(database, "disabled")
    app = _build_app(database.session)

    report = await _request(
        app,
        "POST",
        "/api/v1/agent/reports",
        payload=_report(database.host_id, 1),
        headers=_agent_headers(database),
    )
    batch = await _request(
        app,
        "POST",
        "/api/v1/agent/logs",
        payload=_log_batch(database.host_id, database.source_id),
        headers=_agent_headers(database),
    )

    for response in (report, batch):
        assert response.status_code == 401
        assert response.json() == _uniform_refusal()
    assert influx.writes == [], "no report reached the time-series store"
    stored = (
        await database.session.execute(select(func.count()).select_from(LogEntry))
    ).scalar_one()
    assert stored == 0
    assert auth_failures.failures(database.host_id) == 0
    assert (await _host_token_row(database)).revoked_at is None
    host = await database.session.get(Host, database.host_id)
    assert host is not None
    assert host.status == "disabled"
    assert host.last_report_at is None


async def test_a_disabled_hosts_channel_is_closed_with_1008(database: _Database) -> None:
    """A disabled host's valid token opens no channel: the accept then the ``1008`` close."""
    await _set_host_status(database, "disabled")
    app = _build_app(database.session)
    peer = _ChannelPeer()
    await peer.push({"type": "websocket.connect"})

    await app(_channel_scope(database.host_id, database.host_token), peer.receive, peer.send)

    assert [message["type"] for message in peer.sent] == ["websocket.accept", "websocket.close"]
    assert peer.sent[1]["code"] == CLOSE_AUTH_FAILED
    assert peer.sent[1]["reason"] == "agent authentication failed"
    assert hub_registry.registry.stats()["connected"] == 0
    assert not hub_registry.registry.is_connected(database.host_id)
    assert auth_failures.failures(database.host_id) == 0
    assert (await _host_token_row(database)).revoked_at is None


async def test_re_enabling_a_host_resumes_the_same_agent_token(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The token refused while the host was disabled is accepted again once it is restored."""
    influx = _RecordingInflux()
    monkeypatch.setattr(ingest, "get_influx", lambda: influx)
    ingest.set_evaluator(_RecordingEvaluator())
    app = _build_app(database.session)
    await _set_host_status(database, "disabled")

    refused = await _request(
        app,
        "POST",
        "/api/v1/agent/reports",
        payload=_report(database.host_id, 1),
        headers=_agent_headers(database),
    )
    assert refused.status_code == 401
    assert refused.json() == _uniform_refusal()

    await _set_host_status(database, "up")
    accepted = await _request(
        app,
        "POST",
        "/api/v1/agent/reports",
        payload=_report(database.host_id, 1),
        headers=_agent_headers(database),
    )

    assert accepted.status_code == 202
    assert accepted.json() == {"accepted": True, "duplicate": False}
    assert len(influx.writes) == 1
    host = await database.session.get(Host, database.host_id)
    assert host is not None
    assert host.status == "up"
    assert host.last_report_at is not None


# ------------------------------------------------------------------------- publishing


async def test_the_router_publishes_the_agent_paths(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The two ingest paths are in the OpenAPI document and the channel is a route."""
    monkeypatch.setattr(ingest, "get_influx", lambda: _RecordingInflux())
    app = _build_app(database.session)

    paths = app.openapi()["paths"]

    assert set(paths) == {"/api/v1/agent/reports", "/api/v1/agent/logs"}
    assert set(paths["/api/v1/agent/reports"]) == {"post"}
    assert set(paths["/api/v1/agent/logs"]) == {"post"}
    assert "202" in paths["/api/v1/agent/reports"]["post"]["responses"]
    assert "202" in paths["/api/v1/agent/logs"]["post"]["responses"]
    assert "503" in paths["/api/v1/agent/reports"]["post"]["responses"]
    assert "503" in paths["/api/v1/agent/logs"]["post"]["responses"]
    channel = [
        route
        for route in routes_agent.router.routes
        if getattr(route, "path", None) == "/agent/channel"
    ]
    assert len(channel) == 1


# ------------------------------------------------------------------- store outage
#
# While PostgreSQL is unreachable an asyncpg connect failure reaches the routes as the
# OSError it is (ConnectionRefusedError, socket.gaierror) and a connection lost mid-session
# as sqlalchemy.exc.OperationalError or InterfaceError: the dialect wraps neither into an
# AppError. Both agent ingest routes classify those through
# ``app.db.session.database_unavailable`` and answer ``503 storage_unavailable`` — the
# answer that sends the agent back to its spool or its log ring — and never report a defect
# as the same status (plan 0.3.3, 0.14.1).


class _OutageSession:
    """A session double whose PostgreSQL access fails the way an unreachable store does.

    The real session is wrapped rather than replaced, so a test can let the agent
    credential lookup succeed and fail only what follows it. ``allow_executes`` is how many
    ``execute`` calls reach the database before every later one raises ``error``: ``0``
    makes the credential lookup itself the failure, ``1`` lets authentication pass and
    fails the handler's first store call. ``fail_commit`` lets every statement through and
    raises ``error`` from ``commit`` instead, after rolling the real transaction back —
    what ``app.db.session.get_session`` does in production when a handler raises, so the
    rows the route inserted are not left in an open transaction for the assertions to see.
    """

    def __init__(
        self,
        session: AsyncSession,
        error: Exception,
        *,
        allow_executes: int = 0,
        fail_commit: bool = False,
    ) -> None:
        self._session = session
        self._error = error
        self._allow_executes = allow_executes
        self._fail_commit = fail_commit
        self.executes = 0

    def __getattr__(self, name: str) -> Any:
        """Delegate everything else — ``get``, ``rollback``, ``begin_nested`` — untouched."""
        return getattr(self._session, name)

    async def execute(self, *args: Any, **kwargs: Any) -> Any:
        """Run the statement while the allowance lasts, then raise the configured error."""
        if self._fail_commit:
            return await self._session.execute(*args, **kwargs)
        if self.executes >= self._allow_executes:
            raise self._error
        self.executes += 1
        return await self._session.execute(*args, **kwargs)

    async def commit(self) -> None:
        """Commit normally, or roll back and raise the configured error as a dead link does."""
        if not self._fail_commit:
            await self._session.commit()
            return
        await self._session.rollback()
        raise self._error


def _connection_refused() -> OSError:
    """Return what an asyncpg connect attempt raises while PostgreSQL is down."""
    return ConnectionRefusedError(111, "Connection refused")


def _connection_lost(statement: str) -> sa.exc.OperationalError:
    """Return what SQLAlchemy raises when the connection drops mid-session."""
    return sa.exc.OperationalError(statement, {}, _connection_refused())


def _assert_storage_unavailable(response: httpx.Response) -> None:
    """Assert the one ``503`` envelope a relational-store outage answers."""
    assert response.status_code == 503
    error = response.json()["error"]
    assert error["code"] == ErrorCode.storage_unavailable.value
    assert error["details"] == {}
    assert "Connection refused" not in error["message"]


async def _stored_log_lines(database: _Database) -> int:
    """Return how many ``log_entries`` rows are stored."""
    return (await database.session.execute(select(func.count()).select_from(LogEntry))).scalar_one()


async def test_an_unreachable_database_during_authentication_answers_503(
    database: _Database,
) -> None:
    """The credential lookup is the first store touch: its outage is ``503``, not ``500``.

    No authentication failure is counted and no token is revoked: a refused connection
    says nothing about the credential the agent presented.
    """
    app = _build_app(_OutageSession(database.session, _connection_refused()))

    response = await _request(
        app,
        "POST",
        "/api/v1/agent/logs",
        payload=_log_batch(database.host_id, database.source_id),
        headers=_agent_headers(database),
    )

    _assert_storage_unavailable(response)
    assert await _stored_log_lines(database) == 0
    assert auth_failures.failures(database.host_id) == 0
    assert (await _host_token_row(database)).revoked_at is None


@pytest.mark.parametrize(
    "error",
    [
        _connection_lost("SELECT log_sources.name, log_sources.enabled FROM log_sources"),
        _connection_refused(),
    ],
    ids=["operational-error", "connection-refused"],
)
async def test_a_database_outage_during_the_log_store_answers_503(
    database: _Database, error: Exception
) -> None:
    """Authentication passes; the handler's own store call is the failure, and nothing lands."""
    app = _build_app(_OutageSession(database.session, error, allow_executes=1))

    response = await _request(
        app,
        "POST",
        "/api/v1/agent/logs",
        payload=_log_batch(database.host_id, database.source_id),
        headers=_agent_headers(database),
    )

    _assert_storage_unavailable(response)
    assert await _stored_log_lines(database) == 0


async def test_a_database_outage_at_commit_answers_503_and_stores_no_log_row(
    database: _Database,
) -> None:
    """The insert ran inside the transaction; the dead link at commit answers ``503``."""
    session = _OutageSession(database.session, _connection_lost("COMMIT"), fail_commit=True)
    app = _build_app(session)

    response = await _request(
        app,
        "POST",
        "/api/v1/agent/logs",
        payload=_log_batch(database.host_id, database.source_id),
        headers=_agent_headers(database),
    )

    _assert_storage_unavailable(response)
    assert await _stored_log_lines(database) == 0


async def test_a_defect_during_the_log_store_is_re_raised_not_answered_503(
    database: _Database,
) -> None:
    """An error that is not a connectivity failure propagates unchanged, never as an outage."""
    app = _build_app(
        _OutageSession(database.session, RuntimeError("bad statement"), allow_executes=1)
    )

    with pytest.raises(RuntimeError, match="bad statement"):
        await _request(
            app,
            "POST",
            "/api/v1/agent/logs",
            payload=_log_batch(database.host_id, database.source_id),
            headers=_agent_headers(database),
        )

    assert await _stored_log_lines(database) == 0


async def test_a_database_outage_during_report_ingest_answers_503(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The report route answers the same ``503`` and never reaches the time-series store."""
    influx = _RecordingInflux()
    monkeypatch.setattr(ingest, "get_influx", lambda: influx)
    ingest.set_evaluator(_RecordingEvaluator())
    session = _OutageSession(
        database.session,
        _connection_lost("UPDATE hosts SET last_report_at = now() WHERE id = $1"),
        allow_executes=1,
    )
    app = _build_app(session)

    response = await _request(
        app,
        "POST",
        "/api/v1/agent/reports",
        payload=_report(database.host_id, 61),
        headers=_agent_headers(database),
    )

    _assert_storage_unavailable(response)
    assert influx.writes == []
    # The harness holds one session for the test, so the transaction the failed request left
    # behind is rolled back here as ``get_session`` does in production before it closes.
    await database.session.rollback()
    host = await database.session.get(Host, database.host_id)
    assert host is not None
    assert host.last_report_at is None
    assert host.status == "pending"
