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

The harness is the shared one in ``tests/conftest.py``: the schema is the one the Alembic
migrations build and it is truncated around every test, the application is
``app.main.create_app`` driven through ``httpx.ASGITransport`` — the router under
``/api/v1`` with the application's own error envelope — and the hosts come from
``make_host``, which mints each agent token with the real ``mint_agent_token`` under the
configured pepper. The credentials are presented through ``agent_headers``. The
time-series boundary is conftest's ``fake_influx``, so nothing here reaches InfluxDB, and
the alert evaluator is a recorder installed through
``app.services.ingest.set_evaluator`` so the test observes what ingest hands the evaluator
without needing a rule set; when no recorder is installed, ingest resolves
``app.services.alerting.evaluate_report``.

The control channel is driven through ``run_ws_handler`` and ``FakeWebSocket``: the real
``agent_channel`` coroutine runs on the test's own event loop against the doubled socket,
so the handshake, the ``1008`` refusal, the ``pong`` and the registry's bookkeeping are
the route's and the registry's own. The log batch's day partition is the one
``app.services.logs.ensure_partition`` — the migration's ``ensure_log_partition`` —
creates, and it is dropped again on the way out.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
import sqlalchemy as sa
from fastapi import FastAPI
from fastapi.routing import APIWebSocketRoute
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
from starlette.exceptions import WebSocketException

from app.agent_hub import registry as hub_registry
from app.agent_hub.protocol import CLOSE_AUTH_FAILED
from app.api import deps as deps_module
from app.api import routes_agent
from app.api.deps import AGENT_HOST_HEADER, AGENT_LOGS_LIMIT, AGENT_REPORTS_LIMIT
from app.db.models import Host, HostStatusEvent, HostToken, JobRun, LogEntry, Service
from app.db.session import get_session
from app.schemas.common import ErrorCode
from app.security.jwt import create_access_token
from app.security.ratelimit import Limiter
from app.security.tokens import auth_failures
from app.services import ingest, logs, topology
from tests.conftest import (
    FakeInflux,
    FakeWebSocket,
    agent_headers,
    run_ws_handler,
    wrong_agent_headers,
)

pytestmark = pytest.mark.integration

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_NAME = "sim-host-a"
OTHER_HOST_NAME = "sim-host-b"
SOURCE_NAME = "nginx-access"
SOURCE_PATH = "/var/log/nginx/access.log"
SOURCE_ROOT = "/var/log"
DISABLED_SOURCE_NAME = "nginx-error"
DISABLED_SOURCE_PATH = "/var/log/nginx/error.log"

# The report the tests post, as the agent's own JSON (plan 0.4.2).
REPORT_AGENT_VERSION = "1.0.0"
REPORT_CLOCK_OFFSET_MS = 1_250
REPORT_INTERVAL_SECONDS = 30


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
def _clean_process_state() -> Iterator[None]:
    """Clear the process-wide state these routes touch that the shared reset leaves."""
    topology.reset_topology()
    ingest.set_evaluator(None)
    yield
    topology.reset_topology()
    ingest.set_evaluator(None)


@pytest.fixture
async def database(
    db_session: AsyncSession,
    db_engine: AsyncEngine,
    make_host: Callable[..., Any],
    make_log_source: Callable[..., Any],
    make_user: Callable[..., Any],
) -> AsyncIterator[_Database]:
    """The shared session and engine over the migrated schema, with the rows one test needs.

    Both hosts are enrolled through ``make_host``, so each agent token is minted by the
    real ``mint_agent_token`` under the configured pepper and only its digest and last
    four characters are stored. The host carries one enabled and one disabled log source,
    and the day partition the batch's timestamps fall in is the one
    ``app.services.logs.ensure_partition`` creates: the ingest path never creates a
    partition itself, and the migration only pre-creates today's.
    """
    host, host_token = await make_host(
        name=HOST_NAME, status="pending", clock_offset_ms=None, agent_version=None
    )
    other, other_token = await make_host(
        name=OTHER_HOST_NAME, status="pending", clock_offset_ms=None, agent_version=None
    )
    source = await make_log_source(
        host, name=SOURCE_NAME, path=SOURCE_PATH, allowed_root=SOURCE_ROOT
    )
    disabled = await make_log_source(
        host,
        name=DISABLED_SOURCE_NAME,
        path=DISABLED_SOURCE_PATH,
        allowed_root=SOURCE_ROOT,
        enabled=False,
    )
    user = await make_user(role="admin", email="admin@fleetview.test")
    migrated = set(await logs.partition_names(db_session))
    await logs.ensure_partition(db_session, NOW.date())
    await db_session.commit()
    try:
        yield _Database(
            session=db_session,
            engine=db_engine,
            host_id=host.id,
            host_token=host_token,
            other_host_id=other.id,
            other_host_token=other_token,
            source_id=int(source.id),
            disabled_source_id=int(disabled.id),
            user_id=int(user.id),
        )
    finally:
        # Only a partition this module created is dropped: a day the migration already
        # pre-created (today) belongs to the migrated catalog and stays attached.
        for name in await logs.partition_names(db_session):
            if name not in migrated:
                await db_session.execute(sa.text(f'DROP TABLE IF EXISTS "{name}"'))
        await db_session.commit()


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
    client: httpx.AsyncClient,
    database: _Database,
    fake_influx: FakeInflux,
) -> None:
    """``202`` with ``{"accepted": true, "duplicate": false}`` and the host row updated."""
    ingest.set_evaluator(_RecordingEvaluator())

    response = await client.request(
        "POST",
        "/api/v1/agent/reports",
        json=_report(database.host_id, 41),
        headers=agent_headers(database.host_id, database.host_token),
    )

    assert response.status_code == 202
    assert response.json() == {"accepted": True, "duplicate": False}
    assert len(fake_influx.batches) == 1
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
    client: httpx.AsyncClient,
    database: _Database,
    fake_influx: FakeInflux,
) -> None:
    """A value ``hosts.clock_offset_ms`` cannot hold is ``422`` before any write.

    The column is a 32-bit integer, and the schema refuses a ``clock_offset_ms`` outside
    that range at validation, so no statement runs: the host row keeps its pre-report
    state and no status interval opens.
    """
    evaluator = _RecordingEvaluator()
    ingest.set_evaluator(evaluator)

    response = await client.request(
        "POST",
        "/api/v1/agent/reports",
        json=_report(database.host_id, 51, clock_offset_ms=2**31),
        headers=agent_headers(database.host_id, database.host_token),
    )

    assert response.status_code == 422
    host = await database.session.get(Host, database.host_id)
    assert host is not None
    await database.session.refresh(host)
    assert host.clock_offset_ms is None
    assert host.last_report_at is None
    assert host.status == "pending"
    assert fake_influx.batches == []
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
    client: httpx.AsyncClient,
    database: _Database,
    fake_influx: FakeInflux,
) -> None:
    """A ``unit`` longer than ``services.unit``'s ``VARCHAR(255)`` is ``422``, not a failed upsert.

    Discovery writes a signal's signature and unit into the ``services`` row verbatim, so
    an unbounded report failed that insert with a ``DataError`` inside ingest's discovery
    savepoint: the report still answered ``202``, the failure was recorded as a
    ``job_runs`` row for ``ingest_discovery``, and every later report from the same host
    failed the identical way, freezing its discovered-service inventory. The schema now
    refuses the value before any write, so the report leaves no trace at all.
    """
    evaluator = _RecordingEvaluator()
    ingest.set_evaluator(evaluator)
    payload = _report(database.host_id, 52)
    payload["services"] = [{"signature": "nginx", "unit": "u" * 300}]

    response = await client.request(
        "POST",
        "/api/v1/agent/reports",
        json=payload,
        headers=agent_headers(database.host_id, database.host_token),
    )

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == ErrorCode.validation_error.value
    # The envelope names the offending field: the last member of the loc, as
    # ``app.main.handle_validation_error`` reports every invalid field.
    assert set(error["details"]["fields"]) == {"unit"}
    host = await database.session.get(Host, database.host_id)
    assert host is not None
    await database.session.refresh(host)
    assert host.last_report_at is None
    assert host.status == "pending"
    assert fake_influx.batches == []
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
    client: httpx.AsyncClient,
    database: _Database,
    fake_influx: FakeInflux,
) -> None:
    """The second post of one sequence is a duplicate, evaluated once, written twice."""
    evaluator = _RecordingEvaluator()
    ingest.set_evaluator(evaluator)

    first = await client.request(
        "POST",
        "/api/v1/agent/reports",
        json=_report(database.host_id, 7),
        headers=agent_headers(database.host_id, database.host_token),
    )
    second = await client.request(
        "POST",
        "/api/v1/agent/reports",
        json=_report(database.host_id, 7),
        headers=agent_headers(database.host_id, database.host_token),
    )

    assert first.status_code == 202
    assert first.json() == {"accepted": True, "duplicate": False}
    assert second.status_code == 202
    assert second.json() == {"accepted": True, "duplicate": True}
    assert evaluator.calls == [(database.host_id, 7)]
    assert len(fake_influx.batches) == 2


async def test_a_report_naming_another_host_is_refused_403(
    client: httpx.AsyncClient,
    database: _Database,
) -> None:
    """A body that names a host other than the authenticated one writes nothing."""
    ingest.set_evaluator(_RecordingEvaluator())

    response = await client.request(
        "POST",
        "/api/v1/agent/reports",
        json=_report(database.other_host_id, 1),
        headers=agent_headers(database.host_id, database.host_token),
    )

    assert response.status_code == 403
    assert response.json()["error"]["code"] == ErrorCode.forbidden.value
    other = await database.session.get(Host, database.other_host_id)
    assert other is not None
    assert other.last_report_at is None
    assert other.status == "pending"


async def test_a_missing_dashboard_or_wrong_agent_credential_is_refused_401(
    client: httpx.AsyncClient,
    database: _Database,
) -> None:
    """No header, a dashboard JWT and a wrong token are the one ``401`` of the agent scheme."""
    body = _report(database.host_id, 1)
    access_token, _expires_in = create_access_token(user_id=database.user_id, role="admin")

    missing = await client.request("POST", "/api/v1/agent/reports", json=body)
    dashboard = await client.request(
        "POST",
        "/api/v1/agent/reports",
        json=body,
        headers={
            "Authorization": f"Bearer {access_token}",
            AGENT_HOST_HEADER: database.host_id,
        },
    )
    wrong = await client.request(
        "POST",
        "/api/v1/agent/reports",
        json=body,
        headers=agent_headers(database.host_id, "not-the-hosts-token"),
    )

    for response in (missing, dashboard, wrong):
        assert response.status_code == 401
        assert response.json()["error"]["code"] == ErrorCode.unauthorized.value
    host = await database.session.get(Host, database.host_id)
    assert host is not None
    assert host.last_report_at is None


async def test_the_report_limit_is_ten_per_minute_per_host(
    client: httpx.AsyncClient,
    database: _Database,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The eleventh report of one minute is ``429`` with ``Retry-After``."""
    ingest.set_evaluator(_RecordingEvaluator())

    for sequence in range(10):
        accepted = await client.request(
            "POST",
            "/api/v1/agent/reports",
            json=_report(database.host_id, sequence),
            headers=agent_headers(database.host_id, database.host_token),
        )
        assert accepted.status_code == 202

    throttled = await client.request(
        "POST",
        "/api/v1/agent/reports",
        json=_report(database.host_id, 10),
        headers=agent_headers(database.host_id, database.host_token),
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
    client: httpx.AsyncClient,
    database: _Database,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Spending the report allowance leaves the log-batch allowance intact (plan 0.7.3).

    The two ingest routes are published as two budgets for one host — 10 reports/min and
    60 log batches/min — so a host refused its eleventh report is still accepted on its
    next log batch rather than drawing both from one bucket.
    """
    ingest.set_evaluator(_RecordingEvaluator())
    _freeze_limiter(monkeypatch)

    for sequence in range(AGENT_REPORTS_LIMIT[0]):
        accepted = await client.request(
            "POST",
            "/api/v1/agent/reports",
            json=_report(database.host_id, sequence),
            headers=agent_headers(database.host_id, database.host_token),
        )
        assert accepted.status_code == 202
    throttled = await client.request(
        "POST",
        "/api/v1/agent/reports",
        json=_report(database.host_id, AGENT_REPORTS_LIMIT[0]),
        headers=agent_headers(database.host_id, database.host_token),
    )
    assert throttled.status_code == 429

    batch = await client.request(
        "POST",
        "/api/v1/agent/logs",
        json=_log_batch(database.host_id, database.source_id),
        headers=agent_headers(database.host_id, database.host_token),
    )

    assert batch.status_code == 202


async def test_the_log_batch_limit_is_enforced_on_its_own_budget(
    client: httpx.AsyncClient,
    database: _Database,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sixty log batches in a minute pass; the sixty-first is ``429`` with ``Retry-After``."""
    _freeze_limiter(monkeypatch)

    for _ in range(AGENT_LOGS_LIMIT[0]):
        accepted = await client.request(
            "POST",
            "/api/v1/agent/logs",
            json=_log_batch(database.host_id, database.source_id),
            headers=agent_headers(database.host_id, database.host_token),
        )
        assert accepted.status_code == 202

    throttled = await client.request(
        "POST",
        "/api/v1/agent/logs",
        json=_log_batch(database.host_id, database.source_id),
        headers=agent_headers(database.host_id, database.host_token),
    )

    assert throttled.status_code == 429
    assert throttled.json()["error"]["code"] == ErrorCode.rate_limited.value
    assert int(throttled.headers["Retry-After"]) >= 1


async def test_a_host_that_spent_its_log_batches_can_still_report(
    client: httpx.AsyncClient,
    database: _Database,
    fake_influx: FakeInflux,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Draining the log-batch allowance leaves the report allowance untouched."""
    ingest.set_evaluator(_RecordingEvaluator())
    _freeze_limiter(monkeypatch)

    for _ in range(AGENT_LOGS_LIMIT[0]):
        accepted = await client.request(
            "POST",
            "/api/v1/agent/logs",
            json=_log_batch(database.host_id, database.source_id),
            headers=agent_headers(database.host_id, database.host_token),
        )
        assert accepted.status_code == 202
    throttled = await client.request(
        "POST",
        "/api/v1/agent/logs",
        json=_log_batch(database.host_id, database.source_id),
        headers=agent_headers(database.host_id, database.host_token),
    )
    assert throttled.status_code == 429

    report = await client.request(
        "POST",
        "/api/v1/agent/reports",
        json=_report(database.host_id, 1),
        headers=agent_headers(database.host_id, database.host_token),
    )

    assert report.status_code == 202
    assert report.json() == {"accepted": True, "duplicate": False}
    assert len(fake_influx.batches) == 1


# ------------------------------------------------------------------------------ logs


async def test_a_log_batch_is_accepted_with_no_body(
    client: httpx.AsyncClient,
    database: _Database,
) -> None:
    """``202`` with an empty body, and the lines are in ``log_entries`` for the host."""

    response = await client.request(
        "POST",
        "/api/v1/agent/logs",
        json=_log_batch(database.host_id, database.source_id, dropped=3),
        headers=agent_headers(database.host_id, database.host_token),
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
    client: httpx.AsyncClient,
    database: _Database,
) -> None:
    """A source the host does not have, or one an administrator disabled, stores nothing."""

    disabled = await client.request(
        "POST",
        "/api/v1/agent/logs",
        json=_log_batch(database.host_id, database.disabled_source_id),
        headers=agent_headers(database.host_id, database.host_token),
    )
    unknown = await client.request(
        "POST",
        "/api/v1/agent/logs",
        json=_log_batch(database.host_id, 987_654),
        headers=agent_headers(database.host_id, database.host_token),
    )

    for response in (disabled, unknown):
        assert response.status_code == 404
        assert response.json()["error"]["code"] == ErrorCode.not_found.value
    stored = (
        await database.session.execute(select(func.count()).select_from(LogEntry))
    ).scalar_one()
    assert stored == 0


async def test_a_log_batch_naming_another_host_is_refused_403(
    client: httpx.AsyncClient,
    database: _Database,
) -> None:
    """A batch carrying another host's id cannot write into that host's source."""

    response = await client.request(
        "POST",
        "/api/v1/agent/logs",
        json=_log_batch(database.other_host_id, database.source_id),
        headers=agent_headers(database.host_id, database.host_token),
    )

    assert response.status_code == 403
    assert response.json()["error"]["code"] == ErrorCode.forbidden.value
    stored = (
        await database.session.execute(select(func.count()).select_from(LogEntry))
    ).scalar_one()
    assert stored == 0


async def test_a_log_line_the_store_cannot_hold_is_refused_422_and_writes_nothing(
    client: httpx.AsyncClient,
    database: _Database,
) -> None:
    """A NUL byte in a line's message is ``422`` naming ``message``, not a ``500``.

    ``log_entries.message`` is a UTF-8 ``text`` column and the store writes the line
    verbatim, so the batch used to reach the driver and fail the ``INSERT`` with
    ``invalid byte sequence for encoding "UTF8": 0x00`` — an unhandled ``500`` that the
    agent's reporter spools and retries as long as the line stays in the file
    (QA-O002-F04-BACKEND-SCHEMA-CHARS). The schema refuses the line at the boundary
    now, and no row is stored.
    """
    payload = _log_batch(database.host_id, database.source_id)
    payload["lines"][0]["message"] = "qa-nul\x00line"

    response = await client.request(
        "POST",
        "/api/v1/agent/logs",
        json=payload,
        headers=agent_headers(database.host_id, database.host_token),
    )

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == ErrorCode.validation_error.value
    assert set(error["details"]["fields"]) == {"message"}
    assert await _stored_log_lines(database) == 0


async def test_a_log_line_carrying_a_tab_and_an_ansi_escape_is_stored_verbatim(
    client: httpx.AsyncClient,
    database: _Database,
) -> None:
    """A tab and an ANSI escape are ordinary log content, stored as the file carries them.

    A log line is data, not a single-line name, so the boundary refuses only NUL, DEL and
    unpaired surrogates, and a tab-separated or ANSI-coloured line is accepted ``202``
    and reaches ``log_entries.message`` byte for byte, so the stored line still matches
    the file it was tailed from (HOSTOPS-F01).
    """
    tabbed = "2026-05-04T10:15:30Z INFO app qa-batch\tfield2\tfield3"
    coloured = "2026-05-04T10:15:30Z INFO app qa-esc \x1b[31mred\x1b[0m"
    payload = _log_batch(database.host_id, database.source_id)
    payload["lines"] = [
        {"ts": NOW.isoformat(), "level": "info", "message": tabbed},
        {"ts": NOW.isoformat(), "level": "info", "message": coloured},
    ]

    response = await client.request(
        "POST",
        "/api/v1/agent/logs",
        json=payload,
        headers=agent_headers(database.host_id, database.host_token),
    )

    assert response.status_code == 202
    stored = (
        (
            await database.session.execute(
                select(LogEntry.message).where(LogEntry.host_id == database.host_id)
            )
        )
        .scalars()
        .all()
    )
    assert sorted(stored) == sorted([tabbed, coloured])


# --------------------------------------------------------------------------- channel
#
# The control channel is driven through ``run_ws_handler``: the real ``agent_channel``
# coroutine runs on the test's own event loop against ``FakeWebSocket``, which presents the
# upgrade headers the route authenticates from. A refusal reaches the peer as the
# ``WebSocketException`` Starlette's middleware turns into the close frame — the handshake
# is accepted first, because a close code reaches the peer only on an established socket —
# and an accepted host is held by the process registry, which reads the socket's frames.


CHANNEL_PATH = "/api/v1/agent/channel"

#: How many event-loop turns a wait in this module may take before a test fails. Every state
#: these waits observe is produced in this process on this loop: the channel authenticates the
#: token through this test's session, registers the host in ``app.agent_hub.registry`` and
#: writes its ``pong`` to the socket from coroutines the test's own loop drives. Turns of the
#: loop, not seconds of the host's clock, are therefore what a wait is bounded by — a loaded
#: or descheduled host can spend an arbitrary amount of wall-clock time inside one turn while
#: the channel is behaving, so a bound on the clock would fail there while the channel was
#: correct. A turn bound still fails rather than hangs, because every turn hands control back
#: to the loop and the turns are counted: a state that can never be reached is reported after
#: ``_WAIT_TURNS`` turns instead of spinning forever.
_WAIT_TURNS = 10_000

#: The turns a wait spends on a bare yield before each turn costs real time instead. The
#: first turns are the common case: a state the loop itself produces — the registry entry, the
#: ``pong`` on the socket — is there within a turn or two, so a bare yield reaches it at no
#: cost. The handshake is the exception: it reads the host's token row through PostgreSQL and
#: verifies the token's argon2id hash on a worker thread, so the accept and the registry entry
#: arrive when that round trip and that thread finish, however many turns the loop takes
#: meanwhile. From ``_SPIN_TURNS`` on, each turn waits ``_TURN_DELAY``, which gives them up to
#: ``(_WAIT_TURNS - _SPIN_TURNS) * _TURN_DELAY`` seconds of real time to answer while leaving
#: the bound on turns.
_SPIN_TURNS = 32
_TURN_DELAY = 0.005


async def _wait_for(predicate: Callable[[], bool], *, what: str) -> None:
    """Yield event-loop turns until ``predicate`` holds, failing past the turn bound.

    The bound is turns of the event loop rather than seconds of the host's clock, because
    everything these waits observe is produced by the channel handler this test started on its
    own loop: the token lookup and the argon2id verify it hands to a worker thread, the
    registry entry and the ``pong`` the handler writes. A loaded or descheduled host can
    stretch the wall clock between two turns without the channel doing anything wrong, and a
    wait that gave up on the clock would fail there while the channel was correct. Yielding a
    turn is also what lets the round trip and the worker thread answer, so from
    :data:`_SPIN_TURNS` on each turn waits :data:`_TURN_DELAY`. A predicate that can never
    hold still fails instead of hanging, because every turn hands control back to the loop and
    the turns are counted, and the failure names the outcome the wait was for.
    """
    for turn in range(_WAIT_TURNS):
        if predicate():
            return
        await asyncio.sleep(0 if turn < _SPIN_TURNS else _TURN_DELAY)
    raise AssertionError(f"{what} was not reached within {_WAIT_TURNS} event-loop turns")


async def test_an_unauthenticated_channel_is_closed_with_1008(
    database: _Database,
    fake_websocket: Callable[..., FakeWebSocket],
) -> None:
    """No credential is an accept followed by plan 0.7.3's ``1008``, nothing registered."""
    websocket = fake_websocket(headers={AGENT_HOST_HEADER: database.host_id}, path=CHANNEL_PATH)

    with pytest.raises(WebSocketException) as refused:
        await run_ws_handler(routes_agent.agent_channel, websocket, session=database.session)

    assert websocket.accepted is True
    assert refused.value.code == CLOSE_AUTH_FAILED
    assert refused.value.reason == "agent authentication failed"
    assert hub_registry.registry.stats()["connected"] == 0
    assert not hub_registry.registry.is_connected(database.host_id)


async def test_an_authenticated_channel_registers_answers_ping_and_unregisters(
    database: _Database,
    fake_websocket: Callable[..., FakeWebSocket],
) -> None:
    """The channel joins the registry, answers a ``ping`` with a ``pong`` and leaves it."""
    ping_id = "01JQ8Z6T9K4M2X5V7B1C3D5E7F"
    websocket = fake_websocket(
        headers=agent_headers(database.host_id, database.host_token),
        inbound=[json.dumps({"id": ping_id, "type": "ping", "payload": {}})],
        path=CHANNEL_PATH,
        hold_open=True,
    )

    task = asyncio.create_task(
        run_ws_handler(routes_agent.agent_channel, websocket, session=database.session)
    )
    try:
        await _wait_for(
            lambda: hub_registry.registry.stats()["connected"] == 1,
            what="the authenticated channel to register its host",
        )
        assert websocket.accepted is True
        assert hub_registry.registry.is_connected(database.host_id)

        await _wait_for(
            lambda: bool(websocket.sent),
            what="the channel's pong on the FakeWebSocket",
        )
        assert websocket.sent[0] == {"id": ping_id, "type": "pong", "payload": {}}

        websocket.disconnect()
        await _wait_for(task.done, what="the channel handler to return after the peer disconnects")
        await task
    finally:
        if not task.done():
            # End the socket the way a peer does instead of cancelling the handler: a
            # cancellation inside its transaction would leave the shared test session in
            # a half-rolled-back state for the fixture's teardown.
            websocket.disconnect()
            with contextlib.suppress(asyncio.TimeoutError, Exception):
                await _wait_for(
                    task.done, what="the channel handler to return after the peer disconnects"
                )
                await task
    assert hub_registry.registry.stats()["connected"] == 0


async def test_a_channel_with_a_wrong_token_is_closed_with_1008(
    database: _Database,
    fake_websocket: Callable[..., FakeWebSocket],
) -> None:
    """A wrong agent token opens no channel: the socket closes ``1008`` and the failure counts."""
    websocket = fake_websocket(headers=wrong_agent_headers(database.host_id), path=CHANNEL_PATH)

    with pytest.raises(WebSocketException) as refused:
        await run_ws_handler(routes_agent.agent_channel, websocket, session=database.session)

    assert websocket.accepted is True
    assert refused.value.code == CLOSE_AUTH_FAILED
    assert refused.value.reason == "agent authentication failed"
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
    client: httpx.AsyncClient,
    database: _Database,
    fake_influx: FakeInflux,
) -> None:
    """A disabled host's valid token stores nothing on either route and counts no failure."""
    ingest.set_evaluator(_RecordingEvaluator())
    await _set_host_status(database, "disabled")

    report = await client.request(
        "POST",
        "/api/v1/agent/reports",
        json=_report(database.host_id, 1),
        headers=agent_headers(database.host_id, database.host_token),
    )
    batch = await client.request(
        "POST",
        "/api/v1/agent/logs",
        json=_log_batch(database.host_id, database.source_id),
        headers=agent_headers(database.host_id, database.host_token),
    )

    for response in (report, batch):
        assert response.status_code == 401
        assert response.json() == _uniform_refusal()
    assert fake_influx.batches == [], "no report reached the time-series store"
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


async def test_a_disabled_hosts_channel_is_closed_with_1008(
    database: _Database,
    fake_websocket: Callable[..., FakeWebSocket],
) -> None:
    """A disabled host's valid token opens no channel: the accept then the ``1008`` close."""
    await _set_host_status(database, "disabled")
    websocket = fake_websocket(
        headers=agent_headers(database.host_id, database.host_token), path=CHANNEL_PATH
    )

    with pytest.raises(WebSocketException) as refused:
        await run_ws_handler(routes_agent.agent_channel, websocket, session=database.session)

    assert websocket.accepted is True
    assert refused.value.code == CLOSE_AUTH_FAILED
    assert refused.value.reason == "agent authentication failed"
    assert hub_registry.registry.stats()["connected"] == 0
    assert not hub_registry.registry.is_connected(database.host_id)
    assert auth_failures.failures(database.host_id) == 0
    assert (await _host_token_row(database)).revoked_at is None


async def test_re_enabling_a_host_resumes_the_same_agent_token(
    client: httpx.AsyncClient,
    database: _Database,
    fake_influx: FakeInflux,
) -> None:
    """The token refused while the host was disabled is accepted again once it is restored."""
    ingest.set_evaluator(_RecordingEvaluator())
    await _set_host_status(database, "disabled")

    refused = await client.request(
        "POST",
        "/api/v1/agent/reports",
        json=_report(database.host_id, 1),
        headers=agent_headers(database.host_id, database.host_token),
    )
    assert refused.status_code == 401
    assert refused.json() == _uniform_refusal()

    await _set_host_status(database, "up")
    accepted = await client.request(
        "POST",
        "/api/v1/agent/reports",
        json=_report(database.host_id, 1),
        headers=agent_headers(database.host_id, database.host_token),
    )

    assert accepted.status_code == 202
    assert accepted.json() == {"accepted": True, "duplicate": False}
    assert len(fake_influx.batches) == 1
    host = await database.session.get(Host, database.host_id)
    assert host is not None
    assert host.status == "up"
    assert host.last_report_at is not None


# ------------------------------------------------------------------------- publishing


async def test_the_router_publishes_the_agent_paths(
    database: _Database,
    app_instance: FastAPI,
) -> None:
    """The two ingest paths are in the OpenAPI document and the channel is a route."""

    paths = app_instance.openapi()["paths"]

    assert set(paths["/api/v1/agent/reports"]) == {"post"}
    assert set(paths["/api/v1/agent/logs"]) == {"post"}
    assert "202" in paths["/api/v1/agent/reports"]["post"]["responses"]
    assert "202" in paths["/api/v1/agent/logs"]["post"]["responses"]
    assert "503" in paths["/api/v1/agent/reports"]["post"]["responses"]
    assert "503" in paths["/api/v1/agent/logs"]["post"]["responses"]
    sockets = [
        route for route in routes_agent.router.routes if isinstance(route, APIWebSocketRoute)
    ]
    assert [route.path for route in sockets] == ["/agent/channel"]
    assert app_instance.url_path_for("agent_channel") == "/api/v1/agent/channel"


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


@contextlib.contextmanager
def _unreachable_store(app_instance: FastAPI, session: _OutageSession) -> Iterator[None]:
    """Answer every request from ``session`` for the duration, as a dead store would.

    The shared application hands each request the test's one session through
    ``get_session``, so overriding that dependency is the seam that puts the failing
    double in its place; the override the application installed is back on the way out.
    """
    healthy = app_instance.dependency_overrides[get_session]

    async def _dependency() -> AsyncIterator[AsyncSession]:
        yield session

    app_instance.dependency_overrides[get_session] = _dependency
    try:
        yield
    finally:
        app_instance.dependency_overrides[get_session] = healthy


async def test_an_unreachable_database_during_authentication_answers_503(
    client: httpx.AsyncClient,
    database: _Database,
    app_instance: FastAPI,
) -> None:
    """The credential lookup is the first store touch: its outage is ``503``, not ``500``.

    No authentication failure is counted and no token is revoked: a refused connection
    says nothing about the credential the agent presented.
    """
    session = _OutageSession(database.session, _connection_refused())

    with _unreachable_store(app_instance, session):
        response = await client.request(
            "POST",
            "/api/v1/agent/logs",
            json=_log_batch(database.host_id, database.source_id),
            headers=agent_headers(database.host_id, database.host_token),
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
    client: httpx.AsyncClient,
    database: _Database,
    app_instance: FastAPI,
    error: Exception,
) -> None:
    """Authentication passes; the handler's own store call is the failure, and nothing lands."""
    session = _OutageSession(database.session, error, allow_executes=1)

    with _unreachable_store(app_instance, session):
        response = await client.request(
            "POST",
            "/api/v1/agent/logs",
            json=_log_batch(database.host_id, database.source_id),
            headers=agent_headers(database.host_id, database.host_token),
        )

    _assert_storage_unavailable(response)
    assert await _stored_log_lines(database) == 0


async def test_a_database_outage_at_commit_answers_503_and_stores_no_log_row(
    client: httpx.AsyncClient,
    database: _Database,
    app_instance: FastAPI,
) -> None:
    """The insert ran inside the transaction; the dead link at commit answers ``503``."""
    session = _OutageSession(database.session, _connection_lost("COMMIT"), fail_commit=True)

    with _unreachable_store(app_instance, session):
        response = await client.request(
            "POST",
            "/api/v1/agent/logs",
            json=_log_batch(database.host_id, database.source_id),
            headers=agent_headers(database.host_id, database.host_token),
        )

    _assert_storage_unavailable(response)
    assert await _stored_log_lines(database) == 0


async def test_a_defect_during_the_log_store_is_re_raised_not_answered_503(
    client: httpx.AsyncClient,
    database: _Database,
    app_instance: FastAPI,
) -> None:
    """An error that is not a connectivity failure propagates unchanged, never as an outage."""
    session = _OutageSession(database.session, RuntimeError("bad statement"), allow_executes=1)

    with (
        _unreachable_store(app_instance, session),
        pytest.raises(RuntimeError, match="bad statement"),
    ):
        await client.request(
            "POST",
            "/api/v1/agent/logs",
            json=_log_batch(database.host_id, database.source_id),
            headers=agent_headers(database.host_id, database.host_token),
        )

    assert await _stored_log_lines(database) == 0


async def test_a_database_outage_during_report_ingest_answers_503(
    client: httpx.AsyncClient,
    database: _Database,
    fake_influx: FakeInflux,
    app_instance: FastAPI,
) -> None:
    """The report route answers the same ``503`` and never reaches the time-series store."""
    ingest.set_evaluator(_RecordingEvaluator())
    session = _OutageSession(
        database.session,
        _connection_lost("UPDATE hosts SET last_report_at = now() WHERE id = $1"),
        allow_executes=1,
    )

    with _unreachable_store(app_instance, session):
        response = await client.request(
            "POST",
            "/api/v1/agent/reports",
            json=_report(database.host_id, 61),
            headers=agent_headers(database.host_id, database.host_token),
        )

    _assert_storage_unavailable(response)
    assert fake_influx.batches == []
    # The harness holds one session for the test, so the transaction the failed request left
    # behind is rolled back here as ``get_session`` does in production before it closes.
    await database.session.rollback()
    host = await database.session.get(Host, database.host_id)
    assert host is not None
    assert host.last_report_at is None
    assert host.status == "pending"
