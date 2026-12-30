"""Integration tests for ``app.api.routes_reports`` against a real PostgreSQL 17 instance.

The SLA report's numbers come from four tables — ``hosts``, ``host_status_events``,
``alert_instances`` and ``alert_events`` — and its timeline from a fifth source, the
failed deployments joined to their target. What this suite asserts is the whole round trip
over a real schema: the route resolves the window, delegates to ``app.services.sla``, and
the numbers, summaries and order that reach the wire are the ones the seeded rows imply.

The seeded scenario (all instants fixed, never the wall clock):

* ``web-1`` enrolled long before the window, whose 3600-second window holds 3000 available
  seconds from an ``up`` interval clipped at the window start plus one still open at the
  window end, and 600 seconds of downtime; ``web-2`` enrolled ten minutes into the window,
  so its 3000-second window holds 900 available seconds.
* Three alert instances: two on ``web-1`` (one resolved, one acknowledged inside the
  window) and one firing on ``web-2`` with a ``/var/lib`` target and no acknowledgement.
  They cover 3900 seconds of ``web-1``'s window and 2400 of ``web-2``'s, so the
  alert-instance-derived ``incident_downtime_seconds`` is 6300 seconds fleet-wide beside
  the 2700 seconds of interval-derived ``downtime_seconds``.
* Alert events including one before the window, one exactly at the exclusive window end
  and firing events carrying a value that must never reach a summary.
* A failed deploy and a failed rollback inside the window, plus a succeeded deploy and a
  failed deploy dated exactly at the window end, neither of which may appear.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is unset, so
a unit-only run needs no database. Every test works in its own throwaway schema holding the
whole ORM metadata, dropped on the way out. No InfluxDB is reached: an autouse fixture
replaces ``app.influx.client.get_influx`` with a fake store whose records or failure the
test chooses, which is also how the reconciliation figure and its ``null`` on an outage are
exercised.

The harness follows ``tests/integration/test_routes_services.py``: a small FastAPI
application carrying the router under ``/api/v1``, the project's ``AppError`` handler and
its request-validation handler rendered as the uniform envelope, ``get_session`` overridden
with the test's session, access tokens minted with the real ``create_access_token`` against
a stubbed signing key (and stubbed bucket names for ``availability_query``), and requests
issued through ``httpx.ASGITransport``.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import httpx
import pytest
import sqlalchemy as sa
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

import app.settings as settings_module
from app.api import routes_reports
from app.db.models import (
    AlertEvent,
    AlertInstance,
    AlertRule,
    Base,
    Deployment,
    DeploymentTarget,
    Host,
    HostStatusEvent,
    User,
)
from app.db.session import get_session
from app.influx import client as influx_client
from app.main import handle_validation_error
from app.schemas.common import AppError, ErrorCode
from app.security import jwt as jwt_module
from app.security.jwt import create_access_token

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

# One hour wide, so a full availability row reads 3600 seconds.
START = datetime(2026, 5, 1, 12, 0, tzinfo=UTC)
STOP = START + timedelta(hours=1)

# Assembled at run time so no credential-shaped literal sits in this file; this is a test
# signing key, never a deployed secret.
SECRET = "integration-reports" + "-secret" * 8

# The bucket names ``availability_query`` renders from, never read from the environment.
BUCKETS = {"raw": "fleetview_raw", "5m": "fleetview_5m", "1h": "fleetview_1h"}

# A host id in the canonical 26-character ULID shape that names no row in the test schema.
UNKNOWN_HOST_ID = "01BX5ZZKBKACTAV9WEVGEMMVRZ"

# The value seeded on the firing alert events: it must never appear in a timeline summary.
CANARY_VALUE = 123.5


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the reports route tests need a real PostgreSQL")
    scheme, separator, remainder = raw.partition("://")
    if separator == "" or remainder == "":
        pytest.skip(f"{DSN_ENV} is not a PostgreSQL DSN: cannot run the integration suite")
    if scheme == "postgresql+asyncpg":
        return raw
    if scheme in {"postgresql", "postgres"}:
        return f"postgresql+asyncpg://{remainder}"
    pytest.skip(f"{DSN_ENV} names another driver: the integration suite needs PostgreSQL")


def _iso(moment: datetime) -> str:
    """Render a UTC instant as the ISO-8601 text a client sends in ``from`` or ``to``."""
    return moment.isoformat().replace("+00:00", "Z")


@dataclass
class _Seeded:
    """The session and the ids of the rows one test works with."""

    session: AsyncSession
    factory: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    user_id: int
    web1_id: str
    web2_id: str
    instance1_id: int
    instance2_id: int
    instance3_id: int


class _FakeInfluxStore:
    """A store double answering the report's one grouped reconciliation query.

    ``records`` maps a host id to the records the grouped query returns for it, each
    carrying its host id in the ``host_id`` column as InfluxDB's grouping returns it, and a
    query answers every host whose id rides in its filter set. ``failure``, when set, is
    raised by the query, which is how the ``storage_unavailable`` path is exercised;
    ``answering`` is what ``ping`` reports, which is how the path where the store does not
    answer its probe at all is exercised.
    """

    def __init__(self) -> None:
        self.records: dict[str, list[object]] = {}
        self.failure: BaseException | None = None
        self.answering = True
        self.pings = 0
        self.queries: list[str] = []

    async def ping(self) -> bool:
        self.pings += 1
        return self.answering

    async def query(self, flux: str) -> list[object]:
        self.queries.append(flux)
        if self.failure is not None:
            raise self.failure
        return [
            record
            for host_id, records in self.records.items()
            if f'"{host_id}"' in flux
            for record in records
        ]


@pytest.fixture(autouse=True)
def _process_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind the configuration the token helpers and Flux builders read to a stub.

    ``app.security.jwt`` binds ``get_settings`` at import, so it is patched on that module
    too; ``app.influx.queries.bucket_for`` imports the provider inside its own body, so the
    patch on ``app.settings`` takes effect at the call.
    """
    stub = SimpleNamespace(jwt_secret=SECRET, influx_buckets=BUCKETS)
    monkeypatch.setattr(settings_module, "get_settings", lambda: stub)
    monkeypatch.setattr(jwt_module, "get_settings", lambda: stub)


@pytest.fixture(autouse=True)
def influx_store(monkeypatch: pytest.MonkeyPatch) -> _FakeInfluxStore:
    """Replace ``app.influx.client.get_influx`` so no test reaches a real InfluxDB."""
    fake = _FakeInfluxStore()
    monkeypatch.setattr(influx_client, "get_influx", lambda: fake)
    return fake


@pytest.fixture
async def seeded() -> AsyncIterator[_Seeded]:
    """Yield the seeded scenario in a private schema holding the whole ORM metadata."""
    dsn = _database_url()
    schema_name = f"routes_reports_test_{uuid.uuid4().hex[:12]}"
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
                yield await _seed(session, factory, engine)
        finally:
            await engine.dispose()
    finally:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
        await admin_engine.dispose()


async def _seed(
    session: AsyncSession,
    factory: async_sessionmaker[AsyncSession],
    engine: AsyncEngine,
) -> _Seeded:
    """Insert the fixed scenario and return the ids the assertions name."""
    viewer = User(
        email="viewer@fleetview.test",
        password_hash="not-a-password-digest",
        role="viewer",
    )
    web1 = Host(name="web-1", registered_at=START - timedelta(days=30), status="up")
    web2 = Host(name="web-2", registered_at=START + timedelta(minutes=10), status="down")
    session.add_all([viewer, web1, web2])
    await session.flush()

    cpu_rule = AlertRule(
        name="CPU above 90%",
        metric="cpu.usage_total",
        comparison="gt",
        threshold=90.0,
        unit="%",
        severity="critical",
        channels=["email"],
    )
    disk_rule = AlertRule(
        name="Disk above 85%",
        metric="disk.used_percent",
        comparison="gt",
        threshold=85.0,
        unit="%",
        severity="critical",
        target="/var/lib",
        channels=["slack"],
    )
    session.add_all([cpu_rule, disk_rule])
    await session.flush()

    web_target = DeploymentTarget(
        host_id=web1.id,
        repo_path="/srv/web-app",
        remote="origin",
        branch="main",
        service_kind="systemd",
        service_name="web-app",
    )
    worker_target = DeploymentTarget(
        host_id=web2.id,
        repo_path="/srv/worker",
        remote="origin",
        branch="main",
        service_kind="systemd",
        service_name="worker",
    )
    session.add_all([web_target, worker_target])

    # Availability intervals. The first began an hour before the window, the last is still
    # open, and web-2's interval starts at its enrolment.
    session.add_all(
        [
            HostStatusEvent(
                host_id=web1.id,
                status="up",
                started_at=START - timedelta(hours=1),
                ended_at=START + timedelta(minutes=20),
                reason="report",
            ),
            HostStatusEvent(
                host_id=web1.id,
                status="down",
                started_at=START + timedelta(minutes=20),
                ended_at=START + timedelta(minutes=30),
                reason="silence",
            ),
            HostStatusEvent(
                host_id=web1.id,
                status="up",
                started_at=START + timedelta(minutes=30),
                ended_at=None,
                reason="report",
            ),
            HostStatusEvent(
                host_id=web2.id,
                status="up",
                started_at=START + timedelta(minutes=10),
                ended_at=START + timedelta(minutes=25),
                reason="report",
            ),
        ]
    )

    instance1 = AlertInstance(
        host_id=web1.id,
        rule_id=cpu_rule.id,
        target="",
        state="resolved",
        severity="critical",
        started_at=START - timedelta(minutes=10),
        acknowledged_at=START + timedelta(minutes=5),
        resolved_at=START + timedelta(minutes=20),
    )
    instance2 = AlertInstance(
        host_id=web1.id,
        rule_id=cpu_rule.id,
        target="",
        state="acknowledged",
        severity="critical",
        started_at=START + timedelta(minutes=15),
        acknowledged_at=START + timedelta(minutes=25),
    )
    instance3 = AlertInstance(
        host_id=web2.id,
        rule_id=disk_rule.id,
        target="/var/lib",
        state="firing",
        severity="critical",
        started_at=START + timedelta(minutes=20),
    )
    session.add_all([instance1, instance2, instance3])
    await session.flush()

    session.add_all(
        [
            # Before the window: never in the timeline.
            AlertEvent(
                instance_id=instance1.id,
                event_type="firing",
                created_at=START - timedelta(minutes=10),
                value=CANARY_VALUE,
            ),
            AlertEvent(
                instance_id=instance1.id,
                event_type="acknowledged",
                created_at=START + timedelta(minutes=5),
            ),
            AlertEvent(
                instance_id=instance1.id,
                event_type="resolved",
                created_at=START + timedelta(minutes=20),
            ),
            AlertEvent(
                instance_id=instance2.id,
                event_type="firing",
                created_at=START + timedelta(minutes=15),
                value=CANARY_VALUE,
            ),
            AlertEvent(
                instance_id=instance3.id,
                event_type="firing",
                created_at=START + timedelta(minutes=20),
                value=CANARY_VALUE,
            ),
            # Exactly at the exclusive window end: never in the timeline.
            AlertEvent(
                instance_id=instance2.id,
                event_type="silenced",
                created_at=STOP,
            ),
        ]
    )

    session.add_all(
        [
            Deployment(
                host_id=web1.id,
                target_id=web_target.id,
                kind="deploy",
                status="failed",
                started_at=START + timedelta(minutes=22),
                finished_at=START + timedelta(minutes=25),
                output_excerpt="boom",
            ),
            Deployment(
                host_id=web1.id,
                target_id=web_target.id,
                kind="deploy",
                status="succeeded",
                started_at=START + timedelta(minutes=5),
                finished_at=START + timedelta(minutes=8),
            ),
            # Dated exactly at the exclusive window end: never in the timeline.
            Deployment(
                host_id=web1.id,
                target_id=web_target.id,
                kind="deploy",
                status="failed",
                started_at=START + timedelta(minutes=59),
                finished_at=STOP,
            ),
            Deployment(
                host_id=web2.id,
                target_id=worker_target.id,
                kind="rollback",
                status="failed",
                started_at=START + timedelta(minutes=38),
                finished_at=START + timedelta(minutes=40),
            ),
        ]
    )
    await session.commit()
    return _Seeded(
        session=session,
        factory=factory,
        engine=engine,
        user_id=viewer.id,
        web1_id=web1.id,
        web2_id=web2.id,
        instance1_id=instance1.id,
        instance2_id=instance2.id,
        instance3_id=instance3.id,
    )


# --------------------------------------------------------------------------- harness


async def _app_error_response(_request: Request, error: AppError) -> JSONResponse:
    """Render an ``AppError`` as the uniform envelope at its status code, as ``app.main`` does."""
    return JSONResponse(
        status_code=error.status_code,
        content=error.envelope().model_dump(mode="json"),
    )


def _build_app(session: AsyncSession) -> FastAPI:
    """Build a FastAPI app carrying the router, both error handlers and the session override."""
    app = FastAPI()
    app.include_router(routes_reports.router, prefix="/api/v1")
    app.add_exception_handler(AppError, _app_error_response)
    app.add_exception_handler(RequestValidationError, handle_validation_error)  # type: ignore[arg-type]
    app.dependency_overrides[get_session] = lambda: session
    return app


async def _get(
    app: FastAPI,
    path: str,
    *,
    params: dict[str, str] | list[tuple[str, str]] | None = None,
    headers: dict[str, str] | None = None,
) -> httpx.Response:
    """Issue one ``GET`` against the test app over ASGI, opening no socket."""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        return await client.get(path, params=params, headers=headers)


def _bearer(seeded: _Seeded) -> dict[str, str]:
    """Return the ``Authorization`` header carrying a live viewer access token."""
    token, _expires_in = create_access_token(user_id=seeded.user_id, role="viewer")
    return {"Authorization": f"Bearer {token}"}


def _params(extra: dict[str, str] | None = None) -> dict[str, str]:
    """Return the window parameters of the fixed test window and any extras."""
    payload = {"from": _iso(START), "to": _iso(STOP)}
    if extra:
        payload.update(extra)
    return payload


# ------------------------------------------------------------------------ the report


async def test_report_returns_the_seeded_numbers_timeline_and_window(
    seeded: _Seeded,
) -> None:
    app = _build_app(seeded.session)

    response = await _get(
        app,
        "/api/v1/reports/sla",
        params=_params({"target": "80"}),
        headers=_bearer(seeded),
    )

    assert response.status_code == 200
    body = response.json()
    assert set(body) == {"per_host", "fleet", "incidents", "window", "target"}
    assert body["target"] == 80.0
    assert set(body["window"]) == {"from", "to"}
    assert datetime.fromisoformat(body["window"]["from"]) == START
    assert datetime.fromisoformat(body["window"]["to"]) == STOP

    web1, web2 = body["per_host"]
    assert web1 == {
        "host_id": seeded.web1_id,
        "host_name": "web-1",
        "available_seconds": pytest.approx(3000.0),
        "total_seconds": pytest.approx(3600.0),
        "availability_percent": pytest.approx(3000.0 / 3600.0 * 100.0),
        "downtime_seconds": pytest.approx(600.0),
        "incident_count": 2,
        "incident_downtime_seconds": pytest.approx(3900.0),
        "mtta_seconds": pytest.approx(750.0),
        "mttr_seconds": pytest.approx(1800.0),
        "reconciled_sample_count": 0,
        "meets_target": True,
    }
    assert web2 == {
        "host_id": seeded.web2_id,
        "host_name": "web-2",
        "available_seconds": pytest.approx(900.0),
        "total_seconds": pytest.approx(3000.0),
        "availability_percent": pytest.approx(30.0),
        "downtime_seconds": pytest.approx(2100.0),
        "incident_count": 1,
        "incident_downtime_seconds": pytest.approx(2400.0),
        "mtta_seconds": None,
        "mttr_seconds": None,
        "reconciled_sample_count": 0,
        "meets_target": False,
    }

    assert body["fleet"] == {
        "available_seconds": pytest.approx(3900.0),
        "total_seconds": pytest.approx(6600.0),
        "availability_percent": pytest.approx(3900.0 / 6600.0 * 100.0),
        "downtime_seconds": pytest.approx(2700.0),
        "incident_count": 3,
        "incident_downtime_seconds": pytest.approx(6300.0),
        "host_count": 2,
        "hosts_below_target": 1,
        "mtta_seconds": pytest.approx(750.0),
        "mttr_seconds": pytest.approx(1800.0),
    }

    incidents = body["incidents"]
    # web-2's up interval began at its enrolment with no preceding down interval, so it is
    # not a recovery and stays out of the timeline; web-1's up at +30 minutes follows the
    # down interval and is a host_up.
    assert [(row["kind"], row["summary"]) for row in incidents] == [
        ("alert_acknowledged", "CPU above 90% acknowledged on web-1"),
        ("alert_firing", "CPU above 90% fired on web-1"),
        ("alert_firing", "Disk above 85% fired on web-2 (/var/lib)"),
        ("alert_resolved", "CPU above 90% resolved on web-1"),
        ("host_down", "web-1 went down (silence)"),
        ("deployment_failed", "Deployment of web-app failed on web-1"),
        ("host_up", "web-1 came back up"),
        ("deployment_failed", "Rollback of worker failed on web-2"),
    ]
    assert [datetime.fromisoformat(row["at"]) for row in incidents] == [
        START + timedelta(minutes=5),
        START + timedelta(minutes=15),
        START + timedelta(minutes=20),
        START + timedelta(minutes=20),
        START + timedelta(minutes=20),
        START + timedelta(minutes=25),
        START + timedelta(minutes=30),
        START + timedelta(minutes=40),
    ]
    assert [row["alert_id"] for row in incidents] == [
        seeded.instance1_id,
        seeded.instance2_id,
        seeded.instance3_id,
        seeded.instance1_id,
        None,
        None,
        None,
        None,
    ]
    assert [row["host_name"] for row in incidents] == [
        "web-1",
        "web-1",
        "web-2",
        "web-1",
        "web-1",
        "web-1",
        "web-1",
        "web-2",
    ]
    assert all(row["host"] == row["host_name"] for row in incidents)
    assert all("123.5" not in row["summary"] for row in incidents)


async def test_a_pending_instance_is_not_counted_as_an_incident(seeded: _Seeded) -> None:
    """Only fired instances count: a pending or never-fired resolved row adds nothing.

    A ``pending`` instance is opened on breach 1 under the rule's ``consecutive_breaches``
    with no ``alert_events`` row, and one the next healthy evaluation closes resolves with
    only an ``alert_resolved`` event and never having fired; neither counts as an incident
    nor adds incident downtime, so a single-sample spike reports nothing (plan 0.10.2 #4).
    A firing instance counts through its firing ``alert_events`` row.
    """
    pending_rule = AlertRule(
        name="Memory above 95%",
        metric="mem.used_percent",
        comparison="gt",
        threshold=95.0,
        unit="%",
        severity="critical",
        channels=[],
    )
    firing_rule = AlertRule(
        name="Root disk above 85%",
        metric="disk.used_percent",
        comparison="gt",
        threshold=85.0,
        unit="%",
        severity="critical",
        target="/",
        channels=[],
    )
    never_fired_rule = AlertRule(
        name="Var disk above 85% (never fired)",
        metric="disk.used_percent",
        comparison="gt",
        threshold=85.0,
        unit="%",
        severity="warning",
        target="/never-fired",
        channels=[],
    )
    seeded.session.add_all([pending_rule, firing_rule, never_fired_rule])
    await seeded.session.flush()
    # Pending on breach 1: started early enough to cover 55 minutes of the window if it
    # were counted, and it must count for nothing.
    pending_instance = AlertInstance(
        host_id=seeded.web1_id,
        rule_id=pending_rule.id,
        target="",
        state="pending",
        severity="critical",
        started_at=START + timedelta(minutes=5),
    )
    # Firing and still open at the window end: covers its last 30 minutes, and its firing
    # event below is what admits it to the count.
    firing_instance = AlertInstance(
        host_id=seeded.web1_id,
        rule_id=firing_rule.id,
        target="/",
        state="firing",
        severity="critical",
        started_at=START + timedelta(minutes=30),
    )
    # A single-sample spike closed by the next healthy evaluation: resolved without ever
    # having fired, so its only event is the resolution. Counting it would add 30 minutes
    # of incident downtime it never had.
    never_fired_instance = AlertInstance(
        host_id=seeded.web1_id,
        rule_id=never_fired_rule.id,
        target="/never-fired",
        state="resolved",
        severity="warning",
        started_at=START + timedelta(minutes=5),
        resolved_at=START + timedelta(minutes=35),
    )
    seeded.session.add_all([pending_instance, firing_instance, never_fired_instance])
    await seeded.session.flush()
    seeded.session.add_all(
        [
            AlertEvent(
                instance_id=firing_instance.id,
                event_type="firing",
                created_at=START + timedelta(minutes=30),
            ),
            AlertEvent(
                instance_id=never_fired_instance.id,
                event_type="resolved",
                created_at=START + timedelta(minutes=35),
            ),
        ]
    )
    await seeded.session.commit()

    app = _build_app(seeded.session)

    response = await _get(
        app,
        "/api/v1/reports/sla",
        params=_params(),
        headers=_bearer(seeded),
    )

    assert response.status_code == 200
    body = response.json()
    web1, web2 = body["per_host"]
    assert web2["incident_count"] == 1
    # The seeded two incidents plus the firing one; the pending row and the never-fired
    # resolved row count for nothing, and the firing row adds its 30 in-window minutes
    # (1800 s) of incident downtime.
    assert web1["incident_count"] == 3
    assert web1["incident_downtime_seconds"] == pytest.approx(5700.0)
    assert body["fleet"]["incident_count"] == 4
    assert body["fleet"]["incident_downtime_seconds"] == pytest.approx(8100.0)


async def test_relative_look_back_is_echoed_as_concrete_timestamps(seeded: _Seeded) -> None:
    app = _build_app(seeded.session)

    response = await _get(
        app,
        "/api/v1/reports/sla",
        params={"from": "-7d"},
        headers=_bearer(seeded),
    )

    assert response.status_code == 200
    body = response.json()
    window_from = datetime.fromisoformat(body["window"]["from"])
    window_to = datetime.fromisoformat(body["window"]["to"])
    assert window_to - window_from == timedelta(days=7)
    assert body["target"] == 99.9
    assert [row["host_name"] for row in body["per_host"]] == ["web-1", "web-2"]


async def test_a_bare_request_reports_the_last_seven_days(seeded: _Seeded) -> None:
    # A report naming neither end covers a week, not the six-hour width a chart read
    # defaults to, and the response echoes the instants it resolved the window to.
    app = _build_app(seeded.session)

    before = datetime.now(tz=UTC)
    response = await _get(app, "/api/v1/reports/sla", headers=_bearer(seeded))
    after = datetime.now(tz=UTC)

    assert response.status_code == 200
    body = response.json()
    window_from = datetime.fromisoformat(body["window"]["from"])
    window_to = datetime.fromisoformat(body["window"]["to"])
    assert window_to - window_from == timedelta(days=7)
    assert before - timedelta(seconds=5) <= window_to <= after + timedelta(seconds=5)
    assert [row["host_name"] for row in body["per_host"]] == ["web-1", "web-2"]


async def test_a_named_window_end_keeps_the_shared_six_hour_width(seeded: _Seeded) -> None:
    # Only a bare request takes the report default; naming an end leaves the window to
    # parse_window, whose width anchored at a named end is the six hours it gives every
    # other ranged read.
    app = _build_app(seeded.session)

    response = await _get(
        app,
        "/api/v1/reports/sla",
        params={"to": _iso(STOP)},
        headers=_bearer(seeded),
    )

    assert response.status_code == 200
    body = response.json()
    window_from = datetime.fromisoformat(body["window"]["from"])
    window_to = datetime.fromisoformat(body["window"]["to"])
    assert window_to == STOP
    assert window_to - window_from == timedelta(hours=6)


async def test_repeated_host_ids_select_a_subset_and_a_blank_one_selects_all(
    seeded: _Seeded,
) -> None:
    app = _build_app(seeded.session)
    headers = _bearer(seeded)

    one = await _get(
        app,
        "/api/v1/reports/sla",
        params=[*_params().items(), ("host_ids", seeded.web1_id)],
        headers=headers,
    )
    assert one.status_code == 200
    assert [row["host_name"] for row in one.json()["per_host"]] == ["web-1"]
    assert one.json()["fleet"]["host_count"] == 1

    both = await _get(
        app,
        "/api/v1/reports/sla",
        params=[
            *_params().items(),
            ("host_ids", seeded.web2_id),
            ("host_ids", seeded.web1_id),
        ],
        headers=headers,
    )
    assert both.status_code == 200
    # Host rows follow the name ordering whatever order the query keys arrived in.
    assert [row["host_name"] for row in both.json()["per_host"]] == ["web-1", "web-2"]

    blank = await _get(
        app,
        "/api/v1/reports/sla",
        params=_params({"host_ids": "   "}),
        headers=headers,
    )
    assert blank.status_code == 200
    assert [row["host_name"] for row in blank.json()["per_host"]] == ["web-1", "web-2"]


# --------------------------------------------------------------------------- errors


async def test_missing_bearer_token_is_unauthorized(seeded: _Seeded) -> None:
    app = _build_app(seeded.session)

    response = await _get(app, "/api/v1/reports/sla", params=_params())

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"


async def test_malformed_host_ids_is_invalid_host_id(seeded: _Seeded) -> None:
    app = _build_app(seeded.session)

    response = await _get(
        app,
        "/api/v1/reports/sla",
        params=_params({"host_ids": "not-a-ulid"}),
        headers=_bearer(seeded),
    )

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "invalid_host_id"
    assert error["message"] == "host_ids must be 26-character uppercase ULIDs"
    assert "not-a-ulid" not in error["message"]


async def test_unknown_host_id_is_not_found(seeded: _Seeded) -> None:
    app = _build_app(seeded.session)

    response = await _get(
        app,
        "/api/v1/reports/sla",
        params=_params({"host_ids": UNKNOWN_HOST_ID}),
        headers=_bearer(seeded),
    )

    assert response.status_code == 404
    error = response.json()["error"]
    assert error["code"] == "not_found"
    assert error["details"] == {"host_ids": [UNKNOWN_HOST_ID]}


async def test_inverted_window_is_invalid_range(seeded: _Seeded) -> None:
    app = _build_app(seeded.session)

    response = await _get(
        app,
        "/api/v1/reports/sla",
        params={"from": _iso(STOP), "to": _iso(START)},
        headers=_bearer(seeded),
    )

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "invalid_range"
    assert "ends before it starts" in error["message"]


async def test_look_back_beyond_the_store_retention_is_invalid_range(seeded: _Seeded) -> None:
    app = _build_app(seeded.session)

    response = await _get(
        app,
        "/api/v1/reports/sla",
        params={"from": "-800d"},
        headers=_bearer(seeded),
    )

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "invalid_range"


async def test_window_wider_than_the_interval_retention_is_invalid_range(
    seeded: _Seeded,
) -> None:
    app = _build_app(seeded.session)

    response = await _get(
        app,
        "/api/v1/reports/sla",
        params={"from": _iso(STOP - timedelta(days=401)), "to": _iso(STOP)},
        headers=_bearer(seeded),
    )

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "invalid_range"
    assert "400-day retention" in error["message"]
    assert error["details"] == {"max_days": 400}


async def test_target_above_the_bound_is_a_validation_error_envelope(seeded: _Seeded) -> None:
    app = _build_app(seeded.session)

    response = await _get(
        app,
        "/api/v1/reports/sla",
        params=_params({"target": "101"}),
        headers=_bearer(seeded),
    )

    assert response.status_code == 422
    body = response.json()
    assert body["error"]["code"] == "validation_error"
    assert "target" in body["error"]["details"]["fields"]


# ---------------------------------------------------------------------- reconciliation


async def test_unavailable_store_leaves_the_reconciliation_null(
    seeded: _Seeded, influx_store: _FakeInfluxStore
) -> None:
    influx_store.failure = AppError(
        code=ErrorCode.storage_unavailable,
        message="time-series store unavailable while querying: connection refused",
        status_code=503,
    )
    app = _build_app(seeded.session)

    response = await _get(
        app,
        "/api/v1/reports/sla",
        params=_params(),
        headers=_bearer(seeded),
    )

    assert response.status_code == 200
    body = response.json()
    assert [row["reconciled_sample_count"] for row in body["per_host"]] == [None, None]
    # The contractual, interval-derived figures are untouched by the outage.
    web1 = body["per_host"][0]
    assert web1["available_seconds"] == pytest.approx(3000.0)
    assert web1["availability_percent"] == pytest.approx(3000.0 / 3600.0 * 100.0)
    assert len(influx_store.queries) == 1


async def test_store_that_does_not_answer_its_ping_is_never_queried(
    seeded: _Seeded, influx_store: _FakeInfluxStore
) -> None:
    """One failed probe answers for the whole report instead of one timeout per host."""
    influx_store.answering = False
    app = _build_app(seeded.session)

    response = await _get(
        app,
        "/api/v1/reports/sla",
        params=_params(),
        headers=_bearer(seeded),
    )

    assert response.status_code == 200
    body = response.json()
    assert [row["reconciled_sample_count"] for row in body["per_host"]] == [None, None]
    assert influx_store.pings == 1
    assert influx_store.queries == []
    # The contractual, interval-derived figures do not depend on the store at all.
    assert body["per_host"][0]["available_seconds"] == pytest.approx(3000.0)
    assert body["per_host"][1]["availability_percent"] == pytest.approx(30.0)


async def test_store_count_records_become_the_reconciled_sample_count(
    seeded: _Seeded, influx_store: _FakeInfluxStore
) -> None:
    influx_store.records[seeded.web1_id] = [
        {"host_id": seeded.web1_id, "_value": 2.0},
        {"host_id": seeded.web1_id, "_value": 3.0},
    ]
    influx_store.records[seeded.web2_id] = [{"host_id": seeded.web2_id, "_value": 4.0}]
    app = _build_app(seeded.session)

    response = await _get(
        app,
        "/api/v1/reports/sla",
        params=_params(),
        headers=_bearer(seeded),
    )

    assert response.status_code == 200
    body = response.json()
    assert [row["reconciled_sample_count"] for row in body["per_host"]] == [5, 4]
    # The reconciliation sits beside the contractual figure and never replaces it.
    assert body["per_host"][0]["availability_percent"] == pytest.approx(3000.0 / 3600.0 * 100.0)
    assert body["per_host"][1]["availability_percent"] == pytest.approx(30.0)
    # One grouped query answers the whole report and names both hosts.
    assert len(influx_store.queries) == 1
    query = influx_store.queries[0]
    assert f'contains(value: r.host_id, set: ["{seeded.web1_id}", "{seeded.web2_id}"])' in query
    assert 'group(columns: ["host_id"])' in query
