"""Integration tests for the read bounds of the host detail and the four list routes.

Two read-performance contracts meet on ``app.api.routes_hosts``. ``GET /api/v1/hosts/{id}``
reads the newest sample of the cpu, mem, disk and net families through four independent
``metric_query`` reads, which ``_latest_metrics`` issues concurrently — one store round trip
instead of four in sequence — while a ``storage_unavailable`` failure still degrades to an
empty ``latest_metrics`` and every other error propagates. The four list routes carry no
pagination (plan 0.7.3 fixes each as a flat array), so each has a server-side ceiling: 1000
hosts, 500 accounts, and 200 rows per host for its log sources and its service checks.

What is asserted here is behaviour against a real PostgreSQL 17 schema: a store double that
counts how many reads overlap at once (four, never one), a store that is down (200 with all
six ``latest_metrics`` members null), a store that fails with another ``AppError`` (that
error's status and code) and one that raises a plain ``RuntimeError`` (re-raised); and for
each of the four lists, that a table holding one row more than the ceiling answers exactly
the ceiling's rows in the unchanged flat-array shape.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is unset, so
a unit-only run needs no database. Every test works in its own throwaway schema holding the
whole ORM metadata, dropped on the way out, and no InfluxDB is touched: ``get_influx`` is
replaced with the double through ``app.api.routes_hosts``, where the router bound it.

The harness follows ``tests/integration/test_routes_hosts.py``: a small FastAPI application
carrying the router under ``/api/v1``, the project's ``AppError`` handler rendered as the
uniform envelope at the error's status code, ``get_session`` overridden with the test's
session, access tokens minted with the real ``create_access_token`` against a stubbed
signing key, and requests issued through ``httpx.ASGITransport``.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
import sqlalchemy as sa
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

import app.settings as settings_module
from app.api import routes_hosts, routes_users
from app.db.models import Base, Host, LogSource, ServiceCheck, User
from app.db.session import get_session
from app.schemas.common import AppError, ErrorCode
from app.security import jwt as jwt_module
from app.security.jwt import create_access_token

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_NAME = "sim-host-a"

# The three bucket names the settings stub answers with, so ``metric_query`` renders a
# query for every family without reading the process environment.
BUCKETS = {"raw": "fleetview_raw", "5m": "fleetview_5m", "1h": "fleetview_1h"}

# Assembled at run time so no credential-shaped literal sits in this file; this is a test
# signing key, never a deployed secret.
SECRET = "integration-hosts" + "-bounds" * 4


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the hosts bounds tests need a real PostgreSQL")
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
    """The session, host and two callers one test works with."""

    session: AsyncSession
    factory: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    host_id: str
    admin_id: int
    viewer_id: int


@pytest.fixture(autouse=True)
def _process_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind the configuration the token and query helpers read to a stub, never the environment.

    ``app.security.jwt`` binds ``get_settings`` at import, so it is patched on that module
    too; the stub carries the signing key every token here is minted under and the three
    bucket names ``metric_query`` renders through ``bucket_for``.
    """
    stub = SimpleNamespace(jwt_secret=SECRET, influx_buckets=BUCKETS)
    monkeypatch.setattr(settings_module, "get_settings", lambda: stub)
    monkeypatch.setattr(jwt_module, "get_settings", lambda: stub)


@pytest.fixture
async def database() -> AsyncIterator[_Database]:
    """Yield a session in a private schema holding the whole ORM metadata."""
    dsn = _database_url()
    schema_name = f"routes_hosts_bounds_{uuid.uuid4().hex[:12]}"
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
                admin = User(
                    email="admin@fleetview.test",
                    password_hash="not-a-password-digest",
                    role="admin",
                    is_active=True,
                )
                viewer = User(
                    email="viewer@fleetview.test",
                    password_hash="not-a-password-digest",
                    role="viewer",
                    is_active=True,
                )
                session.add_all([host, admin, viewer])
                await session.commit()
                yield _Database(
                    session=session,
                    factory=factory,
                    engine=engine,
                    host_id=host.id,
                    admin_id=admin.id,
                    viewer_id=viewer.id,
                )
        finally:
            await engine.dispose()
    finally:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
        await admin_engine.dispose()


# --------------------------------------------------------------------------- harness


async def _app_error_response(_request: Request, error: AppError) -> JSONResponse:
    """Render an ``AppError`` as the uniform envelope at its status code, as ``app.main`` does."""
    return JSONResponse(
        status_code=error.status_code,
        content=error.envelope().model_dump(mode="json"),
    )


def _build_app(session: AsyncSession) -> FastAPI:
    """Build a FastAPI app carrying the host and user routers, the error handler and the session."""
    app = FastAPI()
    app.include_router(routes_hosts.router, prefix="/api/v1")
    app.include_router(routes_users.router, prefix="/api/v1")
    app.add_exception_handler(AppError, _app_error_response)
    app.dependency_overrides[get_session] = lambda: session
    return app


async def _request(
    app: FastAPI,
    method: str,
    path: str,
    *,
    headers: dict[str, str] | None = None,
) -> httpx.Response:
    """Issue one request against the test app over ASGI, opening no socket."""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        return await client.request(method, path, headers=headers)


def _bearer(user_id: int, role: str) -> dict[str, str]:
    """Return the ``Authorization`` header carrying a live access token for ``role``."""
    token, _expires_in = create_access_token(user_id=user_id, role=role)
    return {"Authorization": f"Bearer {token}"}


def _admin(database: _Database) -> dict[str, str]:
    return _bearer(database.admin_id, "admin")


def _viewer(database: _Database) -> dict[str, str]:
    return _bearer(database.viewer_id, "viewer")


# ------------------------------------------------------------ the InfluxDB store double


@dataclass(frozen=True)
class _Record:
    """One Flux record in the one shape the router reads: a column mapping under ``values``."""

    values: Mapping[str, Any]


class _CountingStore:
    """A store double that records how many reads are in flight at once.

    ``query`` is an async function that yields to the event loop a few times before it
    answers, so a gathered sibling starts while this read is still open: four overlapping
    reads take the counter to four, while four awaits in sequence never pass one.
    """

    def __init__(
        self,
        responses: Mapping[str, list[_Record]] | None = None,
        error: BaseException | None = None,
    ) -> None:
        self.in_flight = 0
        self.max_in_flight = 0
        self.queries: list[str] = []
        self._responses = dict(responses or {})
        self._error = error

    async def query(self, flux: str) -> list[_Record]:
        self.in_flight += 1
        self.max_in_flight = max(self.max_in_flight, self.in_flight)
        self.queries.append(flux)
        try:
            for _ in range(3):
                await asyncio.sleep(0)
            if self._error is not None:
                raise self._error
            return self._responses.get(_family(flux), [])
        finally:
            self.in_flight -= 1


def _family(flux: str) -> str:
    """Return the metric family a rendered ``metric_query`` reads."""
    for family in ("cpu", "mem", "disk", "net"):
        if f'r._measurement == "{family}"' in flux:
            return family
    raise AssertionError(f"query names no metric family: {flux!r}")


def _record(field: str, value: object, moment: datetime, **tags: str) -> _Record:
    """Return one Flux record of ``field`` with its tags beside the three standard columns."""
    return _Record(
        values={"_time": moment, "_value": value, "_field": field, **tags},
    )


def _latest_records() -> dict[str, list[_Record]]:
    """One recent sample per family, with two disk mounts and two network interfaces."""
    return {
        "cpu": [_record("usage_idle", 44.9, NOW, cpu="cpu-total")],
        "mem": [_record("used_percent", 61.5, NOW - timedelta(seconds=30))],
        "disk": [
            _record("used_percent", 71.0, NOW - timedelta(seconds=60), path="/"),
            _record("used_percent", 82.5, NOW - timedelta(seconds=60), path="/data"),
        ],
        "net": [
            _record("recv_bps", 1000.0, NOW, interface="eth0"),
            _record("sent_bps", 500.0, NOW, interface="eth0"),
            _record("recv_bps", 250.0, NOW, interface="eth1"),
            _record("sent_bps", 25.0, NOW, interface="eth1"),
        ],
    }


EMPTY_METRICS = {
    "collected_at": None,
    "cpu_percent": None,
    "mem_percent": None,
    "disk_percent": None,
    "net_recv_bps": None,
    "net_sent_bps": None,
}


# ------------------------------------------------------- GET /hosts/{id} latest metrics


async def test_host_detail_issues_the_four_family_reads_concurrently(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The four Flux reads of ``GET /hosts/{id}`` overlap instead of awaiting one another."""
    store = _CountingStore(_latest_records())
    monkeypatch.setattr(routes_hosts, "get_influx", lambda: store)
    app = _build_app(database.session)

    response = await _request(
        app, "GET", f"/api/v1/hosts/{database.host_id}", headers=_viewer(database)
    )

    assert response.status_code == 200
    assert store.max_in_flight == 4
    assert len(store.queries) == 4
    assert {_family(query) for query in store.queries} == {"cpu", "mem", "disk", "net"}
    latest = response.json()["latest_metrics"]
    assert latest["cpu_percent"] == pytest.approx(100.0 - 44.9)
    assert latest["mem_percent"] == pytest.approx(61.5)
    assert latest["disk_percent"] == pytest.approx(82.5)
    assert latest["net_recv_bps"] == pytest.approx(1250.0)
    assert latest["net_sent_bps"] == pytest.approx(525.0)
    assert datetime.fromisoformat(latest["collected_at"]) == NOW


async def test_host_detail_degrades_to_empty_metrics_when_the_store_is_unavailable(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A ``storage_unavailable`` read leaves ``latest_metrics`` empty and answers ``200``."""
    store = _CountingStore(
        error=AppError(
            code=ErrorCode.storage_unavailable,
            message="time-series store unavailable while querying",
            status_code=503,
        )
    )
    monkeypatch.setattr(routes_hosts, "get_influx", lambda: store)
    app = _build_app(database.session)

    response = await _request(
        app, "GET", f"/api/v1/hosts/{database.host_id}", headers=_viewer(database)
    )

    assert response.status_code == 200
    assert response.json()["latest_metrics"] == EMPTY_METRICS
    assert len(store.queries) == 4


async def test_host_detail_surfaces_a_store_error_that_is_not_storage_unavailable(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Any other ``AppError`` from the store reaches the caller with its own status and code."""
    store = _CountingStore(
        error=AppError(
            code=ErrorCode.internal_error,
            message="unexpected store defect",
            status_code=500,
        )
    )
    monkeypatch.setattr(routes_hosts, "get_influx", lambda: store)
    app = _build_app(database.session)

    response = await _request(
        app, "GET", f"/api/v1/hosts/{database.host_id}", headers=_viewer(database)
    )

    assert response.status_code == 500
    assert response.json()["error"]["code"] == "internal_error"


async def test_host_detail_reraises_a_store_failure_that_is_not_an_app_error(
    database: _Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failure that is not an ``AppError`` is re-raised rather than answered as empty metrics."""
    store = _CountingStore(error=RuntimeError("store client exploded"))
    monkeypatch.setattr(routes_hosts, "get_influx", lambda: store)
    app = _build_app(database.session)

    with pytest.raises(RuntimeError, match="store client exploded"):
        await _request(app, "GET", f"/api/v1/hosts/{database.host_id}", headers=_viewer(database))


# ------------------------------------------------------------------------ list ceilings

# The key lists each list route answers with: plan 0.7.3's flat-array shapes, unchanged by a
# ceiling.
HOST_ROW_KEYS = [
    "id",
    "name",
    "status",
    "last_report_at",
    "report_interval_seconds",
    "clock_offset_ms",
    "agent_version",
    "token_last_four",
    "token_created_at",
    "token_revoked_at",
    "open_alerts",
    "labels",
]
LOG_SOURCE_KEYS = ["id", "name", "path", "allowed_root", "enabled", "last_seen_size"]
SERVICE_CHECK_KEYS = ["id", "kind", "target", "port", "path", "interval_seconds"]
USER_ROW_KEYS = ["id", "email", "role", "is_active", "created_at", "last_login_at"]


async def test_list_hosts_returns_at_most_the_host_ceiling(database: _Database) -> None:
    """A fleet of 1001 hosts answers the 1000 highest-sorting rows as one flat array."""
    database.session.add_all(Host(name=f"bulk-{index:04d}") for index in range(1000))
    await database.session.commit()
    app = _build_app(database.session)

    response = await _request(app, "GET", "/api/v1/hosts", headers=_viewer(database))

    assert response.status_code == 200
    body = response.json()
    assert isinstance(body, list)
    assert len(body) == 1000
    assert [row["name"] for row in body[:1] + body[-1:]] == ["bulk-0000", "bulk-0999"]
    assert all(list(row) == HOST_ROW_KEYS for row in body)


async def test_list_users_returns_at_most_the_user_ceiling(database: _Database) -> None:
    """A table of 503 accounts answers the 500 oldest rows as one flat array."""
    database.session.add_all(
        User(
            email=f"bulk-{index:03d}@fleetview.test",
            password_hash="not-a-password-digest",
            role="viewer",
            is_active=True,
        )
        for index in range(501)
    )
    await database.session.commit()
    app = _build_app(database.session)

    response = await _request(app, "GET", "/api/v1/users", headers=_admin(database))

    assert response.status_code == 200
    body = response.json()
    assert isinstance(body, list)
    assert len(body) == 500
    assert all(list(row) == USER_ROW_KEYS for row in body)


async def test_list_log_sources_returns_at_most_the_subresource_ceiling(
    database: _Database,
) -> None:
    """A host with 201 configured sources answers the 200 highest-sorting names."""
    database.session.add_all(
        LogSource(
            host_id=database.host_id,
            name=f"src-{index:03d}",
            path=f"/var/log/fleetview/src-{index:03d}.log",
            allowed_root="/var/log/fleetview",
            enabled=True,
        )
        for index in range(201)
    )
    await database.session.commit()
    app = _build_app(database.session)

    response = await _request(
        app, "GET", f"/api/v1/hosts/{database.host_id}/log-sources", headers=_viewer(database)
    )

    assert response.status_code == 200
    body = response.json()
    assert isinstance(body, list)
    assert len(body) == 200
    assert [row["name"] for row in body[:1] + body[-1:]] == ["src-000", "src-199"]
    assert all(list(row) == LOG_SOURCE_KEYS for row in body)


async def test_list_service_checks_returns_at_most_the_subresource_ceiling(
    database: _Database,
) -> None:
    """A host with 201 configured checks answers the first 200 by id."""
    database.session.add_all(
        ServiceCheck(
            host_id=database.host_id,
            kind="tcp",
            target=f"10.0.0.{index + 1}",
            port=5432,
            path=None,
            interval_seconds=30,
        )
        for index in range(201)
    )
    await database.session.commit()
    app = _build_app(database.session)

    response = await _request(
        app, "GET", f"/api/v1/hosts/{database.host_id}/service-checks", headers=_viewer(database)
    )

    assert response.status_code == 200
    body = response.json()
    assert isinstance(body, list)
    assert len(body) == 200
    assert [row["target"] for row in body[:1] + body[-1:]] == ["10.0.0.1", "10.0.0.200"]
    assert all(list(row) == SERVICE_CHECK_KEYS for row in body)
