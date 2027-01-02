"""Integration tests for the read bounds of the host detail and the four list routes.

Two read-performance contracts meet on ``app.api.routes_hosts``. ``GET /api/v1/hosts/{id}``
reads the newest sample of the cpu, mem, disk and net families through four independent
``metric_query`` reads, which ``_latest_metrics`` issues concurrently — one store round trip
instead of four in sequence — while a ``storage_unavailable`` failure still degrades to an
empty ``latest_metrics`` and every other error propagates. The four list routes carry no
pagination (plan 0.7.3 fixes each as a flat array), so each has a server-side ceiling: 1000
hosts, 500 accounts, and 200 rows per host for its log sources and its service checks.

What is asserted here is behaviour against a real PostgreSQL 17 schema built by the Alembic
migrations: a store double that counts how many reads overlap at once (four, never one), a
store that is down (200 with all six ``latest_metrics`` members null), a store that fails
with another ``AppError`` (that error's status and code) and one that raises a plain
``RuntimeError`` (re-raised); and for each of the four lists, that a table holding one row
more than the ceiling answers exactly the ceiling's rows in the unchanged flat-array shape.

The harness is the shared one in ``tests/conftest.py``: the schema is truncated around every
test, the application is ``app.main.create_app`` driven through ``httpx.ASGITransport``, the
host comes from ``make_host`` and the bearer headers from the real ``create_access_token``
through ``auth_headers``. The InfluxDB store is the conftest ``fake_influx`` boundary
double; the overlap case wraps it in a counter, and the two failure cases point the router's
bound ``get_influx`` at a store whose every read raises the error under test.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from app.api import routes_hosts
from app.db.models import Host, LogSource, ServiceCheck, User
from app.schemas.common import AppError, ErrorCode
from tests.conftest import FakeInflux

pytestmark = pytest.mark.integration

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_NAME = "sim-host-a"


@pytest.fixture
async def host(make_host: Callable[..., Any]) -> AsyncIterator[str]:
    """The monitored host the detail route is read for, as its id."""
    created, _token = await make_host(name=HOST_NAME)
    yield created.id


# ------------------------------------------------------------ the InfluxDB store double


@dataclass(frozen=True)
class _Record:
    """One Flux record in the one shape the router reads: a column mapping under ``values``."""

    values: Mapping[str, Any]


class _CountingStore:
    """The conftest store double wrapped to count how many reads are in flight at once.

    ``query`` yields to the event loop a few times before it delegates, so a gathered
    sibling starts while this read is still open: four overlapping reads take the counter to
    four, while four awaits in sequence never pass one. Everything else — the scripted
    answers and the recorded queries — is :class:`tests.conftest.FakeInflux`'s own.
    """

    def __init__(self, inner: FakeInflux) -> None:
        self._inner = inner
        self.in_flight = 0
        self.max_in_flight = 0

    async def query(self, flux: str) -> list[Any]:
        self.in_flight += 1
        self.max_in_flight = max(self.max_in_flight, self.in_flight)
        try:
            for _ in range(3):
                await asyncio.sleep(0)
            return await self._inner.query(flux)
        finally:
            self.in_flight -= 1


class _RaisingStore:
    """A store double whose every read raises the error under test, recording the queries."""

    def __init__(self, error: BaseException) -> None:
        self.error = error
        self.queries: list[str] = []

    async def query(self, flux: str) -> list[Any]:
        self.queries.append(flux)
        raise self.error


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


@pytest.fixture
def counting_store(fake_influx: FakeInflux, monkeypatch: pytest.MonkeyPatch) -> _CountingStore:
    """Point the router's bound ``get_influx`` at a counter over conftest's store double."""
    store = _CountingStore(fake_influx)
    monkeypatch.setattr(routes_hosts, "get_influx", lambda: store)
    return store


@pytest.fixture
def failing_store(monkeypatch: pytest.MonkeyPatch) -> Callable[[BaseException], _RaisingStore]:
    """Return an installer that makes every store read raise the given error."""

    def _install(error: BaseException) -> _RaisingStore:
        store = _RaisingStore(error)
        monkeypatch.setattr(routes_hosts, "get_influx", lambda: store)
        return store

    return _install


# ------------------------------------------------------- GET /hosts/{id} latest metrics


async def test_host_detail_issues_the_four_family_reads_concurrently(
    client: httpx.AsyncClient,
    host: str,
    viewer_headers: dict[str, str],
    fake_influx: FakeInflux,
    counting_store: _CountingStore,
) -> None:
    """The four Flux reads of ``GET /hosts/{id}`` overlap instead of awaiting one another."""
    for family, records in _latest_records().items():
        fake_influx.queue_response(f'_measurement == "{family}"', records)

    response = await client.get(f"/api/v1/hosts/{host}", headers=viewer_headers)

    assert response.status_code == 200
    assert counting_store.max_in_flight == 4
    assert len(fake_influx.queries) == 4
    assert {_family(query) for query in fake_influx.queries} == {"cpu", "mem", "disk", "net"}
    latest = response.json()["latest_metrics"]
    assert latest["cpu_percent"] == pytest.approx(100.0 - 44.9)
    assert latest["mem_percent"] == pytest.approx(61.5)
    assert latest["disk_percent"] == pytest.approx(82.5)
    assert latest["net_recv_bps"] == pytest.approx(1250.0)
    assert latest["net_sent_bps"] == pytest.approx(525.0)
    assert datetime.fromisoformat(latest["collected_at"]) == NOW


async def test_host_detail_degrades_to_empty_metrics_when_the_store_is_unavailable(
    client: httpx.AsyncClient,
    host: str,
    viewer_headers: dict[str, str],
    fake_influx: FakeInflux,
    counting_store: _CountingStore,
) -> None:
    """A ``storage_unavailable`` read leaves ``latest_metrics`` empty and answers ``200``."""
    fake_influx.fail()

    response = await client.get(f"/api/v1/hosts/{host}", headers=viewer_headers)

    assert response.status_code == 200
    assert response.json()["latest_metrics"] == EMPTY_METRICS
    assert len(fake_influx.queries) == 4


async def test_host_detail_surfaces_a_store_error_that_is_not_storage_unavailable(
    client: httpx.AsyncClient,
    host: str,
    viewer_headers: dict[str, str],
    failing_store: Callable[[BaseException], _RaisingStore],
) -> None:
    """Any other ``AppError`` from the store reaches the caller with its own status and code."""
    store = failing_store(
        AppError(
            code=ErrorCode.internal_error,
            message="unexpected store defect",
            status_code=500,
        )
    )

    response = await client.get(f"/api/v1/hosts/{host}", headers=viewer_headers)

    assert response.status_code == 500
    assert response.json()["error"]["code"] == "internal_error"
    assert len(store.queries) == 4


async def test_host_detail_reraises_a_store_failure_that_is_not_an_app_error(
    client: httpx.AsyncClient,
    host: str,
    viewer_headers: dict[str, str],
    failing_store: Callable[[BaseException], _RaisingStore],
) -> None:
    """A failure that is not an ``AppError`` is re-raised rather than answered as empty metrics."""
    failing_store(RuntimeError("store client exploded"))

    with pytest.raises(RuntimeError, match="store client exploded"):
        await client.get(f"/api/v1/hosts/{host}", headers=viewer_headers)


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
LOG_SOURCE_KEYS = [
    "id",
    "name",
    "path",
    "allowed_root",
    "enabled",
    "last_seen_size",
    "rejection_reason",
]
SERVICE_CHECK_KEYS = ["id", "kind", "target", "port", "path", "interval_seconds"]
USER_ROW_KEYS = ["id", "email", "role", "is_active", "created_at", "last_login_at"]


async def test_list_hosts_returns_at_most_the_host_ceiling(
    client: httpx.AsyncClient, db_session: AsyncSession, viewer_headers: dict[str, str]
) -> None:
    """A fleet of 1001 hosts answers the 1000 highest-sorting rows as one flat array."""
    db_session.add_all(Host(name=f"bulk-{index:04d}") for index in range(1000))
    await db_session.commit()

    response = await client.get("/api/v1/hosts", headers=viewer_headers)

    assert response.status_code == 200
    body = response.json()
    assert isinstance(body, list)
    assert len(body) == 1000
    assert [row["name"] for row in body[:1] + body[-1:]] == ["bulk-0000", "bulk-0999"]
    assert all(list(row) == HOST_ROW_KEYS for row in body)


async def test_list_users_returns_at_most_the_user_ceiling(
    client: httpx.AsyncClient, db_session: AsyncSession, admin_headers: dict[str, str]
) -> None:
    """A table of 502 accounts answers the 500 oldest rows as one flat array."""
    db_session.add_all(
        User(
            email=f"bulk-{index:03d}@example.test",
            password_hash="not-a-password-digest",
            role="viewer",
            is_active=True,
        )
        for index in range(501)
    )
    await db_session.commit()

    response = await client.get("/api/v1/users", headers=admin_headers)

    assert response.status_code == 200
    body = response.json()
    assert isinstance(body, list)
    assert len(body) == 500
    assert all(list(row) == USER_ROW_KEYS for row in body)


async def test_list_log_sources_returns_at_most_the_subresource_ceiling(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    host: str,
    viewer_headers: dict[str, str],
) -> None:
    """A host with 201 configured sources answers the 200 highest-sorting names."""
    db_session.add_all(
        LogSource(
            host_id=host,
            name=f"src-{index:03d}",
            path=f"/var/log/fleetview/src-{index:03d}.log",
            allowed_root="/var/log/fleetview",
            enabled=True,
        )
        for index in range(201)
    )
    await db_session.commit()

    response = await client.get(f"/api/v1/hosts/{host}/log-sources", headers=viewer_headers)

    assert response.status_code == 200
    body = response.json()
    assert isinstance(body, list)
    assert len(body) == 200
    assert [row["name"] for row in body[:1] + body[-1:]] == ["src-000", "src-199"]
    assert all(list(row) == LOG_SOURCE_KEYS for row in body)


async def test_list_service_checks_returns_at_most_the_subresource_ceiling(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    host: str,
    viewer_headers: dict[str, str],
) -> None:
    """A host with 201 configured checks answers the first 200 by id."""
    db_session.add_all(
        ServiceCheck(
            host_id=host,
            kind="tcp",
            target=f"10.0.0.{index + 1}",
            port=5432,
            path=None,
            interval_seconds=30,
        )
        for index in range(201)
    )
    await db_session.commit()

    response = await client.get(f"/api/v1/hosts/{host}/service-checks", headers=viewer_headers)

    assert response.status_code == 200
    body = response.json()
    assert isinstance(body, list)
    assert len(body) == 200
    assert [row["target"] for row in body[:1] + body[-1:]] == ["10.0.0.1", "10.0.0.200"]
    assert all(list(row) == SERVICE_CHECK_KEYS for row in body)
