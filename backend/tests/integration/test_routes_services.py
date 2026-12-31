"""Integration tests for ``app.api.routes_services`` over the shared fixture layer.

The router's list read delegates to ``app.services.discovery.list_services``, which is the
only read path that can attach a service's listening ports: discovery remembers the ports
of each host's latest detection in process, so nothing but a real report through
``apply_inventory`` followed by a real HTTP request proves the field reaches the wire. What
is asserted here is that round trip over a real schema: nginx and redis discovered with
ports ``[80]`` and ``[6379]`` come back from ``GET /api/v1/services?host_id=...`` with their
status and ``last_check``; a report without redis turns that row ``down`` with ``ports: []``
and leaves an ``ok`` then ``down`` health history; an unknown service id is ``404
not_found``; a window wider than the hourly bucket's retention is ``422 invalid_range``; and
a request with no bearer token is ``401 unauthorized``.

The harness is the shared one in ``tests/conftest.py``: the schema is the one the Alembic
migrations build and it is truncated around every test, the application is
``app.main.create_app`` driven through ``httpx.ASGITransport``, the host comes from
``make_host`` and the viewer's bearer header from the real ``create_access_token`` through
``auth_headers``. No InfluxDB is touched: the window parameter ``?from=-800d`` is refused by
``app.influx.queries.parse_window`` before any store is reached. Discovery's in-process port
cache is cleared around each test, as a real host's next report would.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Host, Service
from app.schemas.agent import InventoryBlock, ListeningPort, ProcessInfo
from app.services import discovery

pytestmark = pytest.mark.integration

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_NAME = "sim-host-a"

# A host id in the canonical 26-character ULID shape that names no row in the test schema.
UNKNOWN_HOST_ID = "01BX5ZZKBKACTAV9WEVGEMMVRZ"


def _iso(moment: datetime) -> str:
    """Render a UTC instant as the ISO-8601 text a client sends in ``from`` or ``to``."""
    return moment.isoformat().replace("+00:00", "Z")


@pytest.fixture
async def host(make_host: Callable[..., Any]) -> AsyncIterator[Any]:
    """The monitored host, with discovery's in-process port cache cleared on the way out."""
    created, _token = await make_host(name=HOST_NAME)
    try:
        yield created
    finally:
        discovery.forget_host(created.id)


def _port(port: int, process: str | None, pid: int | None = None) -> ListeningPort:
    return ListeningPort(protocol="tcp", address="127.0.0.1", port=port, pid=pid, process=process)


def _sim_inventory(*, redis: bool = True) -> InventoryBlock:
    """The simulated host's shape: nginx on 80, optionally redis on 6379."""
    processes = [ProcessInfo(pid=21, name="nginx")]
    ports = [_port(80, "nginx", 21)]
    if redis:
        processes.append(ProcessInfo(pid=55, name="redis-server"))
        ports.append(_port(6379, "redis-server", 55))
    return InventoryBlock(
        hostname=HOST_NAME,
        listening_ports=ports,
        processes=processes,
        units=[],
        systemd=False,
    )


async def _report(
    session: AsyncSession,
    host: Any,
    inventory: InventoryBlock,
    *,
    now: datetime = NOW,
) -> None:
    """Run one report the way ingest does: apply, commit, then drop the identity map."""
    await discovery.apply_inventory(session, host, inventory, now=now)
    await session.commit()
    session.expunge_all()


async def _service_id(session: AsyncSession, host_id: str, signature: str) -> int:
    """Return the stored id of the one service with ``signature``."""
    found = await session.scalar(
        sa.select(Service.id).where(
            Service.host_id == host_id,
            Service.signature == signature,
        )
    )
    assert found is not None
    return int(found)


async def _host_row(session: AsyncSession, host_id: str) -> Host:
    """Return the ``hosts`` row of ``host_id`` re-read from the database."""
    statement = sa.select(Host).where(Host.id == host_id).execution_options(populate_existing=True)
    found: Host = (await session.execute(statement)).scalar_one()
    return found


# --------------------------------------------------------------------------- list route


async def test_list_returns_ports_status_and_last_check_for_discovered_services(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    host: Any,
    viewer_headers: dict[str, str],
) -> None:
    """The reported ports reach the wire, and the filters keep their exact-match rules."""
    await _report(db_session, await _host_row(db_session, host.id), _sim_inventory(), now=NOW)

    response = await client.get(
        "/api/v1/services",
        params={"host_id": host.id},
        headers=viewer_headers,
    )

    assert response.status_code == 200
    rows = response.json()
    assert [row["service"]["signature"] for row in rows] == ["nginx", "redis"]
    nginx, redis = rows
    assert nginx["status"] == "ok"
    assert nginx["service"]["status"] == "ok"
    assert nginx["service"]["ports"] == [80]
    assert nginx["service"]["unit"] is None
    assert nginx["service"]["display_name"] == "nginx"
    assert datetime.fromisoformat(nginx["last_check"]) == NOW
    assert redis["status"] == "ok"
    assert redis["service"]["ports"] == [6379]
    assert redis["service"]["display_name"] == "Redis"
    assert datetime.fromisoformat(redis["last_check"]) == NOW

    blank_filter = await client.get(
        "/api/v1/services",
        params={"host_id": "", "signature": "   "},
        headers=viewer_headers,
    )
    assert blank_filter.status_code == 200
    assert blank_filter.json() == rows

    exact_signature = await client.get(
        "/api/v1/services",
        params={"host_id": host.id, "signature": "redis"},
        headers=viewer_headers,
    )
    assert exact_signature.status_code == 200
    assert [row["service"]["signature"] for row in exact_signature.json()] == ["redis"]

    unmatched = await client.get(
        "/api/v1/services",
        params={"host_id": UNKNOWN_HOST_ID},
        headers=viewer_headers,
    )
    assert unmatched.status_code == 200
    assert unmatched.json() == []


async def test_stopping_redis_flips_its_status_and_clears_its_ports(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    host: Any,
    viewer_headers: dict[str, str],
) -> None:
    """A report without redis leaves the row ``down`` with no ports and two events."""
    await _report(db_session, await _host_row(db_session, host.id), _sim_inventory(), now=NOW)
    redis_id = await _service_id(db_session, host.id, "redis")
    await _report(
        db_session,
        await _host_row(db_session, host.id),
        _sim_inventory(redis=False),
        now=NOW + timedelta(seconds=30),
    )

    listed = await client.get(
        "/api/v1/services",
        params={"host_id": host.id},
        headers=viewer_headers,
    )

    assert listed.status_code == 200
    rows = {row["service"]["signature"]: row for row in listed.json()}
    assert rows["nginx"]["status"] == "ok"
    assert rows["nginx"]["service"]["ports"] == [80]
    assert rows["redis"]["status"] == "down"
    assert rows["redis"]["service"]["status"] == "down"
    assert rows["redis"]["service"]["ports"] == []
    assert datetime.fromisoformat(rows["redis"]["last_check"]) == NOW + timedelta(seconds=30)

    history = await client.get(
        f"/api/v1/services/{redis_id}/health",
        params={"from": _iso(NOW - timedelta(minutes=1)), "to": _iso(NOW + timedelta(minutes=1))},
        headers=viewer_headers,
    )
    assert history.status_code == 200
    assert [event["status"] for event in history.json()["events"]] == ["ok", "down"]

    # Half-open on ``to``: the ``down`` transition at exactly NOW+30s is outside a window
    # that ends there, so only the transition at NOW comes back.
    bounded = await client.get(
        f"/api/v1/services/{redis_id}/health",
        params={"from": _iso(NOW - timedelta(minutes=1)), "to": _iso(NOW + timedelta(seconds=30))},
        headers=viewer_headers,
    )
    assert bounded.status_code == 200
    assert [event["status"] for event in bounded.json()["events"]] == ["ok"]


# --------------------------------------------------------------------------- error paths


async def test_unknown_service_id_is_not_found(
    client: httpx.AsyncClient, viewer_headers: dict[str, str]
) -> None:
    response = await client.get("/api/v1/services/999999/health", headers=viewer_headers)

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"


async def test_window_wider_than_retention_is_invalid_range(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    host: Any,
    viewer_headers: dict[str, str],
) -> None:
    await _report(db_session, await _host_row(db_session, host.id), _sim_inventory(), now=NOW)
    nginx_id = await _service_id(db_session, host.id, "nginx")

    response = await client.get(
        f"/api/v1/services/{nginx_id}/health",
        params={"from": "-800d"},
        headers=viewer_headers,
    )

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "invalid_range"


@pytest.mark.parametrize(
    ("path", "params"),
    [
        ("/api/v1/services", {"host_id": HOST_NAME}),
        ("/api/v1/services/1/health", None),
    ],
)
async def test_missing_bearer_token_is_unauthorized(
    client: httpx.AsyncClient,
    path: str,
    params: dict[str, str] | None,
) -> None:
    response = await client.get(path, params=params)

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"
