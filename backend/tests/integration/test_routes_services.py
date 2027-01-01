"""Integration tests for ``app.api.routes_services`` over the shared fixture layer.

The router's list read delegates to ``app.services.discovery.list_services``, which is the
only read path that can attach a service's listening ports: discovery remembers the ports
of each host's latest detection in process, so nothing but a real report through
``apply_inventory`` followed by a real HTTP request proves the field reaches the wire. What
is asserted here is that round trip over a real schema: nginx and redis discovered with
ports ``[80]`` and ``[6379]`` come back from ``GET /api/v1/services?host_id=...`` with their
status and ``last_check``; a report without redis turns that row ``down`` with ``ports: []``
and leaves an ``ok`` then ``down`` health history; a history holding more transitions than
the page answers its oldest ``discovery.HEALTH_HISTORY_DEFAULT_LIMIT`` rows and a ``limit``
outside ``1..discovery.MAX_LIST_LIMIT`` is ``422 validation_error``; an unknown service id
is ``404 not_found``; a window wider than the hourly bucket's retention is ``422
invalid_range``; and a request with no bearer token is ``401 unauthorized``.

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

from app.db.models import Host, Service, ServiceHealthEvent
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
    """Run one report the way ingest does: stamp the host, apply, commit, drop the identity map.

    ``ingest._apply_host_updates`` writes the report's receipt moment to
    ``hosts.last_report_at`` in the same transaction discovery runs in — the instant
    ``GET /api/v1/services`` answers as ``last_check`` — so the helper stamps it on the
    host row here.
    """
    host.last_report_at = now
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


async def _seed_transitions(session: AsyncSession, service_id: int, count: int) -> None:
    """Append ``count`` transitions after ``NOW``, one second apart, alternating status."""
    await session.execute(
        sa.insert(ServiceHealthEvent),
        [
            {
                "service_id": service_id,
                "status": "ok" if index % 2 == 0 else "degraded",
                "latency_ms": index,
                "detail": f"probe {index}",
                "created_at": NOW + timedelta(seconds=index + 1),
            }
            for index in range(count)
        ],
    )
    await session.commit()


# --------------------------------------------------------------------------- list route


async def test_list_returns_ports_status_and_last_check_for_discovered_services(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    host: Any,
    viewer_headers: dict[str, str],
) -> None:
    """The reported ports and matched process reach the wire, and the filters stay exact."""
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
    assert nginx["service"]["process"] == "nginx"
    assert nginx["service"]["unit"] is None
    assert nginx["service"]["display_name"] == "nginx"
    assert datetime.fromisoformat(nginx["last_check"]) == NOW
    assert redis["status"] == "ok"
    assert redis["service"]["ports"] == [6379]
    assert redis["service"]["process"] == "redis-server"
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

    # A second identical report refreshes ``last_check`` on both rows even though neither
    # service changed status: the wire value is when discovery last evaluated the service,
    # which every accepted report does, not the instant of its latest health event.
    await _report(
        db_session,
        await _host_row(db_session, host.id),
        _sim_inventory(),
        now=NOW + timedelta(seconds=30),
    )
    refreshed = await client.get(
        "/api/v1/services",
        params={"host_id": host.id},
        headers=viewer_headers,
    )
    assert refreshed.status_code == 200
    refreshed_rows = refreshed.json()
    assert [row["service"]["signature"] for row in refreshed_rows] == ["nginx", "redis"]
    assert [row["status"] for row in refreshed_rows] == ["ok", "ok"]
    assert [datetime.fromisoformat(row["last_check"]) for row in refreshed_rows] == [
        NOW + timedelta(seconds=30),
        NOW + timedelta(seconds=30),
    ]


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
    assert datetime.fromisoformat(rows["nginx"]["last_check"]) == NOW + timedelta(seconds=30)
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

    # The host reports once more without redis: nothing new is appended to the history,
    # and both rows' ``last_check`` moves to the new receipt instant — the stopped service
    # is re-checked as ``down`` on every report, so it does not freeze at its last event.
    await _report(
        db_session,
        await _host_row(db_session, host.id),
        _sim_inventory(redis=False),
        now=NOW + timedelta(seconds=60),
    )
    rechecked = await client.get(
        "/api/v1/services",
        params={"host_id": host.id},
        headers=viewer_headers,
    )
    assert rechecked.status_code == 200
    assert {
        row["service"]["signature"]: (
            row["status"],
            datetime.fromisoformat(row["last_check"]),
        )
        for row in rechecked.json()
    } == {
        "nginx": ("ok", NOW + timedelta(seconds=60)),
        "redis": ("down", NOW + timedelta(seconds=60)),
    }


# ------------------------------------------------------------------- bounded history page

_SEEDED_TRANSITIONS = 600


async def test_health_history_answers_one_bounded_page_oldest_first(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    host: Any,
    viewer_headers: dict[str, str],
) -> None:
    """A flapping service's window is answered with one capped page, oldest first.

    The report leaves one transition for nginx at ``NOW``; 600 more follow a second apart,
    so the window holds 601 rows. No ``limit`` answers the module's 500-row default page,
    ``?limit=1`` answers the oldest transition alone, and ``?limit=2000`` answers the whole
    window — the cap is the default page size, never the window.
    """
    await _report(db_session, await _host_row(db_session, host.id), _sim_inventory(), now=NOW)
    nginx_id = await _service_id(db_session, host.id, "nginx")
    await _seed_transitions(db_session, nginx_id, _SEEDED_TRANSITIONS)
    window = {
        "from": _iso(NOW - timedelta(seconds=1)),
        "to": _iso(NOW + timedelta(seconds=_SEEDED_TRANSITIONS + 60)),
    }

    default_page = await client.get(
        f"/api/v1/services/{nginx_id}/health", params=window, headers=viewer_headers
    )

    assert default_page.status_code == 200
    events = default_page.json()["events"]
    assert discovery.HEALTH_HISTORY_DEFAULT_LIMIT == 500
    assert len(events) == discovery.HEALTH_HISTORY_DEFAULT_LIMIT
    assert [datetime.fromisoformat(event["created_at"]) for event in events] == [
        NOW + timedelta(seconds=index) for index in range(discovery.HEALTH_HISTORY_DEFAULT_LIMIT)
    ]

    single = await client.get(
        f"/api/v1/services/{nginx_id}/health",
        params={**window, "limit": 1},
        headers=viewer_headers,
    )

    assert single.status_code == 200
    oldest = single.json()["events"]
    assert len(oldest) == 1
    assert oldest[0]["status"] == "ok"
    assert datetime.fromisoformat(oldest[0]["created_at"]) == NOW

    widest = await client.get(
        f"/api/v1/services/{nginx_id}/health",
        params={**window, "limit": discovery.MAX_LIST_LIMIT},
        headers=viewer_headers,
    )

    assert widest.status_code == 200
    assert len(widest.json()["events"]) == _SEEDED_TRANSITIONS + 1


# --------------------------------------------------------------------------- error paths


async def test_unknown_service_id_is_not_found(
    client: httpx.AsyncClient, viewer_headers: dict[str, str]
) -> None:
    response = await client.get("/api/v1/services/999999/health", headers=viewer_headers)

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"

    # The existence check runs before the history read, whatever page the caller asks for.
    bounded = await client.get(
        "/api/v1/services/999999/health", params={"limit": 1}, headers=viewer_headers
    )
    assert bounded.status_code == 404
    assert bounded.json()["error"]["code"] == "not_found"


@pytest.mark.parametrize("limit", [0, discovery.MAX_LIST_LIMIT + 1])
async def test_a_limit_outside_the_page_bound_is_a_validation_error(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    host: Any,
    viewer_headers: dict[str, str],
    limit: int,
) -> None:
    """A page size off either end of ``1..MAX_LIST_LIMIT`` is refused, never clamped."""
    await _report(db_session, await _host_row(db_session, host.id), _sim_inventory(), now=NOW)
    nginx_id = await _service_id(db_session, host.id, "nginx")

    response = await client.get(
        f"/api/v1/services/{nginx_id}/health",
        params={"limit": limit},
        headers=viewer_headers,
    )

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "validation_error"
    assert "limit" in error["details"]["fields"]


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
