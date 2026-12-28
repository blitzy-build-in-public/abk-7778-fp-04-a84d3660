"""Integration tests for ``app.api.routes_topology`` against a real PostgreSQL 17 instance.

``GET /api/v1/topology`` answers the snapshot ``app.services.topology`` builds from the
inventories ingest caches and the ``hosts`` rows the refresh reads with the five-column
select ``_HOST_SELECT``. Nothing but a real report through ``record_inventory`` followed
by a real refresh against a real ``hosts`` table and a real HTTP request proves that
round trip, so this module asserts the graph the endpoint serves on the wire against the
invariants ``fixtures/topology-expected.json`` publishes: two host nodes carrying their
names, statuses and TCP listening ports, the one inter-host edge the held connection
produces (``ports`` the remote port, ``established_count`` 1, ``source`` and ``target``
the two host node ids), the external leaf with ``status`` null and ``ports`` ``[]``, the
exact ``node_fields`` and ``link_fields`` key sets, and ``?include_external=false``
dropping the external leaf and the link that touches it. It also closes the round trip
the way the 30-second worker does: ``topology.refresh`` over the real schema produces
the same graph the endpoint answers, and ``GET /api/v1/topology`` without a bearer token
is ``401 unauthorized``.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is unset,
so a unit-only run needs no database. Every test works in its own throwaway schema
holding the whole ORM metadata, dropped on the way out, and no InfluxDB is touched: the
topology graph is PostgreSQL plus the in-process inventory cache and nothing else.

The harness follows ``tests/integration/test_routes_services.py`` and
``tests/unit/test_routes_metrics.py``: a small FastAPI application carrying the router
under ``/api/v1``, the project's ``AppError`` handler rendered as the uniform envelope at
the error's status code, ``get_session`` overridden with the test's session, access
tokens minted with the real ``create_access_token`` against a stubbed signing key, and
requests issued through ``httpx.ASGITransport``.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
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
from app.api import routes_topology
from app.db.models import Base, Host, HostStatus, User
from app.db.session import get_session
from app.schemas.agent import ConnectionInfo, InterfaceInfo, InventoryBlock, ListeningPort
from app.schemas.common import AppError
from app.security import jwt as jwt_module
from app.security.jwt import create_access_token
from app.services import topology

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

# The two simulated hosts this suite inserts, named as the fixture fleet is.
HOST_A_NAME = "sim-host-a"
HOST_B_NAME = "sim-host-b"

# Their interface addresses on the compose network, and the single address outside the
# fleet the graph draws as an external leaf.
ADDRESS_A = "10.10.0.5"
ADDRESS_B = "10.10.0.6"
EXTERNAL_ADDRESS = "93.184.216.34"
EXTERNAL_PORT = 443
EXTERNAL_LABEL = f"{EXTERNAL_ADDRESS}:{EXTERNAL_PORT}"
EXTERNAL_NODE_ID = f"external:{EXTERNAL_LABEL}"

# The exact key sets `fixtures/topology-expected.json` publishes as node_fields and
# link_fields, and the response wrapper docs/api.md §Topology declares.
RESPONSE_FIELDS = frozenset({"nodes", "links", "generated_at", "stale"})
NODE_FIELDS = frozenset({"id", "kind", "label", "status", "ports", "stale"})
LINK_FIELDS = frozenset({"source", "target", "ports", "established_count"})

# The path the router serves when mounted under the API prefix.
TOPOLOGY_PATH = "/api/v1/topology"

# Assembled at run time so no credential-shaped literal sits in this file; this is a test
# signing key, never a deployed secret.
SECRET = "integration-topology" + "-secret" * 8


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the topology route tests need a real PostgreSQL")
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
    """The session, rows and viewer one test works with."""

    session: AsyncSession
    engine: AsyncEngine
    host_a_id: str
    host_b_id: str
    user_id: int


@pytest.fixture(autouse=True)
def _process_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind the configuration the access-token helpers read to a stub, never the environment.

    ``app.security.jwt`` binds ``get_settings`` at import, so it is patched on that module
    too; the stub carries only the signing key every token in this suite is minted under.
    """
    stub = SimpleNamespace(jwt_secret=SECRET)
    monkeypatch.setattr(settings_module, "get_settings", lambda: stub)
    monkeypatch.setattr(jwt_module, "get_settings", lambda: stub)


@pytest.fixture(autouse=True)
def _clean_topology_state() -> Iterator[None]:
    """The topology cache is module state: clear it around every test so nothing leaks."""
    topology.reset_topology()
    yield
    topology.reset_topology()


@pytest.fixture
async def database() -> AsyncIterator[_Database]:
    """Yield a session in a private schema holding the whole ORM metadata."""
    dsn = _database_url()
    schema_name = f"routes_topology_test_{uuid.uuid4().hex[:12]}"
    admin_engine = create_async_engine(dsn, poolclass=NullPool)
    host_a_id = ""
    host_b_id = ""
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
                host_a = Host(
                    name=HOST_A_NAME,
                    status=HostStatus.up.value,
                    last_report_at=datetime.now(UTC),
                )
                host_b = Host(
                    name=HOST_B_NAME,
                    status=HostStatus.up.value,
                    last_report_at=datetime.now(UTC),
                )
                viewer = User(
                    email="viewer@fleetview.test",
                    password_hash="not-a-password-digest",
                    role="viewer",
                )
                session.add_all([host_a, host_b, viewer])
                await session.commit()
                host_a_id = host_a.id
                host_b_id = host_b.id
                yield _Database(
                    session=session,
                    engine=engine,
                    host_a_id=host_a_id,
                    host_b_id=host_b_id,
                    user_id=viewer.id,
                )
        finally:
            await engine.dispose()
    finally:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
        await admin_engine.dispose()


# --------------------------------------------------------------------------- fixtures


def _listener(port: int, *, address: str, protocol: str = "tcp") -> ListeningPort:
    return ListeningPort(protocol=protocol, address=address, port=port)


def _connection(
    *,
    local: str,
    local_port: int,
    remote: str,
    remote_port: int,
) -> ConnectionInfo:
    return ConnectionInfo(
        protocol="tcp",
        local_address=local,
        local_port=local_port,
        remote_address=remote,
        remote_port=remote_port,
        state="ESTABLISHED",
    )


def _inventories() -> tuple[InventoryBlock, InventoryBlock]:
    """The fixture fleet's two inventories: one held host-to-host connection, one external.

    ``sim-host-a`` listens on nginx's 8080 and redis's loopback 6379 plus the container's
    UDP resolver 53, which is not a client port; it holds one established TCP connection to
    ``sim-host-b``'s 8080 and one out to an address no host claims. ``sim-host-b`` reports
    the same TCP connection from its own end, so the graph must collapse them into one edge.
    """
    inventory_a = InventoryBlock(
        hostname=HOST_A_NAME,
        interfaces=[InterfaceInfo(name="eth0", addresses=[f"{ADDRESS_A}/24"])],
        listening_ports=[
            _listener(8080, address=ADDRESS_A),
            _listener(6379, address="127.0.0.1"),
            _listener(53, address=ADDRESS_A, protocol="udp"),
        ],
        connections=[
            _connection(
                local=ADDRESS_A,
                local_port=41234,
                remote=ADDRESS_B,
                remote_port=8080,
            ),
            _connection(
                local=ADDRESS_A,
                local_port=41235,
                remote=EXTERNAL_ADDRESS,
                remote_port=EXTERNAL_PORT,
            ),
        ],
    )
    inventory_b = InventoryBlock(
        hostname=HOST_B_NAME,
        interfaces=[InterfaceInfo(name="eth0", addresses=[f"{ADDRESS_B}/24"])],
        listening_ports=[_listener(8080, address=ADDRESS_B)],
        connections=[
            _connection(
                local=ADDRESS_B,
                local_port=8080,
                remote=ADDRESS_A,
                remote_port=41234,
            )
        ],
    )
    return inventory_a, inventory_b


def _record_fleet(database: _Database) -> None:
    """Record both hosts' inventories the way ingest does for an accepted report."""
    inventory_a, inventory_b = _inventories()
    reported_at = datetime.now(UTC)
    topology.record_inventory(
        database.host_a_id,
        inventory_a,
        host_name=HOST_A_NAME,
        host_status=HostStatus.up.value,
        last_report_at=reported_at,
        report_interval_seconds=30,
    )
    topology.record_inventory(
        database.host_b_id,
        inventory_b,
        host_name=HOST_B_NAME,
        host_status=HostStatus.up.value,
        last_report_at=reported_at,
        report_interval_seconds=30,
    )


# --------------------------------------------------------------------------- harness


async def _app_error_response(_request: Request, error: AppError) -> JSONResponse:
    """Render an ``AppError`` as the uniform envelope at its status code, as ``app.main`` does."""
    return JSONResponse(
        status_code=error.status_code,
        content=error.envelope().model_dump(mode="json"),
    )


def _build_app(session: AsyncSession) -> FastAPI:
    """Build a FastAPI app carrying the router, the error handler and the session override."""
    app = FastAPI()
    app.include_router(routes_topology.router, prefix="/api/v1")
    app.add_exception_handler(AppError, _app_error_response)
    app.dependency_overrides[get_session] = lambda: session
    return app


async def _get(
    app: FastAPI,
    path: str = TOPOLOGY_PATH,
    *,
    params: Mapping[str, str] | None = None,
    headers: Mapping[str, str] | None = None,
) -> httpx.Response:
    """Issue one ``GET`` against the test app over ASGI, opening no socket."""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        return await client.get(path, params=params, headers=headers)


def _bearer(database: _Database) -> dict[str, str]:
    """Return the ``Authorization`` header carrying a live viewer access token."""
    token, _expires_in = create_access_token(user_id=database.user_id, role="viewer")
    return {"Authorization": f"Bearer {token}"}


def _assert_fixture_invariants(body: Mapping[str, Any]) -> None:
    """Check the invariants ``fixtures/topology-expected.json`` publishes for the graph."""
    assert set(body) == RESPONSE_FIELDS
    node_ids = [node["id"] for node in body["nodes"]]
    assert len(node_ids) == len(set(node_ids))
    for node in body["nodes"]:
        assert set(node) == NODE_FIELDS
        if node["kind"] == "host":
            assert node["ports"], "a host node must carry the ports it listens on"
        else:
            assert node["kind"] == "external"
            assert node["status"] is None
            assert node["ports"] == []
    referenced = {link["source"] for link in body["links"]}
    referenced |= {link["target"] for link in body["links"]}
    for node in body["nodes"]:
        if node["kind"] == "external":
            assert node["id"] in referenced
    pairs = [(link["source"], link["target"]) for link in body["links"]]
    assert len(pairs) == len(set(pairs))
    for link in body["links"]:
        assert set(link) == LINK_FIELDS
        assert link["source"] != link["target"]
        assert link["source"] in node_ids
        assert link["target"] in node_ids


def _nodes_by_id(body: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    return {node["id"]: node for node in body["nodes"]}


def _links_by_pair(body: Mapping[str, Any]) -> dict[tuple[str, str], dict[str, Any]]:
    return {(link["source"], link["target"]): link for link in body["links"]}


# --------------------------------------------------------------------------- the route


async def test_the_endpoint_serves_the_host_nodes_the_inter_host_edge_and_the_leaf(
    database: _Database,
) -> None:
    """The graph the real ``hosts`` table and inventories build reaches the wire intact."""
    _record_fleet(database)
    app = _build_app(database.session)

    response = await _get(app, headers=_bearer(database))

    assert response.status_code == 200
    body = response.json()
    _assert_fixture_invariants(body)
    assert body["stale"] is False
    nodes = _nodes_by_id(body)
    assert sorted(nodes) == sorted([database.host_a_id, database.host_b_id, EXTERNAL_NODE_ID])
    assert nodes[database.host_a_id] == {
        "id": database.host_a_id,
        "kind": "host",
        "label": HOST_A_NAME,
        "status": HostStatus.up.value,
        "ports": [6379, 8080],
        "stale": False,
    }
    assert nodes[database.host_b_id] == {
        "id": database.host_b_id,
        "kind": "host",
        "label": HOST_B_NAME,
        "status": HostStatus.up.value,
        "ports": [8080],
        "stale": False,
    }
    assert nodes[EXTERNAL_NODE_ID] == {
        "id": EXTERNAL_NODE_ID,
        "kind": "external",
        "label": EXTERNAL_LABEL,
        "status": None,
        "ports": [],
        "stale": False,
    }
    links = _links_by_pair(body)
    assert len(links) == 2
    assert links[(database.host_a_id, database.host_b_id)] == {
        "source": database.host_a_id,
        "target": database.host_b_id,
        "ports": [8080],
        "established_count": 1,
    }
    assert links[(database.host_a_id, EXTERNAL_NODE_ID)] == {
        "source": database.host_a_id,
        "target": EXTERNAL_NODE_ID,
        "ports": [EXTERNAL_PORT],
        "established_count": 1,
    }


async def test_include_external_false_drops_the_leaf_and_the_link_that_touches_it(
    database: _Database,
) -> None:
    """The host nodes and their edge stay; the external leaf and its link go."""
    _record_fleet(database)
    app = _build_app(database.session)

    response = await _get(
        app,
        params={"include_external": "false"},
        headers=_bearer(database),
    )

    assert response.status_code == 200
    body = response.json()
    _assert_fixture_invariants(body)
    assert sorted(_nodes_by_id(body)) == sorted([database.host_a_id, database.host_b_id])
    assert _links_by_pair(body) == {
        (database.host_a_id, database.host_b_id): {
            "source": database.host_a_id,
            "target": database.host_b_id,
            "ports": [8080],
            "established_count": 1,
        }
    }


async def test_the_worker_refresh_over_the_real_schema_builds_the_graph_the_route_answers(
    database: _Database,
) -> None:
    """``topology.refresh`` reads the ``hosts`` rows and the endpoint serves what it built."""
    _record_fleet(database)
    await topology.refresh(database.session)
    refreshed = await topology.snapshot(database.session)
    app = _build_app(database.session)

    response = await _get(app, headers=_bearer(database))

    assert response.status_code == 200
    body = response.json()
    _assert_fixture_invariants(body)
    assert [node.model_dump(mode="json") for node in refreshed.nodes] == body["nodes"]
    assert [link.model_dump(mode="json") for link in refreshed.links] == body["links"]
    assert datetime.fromisoformat(body["generated_at"]) == refreshed.generated_at
    assert body["stale"] is False


async def test_missing_bearer_token_is_unauthorized(database: _Database) -> None:
    """The real ``get_current_user`` refuses a request presenting no bearer token."""
    _record_fleet(database)
    app = _build_app(database.session)

    response = await _get(app)

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"
