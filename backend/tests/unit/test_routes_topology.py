"""Unit tests for ``app.api.routes_topology``: ``GET /api/v1/topology``.

The route answers the auto-discovered topology graph as ``{nodes, links, generated_at,
stale}`` (plan 0.7.3, plan 0.7.4) and nothing else — it is one call to
``app.services.topology.snapshot``. This suite drives the real router, the real
``app.api.deps`` authentication and role dependencies and the real
``app.services.topology`` over ASGI, replacing only the PostgreSQL session, which
answers the ``hosts`` row select the snapshot rebuild issues.

What the suite pins, and why each pin matters:

* **The wire shape.** The bare request's key set is exactly ``{nodes, links,
  generated_at, stale}``; every node carries exactly the six ``node_fields`` and every
  link the four ``link_fields`` that ``fixtures/topology-expected.json`` compares field by
  field, so an extra or missing member fails here rather than in the acceptance run.
* **The graph a request observes.** A host node carries its ULID, its name as label,
  its ``HostStatus`` spelling, its sorted TCP listening ports (UDP listeners are not
  ports a client connects to) and ``stale`` false; a connection to an address no host
  claims becomes an external leaf with ``status`` null and ``ports`` ``[]``, referenced
  by the link that earned it; a connection both managed ends report is one edge with
  ``established_count`` 1.
* **``include_external``.** It defaults to true — the fixture requires the external
  leaves on a bare request — ``false`` and ``0`` drop every external node and every link
  touching one while the host nodes stay, and ``true`` answers exactly the bare body.
  The request costs no second ``hosts`` read, which is what proves the handler only
  forwards to the service instead of rebuilding anything itself.
* **``generated_at``.** An ISO-8601 instant that parses as a timezone-aware datetime.
* **A host that stopped reporting.** It keeps its last known ports on the node, marked
  ``stale`` — because its last accepted report is older than three report intervals, or
  because the row already reads ``down`` — rather than vanishing from the graph.
* **An empty fleet.** No hosts and no inventories is ``200`` with ``nodes: []`` and
  ``stale`` false: an empty fleet is an answer, not a failure.
* **A failed rebuild.** A session whose read raises leaves the previous snapshot in
  service, marked ``stale``, and a cold cache with an unreadable database answers the
  empty graph marked ``stale`` rather than a ``500`` (plan 0.7.4, plan 0.7.5).
* **Who may read it.** Viewer, operator and admin all reach ``200``; a request carrying
  no bearer token is refused ``401`` by the real ``get_current_user`` with the uniform
  envelope, before any host row is read.
* **The OpenAPI contract.** The path is ``/api/v1/topology``, its only method is
  ``get``, and its only query parameter is ``include_external``.

The harness is a small FastAPI application built per test. The router is included under
``/api/v1``, the project's ``AppError`` handler is registered the way ``app.main`` does —
the uniform error envelope at the error's status code — ``get_session`` is overridden
through ``app.dependency_overrides`` with a fake async session, and the settings provider
is a stub carrying the signing key, never the process environment. Requests travel
through ``httpx.ASGITransport``, so no socket, database or sleep is touched, and access
tokens are minted with the real ``create_access_token`` against the stubbed key, so every
authenticated request runs the real ``decode_token``, ``get_current_user`` and
``require_role``.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

import app.settings as settings_module
from app.api import routes_topology
from app.db.models import User
from app.db.session import get_session
from app.schemas.agent import ConnectionInfo, InterfaceInfo, InventoryBlock, ListeningPort
from app.schemas.common import AppError
from app.security import jwt as jwt_module
from app.security.jwt import create_access_token
from app.services import topology

# Two canonical 26-character ULIDs, the shape `hosts.id` holds.
HOST_A = "01ARZ3NDEKTSV4RRFFQ69G5FA1"
HOST_B = "01ARZ3NDEKTSV4RRFFQ69G5FA2"

# The dashboard user every token is minted for; `get_current_user` loads it by this id.
USER_ID = 7

# Assembled at run time so no credential-shaped literal sits in this file; this is a test
# signing key, never a deployed secret.
SECRET = "unit-topology" + "-secret" * 8

# The address of an endpoint outside the fleet, and the node id `app.services.topology`
# derives for it.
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

# Three report intervals at the default 30-second cadence: a host whose last accepted
# report is older than this reads stale on its node (plan 0.4.6, plan 0.4.8).
STALE_REPORT_AGE = timedelta(seconds=100)


def _fresh() -> datetime:
    """Return a wall-clock instant a fresh report is stamped with.

    The route calls ``snapshot`` without an injected ``now``, so a host's staleness is
    judged against the wall clock; every non-stale row and inventory is stamped with the
    current instant for that reason.
    """
    return datetime.now(UTC)


# --- Doubles for the session -----------------------------------------------------


class FakeResult:
    """The result of the ``hosts`` select: ``all()`` answers the prepared rows."""

    def __init__(self, rows: Sequence[Any]) -> None:
        self._rows = list(rows)

    def all(self) -> list[Any]:
        return list(self._rows)


class FakeSession:
    """The request-scoped session as the route, its auth dependency and the graph use it.

    ``get`` answers the user row ``get_current_user`` loads by primary key; ``execute``
    answers the five-column ``hosts`` select ``topology.refresh`` issues, or raises when
    ``failing`` is set, which is what an unreachable PostgreSQL looks like to the
    snapshot rebuild.
    """

    def __init__(
        self,
        rows: Sequence[Any] = (),
        *,
        role: str = "viewer",
        failing: bool = False,
    ) -> None:
        self.rows = list(rows)
        self.failing = failing
        self.user = SimpleNamespace(id=USER_ID, role=role, is_active=True)
        self.executed: list[object] = []
        self.gets: list[tuple[object, object]] = []

    async def execute(self, statement: object) -> FakeResult:
        self.executed.append(statement)
        if self.failing:
            raise RuntimeError("connection refused")
        return FakeResult(self.rows)

    async def get(self, entity: object, ident: object) -> object:
        self.gets.append((entity, ident))
        return self.user


# --- Inventories shaped the way the agent reports them ---------------------------


def _interface(name: str = "eth0", addresses: Sequence[str] = ()) -> InterfaceInfo:
    return InterfaceInfo(name=name, addresses=list(addresses))


def _listener(port: int, *, address: str = "10.0.0.5", protocol: str = "tcp") -> ListeningPort:
    return ListeningPort(protocol=protocol, address=address, port=port)


def _connection(
    *,
    remote: str,
    remote_port: int,
    local: str = "10.0.0.5",
    local_port: int = 41234,
    state: str = "ESTABLISHED",
) -> ConnectionInfo:
    return ConnectionInfo(
        protocol="tcp",
        local_address=local,
        local_port=local_port,
        remote_address=remote,
        remote_port=remote_port,
        state=state,
    )


def _inventory(
    *,
    interfaces: Sequence[InterfaceInfo] = (),
    listeners: Sequence[ListeningPort] = (),
    connections: Sequence[ConnectionInfo] = (),
) -> InventoryBlock:
    return InventoryBlock(
        hostname="sim",
        interfaces=list(interfaces),
        listening_ports=list(listeners),
        connections=list(connections),
    )


def _row(
    host_id: str,
    name: str,
    *,
    status: str = "up",
    last_report_at: datetime | None = None,
    report_interval_seconds: int = 30,
) -> tuple[Any, ...]:
    """One ``hosts`` row in the order the service's five-column select reads it."""
    reported_at = _fresh() if last_report_at is None else last_report_at
    return (host_id, name, status, reported_at, report_interval_seconds)


def _record(
    host_id: str,
    inventory: InventoryBlock,
    *,
    host_name: str,
    host_status: str = "up",
    last_report_at: datetime | None = None,
    report_interval_seconds: int = 30,
) -> None:
    """Hand one report's inventory to the service the way ingest does."""
    topology.record_inventory(
        host_id,
        inventory,
        host_name=host_name,
        host_status=host_status,
        last_report_at=_fresh() if last_report_at is None else last_report_at,
        report_interval_seconds=report_interval_seconds,
    )


def _fleet_inventories() -> dict[str, InventoryBlock]:
    """The fixture fleet's shape: two hosts, one held connection, one external call.

    ``sim-host-a`` listens on 8080 and on redis's loopback 6379 plus a UDP resolver port
    that is not a client port; it holds one connection to ``sim-host-b``'s 8080 and one out
    to an address no host claims. ``sim-host-b`` reports the same TCP connection from its
    own end, as the agent on that host does, so the graph must collapse them into one edge.
    """
    return {
        HOST_A: _inventory(
            interfaces=[_interface("eth0", ["10.0.0.5/24"])],
            listeners=[
                _listener(8080, address="10.0.0.5"),
                _listener(6379, address="127.0.0.1"),
                _listener(53, address="10.0.0.5", protocol="udp"),
            ],
            connections=[
                _connection(remote="10.0.0.6", remote_port=8080, local_port=41234),
                _connection(
                    remote=EXTERNAL_ADDRESS,
                    remote_port=EXTERNAL_PORT,
                    local_port=41235,
                ),
            ],
        ),
        HOST_B: _inventory(
            interfaces=[_interface("eth0", ["10.0.0.6/24"])],
            listeners=[_listener(8080, address="10.0.0.6")],
            connections=[
                _connection(
                    remote="10.0.0.5",
                    remote_port=41234,
                    local="10.0.0.6",
                    local_port=8080,
                )
            ],
        ),
    }


def _record_fleet(inventories: Mapping[str, InventoryBlock] | None = None) -> None:
    """Record the fixture fleet's inventories for the two hosts."""
    recorded = _fleet_inventories() if inventories is None else inventories
    _record(HOST_A, recorded[HOST_A], host_name="sim-host-a")
    _record(HOST_B, recorded[HOST_B], host_name="sim-host-b")


def _fleet_session(*, role: str = "viewer") -> FakeSession:
    """Return a session whose ``hosts`` read answers the fixture fleet's two rows."""
    return FakeSession(
        rows=[_row(HOST_A, "sim-host-a"), _row(HOST_B, "sim-host-b")],
        role=role,
    )


def _nodes_by_id(body: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    return {node["id"]: node for node in body["nodes"]}


def _links_by_pair(body: Mapping[str, Any]) -> dict[tuple[str, str], dict[str, Any]]:
    return {(link["source"], link["target"]): link for link in body["links"]}


def _only_node(body: Mapping[str, Any]) -> dict[str, Any]:
    assert len(body["nodes"]) == 1
    node: dict[str, Any] = body["nodes"][0]
    return node


# --- The application under test --------------------------------------------------


async def _app_error_response(_request: Request, error: AppError) -> JSONResponse:
    """Render an ``AppError`` as the uniform envelope at its status code, as ``app.main`` does."""
    return JSONResponse(
        status_code=error.status_code,
        content=error.envelope().model_dump(mode="json"),
    )


def _build_app(session: FakeSession) -> FastAPI:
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


def _bearer(role: str = "viewer") -> dict[str, str]:
    """Return the ``Authorization`` header carrying a live access token for ``role``."""
    token, _expires_in = create_access_token(user_id=USER_ID, role=role)
    return {"Authorization": f"Bearer {token}"}


# --- Fixtures --------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _clean_topology_state() -> Iterator[None]:
    """The topology cache is module state: clear it around every test so nothing leaks."""
    topology.reset_topology()
    yield
    topology.reset_topology()


@pytest.fixture(autouse=True)
def _process_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind the configuration the access-token helpers read to a stub, never the environment.

    ``app.security.jwt`` binds ``get_settings`` at import, so it is patched on that module
    too; the stub carries only the signing key every token in this suite is minted under.
    """
    stub = SimpleNamespace(jwt_secret=SECRET)
    monkeypatch.setattr(settings_module, "get_settings", lambda: stub)
    monkeypatch.setattr(jwt_module, "get_settings", lambda: stub)


# --- The router's mounting contract ----------------------------------------------


def test_the_module_exports_one_router_under_the_topology_prefix() -> None:
    """``app.main`` mounts ``router`` under ``/api/v1``, which is what serves the path."""
    assert routes_topology.__all__ == ["router"]
    assert routes_topology.router.prefix == "/topology"
    assert "topology" in routes_topology.router.tags


# --- The wire shape --------------------------------------------------------------


async def test_the_bare_request_answers_the_exact_wire_shape() -> None:
    """The body's keys, every node's keys and every link's keys are exactly the contract's."""
    _record_fleet()
    app = _build_app(_fleet_session())

    response = await _get(app, headers=_bearer())

    assert response.status_code == 200
    body = response.json()
    assert set(body) == RESPONSE_FIELDS
    assert body["stale"] is False
    assert body["nodes"] and body["links"]
    for node in body["nodes"]:
        assert set(node) == NODE_FIELDS
    for link in body["links"]:
        assert set(link) == LINK_FIELDS


async def test_a_host_node_carries_its_id_name_status_and_sorted_tcp_ports() -> None:
    """A host node is keyed on its ULID and exposes its listening TCP ports, UDP ignored."""
    _record_fleet()
    app = _build_app(_fleet_session())

    response = await _get(app, headers=_bearer())

    assert response.status_code == 200
    nodes = _nodes_by_id(response.json())
    assert sorted(nodes) == sorted([HOST_A, HOST_B, EXTERNAL_NODE_ID])
    assert nodes[HOST_A] == {
        "id": HOST_A,
        "kind": "host",
        "label": "sim-host-a",
        "status": "up",
        "ports": [6379, 8080],
        "stale": False,
    }
    assert nodes[HOST_B] == {
        "id": HOST_B,
        "kind": "host",
        "label": "sim-host-b",
        "status": "up",
        "ports": [8080],
        "stale": False,
    }


async def test_a_connection_to_another_host_is_one_edge_between_the_two_host_nodes() -> None:
    """Both ends report the held connection; the graph collapses them into one edge."""
    _record_fleet()
    app = _build_app(_fleet_session())

    response = await _get(app, headers=_bearer())

    assert response.status_code == 200
    links = _links_by_pair(response.json())
    assert links[(HOST_A, HOST_B)] == {
        "source": HOST_A,
        "target": HOST_B,
        "ports": [8080],
        "established_count": 1,
    }


async def test_an_unresolved_remote_address_becomes_an_external_leaf() -> None:
    """An address no host claims is a leaf with no host state, referenced by its edge."""
    _record_fleet()
    app = _build_app(_fleet_session())

    response = await _get(app, headers=_bearer())

    assert response.status_code == 200
    body = response.json()
    external = _nodes_by_id(body)[EXTERNAL_NODE_ID]
    assert external == {
        "id": EXTERNAL_NODE_ID,
        "kind": "external",
        "label": EXTERNAL_LABEL,
        "status": None,
        "ports": [],
        "stale": False,
    }
    assert _links_by_pair(body)[(HOST_A, EXTERNAL_NODE_ID)] == {
        "source": HOST_A,
        "target": EXTERNAL_NODE_ID,
        "ports": [EXTERNAL_PORT],
        "established_count": 1,
    }
    assert len(body["nodes"]) == 3
    assert len(body["links"]) == 2


# --- include_external ------------------------------------------------------------


@pytest.mark.parametrize("value", [pytest.param("false", id="false"), pytest.param("0", id="zero")])
async def test_include_external_false_drops_every_external_node_and_its_links(value: str) -> None:
    """The host nodes stay; every external leaf and every edge touching one goes."""
    _record_fleet()
    app = _build_app(_fleet_session())

    response = await _get(app, params={"include_external": value}, headers=_bearer())

    assert response.status_code == 200
    body = response.json()
    assert sorted(_nodes_by_id(body)) == sorted([HOST_A, HOST_B])
    assert all(node["kind"] == "host" for node in body["nodes"])
    assert _links_by_pair(body) == {
        (HOST_A, HOST_B): {
            "source": HOST_A,
            "target": HOST_B,
            "ports": [8080],
            "established_count": 1,
        }
    }


async def test_include_external_true_answers_the_bare_body_without_reading_hosts_again() -> None:
    """The explicit true equals the default, and a second request costs no hosts read."""
    _record_fleet()
    session = _fleet_session()
    app = _build_app(session)

    bare = await _get(app, headers=_bearer())
    explicit = await _get(app, params={"include_external": "true"}, headers=_bearer())

    assert bare.status_code == 200
    assert explicit.status_code == 200
    assert explicit.json() == bare.json()
    # One hosts select for the whole pair: the handler forwards to the service, which
    # serves its cached snapshot, and builds nothing of its own per request.
    assert len(session.executed) == 1


# --- generated_at ----------------------------------------------------------------


async def test_generated_at_is_an_aware_iso8601_instant() -> None:
    """``generated_at`` is the instant the snapshot was rebuilt, as an aware UTC value."""
    _record_fleet()
    app = _build_app(_fleet_session())

    response = await _get(app, headers=_bearer())

    assert response.status_code == 200
    generated_at = datetime.fromisoformat(response.json()["generated_at"])
    assert generated_at.tzinfo is not None
    assert generated_at.utcoffset() == timedelta(0)


# --- A host that stopped reporting ------------------------------------------------


async def test_a_host_that_stopped_reporting_keeps_its_ports_and_reads_stale() -> None:
    """Three missed report intervals mark the node stale without dropping its ports."""
    reported_at = _fresh() - STALE_REPORT_AGE
    inventory = _inventory(
        interfaces=[_interface("eth0", ["10.0.0.5/24"])],
        listeners=[_listener(8080, address="10.0.0.5")],
    )
    _record(HOST_A, inventory, host_name="sim-host-a", last_report_at=reported_at)
    session = FakeSession(
        rows=[_row(HOST_A, "sim-host-a", last_report_at=reported_at, report_interval_seconds=30)]
    )
    app = _build_app(session)

    response = await _get(app, headers=_bearer())

    assert response.status_code == 200
    body = response.json()
    assert body["stale"] is False
    assert _only_node(body) == {
        "id": HOST_A,
        "kind": "host",
        "label": "sim-host-a",
        "status": "up",
        "ports": [8080],
        "stale": True,
    }


async def test_a_host_marked_down_is_drawn_down_with_its_last_known_ports() -> None:
    """The liveness sweep's ``down`` status marks the node stale and keeps its ports."""
    _record_fleet()
    session = FakeSession(rows=[_row(HOST_A, "sim-host-a", status="down")])
    app = _build_app(session)

    response = await _get(app, headers=_bearer())

    assert response.status_code == 200
    node = _nodes_by_id(response.json())[HOST_A]
    assert node["status"] == "down"
    assert node["ports"] == [6379, 8080]
    assert node["stale"] is True


# --- An empty fleet and a failed rebuild -----------------------------------------


async def test_an_empty_fleet_answers_200_with_no_nodes_and_not_stale() -> None:
    """A fleet that has not reported yet is an answer, never an error."""
    app = _build_app(FakeSession())

    response = await _get(app, headers=_bearer())

    assert response.status_code == 200
    body = response.json()
    assert set(body) == RESPONSE_FIELDS
    assert (body["nodes"], body["links"], body["stale"]) == ([], [], False)


async def test_a_failed_rebuild_serves_the_previous_snapshot_marked_stale() -> None:
    """A refresh that cannot read the hosts keeps the graph and flags it stale."""
    _record_fleet()
    app = _build_app(_fleet_session())
    before = await _get(app, headers=_bearer())
    assert before.status_code == 200
    assert before.json()["stale"] is False

    await topology.refresh(FakeSession(failing=True))
    after = await _get(app, headers=_bearer())

    assert after.status_code == 200
    body = after.json()
    assert body["stale"] is True
    assert body["nodes"] == before.json()["nodes"]
    assert body["links"] == before.json()["links"]
    assert body["generated_at"] == before.json()["generated_at"]


async def test_a_cold_cache_with_an_unreadable_database_answers_the_empty_graph_stale() -> None:
    """Nothing was ever built and the rebuild failed: 200 with ``stale`` true, never a 500."""
    app = _build_app(FakeSession(failing=True))

    response = await _get(app, headers=_bearer())

    assert response.status_code == 200
    body = response.json()
    assert set(body) == RESPONSE_FIELDS
    assert (body["nodes"], body["links"], body["stale"]) == ([], [], True)


# --- Who may read it -------------------------------------------------------------


@pytest.mark.parametrize("role", ["viewer", "operator", "admin"])
async def test_every_dashboard_role_reaches_the_topology_read(role: str) -> None:
    """The route requires viewer+, so every role in the hierarchy is admitted."""
    _record_fleet()
    session = _fleet_session(role=role)
    app = _build_app(session)

    response = await _get(app, headers=_bearer(role))

    assert response.status_code == 200
    assert len(response.json()["nodes"]) == 3
    assert session.gets == [(User, USER_ID)]


MISSING_BEARER_HEADERS = [
    pytest.param(None, id="no-authorization-header"),
    pytest.param({}, id="empty-headers"),
    pytest.param({"Authorization": "Basic " + "viewer-credential"}, id="another-scheme"),
    pytest.param({"Authorization": "Bearer"}, id="scheme-without-credential"),
    pytest.param({"Authorization": "Bearer    "}, id="empty-credential"),
]


@pytest.mark.parametrize("headers", MISSING_BEARER_HEADERS)
async def test_a_request_without_a_bearer_token_is_refused_401(
    headers: dict[str, str] | None,
) -> None:
    """The real ``get_current_user`` refuses a caller presenting no bearer access token."""
    _record_fleet()
    session = _fleet_session()
    app = _build_app(session)

    response = await _get(app, headers=headers)

    assert response.status_code == 401
    assert response.json() == {
        "error": {
            "code": "unauthorized",
            "message": "a bearer access token is required",
            "details": {},
        }
    }
    assert session.gets == []
    assert session.executed == []


# --- The OpenAPI contract --------------------------------------------------------


def test_the_openapi_document_declares_the_path_and_its_one_query_parameter() -> None:
    """The path, its single method and its single query parameter are the published contract."""
    app = _build_app(FakeSession())

    document = app.openapi()

    assert TOPOLOGY_PATH in document["paths"]
    operation = document["paths"][TOPOLOGY_PATH]
    assert set(operation) == {"get"}
    parameters = operation["get"]["parameters"]
    assert [(parameter["name"], parameter["in"]) for parameter in parameters] == [
        ("include_external", "query")
    ]
    assert {"200", "401", "403"} <= set(operation["get"]["responses"])
