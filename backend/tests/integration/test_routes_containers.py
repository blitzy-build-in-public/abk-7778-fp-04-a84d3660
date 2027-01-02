"""Integration tests for ``app.api.routes_containers`` against a real PostgreSQL 17 instance.

What is asserted here is the wire contract of the four container routes plan 0.7.3
publishes: the inventory list, the lifecycle action, the NDJSON image-pull stream and the
container-log socket. The rows behind those answers are written and read through a real
database because the audit trail is the proof an action happened — an action's row is
flushed by ``app.services.actions`` and committed by the route, a refused id leaves a
``denied`` row behind, and a pull's or a log stream's row is opened, committed and later
completed by an ``UPDATE`` from a transaction of its own.

Five contracts shape the cases below:

* **Role enforcement is the dependency's.** A viewer reads the inventory and is refused
  ``403`` on the action, the pull and the socket; an operator performs all three; a
  request carrying no bearer token is ``401``; the socket refuses a ticket of another
  container, of a caller since demoted, or a missing ticket with the documented
  ``4401``/``4403`` close codes before a single host frame exists.
* **The container id is the service's gate.** A malformed id is ``400`` and a ``denied``
  row, an id that is not on *that* host is ``404`` and a ``denied`` row, and neither
  opens a host stream; a verb outside the three is a ``422`` the body model rejects.
* **The pull answers newline-delimited JSON.** Every line is one ``ImagePullFrame``, the
  stream ends with exactly one terminal ``done`` or ``error`` frame, a malformed
  reference is a ``400 validation_error`` recorded ``denied`` that never reaches the host,
  and an offline agent is a ``503`` with the uniform envelope.
* **The log socket frames what the host sent and says how it ended.** ``log`` frames for
  each line, one ``log`` frame carrying ``dropped`` and no ``line`` whenever the host
  stream's bounded queue discarded lines, one ``end`` frame with ``line: null`` and a
  ``reason``, then close ``1000``; an agent that goes away closes ``1001``; a browser
  ``close`` frame ends the stream and completes the audit row with the operator's own
  reason.
* **No pooled connection spans an agent round-trip.** The host lookup's read-only
  transaction is released before the handler asks the host's agent, so a container listing,
  a lifecycle action, an image pull and a terminal session each reach the fake registry
  holding no connection from the pool the request's own session draws on.

The harness is the shared one in ``tests/conftest.py``: the schema is the one the Alembic
migrations build and it is truncated around every test, the application is
``app.main.create_app`` driven through ``httpx.ASGITransport`` with the application's own
error envelope for both an ``AppError`` and a rejected body, the host comes from
``make_host``, the agent is the shared ``fake_registry`` at the control-channel boundary,
and the credentials are the shared bearer-header fixtures plus a refresh cookie minted by
the real login route. The socket is driven through ``run_ws_handler`` and
``FakeWebSocket``: the real ``stream_container_log`` coroutine runs on the test's own
event loop after its own ticket dependency has been resolved from the route object, so the
handshake, every outbound frame and the close code are the route's own.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
import sqlalchemy as sa
from fastapi import FastAPI
from fastapi.routing import APIWebSocketRoute
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from starlette.exceptions import WebSocketException

from app.agent_hub.protocol import Frame, FrameType
from app.api import deps as deps_module
from app.api import routes_containers
from app.api.deps import REFRESH_COOKIE_NAME
from app.db.models import Host, HostAction, User
from app.db.session import get_session
from app.schemas.common import AppError, ErrorCode
from app.security.ratelimit import HOST_ACTIONS_PER_USER, Limiter
from app.security.tickets import TicketResource, tickets
from app.services import actions, realtime
from tests.conftest import (
    TEST_USER_PASSWORD,
    FakeAgentRegistry,
    FakeStreamHandle,
    FakeWebSocket,
    assert_close_code,
    login,
    refresh_cookie,
    run_ws_handler,
)

pytestmark = pytest.mark.integration

HOST_NAME = "sim-host-a"
CONTAINER_A = "a3f0" * 16
CONTAINER_B = "b4e1" * 16
DIGEST = "sha256:" + "b" * 64

# The container one host lists, and the one a lifecycle verb answers with (plan 0.4.3).
_LISTED = {
    "id": CONTAINER_A,
    "name": "app",
    "image": "nginx:1.27",
    "state": "running",
    "status": "Up 3 hours",
    "ports": [{"private_port": 80, "public_port": 8080, "type": "tcp", "ip": "127.0.0.1"}],
    "labels": {"fleetview.host": HOST_NAME},
}
_STOPPED = {
    "id": CONTAINER_A,
    "name": "app",
    "image": "nginx:1.27",
    "state": "exited",
    "status": "Exited (0) 2 seconds ago",
}

# --------------------------------------------------------------------- agent-side doubles


@dataclass(frozen=True, slots=True)
class _Gap:
    """A scripted queue overflow: ``dropped`` lines were discarded before the next item.

    A real :class:`app.agent_hub.registry.StreamHandle` counts every frame its bounded
    queue dropped while the consumer was not draining, so the count has grown by the time
    the next frame ``recv`` returns — or by the time it returns ``None`` at the stream's
    end.
    """

    dropped: int


class _ScriptedStream:
    """The script one conftest ``FakeStreamHandle`` hands over, in the shapes a queue has.

    ``app.services.actions`` holds the shared fake's handle and the route reads it the way
    it reads a real :class:`app.agent_hub.registry.StreamHandle`. The shared handle hands
    over its scripted frames and then ends the stream; this adds the three shapes a
    bounded queue also produces and the shared double does not script — the handle's
    ``dropped`` count growing *between* two frames, which is what places the ``dropped``
    notice ahead of the frame that follows the gap; a stream that stays open until the
    case closes it; and a failure the handle raises that is not the agent's
    ``stream.error`` (a connection that went away raises ``agent_offline``).
    """

    def __init__(self, handle: FakeStreamHandle, items: Sequence[Any], *, quiet: bool) -> None:
        self._handle = handle
        self._aclose = handle.aclose
        self._items = list(items)
        self._quiet = quiet
        self._closed = asyncio.Event()
        handle.recv = self.recv  # type: ignore[method-assign]
        handle.aclose = self.aclose  # type: ignore[method-assign]

    async def recv(self) -> Any:
        """Return the next scripted item, applying a gap's drops when it is reached."""
        while self._items:
            item = self._items.pop(0)
            if isinstance(item, _Gap):
                self._handle.dropped += item.dropped
                continue
            if isinstance(item, BaseException):
                raise item
            return item
        if self._quiet:
            await self._closed.wait()
        return None

    async def aclose(self, *, notify_agent: bool = True) -> None:
        """Close the shared handle and wake a reader a held-open stream left waiting."""
        await self._aclose(notify_agent=notify_agent)
        self._closed.set()


def _script_log_stream(fake_registry: FakeAgentRegistry, *items: Any, quiet: bool = False) -> None:
    """Script the next ``docker.logs`` stream with :class:`_ScriptedStream`'s shapes.

    The shared fake still builds the handle and records the ``stream.open`` frame it was
    given; only what the handle hands over is replaced.
    """
    fake_registry.script_stream("docker.logs", [])
    original = fake_registry.open_stream

    def _open(host_id: str, frame: Any) -> Any:
        handle = original(host_id, frame)
        _ScriptedStream(handle, items, quiet=quiet)
        return handle

    fake_registry.open_stream = _open  # type: ignore[method-assign]


def _offline(host_id: str) -> AppError:
    """The failure the registry raises when a host has no control channel."""
    return AppError(
        code=ErrorCode.agent_offline,
        message="agent offline",
        status_code=503,
        details={"host_id": host_id},
    )


def _stream_data(payload: dict[str, Any], *, seq: int = 1) -> Frame:
    """Return one stream-data frame carrying ``payload``."""
    return Frame(type=FrameType.STREAM_DATA, stream_id="stream-1", seq=seq, payload=payload)


# ----------------------------------------------------------------------------- harness


@dataclass
class _Database:
    """The rows every test acts through, plus the shared session that holds them."""

    session: AsyncSession
    host_id: str
    operator_id: int
    viewer_id: int


def _envelope_violations(response: httpx.Response) -> tuple[str, dict[str, Any]]:
    """Return the ``code`` and ``details`` of the uniform error envelope on ``response``."""
    body: dict[str, Any] = response.json()
    error: dict[str, Any] = body["error"]
    return str(error["code"]), dict(error.get("details") or {})


async def _audit_rows(db: AsyncSession) -> list[HostAction]:
    """Return every ``host_actions`` row, oldest first."""
    result = await db.execute(sa.select(HostAction).order_by(HostAction.id))
    return list(result.scalars())


def _frames(registry: FakeAgentRegistry) -> list[Frame]:
    """Return every frame the fake recorded, in the order the service sent them."""
    return [frame for _, frame in registry.sent]


def _ops(registry: FakeAgentRegistry) -> list[Any]:
    """Return the operation each frame the service sent names, in order."""
    return [frame.payload.get("op") for frame in _frames(registry)]


def _opened_streams(registry: FakeAgentRegistry) -> list[Frame]:
    """Return the ``stream.open`` frames the service sent, in order."""
    return [frame for frame in _frames(registry) if frame.type is FrameType.STREAM_OPEN]


# ------------------------------------------------------------------- the browser socket

_LOGS_ROUTE_PATH = "/hosts/{id}/containers/{cid}/logs"


def _log_route() -> APIWebSocketRoute:
    """Return the container-log socket route the router publishes."""
    for route in routes_containers.router.routes:
        if isinstance(route, APIWebSocketRoute) and route.path == _LOGS_ROUTE_PATH:
            return route
    raise AssertionError(f"routes_containers publishes no socket at {_LOGS_ROUTE_PATH}")


def _ticket_gate(route: APIWebSocketRoute) -> Callable[..., Any]:
    """Return the ticket dependency the container-log route itself declares.

    Read off the route rather than built here: the resource, the parameter digest over
    the path and the ``operator`` role re-check are the route's own declaration, so a
    route that stopped declaring one would make this module fail instead of quietly
    testing a gate the product no longer applies.
    """
    dependencies = [dep.call for dep in route.dependant.dependencies if dep.call]
    assert len(dependencies) == 1, f"expected one socket dependency, got {dependencies}"
    return dependencies[0]


def _log_socket(
    fake_websocket: Callable[..., FakeWebSocket],
    *,
    host_id: str,
    container_id: str,
    cookie: str | None,
    ticket: str | None = None,
    tail: int = 200,
    follow: bool = True,
    inbound: Sequence[Any] = (),
) -> FakeWebSocket:
    """Return the doubled browser socket of one container-log stream.

    The refresh cookie is what identifies the signed-in operator while the single-use
    ticket proves which surface they may open (plan 0.4.5, ``app.api.deps._socket_user``);
    the path is the one the ticket's parameter digest is computed over, and it is the
    full path the browser addresses.
    """
    route_path = _LOGS_ROUTE_PATH.format(id=host_id, cid=container_id)
    query: dict[str, str] = {"tail": str(tail), "follow": "true" if follow else "false"}
    if ticket is not None:
        query["ticket"] = ticket
    headers = {} if cookie is None else {"cookie": f"{REFRESH_COOKIE_NAME}={cookie}"}
    websocket = fake_websocket(
        query=query,
        headers=headers,
        inbound=list(inbound),
        path=f"/api/v1{route_path}",
        hold_open=True,
    )
    websocket.path_params = {"id": host_id, "cid": container_id}
    return websocket


async def _drive_log_socket(
    websocket: FakeWebSocket,
    *,
    host_id: str,
    container_id: str,
    tail: int = 200,
    follow: bool = True,
) -> None:
    """Consume the socket's ticket through the route's own gate, then run the route.

    ``WS /hosts/{id}/containers/{cid}/logs`` declares one dependency — the ticket gate of
    ``app.api.deps.ticket_dependency`` — and FastAPI resolves it before the handler runs.
    Awaiting the route's coroutine directly would skip it, so it is resolved here from the
    route object itself. A refusal is a ``WebSocketException`` carrying the documented
    close code, which is what Starlette's exception middleware turns into the close frame
    the browser reads; the same conversion is made here, so a test asserts the close code
    the browser would see rather than an exception type.
    """
    route = _log_route()
    try:
        ticket = await _ticket_gate(route)(websocket)
    except WebSocketException as refusal:
        await websocket.close(code=refusal.code, reason=refusal.reason)
        return
    await run_ws_handler(
        route.endpoint,
        websocket,
        id=host_id,
        cid=container_id,
        _ticket=ticket,
        tail=tail,
        follow=follow,
    )


# ---------------------------------------------------------------------------- fixtures


@pytest.fixture(autouse=True)
def _module_state() -> Iterator[None]:
    """Forget the cached container listings and open terminal sessions around each test."""
    actions.reset_actions_state()
    yield
    actions.reset_actions_state()


@pytest.fixture
async def database(
    db_session: AsyncSession,
    make_host: Callable[..., Any],
    users: Any,
) -> _Database:
    """The shared session over the migrated schema, with the monitored host and its users."""
    host, _token = await make_host(name=HOST_NAME)
    operator = await users.operator()
    viewer = await users.viewer()
    return _Database(
        session=db_session,
        host_id=host.id,
        operator_id=int(operator.id),
        viewer_id=int(viewer.id),
    )


@pytest.fixture
def registry(fake_registry: FakeAgentRegistry, database: _Database) -> FakeAgentRegistry:
    """The shared fake agent registry with the host's channel open and its listing scripted.

    Every container path confirms the container against the host's own listing before it
    acts (plan 0.4.3), so one host listing the one running container is the ordinary
    answer; a case whose host answers differently scripts its own answer after this one.
    """
    fake_registry.register(database.host_id)
    fake_registry.expect("docker.list", {"containers": [_LISTED]})
    return fake_registry


@pytest.fixture
async def operator_cookie(client: httpx.AsyncClient, users: Any) -> str:
    """A live refresh cookie for the operator account, as the browser socket carries it.

    Minted by the real login route, so the ``sessions`` row the socket's cookie lookup
    reads is the one the product wrote.
    """
    operator = await users.operator()
    signed_in = await login(client, operator.email, TEST_USER_PASSWORD)
    assert signed_in.status_code == 200, signed_in.text
    cookie = refresh_cookie(signed_in)
    client.cookies.clear()
    assert cookie is not None, "login must set the refresh cookie"
    return cookie


@pytest.fixture
async def published(
    database: _Database,
) -> Callable[[], list[tuple[str, str, dict[str, Any]]]]:
    """Return a reader for the realtime envelopes the routes publish on the host's topic."""
    hub = realtime.hub
    hub.mark_host_known(database.host_id)
    subscriber = hub.register(object(), database.operator_id, "operator", now=datetime.now(UTC))
    topic = f"host:{database.host_id}"
    assert await hub.subscribe(subscriber, [topic]) == [topic]

    def _drain() -> list[tuple[str, str, dict[str, Any]]]:
        return [
            (envelope.topic, envelope.type, dict(envelope.data)) for envelope in subscriber.drain()
        ]

    return _drain


# --------------------------------------------------------------------------- the inventory


async def test_a_viewer_reads_the_hosts_container_inventory(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    viewer_headers: dict[str, str],
) -> None:
    """The inventory is the host's own answer, shaped as the published container contract."""
    response = await client.request(
        "GET",
        f"/api/v1/hosts/{database.host_id}/containers",
        headers=viewer_headers,
    )

    assert response.status_code == 200
    body = response.json()
    assert body == [_LISTED]
    # The default listing asks the host for stopped containers too (plan 0.1.2).
    assert _frames(registry)[0].payload == {"op": "docker.list", "all": True}
    # A listing is read-only: no audit row is written (plan 0.4.3).
    assert await _audit_rows(database.session) == []


async def test_the_all_query_param_asks_the_host_for_running_containers_only(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    viewer_headers: dict[str, str],
) -> None:
    response = await client.request(
        "GET",
        f"/api/v1/hosts/{database.host_id}/containers?all=false",
        headers=viewer_headers,
    )

    assert response.status_code == 200
    assert _frames(registry)[0].payload == {"op": "docker.list", "all": False}


async def test_an_unknown_host_is_404_and_names_no_agent_frame(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    viewer_headers: dict[str, str],
) -> None:

    response = await client.request(
        "GET",
        "/api/v1/hosts/01BX5ZZKBKACTAV9WEVGEMMVRZ/containers",
        headers=viewer_headers,
    )

    assert response.status_code == 404
    code, details = _envelope_violations(response)
    assert code == "not_found"
    assert details == {"host_id": "01BX5ZZKBKACTAV9WEVGEMMVRZ"}
    assert _ops(registry) == []


async def test_a_malformed_host_id_is_422_invalid_host_id_and_names_no_agent_frame(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    viewer_headers: dict[str, str],
) -> None:
    """A path id that is not a ULID answers ``422 invalid_host_id`` before any host frame.

    One malformed identifier has one validation semantic on every route (plan 0.7.2): this
    is the same refusal a malformed ``host_ids`` selection gives, with the fixed message and
    no echo of the rejected text, and the host's agent is never asked.
    """
    malformed = "not-an-ulid"

    response = await client.request(
        "GET",
        f"/api/v1/hosts/{malformed}/containers",
        headers=viewer_headers,
    )

    assert response.status_code == 422
    code, details = _envelope_violations(response)
    assert code == "invalid_host_id"
    assert details == {}
    assert response.json()["error"]["message"] == "host_id must be a 26-character uppercase ULID"
    assert malformed not in response.text
    assert _ops(registry) == []


async def test_an_offline_agent_answers_503_rather_than_an_empty_inventory(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    viewer_headers: dict[str, str],
) -> None:
    registry.expect_offline(database.host_id)

    response = await client.request(
        "GET",
        f"/api/v1/hosts/{database.host_id}/containers",
        headers=viewer_headers,
    )

    assert response.status_code == 503
    assert _envelope_violations(response)[0] == "agent_offline"


async def test_a_host_whose_runtime_is_unavailable_says_so(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    viewer_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The runtime's own refusal reaches the browser as the uniform envelope it answered."""

    async def _runtime_unavailable(*_args: object, **_kwargs: object) -> object:
        raise AppError(
            code=ErrorCode.runtime_unavailable,
            message="the container runtime is unavailable",
            status_code=503,
        )

    monkeypatch.setattr(registry, "request", _runtime_unavailable)

    response = await client.request(
        "GET",
        f"/api/v1/hosts/{database.host_id}/containers",
        headers=viewer_headers,
    )

    assert response.status_code == 503
    assert _envelope_violations(response)[0] == "runtime_unavailable"


async def test_the_inventory_requires_authentication(
    client: httpx.AsyncClient, database: _Database
) -> None:

    response = await client.request("GET", f"/api/v1/hosts/{database.host_id}/containers")

    assert response.status_code == 401
    assert _envelope_violations(response)[0] == "unauthorized"


# ----------------------------------------------------------------------- lifecycle actions


def _logged(caplog: pytest.LogCaptureFixture, message: str) -> list[logging.LogRecord]:
    """Return the router's captured records whose message is exactly ``message``."""
    return [record for record in caplog.records if record.getMessage() == message]


async def test_an_operator_stops_a_container_and_its_audit_row_is_committed(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    operator_headers: dict[str, str],
    published: Callable[[], list[tuple[str, str, dict[str, Any]]]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """One action answers the new state, commits its row, pushes the result and logs it."""
    registry.expect("docker.stop", {"container": _STOPPED})

    with caplog.at_level(logging.INFO, logger="app.api.routes_containers"):
        response = await client.request(
            "POST",
            f"/api/v1/hosts/{database.host_id}/containers/{CONTAINER_A}/actions",
            json={"action": "stop"},
            headers=operator_headers,
        )

    assert response.status_code == 200
    body = response.json()
    assert body["container"]["id"] == CONTAINER_A
    assert body["container"]["state"] == "exited"
    assert isinstance(body["audit_id"], int) and body["audit_id"] > 0

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    row = rows[0]
    assert row.id == body["audit_id"]
    assert row.action == "container.stop"
    assert row.result == "ok"
    assert row.duration_ms is not None
    assert row.user_id == database.operator_id
    assert row.host_id == database.host_id
    assert f"container_id={CONTAINER_A}" in (row.args_summary or "")

    assert _ops(registry) == ["docker.list", "docker.stop"]
    assert published() == [
        (
            f"host:{database.host_id}",
            "action.result",
            {
                "host_id": database.host_id,
                "action": "container.stop",
                "audit_id": body["audit_id"],
                "result": "ok",
            },
        )
    ]

    answered = _logged(caplog, "container action answered")
    assert len(answered) == 1
    assert getattr(answered[0], "host_id", None) == database.host_id
    assert getattr(answered[0], "action", None) == "stop"
    assert getattr(answered[0], "audit_id", None) == body["audit_id"]


async def test_a_viewer_is_refused_the_container_action(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    viewer_headers: dict[str, str],
) -> None:

    response = await client.request(
        "POST",
        f"/api/v1/hosts/{database.host_id}/containers/{CONTAINER_A}/actions",
        json={"action": "stop"},
        headers=viewer_headers,
    )

    assert response.status_code == 403
    assert _envelope_violations(response)[0] == "forbidden"
    assert _ops(registry) == []
    assert await _audit_rows(database.session) == []


async def test_a_verb_outside_the_three_is_422_and_reaches_no_host(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    operator_headers: dict[str, str],
) -> None:

    response = await client.request(
        "POST",
        f"/api/v1/hosts/{database.host_id}/containers/{CONTAINER_A}/actions",
        json={"action": "exec"},
        headers=operator_headers,
    )

    assert response.status_code == 422
    code, details = _envelope_violations(response)
    assert code == "validation_error"
    assert "action" in details["fields"]
    assert _ops(registry) == []
    assert await _audit_rows(database.session) == []


async def test_a_malformed_container_id_is_audited_denied_before_any_frame(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    operator_headers: dict[str, str],
) -> None:

    response = await client.request(
        "POST",
        f"/api/v1/hosts/{database.host_id}/containers/not-a-container-id/actions",
        json={"action": "stop"},
        headers=operator_headers,
    )

    assert response.status_code == 400
    assert _envelope_violations(response)[0] == "validation_error"
    assert _ops(registry) == []

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    assert rows[0].result == "denied"
    assert rows[0].error == "invalid_container_id"
    assert rows[0].action == "container.stop"


async def test_a_container_that_is_not_on_the_host_is_404_and_audited_denied(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    operator_headers: dict[str, str],
) -> None:
    response = await client.request(
        "POST",
        f"/api/v1/hosts/{database.host_id}/containers/{CONTAINER_B}/actions",
        json={"action": "restart"},
        headers=operator_headers,
    )

    assert response.status_code == 404
    code, details = _envelope_violations(response)
    assert code == "not_found"
    assert details == {"host_id": database.host_id}
    # The listing was read to confirm the id, and no verb frame was sent.
    assert _ops(registry) == ["docker.list"]

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    assert rows[0].result == "denied"
    assert rows[0].error == "container_not_on_host"


async def test_an_offline_agent_on_an_action_is_503_and_audited_error(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    operator_headers: dict[str, str],
) -> None:
    registry.expect_offline(database.host_id)

    response = await client.request(
        "POST",
        f"/api/v1/hosts/{database.host_id}/containers/{CONTAINER_A}/actions",
        json={"action": "start"},
        headers=operator_headers,
    )

    assert response.status_code == 503
    assert _envelope_violations(response)[0] == "agent_offline"
    rows = await _audit_rows(database.session)
    assert [row.result for row in rows] == ["error"]


async def test_the_action_rate_limit_answers_429_with_retry_after(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    operator_headers: dict[str, str],
    clock: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Thirty host actions a minute per user (plan 0.7.3); the thirty-first is refused.

    Both clocks the answer depends on are pinned, the seam the other limit tests in this
    suite use. The limiter refills continuously — half a token a second for this budget — so
    a burst of thirty requests that takes two seconds over HTTP refills a token as it runs
    and would admit the thirty-first; pinning its clock leaves only the count to decide the
    answer. The action service's UTC clock stamps the five-second container-listing cache,
    so pinning it keeps the one scripted ``docker.list`` fresh for the whole loop instead of
    letting a slow host expire the cache mid-test and send an unscheduled listing.
    """
    monkeypatch.setattr(deps_module, "limiter", Limiter(clock=lambda: 1_000.0))
    monkeypatch.setattr(
        actions, "_now", lambda moment=None: clock.now if moment is None else moment
    )
    for _ in range(HOST_ACTIONS_PER_USER[0]):
        registry.expect("docker.start", {"container": _LISTED})
    headers = operator_headers
    path = f"/api/v1/hosts/{database.host_id}/containers/{CONTAINER_A}/actions"

    for _ in range(HOST_ACTIONS_PER_USER[0]):
        allowed = await client.request("POST", path, json={"action": "start"}, headers=headers)
        assert allowed.status_code == 200

    refused = await client.request("POST", path, json={"action": "start"}, headers=headers)

    assert refused.status_code == 429
    code, details = _envelope_violations(refused)
    assert code == "rate_limited"
    assert int(refused.headers["Retry-After"]) >= 1
    assert details["retry_after"] >= 1


# ------------------------------------------------------------------------- the image pull


def _ndjson_frames(response: httpx.Response) -> list[dict[str, Any]]:
    """Return the frames of an NDJSON body, one per line."""
    body = response.text
    assert body.endswith("\n"), "an NDJSON body ends every frame with a newline"
    return [json.loads(line) for line in body.splitlines() if line.strip()]


async def test_an_operator_pulls_an_image_and_reads_ndjson_progress_frames(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    operator_headers: dict[str, str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Progress frames then one terminal ``done``, and the audit row completed with the digest."""
    registry.script_stream(
        "docker.pull",
        [
            {"id": "layer-1", "status": "Pulling fs layer"},
            {"id": "layer-1", "status": "Downloading", "progress": "[==>  ]"},
            {"digest": DIGEST},
        ],
    )

    with caplog.at_level(logging.INFO, logger="app.api.routes_containers"):
        response = await client.request(
            "POST",
            f"/api/v1/hosts/{database.host_id}/images/pull",
            json={"reference": "nginx:1.27"},
            headers=operator_headers,
        )

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/x-ndjson")
    assert _ndjson_frames(response) == [
        {"type": "progress", "id": "layer-1", "status": "Pulling fs layer"},
        {"type": "progress", "id": "layer-1", "status": "Downloading", "progress": "[==>  ]"},
        {"type": "done", "digest": DIGEST},
    ]
    opened = _opened_streams(registry)
    assert len(opened) == 1
    assert opened[0].payload == {"op": "docker.pull", "reference": "nginx:1.27"}

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    row = rows[0]
    assert row.action == "image.pull"
    assert row.result == "ok"
    assert row.duration_ms is not None
    assert row.user_id == database.operator_id
    assert "reference=nginx:1.27" in (row.args_summary or "")
    # The summary caps each rendered value at 64 characters, so the digest is abbreviated.
    assert "digest=sha256:" in (row.args_summary or "")

    records = _logged(caplog, "image pull stream opened")
    assert len(records) == 1
    assert getattr(records[0], "host_id", None) == database.host_id
    assert getattr(records[0], "audit_id", None) == row.id


async def test_a_pull_that_fails_mid_stream_ends_with_one_error_frame(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    operator_headers: dict[str, str],
) -> None:
    registry.script_stream(
        "docker.pull",
        [{"id": "layer-1", "status": "Pulling fs layer"}],
        error="daemon refused the pull: manifest unknown",
    )

    response = await client.request(
        "POST",
        f"/api/v1/hosts/{database.host_id}/images/pull",
        json={"reference": "nginx:1.27"},
        headers=operator_headers,
    )

    assert response.status_code == 200
    frames = _ndjson_frames(response)
    assert frames[0] == {"type": "progress", "id": "layer-1", "status": "Pulling fs layer"}
    assert frames[-1]["type"] == "error"
    assert "manifest unknown" in frames[-1]["error"]
    # Exactly one terminal frame: nothing follows the error frame.
    assert [frame["type"] for frame in frames] == ["progress", "error"]

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    assert rows[0].result == "error"
    assert rows[0].duration_ms is not None
    assert "manifest unknown" in (rows[0].error or "")


async def test_a_malformed_image_reference_is_refused_audited_denied_and_never_reaches_the_host(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    operator_headers: dict[str, str],
) -> None:
    """The grammar gate is the pull service's, so the refusal leaves a ``denied`` row.

    docs/api.md: a malformed reference is refused with ``validation_error`` and the action
    is audited ``denied`` before any frame is sent; AAP 0.10.2 feature 3's negative case
    requires an image reference carrying shell text to be rejected *and* audited denied.
    A validator on ``ImagePullRequest`` would refuse it inside request validation, where
    no audit row can be written.
    """

    response = await client.request(
        "POST",
        f"/api/v1/hosts/{database.host_id}/images/pull",
        json={"reference": "nginx; rm -rf /"},
        headers=operator_headers,
    )

    assert response.status_code == 400
    code, details = _envelope_violations(response)
    assert code == "validation_error"
    assert details == {}
    # The rejected text is never echoed back (plan 0.14.1, the allowlist rule).
    assert "rm -rf" not in response.text
    assert _opened_streams(registry) == []

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    assert rows[0].action == "image.pull"
    assert rows[0].result == "denied"
    assert rows[0].error == "invalid_image_reference"
    assert rows[0].user_id == database.operator_id
    assert rows[0].host_id == database.host_id
    assert rows[0].duration_ms == 0
    assert "reference=nginx" in (rows[0].args_summary or "")


async def test_a_pull_body_naming_no_reference_is_422_and_audits_nothing(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    operator_headers: dict[str, str],
) -> None:
    """A body with no reference is not a pull attempt: request validation refuses it.

    Only a reference the operator actually sent reaches the grammar gate, so the two
    shape failures — no ``reference`` member, or a member that is not a string — are the
    ``422`` the uniform envelope renders with the offending field named.
    """

    for payload in ({}, {"reference": 7}):
        response = await client.request(
            "POST",
            f"/api/v1/hosts/{database.host_id}/images/pull",
            json=payload,
            headers=operator_headers,
        )

        assert response.status_code == 422
        code, details = _envelope_violations(response)
        assert code == "validation_error"
        assert "reference" in details["fields"]

    assert _opened_streams(registry) == []
    assert await _audit_rows(database.session) == []


async def test_a_viewer_is_refused_the_pull(
    client: httpx.AsyncClient,
    database: _Database,
    viewer_headers: dict[str, str],
) -> None:

    response = await client.request(
        "POST",
        f"/api/v1/hosts/{database.host_id}/images/pull",
        json={"reference": "nginx:1.27"},
        headers=viewer_headers,
    )

    assert response.status_code == 403
    assert _envelope_violations(response)[0] == "forbidden"


async def test_a_pull_on_an_offline_agent_is_503_and_audited_error(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    operator_headers: dict[str, str],
) -> None:
    registry.expect_offline(database.host_id)

    response = await client.request(
        "POST",
        f"/api/v1/hosts/{database.host_id}/images/pull",
        json={"reference": "nginx:1.27"},
        headers=operator_headers,
    )

    assert response.status_code == 503
    assert _envelope_violations(response)[0] == "agent_offline"
    rows = await _audit_rows(database.session)
    assert [row.result for row in rows] == ["error"]


# ------------------------------------------------------------------ the container-log socket


async def _mint_container_ticket(
    database: _Database, container_id: str, *, role: str = "operator"
) -> str:
    """Mint a single-use ``containers`` ticket bound to the host and the container."""
    ticket = await tickets.mint(
        database.operator_id,
        TicketResource.containers,
        role=role,
        params={"host_id": database.host_id, "container_id": container_id},
    )
    return ticket.value


#: How many event-loop turns a wait in this module may take before a test fails. Every state
#: these waits observe is produced in this process on this loop: the ticket gate validates the
#: ticket against PostgreSQL and the log socket's own handler then accepts the handshake and
#: drains the host stream, all from coroutines the test's own loop drives. Turns of the loop,
#: not seconds of the host's clock, are therefore what a wait is bounded by — a loaded or
#: descheduled host can spend an arbitrary amount of wall-clock time inside one turn while the
#: socket is behaving, so a bound on the clock would fail there while the socket was correct.
#: A turn bound still fails rather than hangs, because every turn hands control back to the
#: loop and the turns are counted: a state that can never be reached is reported after
#: ``_WAIT_TURNS`` turns instead of spinning forever.
_WAIT_TURNS = 10_000

#: The turns a wait spends on a bare yield before each turn costs real time instead. The first
#: turns are the common case: a state the loop itself produces — the accept, the frames the
#: pump writes — is there within a turn or two, so a bare yield reaches it at no cost. The
#: ticket gate is the exception: it reads the ticket's row through PostgreSQL, so the accept
#: arrives when that round trip answers, however many turns the loop takes meanwhile. From
#: ``_SPIN_TURNS`` on, each turn waits ``_TURN_DELAY``, which gives that round trip up to
#: ``(_WAIT_TURNS - _SPIN_TURNS) * _TURN_DELAY`` seconds of real time to answer while leaving
#: the bound on turns.
_SPIN_TURNS = 32
_TURN_DELAY = 0.005


async def _wait_for(predicate: Callable[[], bool], *, what: str) -> None:
    """Yield event-loop turns until ``predicate`` holds, failing past the turn bound.

    The bound is turns of the event loop rather than seconds of the host's clock, because
    everything these waits observe is produced by the socket handler this test started on its
    own loop: the ticket dependency's PostgreSQL round trip, the handshake it then accepts and
    the frames the pump writes. A loaded or descheduled host can stretch the wall clock between
    two turns without the socket doing anything wrong, and a wait that gave up on the clock
    would fail there while the socket was correct. Yielding a turn is also what lets the
    ticket's round trip answer, so from :data:`_SPIN_TURNS` on each turn waits
    :data:`_TURN_DELAY`. A predicate that can never hold still fails instead of hanging,
    because every turn hands control back to the loop and the turns are counted, and the
    failure names the outcome the wait was for.
    """
    for turn in range(_WAIT_TURNS):
        if predicate():
            return
        await asyncio.sleep(0 if turn < _SPIN_TURNS else _TURN_DELAY)
    raise AssertionError(f"{what} was not reached within {_WAIT_TURNS} event-loop turns")


async def test_a_minted_ticket_relays_log_frames_and_ends_with_an_end_frame(
    database: _Database,
    registry: FakeAgentRegistry,
    operator_cookie: str,
    fake_websocket: Callable[..., FakeWebSocket],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Each host line becomes one ``log`` frame, then one ``end`` frame and close ``1000``."""
    registry.script_stream("docker.logs", [{"line": "GET / 200"}, {"line": ""}])
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    websocket = _log_socket(
        fake_websocket,
        host_id=database.host_id,
        container_id=CONTAINER_A,
        cookie=operator_cookie,
        ticket=ticket,
        tail=50,
    )

    with caplog.at_level(logging.INFO, logger="app.api.routes_containers"):
        await _drive_log_socket(
            websocket, host_id=database.host_id, container_id=CONTAINER_A, tail=50
        )

    assert websocket.accepted is True
    assert websocket.sent == [
        {"type": "log", "line": "GET / 200"},
        {"type": "log", "line": ""},
        {"type": "end", "line": None, "reason": "stream_ended"},
    ]
    assert_close_code(websocket, 1000)
    opened = _opened_streams(registry)
    assert len(opened) == 1
    assert opened[0].payload == {
        "op": "docker.logs",
        "container_id": CONTAINER_A,
        "tail": 50,
        "follow": True,
    }

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    row = rows[0]
    assert row.action == "container.logs"
    assert row.result == "ok"
    assert row.duration_ms is not None
    assert row.user_id == database.operator_id
    assert f"container_id={CONTAINER_A}" in (row.args_summary or "")
    assert "reason=stream_ended" in (row.args_summary or "")

    ended = _logged(caplog, "container log stream ended")
    assert len(ended) == 1
    assert getattr(ended[0], "host_id", None) == database.host_id
    assert getattr(ended[0], "container_id", None) == CONTAINER_A
    assert getattr(ended[0], "reason", None) == "stream_ended"
    assert getattr(ended[0], "audit_id", None) == row.id


async def test_a_missing_ticket_is_refused_with_4401(
    database: _Database,
    registry: FakeAgentRegistry,
    operator_cookie: str,
    fake_websocket: Callable[..., FakeWebSocket],
) -> None:
    websocket = _log_socket(
        fake_websocket,
        host_id=database.host_id,
        container_id=CONTAINER_A,
        cookie=operator_cookie,
    )

    await _drive_log_socket(websocket, host_id=database.host_id, container_id=CONTAINER_A)

    assert_close_code(websocket, 4401)
    assert _opened_streams(registry) == []
    assert await _audit_rows(database.session) == []


async def test_a_ticket_minted_for_another_container_is_refused_with_4403(
    database: _Database,
    registry: FakeAgentRegistry,
    operator_cookie: str,
    fake_websocket: Callable[..., FakeWebSocket],
) -> None:
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    websocket = _log_socket(
        fake_websocket,
        host_id=database.host_id,
        container_id=CONTAINER_B,
        cookie=operator_cookie,
        ticket=ticket,
    )

    await _drive_log_socket(websocket, host_id=database.host_id, container_id=CONTAINER_B)

    assert_close_code(websocket, 4403)
    assert _opened_streams(registry) == []
    assert await _audit_rows(database.session) == []


async def test_a_caller_demoted_below_operator_is_refused_with_4403(
    database: _Database,
    registry: FakeAgentRegistry,
    operator_cookie: str,
    fake_websocket: Callable[..., FakeWebSocket],
) -> None:
    """The role is re-checked at connect against the row, not trusted from the mint."""
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    operator = await database.session.get(User, database.operator_id)
    assert operator is not None
    operator.role = "viewer"
    await database.session.commit()
    websocket = _log_socket(
        fake_websocket,
        host_id=database.host_id,
        container_id=CONTAINER_A,
        cookie=operator_cookie,
        ticket=ticket,
    )

    await _drive_log_socket(websocket, host_id=database.host_id, container_id=CONTAINER_A)

    assert_close_code(websocket, 4403)
    assert _opened_streams(registry) == []


async def test_a_container_that_is_not_on_the_host_ends_the_stream_with_a_reason(
    database: _Database,
    registry: FakeAgentRegistry,
    operator_cookie: str,
    fake_websocket: Callable[..., FakeWebSocket],
) -> None:
    ticket = await _mint_container_ticket(database, CONTAINER_B)
    websocket = _log_socket(
        fake_websocket,
        host_id=database.host_id,
        container_id=CONTAINER_B,
        cookie=operator_cookie,
        ticket=ticket,
    )

    await _drive_log_socket(websocket, host_id=database.host_id, container_id=CONTAINER_B)

    assert websocket.sent == [{"type": "end", "line": None, "reason": "container_not_found"}]
    assert_close_code(websocket, 1000)
    assert _opened_streams(registry) == []
    rows = await _audit_rows(database.session)
    assert [row.result for row in rows] == ["denied"]


async def test_a_malformed_container_id_cannot_hold_a_valid_ticket(
    database: _Database,
    registry: FakeAgentRegistry,
    operator_cookie: str,
    fake_websocket: Callable[..., FakeWebSocket],
) -> None:
    """A ticket bound to the container it was minted for cannot open another path."""
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    websocket = _log_socket(
        fake_websocket,
        host_id=database.host_id,
        container_id="not-hex",
        cookie=operator_cookie,
        ticket=ticket,
    )

    await _drive_log_socket(websocket, host_id=database.host_id, container_id="not-hex")

    assert_close_code(websocket, 4403)
    assert _opened_streams(registry) == []
    assert await _audit_rows(database.session) == []


async def test_the_browser_close_frame_ends_the_stream_and_completes_the_row(
    database: _Database,
    registry: FakeAgentRegistry,
    operator_cookie: str,
    fake_websocket: Callable[..., FakeWebSocket],
) -> None:
    """The operator's ``close`` ends the relay before the host sends anything."""
    _script_log_stream(registry, quiet=True)
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    websocket = _log_socket(
        fake_websocket,
        host_id=database.host_id,
        container_id=CONTAINER_A,
        cookie=operator_cookie,
        ticket=ticket,
        inbound=[json.dumps({"type": "close"})],
    )

    await _drive_log_socket(websocket, host_id=database.host_id, container_id=CONTAINER_A)

    assert websocket.sent == []
    assert_close_code(websocket, 1000)
    assert registry.handles[0].closed, "the host stream was not closed"

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    assert rows[0].result == "ok"
    assert rows[0].duration_ms is not None
    assert "reason=closed_by_operator" in (rows[0].args_summary or "")


async def test_a_pause_frame_holds_the_socket_until_a_resume_arrives(
    database: _Database,
    registry: FakeAgentRegistry,
    operator_cookie: str,
    fake_websocket: Callable[..., FakeWebSocket],
) -> None:
    """A paused stream sends nothing until the browser resumes it, then drains and ends."""
    registry.script_stream("docker.logs", [{"line": "after pause"}])
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    websocket = _log_socket(
        fake_websocket,
        host_id=database.host_id,
        container_id=CONTAINER_A,
        cookie=operator_cookie,
        ticket=ticket,
        inbound=[json.dumps({"type": "pause"})],
    )

    task = asyncio.create_task(
        _drive_log_socket(websocket, host_id=database.host_id, container_id=CONTAINER_A)
    )
    try:
        await _wait_for(
            lambda: websocket.accepted is True,
            what="the log socket to accept the operator's handshake",
        )
        # Nothing is sent while the stream is paused: the pause frame is read before the
        # pump's first read, so a pump that ignored it would have sent its log frame here.
        await asyncio.sleep(0)
        assert websocket.sent == [], "a paused stream sends nothing"
        websocket.push(json.dumps({"type": "resume"}))
        await _wait_for(task.done, what="the log socket to drain once the browser resumes it")
        await task
    finally:
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task

    assert websocket.sent == [
        {"type": "log", "line": "after pause"},
        {"type": "end", "line": None, "reason": "stream_ended"},
    ]
    assert_close_code(websocket, 1000)


async def test_drops_are_reported_once_before_the_line_that_follows_the_gap(
    database: _Database,
    registry: FakeAgentRegistry,
    operator_cookie: str,
    fake_websocket: Callable[..., FakeWebSocket],
) -> None:
    """The handle's counted drops become one notice, ahead of the next line and only once."""
    _script_log_stream(
        registry,
        _stream_data({"line": "before"}, seq=1),
        _Gap(3),
        _stream_data({"line": "after"}, seq=2),
        _stream_data({"line": "later"}, seq=3),
    )
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    websocket = _log_socket(
        fake_websocket,
        host_id=database.host_id,
        container_id=CONTAINER_A,
        cookie=operator_cookie,
        ticket=ticket,
    )

    await _drive_log_socket(websocket, host_id=database.host_id, container_id=CONTAINER_A)

    assert websocket.sent == [
        {"type": "log", "line": "before"},
        {"type": "log", "dropped": 3},
        {"type": "log", "line": "after"},
        {"type": "log", "line": "later"},
        {"type": "end", "line": None, "reason": "stream_ended"},
    ]
    assert_close_code(websocket, 1000)


async def test_drops_that_accumulated_while_paused_are_reported_on_resume(
    database: _Database,
    registry: FakeAgentRegistry,
    operator_cookie: str,
    fake_websocket: Callable[..., FakeWebSocket],
) -> None:
    """The overflow a paused stream accumulates is reported when the pump drains again."""
    _script_log_stream(registry, _Gap(4), _stream_data({"line": "after pause"}, seq=1))
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    websocket = _log_socket(
        fake_websocket,
        host_id=database.host_id,
        container_id=CONTAINER_A,
        cookie=operator_cookie,
        ticket=ticket,
        inbound=[json.dumps({"type": "pause"})],
    )

    task = asyncio.create_task(
        _drive_log_socket(websocket, host_id=database.host_id, container_id=CONTAINER_A)
    )
    try:
        await _wait_for(
            lambda: websocket.accepted is True,
            what="the log socket to accept the operator's handshake",
        )
        await asyncio.sleep(0)
        assert websocket.sent == []
        websocket.push(json.dumps({"type": "resume"}))
        await _wait_for(task.done, what="the log socket to drain once the browser resumes it")
        await task
    finally:
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task

    assert websocket.sent == [
        {"type": "log", "dropped": 4},
        {"type": "log", "line": "after pause"},
        {"type": "end", "line": None, "reason": "stream_ended"},
    ]
    assert_close_code(websocket, 1000)


async def test_drops_pending_when_the_stream_ends_are_reported_before_the_end_frame(
    database: _Database,
    registry: FakeAgentRegistry,
    operator_cookie: str,
    fake_websocket: Callable[..., FakeWebSocket],
) -> None:
    """A stream that ends with drops outstanding reports the count ahead of the ``end``."""
    _script_log_stream(registry, _stream_data({"line": "last"}, seq=1), _Gap(2))
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    websocket = _log_socket(
        fake_websocket,
        host_id=database.host_id,
        container_id=CONTAINER_A,
        cookie=operator_cookie,
        ticket=ticket,
    )

    await _drive_log_socket(websocket, host_id=database.host_id, container_id=CONTAINER_A)

    assert websocket.sent == [
        {"type": "log", "line": "last"},
        {"type": "log", "dropped": 2},
        {"type": "end", "line": None, "reason": "stream_ended"},
    ]
    assert_close_code(websocket, 1000)


async def test_an_agent_that_goes_away_mid_stream_closes_with_1001(
    database: _Database,
    registry: FakeAgentRegistry,
    operator_cookie: str,
    fake_websocket: Callable[..., FakeWebSocket],
) -> None:
    _script_log_stream(registry, _offline(database.host_id))
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    websocket = _log_socket(
        fake_websocket,
        host_id=database.host_id,
        container_id=CONTAINER_A,
        cookie=operator_cookie,
        ticket=ticket,
    )

    await _drive_log_socket(websocket, host_id=database.host_id, container_id=CONTAINER_A)

    assert websocket.sent == []
    assert_close_code(websocket, 1001)

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    assert rows[0].result == "ok"
    assert "reason=agent_offline" in (rows[0].args_summary or "")


async def test_a_frame_with_no_line_is_skipped_and_a_relay_failure_logs_its_class(
    database: _Database,
    registry: FakeAgentRegistry,
    operator_cookie: str,
    fake_websocket: Callable[..., FakeWebSocket],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A host frame carrying no line is dropped, and an unexpected relay failure is logged."""
    _script_log_stream(
        registry,
        _stream_data({"status": "no line in this frame"}, seq=1),
        RuntimeError("stream handle exploded"),
    )
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    websocket = _log_socket(
        fake_websocket,
        host_id=database.host_id,
        container_id=CONTAINER_A,
        cookie=operator_cookie,
        ticket=ticket,
    )

    with caplog.at_level(logging.DEBUG, logger="app.api.routes_containers"):
        await _drive_log_socket(websocket, host_id=database.host_id, container_id=CONTAINER_A)

    assert websocket.sent == [], "a frame with no line is never relayed as a line"
    assert_close_code(websocket, 1011)

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    skipped = _logged(caplog, "container log stream frame carried no line; skipped")
    assert len(skipped) == 1
    assert getattr(skipped[0], "audit_id", None) == rows[0].id
    assert getattr(skipped[0], "container_id", None) == CONTAINER_A
    failed = _logged(caplog, "container log relay failed")
    assert len(failed) == 1
    assert getattr(failed[0], "audit_id", None) == rows[0].id
    assert getattr(failed[0], "container_id", None) == CONTAINER_A
    assert getattr(failed[0], "error", None) == "RuntimeError"
    assert "stream handle exploded" not in caplog.text


async def test_an_unexpected_socket_failure_is_logged_with_its_identifiers(
    database: _Database,
    registry: FakeAgentRegistry,
    operator_cookie: str,
    fake_websocket: Callable[..., FakeWebSocket],
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failure escaping the relay is logged with the host, the container and the class."""
    registry.script_stream("docker.logs", [])
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    websocket = _log_socket(
        fake_websocket,
        host_id=database.host_id,
        container_id=CONTAINER_A,
        cookie=operator_cookie,
        ticket=ticket,
    )

    async def _explode(websocket: Any, log_session: actions.ContainerLogSession) -> Any:
        raise RuntimeError("relay exploded")

    monkeypatch.setattr(routes_containers, "_relay_container_log", _explode)

    with caplog.at_level(logging.WARNING, logger="app.api.routes_containers"):
        await _drive_log_socket(websocket, host_id=database.host_id, container_id=CONTAINER_A)

    assert_close_code(websocket, 1011)

    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    failed = _logged(caplog, "container log socket ended unexpectedly")
    assert len(failed) == 1
    assert getattr(failed[0], "host_id", None) == database.host_id
    assert getattr(failed[0], "container_id", None) == CONTAINER_A
    assert getattr(failed[0], "audit_id", None) == rows[0].id
    assert getattr(failed[0], "error", None) == "RuntimeError"
    assert "relay exploded" not in caplog.text
    assert "reason=backend_error" in (rows[0].args_summary or "")


# ------------------------------------------------------------------------- route contracts


async def test_the_router_publishes_the_four_container_routes(app_instance: FastAPI) -> None:
    """The three HTTP routes and the one socket are registered at the plan's paths."""
    paths = app_instance.openapi()["paths"]
    assert set(paths["/api/v1/hosts/{id}/containers"]) == {"get"}
    assert set(paths["/api/v1/hosts/{id}/containers/{cid}/actions"]) == {"post"}
    assert set(paths["/api/v1/hosts/{id}/images/pull"]) == {"post"}

    sockets = [
        route for route in routes_containers.router.routes if isinstance(route, APIWebSocketRoute)
    ]
    assert [route.path for route in sockets] == ["/hosts/{id}/containers/{cid}/logs"]
    assert (
        app_instance.url_path_for("stream_container_log", id="h", cid="c")
        == "/api/v1/hosts/h/containers/c/logs"
    )


# ------------------------------------------------------------------- connection lifecycle


@dataclass(frozen=True, slots=True)
class _AgentRoute:
    """One request whose handler resolves a host and then waits on that host's agent."""

    key: str
    method: str
    path: str
    body: dict[str, Any] | None
    role: str
    ops: tuple[str, ...]


# The four handler paths that reach the agent: the container listing (``LIST_TIMEOUT``), a
# lifecycle action (the listing then the verb, ``CONTAINER_REQUEST_TIMEOUT``), the image pull
# and the terminal session creation. ``ops`` is what the fake registry must be asked for, in
# order, and ``role`` is the credential the route admits.
_AGENT_ROUTES = (
    _AgentRoute(
        key="container-list",
        method="GET",
        path="/api/v1/hosts/{host_id}/containers",
        body=None,
        role="viewer",
        ops=("docker.list",),
    ),
    _AgentRoute(
        key="container-action",
        method="POST",
        path=f"/api/v1/hosts/{{host_id}}/containers/{CONTAINER_A}/actions",
        body={"action": "stop"},
        role="operator",
        ops=("docker.list", "docker.stop"),
    ),
    _AgentRoute(
        key="image-pull",
        method="POST",
        path="/api/v1/hosts/{host_id}/images/pull",
        body={"reference": "nginx:1.27"},
        role="operator",
        ops=("docker.pull",),
    ),
    _AgentRoute(
        key="terminal-session",
        method="POST",
        path="/api/v1/hosts/{host_id}/terminal/sessions",
        body={"cols": 80, "rows": 24},
        role="operator",
        ops=("pty.open",),
    ),
)


@pytest.fixture
async def request_pool(test_database_url: str) -> AsyncIterator[AsyncEngine]:
    """A two-connection pool on the migrated test database: the requests' only session source.

    The shared harness points ``get_session`` at the test's single ``db_session``, whose
    identity map already holds the host and the users ``make_host`` and ``make_user``
    returned — a route's ``session.get`` would answer from that map without emitting SQL and
    so would never open the read-only transaction the routes are responsible for releasing.
    A pool of its own gives every request a fresh session, exactly as
    ``app.db.session.get_session`` does in production, and makes every connection a request
    checks out visible in ``pool.checkedout()``.
    """
    engine = create_async_engine(test_database_url, pool_size=2, max_overflow=0)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest.fixture
def pooled_requests(
    app_instance: FastAPI, request_pool: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> AsyncEngine:
    """Point the request-scoped session dependency at ``request_pool``.

    ``expire_on_commit=False`` matches ``app.db.session.get_sessionmaker``: services return
    ORM rows after committing, and an expiring commit would make the first attribute read
    attempt a lazy refresh the async engine cannot perform.
    """
    factory = async_sessionmaker(bind=request_pool, expire_on_commit=False)

    async def _request_session() -> AsyncIterator[AsyncSession]:
        async with factory() as session:
            yield session

    monkeypatch.setitem(app_instance.dependency_overrides, get_session, _request_session)
    return request_pool


@pytest.fixture
def pool_checkouts(request_pool: AsyncEngine) -> list[int]:
    """Record one entry per connection the pool hands out, so a request proves it used it."""
    checkouts: list[int] = []
    sa.event.listen(request_pool.sync_engine, "checkout", lambda *_: checkouts.append(1))
    return checkouts


@pytest.fixture
def connections_at_the_agent(
    registry: FakeAgentRegistry, request_pool: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> list[int]:
    """Record how many pooled connections the request holds whenever it calls the agent.

    Wraps the fake registry's two agent entry points — the awaited ``request`` a listing or a
    lifecycle action waits on and the ``open_stream`` a pull or a terminal session opens — so
    the count is read in the event-loop turn the agent is asked, before the handler's own
    commit closes whatever the lookup left open.
    """
    held: list[int] = []
    original_request = registry.request
    original_open_stream = registry.open_stream

    async def _request(*args: Any, **kwargs: Any) -> Any:
        held.append(request_pool.pool.checkedout())
        return await original_request(*args, **kwargs)

    def _open_stream(*args: Any, **kwargs: Any) -> Any:
        held.append(request_pool.pool.checkedout())
        return original_open_stream(*args, **kwargs)

    monkeypatch.setattr(registry, "request", _request)
    monkeypatch.setattr(registry, "open_stream", _open_stream)
    return held


@pytest.mark.parametrize("route", _AGENT_ROUTES, ids=[route.key for route in _AGENT_ROUTES])
async def test_no_pooled_connection_is_held_while_the_request_waits_on_the_agent(
    route: _AgentRoute,
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    connections_at_the_agent: list[int],
    pool_checkouts: list[int],
    pooled_requests: AsyncEngine,
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    """The host lookup's transaction is released before the handler reaches the agent.

    ``_get_host``'s lookup (and the terminal route's own) runs in the request-scoped session,
    whose first statement opens a transaction and checks out a pooled connection. The agent
    round-trip that follows can wait thirty seconds for a listing and sixty for a lifecycle
    action, so a connection still held at that point sits idle-in-transaction for the whole
    wait and thirty concurrent slow round-trips exhaust the ten-plus-twenty pool
    (``app.db.session``). Each agent call is read in the event-loop turn it is made: the
    request must hold no connection at all.
    """
    if "docker.stop" in route.ops:
        registry.expect("docker.stop", {"container": _STOPPED})
    if "docker.pull" in route.ops:
        registry.script_stream("docker.pull", [{"digest": DIGEST}])

    response = await client.request(
        route.method,
        route.path.format(host_id=database.host_id),
        json=route.body,
        headers=viewer_headers if route.role == "viewer" else operator_headers,
    )

    expected_status = 201 if route.key == "terminal-session" else 200
    assert response.status_code == expected_status, response.text
    assert _ops(registry) == list(route.ops)
    # The request really ran on the pool, so the zeroes below are a released lookup and not
    # a session that never touched PostgreSQL.
    assert pool_checkouts, "the request checked out no connection from the pool under test"
    assert connections_at_the_agent == [0] * len(route.ops)
    assert pooled_requests.pool.checkedout() == 0


# ------------------------------- host delete: an audit write that overlaps the delete
#
# Every operator action claims the host row for update in the transaction that writes
# its ``host_actions`` row: a ``host_actions`` row names its host through an
# ``ON DELETE CASCADE`` foreign key, so a delete committing while the host's agent is
# answering must answer ``404 not_found`` for the host rather than meet a foreign key
# with no parent row — which the API answers ``500 internal_error`` (plan 0.7.3,
# 0.14.1). The host is deleted on an independent connection so the request's own
# transaction meets the committed delete exactly as it would in production.

# How long a paused handler is held and how long the lock probe may take, in seconds.
_LOCK_PROOF_TIMEOUT_SECONDS = 5.0


async def _delete_host(engine: AsyncEngine, host_id: str) -> None:
    """Delete ``host_id`` on its own connection, as ``DELETE /api/v1/hosts/{id}`` commits."""
    factory = async_sessionmaker(bind=engine, expire_on_commit=False)
    async with factory() as deleter:
        await deleter.execute(sa.delete(Host).where(Host.id == host_id))
        await deleter.commit()


def _delete_host_when_the_agent_answers(
    monkeypatch: pytest.MonkeyPatch,
    registry: FakeAgentRegistry,
    engine: AsyncEngine,
    host_id: str,
) -> None:
    """Delete ``host_id`` inside the first ``request`` the handler makes to its agent.

    The delete commits on an independent connection while the handler waits on the host's
    control channel — the window between the unlocked host lookup and the audit write the
    claim guards.
    """
    original = registry.request
    deleted = False

    async def _request(target: str, frame: Frame, *args: Any, **kwargs: Any) -> Any:
        nonlocal deleted
        if not deleted:
            deleted = True
            await _delete_host(engine, host_id)
        return await original(target, frame, *args, **kwargs)

    monkeypatch.setattr(registry, "request", _request)


async def _host_rows(db: AsyncSession, host_id: str) -> int:
    """Count the ``hosts`` rows ``host_id`` still names."""
    count = await db.scalar(sa.select(sa.func.count()).select_from(Host).where(Host.id == host_id))
    return int(count or 0)


def _assert_host_not_found(response: httpx.Response, host_id: str) -> None:
    """Hold ``response`` to the uniform ``404 not_found`` envelope for one host."""
    assert response.status_code == 404, response.text
    error = response.json()["error"]
    assert error["code"] == "not_found"
    assert error["message"] == "host not found"
    assert error["details"] == {"host_id": host_id}


class _HostDeletingCommitSession:
    """A session double whose first commit deletes the host on another connection first.

    It stands where the handler releases its host lookup: the delete commits on an
    independent connection before the request's own commit runs, which is the window
    between the unlocked host read and the audit write the claim guards.
    """

    def __init__(self, session: AsyncSession, engine: AsyncEngine, host_id: str) -> None:
        self._session = session
        self._engine = engine
        self._host_id = host_id
        self.commits = 0

    def __getattr__(self, name: str) -> Any:
        """Delegate everything else — ``execute``, ``get``, ``add`` — untouched."""
        return getattr(self._session, name)

    async def commit(self) -> None:
        """Delete the host on an independent connection before the first commit."""
        self.commits += 1
        if self.commits == 1:
            await _delete_host(self._engine, self._host_id)
        await self._session.commit()


class _GatedCommitSession:
    """A session double whose ``commit`` pauses until the test releases it.

    The handler has read the host and staged its writes when it reaches the commit, and
    its transaction — with the ``FOR UPDATE`` claim on the host row — is still open, so an
    independent connection can probe the lock before the write lands. Everything else is
    delegated to the real session, whose commit runs once the test releases the pause.
    """

    def __init__(
        self,
        session: AsyncSession,
        entered: asyncio.Event,
        release: asyncio.Event,
        *,
        pause_at: int = 1,
    ) -> None:
        self._session = session
        self._entered = entered
        self._release = release
        self._pause_at = pause_at
        self._commits = 0

    def __getattr__(self, name: str) -> Any:
        """Delegate everything else — ``execute``, ``get``, ``add`` — untouched."""
        return getattr(self._session, name)

    async def commit(self) -> None:
        """Signal the pause on the named commit, wait to be released, then commit."""
        self._commits += 1
        if self._commits == self._pause_at:
            self._entered.set()
            await asyncio.wait_for(self._release.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
        await self._session.commit()


def _gate_request_commits(
    app_instance: FastAPI, session: AsyncSession, *, pause_at: int = 1
) -> tuple[asyncio.Event, asyncio.Event]:
    """Point the request session at one whose ``commit`` pauses for the test."""
    entered = asyncio.Event()
    release = asyncio.Event()
    gated = _GatedCommitSession(session, entered, release, pause_at=pause_at)

    async def _gated_session() -> AsyncIterator[AsyncSession]:
        yield gated

    app_instance.dependency_overrides[get_session] = _gated_session
    return entered, release


async def _assert_host_row_claimed_for_update(db_engine: AsyncEngine, host_id: str) -> None:
    """Prove the open transaction holds the host row ``FOR UPDATE``, not just a key lock.

    Inserting a ``host_actions`` row makes PostgreSQL's own foreign-key check take ``FOR
    KEY SHARE`` on the host row it names, and a second ``FOR KEY SHARE`` is granted beside
    it: a probe in that mode would answer whether or not the handler claimed the row. The
    claim takes ``FOR UPDATE``, which ``FOR KEY SHARE`` conflicts with — SQLSTATE ``55P03``
    for ``NOWAIT`` — so this probe is refused only while the claim itself is held.
    """
    with pytest.raises(sa.exc.DBAPIError) as refusal:
        async with db_engine.connect() as probe:
            await probe.execute(
                sa.text("SELECT id FROM hosts WHERE id = :host_id FOR KEY SHARE NOWAIT"),
                {"host_id": host_id},
            )
    wrapped = refusal.value.orig
    sqlstate = getattr(wrapped, "sqlstate", None) or getattr(wrapped, "pgcode", None)
    assert sqlstate == "55P03", f"expected a lock conflict, got {refusal.value!r}"


async def test_a_container_action_whose_host_is_deleted_answers_host_not_found(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    operator_headers: dict[str, str],
    db_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A host deleted while the agent answers the verb answers 404 for the host, no row."""
    registry.expect("docker.stop", {"container": _STOPPED})
    _delete_host_when_the_agent_answers(monkeypatch, registry, db_engine, database.host_id)

    response = await client.request(
        "POST",
        f"/api/v1/hosts/{database.host_id}/containers/{CONTAINER_A}/actions",
        json={"action": "stop"},
        headers=operator_headers,
    )

    _assert_host_not_found(response, database.host_id)
    # The verb reached the host before the delete was noticed, and the audit write after it
    # refused: the host is gone and nothing is left in host_actions to record the action.
    assert _ops(registry) == ["docker.list", "docker.stop"]
    assert await _host_rows(database.session, database.host_id) == 0
    assert await _audit_rows(database.session) == []


async def test_a_container_refusal_whose_host_is_deleted_answers_host_not_found(
    client: httpx.AsyncClient,
    database: _Database,
    registry: FakeAgentRegistry,
    operator_headers: dict[str, str],
    db_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A denial after the delete answers 404 for the host and writes no denied row."""
    _delete_host_when_the_agent_answers(monkeypatch, registry, db_engine, database.host_id)

    response = await client.request(
        "POST",
        f"/api/v1/hosts/{database.host_id}/containers/{CONTAINER_B}/actions",
        json={"action": "restart"},
        headers=operator_headers,
    )

    _assert_host_not_found(response, database.host_id)
    assert _ops(registry) == ["docker.list"]
    assert await _host_rows(database.session, database.host_id) == 0
    assert await _audit_rows(database.session) == []


async def test_an_image_pull_whose_host_is_deleted_answers_host_not_found(
    client: httpx.AsyncClient,
    app_instance: FastAPI,
    database: _Database,
    registry: FakeAgentRegistry,
    operator_headers: dict[str, str],
    db_engine: AsyncEngine,
) -> None:
    """A host deleted before the pull's audit row answers 404 for the host, no row."""
    deleting = _HostDeletingCommitSession(database.session, db_engine, database.host_id)

    async def _deleting_session() -> AsyncIterator[AsyncSession]:
        yield deleting

    app_instance.dependency_overrides[get_session] = _deleting_session

    response = await client.request(
        "POST",
        f"/api/v1/hosts/{database.host_id}/images/pull",
        json={"reference": "nginx:1.27"},
        headers=operator_headers,
    )

    _assert_host_not_found(response, database.host_id)
    assert deleting.commits == 1
    assert await _host_rows(database.session, database.host_id) == 0
    assert await _audit_rows(database.session) == []


async def test_a_container_log_socket_whose_host_is_deleted_ends_host_not_found(
    database: _Database,
    registry: FakeAgentRegistry,
    operator_cookie: str,
    fake_websocket: Callable[..., FakeWebSocket],
    db_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A host deleted while the log stream opens ends the socket ``host_not_found``."""
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    websocket = _log_socket(
        fake_websocket,
        host_id=database.host_id,
        container_id=CONTAINER_A,
        cookie=operator_cookie,
        ticket=ticket,
    )
    _delete_host_when_the_agent_answers(monkeypatch, registry, db_engine, database.host_id)

    await _drive_log_socket(websocket, host_id=database.host_id, container_id=CONTAINER_A)

    assert websocket.sent == [{"type": "end", "line": None, "reason": "host_not_found"}]
    assert_close_code(websocket, 1000)
    # The listing and the stream open were sent before the delete was noticed, and the
    # claim before the audit write then refused: no row is left in host_actions.
    assert _ops(registry) == ["docker.list", "docker.logs"]
    assert await _host_rows(database.session, database.host_id) == 0
    assert await _audit_rows(database.session) == []


async def test_a_container_action_claims_the_host_row_before_it_audits(
    client: httpx.AsyncClient,
    app_instance: FastAPI,
    database: _Database,
    registry: FakeAgentRegistry,
    operator_headers: dict[str, str],
    db_engine: AsyncEngine,
) -> None:
    """The action's audit write holds the host row lock until the request commits."""
    registry.expect("docker.stop", {"container": _STOPPED})

    # Two commits carry the request: the host lookup's read-only transaction is released
    # first, and the second is the route's commit over the pending host_actions insert the
    # claim precedes.
    entered, release = _gate_request_commits(app_instance, database.session, pause_at=2)
    task = asyncio.create_task(
        client.request(
            "POST",
            f"/api/v1/hosts/{database.host_id}/containers/{CONTAINER_A}/actions",
            json={"action": "stop"},
            headers=operator_headers,
        )
    )
    try:
        await asyncio.wait_for(entered.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
        await _assert_host_row_claimed_for_update(db_engine, database.host_id)
    finally:
        release.set()
        response = await asyncio.wait_for(task, timeout=_LOCK_PROOF_TIMEOUT_SECONDS)

    assert response.status_code == 200, response.text
    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    assert rows[0].action == "container.stop"
    assert rows[0].result == "ok"


async def test_an_image_pull_claims_the_host_row_before_it_audits(
    client: httpx.AsyncClient,
    app_instance: FastAPI,
    database: _Database,
    registry: FakeAgentRegistry,
    operator_headers: dict[str, str],
    db_engine: AsyncEngine,
) -> None:
    """The pull's audit write holds the host row lock until the request commits."""
    registry.script_stream("docker.pull", [{"digest": DIGEST}])

    entered, release = _gate_request_commits(app_instance, database.session, pause_at=2)
    task = asyncio.create_task(
        client.request(
            "POST",
            f"/api/v1/hosts/{database.host_id}/images/pull",
            json={"reference": "nginx:1.27"},
            headers=operator_headers,
        )
    )
    try:
        await asyncio.wait_for(entered.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
        await _assert_host_row_claimed_for_update(db_engine, database.host_id)
    finally:
        release.set()
        response = await asyncio.wait_for(task, timeout=_LOCK_PROOF_TIMEOUT_SECONDS)

    assert response.status_code == 200, response.text
    assert _ndjson_frames(response)[-1] == {"type": "done", "digest": DIGEST}
    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    assert rows[0].action == "image.pull"
    assert rows[0].result == "ok"


async def test_the_container_log_socket_claims_the_host_row_before_it_audits(
    database: _Database,
    registry: FakeAgentRegistry,
    operator_cookie: str,
    fake_websocket: Callable[..., FakeWebSocket],
    db_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The log stream's audit row holds the host row lock until its transaction commits."""
    registry.script_stream("docker.logs", [{"line": "GET / 200"}])
    ticket = await _mint_container_ticket(database, CONTAINER_A)
    websocket = _log_socket(
        fake_websocket,
        host_id=database.host_id,
        container_id=CONTAINER_A,
        cookie=operator_cookie,
        ticket=ticket,
    )

    # The socket opens its own short session through routes_containers' ``session_scope``;
    # this scope runs on a connection of its own and pauses its commit — the one that
    # carries the pending host_actions insert — until the probe has read the lock.
    entered = asyncio.Event()
    release = asyncio.Event()
    factory = async_sessionmaker(bind=db_engine, expire_on_commit=False)

    @contextlib.asynccontextmanager
    async def _gated_scope() -> AsyncIterator[Any]:
        async with factory() as session:
            gated = _GatedCommitSession(session, entered, release)
            try:
                yield gated
                await gated.commit()
            except BaseException:
                await session.rollback()
                raise

    monkeypatch.setattr(routes_containers, "session_scope", _gated_scope)

    task = asyncio.create_task(
        _drive_log_socket(websocket, host_id=database.host_id, container_id=CONTAINER_A)
    )
    try:
        await asyncio.wait_for(entered.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
        await _assert_host_row_claimed_for_update(db_engine, database.host_id)
    finally:
        release.set()
        await asyncio.wait_for(task, timeout=_LOCK_PROOF_TIMEOUT_SECONDS)

    assert websocket.sent == [
        {"type": "log", "line": "GET / 200"},
        {"type": "end", "line": None, "reason": "stream_ended"},
    ]
    assert_close_code(websocket, 1000)
    rows = await _audit_rows(database.session)
    assert len(rows) == 1
    assert rows[0].action == "container.logs"
    assert rows[0].result == "ok"
