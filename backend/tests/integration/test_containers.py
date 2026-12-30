"""Container inventory, allowlisted lifecycle actions, image pull and the audited refusal paths.

The Docker surface is the product's most dangerous one: the daemon socket is
root-equivalent, so plan 0.4.3 narrows the whole privileged surface to seven daemon
calls behind a verb allowlist and validates every argument as a *value*, never as
text. This module is the HTTP half of that claim, end to end through the real router,
the real `app.services.actions`, the real `app.security.allowlist`, the real ticket
store and real `host_actions` rows in PostgreSQL:

* **Inventory** (plan 0.7.3, 0.4.3) — `GET /api/v1/hosts/{id}/containers` asks the host
  for its containers over the control channel and returns what it reported, running
  and stopped; a read writes no audit row, and a host whose agent has no channel
  answers `agent_offline` while the rest of its surfaces keep answering.
* **Lifecycle** (plan 0.4.3) — `POST /api/v1/hosts/{id}/containers/{cid}/actions`
  builds exactly one typed frame (`docker.start`, `docker.stop` or `docker.restart`)
  naming only a container id the agent has just listed *on that host*, and records one
  `host_actions` row carrying the actor, the host, the verb, an argument digest, a
  bounded summary, the outcome and the duration.
* **Image pull** (plan 0.4.3, 0.10.2 row 3) — `POST /api/v1/hosts/{id}/images/pull`
  streams progress frames ending with the resolved digest, and a reference carrying
  shell text is refused with `validation_error`, audited `denied` and never becomes a
  frame. Whether the registry it names may be pulled is the *host's*
  `docker.registry_allowlist` (agent configuration, plan 0.4.2): the control plane
  holds no copy of it, so the agent's refusal is what reaches the browser, and
  `app.security.allowlist.validate_registry` is asserted as the reviewed mirror of
  that rule.
* **Container logs** (plan 0.7.3, 0.4.5, 0.4.3) — the ticket-authenticated socket
  relays the host's `docker.logs` frames as `{"type": "log", "line": ...}`, ends with
  one `end` frame and closes `1000`; a missing, spent or mismatched ticket closes
  `4401`/`4403` before a frame exists; the read leaves one completed `host_actions`
  row.

**`fake_registry` is installed at `backend/app/agent_hub/registry.py`** — the agent
boundary, a network peer — so every assertion below is about the frame the backend
built and the audit row it wrote, not about a Docker daemon. Nothing here mocks the
unit under test: the service, the router, the allowlist, the ticket store and the
database are the real ones (the schema is built by the real migrations by
`tests/conftest.py`, whose fixtures this module uses rather than re-implementing).

**The socket is driven through `fake_websocket` and `run_ws_handler`.** `httpx` cannot
open a WebSocket, and Starlette's `TestClient` runs the application on another thread's
event loop, where the asyncpg connections of a pytest-loop engine cannot be used
(`tests/conftest.py` documents both). `run_ws_handler` awaits the route's real coroutine
on the pytest event loop with a doubled transport, so the real ticket dependency, the
real ticket consumption, the real relay and the real close codes are all exercised;
only the socket is doubled.

**Determinism (plan 0.14.2).** Every time-dependent decision is taken against the
injected `clock`: the autouse `injected_clock` fixture points the action service's two
clock seams at it, which is what makes the listing cache, an audit row's `started_at`
and its `duration_ms` exact instead of wall-clock- or order-dependent. Nothing here
sleeps.

**Out of scope, deliberately (plan 0.9.2).** No container is created, exec'd into,
archived, exported, copied, updated or removed: those verbs do not exist in the
product, and nothing below exercises or implies them.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final
from urllib.parse import quote

import httpx
import pytest
from fastapi.routing import APIWebSocketRoute
from sqlalchemy import select
from starlette.datastructures import URL
from starlette.exceptions import WebSocketException
from starlette.websockets import WebSocketDisconnect, WebSocketState

from app.agent_hub import protocol as hub_protocol
from app.api import deps as deps_module
from app.api import routes_containers
from app.db import session as db_session_module
from app.db.models import HostAction
from app.schemas.common import AppError, ErrorCode, new_ulid
from app.security.allowlist import validate_container_id, validate_registry
from app.security.jwt import REFRESH_COOKIE_NAME
from app.security.ratelimit import HOST_ACTIONS_PER_USER, Limiter
from app.services import actions
from app.services.audit import args_digest
from tests.conftest import FakeWebSocket, assert_close_code, run_ws_handler

pytestmark = pytest.mark.integration

#: The prefix `app.main` mounts every router under (plan 0.7.3).
_API: Final[str] = "/api/v1"

#: The path of the container-log socket, as `routes_containers` declares it.
_LOG_ROUTE_PATH: Final[str] = "/hosts/{id}/containers/{cid}/logs"

#: Two container ids in Docker's own alphabet: 64 lower-case hexadecimal characters.
CONTAINER_A: Final[str] = "a3f0" * 16
CONTAINER_B: Final[str] = "b4e1" * 16

#: A container id in Docker's alphabet that no scripted listing on this host carries.
CONTAINER_ELSEWHERE: Final[str] = "c5d2" * 16

#: The digest a pull resolves to. Lower-case hexadecimal, as the grammar requires.
PULL_DIGEST: Final[str] = "sha256:" + "b" * 64

#: A password for the operator whose browser socket this module drives. Assembled from
#: unmistakably fake parts, so a reviewer and a secret scanner can both tell it from a real
#: credential.
_SOCKET_ACTOR_PASSWORD: Final[str] = "test-socket-operator-not-a-real-password-0007"

#: The verbs plan 0.7.3 publishes, each as the operation its frame carries (plan 0.4.3).
_VERBS: Final[dict[str, str]] = {
    "start": hub_protocol.OP_DOCKER_START,
    "stop": hub_protocol.OP_DOCKER_STOP,
    "restart": hub_protocol.OP_DOCKER_RESTART,
}


# ---------------------------------------------------------------------------- helpers
#
# URL builders, the container payloads the fake host reports, and the three helpers every
# test in this module reads its answers through: the envelope assertion, its refusal
# shorthand and the pull's NDJSON reader. The frames themselves are never compared as JSON
# text: a frame is asserted against the protocol's own constants and its payload mapping,
# so a change to `app.agent_hub.protocol` breaks these tests rather than passing them
# silently.


def _containers_url(host_id: str) -> str:
    """Return the inventory URL of one host."""
    return f"{_API}/hosts/{host_id}/containers"


def _action_url(host_id: str, container_id: str) -> str:
    """Return the lifecycle-action URL for one container of one host.

    The id is percent-encoded so a malformed shape reaches the route's own gate instead
    of being mangled by the URL parser: this module asserts what the allowlist does with
    a shell-shaped id, which it could not if the client rewrote it on the way out.
    """
    return f"{_API}/hosts/{host_id}/containers/{quote(container_id, safe='')}/actions"


def _pull_url(host_id: str) -> str:
    """Return the image-pull URL of one host."""
    return f"{_API}/hosts/{host_id}/images/pull"


def _running_container() -> dict[str, Any]:
    """Return the running container the fake host reports, in the agent's own shape."""
    return {
        "id": CONTAINER_A,
        "name": "sim-web",
        "image": "nginx:1.27",
        "state": "running",
        "status": "Up 3 hours",
        "ports": [{"private_port": 80, "public_port": 8080, "type": "tcp", "ip": "192.0.2.10"}],
        "labels": {"fleetview.host": "web-1"},
    }


def _stopped_container() -> dict[str, Any]:
    """Return the stopped container the same host reports: state ``exited``."""
    return {
        "id": CONTAINER_B,
        "name": "sim-worker",
        "image": "ghcr.io/fleetview/app:1",
        "state": "exited",
        "status": "Exited (0) 5 minutes ago",
        "ports": [],
        "labels": {"fleetview.host": "web-1"},
    }


def _mixed_listing() -> list[dict[str, Any]]:
    """Return one listing holding a running container and a stopped one."""
    return [_running_container(), _stopped_container()]


def _action_container(action: str) -> dict[str, Any]:
    """Return the container an agent reports after the verb ``action``.

    The agent answers a lifecycle action with the container as it now stands (plan
    0.4.3), which is what the response's ``container`` member carries: a stop leaves it
    ``exited``, a start or a restart leaves it ``running``.
    """
    container = _running_container()
    if action == "stop":
        container["state"] = "exited"
        container["status"] = "Exited (0) Less than a second ago"
    return container


def _error_body(response: httpx.Response) -> dict[str, Any]:
    """Return the ``error`` object of the uniform envelope, asserting its shape.

    Plan 0.7.3's error contract is one shape for every failure —
    ``{"error": {"code", "message", "details"}}`` — so a test reads ``code`` from here
    rather than from a status alone, and an answer that is not that shape fails loudly.
    """
    body = response.json()
    assert set(body) == {"error"}, f"expected the uniform envelope, got keys {sorted(body)}"
    error = body["error"]
    assert set(error) == {"code", "message", "details"}, f"unexpected error members {sorted(error)}"
    assert isinstance(error["message"], str) and error["message"], "the envelope carries a message"
    assert isinstance(error["details"], dict), "details is always an object"
    return error


def _refused_with(response: httpx.Response, status: int, code: ErrorCode) -> dict[str, Any]:
    """Assert ``response`` is a refusal of ``status`` and ``code``, and return its error."""
    assert response.status_code == status, (
        f"expected {status}, got {response.status_code}: {response.text}"
    )
    error = _error_body(response)
    assert error["code"] == code, f"expected code {code}, got {error['code']}"
    return error


def _pull_lines(response: httpx.Response) -> list[dict[str, Any]]:
    """Return the NDJSON frames of a pull response, one mapping per line."""
    assert response.headers["content-type"].startswith("application/x-ndjson"), (
        f"a pull answers newline-delimited JSON, got {response.headers['content-type']!r}"
    )
    return [json.loads(line) for line in response.text.splitlines() if line]


def _frames_of(frames: Sequence[Any], op: str) -> list[Any]:
    """Return the frames of ``frames`` whose payload names the operation ``op``."""
    return [frame for frame in frames if frame.payload.get("op") == op]


# --------------------------------------------------------------------------- the clock


class _MonotonicClock:
    """A monotonic reading a test moves by hand, so a recorded duration is exact.

    ``step`` is how far one read moves the reading: zero by default, so an action this
    module drives in one go records ``duration_ms == 0``, and a test that asserts a
    duration sets the step before the action starts. Every duration the action service
    records is measured on this seam rather than on wall time, which is what makes two
    runs of the same test agree to the millisecond.
    """

    def __init__(self) -> None:
        self.step: float = 0.0
        self._seconds: float = 0.0

    def __call__(self) -> float:
        """Return the reading and move it on by ``step``."""
        reading = self._seconds
        self._seconds += self.step
        return reading


@pytest.fixture
def now(clock: Any) -> datetime:
    """The instant this test's assertions are taken at: the injected clock's reading."""
    return clock.now


@pytest.fixture
def monotonic_clock() -> _MonotonicClock:
    """The monotonic reading ``app.services.actions`` measures a duration on."""
    return _MonotonicClock()


@pytest.fixture(autouse=True)
def injected_clock(
    clock: Any, monotonic_clock: _MonotonicClock, monkeypatch: pytest.MonkeyPatch
) -> _MonotonicClock:
    """Point the action service's two clock seams at this test's injected clock.

    ``app.services.actions._now`` stamps the cached container listing and every audit
    row's ``started_at``; ``_monotonic`` measures an action's duration. Both would
    otherwise read the process clock, which would make the five-second listing cache a
    function of how long the test took rather than of the test's own clock — a cache
    that expired mid-test would send a second ``docker.list`` and change the frame count
    these tests assert. They are clock seams, not business logic: every decision above
    them stays the real one.
    """

    def _now(moment: datetime | None = None) -> datetime:
        return clock.now if moment is None else moment

    monkeypatch.setattr(actions, "_now", _now)
    monkeypatch.setattr(actions, "_monotonic", monotonic_clock)
    return monotonic_clock


# ------------------------------------------------------------------- agent-side helpers


@pytest.fixture
def register_host(
    fake_registry: Any,
) -> Callable[..., list[dict[str, Any]]]:
    """Return a helper that puts a host's fake agent online with a scripted listing.

    ``fake_registry.register`` marks the host's control channel open and each positional
    listing becomes the answer to one ``docker.list`` request, in order: a test that
    reads the inventory twice scripts two. With no listing named the mixed one (a running
    container and a stopped one) is scripted, so a test states only what it cares about.
    Returns the first listing scripted, which is the one a single read answers with.
    """

    def _register_host(host: Any, *listings: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
        fake_registry.register(host.id)
        scripted = [list(listing) for listing in listings] or [_mixed_listing()]
        for listing in scripted:
            fake_registry.expect(hub_protocol.OP_DOCKER_LIST, {"containers": listing})
        return scripted[0]

    return _register_host


@pytest.fixture
def frames_for(fake_registry: Any) -> Callable[[Any], list[Any]]:
    """Return a helper reading the outgoing frames the fake recorded for one host.

    ``fake_registry.sent`` holds every frame the control plane built for a host, in the
    order it built them, and is the proof that an action produced exactly one frame — or
    that a refusal produced none.
    """

    def _frames_for(host: Any) -> list[Any]:
        host_id = host if isinstance(host, str) else host.id
        return [frame for recorded, frame in fake_registry.sent if recorded == host_id]

    return _frames_for


@pytest.fixture
def audit_rows() -> Callable[[Any], Awaitable[list[HostAction]]]:
    """Return a helper reading one host's ``host_actions`` rows through the session scope.

    The rows are read through ``app.db.session.session_scope`` rather than the test's own
    session so the read goes the way production code's does: the action service completes a
    stream's row in a transaction of its own, and this is what proves that commit landed.
    """

    async def _audit_rows(host: Any) -> list[HostAction]:
        host_id = host if isinstance(host, str) else host.id
        async with db_session_module.session_scope() as session:
            result = await session.execute(
                select(HostAction).where(HostAction.host_id == host_id).order_by(HostAction.id)
            )
            return list(result.scalars())

    return _audit_rows


# ---------------------------------------------------------------- the browser socket


@dataclass(frozen=True, slots=True)
class _Browser:
    """One signed-in operator as a browser holds them.

    ``headers`` is the bearer credential every HTTP call carries; ``cookie`` is the
    ``HttpOnly`` refresh cookie the same login set, which is how a socket handshake
    identifies *who* is connecting while its single-use ticket proves which surface they
    may open (plan 0.4.5, ``app.api.deps._socket_user``).
    """

    user: Any
    headers: dict[str, str]
    cookie: str


@pytest.fixture
async def browser(
    client: httpx.AsyncClient, make_user: Callable[..., Any], auth_headers: Callable[..., Any]
) -> _Browser:
    """Sign one operator in and keep the credential both halves of the API need.

    The bearer token comes from the real access-token signer and the cookie from the real
    ``POST /api/v1/auth/login``, so a change to either drops this module's socket tests
    instead of leaving them green against a credential the product no longer issues.
    """
    user = await make_user("operator", password=_SOCKET_ACTOR_PASSWORD)
    response = await client.post(
        f"{_API}/auth/login", json={"email": user.email, "password": _SOCKET_ACTOR_PASSWORD}
    )
    assert response.status_code == 200, f"login answered {response.status_code}: {response.text}"
    cookie = response.cookies.get(REFRESH_COOKIE_NAME)
    assert cookie, "login set no refresh cookie for the socket handshake to present"
    return _Browser(user=user, headers=await auth_headers(user), cookie=cookie)


def _log_route() -> APIWebSocketRoute:
    """Return the container-log socket route the router publishes."""
    for route in routes_containers.router.routes:
        if isinstance(route, APIWebSocketRoute) and route.path == _LOG_ROUTE_PATH:
            return route
    raise AssertionError(f"routes_containers publishes no socket at {_LOG_ROUTE_PATH}")


def _ticket_gate(route: APIWebSocketRoute) -> Callable[..., Awaitable[Any]]:
    """Return the ticket dependency the container-log route itself declares.

    Read off the route rather than built here: the resource, the parameter digest over
    the path and the ``operator`` role re-check are the route's own declaration, so a
    route that stopped declaring one would make this module fail instead of quietly
    testing a gate the product no longer applies. A second dependency added to the route
    fails the assertion too, rather than letting this module drive only the first one.
    """
    if len(route.dependant.dependencies) != 1:
        raise AssertionError(
            f"the container-log route declares {len(route.dependant.dependencies)} "
            "dependencies; this module resolves exactly the ticket gate"
        )
    return route.dependant.dependencies[0].call


def _park_browser(websocket: FakeWebSocket) -> None:
    """Make the doubled browser wait for a frame that never comes.

    ``routes_containers._relay_container_log`` races a browser reader against the host
    pump and takes whichever finishes first. ``FakeWebSocket.receive`` returns without
    ever suspending, so an empty inbound script would let the reader run straight to its
    ``WebSocketDisconnect`` before the pump had sent a frame, and the race would resolve
    on the iteration order of a set of finished tasks. A browser that types nothing blocks
    inside ``receive``; the double is given that same behaviour, and the relay cancels the
    waiting task in its own teardown exactly as it stops a real reader.
    """
    parked = asyncio.Event()

    async def _receive() -> dict[str, Any]:
        await parked.wait()
        raise WebSocketDisconnect(1000)

    websocket.receive = _receive


@pytest.fixture
def log_socket(fake_websocket: Callable[..., FakeWebSocket]) -> Callable[..., FakeWebSocket]:
    """Return a factory for the doubled browser socket of one container-log stream.

    ``fake_websocket`` builds the slice of Starlette's ``WebSocket`` the routes read —
    query string, headers, client and state. Four members the handshake reads are added
    here because the route and its ticket dependency reach for them: the ``URL`` a refusal
    record logs, the refresh cookie that identifies the signed-in user, the ``client_state``
    that decides whether a refusal accepts before it closes, and the path parameters the
    ticket's digest is computed over. ``receive`` is parked so nothing the browser types
    races the host's frames.
    """

    def _build(
        *,
        host_id: str,
        container_id: str,
        ticket: str | None = None,
        cookie: str | None = None,
        tail: int = 200,
        follow: bool = True,
    ) -> FakeWebSocket:
        path = _LOG_ROUTE_PATH.format(id=host_id, cid=container_id)
        query: dict[str, str] = {"tail": str(tail), "follow": "true" if follow else "false"}
        if ticket is not None:
            query["ticket"] = ticket
        websocket = fake_websocket(query=query, path=path)
        websocket.url = URL(f"ws://test{path}")
        websocket.cookies = {} if cookie is None else {REFRESH_COOKIE_NAME: cookie}
        websocket.client_state = WebSocketState.CONNECTING
        websocket.path_params = {"id": host_id, "cid": container_id}
        _park_browser(websocket)
        return websocket

    return _build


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


# ------------------------------------------------------------------------ inventory
#
# Plan 0.7.3 publishes the read; plan 0.4.3 says a listing is not audited; plan 0.7.5 says
# a host's dead container runtime degrades one surface and not the host.


async def test_listing_asks_the_host_once_and_returns_the_inventory_it_reported(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    frames_for: Callable[[Any], list[Any]],
    viewer_headers: dict[str, str],
) -> None:
    """One request, one ``docker.list`` frame, and the containers the host reported."""
    host, _token = await make_host()
    listing = register_host(host)

    response = await client.get(_containers_url(host.id), headers=viewer_headers)

    assert response.status_code == 200, response.text
    assert response.json() == listing, "the answer is the inventory the host reported, verbatim"
    for entry in response.json():
        assert set(entry) == {"id", "name", "image", "state", "status", "ports", "labels"}, (
            "every listed container carries the seven members plan 0.7.3 publishes"
        )
    frames = frames_for(host)
    assert len(frames) == 1, f"a listing is one request frame, got {len(frames)}"
    frame = frames[0]
    assert frame.type is hub_protocol.FrameType.REQUEST
    assert frame.id, "a request frame carries the id the agent echoes its answer with"
    assert frame.payload == {"op": hub_protocol.OP_DOCKER_LIST, "all": True}


@pytest.mark.parametrize(
    ("query", "all_flag", "expected_names", "expected_states"),
    [
        ("?all=true", True, ["sim-web", "sim-worker"], ["running", "exited"]),
        ("?all=false", False, ["sim-web"], ["running"]),
        ("", True, ["sim-web", "sim-worker"], ["running", "exited"]),
    ],
)
async def test_all_true_lists_stopped_containers_and_all_false_lists_running_ones(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    frames_for: Callable[[Any], list[Any]],
    viewer_headers: dict[str, str],
    query: str,
    all_flag: bool,
    expected_names: list[str],
    expected_states: list[str],
) -> None:
    """``?all=false`` asks for running containers; the default asks for the inventory.

    A host's daemon answers ``all=false`` with its running containers only, so the fake
    host is scripted with that answer; what the assertion is about is the ``all`` flag the
    backend puts on the frame and the listing the browser receives. The default includes
    the stopped containers because the inventory view is where an operator looks for what
    stopped (plan 0.1.2, ``routes_containers``).
    """
    host, _token = await make_host()
    register_host(host, _mixed_listing() if all_flag else [_running_container()])

    response = await client.get(f"{_containers_url(host.id)}{query}", headers=viewer_headers)

    assert response.status_code == 200, response.text
    entries = response.json()
    assert [entry["name"] for entry in entries] == expected_names
    assert [entry["state"] for entry in entries] == expected_states
    frames = frames_for(host)
    assert len(frames) == 1
    assert frames[0].payload == {"op": hub_protocol.OP_DOCKER_LIST, "all": all_flag}


async def test_a_listing_writes_no_audit_row(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    viewer_headers: dict[str, str],
    audit_rows: Callable[[Any], Awaitable[list[HostAction]]],
) -> None:
    """A read is not audited (plan 0.4.3): every open container panel polls it."""
    host, _token = await make_host()
    register_host(host, _mixed_listing(), _mixed_listing())

    for _ in range(2):
        response = await client.get(_containers_url(host.id), headers=viewer_headers)
        assert response.status_code == 200, response.text

    assert await audit_rows(host) == [], "a listing must leave no host_actions row"


async def test_an_offline_agent_answers_agent_offline_while_the_host_keeps_answering(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    fake_registry: Any,
    viewer_headers: dict[str, str],
    audit_rows: Callable[[Any], Awaitable[list[HostAction]]],
) -> None:
    """One dead channel degrades the container surface and nothing else (plan 0.7.5)."""
    host, _token = await make_host()
    fake_registry.expect_offline(host.id)

    refused = await client.get(_containers_url(host.id), headers=viewer_headers)

    _refused_with(refused, 503, ErrorCode.agent_offline)
    hosts = await client.get(f"{_API}/hosts", headers=viewer_headers)
    assert hosts.status_code == 200, hosts.text
    assert [row["id"] for row in hosts.json()] == [host.id]
    detail = await client.get(f"{_API}/hosts/{host.id}", headers=viewer_headers)
    assert detail.status_code == 200, detail.text
    assert detail.json()["host"]["id"] == host.id
    metrics = await client.get(
        f"{_API}/hosts/{host.id}/metrics",
        params={"family": "cpu", "from": "-1h"},
        headers=viewer_headers,
    )
    assert metrics.status_code == 200, metrics.text
    assert metrics.json()["series"] == []
    assert await audit_rows(host) == [], "a failed read is not an operator action"


async def test_a_viewer_may_read_the_inventory_and_an_anonymous_caller_is_refused(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    viewer_headers: dict[str, str],
) -> None:
    """The read surface is ``viewer`` and above (plan 0.7.3); no credential is ``401``."""
    host, _token = await make_host()
    register_host(host, _mixed_listing(), _mixed_listing())

    allowed = await client.get(_containers_url(host.id), headers=viewer_headers)
    assert allowed.status_code == 200, allowed.text
    anonymous = await client.get(_containers_url(host.id))

    _refused_with(anonymous, 401, ErrorCode.unauthorized)


# ----------------------------------------------------------------- lifecycle actions
#
# Plan 0.4.3: one typed frame naming only a container id the agent has just listed on
# that host, one audited row per action, and a refusal that reaches no host at all.


@pytest.mark.parametrize("action", ["start", "stop", "restart"])
async def test_each_lifecycle_verb_sends_one_typed_frame_and_answers_the_resulting_container(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    frames_for: Callable[[Any], list[Any]],
    fake_registry: Any,
    operator_headers: dict[str, str],
    action: str,
) -> None:
    """``start``, ``stop`` and ``restart`` are the whole lifecycle vocabulary."""
    host, _token = await make_host()
    register_host(host)
    fake_registry.expect(_VERBS[action], {"container": _action_container(action)})

    response = await client.post(
        _action_url(host.id, CONTAINER_A), json={"action": action}, headers=operator_headers
    )

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["container"] == _action_container(action), (
        "the answer carries the container as the agent now reports it"
    )
    assert isinstance(body["audit_id"], int), "the action names the row that records it"
    frames = frames_for(host)
    assert [frame.payload["op"] for frame in frames] == [
        hub_protocol.OP_DOCKER_LIST,
        _VERBS[action],
    ]
    frame = frames[1]
    assert frame.type is hub_protocol.FrameType.REQUEST
    assert frame.id, "a request frame carries the id the agent echoes its answer with"
    assert frame.payload == {"op": _VERBS[action], "container_id": CONTAINER_A}, (
        "the frame names the verb and the container id, and nothing else"
    )


@pytest.mark.parametrize("action", ["start", "stop", "restart"])
async def test_the_audit_row_names_the_actor_the_host_the_verb_a_digest_and_a_duration(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    fake_registry: Any,
    operator_headers: dict[str, str],
    users: Any,
    audit_rows: Callable[[Any], Awaitable[list[HostAction]]],
    now: datetime,
    action: str,
) -> None:
    """One ``host_actions`` row per action: who, where, which verb, digest, outcome, duration."""
    host, _token = await make_host()
    operator = await users.operator()
    register_host(host)
    fake_registry.expect(_VERBS[action], {"container": _action_container(action)})

    response = await client.post(
        _action_url(host.id, CONTAINER_A), json={"action": action}, headers=operator_headers
    )
    assert response.status_code == 200, response.text

    rows = await audit_rows(host)
    assert [row.id for row in rows] == [response.json()["audit_id"]], (
        "the audit_id the response carries names the row the action wrote"
    )
    row = rows[0]
    assert row.user_id == operator.id, "the actor is the signed-in operator"
    assert row.host_id == host.id
    assert row.action == f"container.{action}"
    assert row.args_digest == args_digest({"action": action, "container_id": CONTAINER_A})
    assert "container_id=" in row.args_summary, "the summary renders the arguments as key=value"
    assert len(row.args_summary) <= 200, "the summary is bounded"
    assert row.result == "ok"
    assert row.error is None
    assert row.duration_ms is not None, "an action that ran records its duration"
    assert row.duration_ms >= 0
    assert row.started_at == now, "the row is stamped from the injected clock"


async def test_two_identical_actions_keep_one_args_digest_and_write_two_rows(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    fake_registry: Any,
    operator_headers: dict[str, str],
    admin_headers: dict[str, str],
    users: Any,
    audit_rows: Callable[[Any], Awaitable[list[HostAction]]],
) -> None:
    """The digest is stable, which is what lets an operator correlate repeated operations.

    Three executions of one action by two actors: one ``args_digest``, three rows, and the
    actor on each row is the account that performed it.
    """
    host, _token = await make_host()
    operator = await users.operator()
    admin = await users.admin()
    register_host(host)
    for _ in range(3):
        fake_registry.expect(_VERBS["restart"], {"container": _action_container("restart")})

    responses = [
        await client.post(
            _action_url(host.id, CONTAINER_A), json={"action": "restart"}, headers=operator_headers
        ),
        await client.post(
            _action_url(host.id, CONTAINER_A), json={"action": "restart"}, headers=operator_headers
        ),
        await client.post(
            _action_url(host.id, CONTAINER_A), json={"action": "restart"}, headers=admin_headers
        ),
    ]

    assert [response.status_code for response in responses] == [200, 200, 200]
    rows = await audit_rows(host)
    assert len(rows) == 3, "each execution is its own row"
    assert {row.id for row in rows} == {response.json()["audit_id"] for response in responses}
    assert {row.args_digest for row in rows} == {
        args_digest({"action": "restart", "container_id": CONTAINER_A})
    }
    assert [row.user_id for row in rows] == [operator.id, operator.id, admin.id]


async def test_a_container_that_is_not_on_the_host_is_refused_before_any_frame_is_sent(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    frames_for: Callable[[Any], list[Any]],
    operator_headers: dict[str, str],
    audit_rows: Callable[[Any], Awaitable[list[HostAction]]],
) -> None:
    """An id that is not on *that* host is refused, audited ``denied`` and never framed."""
    host, _token = await make_host()
    register_host(host)
    listing = await client.get(_containers_url(host.id), headers=operator_headers)
    assert listing.status_code == 200, listing.text
    listed = len(frames_for(host))

    response = await client.post(
        _action_url(host.id, CONTAINER_ELSEWHERE), json={"action": "stop"}, headers=operator_headers
    )

    _refused_with(response, 404, ErrorCode.not_found)
    assert len(frames_for(host)) == listed, "no frame exists for a container the host never listed"
    rows = await audit_rows(host)
    assert [row.result for row in rows] == ["denied"]
    assert rows[0].action == "container.stop"
    assert rows[0].error == "container_not_on_host"
    assert rows[0].duration_ms == 0, "a refusal did no work to time"
    assert all(row.result != "ok" for row in rows)


@pytest.mark.parametrize("container_id", ["a" * 65, "A3F0" * 4])
async def test_a_malformed_container_id_is_refused_before_any_frame_is_sent(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    frames_for: Callable[[Any], list[Any]],
    operator_headers: dict[str, str],
    audit_rows: Callable[[Any], Awaitable[list[HostAction]]],
    container_id: str,
) -> None:
    """Too long, or outside Docker's lower-case alphabet: ``validation_error``, no frame."""
    host, _token = await make_host()
    register_host(host)

    response = await client.post(
        _action_url(host.id, container_id), json={"action": "start"}, headers=operator_headers
    )

    _refused_with(response, 400, ErrorCode.validation_error)
    assert frames_for(host) == [], "the gate runs before the host is asked anything"
    rows = await audit_rows(host)
    assert [row.result for row in rows] == ["denied"]
    assert rows[0].action == "container.start"
    assert rows[0].error == "invalid_container_id"
    assert all(row.result != "ok" for row in rows)


async def test_a_slash_in_a_container_id_never_reaches_the_handler(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    frames_for: Callable[[Any], list[Any]],
    operator_headers: dict[str, str],
    audit_rows: Callable[[Any], Awaitable[list[HostAction]]],
) -> None:
    """A shell-shaped id with a slash is refused before anything is sent, twice over.

    ``abc;rm -rf /`` cannot be a path segment at all: the ASGI server decodes the escaped
    slash, so no action route matches the path and the refusal is the API's own
    ``not_found`` envelope at ``405`` — the only other route the path reaches is the SPA
    catch-all, which answers GET. Nothing is framed and no row is written, because no
    handler ran; and :func:`app.security.allowlist.validate_container_id` refuses the same
    id directly (the case below), so an id of that shape is stopped at both gates.
    """
    host, _token = await make_host()
    register_host(host)

    response = await client.post(
        _action_url(host.id, "abc;rm -rf /"), json={"action": "start"}, headers=operator_headers
    )

    _refused_with(response, 405, ErrorCode.not_found)
    assert frames_for(host) == []
    assert await audit_rows(host) == []


@pytest.mark.parametrize("container_id", ["a" * 65, "A3F0" * 4, "abc;rm -rf /"])
def test_the_allowlist_refuses_every_malformed_id_shape(container_id: str) -> None:
    """Docker's alphabet and length range, asserted directly on the shared allowlist."""
    with pytest.raises(AppError) as raised:
        validate_container_id(container_id)
    assert raised.value.code is ErrorCode.validation_error


async def test_an_agent_error_surfaces_as_agent_error_and_is_audited_as_error(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    fake_registry: Any,
    operator_headers: dict[str, str],
    audit_rows: Callable[[Any], Awaitable[list[HostAction]]],
) -> None:
    """A host that refuses the verb answers ``502 agent_error`` and the state is unchanged."""
    host, _token = await make_host()
    register_host(host, _mixed_listing(), _mixed_listing())
    fake_registry.expect_error(_VERBS["stop"], "container stop failed")

    response = await client.post(
        _action_url(host.id, CONTAINER_A), json={"action": "stop"}, headers=operator_headers
    )

    error = _refused_with(response, 502, ErrorCode.agent_error)
    assert error["message"] == "container stop failed"
    rows = await audit_rows(host)
    assert [row.result for row in rows] == ["error"]
    assert rows[0].action == "container.stop"
    assert rows[0].error == "container stop failed", "the failure text is kept for the operator"
    assert all(row.result != "ok" for row in rows)
    listing = await client.get(_containers_url(host.id), headers=operator_headers)
    assert listing.status_code == 200, listing.text
    assert [entry["state"] for entry in listing.json() if entry["id"] == CONTAINER_A] == ["running"]


@pytest.mark.parametrize("action", ["start", "stop", "restart"])
async def test_a_viewer_is_forbidden_on_every_lifecycle_verb(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    frames_for: Callable[[Any], list[Any]],
    viewer_headers: dict[str, str],
    audit_rows: Callable[[Any], Awaitable[list[HostAction]]],
    action: str,
) -> None:
    """``operator`` and above (plan 0.7.3); a viewer's attempt reaches no host and no row."""
    host, _token = await make_host()
    register_host(host)

    response = await client.post(
        _action_url(host.id, CONTAINER_A), json={"action": action}, headers=viewer_headers
    )

    _refused_with(response, 403, ErrorCode.forbidden)
    assert frames_for(host) == [], "a role the surface does not allow asks the host nothing"
    assert await audit_rows(host) == []


async def test_an_unknown_container_on_an_unknown_host_answers_not_found(
    client: httpx.AsyncClient,
    operator_headers: dict[str, str],
    audit_rows: Callable[[Any], Awaitable[list[HostAction]]],
) -> None:
    """An id nobody minted is a ``404``, not a server error, and nothing is recorded."""
    unknown_host = new_ulid()

    response = await client.post(
        _action_url(unknown_host, CONTAINER_ELSEWHERE),
        json={"action": "start"},
        headers=operator_headers,
    )

    _refused_with(response, 404, ErrorCode.not_found)
    assert await audit_rows(unknown_host) == []


# ------------------------------------------------------------------------- image pull
#
# Plan 0.7.3 answers the pull with a stream of progress frames ending in one terminal
# frame; plan 0.4.3 makes the reference a validated value rather than text; plan 0.10.2
# row 3's negative is the shell metacharacter, refused and audited ``denied``.


async def test_a_pull_streams_progress_frames_and_ends_with_the_resolved_digest(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    frames_for: Callable[[Any], list[Any]],
    fake_registry: Any,
    operator_headers: dict[str, str],
    audit_rows: Callable[[Any], Awaitable[list[HostAction]]],
) -> None:
    """One ``docker.pull`` opener, progress frames, one terminal ``done`` carrying the digest."""
    host, _token = await make_host()
    register_host(host)
    fake_registry.script_stream(
        hub_protocol.OP_DOCKER_PULL,
        [
            {"id": "layer-1", "status": "Pulling fs layer"},
            {"id": "layer-1", "status": "Pull complete", "progress": "42/42"},
            {"digest": PULL_DIGEST},
        ],
    )

    response = await client.post(
        _pull_url(host.id), json={"reference": "nginx:1.27"}, headers=operator_headers
    )

    assert response.status_code == 200, response.text
    assert _pull_lines(response) == [
        {"type": "progress", "id": "layer-1", "status": "Pulling fs layer"},
        {"type": "progress", "id": "layer-1", "status": "Pull complete", "progress": "42/42"},
        {"type": "done", "digest": PULL_DIGEST},
    ]
    pulls = _frames_of(frames_for(host), hub_protocol.OP_DOCKER_PULL)
    assert len(pulls) == 1, f"a pull opens one stream, got {len(pulls)}"
    assert pulls[0].type is hub_protocol.FrameType.STREAM_OPEN
    assert pulls[0].stream_id, "a stream opener carries the id the agent tags its frames with"
    assert pulls[0].payload == {
        "op": hub_protocol.OP_DOCKER_PULL,
        "reference": "nginx:1.27",
    }
    rows = await audit_rows(host)
    assert [row.action for row in rows] == ["image.pull"]
    row = rows[0]
    assert row.result == "ok"
    assert row.duration_ms is not None, "the row is completed when the pull ends"
    assert row.args_digest == args_digest({"reference": "nginx:1.27"})
    assert "reference=nginx:1.27" in row.args_summary
    assert "digest=sha256:" in row.args_summary, "the resolved digest closes the row's summary"


async def test_a_digest_reference_is_pulled_as_one_validated_value(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    frames_for: Callable[[Any], list[Any]],
    fake_registry: Any,
    operator_headers: dict[str, str],
) -> None:
    """A registry-qualified digest reference travels verbatim (plan 0.4.3's grammar).

    The fake agent stands in for a host whose ``docker.registry_allowlist`` names
    ``ghcr.io``: that list is agent configuration (plan 0.4.2) and the control plane holds
    no copy of it, so the host here is one an administrator has widened.
    """
    host, _token = await make_host()
    register_host(host)
    reference = f"ghcr.io/org/app@{PULL_DIGEST}"
    fake_registry.script_stream(hub_protocol.OP_DOCKER_PULL, [{"digest": PULL_DIGEST}])

    response = await client.post(
        _pull_url(host.id), json={"reference": reference}, headers=operator_headers
    )

    assert response.status_code == 200, response.text
    assert _pull_lines(response) == [{"type": "done", "digest": PULL_DIGEST}]
    pulls = _frames_of(frames_for(host), hub_protocol.OP_DOCKER_PULL)
    assert [frame.payload["reference"] for frame in pulls] == [reference]


@pytest.mark.parametrize(
    "reference",
    ["nginx; rm -rf /", "nginx`whoami`", "nginx$(id)", "nginx 1.27"],
)
async def test_a_reference_carrying_shell_text_is_refused_and_audited_denied(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    frames_for: Callable[[Any], list[Any]],
    operator_headers: dict[str, str],
    audit_rows: Callable[[Any], Awaitable[list[HostAction]]],
    reference: str,
) -> None:
    """Plan 0.10.2 row 3's negative: no frame, ``validation_error``, a ``denied`` row."""
    host, _token = await make_host()
    register_host(host)

    response = await client.post(
        _pull_url(host.id), json={"reference": reference}, headers=operator_headers
    )

    _refused_with(response, 400, ErrorCode.validation_error)
    assert frames_for(host) == [], "a reference outside the grammar never becomes a frame"
    rows = await audit_rows(host)
    assert [row.result for row in rows] == ["denied"]
    assert rows[0].action == "image.pull"
    assert rows[0].error == "invalid_image_reference"
    assert rows[0].duration_ms == 0, "a refusal did no work to time"
    assert all(row.result != "ok" for row in rows)


async def test_a_pull_of_a_registry_off_the_hosts_allowlist_ends_with_the_agents_refusal(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    frames_for: Callable[[Any], list[Any]],
    fake_registry: Any,
    operator_headers: dict[str, str],
    audit_rows: Callable[[Any], Awaitable[list[HostAction]]],
    now: datetime,
) -> None:
    """The registry is the host's decision: its refusal is the stream's terminal frame.

    ``docker.registry_allowlist`` is the agent's configuration (plan 0.4.2) and the control
    plane holds no copy, so a reference that passes the grammar is framed and the answer is
    whatever the host says. A refusal closes the stream with an ``error`` frame carrying the
    agent's own code and completes the pull's row as ``error`` (``routes_containers``).
    """
    host, _token = await make_host()
    register_host(host)
    reference = "registry.example.test/app:1"
    fake_registry.script_stream(
        hub_protocol.OP_DOCKER_PULL, [], error="registry is not on the host's allowlist"
    )

    response = await client.post(
        _pull_url(host.id), json={"reference": reference}, headers=operator_headers
    )

    assert response.status_code == 200, response.text
    assert _pull_lines(response) == [
        {"type": "error", "error": "registry is not on the host's allowlist"}
    ]
    pulls = _frames_of(frames_for(host), hub_protocol.OP_DOCKER_PULL)
    assert [frame.payload["reference"] for frame in pulls] == [reference]
    rows = await audit_rows(host)
    assert [row.result for row in rows] == ["error"]
    assert rows[0].error == "registry is not on the host's allowlist"
    assert rows[0].started_at == now


def test_the_registry_rule_refuses_a_registry_outside_the_allowlist_and_admits_it_once_listed() -> (
    None
):
    """The reviewed mirror of the agent's rule, asserted in both directions.

    Nothing under ``app`` calls this on the request path: the list it is compared against
    is the host's own. What is asserted here is that the rule the agent applies has one
    reading on this side too — a registry outside the allowlist is refused with
    ``validation_error``, and the same reference passes once the host's list names it.
    """
    with pytest.raises(AppError) as raised:
        validate_registry("registry.example.test/app:1")
    assert raised.value.code is ErrorCode.validation_error

    assert validate_registry(
        "registry.example.test/app:1", ("docker.io", "registry.example.test")
    ) == ("registry.example.test")
    assert (
        validate_registry(f"ghcr.io/org/app@{PULL_DIGEST}", ("docker.io", "ghcr.io")) == "ghcr.io"
    )
    assert validate_registry("nginx:1.27") == "docker.io"


async def test_a_viewer_may_not_pull_an_image(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    frames_for: Callable[[Any], list[Any]],
    viewer_headers: dict[str, str],
    audit_rows: Callable[[Any], Awaitable[list[HostAction]]],
) -> None:
    """A pull changes a host, so the surface is ``operator`` and above (plan 0.7.3)."""
    host, _token = await make_host()
    register_host(host)

    response = await client.post(
        _pull_url(host.id), json={"reference": "nginx:1.27"}, headers=viewer_headers
    )

    _refused_with(response, 403, ErrorCode.forbidden)
    assert frames_for(host) == []
    assert await audit_rows(host) == []


async def test_a_pull_against_a_host_with_no_channel_is_audited_and_answers_agent_offline(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    fake_registry: Any,
    operator_headers: dict[str, str],
    audit_rows: Callable[[Any], Awaitable[list[HostAction]]],
) -> None:
    """A pull that could not start is an HTTP error, not an empty stream (plan 0.7.5)."""
    host, _token = await make_host()
    fake_registry.expect_offline(host.id)

    response = await client.post(
        _pull_url(host.id), json={"reference": "nginx:1.27"}, headers=operator_headers
    )

    _refused_with(response, 503, ErrorCode.agent_offline)
    rows = await audit_rows(host)
    assert [row.result for row in rows] == ["error"]
    assert rows[0].action == "image.pull"
    assert rows[0].error == "agent offline"


async def test_the_host_action_limit_answers_429_with_retry_after_and_recovers_with_the_clock(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    fake_registry: Any,
    operator_headers: dict[str, str],
    audit_rows: Callable[[Any], Awaitable[list[HostAction]]],
    clock: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Thirty host actions a minute per user (plan 0.7.3), paced by the injected clock."""
    host, _token = await make_host()
    register_host(host)
    monkeypatch.setattr(deps_module, "limiter", Limiter(clock=lambda: clock.now.timestamp()))
    limit, _window = HOST_ACTIONS_PER_USER
    for _ in range(limit + 1):
        fake_registry.expect(_VERBS["restart"], {"container": _action_container("restart")})

    for _ in range(limit):
        allowed = await client.post(
            _action_url(host.id, CONTAINER_A), json={"action": "restart"}, headers=operator_headers
        )
        assert allowed.status_code == 200, allowed.text

    refused = await client.post(
        _action_url(host.id, CONTAINER_A), json={"action": "restart"}, headers=operator_headers
    )

    _refused_with(refused, 429, ErrorCode.rate_limited)
    assert refused.headers["Retry-After"] == "2", (
        "half a token a second means two seconds to the next action"
    )
    assert len(await audit_rows(host)) == limit, "a throttled request never reaches the service"

    clock.advance(2)
    recovered = await client.post(
        _action_url(host.id, CONTAINER_A), json={"action": "restart"}, headers=operator_headers
    )
    assert recovered.status_code == 200, recovered.text


# --------------------------------------------------------------- container log socket
#
# Plan 0.7.3's socket, plan 0.4.5's single-use ticket and close codes, plan 0.4.3's rule
# that the session is audited and its lines are not.


async def test_the_log_socket_relays_the_host_frames_and_ends_with_the_end_frame(
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    frames_for: Callable[[Any], list[Any]],
    fake_registry: Any,
    log_socket: Callable[..., FakeWebSocket],
    browser: _Browser,
    mint_ticket: Callable[..., Any],
    audit_rows: Callable[[Any], Awaitable[list[HostAction]]],
    monotonic_clock: _MonotonicClock,
) -> None:
    """Each line becomes a ``log`` frame, one ``end`` frame closes the stream, then ``1000``."""
    host, _token = await make_host()
    register_host(host)
    fake_registry.script_stream(
        hub_protocol.OP_DOCKER_LOGS, [{"line": "GET / 200"}, {"line": "GET /healthz 200"}]
    )
    # The duration the audit row records is measured on the monotonic seam, so stepping it
    # once per read makes the recorded duration an exact 1.5 seconds.
    monotonic_clock.step = 1.5
    ticket = await mint_ticket(
        "containers", {"host_id": host.id, "container_id": CONTAINER_A}, headers=browser.headers
    )
    websocket = log_socket(
        host_id=host.id, container_id=CONTAINER_A, ticket=ticket, cookie=browser.cookie
    )

    await _drive_log_socket(websocket, host_id=host.id, container_id=CONTAINER_A)

    assert websocket.accepted is True, "the socket is accepted before any frame exists"
    assert websocket.sent == [
        {"type": "log", "line": "GET / 200"},
        {"type": "log", "line": "GET /healthz 200"},
        {"type": "end", "line": None, "reason": "stream_ended"},
    ]
    assert_close_code(websocket, 1000)
    logs = _frames_of(frames_for(host), hub_protocol.OP_DOCKER_LOGS)
    assert len(logs) == 1, f"one stream is opened per socket, got {len(logs)}"
    assert logs[0].type is hub_protocol.FrameType.STREAM_OPEN
    assert logs[0].stream_id
    assert logs[0].payload == {
        "op": hub_protocol.OP_DOCKER_LOGS,
        "container_id": CONTAINER_A,
        "tail": 200,
        "follow": True,
    }
    assert [frame.payload["op"] for frame in frames_for(host)] == [
        hub_protocol.OP_DOCKER_LIST,
        hub_protocol.OP_DOCKER_LOGS,
    ]
    rows = await audit_rows(host)
    assert [row.action for row in rows] == ["container.logs"]
    row = rows[0]
    assert row.user_id == browser.user.id
    assert row.result == "ok"
    assert row.duration_ms == 1500, "the row is closed with the time the operator watched"
    assert row.args_digest == args_digest(
        {"container_id": CONTAINER_A, "follow": True, "tail": 200}
    )
    assert f"container_id={CONTAINER_A}" in row.args_summary
    assert "reason=stream_ended" in row.args_summary, "the row says how the read ended"
    assert "tail=200" in row.args_summary
    assert row.args_summary.count('"') == 0, "the summary renders values, never quoted payloads"
    assert "GET / 200" not in row.args_summary, "no line the daemon emitted is audited"


async def test_a_reused_ticket_closes_4401_before_anything_is_forwarded(
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    frames_for: Callable[[Any], list[Any]],
    fake_registry: Any,
    log_socket: Callable[..., FakeWebSocket],
    browser: _Browser,
    mint_ticket: Callable[..., Any],
) -> None:
    """A ticket is single-use: the table drops it on first consume (plan 0.4.5)."""
    host, _token = await make_host()
    register_host(host)
    fake_registry.script_stream(hub_protocol.OP_DOCKER_LOGS, [{"line": "first"}])
    ticket = await mint_ticket(
        "containers", {"host_id": host.id, "container_id": CONTAINER_A}, headers=browser.headers
    )
    first = log_socket(
        host_id=host.id, container_id=CONTAINER_A, ticket=ticket, cookie=browser.cookie
    )
    await _drive_log_socket(first, host_id=host.id, container_id=CONTAINER_A)
    assert_close_code(first, 1000)
    opened = len(frames_for(host))

    second = log_socket(
        host_id=host.id, container_id=CONTAINER_A, ticket=ticket, cookie=browser.cookie
    )
    await _drive_log_socket(second, host_id=host.id, container_id=CONTAINER_A)

    assert second.sent == [], "a spent ticket forwards nothing"
    assert second.accepted is True, "the handshake is accepted so the code reaches the browser"
    assert_close_code(second, 4401)
    assert len(frames_for(host)) == opened, "a spent ticket opens no stream on the host"


async def test_a_ticket_minted_for_another_container_closes_4403(
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    frames_for: Callable[[Any], list[Any]],
    log_socket: Callable[..., FakeWebSocket],
    browser: _Browser,
    mint_ticket: Callable[..., Any],
) -> None:
    """A ticket is bound to the host and container it was minted for (plan 0.4.5)."""
    host, _token = await make_host()
    register_host(host)
    ticket = await mint_ticket(
        "containers", {"host_id": host.id, "container_id": CONTAINER_B}, headers=browser.headers
    )
    websocket = log_socket(
        host_id=host.id, container_id=CONTAINER_A, ticket=ticket, cookie=browser.cookie
    )

    await _drive_log_socket(websocket, host_id=host.id, container_id=CONTAINER_A)

    assert websocket.sent == []
    assert_close_code(websocket, 4403)
    assert frames_for(host) == [], "the socket never reached the host"


async def test_a_missing_ticket_closes_4401(
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    frames_for: Callable[[Any], list[Any]],
    log_socket: Callable[..., FakeWebSocket],
    browser: _Browser,
) -> None:
    """No ``?ticket=`` is ``4401``, whatever cookie the handshake carries."""
    host, _token = await make_host()
    register_host(host)
    websocket = log_socket(host_id=host.id, container_id=CONTAINER_A, cookie=browser.cookie)

    await _drive_log_socket(websocket, host_id=host.id, container_id=CONTAINER_A)

    assert websocket.sent == []
    assert_close_code(websocket, 4401)
    assert frames_for(host) == []


async def test_a_ticket_minted_for_another_user_closes_4403(
    make_host: Callable[..., Any],
    register_host: Callable[..., list[dict[str, Any]]],
    frames_for: Callable[[Any], list[Any]],
    log_socket: Callable[..., FakeWebSocket],
    browser: _Browser,
    mint_ticket_for_other_user: Callable[..., Any],
) -> None:
    """The ticket names its caller: another account's ticket is ``4403`` (plan 0.4.5)."""
    host, _token = await make_host()
    register_host(host)
    ticket = await mint_ticket_for_other_user(
        "containers",
        {"host_id": host.id, "container_id": CONTAINER_A},
        role="operator",
    )
    websocket = log_socket(
        host_id=host.id, container_id=CONTAINER_A, ticket=ticket, cookie=browser.cookie
    )

    await _drive_log_socket(websocket, host_id=host.id, container_id=CONTAINER_A)

    assert websocket.sent == []
    assert_close_code(websocket, 4403)
    assert frames_for(host) == []
