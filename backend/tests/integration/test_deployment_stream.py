"""Integration tests for the deployment progress socket's pooled-connection footprint.

``WS /api/v1/deployments/{id}/stream`` relays one deployment's output to an operator for
as long as the run lasts, and plan 0.4.5 gives a browser socket a lifetime of its own: it
lives until it is closed or the user logs out. A socket that kept a session open while it
waited would therefore pin a pooled connection for that whole time — the handshake's
lookup session from ``app.api.deps.ticket_dependency`` plus the route's own session around
``app.services.deployments.stream`` — out of the thirty the process pool holds
(``app.db.session.POOL_SIZE`` 10 + ``MAX_OVERFLOW`` 20). A handful of open deployment tabs
would starve every other request of a connection.

The claim is asserted where it can be observed: on the pool itself. The suite drives the
real ASGI application over the websocket protocol with raw ``send``/``receive`` callables,
against a pool of exactly two connections (``pool_size=2, max_overflow=0``) opened over the
migrated test database. While the socket is accepted and the relay waits on a live run,
every connection of that pool must be free: ``engine.pool.checkedout() == 0``. The frames
the socket then sends and its ``1000`` close show the same socket still delivers the run.

The harness is the shared one in ``tests/conftest.py``: the schema is the one the Alembic
migrations build and it is truncated around every test, the host, operator, target and
deployment come from the shared factories, and the operator's session cookie is the one a
real login sets. This module replaces only the three ``session_scope`` seams the socket
touches — the handshake's, the route's and the service's — with scopes over the
two-connection pool, so every checkout a socket causes is visible in
``engine.pool.checkedout()``.

Three further cases cover the route's id and failure contract on the same harness: an id
outside the signed 64-bit range of ``deployments.id`` is refused by FastAPI's parameter
validation before the accept (close ``1008``) and never reaches the driver, an in-range id
that names no row closes the accepted socket ``4404``, and an ``AppError`` out of the
relay closes ``1011`` after a warning that carries ``deployment_id`` and ``error_code``
as structured fields.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.api import deps, routes_deployments
from app.api.deps import REFRESH_COOKIE_NAME
from app.db.models import Deployment
from app.db.session import get_session
from app.main import JsonLogFormatter
from app.schemas.common import AppError, ErrorCode
from app.security.tickets import TicketResource, tickets
from app.services import deployments
from tests.conftest import TEST_USER_PASSWORD, login, refresh_cookie

pytestmark = pytest.mark.integration

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_NAME = "sim-host-a"
COMMIT_ONE = "1" * 40
COMMIT_TWO = "2" * 40

# The bounded poll every wait below uses: each poll yields to the event loop so the
# handler's own database round trip runs between polls, and a millisecond pause keeps a
# slow round trip from spinning the loop. Every state waited on is set by a coroutine
# already running on this loop, so the wait is a few milliseconds in practice; the ceiling
# only bounds a genuine failure.
WAIT_POLLS = 10_000
POLL_PAUSE_SECONDS = 0.001
# The ceiling on waiting for the handler to finish once the terminal frame is published.
WAIT_SECONDS = 10.0


# ------------------------------------------------------------------------------- fixtures


@dataclass
class _Deployment:
    """The seeded rows and the credential one progress-socket conversation uses."""

    host_id: str
    operator_id: int
    deployment_id: int
    cookie: str


@dataclass
class _Socket:
    """One websocket conversation running on the app's ASGI callable."""

    sent: list[dict[str, Any]]
    task: asyncio.Task[None]


@pytest.fixture
async def stream_pool(test_database_url: str) -> AsyncIterator[AsyncEngine]:
    """A two-connection pool on the migrated test database: the socket's only session source.

    The pool holds two connections and no overflow: those two are exactly what the unfixed
    socket pinned, so any checkout left open while the socket waits is both visible in
    ``pool.checkedout()`` and enough to exhaust this pool.
    """
    engine = create_async_engine(test_database_url, pool_size=2, max_overflow=0)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest.fixture
async def deployment(
    db_session: AsyncSession,
    client: Any,
    users: Any,
    make_host: Callable[..., Any],
    make_deployment_target: Callable[..., Any],
) -> _Deployment:
    """Seed one host, one operator, one target and one live deployment behind a real session."""
    operator = await users.operator()
    host, _token = await make_host(name=HOST_NAME)
    target = await make_deployment_target(host)
    row = Deployment(
        host_id=host.id,
        target_id=target.id,
        requested_by=operator.id,
        kind="deploy",
        from_sha=COMMIT_ONE,
        to_sha=None,
        status="running",
        started_at=NOW,
        finished_at=None,
        output_excerpt=None,
    )
    db_session.add(row)
    await db_session.commit()
    await db_session.refresh(row)

    response = await login(client, operator.email, TEST_USER_PASSWORD)
    cookie = refresh_cookie(response)
    assert cookie is not None, "the login answered no refresh cookie"
    return _Deployment(
        host_id=host.id,
        operator_id=int(operator.id),
        deployment_id=int(row.id),
        cookie=cookie,
    )


@asynccontextmanager
async def _scope_over(factory: async_sessionmaker[AsyncSession]) -> AsyncIterator[AsyncSession]:
    """Open a session over ``factory`` the way ``app.db.session.session_scope`` does.

    A normal exit commits, an exception rolls back and is re-raised unchanged, and the
    session is closed on both paths — the same contract the production scope keeps, over
    the two-connection pooled engine. ``deployments.stream`` closes the session itself
    after its one row read, so the commit and the second close on this exit are the
    no-ops a closed SQLAlchemy session accepts.
    """

    async with factory() as scoped:
        try:
            yield scoped
            await scoped.commit()
        except BaseException:
            await scoped.rollback()
            raise


@pytest.fixture
def app(
    app_instance: FastAPI,
    stream_pool: AsyncEngine,
    deployment: _Deployment,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[FastAPI]:
    """Return the application with every session seam pointed at the two-connection pool.

    ``ticket_dependency`` opens its own session for the handshake lookup through
    ``app.api.deps.session_scope``, the route opens one for the relay through its own
    imported name, and the service's task path uses ``app.services.deployments``'s; all
    three are wired to the pooled engine so every checkout the socket causes is visible in
    ``stream_pool.pool.checkedout()``. ``get_session`` is overridden too: the handshake took
    that request-scoped dependency before the fix, so a regression to it would authenticate
    from this pool and pin the second connection the assertion below rejects.
    """
    del deployment
    deployments.reset_deployments_state()
    factory = async_sessionmaker(bind=stream_pool, expire_on_commit=False)

    monkeypatch.setattr(deps, "session_scope", lambda: _scope_over(factory))
    monkeypatch.setattr(routes_deployments, "session_scope", lambda: _scope_over(factory))
    monkeypatch.setattr(deployments, "session_scope", lambda: _scope_over(factory))

    async def request_scoped() -> AsyncIterator[AsyncSession]:
        async with factory() as session:
            yield session

    app_instance.dependency_overrides[get_session] = request_scoped
    yield app_instance
    deployments.reset_deployments_state()


# --------------------------------------------------------------------------- harness


async def _mint_stream_ticket(user: Any) -> str:
    """Mint one single-use ``stream`` ticket for ``user``, as the dashboard does."""
    ticket = await tickets.mint(user.id, TicketResource.stream, role=user.role)
    return ticket.value


def _scope(
    deployment: _Deployment, *, ticket: str, deployment_id: int | None = None
) -> dict[str, Any]:
    """Return the ASGI websocket scope one authenticated progress-socket handshake uses."""
    target = deployment.deployment_id if deployment_id is None else deployment_id
    path = f"/api/v1/deployments/{target}/stream"
    headers = [
        (b"host", b"testserver"),
        (b"connection", b"upgrade"),
        (b"sec-websocket-version", b"13"),
        (b"cookie", f"{REFRESH_COOKIE_NAME}={deployment.cookie}".encode()),
    ]
    return {
        "type": "websocket",
        "asgi": {"version": "3.0", "spec_version": "2.4"},
        "http_version": "1.1",
        "scheme": "ws",
        "path": path,
        "raw_path": path.encode("ascii"),
        "root_path": "",
        "query_string": f"ticket={ticket}".encode("ascii"),
        "headers": headers,
        "client": ("127.0.0.1", 50000),
        "server": ("testserver", 80),
        "subprotocols": [],
        "state": {},
        "extensions": {},
    }


def _open_socket(app: FastAPI, scope: dict[str, Any]) -> _Socket:
    """Start one websocket conversation and return the handler task and its sent messages."""
    sent: list[dict[str, Any]] = []
    connected = False

    async def receive() -> dict[str, Any]:
        nonlocal connected
        if not connected:
            connected = True
            return {"type": "websocket.connect"}
        raise AssertionError("the progress socket must not read after the handshake")

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    task = asyncio.create_task(app(scope, receive, send))
    return _Socket(sent=sent, task=task)


async def _until(predicate: Callable[[], bool], *, what: str) -> None:
    """Poll until ``predicate`` holds, failing after :data:`WAIT_POLLS` polls."""
    for _ in range(WAIT_POLLS):
        if predicate():
            return
        await asyncio.sleep(POLL_PAUSE_SECONDS)
    raise AssertionError(f"timed out waiting for {what}")


async def _message(socket: _Socket, index: int) -> dict[str, Any]:
    """Wait until the handler has sent message ``index`` and return it."""
    await _until(lambda: len(socket.sent) > index, what=f"websocket message {index}")
    return socket.sent[index]


def _subscriber_count(deployment_id: int) -> int:
    """Return how many readers the deployment's broadcast currently has attached."""
    channel = deployments._channels.get(deployment_id)
    return 0 if channel is None else channel.subscriber_count


def _hold_runner(deployment_id: int) -> asyncio.Task[None]:
    """Put a never-finishing task in the module's table so ``stream()`` sees a live run.

    ``app.services.deployments._runner_present`` then answers ``True`` and the subscriber
    blocks on its queue for as long as the test keeps the task alive, exactly as it would
    during a real deploy.
    """
    stop = asyncio.Event()

    async def _run() -> None:
        await stop.wait()

    task = asyncio.create_task(_run(), name=f"deployment-{deployment_id}")
    deployments._tasks[deployment_id] = task
    return task


async def _release_runner(deployment_id: int, task: asyncio.Task[None]) -> None:
    """Forget and cancel the held runner so no task outlives the test."""
    deployments._tasks.pop(deployment_id, None)
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task


async def _close_socket(socket: _Socket) -> None:
    """Cancel a still-running conversation and await it, so no session outlives the test.

    Cancelling unwinds the handler's own cleanup — the relay's ``aclosing``, the route's
    session scope and the handshake dependency's session scope — which is what releases the
    pooled connections while the test still holds the pool. Without it a failed assertion
    would leave the socket's transaction open.
    """
    if not socket.task.done():
        socket.task.cancel()
    with suppress(asyncio.CancelledError):
        await socket.task


# ------------------------------------------------------------------------------ the test


async def test_the_progress_socket_pins_no_pooled_connection_while_it_waits(
    app: FastAPI, deployment: _Deployment, stream_pool: AsyncEngine, users: Any
) -> None:
    """An open deployment socket holds no pooled connection while it waits on a live run.

    The socket is accepted, authenticated by a real ticket, and subscribed to the run's
    broadcast; at that moment the two-connection pool is fully free (``checkedout() == 0``
    — the unfixed handshake session and route session held it at two). A live output frame
    and the terminal status then reach the browser in order and the socket closes ``1000``,
    with the pool still fully free afterwards.
    """
    ticket = await _mint_stream_ticket(await users.operator())
    runner = _hold_runner(deployment.deployment_id)
    socket = _open_socket(app, _scope(deployment, ticket=ticket))
    try:
        accepted = await _message(socket, 0)
        assert accepted["type"] == "websocket.accept"

        await _until(
            lambda: _subscriber_count(deployment.deployment_id) == 1,
            what="the relay to subscribe to the deployment's broadcast",
        )
        assert stream_pool.pool.checkedout() == 0, (
            "the accepted deployment socket pinned a pooled connection while waiting"
        )

        deployments._publish_output(deployment.deployment_id, "fetch origin", "stdout")
        output = await _message(socket, 1)
        assert output["type"] == "websocket.send"
        assert json.loads(output["text"]) == {
            "type": "output",
            "line": "fetch origin",
            "stream": "stdout",
        }

        deployments._publish_terminal(
            deployment.deployment_id,
            deployment.host_id,
            deployments._Outcome(status="succeeded", to_sha=COMMIT_TWO),
        )
        await asyncio.wait_for(socket.task, timeout=WAIT_SECONDS)

        assert [message["type"] for message in socket.sent] == [
            "websocket.accept",
            "websocket.send",
            "websocket.send",
            "websocket.close",
        ]
        assert json.loads(socket.sent[2]["text"]) == {
            "type": "status",
            "status": "succeeded",
            "to_sha": COMMIT_TWO,
        }
        assert socket.sent[3] == {"type": "websocket.close", "code": 1000, "reason": ""}
        assert stream_pool.pool.checkedout() == 0
    finally:
        await _close_socket(socket)
        await _release_runner(deployment.deployment_id, runner)


# ---------------------------------------------------------------------------- the id bound


@pytest.mark.parametrize("deployment_id", [0, 1 << 63])
async def test_an_id_outside_the_signed_64_bit_range_is_refused_before_the_accept(
    app: FastAPI, deployment: _Deployment, stream_pool: AsyncEngine, users: Any, deployment_id: int
) -> None:
    """A deployment id the bigint column cannot hold closes ``1008`` with no accept.

    FastAPI's websocket parameter validation rejects the id before the handler runs, so
    the framework answers ``websocket.close`` ``1008`` without accepting the socket —
    uvicorn turns that into an HTTP 403 handshake rejection — and the driver never binds
    a value outside the signed 64-bit range ``deployments.id`` holds.
    """
    ticket = await _mint_stream_ticket(await users.operator())
    socket = _open_socket(app, _scope(deployment, ticket=ticket, deployment_id=deployment_id))
    await asyncio.wait_for(socket.task, timeout=WAIT_SECONDS)

    assert [message["type"] for message in socket.sent] == ["websocket.close"]
    assert socket.sent[0]["code"] == 1008
    assert socket.sent[0]["reason"]
    assert stream_pool.pool.checkedout() == 0


@pytest.mark.parametrize("deployment_id", [999999, (1 << 63) - 1])
async def test_an_in_range_id_naming_no_deployment_closes_4404(
    app: FastAPI, deployment: _Deployment, stream_pool: AsyncEngine, users: Any, deployment_id: int
) -> None:
    """An in-range id that names no row is accepted and then closed ``4404``.

    The signed 64-bit maximum is inclusive, so the handshake is accepted and the
    documented close code for a missing deployment reaches the browser.
    """
    ticket = await _mint_stream_ticket(await users.operator())
    socket = _open_socket(app, _scope(deployment, ticket=ticket, deployment_id=deployment_id))
    await asyncio.wait_for(socket.task, timeout=WAIT_SECONDS)

    assert [message["type"] for message in socket.sent] == [
        "websocket.accept",
        "websocket.close",
    ]
    assert socket.sent[1] == {"type": "websocket.close", "code": 4404, "reason": ""}
    assert stream_pool.pool.checkedout() == 0


# ------------------------------------------------------------------ the failure contract


async def test_an_unexpected_stream_failure_closes_1011_and_logs_structured_fields(
    app: FastAPI,
    deployment: _Deployment,
    stream_pool: AsyncEngine,
    users: Any,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """An ``AppError`` out of the relay closes ``1011`` after a structured warning.

    The warning keeps its readable message and carries the deployment id and the error
    code as ``extra`` members, which ``app.main.JsonLogFormatter`` emits under their own
    keys beside ``ts``, ``level``, ``logger`` and ``message`` so a collector filters on
    them without parsing prose (plan 0.14.1). The failure carries no secret: an integer id
    and an :class:`app.schemas.common.ErrorCode` token.
    """

    async def _broken_stream(session: AsyncSession, deployment_id: int) -> AsyncIterator[Any]:
        raise AppError(
            code=ErrorCode.agent_error,
            message="the agent refused the deployment stream",
            status_code=502,
        )
        yield  # pragma: no cover - makes this an async generator

    monkeypatch.setattr(deployments, "stream", _broken_stream)
    ticket = await _mint_stream_ticket(await users.operator())
    socket = _open_socket(app, _scope(deployment, ticket=ticket))
    with caplog.at_level(logging.WARNING, logger="app.api.routes_deployments"):
        await asyncio.wait_for(socket.task, timeout=WAIT_SECONDS)

    assert [message["type"] for message in socket.sent] == [
        "websocket.accept",
        "websocket.close",
    ]
    assert socket.sent[1] == {"type": "websocket.close", "code": 1011, "reason": ""}

    records = [record for record in caplog.records if record.name == "app.api.routes_deployments"]
    assert len(records) == 1
    record = records[0]
    assert record.levelname == "WARNING"
    assert record.deployment_id == deployment.deployment_id
    assert record.error_code == "agent_error"
    assert record.getMessage() == (
        f"deployment stream {deployment.deployment_id} could not continue: agent_error"
    )

    payload = json.loads(JsonLogFormatter().format(record))
    assert payload["level"] == "WARNING"
    assert payload["logger"] == "app.api.routes_deployments"
    assert payload["deployment_id"] == deployment.deployment_id
    assert payload["error_code"] == "agent_error"
    assert set(payload) == {
        "ts",
        "level",
        "logger",
        "message",
        "deployment_id",
        "error_code",
    }
    assert "the agent refused the deployment stream" not in json.dumps(payload)
    assert stream_pool.pool.checkedout() == 0
