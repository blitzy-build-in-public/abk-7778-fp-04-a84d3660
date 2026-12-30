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
against a private PostgreSQL schema whose pool holds exactly two connections
(``pool_size=2, max_overflow=0``). While the socket is accepted and the relay waits on a
live run, every connection of that pool must be free: ``engine.pool.checkedout() == 0``.
The frames the socket then sends and its ``1000`` close show the same socket still
delivers the run.

Authentication is real rather than stubbed: an operator user, a live ``sessions`` row whose
``refresh_hash`` is ``hash_password`` of the cookie's secret, the refresh cookie
:func:`app.security.jwt.format_refresh_cookie` formats from that pair, and a single-use
``stream`` ticket minted by the module-level ticket store and presented as ``?ticket=``.
The run is held open by a never-finishing task in ``app.services.deployments._tasks``, so
the subscriber blocks on its queue exactly as it would during a real deploy.

Three further cases cover the route's id and failure contract on the same harness: an id
outside the signed 64-bit range of ``deployments.id`` is refused by FastAPI's parameter
validation before the accept (close ``1008``) and never reaches the driver, an in-range id
that names no row closes the accepted socket ``4404``, and an ``AppError`` out of the
relay closes ``1011`` after a warning that carries ``deployment_id`` and ``error_code``
as structured fields.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is unset, so
a unit-only run needs no database.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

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

from app.agent_hub.protocol import Frame
from app.api import deps, routes_deployments
from app.api.deps import REFRESH_COOKIE_NAME
from app.db.models import Base, Deployment, DeploymentTarget, Host, User
from app.db.models import Session as SessionRow
from app.db.session import get_session
from app.main import JsonLogFormatter
from app.schemas.common import AppError, ErrorCode
from app.security.jwt import format_refresh_cookie
from app.security.passwords import hash_password
from app.security.tickets import TicketResource, reset_tickets, tickets
from app.services import deployments, realtime

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (plan 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
HOST_NAME = "sim-host-a"
COMMIT_ONE = "1" * 40
COMMIT_TWO = "2" * 40

# Assembled at run time so no credential-shaped literal sits in this file; this is a test
# refresh secret, never a deployed one.
REFRESH_SECRET = "integration-deployment-stream" + "-secret" * 8

# The bounded poll every wait below uses: each poll yields to the event loop so the
# handler's own database round trip runs between polls, and a millisecond pause keeps a
# slow round trip from spinning the loop. Every state waited on is set by a coroutine
# already running on this loop, so the wait is a few milliseconds in practice; the ceiling
# only bounds a genuine failure.
WAIT_POLLS = 10_000
POLL_PAUSE_SECONDS = 0.001
# The ceiling on waiting for the handler to finish once the terminal frame is published.
WAIT_SECONDS = 10.0


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the deployment stream tests need a real PostgreSQL")
    scheme, separator, remainder = raw.partition("://")
    if separator == "" or remainder == "":
        pytest.skip(f"{DSN_ENV} is not a PostgreSQL DSN: cannot run the integration suite")
    if scheme == "postgresql+asyncpg":
        return raw
    if scheme in {"postgresql", "postgres"}:
        return f"postgresql+asyncpg://{remainder}"
    pytest.skip(f"{DSN_ENV} names another driver: the integration suite needs PostgreSQL")


# ------------------------------------------------------------------------------- fakes


class _FakeRegistry:
    """The agent registry the service reads a host's connection from.

    The progress socket never reaches the agent, so nothing here is opened: the fake exists
    so the module's registry seam points inside this test and an unexpected call fails
    loudly instead of finding the real process-wide registry.
    """

    def is_connected(self, host_id: str) -> bool:
        return False

    def open_stream(self, host_id: str, frame: Frame) -> Any:
        raise AssertionError("the progress socket opened an agent stream")


# ------------------------------------------------------------------------------- fixture


@dataclass
class _Database:
    """The pool, session factory and seeded rows one test works with."""

    engine: AsyncEngine
    factory: async_sessionmaker[AsyncSession]
    host_id: str
    operator_id: int
    deployment_id: int
    cookie: str


@dataclass
class _Socket:
    """One websocket conversation running on the app's ASGI callable."""

    sent: list[dict[str, Any]]
    task: asyncio.Task[None]


@asynccontextmanager
async def _scope_over(factory: async_sessionmaker[AsyncSession]) -> AsyncIterator[AsyncSession]:
    """Open a session over ``factory`` the way ``app.db.session.session_scope`` does.

    A normal exit commits, an exception rolls back and is re-raised unchanged, and the
    session is closed on both paths — the same contract the production scope keeps, over
    the private schema's pooled engine. ``deployments.stream`` closes the session itself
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
async def database() -> AsyncIterator[_Database]:
    """Yield a pooled engine and the rows behind one live deployment in a private schema.

    The pool holds two connections and no overflow: those two are exactly what the unfixed
    socket pinned, so any checkout left open while the socket waits is both visible in
    ``engine.pool.checkedout()`` and enough to exhaust this pool.
    """
    dsn = _database_url()
    schema_name = f"deployment_stream_test_{uuid.uuid4().hex[:12]}"
    admin_engine = create_async_engine(dsn, poolclass=NullPool)
    try:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'CREATE SCHEMA "{schema_name}"'))
        engine = create_async_engine(
            dsn,
            pool_size=2,
            max_overflow=0,
            connect_args={"server_settings": {"search_path": schema_name}},
        )
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            factory = async_sessionmaker(bind=engine, expire_on_commit=False)
            async with factory() as session:
                operator = User(
                    email="operator@fleetview.test",
                    password_hash="not-a-password-digest",
                    role="operator",
                    is_active=True,
                )
                host = Host(name=HOST_NAME)
                session.add_all([operator, host])
                await session.flush()
                target = DeploymentTarget(
                    host_id=host.id,
                    repo_path="/srv/app",
                    remote="origin",
                    branch="main",
                    service_kind="compose",
                    service_name="app",
                    compose_file="/srv/app/docker-compose.yml",
                )
                session.add(target)
                await session.flush()
                refresh = SessionRow(
                    user_id=operator.id,
                    refresh_hash=hash_password(REFRESH_SECRET),
                    expires_at=datetime.now(UTC) + timedelta(days=1),
                )
                deployment = Deployment(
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
                session.add_all([refresh, deployment])
                await session.commit()
                yield _Database(
                    engine=engine,
                    factory=factory,
                    host_id=host.id,
                    operator_id=int(operator.id),
                    deployment_id=int(deployment.id),
                    cookie=format_refresh_cookie(int(refresh.id), REFRESH_SECRET),
                )
        finally:
            await engine.dispose()
    finally:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
        await admin_engine.dispose()


async def _app_error_response(_request: Request, error: AppError) -> JSONResponse:
    """Render an ``AppError`` as ``app.main`` does: the envelope plus any error headers.

    Both halves come from :meth:`AppError.http_response`, so a ``429`` the socket's
    dependency graph could raise would carry its ``Retry-After`` exactly as the
    application's own handler sends it.
    """
    rendered = error.http_response()
    return JSONResponse(
        status_code=rendered.status_code,
        content=rendered.body,
        headers=rendered.headers,
    )


@pytest.fixture
def app(database: _Database, monkeypatch: pytest.MonkeyPatch) -> Iterator[FastAPI]:
    """Return the app under test with every session seam pointed at the test's pool.

    ``ticket_dependency`` opens its own session for the handshake lookup through
    ``app.api.deps.session_scope``, the route opens one for the relay through its own
    imported name, and the service's task path uses ``app.services.deployments``'s; all
    three are wired to the private schema's pooled engine so every checkout the socket
    causes is visible in ``database.engine.pool.checkedout()``. ``get_session`` is
    overridden too: the handshake took that request-scoped dependency before the fix, so a
    regression to it would authenticate from this schema and pin the second connection the
    assertion below rejects.
    """
    deployments.reset_deployments_state()
    realtime.reset_hub()
    reset_tickets()

    monkeypatch.setattr(deps, "session_scope", lambda: _scope_over(database.factory))
    monkeypatch.setattr(routes_deployments, "session_scope", lambda: _scope_over(database.factory))
    monkeypatch.setattr(deployments, "session_scope", lambda: _scope_over(database.factory))
    monkeypatch.setattr(deployments, "registry", _FakeRegistry())

    test_app = FastAPI()
    test_app.include_router(routes_deployments.router, prefix="/api/v1")
    test_app.add_exception_handler(AppError, _app_error_response)

    async def request_scoped() -> AsyncIterator[AsyncSession]:
        async with database.factory() as session:
            yield session

    test_app.dependency_overrides[get_session] = request_scoped
    yield test_app
    deployments.reset_deployments_state()
    realtime.reset_hub()
    reset_tickets()


# --------------------------------------------------------------------------- harness


def _scope(database: _Database, *, ticket: str, deployment_id: int | None = None) -> dict[str, Any]:
    """Return the ASGI websocket scope one authenticated progress-socket handshake uses."""
    target = database.deployment_id if deployment_id is None else deployment_id
    path = f"/api/v1/deployments/{target}/stream"
    headers = [
        (b"host", b"testserver"),
        (b"connection", b"upgrade"),
        (b"sec-websocket-version", b"13"),
        (b"cookie", f"{REFRESH_COOKIE_NAME}={database.cookie}".encode()),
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
    pooled connections before the fixture drops the schema. Without it a failed assertion
    would leave the socket's transaction open and the drop would wait on it forever.
    """
    if not socket.task.done():
        socket.task.cancel()
    with suppress(asyncio.CancelledError):
        await socket.task


# ------------------------------------------------------------------------------ the test


async def test_the_progress_socket_pins_no_pooled_connection_while_it_waits(
    app: FastAPI, database: _Database
) -> None:
    """An open deployment socket holds no pooled connection while it waits on a live run.

    The socket is accepted, authenticated by a real ticket, and subscribed to the run's
    broadcast; at that moment the two-connection pool is fully free (``checkedout() == 0``
    — the unfixed handshake session and route session held it at two). A live output frame
    and the terminal status then reach the browser in order and the socket closes ``1000``,
    with the pool still fully free afterwards.
    """
    ticket = await tickets.mint(database.operator_id, TicketResource.stream, role="operator")
    runner = _hold_runner(database.deployment_id)
    socket = _open_socket(app, _scope(database, ticket=ticket.value))
    try:
        accepted = await _message(socket, 0)
        assert accepted["type"] == "websocket.accept"

        await _until(
            lambda: _subscriber_count(database.deployment_id) == 1,
            what="the relay to subscribe to the deployment's broadcast",
        )
        assert database.engine.pool.checkedout() == 0, (
            "the accepted deployment socket pinned a pooled connection while waiting"
        )

        deployments._publish_output(database.deployment_id, "fetch origin", "stdout")
        output = await _message(socket, 1)
        assert output["type"] == "websocket.send"
        assert json.loads(output["text"]) == {
            "type": "output",
            "line": "fetch origin",
            "stream": "stdout",
        }

        deployments._publish_terminal(
            database.deployment_id,
            database.host_id,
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
        assert database.engine.pool.checkedout() == 0
    finally:
        await _close_socket(socket)
        await _release_runner(database.deployment_id, runner)


# ---------------------------------------------------------------------------- the id bound


@pytest.mark.parametrize("deployment_id", [0, 1 << 63])
async def test_an_id_outside_the_signed_64_bit_range_is_refused_before_the_accept(
    app: FastAPI, database: _Database, deployment_id: int
) -> None:
    """A deployment id the bigint column cannot hold closes ``1008`` with no accept.

    FastAPI's websocket parameter validation rejects the id before the handler runs, so
    the framework answers ``websocket.close`` ``1008`` without accepting the socket —
    uvicorn turns that into an HTTP 403 handshake rejection — and the driver never binds
    a value outside the signed 64-bit range ``deployments.id`` holds.
    """
    ticket = await tickets.mint(database.operator_id, TicketResource.stream, role="operator")
    socket = _open_socket(app, _scope(database, ticket=ticket.value, deployment_id=deployment_id))
    await asyncio.wait_for(socket.task, timeout=WAIT_SECONDS)

    assert [message["type"] for message in socket.sent] == ["websocket.close"]
    assert socket.sent[0]["code"] == 1008
    assert socket.sent[0]["reason"]
    assert database.engine.pool.checkedout() == 0


@pytest.mark.parametrize("deployment_id", [999999, (1 << 63) - 1])
async def test_an_in_range_id_naming_no_deployment_closes_4404(
    app: FastAPI, database: _Database, deployment_id: int
) -> None:
    """An in-range id that names no row is accepted and then closed ``4404``.

    The signed 64-bit maximum is inclusive, so the handshake is accepted and the
    documented close code for a missing deployment reaches the browser.
    """
    ticket = await tickets.mint(database.operator_id, TicketResource.stream, role="operator")
    socket = _open_socket(app, _scope(database, ticket=ticket.value, deployment_id=deployment_id))
    await asyncio.wait_for(socket.task, timeout=WAIT_SECONDS)

    assert [message["type"] for message in socket.sent] == [
        "websocket.accept",
        "websocket.close",
    ]
    assert socket.sent[1] == {"type": "websocket.close", "code": 4404, "reason": ""}
    assert database.engine.pool.checkedout() == 0


# ------------------------------------------------------------------ the failure contract


async def test_an_unexpected_stream_failure_closes_1011_and_logs_structured_fields(
    app: FastAPI,
    database: _Database,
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
    ticket = await tickets.mint(database.operator_id, TicketResource.stream, role="operator")
    socket = _open_socket(app, _scope(database, ticket=ticket.value))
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
    assert record.deployment_id == database.deployment_id
    assert record.error_code == "agent_error"
    assert record.getMessage() == (
        f"deployment stream {database.deployment_id} could not continue: agent_error"
    )

    payload = json.loads(JsonLogFormatter().format(record))
    assert payload["level"] == "WARNING"
    assert payload["logger"] == "app.api.routes_deployments"
    assert payload["deployment_id"] == database.deployment_id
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
    assert database.engine.pool.checkedout() == 0
