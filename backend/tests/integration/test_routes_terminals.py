"""Integration tests for ``app.api.routes_terminals`` over the shared fixture layer.

What is asserted here is the database side of the terminal contract plan 0.7.3 publishes:
that opening a session answers ``201`` with the four documented members and leaves exactly
one ``host_actions`` row opened with ``result='ok'``, ``duration_ms`` NULL and the session
id in its summary; that the two-sessions-per-host ceiling refuses the third with ``409``
and that closing one frees the slot; that a viewer's ``403`` and an unknown host's ``404``
write nothing; and that a socket round trip consumes the creation ticket, puts an
``input`` frame on the fake agent as one ``pty.input`` operation and completes the audit
row with a ``duration_ms`` and the reason ``closed_by_operator``.

The harness is the shared one in ``tests/conftest.py``: the schema is the one the Alembic
migrations build and it is truncated around every test, the application is
``app.main.create_app`` driven through ``httpx.ASGITransport`` inside its own lifespan so
the services' ``session_scope()`` writes land in the test session, the host comes from
``make_host`` and the bearer headers from the real ``create_access_token`` through
``auth_headers``. The agent control channel is conftest's ``fake_registry``, whose stream
records the control operations the service sends and whose ``handles`` are the open streams.

The socket is driven the way the shared terminal module drives it: the route's own ticket
dependency is resolved against the conftest ``fake_websocket`` (which parses the handshake's
``?ticket=`` and refresh cookie) and the real handler coroutine is awaited with
``run_ws_handler``. The stream stays open until the test ends it, because the conftest
``FakeStreamHandle`` hands over its scripted frames and then ends — the module-local
``_PtyStream`` wrapper keeps it open and counts the closes ``close_terminal`` performs.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Iterator
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
import sqlalchemy as sa
from fastapi.routing import APIWebSocketRoute
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.agent_hub.protocol import OP_PTY_INPUT, Frame
from app.api import routes_terminals
from app.api.deps import REFRESH_COOKIE_NAME
from app.db.models import Host, HostAction
from app.db.session import get_session
from app.services import actions
from tests.conftest import (
    TEST_USER_PASSWORD,
    FakeStreamHandle,
    FakeWebSocket,
    login,
    refresh_cookie,
    run_ws_handler,
)

pytestmark = pytest.mark.integration

HOST_NAME = "sim-host-a"

# Text an operator types: it must reach the agent's stream and no audit row.
TYPED_TEXT = "unit keystrokes that must never be stored"

# The unknown host id the 404 case names: a canonical ULID that is no row in the schema.
UNKNOWN_HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"


@pytest.fixture(autouse=True)
def _clean_terminal_state() -> Iterator[None]:
    """Forget every open shell around each case.

    ``app.services.actions`` keeps its sessions in a process-wide table, so a session left
    open by one case would hold a slot against the two-sessions-per-host ceiling in the
    next. The conftest singleton reset clears that table too; this module clears it itself
    so its cases do not depend on that fixture.
    """
    actions.reset_actions_state()
    yield
    actions.reset_actions_state()


@pytest.fixture
async def host(make_host: Callable[..., Any]) -> AsyncIterator[Any]:
    """The monitored host a shell is opened on."""
    created, _token = await make_host(name=HOST_NAME)
    yield created


@pytest.fixture
async def operator_cookie(client: httpx.AsyncClient, users: Any) -> str:
    """A live refresh cookie for the operator account, as the browser socket carries it.

    Minted by the real login route, so the ``sessions`` row the socket's cookie lookup reads
    is the one the product wrote.
    """
    operator = await users.operator()
    signed_in = await login(client, operator.email, TEST_USER_PASSWORD)
    assert signed_in.status_code == 200, signed_in.text
    cookie = refresh_cookie(signed_in)
    client.cookies.clear()
    assert cookie is not None, "login must set the refresh cookie"
    return cookie


# ------------------------------------------------------------------ the agent's PTY stream


class _PtyStream:
    """The session's agent-side stream over the conftest ``FakeStreamHandle``.

    The conftest double hands over its scripted frames and then ends the stream, which
    would end a session before the browser sent anything. This wrapper keeps the stream open
    until the case closes it, exposes the control frames the service sent and counts the
    closes ``app.services.actions.close_terminal`` performs.
    """

    def __init__(self, handle: FakeStreamHandle) -> None:
        self.handle = handle
        self.closes: list[bool] = []
        self._original_aclose = handle.aclose
        handle.end_payload = None  # type: ignore[attr-defined]
        handle.recv = self.recv  # type: ignore[method-assign]
        handle.aclose = self.aclose  # type: ignore[method-assign]
        self._queue: asyncio.Queue[Any] = asyncio.Queue()

    @property
    def controls(self) -> list[Frame]:
        """Every control frame the application sent on this stream, in order."""
        return self.handle.control_frames

    async def recv(self) -> Frame | None:
        """Return the next scripted frame, or end the stream once the case closes it."""
        item = await self._queue.get()
        if isinstance(item, BaseException):
            raise item
        return item

    async def aclose(self, *, notify_agent: bool = True) -> None:
        """Record the close and wake the stream's reader with the end."""
        self.closes.append(notify_agent)
        await self._original_aclose(notify_agent=notify_agent)
        self._queue.put_nowait(None)


def _pty_for(handle: FakeStreamHandle) -> _PtyStream:
    """Return the scripted stream for ``handle``, wrapping it once."""
    existing = getattr(handle, "terminal_pty", None)
    if isinstance(existing, _PtyStream):
        return existing
    wrapper = _PtyStream(handle)
    handle.terminal_pty = wrapper  # type: ignore[attr-defined]
    return wrapper


# ------------------------------------------------------------------- driving the browser


def _ticket_dependency() -> Callable[[FakeWebSocket], Any]:
    """Return the terminal socket's own ticket dependency, as FastAPI would resolve it.

    Read off the router rather than re-derived from ``ticket_dependency(...)``: the closure
    the route owns is the one production runs, so a change to the surface's resource or
    required role breaks these cases instead of passing quietly.
    """
    for route in routes_terminals.router.routes:
        if isinstance(route, APIWebSocketRoute) and route.path == "/terminals/{session_id}":
            dependencies = [dep.call for dep in route.dependant.dependencies if dep.call]
            assert len(dependencies) == 1, f"expected one socket dependency, got {dependencies}"
            return dependencies[0]
    raise AssertionError("routes_terminals declares no /terminals/{session_id} socket")


async def _drive_socket(
    fake_websocket: Callable[..., FakeWebSocket],
    *,
    session_id: str,
    ticket: str,
    cookie: str,
    inbound: list[dict[str, Any]],
) -> FakeWebSocket:
    """Resolve the socket's ticket dependency and run the real route handler to its close."""
    socket = fake_websocket(
        query={"ticket": ticket},
        headers={"cookie": f"{REFRESH_COOKIE_NAME}={cookie}"},
        inbound=list(inbound),
        path=f"/api/v1/terminals/{session_id}",
        hold_open=True,
    )
    consumed = await _ticket_dependency()(socket)
    await run_ws_handler(
        routes_terminals.terminal_socket, socket, session_id=session_id, ticket=consumed
    )
    return socket


async def _stored_rows(session: AsyncSession) -> list[HostAction]:
    """Read every ``host_actions`` row, oldest first, re-read from the database."""
    statement = select(HostAction).order_by(HostAction.id).execution_options(populate_existing=True)
    return list((await session.execute(statement)).scalars().all())


async def _open_session(
    client: httpx.AsyncClient,
    host_id: str,
    headers: dict[str, str],
    *,
    cols: int = 80,
    rows: int = 24,
) -> httpx.Response:
    """Issue one terminal session creation as the operator."""
    return await client.post(
        f"/api/v1/hosts/{host_id}/terminal/sessions",
        json={"cols": cols, "rows": rows},
        headers=headers,
    )


# ------------------------------------------------------------------ session creation


async def test_an_operator_opens_a_session_and_one_open_audit_row_is_stored(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    host: Any,
    operator_headers: dict[str, str],
    users: Any,
    fake_registry: Any,
) -> None:
    """A ``201`` with the four members, and one ``terminal.session`` row with NULL duration."""
    operator = await users.operator()
    fake_registry.register(host.id)

    response = await _open_session(client, host.id, operator_headers)

    assert response.status_code == 201
    body = response.json()
    assert set(body) == {"session_id", "ws_url", "ticket", "expires_at"}
    assert body["ws_url"] == f"/api/v1/terminals/{body['session_id']}"
    assert body["ticket"] != ""
    assert datetime.fromisoformat(body["expires_at"].replace("Z", "+00:00")) > datetime.now(UTC)
    opened = [frame for target, frame in fake_registry.sent if target == host.id]
    assert opened[0].payload == {
        "op": "pty.open",
        "session_id": body["session_id"],
        "cols": 80,
        "rows": 24,
    }

    rows = await _stored_rows(db_session)
    assert len(rows) == 1
    row = rows[0]
    assert row.action == "terminal.session"
    assert row.result == "ok"
    assert row.duration_ms is None
    assert row.host_id == host.id
    assert row.user_id == operator.id
    assert f"session_id={body['session_id']}" in (row.args_summary or "")
    assert TYPED_TEXT not in (row.args_summary or "")


async def test_two_sessions_are_allowed_and_a_third_conflicts_until_one_closes(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    host: Any,
    operator_headers: dict[str, str],
    fake_registry: Any,
) -> None:
    fake_registry.register(host.id)

    first = await _open_session(client, host.id, operator_headers)
    second = await _open_session(client, host.id, operator_headers)
    assert first.status_code == 201
    assert second.status_code == 201

    third = await _open_session(client, host.id, operator_headers)

    assert third.status_code == 409
    assert third.json() == {
        "error": {
            "code": "conflict",
            "message": "terminal session limit reached",
            "details": {"max_sessions": actions.PTY_MAX_SESSIONS_PER_HOST},
        }
    }
    rows = await _stored_rows(db_session)
    assert [row.result for row in rows] == ["ok", "ok", "denied"]
    assert rows[-1].error == "session_limit_reached"
    assert len(fake_registry.handles) == 2

    await actions.close_terminal(first.json()["session_id"], "closed_by_operator")
    replacement = await _open_session(client, host.id, operator_headers)

    assert replacement.status_code == 201
    assert len(actions.sessions_for_host(host.id)) == 2
    rows = await _stored_rows(db_session)
    first_row = next(
        row
        for row in rows
        if f"session_id={first.json()['session_id']}" in (row.args_summary or "")
    )
    assert first_row.duration_ms is not None
    assert "reason=closed_by_operator" in (first_row.args_summary or "")


async def test_a_viewer_is_forbidden_and_writes_no_row(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    host: Any,
    viewer_headers: dict[str, str],
    fake_registry: Any,
) -> None:
    fake_registry.register(host.id)

    response = await _open_session(client, host.id, viewer_headers)

    assert response.status_code == 403
    assert response.json()["error"]["code"] == "forbidden"
    assert await _stored_rows(db_session) == []
    assert fake_registry.sent == []


async def test_opening_a_session_on_an_unknown_host_is_not_found(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    host: Any,
    operator_headers: dict[str, str],
    fake_registry: Any,
) -> None:
    fake_registry.register(host.id)

    response = await _open_session(client, UNKNOWN_HOST_ID, operator_headers)

    assert response.status_code == 404
    assert response.json() == {
        "error": {
            "code": "not_found",
            "message": "host not found",
            "details": {"host_id": UNKNOWN_HOST_ID},
        }
    }
    assert await _stored_rows(db_session) == []


async def test_opening_a_session_on_a_malformed_host_id_is_422_invalid_host_id(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    host: Any,
    operator_headers: dict[str, str],
    fake_registry: Any,
) -> None:
    """A path id that is not a 26-character uppercase ULID is ``422 invalid_host_id``.

    One malformed identifier has one validation semantic on every route (plan 0.7.2): the
    same refusal a malformed ``host_ids`` selection gives, with the fixed message and no echo
    of the rejected text. No session row and no agent frame is written.
    """
    fake_registry.register(host.id)
    malformed = "not-an-ulid"

    response = await _open_session(client, malformed, operator_headers)

    assert response.status_code == 422
    assert response.json() == {
        "error": {
            "code": "invalid_host_id",
            "message": "host_id must be a 26-character uppercase ULID",
            "details": {},
        }
    }
    assert malformed not in response.text
    assert await _stored_rows(db_session) == []
    assert fake_registry.sent == []


# ------------------------------------------------------------------------ socket relay


async def test_a_socket_round_trip_sends_input_and_completes_the_audit_row(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    host: Any,
    operator_headers: dict[str, str],
    operator_cookie: str,
    open_terminal_session: Callable[..., Any],
    fake_registry: Any,
    fake_websocket: Callable[..., FakeWebSocket],
) -> None:
    """The creation ticket opens the socket, input reaches the agent, close completes the row."""
    fake_registry.register(host.id)
    body = await open_terminal_session(host.id, headers=operator_headers)
    stream = _pty_for(fake_registry.handles[-1])

    socket = await _drive_socket(
        fake_websocket,
        session_id=body["session_id"],
        ticket=body["ticket"],
        cookie=operator_cookie,
        inbound=[{"type": "input", "data": TYPED_TEXT}, {"type": "close"}],
    )

    assert socket.close_code == 1000
    assert [frame.payload for frame in stream.controls] == [
        {"op": OP_PTY_INPUT, "data": TYPED_TEXT}
    ]
    assert stream.closes == [True]
    rows = await _stored_rows(db_session)
    assert len(rows) == 1
    row = rows[0]
    assert row.action == "terminal.session"
    assert row.result == "ok"
    assert row.duration_ms is not None
    assert row.duration_ms >= 0
    assert "reason=closed_by_operator" in (row.args_summary or "")
    assert f"session_id={body['session_id']}" in (row.args_summary or "")
    assert TYPED_TEXT not in (row.args_summary or "")


async def test_the_terminal_route_and_socket_are_registered_under_the_api_prefix(
    app_instance: Any,
) -> None:
    paths = app_instance.openapi()["paths"]
    assert "post" in paths["/api/v1/hosts/{id}/terminal/sessions"]
    sockets = [
        route for route in routes_terminals.router.routes if isinstance(route, APIWebSocketRoute)
    ]
    assert [route.path for route in sockets] == ["/terminals/{session_id}"]
    assert (
        app_instance.url_path_for("terminal_socket", session_id="01BX5ZZKBKACTAV9WEVGEMMVRZ")
        == "/api/v1/terminals/01BX5ZZKBKACTAV9WEVGEMMVRZ"
    )


# ------------------------------- host delete: an audit write that overlaps the delete
#
# ``open_terminal`` claims the host row for update in the transaction that writes its
# ``host_actions`` row: a ``host_actions`` row names its host through an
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


async def _host_rows(session: AsyncSession, host_id: str) -> int:
    """Count the ``hosts`` rows ``host_id`` still names."""
    count = await session.scalar(
        sa.select(sa.func.count()).select_from(Host).where(Host.id == host_id)
    )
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

    It stands where the route releases its host lookup: the delete commits on an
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

    The handler has read the host and staged its audit insert when it reaches the commit,
    and its transaction — with the ``FOR UPDATE`` claim on the host row — is still open,
    so an independent connection can probe the lock before the write lands.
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


async def _assert_host_row_claimed_for_update(engine: AsyncEngine, host_id: str) -> None:
    """Prove the open transaction holds the host row ``FOR UPDATE``, not just a key lock.

    Inserting a ``host_actions`` row makes PostgreSQL's own foreign-key check take ``FOR
    KEY SHARE`` on the host row it names, and a second ``FOR KEY SHARE`` is granted beside
    it: a probe in that mode would answer whether or not the handler claimed the row. The
    claim takes ``FOR UPDATE``, which ``FOR KEY SHARE`` conflicts with — SQLSTATE ``55P03``
    for ``NOWAIT`` — so this probe is refused only while the claim itself is held.
    """
    with pytest.raises(sa.exc.DBAPIError) as refusal:
        async with engine.connect() as probe:
            await probe.execute(
                sa.text("SELECT id FROM hosts WHERE id = :host_id FOR KEY SHARE NOWAIT"),
                {"host_id": host_id},
            )
    wrapped = refusal.value.orig
    sqlstate = getattr(wrapped, "sqlstate", None) or getattr(wrapped, "pgcode", None)
    assert sqlstate == "55P03", f"expected a lock conflict, got {refusal.value!r}"


async def test_a_session_creation_whose_host_is_deleted_answers_host_not_found(
    client: httpx.AsyncClient,
    app_instance: Any,
    db_session: AsyncSession,
    host: Any,
    operator_headers: dict[str, str],
    fake_registry: Any,
    db_engine: AsyncEngine,
) -> None:
    """A host deleted while the agent opens the shell answers 404 for the host, no row."""
    fake_registry.register(host.id)
    deleting = _HostDeletingCommitSession(db_session, db_engine, host.id)

    async def _deleting_session() -> AsyncIterator[AsyncSession]:
        yield deleting

    app_instance.dependency_overrides[get_session] = _deleting_session

    response = await _open_session(client, host.id, operator_headers)

    _assert_host_not_found(response, host.id)
    assert deleting.commits == 1
    assert actions.sessions_for_host(host.id) == []
    assert await _host_rows(db_session, host.id) == 0
    assert await _stored_rows(db_session) == []


async def test_a_session_refusal_whose_host_is_deleted_answers_host_not_found(
    client: httpx.AsyncClient,
    app_instance: Any,
    db_session: AsyncSession,
    host: Any,
    operator_headers: dict[str, str],
    fake_registry: Any,
    db_engine: AsyncEngine,
) -> None:
    """A ceiling refusal after the delete answers 404 for the host and writes no denied row."""
    fake_registry.register(host.id)
    for _ in range(actions.PTY_MAX_SESSIONS_PER_HOST):
        opened = await _open_session(client, host.id, operator_headers)
        assert opened.status_code == 201, opened.text
    deleting = _HostDeletingCommitSession(db_session, db_engine, host.id)

    async def _deleting_session() -> AsyncIterator[AsyncSession]:
        yield deleting

    app_instance.dependency_overrides[get_session] = _deleting_session

    refused = await _open_session(client, host.id, operator_headers)

    _assert_host_not_found(refused, host.id)
    assert deleting.commits == 1
    assert await _host_rows(db_session, host.id) == 0
    assert await _stored_rows(db_session) == []


async def test_a_session_creation_claims_the_host_row_before_it_audits(
    client: httpx.AsyncClient,
    app_instance: Any,
    db_session: AsyncSession,
    host: Any,
    operator_headers: dict[str, str],
    fake_registry: Any,
    db_engine: AsyncEngine,
) -> None:
    """The session's audit row holds the host row lock until the route commits."""
    fake_registry.register(host.id)

    # Two commits carry the request: the route releases the host lookup's read-only
    # transaction first, and the second commits the audit row the claim precedes.
    entered = asyncio.Event()
    release = asyncio.Event()
    gated = _GatedCommitSession(db_session, entered, release, pause_at=2)

    async def _gated_session() -> AsyncIterator[AsyncSession]:
        yield gated

    app_instance.dependency_overrides[get_session] = _gated_session

    task = asyncio.create_task(_open_session(client, host.id, operator_headers))
    try:
        await asyncio.wait_for(entered.wait(), timeout=_LOCK_PROOF_TIMEOUT_SECONDS)
        await _assert_host_row_claimed_for_update(db_engine, host.id)
    finally:
        release.set()
        response = await asyncio.wait_for(task, timeout=_LOCK_PROOF_TIMEOUT_SECONDS)

    assert response.status_code == 201, response.text
    rows = await _stored_rows(db_session)
    assert len(rows) == 1
    assert rows[0].action == "terminal.session"
    assert rows[0].result == "ok"
