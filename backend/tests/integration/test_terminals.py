"""Integration tests for the browser terminal: session creation, the ticket binding, the
frame relay, the close codes and the session audit, against a real PostgreSQL 17 instance.

What is proved here is the whole contract plan 0.7.3 and plan 0.4.5 publish for the
interactive shell: ``POST /api/v1/hosts/{id}/terminal/sessions`` opening a shell on a host
and answering ``{session_id, ws_url, ticket, expires_at}``; the ``operator``-and-above role
gate; the two-sessions-per-host ceiling and the slot a closed session releases (plan 0.4.3);
the single-use ticket bound both to the user who minted it and to that session id, with the
``4401``, ``4403``, ``4408``, ``1000`` and ``1001`` close codes that answer a missing, spent,
expired, mismatched or orphaned session; the relay of the browser's ``input``, ``resize``,
``pause``, ``resume`` and ``close`` frames to the session's own ``pty.*`` operations and of
the agent's output back; and the one ``host_actions`` row per session, completed with its
duration and reason and holding no keystroke content (plan 0.4.3).

**Why the socket is driven with ``fake_websocket`` and ``run_ws_handler`` rather than
Starlette's ``TestClient``.** ``httpx`` cannot open a WebSocket, and ``TestClient`` runs the
application on a second event loop in another thread, where an asyncpg pool created on the
pytest loop cannot serve a query — every database call inside the handler would raise
"attached to a different loop". ``run_ws_handler`` awaits the real router coroutine on the
pytest loop with a doubled socket, and this module resolves the route's own ticket
dependency before it exactly as FastAPI does, so the real handler, the real ticket
consumption, the real ``host_actions`` rows and the real close codes all run; only the
socket transport is doubled. Do not "fix" this back into a ``TestClient``.

**Two doubles at the boundaries, neither of them the unit under test.** The agent control
channel is the conftest ``fake_registry``, so a ``pty.open`` or a ``pty.input`` is a frame
recorded on the session's stream; the browser socket is the conftest ``fake_websocket``,
whose handshake cookie and ``?ticket=`` are parsed and consumed for real. The database is
real, so the audit row, the ``sessions`` row behind the cookie and the rows the two
sessions per host count are read back from PostgreSQL.

**Determinism (plan 0.14.2).** Nothing here waits. The idle timeout, the idle reaper and the
session-creation rate limit run from the injected ``clock``. Where production compares
against its own clock — the ticket store's 60-second TTL and the socket's ``expires_at``
check — the case anchors on an instant production itself recorded (the session's
``started_at``, or a ticket minted with an explicit ``now``), so no assertion depends on when
the suite runs and no ``asyncio.sleep`` appears anywhere. There is no real PTY and no real
agent: the stream is a scripted double that stays open until the case ends it.

**``pause`` and ``resume`` reach the host's PTY as flow control.** The agent channel's
closed operation vocabulary holds ``pty.pause`` and ``pty.resume`` beside ``pty.input``,
``pty.resize`` and ``pty.close`` (plan 0.4.5), so a browser ``pause`` becomes a ``pty.pause``
request on the session's stream — the agent stops draining the PTY, which pushes back on
the program — and ``resume`` becomes ``pty.resume``. A case here asserts the two operations
reach the host on the session's stream; the relay's own gate and the bounded queue behind
it are covered where the queue can be held, in ``tests/unit/test_routes_terminals.py``.

Nothing from plan 0.9.2 is touched: no SSH key custody, no keystroke recording, no file
transfer and no arbitrary command execution. No user rules govern this folder (plan 0.12
records that none were provided).
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from fastapi.routing import APIWebSocketRoute
from pydantic import TypeAdapter
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
from starlette.exceptions import WebSocketException

from app.agent_hub.protocol import (
    CLOSE_HOST_RESTART,
    CLOSE_NORMAL,
    OP_PTY_INPUT,
    OP_PTY_OPEN,
    OP_PTY_PAUSE,
    OP_PTY_RESIZE,
    OP_PTY_RESUME,
    Frame,
    FrameType,
)
from app.api import deps as deps_module
from app.api import routes_terminals
from app.db.models import HostAction
from app.schemas.common import ULID, AppError, ErrorCode
from app.security import ratelimit
from app.security.tickets import TICKET_TTL, TicketResource, tickets
from app.services import actions
from tests.conftest import (
    TEST_USER_PASSWORD,
    Clock,
    FakeAgentRegistry,
    FakeStreamHandle,
    FakeWebSocket,
    login,
    run_ws_handler,
)

pytestmark = pytest.mark.integration

# The browser socket's close codes (plan 0.7.3). ``1000`` and ``1001`` are the agent
# channel's own constants in ``app.agent_hub.protocol``; the 44xx codes are the range the
# plan publishes for a refused or expired browser socket, and neither ``app.api.deps`` nor
# ``app.api.routes_terminals`` exports them, so they are named here with the plan's citation.
_CLOSE_TICKET_REFUSED = 4401  # the ticket is missing, already spent or past its 60 seconds
_CLOSE_TICKET_MISMATCH = 4403  # another user's ticket, another surface's, another session's
_CLOSE_SESSION_EXPIRED = 4408  # the session is gone or has reached its hard maximum

# Session geometry every case opens with; the bounds cases move one dimension out of
# ``TerminalSessionRequest``'s range.
COLS = 80
ROWS = 24

# The keystrokes a case types. They must reach the agent's PTY and never an audit row
# (plan 0.4.3), so the text is distinctive enough to search a whole row for, and carries
# shell-looking content precisely because it must never become a command line.
TYPED_TEXT = "velvet-orchestra-42; rm -rf /"

# The session's hard maximum as the plan states it, 8 hours (plan 0.4.3). Read from the
# service so a change to the ceiling breaks the assertion rather than the test's arithmetic.
_SESSION_TTL = timedelta(seconds=actions.PTY_MAX_SESSION_SECONDS)

# One ``hosts.id``/``session_id`` shape: a 26-character Crockford base32 ULID, taken from
# ``app.schemas.common`` so the assertion uses the application's own constraint.
_ULID = TypeAdapter(ULID)


# ------------------------------------------------------------------ the agent's PTY stream


class _PtyStream:
    """The session's agent-side PTY stream, driven by the case.

    A scripted stand-in for :class:`app.agent_hub.registry.StreamHandle` over the conftest
    ``FakeStreamHandle``: that double hands over its scripted frames and then ends the
    stream, which would end every session before the browser had sent anything. This wrapper
    keeps the stream open until the case feeds it a frame, ends it with a ``stream.end``
    payload or fails it — the three endings the real handle has — and counts the closes
    ``app.services.actions.close_terminal`` performs, because "the agent was told exactly
    once to SIGHUP the shell" (plan 0.4.5) is an assertion about a count.
    """

    def __init__(self, handle: FakeStreamHandle) -> None:
        self.handle = handle
        self.closes: list[bool] = []
        self._original_aclose = handle.aclose
        # ``_pump_agent`` reads the agent's ``stream.end`` payload once ``recv`` returns
        # ``None``; the conftest double carries no such attribute, so it is set here.
        handle.end_payload = None
        handle.recv = self.recv
        handle.aclose = self.aclose
        self._queue: asyncio.Queue[Any] = asyncio.Queue()

    @property
    def stream_id(self) -> str:
        """The stream id every frame of this session carries, distinct from the session id."""
        return self.handle.stream_id

    @property
    def controls(self) -> list[Frame]:
        """Every control frame the application sent on this stream, in order."""
        return self.handle.control_frames

    @property
    def closed(self) -> bool:
        """Whether the application closed this stream, which is the agent's SIGHUP."""
        return self.handle.closed

    async def recv(self) -> Frame | None:
        """Return the next scripted frame, fail the stream, or end it as ``None``."""
        item = await self._queue.get()
        if isinstance(item, BaseException):
            raise item
        return item

    async def aclose(self, *, notify_agent: bool = True) -> None:
        """Record the close and let the stream's reader see the end at once."""
        self.closes.append(notify_agent)
        await self._original_aclose(notify_agent=notify_agent)
        # A real handle wakes a waiting consumer with ``None`` when it closes the stream from
        # this side, so a relay is never left reading a stream that has already ended.
        self._queue.put_nowait(None)

    def feed(self, *frames: Frame) -> None:
        """Queue agent ``stream.data`` frames for the browser."""
        for frame in frames:
            self._queue.put_nowait(frame)

    def end(self, payload: Mapping[str, Any]) -> None:
        """End the stream with the agent's ``stream.end`` payload."""
        self.handle.end_payload = dict(payload)
        self._queue.put_nowait(None)

    def fail(self, error: BaseException) -> None:
        """Fail the stream the way a dropped host channel does."""
        self._queue.put_nowait(error)


# ------------------------------------------------------------------- driving the browser


@dataclass(slots=True)
class _Outcome:
    """What one driven socket did: the frames the browser received and how it closed."""

    socket: FakeWebSocket
    frames: list[dict[str, Any]]
    close_code: int | None
    close_reason: str | None
    refused: bool

    @property
    def reasons(self) -> list[str]:
        """The ``reason`` of every ``closed`` frame the browser was sent, in order."""
        return [frame["reason"] for frame in self.frames if frame["type"] == "closed"]


def _ticket_dependency() -> Callable[[FakeWebSocket], Any]:
    """Return the terminal socket's own ticket dependency, as FastAPI would resolve it.

    Read off the router rather than re-derived from ``ticket_dependency(TicketResource.stream,
    required_role="operator")``: the closure the route owns is the one production runs, so a
    change to the surface's resource or its required role breaks these cases instead of
    passing them quietly.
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
    ticket: str | None,
    cookie: str | None,
    inbound: Sequence[Any] = (),
    hold_open: bool = False,
) -> _Outcome:
    """Authenticate the socket's ticket dependency, then run the real route handler.

    Both refusals a browser socket can meet are returned on the outcome instead of being
    raised: the ticket dependency's and the router's own, which are the ``4401``/``4403``
    close codes plan 0.7.3 publishes. Both reach here as Starlette's ``WebSocketException``
    — the routers accept the handshake and then raise it, which is how the code reaches the
    exception middleware that sends the one close frame — so this helper plays the
    middleware's part and nothing else.

    ``hold_open`` keeps the browser connected after ``inbound`` is spent, so the agent's
    script decides the ending instead of the browser's script running out. ``cookie`` is the
    ``cookie`` header the handshake carries — the refresh cookie ``refresh_cookie_for``
    returns — which is what identifies the caller of a socket (plan 0.4.5).
    """
    socket = fake_websocket(
        query={} if ticket is None else {"ticket": ticket},
        headers={} if cookie is None else {"cookie": cookie},
        inbound=list(inbound),
        path=f"/api/v1/terminals/{session_id}",
        hold_open=hold_open,
    )
    try:
        consumed = await _ticket_dependency()(socket)
        await run_ws_handler(
            routes_terminals.terminal_socket, socket, session_id=session_id, ticket=consumed
        )
    except WebSocketException as refusal:
        return _Outcome(
            socket=socket,
            frames=[dict(frame) for frame in socket.sent],
            close_code=refusal.code,
            close_reason=refusal.reason,
            refused=True,
        )
    return _Outcome(
        socket=socket,
        frames=[dict(frame) for frame in socket.sent],
        close_code=socket.close_code,
        close_reason=socket.close_reason,
        refused=False,
    )


def _frames_for(fake_registry: FakeAgentRegistry, host_id: str) -> list[Frame]:
    """Every frame the application sent to ``host_id``, in the order it sent them."""
    return [frame for target, frame in fake_registry.sent if target == host_id]


def _pty_for_handle(handle: FakeStreamHandle) -> _PtyStream:
    """Return the scripted stream for ``handle``, wrapping it once.

    The wrapper takes over the handle's ``recv`` and ``aclose``, so wrapping the same
    handle twice would have it delegate to itself.
    """
    existing = getattr(handle, "terminal_pty", None)
    if isinstance(existing, _PtyStream):
        return existing
    wrapper = _PtyStream(handle)
    handle.terminal_pty = wrapper
    return wrapper


def _pty_for(fake_registry: FakeAgentRegistry, host_id: str) -> _PtyStream:
    """Return the scripted PTY stream of ``host_id``'s newest session."""
    handles = [handle for handle in fake_registry.handles if handle.host_id == host_id]
    assert handles, f"no PTY stream was opened on {host_id}"
    return _pty_for_handle(handles[-1])


def _data_frame(pty: _PtyStream, data: str, *, seq: int | None) -> Frame:
    """Build one agent ``stream.data`` frame carrying ``data`` on ``pty``'s stream."""
    return Frame(
        type=FrameType.STREAM_DATA,
        stream_id=pty.stream_id,
        seq=seq,
        payload={"data": data},
    )


async def _terminal_rows(db_engine: AsyncEngine, *, host_id: str | None = None) -> list[HostAction]:
    """Read the committed ``terminal.session`` audit rows in a transaction of their own.

    A second session over the test engine, so what is read is what the application
    committed — the row the creation route committed, and the completion
    ``app.services.actions.close_terminal`` wrote from a transaction of its own — and every
    column arrives loaded. That is what lets the "no keystroke content" case treat
    ``str(row.__dict__)`` as the whole row.
    """
    async with AsyncSession(db_engine) as reader:
        statement = select(HostAction).where(HostAction.action == "terminal.session")
        if host_id is not None:
            statement = statement.where(HostAction.host_id == host_id)
        rows = await reader.execute(statement.order_by(HostAction.id))
        return list(rows.scalars().all())


async def _only_row(db_engine: AsyncEngine, host_id: str) -> HostAction:
    """Return the one ``terminal.session`` row ``host_id`` holds, failing on any other count."""
    rows = await _terminal_rows(db_engine, host_id=host_id)
    assert len(rows) == 1, [f"{row.id}:{row.result}" for row in rows]
    return rows[0]


# ------------------------------------------------------------------------------- fixtures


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
def now(clock: Clock) -> Callable[[], datetime]:
    """Return a reader for the instant the injected clock reports right now.

    It is a reader rather than a value because a case that moves the clock has to take the
    reading again afterwards: ``clock.advance(...)`` then ``now()`` is the instant the
    assertion is about, while a fixture that captured ``clock.now`` once would be stale.
    """
    return lambda: clock.now


@pytest.fixture
def refresh_cookie_for(client: httpx.AsyncClient) -> Callable[[Any], Any]:
    """Return an async factory that signs one user in and answers their socket's cookie.

    A browser socket is identified by the ``HttpOnly`` refresh cookie its handshake carries
    and cannot set headers, so every case that drives a socket needs a live session. Going
    through ``POST /api/v1/auth/login`` is the point: the argon2id verification, the
    ``sessions`` row it writes and the cookie it sets are production's own, and what comes
    back is the ``cookie`` header the socket handshake would carry.
    """

    async def _cookie(user: Any) -> str:
        response = await login(client, user.email, TEST_USER_PASSWORD)
        assert response.status_code == 200, response.text
        pairs = [f"{name}={value}" for name, value in response.cookies.items()]
        assert pairs, "POST /api/v1/auth/login set no refresh cookie"
        return "; ".join(pairs)

    return _cookie


@pytest.fixture
async def operator_cookie(refresh_cookie_for: Callable[[Any], Any], users: Any) -> str:
    """The socket cookie of the ``operator`` user, for sockets opened as that account."""
    return str(await refresh_cookie_for(await users.operator()))


@pytest.fixture
def limited_by_clock(clock: Clock, monkeypatch: pytest.MonkeyPatch) -> ratelimit.Limiter:
    """Install a limiter whose clock is the injected one, where the routes read it.

    ``app.api.deps`` imports the process-wide limiter by name, so the module attribute is
    what a route's dependency calls. Replacing it with a real
    :class:`app.security.ratelimit.Limiter` over the injected clock keeps the limiter
    itself — the bucket, its refill and the ``429`` it raises — and makes the window
    something a case can step over instead of wait out.
    """
    limiter = ratelimit.Limiter(clock=lambda: clock.now.timestamp())
    monkeypatch.setattr(deps_module, "limiter", limiter)
    return limiter


# ------------------------------------------------------- session creation, caps and bounds


async def test_an_operator_opens_a_session_and_the_agent_receives_one_pty_open(
    db_engine: AsyncEngine,
    fake_registry: FakeAgentRegistry,
    make_host: Callable[..., Any],
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
    users: Any,
) -> None:
    """The creation call answers the four documented members and opens one ``pty.open``.

    Counted where the agent would see it: exactly one frame leaves the control plane for
    the host, it is a ``stream.open`` naming the session with the geometry the operator
    asked for, and its stream id is its own routing key rather than the session id. The
    audit row is opened with the geometry and the session and left with no duration until
    the shell ends (plan 0.4.3).
    """
    host, _token = await make_host()
    operator = await users.operator()
    fake_registry.register(host.id)

    before = datetime.now(UTC)
    body = await open_terminal_session(host.id, headers=operator_headers)
    after = datetime.now(UTC)

    session_id = body["session_id"]
    _ULID.validate_python(session_id)
    assert body["ws_url"] == f"/api/v1/terminals/{session_id}"
    assert body["ticket"]
    assert body["ticket"] != session_id
    expires_at = datetime.fromisoformat(body["expires_at"])
    assert before + _SESSION_TTL <= expires_at <= after + _SESSION_TTL

    frames = _frames_for(fake_registry, host.id)
    assert len(frames) == 1
    opened = frames[0]
    assert opened.type is FrameType.STREAM_OPEN
    assert opened.payload == {
        "op": OP_PTY_OPEN,
        "session_id": session_id,
        "cols": COLS,
        "rows": ROWS,
    }
    assert opened.stream_id
    assert opened.stream_id != session_id

    row = await _only_row(db_engine, host.id)
    assert row.user_id == operator.id
    assert row.result == "ok"
    assert row.duration_ms is None
    assert row.args_summary == f"cols={COLS}, rows={ROWS}, session_id={session_id}"


async def test_an_admin_may_open_a_session(
    fake_registry: FakeAgentRegistry,
    make_host: Callable[..., Any],
    admin_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
) -> None:
    """``operator``-and-above means an admin opens a shell as readily as an operator."""
    host, _token = await make_host()
    fake_registry.register(host.id)

    body = await open_terminal_session(host.id, headers=admin_headers)

    _ULID.validate_python(body["session_id"])
    assert body["ws_url"].endswith(f"/api/v1/terminals/{body['session_id']}")


async def test_a_viewer_is_refused_and_no_session_or_frame_exists(
    client: Any,
    db_engine: AsyncEngine,
    fake_registry: FakeAgentRegistry,
    make_host: Callable[..., Any],
    viewer_headers: dict[str, str],
) -> None:
    """A viewer's ``403`` comes from the role dependency, so nothing is opened or audited."""
    host, _token = await make_host()
    fake_registry.register(host.id)

    response = await client.post(
        f"/api/v1/hosts/{host.id}/terminal/sessions",
        json={"cols": COLS, "rows": ROWS},
        headers=viewer_headers,
    )

    assert response.status_code == 403
    assert response.json()["error"]["code"] == ErrorCode.forbidden.value
    assert actions.sessions_for_host(host.id) == []
    assert _frames_for(fake_registry, host.id) == []
    assert await _terminal_rows(db_engine, host_id=host.id) == []


async def test_a_session_creation_without_a_bearer_token_is_unauthorized(
    client: Any,
    db_engine: AsyncEngine,
    fake_registry: FakeAgentRegistry,
    make_host: Callable[..., Any],
) -> None:
    """No credential is ``401``: no session, no frame and no audit row."""
    host, _token = await make_host()
    fake_registry.register(host.id)

    response = await client.post(
        f"/api/v1/hosts/{host.id}/terminal/sessions",
        json={"cols": COLS, "rows": ROWS},
    )

    assert response.status_code == 401
    assert response.json()["error"]["code"] == ErrorCode.unauthorized.value
    assert actions.sessions_for_host(host.id) == []
    assert _frames_for(fake_registry, host.id) == []
    assert await _terminal_rows(db_engine, host_id=host.id) == []


async def test_the_third_concurrent_session_on_one_host_is_refused(
    client: Any,
    db_engine: AsyncEngine,
    fake_registry: FakeAgentRegistry,
    make_host: Callable[..., Any],
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
    users: Any,
) -> None:
    """Two shells per host, and the third is a ``409`` recorded as a denial.

    The ceiling is per host, not global: while this host is full a session on another host
    still opens. The refusal's ``denied`` row carries the rule it was refused by and no
    duration, because nothing ran on the host.
    """
    host, _token = await make_host()
    other, _token = await make_host()
    operator = await users.operator()
    fake_registry.register(host.id)
    fake_registry.register(other.id)

    first = await open_terminal_session(host.id, headers=operator_headers)
    second = await open_terminal_session(host.id, headers=operator_headers)
    assert [term.session_id for term in actions.sessions_for_host(host.id)] == [
        first["session_id"],
        second["session_id"],
    ]

    refused = await client.post(
        f"/api/v1/hosts/{host.id}/terminal/sessions",
        json={"cols": COLS, "rows": ROWS},
        headers=operator_headers,
    )

    assert refused.status_code == 409
    error = refused.json()["error"]
    assert error["code"] == ErrorCode.conflict.value
    assert error["details"] == {"max_sessions": actions.PTY_MAX_SESSIONS_PER_HOST}

    elsewhere = await open_terminal_session(other.id, headers=operator_headers)
    assert [term.session_id for term in actions.sessions_for_host(other.id)] == [
        elsewhere["session_id"]
    ]

    rows = await _terminal_rows(db_engine, host_id=host.id)
    assert [row.result for row in rows] == ["ok", "ok", "denied"]
    assert rows[-1].error == "session_limit_reached"
    assert rows[-1].duration_ms == 0
    assert rows[-1].user_id == operator.id


async def test_closing_a_session_releases_its_slot_on_the_host(
    fake_registry: FakeAgentRegistry,
    fake_websocket: Callable[..., FakeWebSocket],
    make_host: Callable[..., Any],
    operator_cookie: str,
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
) -> None:
    """The slot is the session, not a counter: closing one lets a third session open.

    The first shell is ended the way an operator ends it — the socket's ``close`` frame —
    and what is asserted is that its id has left the host's session list before the new
    creation succeeds, which is what "the slot is released" means.
    """
    host, _token = await make_host()
    fake_registry.register(host.id)

    first = await open_terminal_session(host.id, headers=operator_headers)
    second = await open_terminal_session(host.id, headers=operator_headers)
    _pty_for_handle(fake_registry.handles[0])

    outcome = await _drive_socket(
        fake_websocket,
        session_id=first["session_id"],
        ticket=first["ticket"],
        cookie=operator_cookie,
        inbound=[{"type": "close"}],
    )

    assert outcome.close_code == CLOSE_NORMAL
    assert [term.session_id for term in actions.sessions_for_host(host.id)] == [
        second["session_id"]
    ]

    reopened = await open_terminal_session(host.id, headers=operator_headers)

    assert reopened["session_id"] not in {first["session_id"], second["session_id"]}
    assert {term.session_id for term in actions.sessions_for_host(host.id)} == {
        second["session_id"],
        reopened["session_id"],
    }


@pytest.mark.parametrize(
    ("cols", "rows"),
    [
        pytest.param(19, 24, id="cols-below-minimum"),
        pytest.param(501, 24, id="cols-above-maximum"),
        pytest.param(80, 4, id="rows-below-minimum"),
        pytest.param(80, 201, id="rows-above-maximum"),
    ],
)
async def test_a_geometry_outside_the_schema_bounds_is_validation_error(
    cols: int,
    rows: int,
    client: Any,
    db_engine: AsyncEngine,
    fake_registry: FakeAgentRegistry,
    make_host: Callable[..., Any],
    operator_headers: dict[str, str],
) -> None:
    """``cols`` 20-500 and ``rows`` 5-200, refused before a session or a frame exists."""
    host, _token = await make_host()
    fake_registry.register(host.id)

    response = await client.post(
        f"/api/v1/hosts/{host.id}/terminal/sessions",
        json={"cols": cols, "rows": rows},
        headers=operator_headers,
    )

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == ErrorCode.validation_error.value
    assert set(error["details"]["fields"]) == {"cols" if cols != COLS else "rows"}
    assert actions.sessions_for_host(host.id) == []
    assert _frames_for(fake_registry, host.id) == []
    assert await _terminal_rows(db_engine, host_id=host.id) == []


async def test_the_eleventh_session_creation_in_a_minute_is_rate_limited(
    client: Any,
    clock: Clock,
    limited_by_clock: ratelimit.Limiter,
    fake_registry: FakeAgentRegistry,
    make_host: Callable[..., Any],
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
) -> None:
    """Ten creations a minute per user, ``429`` with ``Retry-After``, on the injected clock.

    The sessions are closed as they are created so the per-host ceiling is never what
    refuses the eleventh call: the limit asserted here is the published per-user one, keyed
    on the caller so a second account still opens a shell, and the bucket refills when the
    clock steps one window forward — no sleep anywhere.
    """
    limit, window = deps_module.TERMINAL_CREATE_LIMIT
    assert limit == 10
    assert window == timedelta(minutes=1)
    host, _token = await make_host()
    fake_registry.register(host.id)

    for _ in range(limit):
        body = await open_terminal_session(host.id, headers=operator_headers)
        await actions.close_terminal(body["session_id"])

    refused = await client.post(
        f"/api/v1/hosts/{host.id}/terminal/sessions",
        json={"cols": COLS, "rows": ROWS},
        headers=operator_headers,
    )

    assert refused.status_code == 429
    error = refused.json()["error"]
    assert error["code"] == ErrorCode.rate_limited.value
    retry_after = refused.headers["Retry-After"]
    assert retry_after.isdigit()
    assert 1 <= int(retry_after) <= int(window.total_seconds())
    assert error["details"]["retry_after"] == int(retry_after)
    assert actions.sessions_for_host(host.id) == []

    other = await open_terminal_session(host.id, headers=admin_headers)
    assert other["session_id"]

    clock.advance(window.total_seconds())
    again = await open_terminal_session(host.id, headers=operator_headers)
    assert again["session_id"]


# ------------------------------------------------------- ticket binding and the close codes


async def test_the_creation_ticket_is_consumed_once_and_a_replay_is_refused_4401(
    db_engine: AsyncEngine,
    fake_registry: FakeAgentRegistry,
    fake_websocket: Callable[..., FakeWebSocket],
    make_host: Callable[..., Any],
    operator_cookie: str,
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
) -> None:
    """The ticket opens the socket once; the second presentation is ``4401`` and sends nothing.

    ``app.security.tickets.TicketStore.consume`` removes the entry before it compares
    anything, so a spent ticket is indistinguishable from one that never existed — which is
    the point: a value captured from a proxy log is worth nothing after its first use. The
    replay must also leave the session alone: it was closed once, by the first socket.
    """
    host, _token = await make_host()
    fake_registry.register(host.id)
    body = await open_terminal_session(host.id, headers=operator_headers)
    pty = _pty_for(fake_registry, host.id)

    first = await _drive_socket(
        fake_websocket,
        session_id=body["session_id"],
        ticket=body["ticket"],
        cookie=operator_cookie,
        inbound=[{"type": "close"}],
    )
    assert first.close_code == CLOSE_NORMAL
    assert first.refused is False
    assert pty.closes == [True]

    replay = await _drive_socket(
        fake_websocket,
        session_id=body["session_id"],
        ticket=body["ticket"],
        cookie=operator_cookie,
        inbound=[{"type": "close"}],
    )

    assert replay.refused is True
    assert replay.close_code == _CLOSE_TICKET_REFUSED
    assert replay.frames == []
    assert pty.closes == [True]
    assert len(await _terminal_rows(db_engine, host_id=host.id)) == 1


async def test_a_generic_stream_ticket_cannot_join_a_terminal_socket(
    fake_registry: FakeAgentRegistry,
    fake_websocket: Callable[..., FakeWebSocket],
    make_host: Callable[..., Any],
    mint_ticket: Callable[..., Any],
    operator_cookie: str,
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
) -> None:
    """A ``resource=stream`` ticket is bound to no session, so the socket refuses it ``4403``.

    The terminal's own ticket is minted for the same resource but carries the session id;
    the binding the socket checks is that id, which a dashboard-stream ticket never has.
    """
    host, _token = await make_host()
    fake_registry.register(host.id)
    body = await open_terminal_session(host.id, headers=operator_headers)
    generic = await mint_ticket("stream", headers=operator_headers)

    outcome = await _drive_socket(
        fake_websocket,
        session_id=body["session_id"],
        ticket=generic,
        cookie=operator_cookie,
        inbound=[{"type": "close"}],
    )

    assert outcome.refused is True
    assert outcome.close_code == _CLOSE_TICKET_MISMATCH
    assert outcome.close_reason == "ticket is not bound to this session"
    assert outcome.frames == []
    assert [term.session_id for term in actions.sessions_for_host(host.id)] == [body["session_id"]]


async def test_another_users_ticket_is_refused_4403_and_is_burned_by_the_attempt(
    fake_registry: FakeAgentRegistry,
    fake_websocket: Callable[..., FakeWebSocket],
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    refresh_cookie_for: Callable[[Any], Any],
    auth_headers: Callable[..., Any],
    mint_ticket: Callable[..., Any],
    operator_cookie: str,
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
) -> None:
    """A ticket minted for one user is refused to another — and cannot then be replayed.

    The store pops the entry before it compares the user, so the mismatched attempt burns
    the ticket: the rightful owner presenting the same value next is refused ``4401``, not
    admitted. That is what stops a leaked ticket from being retried against the account it
    belongs to after a wrong handshake has touched it.
    """
    host, _token = await make_host()
    fake_registry.register(host.id)
    body = await open_terminal_session(host.id, headers=operator_headers)
    other = await make_user("operator")
    other_cookie = await refresh_cookie_for(other)
    theirs = await mint_ticket("stream", headers=await auth_headers(other))

    mismatch = await _drive_socket(
        fake_websocket,
        session_id=body["session_id"],
        ticket=theirs,
        cookie=operator_cookie,
    )
    assert mismatch.refused is True
    assert mismatch.close_code == _CLOSE_TICKET_MISMATCH
    assert mismatch.close_reason == "ticket not valid for this resource"
    assert mismatch.frames == []

    burned = await _drive_socket(
        fake_websocket,
        session_id=body["session_id"],
        ticket=theirs,
        cookie=other_cookie,
    )

    assert burned.refused is True
    assert burned.close_code == _CLOSE_TICKET_REFUSED
    assert burned.close_reason == "invalid or expired ticket"
    assert burned.frames == []


async def test_a_session_owned_by_another_user_refuses_the_socket_4403(
    db_engine: AsyncEngine,
    fake_registry: FakeAgentRegistry,
    fake_websocket: Callable[..., FakeWebSocket],
    make_host: Callable[..., Any],
    make_user: Callable[..., Any],
    refresh_cookie_for: Callable[[Any], Any],
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
) -> None:
    """Even a ticket bound to this very session cannot be used by an account that is not its owner.

    The ticket is minted for the second operator with the session id, so every check the
    store makes passes; the router's own ownership comparison is what refuses the join, and
    the session is left untouched — still open, its audit row still without a duration.
    """
    host, _token = await make_host()
    fake_registry.register(host.id)
    body = await open_terminal_session(host.id, headers=operator_headers)
    other = await make_user("operator")
    other_cookie = await refresh_cookie_for(other)
    forged = await tickets.mint(
        other.id,
        TicketResource.stream,
        role=other.role,
        params={"session_id": body["session_id"]},
        session_id=body["session_id"],
    )

    outcome = await _drive_socket(
        fake_websocket,
        session_id=body["session_id"],
        ticket=forged.value,
        cookie=other_cookie,
        inbound=[{"type": "close"}],
    )

    assert outcome.refused is True
    assert outcome.close_code == _CLOSE_TICKET_MISMATCH
    assert outcome.close_reason == "this terminal session belongs to another user"
    assert outcome.frames == []
    assert actions.session(body["session_id"]).user_id != other.id
    row = await _only_row(db_engine, host.id)
    assert row.duration_ms is None


async def test_a_ticket_past_its_sixty_second_life_is_refused_4401(
    fake_registry: FakeAgentRegistry,
    fake_websocket: Callable[..., FakeWebSocket],
    make_host: Callable[..., Any],
    operator_cookie: str,
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
    users: Any,
) -> None:
    """Sixty seconds, bracketed: a ticket minted a lifetime ago is ``4401``, a fresh one runs.

    Both tickets are minted on the real store with an explicit ``now``, so the window is
    measured against the instant the store itself records rather than against the moment
    this case happens to run.
    """
    assert TICKET_TTL.total_seconds() == 60
    operator = await users.operator()
    host, _token = await make_host()
    fake_registry.register(host.id)
    body = await open_terminal_session(host.id, headers=operator_headers)
    session_id = body["session_id"]

    expired = await tickets.mint(
        operator.id,
        TicketResource.stream,
        role=operator.role,
        params={"session_id": session_id},
        session_id=session_id,
        now=datetime.now(UTC) - TICKET_TTL,
    )
    fresh = await tickets.mint(
        operator.id,
        TicketResource.stream,
        role=operator.role,
        params={"session_id": session_id},
        session_id=session_id,
        now=datetime.now(UTC),
    )

    refused = await _drive_socket(
        fake_websocket, session_id=session_id, ticket=expired.value, cookie=operator_cookie
    )
    assert refused.refused is True
    assert refused.close_code == _CLOSE_TICKET_REFUSED
    assert refused.close_reason == "invalid or expired ticket"

    admitted = await _drive_socket(
        fake_websocket,
        session_id=session_id,
        ticket=fresh.value,
        cookie=operator_cookie,
        inbound=[{"type": "close"}],
    )
    assert admitted.refused is False
    assert admitted.close_code == CLOSE_NORMAL


async def test_a_session_past_its_hard_maximum_closes_4408(
    db_engine: AsyncEngine,
    fake_registry: FakeAgentRegistry,
    fake_websocket: Callable[..., FakeWebSocket],
    make_host: Callable[..., Any],
    operator_cookie: str,
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
) -> None:
    """A session whose eight hours are up is ``closed session_expired`` and ``4408``.

    Its expiry is pulled behind the instant the session itself was opened, so the socket's
    own comparison sees a session that has aged out whatever the wall clock says; the
    session is then closed with the reason the reaper would have given it.
    """
    host, _token = await make_host()
    fake_registry.register(host.id)
    body = await open_terminal_session(host.id, headers=operator_headers)
    pty = _pty_for(fake_registry, host.id)
    session_id = body["session_id"]
    term = actions.session(session_id)
    term.expires_at = term.started_at - timedelta(seconds=1)

    outcome = await _drive_socket(
        fake_websocket,
        session_id=session_id,
        ticket=body["ticket"],
        cookie=operator_cookie,
        inbound=[{"type": "close"}],
    )

    assert outcome.refused is False
    assert outcome.frames == [{"type": "closed", "reason": "session_expired"}]
    assert outcome.close_code == _CLOSE_SESSION_EXPIRED
    assert pty.closes == [True]
    assert actions.sessions_for_host(host.id) == []
    row = await _only_row(db_engine, host.id)
    assert row.args_summary == (
        f"cols={COLS}, reason=session_expired, rows={ROWS}, session_id={session_id}"
    )


async def test_a_session_idle_before_the_socket_connects_closes_1000_as_idle_timeout(
    db_engine: AsyncEngine,
    fake_registry: FakeAgentRegistry,
    fake_websocket: Callable[..., FakeWebSocket],
    make_host: Callable[..., Any],
    operator_cookie: str,
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
) -> None:
    """A shell that went quiet for its 15 minutes is closed before the relay ever starts.

    The last activity is moved back with ``app.services.actions.touch``'s own ``now``
    parameter — the seam the socket's loop uses for every frame — so the idle boundary is
    exercised without waiting for it.
    """
    host, _token = await make_host()
    fake_registry.register(host.id)
    body = await open_terminal_session(host.id, headers=operator_headers)
    pty = _pty_for(fake_registry, host.id)
    session_id = body["session_id"]
    term = actions.session(session_id)
    actions.touch(
        session_id,
        now=term.started_at - timedelta(seconds=actions.PTY_IDLE_TIMEOUT_SECONDS + 1),
    )

    outcome = await _drive_socket(
        fake_websocket,
        session_id=session_id,
        ticket=body["ticket"],
        cookie=operator_cookie,
        inbound=[{"type": "close"}],
    )

    assert outcome.frames == [{"type": "closed", "reason": "idle_timeout"}]
    assert outcome.close_code == CLOSE_NORMAL
    assert pty.closes == [True]
    row = await _only_row(db_engine, host.id)
    assert row.args_summary == (
        f"cols={COLS}, reason=idle_timeout, rows={ROWS}, session_id={session_id}"
    )


@pytest.mark.parametrize(
    ("send_ticket", "send_cookie"),
    [
        pytest.param(True, False, id="cookie-missing"),
        pytest.param(False, True, id="ticket-missing"),
    ],
)
async def test_a_socket_without_a_cookie_or_a_ticket_is_refused_4401(
    send_ticket: bool,
    send_cookie: bool,
    fake_registry: FakeAgentRegistry,
    fake_websocket: Callable[..., FakeWebSocket],
    make_host: Callable[..., Any],
    operator_cookie: str,
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
) -> None:
    """Both halves of a socket's authentication are required, and each refusal is ``4401``.

    The browser cannot set headers on a WebSocket, so the refresh cookie proves who is
    connecting and the ticket proves which surface they may open; missing either one is
    refused before the handshake is accepted for the route — the double records the accept
    the refusal path performs so the browser receives a close code rather than a failed
    upgrade.
    """
    host, _token = await make_host()
    fake_registry.register(host.id)
    body = await open_terminal_session(host.id, headers=operator_headers)

    outcome = await _drive_socket(
        fake_websocket,
        session_id=body["session_id"],
        ticket=body["ticket"] if send_ticket else None,
        cookie=operator_cookie if send_cookie else None,
    )

    assert outcome.refused is True
    assert outcome.close_code == _CLOSE_TICKET_REFUSED
    assert outcome.socket.accepted is True
    assert outcome.frames == []
    assert [term.session_id for term in actions.sessions_for_host(host.id)] == [body["session_id"]]


async def test_creation_is_refused_when_the_host_has_no_channel(
    client: Any,
    db_engine: AsyncEngine,
    fake_registry: FakeAgentRegistry,
    make_host: Callable[..., Any],
    operator_headers: dict[str, str],
) -> None:
    """A host whose agent is not connected cannot pretend to have a shell: ``503``, audited.

    The refusal is the service's, not the route's, so it leaves an ``error`` row behind
    with the rule it failed and the short duration it took to fail — proof the action was
    attempted and refused rather than never asked for.
    """
    host, _token = await make_host()
    fake_registry.expect_offline(host.id)

    response = await client.post(
        f"/api/v1/hosts/{host.id}/terminal/sessions",
        json={"cols": COLS, "rows": ROWS},
        headers=operator_headers,
    )

    assert response.status_code == 503
    error = response.json()["error"]
    assert error["code"] == ErrorCode.agent_offline.value
    assert error["details"] == {"host_id": host.id}
    assert actions.sessions_for_host(host.id) == []
    assert _frames_for(fake_registry, host.id) == []
    row = await _only_row(db_engine, host.id)
    assert row.result == "error"
    assert row.error == "agent offline"
    assert row.duration_ms is not None


async def test_the_socket_closes_1001_when_the_host_channel_drops(
    db_engine: AsyncEngine,
    fake_registry: FakeAgentRegistry,
    fake_websocket: Callable[..., FakeWebSocket],
    make_host: Callable[..., Any],
    operator_cookie: str,
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
) -> None:
    """The agent going away mid-session closes the browser ``1001``, and says why.

    ``app.api.routes_terminals`` maps a dropped channel onto ``host_restarted`` and the
    plan's "host or agent restarted" code rather than leaving the operator staring at a
    terminal that silently swallows keystrokes (plan 0.7.5). The session is closed once and
    its audit row says the host went away.
    """
    host, _token = await make_host()
    fake_registry.register(host.id)
    body = await open_terminal_session(host.id, headers=operator_headers)
    pty = _pty_for(fake_registry, host.id)
    session_id = body["session_id"]
    pty.fail(
        AppError(
            code=ErrorCode.agent_offline,
            message="agent offline",
            status_code=503,
            details={"host_id": host.id},
        )
    )
    fake_registry.expect_offline(host.id)

    outcome = await _drive_socket(
        fake_websocket,
        session_id=session_id,
        ticket=body["ticket"],
        cookie=operator_cookie,
        hold_open=True,
    )

    assert fake_registry.is_connected(host.id) is False
    assert outcome.close_code == CLOSE_HOST_RESTART
    assert outcome.reasons == ["host_restarted"]
    assert outcome.frames == [{"type": "closed", "reason": "host_restarted"}]
    assert pty.closes == [True]
    assert actions.sessions_for_host(host.id) == []
    row = await _only_row(db_engine, host.id)
    assert row.args_summary == (
        f"cols={COLS}, reason=host_restarted, rows={ROWS}, session_id={session_id}"
    )


# ------------------------------------------------------- relay, termination and the audit


async def test_browser_frames_become_the_sessions_own_pty_operations(
    fake_registry: FakeAgentRegistry,
    fake_websocket: Callable[..., FakeWebSocket],
    make_host: Callable[..., Any],
    operator_cookie: str,
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
) -> None:
    """``input`` and ``resize`` each become the one ``pty.*`` operation they name.

    Asserted on the frame count and the stream the frames travel on: one ``pty.input``
    carrying exactly what the operator typed, one ``pty.resize`` carrying both dimensions,
    both on the stream the session opened, so a keystroke can only ever reach that PTY's
    stdin (plan 0.4.3).
    """
    host, _token = await make_host()
    fake_registry.register(host.id)
    body = await open_terminal_session(host.id, headers=operator_headers)
    pty = _pty_for(fake_registry, host.id)

    outcome = await _drive_socket(
        fake_websocket,
        session_id=body["session_id"],
        ticket=body["ticket"],
        cookie=operator_cookie,
        inbound=[
            {"type": "input", "data": TYPED_TEXT},
            {"type": "resize", "cols": 160, "rows": 40},
        ],
    )

    assert [frame.payload for frame in pty.controls] == [
        {"op": OP_PTY_INPUT, "data": TYPED_TEXT},
        {"op": OP_PTY_RESIZE, "cols": 160, "rows": 40},
    ]
    assert {frame.stream_id for frame in pty.controls} == {pty.stream_id}
    assert _frames_for(fake_registry, host.id)[0].stream_id == pty.stream_id
    assert outcome.close_code == CLOSE_NORMAL
    assert outcome.frames == []


async def test_pause_and_resume_reach_the_host_as_pty_flow_control(
    fake_registry: FakeAgentRegistry,
    fake_websocket: Callable[..., FakeWebSocket],
    make_host: Callable[..., Any],
    operator_cookie: str,
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
) -> None:
    """The browser's ``pause`` and ``resume`` become ``pty.pause`` and ``pty.resume``.

    Both travel as stream-bound requests on the session's own stream, so the agent stops
    draining the PTY while the browser is paused and the program is pushed back on as plan
    0.4.5 requires, and the operator's ``close`` still ends the session at ``1000``. That
    the paused relay also stops draining the bounded stream is asserted where the queue
    can be held open, ``tests/unit/test_routes_terminals.py``.
    """
    host, _token = await make_host()
    fake_registry.register(host.id)
    body = await open_terminal_session(host.id, headers=operator_headers)
    pty = _pty_for(fake_registry, host.id)

    outcome = await _drive_socket(
        fake_websocket,
        session_id=body["session_id"],
        ticket=body["ticket"],
        cookie=operator_cookie,
        inbound=[{"type": "pause"}, {"type": "resume"}, {"type": "close"}],
    )

    assert [frame.payload for frame in pty.controls] == [
        {"op": OP_PTY_PAUSE},
        {"op": OP_PTY_RESUME},
    ]
    assert {frame.stream_id for frame in pty.controls} == {pty.stream_id}
    assert outcome.close_code == CLOSE_NORMAL
    assert pty.closes == [True]


async def test_agent_output_reaches_the_browser_with_a_monotonic_sequence(
    fake_registry: FakeAgentRegistry,
    fake_websocket: Callable[..., FakeWebSocket],
    make_host: Callable[..., Any],
    operator_cookie: str,
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
) -> None:
    """Every ``stream.data`` frame arrives as a ``data`` frame with an increasing ``seq``.

    A frame the agent numbered keeps its number; one it left unnumbered takes the next
    sequence number of the stream, so a gap between two frames the browser sees is the
    dropped-frame signal the client surfaces (plan 0.4.5).
    """
    host, _token = await make_host()
    fake_registry.register(host.id)
    body = await open_terminal_session(host.id, headers=operator_headers)
    pty = _pty_for(fake_registry, host.id)
    pty.feed(
        _data_frame(pty, "one", seq=4),
        _data_frame(pty, "two", seq=9),
        _data_frame(pty, "three", seq=None),
    )
    pty.end({"reason": "shell_exit", "exit_code": 0})

    outcome = await _drive_socket(
        fake_websocket,
        session_id=body["session_id"],
        ticket=body["ticket"],
        cookie=operator_cookie,
        hold_open=True,
    )

    data = [frame for frame in outcome.frames if frame["type"] == "data"]
    assert data == [
        {"type": "data", "seq": 4, "data": "one"},
        {"type": "data", "seq": 9, "data": "two"},
        {"type": "data", "seq": 10, "data": "three"},
    ]


async def test_the_shell_exiting_sends_an_exit_frame_and_closes_1000(
    db_engine: AsyncEngine,
    fake_registry: FakeAgentRegistry,
    fake_websocket: Callable[..., FakeWebSocket],
    make_host: Callable[..., Any],
    operator_cookie: str,
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
) -> None:
    """A shell that exits on its own ends the socket ``1000`` with the code it exited.

    The agent puts the shell's ``exit_code`` and ``reason: shell_exit`` in its
    ``stream.end``; the browser gets an ``exit`` frame carrying the code — not a ``closed``
    frame, which would say the session went away for some other reason — and the audit row
    records that the shell itself exited.
    """
    host, _token = await make_host()
    fake_registry.register(host.id)
    body = await open_terminal_session(host.id, headers=operator_headers)
    pty = _pty_for(fake_registry, host.id)
    session_id = body["session_id"]
    pty.end({"reason": "shell_exit", "exit_code": 3})

    outcome = await _drive_socket(
        fake_websocket,
        session_id=session_id,
        ticket=body["ticket"],
        cookie=operator_cookie,
        hold_open=True,
    )

    assert outcome.frames == [{"type": "exit", "exit_code": 3}]
    assert outcome.close_code == CLOSE_NORMAL
    assert pty.closes == [True]
    assert actions.sessions_for_host(host.id) == []
    row = await _only_row(db_engine, host.id)
    assert row.args_summary == (
        f"cols={COLS}, reason=shell_exit, rows={ROWS}, session_id={session_id}"
    )


@pytest.mark.parametrize(
    ("inbound", "reason"),
    [
        pytest.param([{"type": "close"}], "closed_by_operator", id="operator-close-frame"),
        pytest.param([], "client_closed", id="browser-disconnected"),
    ],
)
async def test_ending_the_session_tells_the_agent_to_reap_the_shell_exactly_once(
    inbound: Sequence[dict[str, str]],
    reason: str,
    db_engine: AsyncEngine,
    fake_registry: FakeAgentRegistry,
    fake_websocket: Callable[..., FakeWebSocket],
    make_host: Callable[..., Any],
    operator_cookie: str,
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
) -> None:
    """Both ways the browser ends a session close the agent's stream once, at ``1000``.

    ``app.api.routes_terminals`` closes the session in a ``finally``, so the same path runs
    whether the operator sent ``close`` or their tab simply went away. The close records
    ``notify_agent=True``, which is the flag the registry's handle sends the agent's stream
    close on — the frame the agent answers with SIGHUP to the shell's process group
    (plan 0.4.5). One close, one audit row completed with that reason.
    """
    host, _token = await make_host()
    fake_registry.register(host.id)
    body = await open_terminal_session(host.id, headers=operator_headers)
    pty = _pty_for(fake_registry, host.id)
    session_id = body["session_id"]

    outcome = await _drive_socket(
        fake_websocket,
        session_id=session_id,
        ticket=body["ticket"],
        cookie=operator_cookie,
        inbound=inbound,
    )

    assert outcome.close_code == CLOSE_NORMAL
    assert pty.closes == [True]
    assert pty.closed is True
    assert actions.sessions_for_host(host.id) == []
    row = await _only_row(db_engine, host.id)
    assert row.result == "ok"
    assert row.args_summary == f"cols={COLS}, reason={reason}, rows={ROWS}, session_id={session_id}"


async def test_the_audit_row_holds_the_session_and_none_of_the_keystrokes(
    db_engine: AsyncEngine,
    fake_registry: FakeAgentRegistry,
    fake_websocket: Callable[..., FakeWebSocket],
    make_host: Callable[..., Any],
    operator_cookie: str,
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
    users: Any,
) -> None:
    """One row per session: who, where, how long, why — and nothing the operator typed.

    The typed text reaches the agent and is nowhere in the row: not in the summary, not in
    the digest, not anywhere in ``str(row.__dict__)``. That is plan 0.4.3's "no keystroke
    logging" made executable, and it holds for text that looks like a shell command because
    that text never became one.
    """
    host, _token = await make_host()
    operator = await users.operator()
    fake_registry.register(host.id)
    body = await open_terminal_session(host.id, headers=operator_headers)
    pty = _pty_for(fake_registry, host.id)
    session_id = body["session_id"]

    outcome = await _drive_socket(
        fake_websocket,
        session_id=session_id,
        ticket=body["ticket"],
        cookie=operator_cookie,
        inbound=[{"type": "input", "data": TYPED_TEXT}, {"type": "close"}],
    )

    assert outcome.close_code == CLOSE_NORMAL
    assert [frame.payload for frame in pty.controls] == [{"op": OP_PTY_INPUT, "data": TYPED_TEXT}]
    row = await _only_row(db_engine, host.id)
    assert row.host_id == host.id
    assert row.user_id == operator.id
    assert row.action == "terminal.session"
    assert row.result == "ok"
    assert row.error is None
    assert row.duration_ms is not None
    assert row.duration_ms >= 0
    assert re.fullmatch(r"[0-9a-f]{64}", row.args_digest)
    assert row.args_summary == (
        f"cols={COLS}, reason=closed_by_operator, rows={ROWS}, session_id={session_id}"
    )
    assert TYPED_TEXT not in str(row.__dict__)
    assert "velvet" not in str(row.__dict__)


async def test_closing_an_already_closed_session_is_idempotent(
    db_engine: AsyncEngine,
    fake_registry: FakeAgentRegistry,
    fake_websocket: Callable[..., FakeWebSocket],
    make_host: Callable[..., Any],
    operator_cookie: str,
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
) -> None:
    """A second close is a no-op: no second stream close and no second audit write.

    ``app.services.actions.close_terminal`` takes the session out of its table before it
    awaits anything, so a reaper racing a browser or a socket closing twice cannot send the
    agent a second close or rewrite the duration of a session that already ended.
    """
    host, _token = await make_host()
    fake_registry.register(host.id)
    body = await open_terminal_session(host.id, headers=operator_headers)
    pty = _pty_for(fake_registry, host.id)
    session_id = body["session_id"]

    await _drive_socket(
        fake_websocket,
        session_id=session_id,
        ticket=body["ticket"],
        cookie=operator_cookie,
        inbound=[{"type": "close"}],
    )
    first = await _only_row(db_engine, host.id)

    await actions.close_terminal(session_id, "closed_by_operator")

    again = await _only_row(db_engine, host.id)
    assert pty.closes == [True]
    assert again.id == first.id
    assert again.duration_ms == first.duration_ms
    assert again.args_summary == first.args_summary


async def test_the_reaper_closes_a_session_idle_past_the_timeout_on_the_injected_clock(
    db_engine: AsyncEngine,
    clock: Clock,
    now: Callable[[], datetime],
    fake_registry: FakeAgentRegistry,
    make_host: Callable[..., Any],
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
) -> None:
    """The injected clock, set to the session's own activity and moved 15 minutes on, idles it out.

    The session is closed as ``idle_timeout`` exactly at the boundary, its audit row is
    completed with the duration and the reason, and the agent's stream is closed once — the
    SIGHUP the shell's process group receives. A second sweep finds nothing to do.
    """
    host, _token = await make_host()
    fake_registry.register(host.id)
    body = await open_terminal_session(host.id, headers=operator_headers)
    pty = _pty_for(fake_registry, host.id)
    session_id = body["session_id"]
    term = actions.session(session_id)

    clock.set(term.last_activity_at)
    assert await actions.reap_idle_terminals(now=now()) == []
    clock.advance(actions.PTY_IDLE_TIMEOUT_SECONDS)
    closed = await actions.reap_idle_terminals(now=now())

    assert closed == [session_id]
    assert actions.sessions_for_host(host.id) == []
    assert pty.closes == [True]
    row = await _only_row(db_engine, host.id)
    assert row.duration_ms is not None
    assert row.args_summary == (
        f"cols={COLS}, reason=idle_timeout, rows={ROWS}, session_id={session_id}"
    )
    assert await actions.reap_idle_terminals(now=now()) == []


async def test_the_housekeeping_tick_reaps_an_idle_session_and_its_socket_is_gone(
    db_engine: AsyncEngine,
    fake_registry: FakeAgentRegistry,
    fake_websocket: Callable[..., FakeWebSocket],
    make_host: Callable[..., Any],
    operator_cookie: str,
    operator_headers: dict[str, str],
    open_terminal_session: Callable[..., Any],
    run_job_once: Callable[..., Any],
) -> None:
    """The scheduler's housekeeping tick ends an idle shell, and the browser then sees ``4408``.

    The tick is the real one, so this is the wiring a deployment has: the session leaves the
    table, the agent is told once to reap the shell, the audit row is completed — and a
    browser that presents that session's still-live ticket is answered ``closed
    session_expired`` at ``4408`` instead of a socket that pretends to be a shell.
    """
    host, _token = await make_host()
    fake_registry.register(host.id)
    body = await open_terminal_session(host.id, headers=operator_headers)
    pty = _pty_for(fake_registry, host.id)
    session_id = body["session_id"]
    term = actions.session(session_id)
    actions.touch(session_id, now=term.started_at - timedelta(hours=1))

    await run_job_once("housekeeping")

    assert actions.sessions_for_host(host.id) == []
    assert pty.closes == [True]
    row = await _only_row(db_engine, host.id)
    assert row.args_summary == (
        f"cols={COLS}, reason=idle_timeout, rows={ROWS}, session_id={session_id}"
    )

    outcome = await _drive_socket(
        fake_websocket,
        session_id=session_id,
        ticket=body["ticket"],
        cookie=operator_cookie,
    )

    assert outcome.refused is False
    assert outcome.frames == [{"type": "closed", "reason": "session_expired"}]
    assert outcome.close_code == _CLOSE_SESSION_EXPIRED
    assert pty.closes == [True]
