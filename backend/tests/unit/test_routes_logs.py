"""Unit tests for ``app.api.routes_logs``: ``GET /api/v1/logs`` and ``WS /api/v1/logs/tail``.

The suite drives the real router, the real ``app.api.deps`` authentication, role and
rate-limit dependencies and the real ``app.services.logs.tail_frames`` generator, replacing
only the two things a unit test cannot reach: the search service (a recorder standing in for
``app.services.logs.search``) and the short-lived session the socket's source check opens.
No database, no network and no sleep is touched.

What the suite pins, and why each pin matters:

* **Who may search.** A request without a bearer token is ``401`` and the service is never
  called; a viewer, an operator and an admin all reach ``200`` — the route is viewer+.
* **The filters reach the service unchanged.** Every documented query parameter is forwarded
  as its own keyword argument, a blank or whitespace-only value is read as absent, an aware
  timestamp is normalised to UTC and a naive one is read as UTC. ``level`` is not
  pre-validated, and ``limit`` defaults to 100 with the 1-500 window the route's query
  declaration bounds it to, the window the log store holds: an in-range value reaches the
  service as sent and an out-of-range one is refused at the parameter, never clamped.
* **Refusals are 422 in the uniform envelope and echo nothing.** An unparseable ``from`` or
  ``to`` names the parameter and not the rejected text, a window with ``stop <= start`` is
  refused the same way, and a tampered cursor reaches the service and comes back as
  ``422 invalid_cursor`` with the service's own message. ``from`` also takes the relative
  look-backs the rest of the API takes (``-30m``, ``-1h``, ``-24h``, ``-7d``), resolved
  through ``app.influx.queries.parse_window`` against the wall clock, while ``to`` stays an
  instant and a look-back outside that function's vocabulary or ceiling is refused before
  the service is called.
* **The page shape.** An empty page is ``200 {"items": [], "next_cursor": null}``; a page with
  rows renders each entry with its id, timestamp, host, source name, level and message.
* **The published rate limit.** The sixty-first search inside a minute is ``429 rate_limited``
  with a whole-second ``Retry-After`` and never reaches the service.
* **The socket's contract.** The router declares exactly ``/logs`` and ``/logs/tail``, the GET
  route's query parameters are exactly the eight the API publishes, and the socket carries the
  logs ticket gate with ``required_role="operator"``. The handler itself: a missing or disabled
  source answers one ``end`` frame and closes ``1000`` without opening a tail; frames are
  relayed verbatim with ``dropped``/``reason`` omitted when unset; while paused the relay
  drains the generator and coalesces every skipped line — plus any drop count the service
  reported — into one ``{"type": "log", "lines": [], "dropped": N}`` notice that goes out as
  soon as the browser resumes, without waiting for the next line, ahead of the next batch and
  ahead of the terminal ``end`` frame when the stream ends while paused; malformed or unknown
  client frames are ignored without closing the socket; an ``end`` frame closes ``1000``; a
  client disconnect ends the handler at once and leaves no pending task or subscription
  behind; and an unexpected failure closes ``1011`` after a structured warning carrying the
  host id, the source id and the code — plus, for an exception the handler did not raise
  itself, its class and redacted message — while never logging a log line's message.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute, APIWebSocketRoute
from starlette.websockets import WebSocketState

import app.api.deps as deps_module
import app.settings as settings_module
from app.api import routes_logs
from app.api.deps import log_tail_params
from app.db.session import get_session
from app.schemas.common import AppError, ErrorCode
from app.schemas.logs import LogEntryRead, LogSearchResponse, LogTailFrame
from app.security import jwt as jwt_module
from app.security.jwt import create_access_token
from app.security.ratelimit import Limiter, reset_limiter
from app.security.tickets import Ticket, TicketResource
from app.services import logs

# One canonical 26-character ULID, the shape `hosts.id` holds.
HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"

# The log source a tail always follows in this suite.
SOURCE_ID = 7

# The dashboard user every token is minted for; `get_current_user` loads it by this id.
USER_ID = 7

# Assembled at run time so no credential-shaped literal sits in this file; this is a test
# signing key, never a deployed secret.
SECRET = "unit-logs" + "-secret" * 8

T0 = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)

# The eight query parameters GET /api/v1/logs publishes, under their wire names.
LOG_QUERY_PARAMS = ["cursor", "from", "host_id", "level", "limit", "q", "source_id", "to"]


# --- Doubles for the session, the search service and the socket ------------------


class FakeSession:
    """The request session as ``get_current_user`` uses it: one ``get`` by primary key."""

    def __init__(self, role: str = "viewer") -> None:
        self.user = SimpleNamespace(id=USER_ID, role=role, is_active=True)
        self.gets: list[tuple[object, object]] = []

    async def get(self, entity: object, ident: object) -> object:
        self.gets.append((entity, ident))
        return self.user


class SearchRecorder:
    """The search service as the route reaches it: records every call and answers prepared."""

    def __init__(
        self,
        items: Sequence[LogEntryRead] = (),
        next_cursor: str | None = None,
        error: AppError | None = None,
    ) -> None:
        self.items = list(items)
        self.next_cursor = next_cursor
        self.error = error
        self.calls: list[dict[str, Any]] = []

    async def __call__(
        self, session: object, **kwargs: Any
    ) -> tuple[list[LogEntryRead], str | None]:
        self.calls.append({"session": session, **kwargs})
        if self.error is not None:
            raise self.error
        return list(self.items), self.next_cursor


class FakeScopeSession:
    """The short-lived session the socket's source check opens: one ``scalar`` statement."""

    def __init__(self, *, present: bool) -> None:
        self.present = present
        self.statements: list[object] = []

    async def scalar(self, statement: object) -> object:
        self.statements.append(statement)
        return SOURCE_ID if self.present else None


class FakeWebSocket:
    """The socket surface ``routes_logs.tail_logs`` uses, driven by the test.

    ``inbound`` carries client messages as raw text, and ``None`` is the client
    disconnecting. ``received`` counts the messages handed out, so a test can wait for the
    reader to have processed one before it feeds the next frame. ``sent`` records every JSON
    frame the handler wrote and ``closed`` every close code it asked for.
    """

    def __init__(self, *, host_id: str = HOST_ID, source_id: str = str(SOURCE_ID)) -> None:
        self.query_params = {"host_id": host_id, "source_id": source_id}
        self.inbound: asyncio.Queue[str | None] = asyncio.Queue()
        self.accepted = False
        self.received = 0
        self.sent: list[dict[str, Any]] = []
        self.closed: list[int] = []
        # The Starlette socket states, tracked as the real WebSocket tracks them.
        self.client_state = WebSocketState.CONNECTING
        self.application_state = WebSocketState.CONNECTING

    async def accept(self) -> None:
        self.accepted = True
        self.client_state = WebSocketState.CONNECTED
        self.application_state = WebSocketState.CONNECTED

    async def send_json(self, data: Mapping[str, Any]) -> None:
        self.sent.append(dict(data))

    async def receive(self) -> dict[str, Any]:
        item = await self.inbound.get()
        self.received += 1
        if item is None:
            self.client_state = WebSocketState.DISCONNECTED
            return {"type": "websocket.disconnect", "code": 1000}
        return {"type": "websocket.receive", "text": item}

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        # A strict ASGI server refuses a close frame on a connection it has recorded as
        # closed, so the fake does too: the handler must not attempt one.
        if self.client_state is WebSocketState.DISCONNECTED:
            raise RuntimeError("cannot send websocket.close after the client disconnected")
        if self.application_state is WebSocketState.DISCONNECTED:
            raise RuntimeError("cannot send websocket.close after a close frame")
        self.application_state = WebSocketState.DISCONNECTED
        self.closed.append(code)

    def push(self, text: str) -> None:
        """Queue one raw client message."""
        self.inbound.put_nowait(text)

    def push_frame(self, frame: Mapping[str, Any]) -> None:
        """Queue one client frame, serialised as the browser would send it."""
        self.inbound.put_nowait(json.dumps(frame))

    def disconnect(self) -> None:
        """Make the next read the client's disconnect."""
        self.inbound.put_nowait(None)


class TailScript:
    """A scripted replacement for ``app.services.logs.tail_frames``.

    The test feeds the frames the fake generator yields (``None`` ends the stream). The
    generator increments ``requested`` before it awaits its next item and ``yielded`` as it
    hands one over, so ``requested == yielded + 1`` means every frame fed so far has been
    handled by the relay and the generator is waiting for the next one.
    """

    def __init__(self) -> None:
        self.queue: asyncio.Queue[LogTailFrame | None] = asyncio.Queue()
        self.requested = 0
        self.yielded = 0
        self.closed = False
        self.calls: list[tuple[str, int]] = []

    def __call__(
        self, host_id: str, source_id: int, **_kwargs: object
    ) -> AsyncIterator[LogTailFrame]:
        self.calls.append((host_id, source_id))
        return self._stream()

    async def _stream(self) -> AsyncIterator[LogTailFrame]:
        try:
            while True:
                self.requested += 1
                item = await self.queue.get()
                if item is None:
                    return
                self.yielded += 1
                yield item
        finally:
            self.closed = True

    def feed(self, *frames: LogTailFrame | None) -> None:
        """Queue the frames the generator yields next, in order."""
        for frame in frames:
            self.queue.put_nowait(frame)

    async def wait_idle(self) -> None:
        """Wait until the relay has handled every frame fed so far."""
        await _wait_until(
            lambda: self.queue.empty() and self.requested == self.yielded + 1,
            "the relay did not come back for its next frame",
        )


async def _wait_until(condition: Callable[[], bool], message: str) -> None:
    """Yield to the event loop until ``condition`` holds, without sleeping."""
    for _ in range(1000):
        if condition():
            return
        await asyncio.sleep(0)
    raise AssertionError(message)


# --- The application under test --------------------------------------------------


async def _app_error_response(_request: Request, error: AppError) -> JSONResponse:
    """Render an ``AppError`` as the uniform envelope and headers, as ``app.main`` does."""
    rendered = error.http_response()
    return JSONResponse(
        status_code=rendered.status_code,
        content=rendered.body,
        headers=rendered.headers,
    )


def _build_app(session: FakeSession) -> FastAPI:
    """Build a FastAPI app carrying the router, the error handler and the session override."""
    app = FastAPI()
    app.include_router(routes_logs.router, prefix="/api/v1")
    app.add_exception_handler(AppError, _app_error_response)
    app.dependency_overrides[get_session] = lambda: session
    return app


def _bearer(role: str = "viewer") -> dict[str, str]:
    """Return the ``Authorization`` header carrying a live access token for ``role``."""
    token, _expires_in = create_access_token(user_id=USER_ID, role=role)
    return {"Authorization": f"Bearer {token}"}


async def _get(
    app: FastAPI,
    *,
    params: Mapping[str, str] | None = None,
    headers: Mapping[str, str] | None = None,
    client: httpx.AsyncClient | None = None,
) -> httpx.Response:
    """Issue one ``GET /api/v1/logs`` against the test app over ASGI, opening no socket."""
    if client is not None:
        return await client.get("/api/v1/logs", params=params, headers=headers)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as opened:
        return await opened.get("/api/v1/logs", params=params, headers=headers)


def _ticket() -> Ticket:
    """Return one logs ticket as the ticket dependency hands it to the handler."""
    return Ticket(
        value="unit-ticket-value",
        user_id=USER_ID,
        resource=TicketResource.logs,
        params_digest="digest",
        expires_at=T0 + timedelta(minutes=1),
    )


def _entry(entry_id: int, message: str) -> LogEntryRead:
    """Return one stored log line as the tail service carries it."""
    return LogEntryRead(
        id=entry_id,
        ts=T0,
        host_id=HOST_ID,
        source="app",
        level="error",
        message=message,
    )


def _wire(entry_id: int, message: str) -> dict[str, Any]:
    """Return the JSON shape one relayed entry must have on the wire."""
    return {
        "id": entry_id,
        "ts": "2026-05-04T10:15:30Z",
        "host_id": HOST_ID,
        "source": "app",
        "level": "error",
        "message": message,
    }


def _install_tail(monkeypatch: pytest.MonkeyPatch) -> TailScript:
    """Replace the tail generator with a scripted one and return it."""
    script = TailScript()
    monkeypatch.setattr(logs, "tail_frames", script)
    return script


def _install_source(monkeypatch: pytest.MonkeyPatch, *, present: bool) -> FakeScopeSession:
    """Replace the socket's short-lived session and return the fake it yields."""
    scope_session = FakeScopeSession(present=present)

    @asynccontextmanager
    async def _scope() -> AsyncIterator[FakeScopeSession]:
        yield scope_session

    monkeypatch.setattr(routes_logs, "session_scope", _scope)
    return scope_session


def _closure(fn: Callable[..., Any]) -> dict[str, Any]:
    """Return the free variables a closure captured, by name."""
    return {
        name: cell.cell_contents
        for name, cell in zip(fn.__code__.co_freevars, fn.__closure__ or (), strict=True)
    }


# --- Fixtures --------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _process_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind the configuration the access-token helpers read to a stub, never the environment."""
    stub = SimpleNamespace(jwt_secret=SECRET)
    monkeypatch.setattr(settings_module, "get_settings", lambda: stub)
    monkeypatch.setattr(jwt_module, "get_settings", lambda: stub)


@pytest.fixture(autouse=True)
def _clean_limiter() -> AsyncIterator[None]:
    """Start and end every test with an empty rate limiter."""
    reset_limiter()
    yield
    reset_limiter()


@pytest.fixture(autouse=True)
def _clean_tail_subscribers() -> AsyncIterator[None]:
    """Start and end every test with no tail subscriber registered."""
    logs._tail_subscribers.clear()
    yield
    logs._tail_subscribers.clear()


# --- Who may search --------------------------------------------------------------


async def test_a_search_without_a_bearer_token_is_unauthorized(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorder = SearchRecorder()
    monkeypatch.setattr(logs, "search", recorder)
    app = _build_app(FakeSession())

    response = await _get(app, params={"q": "payment-gateway"})

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"
    assert recorder.calls == []


@pytest.mark.parametrize("role", ["viewer", "operator", "admin"])
async def test_every_authenticated_role_may_search(
    monkeypatch: pytest.MonkeyPatch, role: str
) -> None:
    recorder = SearchRecorder()
    monkeypatch.setattr(logs, "search", recorder)
    app = _build_app(FakeSession(role=role))

    response = await _get(app, headers=_bearer(role))

    assert response.status_code == 200
    assert response.json() == {"items": [], "next_cursor": None}
    assert len(recorder.calls) == 1


# --- Filters ---------------------------------------------------------------------


async def test_every_filter_reaches_the_log_service(monkeypatch: pytest.MonkeyPatch) -> None:
    recorder = SearchRecorder()
    monkeypatch.setattr(logs, "search", recorder)
    session = FakeSession()
    app = _build_app(session)

    response = await _get(
        app,
        headers=_bearer(),
        params={
            "host_id": HOST_ID,
            "source_id": str(SOURCE_ID),
            "q": "payment-gateway",
            "level": "warn",
            "from": "2026-05-04T10:00:00Z",
            "to": "2026-05-04T13:00:00+02:00",
            "limit": "7",
            "cursor": "abc-def",
        },
    )

    assert response.status_code == 200
    call = recorder.calls[0]
    assert call["session"] is session
    assert call["host_id"] == HOST_ID
    assert call["source_id"] == SOURCE_ID
    assert call["q"] == "payment-gateway"
    assert call["level"] == "warn"
    assert call["start"] == datetime(2026, 5, 4, 10, 0, tzinfo=UTC)
    assert call["stop"] == datetime(2026, 5, 4, 11, 0, tzinfo=UTC)
    assert call["limit"] == 7
    assert call["cursor"] == "abc-def"


async def test_a_naive_timestamp_is_read_as_utc(monkeypatch: pytest.MonkeyPatch) -> None:
    recorder = SearchRecorder()
    monkeypatch.setattr(logs, "search", recorder)
    app = _build_app(FakeSession())

    response = await _get(
        app,
        headers=_bearer(),
        params={"from": "2026-05-04T10:00:00", "to": "2026-05-04T10:05:00"},
    )

    assert response.status_code == 200
    call = recorder.calls[0]
    assert call["start"] == datetime(2026, 5, 4, 10, 0, tzinfo=UTC)
    assert call["start"].utcoffset() == timedelta(0)
    assert call["stop"] == datetime(2026, 5, 4, 10, 5, tzinfo=UTC)


async def test_blank_filters_are_read_as_absent(monkeypatch: pytest.MonkeyPatch) -> None:
    recorder = SearchRecorder()
    monkeypatch.setattr(logs, "search", recorder)
    app = _build_app(FakeSession())

    response = await _get(
        app,
        headers=_bearer(),
        params={
            "host_id": " ",
            "q": "   ",
            "level": "",
            "from": " ",
            "to": "",
            "cursor": " ",
        },
    )

    assert response.status_code == 200
    call = recorder.calls[0]
    assert call["host_id"] is None
    assert call["source_id"] is None
    assert call["q"] is None
    assert call["level"] is None
    assert call["start"] is None
    assert call["stop"] is None
    assert call["cursor"] is None
    assert call["limit"] == 100


@pytest.mark.parametrize(
    ("param", "rejected"),
    [("from", "yesterday"), ("to", "not-a-timestamp")],
)
async def test_an_unparseable_timestamp_is_invalid_range_naming_the_parameter(
    monkeypatch: pytest.MonkeyPatch, param: str, rejected: str
) -> None:
    recorder = SearchRecorder()
    monkeypatch.setattr(logs, "search", recorder)
    app = _build_app(FakeSession())

    response = await _get(app, headers=_bearer(), params={param: rejected})

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "invalid_range"
    assert error["message"] == f"the {param} parameter is not an ISO-8601 timestamp"
    assert error["details"] == {"parameter": param}
    assert rejected not in response.text
    assert recorder.calls == []


@pytest.mark.parametrize(
    ("lower", "upper"),
    [
        ("2026-05-04T11:00:00Z", "2026-05-04T10:00:00Z"),
        ("2026-05-04T10:00:00Z", "2026-05-04T10:00:00Z"),
        ("2026-05-04T10:00:00", "2026-05-04T12:00:00+02:00"),
    ],
)
async def test_a_window_that_ends_at_or_before_its_start_is_invalid_range(
    monkeypatch: pytest.MonkeyPatch, lower: str, upper: str
) -> None:
    recorder = SearchRecorder()
    monkeypatch.setattr(logs, "search", recorder)
    app = _build_app(FakeSession())

    response = await _get(app, headers=_bearer(), params={"from": lower, "to": upper})

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "invalid_range"
    assert error["message"] == "the requested window ends before it starts"
    assert recorder.calls == []


@pytest.mark.parametrize(
    ("lookback", "delta"),
    [
        pytest.param("-30m", timedelta(minutes=30), id="thirty-minutes"),
        pytest.param("-1h", timedelta(hours=1), id="one-hour"),
        pytest.param("-24h", timedelta(hours=24), id="one-day"),
        pytest.param("-7d", timedelta(days=7), id="seven-days"),
    ],
)
async def test_a_relative_from_opens_the_search_window_at_that_look_back(
    monkeypatch: pytest.MonkeyPatch, lookback: str, delta: timedelta
) -> None:
    """``from=-1h`` reaches the service as an hour before now and leaves the stop open."""
    recorder = SearchRecorder()
    monkeypatch.setattr(logs, "search", recorder)
    app = _build_app(FakeSession())

    before = datetime.now(UTC)
    response = await _get(app, headers=_bearer(), params={"from": lookback})
    after = datetime.now(UTC)

    assert response.status_code == 200
    call = recorder.calls[0]
    # Bracketed by the clock either side of the request rather than pinned to a value: the
    # look-back is applied to the instant the route read, which lies inside the bracket.
    assert before - delta <= call["start"] <= after - delta
    assert call["stop"] is None


@pytest.mark.parametrize(
    ("params", "message", "details"),
    [
        pytest.param(
            {"from": "-731d"},
            "the from look-back must be greater than zero and at most 730 days",
            {"parameter": "from", "max_days": 730},
            id="past-the-look-back-ceiling",
        ),
        pytest.param(
            {"from": "-0h"},
            "the from look-back must be greater than zero and at most 730 days",
            {"parameter": "from", "max_days": 730},
            id="zero-look-back",
        ),
        pytest.param(
            {"from": "-1w"},
            "the from parameter is not an ISO-8601 timestamp",
            {"parameter": "from"},
            id="unit-outside-the-look-back-vocabulary",
        ),
        pytest.param(
            {"to": "-1h"},
            "the to parameter is not an ISO-8601 timestamp",
            {"parameter": "to"},
            id="relative-to-is-not-an-instant",
        ),
    ],
)
async def test_a_refused_look_back_or_relative_to_never_reaches_the_service(
    monkeypatch: pytest.MonkeyPatch,
    params: Mapping[str, str],
    message: str,
    details: dict[str, object],
) -> None:
    """A look-back past the ceiling or in an unknown unit and a relative ``to`` are each refused."""
    recorder = SearchRecorder()
    monkeypatch.setattr(logs, "search", recorder)
    app = _build_app(FakeSession())

    response = await _get(app, headers=_bearer(), params=params)

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "invalid_range"
    assert error["message"] == message
    assert error["details"] == details
    assert next(iter(params.values())) not in response.text
    assert recorder.calls == []


async def test_a_tampered_cursor_reaches_the_service_and_surfaces_as_422(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorder = SearchRecorder(
        error=AppError(
            code=ErrorCode.invalid_cursor,
            message="cursor is not a cursor issued by this API",
            status_code=400,
        )
    )
    monkeypatch.setattr(logs, "search", recorder)
    app = _build_app(FakeSession())

    response = await _get(app, headers=_bearer(), params={"cursor": "tampered-cursor"})

    assert recorder.calls[0]["cursor"] == "tampered-cursor"
    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "invalid_cursor"
    assert error["message"] == "cursor is not a cursor issued by this API"
    assert "tampered-cursor" not in response.text


@pytest.mark.parametrize(
    ("params", "expected"),
    [
        pytest.param({}, 100, id="default-100"),
        pytest.param({"limit": "1"}, 1, id="at-the-floor"),
        pytest.param({"limit": "500"}, 500, id="at-the-ceiling"),
    ],
)
async def test_limit_inside_the_page_bound_reaches_the_service(
    monkeypatch: pytest.MonkeyPatch, params: Mapping[str, str], expected: int
) -> None:
    """An in-range page size reaches the search service, and an absent one defaults to 100."""
    recorder = SearchRecorder()
    monkeypatch.setattr(logs, "search", recorder)
    app = _build_app(FakeSession())

    response = await _get(app, headers=_bearer(), params=params)

    assert response.status_code == 200
    assert recorder.calls[0]["limit"] == expected


@pytest.mark.parametrize(
    "limit",
    ["0", "-5", "501", "1000"],
    ids=["zero", "negative", "one-past-the-ceiling", "far-above-the-ceiling"],
)
async def test_limit_outside_the_page_bound_is_refused_before_the_service(
    monkeypatch: pytest.MonkeyPatch, limit: str
) -> None:
    """A page size off either end of 1-500 is a request-validation 422 naming ``limit``.

    The query parameter carries the same window the log store holds, so FastAPI refuses the
    request before the handler runs: the search service is never called and no silently
    resized page is produced. The uniform error envelope is ``app.main``'s validation handler,
    which ``tests/integration/test_routes_logs.py`` asserts over the assembled app; this unit
    suite installs only the ``AppError`` handler, so the locator pydantic reports for the
    rejected parameter is what is checked here.
    """
    recorder = SearchRecorder()
    monkeypatch.setattr(logs, "search", recorder)
    app = _build_app(FakeSession())

    response = await _get(app, headers=_bearer(), params={"limit": limit})

    assert response.status_code == 422
    assert [error["loc"][-1] for error in response.json()["detail"]] == ["limit"]
    assert recorder.calls == []


# --- The page shape --------------------------------------------------------------


async def test_a_page_renders_the_rows_and_the_cursor_the_service_returned(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorder = SearchRecorder(items=[_entry(11, "boom")], next_cursor="next-page")
    monkeypatch.setattr(logs, "search", recorder)
    app = _build_app(FakeSession())

    response = await _get(app, headers=_bearer())

    assert response.status_code == 200
    assert response.json() == {
        "items": [_wire(11, "boom")],
        "next_cursor": "next-page",
    }


# --- The rate limit --------------------------------------------------------------


def _frozen_clock() -> float:
    """Return one constant instant, so no refill can happen while a test runs."""
    return 1_000.0


async def test_the_sixty_first_search_in_a_minute_is_rate_limited(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sixty searches pass and the sixty-first is refused inside one window.

    The bucket refills continuously at one token a second, so counting sixty-one
    in-process requests would otherwise depend on how long the host takes to serve them:
    a slow run enough to spend a second would refill a token and admit the last request.
    The dependency's limiter is replaced with one on a pinned clock, the seam
    ``tests/unit/test_ratelimit.py`` drives, so only the count decides the answer.
    """
    recorder = SearchRecorder()
    monkeypatch.setattr(logs, "search", recorder)
    monkeypatch.setattr(deps_module, "limiter", Limiter(clock=_frozen_clock))
    app = _build_app(FakeSession())
    headers = _bearer()
    transport = httpx.ASGITransport(app=app)

    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        for _ in range(60):
            allowed = await _get(app, headers=headers, client=client)
            assert allowed.status_code == 200
        refused = await _get(app, headers=headers, client=client)

    assert refused.status_code == 429
    assert refused.json()["error"]["code"] == "rate_limited"
    assert int(refused.headers["Retry-After"]) >= 1
    assert len(recorder.calls) == 60


# --- The route shapes ------------------------------------------------------------


def test_the_router_declares_the_log_routes_and_the_operator_ticket_gate() -> None:
    routes = {route.path: route for route in routes_logs.router.routes}
    assert set(routes) == {"/logs", "/logs/tail"}

    search_route = routes["/logs"]
    assert isinstance(search_route, APIRoute)
    assert search_route.methods == {"GET"}
    assert search_route.response_model is LogSearchResponse
    assert sorted(field.alias for field in search_route.dependant.query_params) == LOG_QUERY_PARAMS

    tail_route = routes["/logs/tail"]
    assert isinstance(tail_route, APIWebSocketRoute)
    assert len(tail_route.dependant.dependencies) == 1
    gate = _closure(tail_route.dependant.dependencies[0].call)
    assert gate["resource"] is TicketResource.logs
    assert gate["required_role"] == "operator"
    assert gate["params_builder"] is log_tail_params


# --- The tail socket -------------------------------------------------------------


async def test_a_missing_or_disabled_source_answers_one_end_frame_and_closes_1000(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scope_session = _install_source(monkeypatch, present=False)
    script = _install_tail(monkeypatch)
    ws = FakeWebSocket()

    await routes_logs.tail_logs(ws, _ticket())

    assert ws.accepted
    assert ws.sent == [{"type": "end", "lines": [], "reason": "source removed"}]
    assert ws.closed == [1000]
    assert script.calls == [], "no tail is opened for a source that is not there"
    statement = str(scope_session.statements[0])
    assert "log_sources.id" in statement
    assert "log_sources.host_id" in statement
    assert "log_sources.enabled IS true" in statement


async def test_frames_are_relayed_verbatim_and_the_end_frame_closes_1000(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_source(monkeypatch, present=True)
    script = _install_tail(monkeypatch)
    script.feed(
        LogTailFrame(type="log", lines=[_entry(11, "boom")]),
        LogTailFrame(type="log", dropped=4),
        LogTailFrame(type="end", reason="source removed"),
    )
    ws = FakeWebSocket()

    await routes_logs.tail_logs(ws, _ticket())

    assert ws.sent == [
        {"type": "log", "lines": [_wire(11, "boom")]},
        {"type": "log", "lines": [], "dropped": 4},
        {"type": "end", "lines": [], "reason": "source removed"},
    ]
    assert ws.closed == [1000]
    assert script.closed
    assert script.calls == [(HOST_ID, SOURCE_ID)]


async def test_paused_lines_are_coalesced_into_one_notice_on_resume(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_source(monkeypatch, present=True)
    script = _install_tail(monkeypatch)
    ws = FakeWebSocket()
    ws.push_frame({"type": "pause"})
    task = asyncio.create_task(routes_logs.tail_logs(ws, _ticket()))
    await _wait_until(lambda: ws.received == 1, "the reader did not take the pause")

    script.feed(LogTailFrame(type="log", lines=[_entry(1, "first")]))
    await script.wait_idle()
    script.feed(LogTailFrame(type="log", dropped=2))
    await script.wait_idle()
    assert ws.sent == [], "frames yielded while paused are counted, not buffered"

    # The notice leaves on the resume alone: nothing is fed to the generator afterwards, so
    # a relay that waited for the next line would send nothing here at all. The count is the
    # skipped line plus the two the service itself reported dropped.
    ws.push_frame({"type": "resume"})
    await _wait_until(lambda: ws.received == 2, "the reader did not take the resume")
    await _wait_until(lambda: len(ws.sent) == 1, "the coalesced notice did not arrive on resume")
    assert ws.sent == [{"type": "log", "lines": [], "dropped": 3}]
    assert ws.closed == [], "the socket stays open after the notice"

    script.feed(LogTailFrame(type="end", reason="source removed"))
    await task
    assert ws.closed == [1000]


async def test_the_coalesced_notice_precedes_the_next_batch_after_resume(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_source(monkeypatch, present=True)
    script = _install_tail(monkeypatch)
    ws = FakeWebSocket()
    ws.push_frame({"type": "pause"})
    task = asyncio.create_task(routes_logs.tail_logs(ws, _ticket()))
    await _wait_until(lambda: ws.received == 1, "the reader did not take the pause")

    script.feed(LogTailFrame(type="log", lines=[_entry(1, "missed"), _entry(2, "also missed")]))
    await script.wait_idle()

    ws.push_frame({"type": "resume"})
    await _wait_until(lambda: ws.received == 2, "the reader did not take the resume")
    await _wait_until(lambda: len(ws.sent) == 1, "the coalesced notice did not arrive on resume")
    script.feed(LogTailFrame(type="log", lines=[_entry(3, "delivered")]))
    await script.wait_idle()
    assert ws.sent == [
        {"type": "log", "lines": [], "dropped": 2},
        {"type": "log", "lines": [_wire(3, "delivered")]},
    ]

    # A second pause re-arms the resume wait and opens a fresh count: the notice for the
    # new gap covers only what was lost after the first one was reported.
    ws.push_frame({"type": "pause"})
    await _wait_until(lambda: ws.received == 3, "the reader did not take the second pause")
    script.feed(LogTailFrame(type="log", lines=[_entry(4, "missed again")]))
    await script.wait_idle()
    ws.push_frame({"type": "resume"})
    await _wait_until(lambda: ws.received == 4, "the reader did not take the second resume")
    await _wait_until(lambda: len(ws.sent) == 3, "the second coalesced notice did not arrive")
    assert ws.sent[2] == {"type": "log", "lines": [], "dropped": 1}

    script.feed(LogTailFrame(type="end", reason="source removed"))
    await task
    assert ws.closed == [1000]


async def test_lines_skipped_while_paused_are_reported_ahead_of_the_end_frame(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_source(monkeypatch, present=True)
    script = _install_tail(monkeypatch)
    ws = FakeWebSocket()
    ws.push_frame({"type": "pause"})
    task = asyncio.create_task(routes_logs.tail_logs(ws, _ticket()))
    await _wait_until(lambda: ws.received == 1, "the reader did not take the pause")

    script.feed(
        LogTailFrame(type="log", lines=[_entry(1, "first"), _entry(2, "second")]),
        LogTailFrame(type="log", dropped=5),
        # The terminal `end` frame still reaches a paused browser: it carries no lines and
        # is the one frame that says why the socket is about to close.
        LogTailFrame(type="end", reason="source removed"),
    )
    await task

    assert ws.sent == [
        {"type": "log", "lines": [], "dropped": 7},
        {"type": "end", "lines": [], "reason": "source removed"},
    ]
    assert ws.closed == [1000]
    assert script.closed


async def test_a_client_disconnect_while_paused_leaves_no_task_behind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_source(monkeypatch, present=True)
    script = _install_tail(monkeypatch)
    ws = FakeWebSocket()
    ws.push_frame({"type": "pause"})
    task = asyncio.create_task(routes_logs.tail_logs(ws, _ticket()))
    await _wait_until(lambda: ws.received == 1, "the reader did not take the pause")
    script.feed(LogTailFrame(type="log", lines=[_entry(1, "missed")]))
    await script.wait_idle()
    assert ws.sent == []

    # A paused relay waits on the resume event and a pending pull at once; neither may
    # outlive the handler, and the generator is closed before it goes.
    ws.disconnect()
    await task

    assert ws.sent == [], "no notice is owed to a browser that has already gone"
    assert ws.closed == [], "no close frame is attempted on a peer that is already gone"
    assert script.closed
    assert [t for t in asyncio.all_tasks() if t is not asyncio.current_task()] == []


async def test_malformed_and_unknown_client_frames_are_ignored_without_closing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_source(monkeypatch, present=True)
    script = _install_tail(monkeypatch)
    ws = FakeWebSocket()
    for text in (
        "not json at all",
        "[]",
        json.dumps({"type": "log", "lines": []}),
        json.dumps({"type": "pause", "unknown_member": True}),
        json.dumps({"type": "pauseeee"}),
    ):
        ws.push(text)
    task = asyncio.create_task(routes_logs.tail_logs(ws, _ticket()))
    await _wait_until(lambda: ws.received == 5, "the reader did not take every frame")

    # None of the five was a valid `pause`, so the stream is still delivering.
    script.feed(LogTailFrame(type="log", lines=[_entry(4, "delivered")]))
    await script.wait_idle()
    assert ws.sent == [{"type": "log", "lines": [_wire(4, "delivered")]}]
    assert ws.closed == [], "no malformed frame closes the socket"

    script.feed(LogTailFrame(type="end", reason="source removed"))
    await task
    assert ws.closed == [1000]


async def test_a_client_disconnect_ends_the_handler_and_releases_the_subscription(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_source(monkeypatch, present=True)
    ws = FakeWebSocket()
    task = asyncio.create_task(routes_logs.tail_logs(ws, _ticket()))
    await _wait_until(
        lambda: logs.subscriber_count(HOST_ID, SOURCE_ID) == 1,
        "the real tail generator did not subscribe",
    )

    ws.disconnect()
    await task

    assert logs.subscriber_count(HOST_ID, SOURCE_ID) == 0
    assert ws.sent == []
    # No close frame is attempted on a peer that is already gone: the socket is closed.
    assert ws.closed == []
    assert ws.client_state is WebSocketState.DISCONNECTED
    assert [t for t in asyncio.all_tasks() if t is not asyncio.current_task()] == []


@pytest.mark.parametrize(
    ("failure", "code", "error_detail"),
    [
        pytest.param(
            AppError(
                code=ErrorCode.storage_unavailable,
                message="storage-is-unreachable",
                status_code=503,
            ),
            "storage_unavailable",
            None,
            id="app-error",
        ),
        pytest.param(
            RuntimeError("storage-is-unreachable"),
            "internal_error",
            "RuntimeError: storage-is-unreachable",
            id="unexpected-error",
        ),
    ],
)
async def test_an_unexpected_failure_closes_1011_with_structured_fields(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    failure: BaseException,
    code: str,
    error_detail: str | None,
) -> None:
    _install_source(monkeypatch, present=True)

    async def _failing_frames(
        host_id: str, source_id: int, **_kwargs: object
    ) -> AsyncIterator[LogTailFrame]:
        raise failure
        yield LogTailFrame(type="end")  # pragma: no cover - makes this an async generator

    monkeypatch.setattr(logs, "tail_frames", _failing_frames)
    caplog.set_level(logging.WARNING, logger="app.api.routes_logs")
    ws = FakeWebSocket()

    await routes_logs.tail_logs(ws, _ticket())

    assert ws.closed == [1011]
    records = [record for record in caplog.records if record.name == "app.api.routes_logs"]
    assert len(records) == 1, "the unexpected failure is the only warning recorded"
    failed = records[0]
    assert failed.getMessage() == "log tail failed"
    assert getattr(failed, "host_id", None) == HOST_ID
    assert getattr(failed, "source_id", None) == SOURCE_ID
    assert getattr(failed, "error_code", None) == code
    assert getattr(failed, "error", None) == error_detail
    if error_detail is None:
        # An AppError's message is caller-facing prose and never reaches a record.
        assert "storage-is-unreachable" not in caplog.text


async def test_the_tail_never_logs_a_line_message(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install_source(monkeypatch, present=True)
    script = _install_tail(monkeypatch)
    secret_text = "con" + "nection-string-password=hunter2"
    script.feed(
        LogTailFrame(type="log", lines=[_entry(5, secret_text)]),
        LogTailFrame(type="end", reason="source removed"),
    )
    caplog.set_level(logging.DEBUG, logger="app.api.routes_logs")
    ws = FakeWebSocket()

    await routes_logs.tail_logs(ws, _ticket())

    assert ws.sent[0]["lines"][0]["message"] == secret_text
    records = [record for record in caplog.records if record.name == "app.api.routes_logs"]
    assert records, "the handler should record the closing summary"
    closed = records[-1]
    assert closed.getMessage() == "log tail closed"
    assert getattr(closed, "host_id", None) == HOST_ID
    assert getattr(closed, "source_id", None) == SOURCE_ID
    assert getattr(closed, "frames", None) == 2
    assert getattr(closed, "close_code", None) == 1000
    assert secret_text not in caplog.text
    assert all(secret_text not in repr(record.__dict__) for record in records)


async def test_an_unexpected_failure_logs_a_redacted_bounded_diagnostic(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install_source(monkeypatch, present=True)
    password = "hun" + "ter2"
    dsn = f"postgresql://fleetview:{password}@db:5432/fleetview"
    # A credential inside a verbose driver message: the record must mask the password
    # and stay within the bound however much text the failure carried.
    message = f"could not reach {dsn}: " + "x" * 2_000

    async def _failing_frames(
        host_id: str, source_id: int, **_kwargs: object
    ) -> AsyncIterator[LogTailFrame]:
        raise RuntimeError(message)
        yield LogTailFrame(type="end")  # pragma: no cover - makes this an async generator

    monkeypatch.setattr(logs, "tail_frames", _failing_frames)
    caplog.set_level(logging.WARNING, logger="app.api.routes_logs")
    ws = FakeWebSocket()

    await routes_logs.tail_logs(ws, _ticket())

    assert ws.closed == [1011]
    records = [record for record in caplog.records if record.name == "app.api.routes_logs"]
    assert len(records) == 1
    detail = getattr(records[0], "error", None)
    assert isinstance(detail, str)
    assert detail.startswith("RuntimeError: ")
    assert "postgresql://fleetview:***@db:5432/fleetview" in detail
    assert password not in detail
    assert password not in caplog.text
    assert len(detail) <= 300
