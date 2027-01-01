"""Integration tests for the log surface against a real day-partitioned PostgreSQL 17.

``GET /api/v1/logs`` and ``WS /api/v1/logs/tail`` are asserted here over the schema the
migrations build: the ``log_entries`` parent declared ``PARTITION BY RANGE (ts)``, the
trigger that fills ``ts_search`` from the message, the bound-parameter
``websearch_to_tsquery('english', :q)`` predicate, the ``ts DESC, id DESC`` page order and
the opaque ``(ts, id)`` cursor that continues it (plan 0.4.4, 0.7.3). The service, the SQL,
the partition and the router are the product's own — nothing about them is doubled.

What this module proves, section by section:

* **The page contract.** ``{items, next_cursor}`` with each item carrying exactly ``id``,
  ``ts``, ``host_id``, ``source``, ``level`` and ``message``; a query that matches nothing
  answers ``200`` with ``items == []`` and ``next_cursor is None`` rather than a 404 or a
  500 (plan 0.10.2 row 6); a ``limit`` outside the 1-500 window the plan publishes and a
  ``source_id`` outside the bigint range are both ``validation_error``.
* **Full-text semantics, not substring matching.** ``q`` reaches PostgreSQL as a bound
  parameter through ``websearch_to_tsquery``, so a query is stemmed (``latencies`` finds
  ``latency``), order-insensitive (``gateway payment`` finds the line whose words are
  reversed), phrase-aware (a quoted pair that never appears adjacently matches nothing) and
  a broken or wordless query is answered as a page rather than as a SQL error. Binding the
  term is also why no query text can become SQL syntax.
* **Cursor paging.** The cursor is the opaque ``(ts, id)`` of the previous page's last row:
  consecutive pages never overlap and never skip, a page boundary survives two rows sharing
  one instant — the case a bare ``id`` cursor gets wrong — the cursor parses as no integer,
  and a tampered one is refused as ``invalid_cursor``.
* **The published limits and the socket.** Sixty searches a minute per user, the
  sixty-first answering ``429 rate_limited`` with ``Retry-After``, and
  ``WS /api/v1/logs/tail`` driven through its own ticket gate: a ``logs`` ticket is
  single-use and bound to one ``(host_id, source_id)`` pair, the stream batches the lines an
  agent ships, ``pause`` holds delivery back while ``resume`` reports what it held, the tail
  is operator-only, and a source an administrator disables ends the stream with
  ``reason: "source removed"`` followed by close ``1000``.

**Why the tail is driven with a doubled transport and ``run_ws_handler``.** ``httpx`` has no
WebSocket transport, and Starlette's synchronous ``TestClient`` would run the application on
a second event loop that the asyncpg connections the fixtures opened on the pytest loop
cannot serve. ``run_ws_handler`` therefore awaits the route's own coroutine on the pytest
loop with the socket doubled, so the real handler, the real ``ticket_dependency``, the real
ticket consumption and the real close codes (``4401``, ``4403``, ``1000``) all run; only
the transport is a stand-in. ``TailWebSocket`` extends ``tests/conftest.py``'s
``FakeWebSocket``, which already carries the Starlette ``URL``, the ``cookies`` mapping the
ticket dependency reads the session cookie from and the two connection states the handler
branches on, with a ``receive`` that waits for the test instead of reporting a disconnect
as soon as its script is spent.

**Determinism.** Every seeded row is stamped on the current UTC day at one fixed time of
day: the day partition that exists is today's, which migration ``0002`` creates and the
hourly worker keeps ahead of midnight, so a corpus carrying a past calendar date would find
no partition to land in. Rows go in through the real ``POST /api/v1/agent/logs`` route, never
by opening ``fixtures/log-corpus.ndjson`` — that file belongs to the root ``tests/e2e``
suite. No test sleeps to synchronise: the tail batcher's one 500 ms window and every frame
the handler sends are awaited on events with a bounded ``asyncio.wait_for``, and the single
condition with no event behind it — the generator's subscription, one database round trip
after the socket opens — is a bounded poll that fails on its deadline.

No user rules govern this module (plan 0.12 records that none were provided).
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from datetime import time as time_of_day
from typing import Any

import httpx
import pytest
from starlette.exceptions import WebSocketException
from starlette.websockets import WebSocketState

import app.api.deps as deps_module
from app.api import routes_logs
from app.db.models import Host, LogSource
from app.schemas.common import ErrorCode
from app.security import jwt as jwt_module
from app.security.ratelimit import SEARCH_PER_USER, Limiter
from app.security.tickets import Ticket, TicketResource
from app.services import logs
from tests.conftest import (
    TEST_USER_PASSWORD,
    FakeWebSocket,
    agent_headers,
    assert_close_code,
    login,
    refresh_cookie,
    run_ws_handler,
)

pytestmark = pytest.mark.integration

# The tail route, taken from the router the application mounts. Driving the socket through
# the route's own handler and its own ticket dependency is what keeps this module from
# becoming a second copy of the gate it is proving.
_TAIL_ROUTE = next(
    route for route in routes_logs.router.routes if getattr(route, "path", None) == "/logs/tail"
)

# The one fixed time of day every seeded row is stamped at, on the current UTC day. Only
# today's partition exists (migration 0002 creates it, the hourly worker keeps it ahead of
# midnight), so a corpus stamped with a past calendar day would find no partition to land in
# and the store would refuse the batch (plan 0.4.4).
_CORPUS_TIME_OF_DAY = time_of_day(10, 15, 30)

# The largest id `log_sources.id` can hold: the column is a signed 64-bit bigint, so the
# route bounds `source_id` to it and a larger value is a request-validation refusal.
_MAX_SOURCE_ID = (1 << 63) - 1

# The member sets of one page and of one row, as the dashboard types them (plan 0.7.3): a
# page carries the rows and its cursor, and a row names its host and source by the ids and
# name the search joined.
_ITEM_KEYS = frozenset({"id", "ts", "host_id", "source", "level", "message"})
_PAGE_KEYS = frozenset({"items", "next_cursor"})

# How often a bounded poll of a condition with no event behind it looks again. The waits
# that need it are one database round trip long, so a few milliseconds is the difference
# between failing on a healthy handler and passing promptly.
_POLL_INTERVAL_SECONDS = 0.005

# The bound on a frame the tail is expected to send: the batcher closes its window 500 ms
# after the first line of a batch (plan 0.4.5), so five seconds leaves it a wide margin
# without letting a broken relay hang the suite.
_TAIL_BOUND_SECONDS = 5.0

# The bound on "nothing is delivered while paused". It sits well above the 500 ms flush
# window on purpose: a relay that ignored the pause would have flushed inside this window,
# which is what makes the timeout an assertion about the pause rather than a fixed sleep.
_PAUSE_BOUND_SECONDS = 1.5

# The sentinel a test pushes to model a browser closing its tab.
_DISCONNECT = object()


@dataclass(frozen=True)
class Line:
    """One seeded log line: its offset from the corpus instant, its level and its message."""

    offset_seconds: int
    level: str
    message: str


# The corpus every count in this module is asserted against. Two rows carry the phrase the
# acceptance suite searches for, two share one instant so a page boundary falls between
# them, one carries a level spelling the store has to fall back from, and one sits on a
# second source and one on a second host so the source and host filters have something to
# exclude. The row sharing the instant is listed after the disk line, so its identity is
# the higher of the two and it is the one the descending order returns first.
APP_LINES: tuple[Line, ...] = (
    Line(-400, "error", "payment-gateway timeout after 30s"),
    Line(-300, "warn", "payment-gateway timeout retried on attempt 2"),
    Line(-200, "error", "disk latency spike on vda"),
    Line(-200, "info", "same instant neighbour of the disk line"),
    Line(-100, "verbose", "unstructured line without any level word"),
)

ACCESS_LINES: tuple[Line, ...] = (Line(-250, "info", "GET /healthz 200 in 4ms"),)

PEER_LINES: tuple[Line, ...] = (Line(-350, "info", "peer node heartbeat ok"),)

# The two rows that carry the phrase the acceptance suite searches for, newest first: the
# answer every phrase query below is asserted against.
_PHRASE_HITS: tuple[str, ...] = (
    "payment-gateway timeout retried on attempt 2",
    "payment-gateway timeout after 30s",
)


@dataclass(frozen=True)
class Corpus:
    """The seeded fleet: two hosts, three sources and the seven rows above."""

    origin: datetime
    host: Host
    other_host: Host
    app: LogSource
    access: LogSource
    peer: LogSource
    headers: dict[str, str]
    peer_headers: dict[str, str]

    def offset(self, seconds: int) -> datetime:
        """Return the corpus instant shifted by ``seconds``."""
        return self.origin + timedelta(seconds=seconds)


class TailWebSocket(FakeWebSocket):
    """The conftest socket double with a ``receive`` that waits for the test to queue a frame.

    ``tests/conftest.py``'s ``FakeWebSocket`` already carries the query string, the headers,
    the Starlette ``URL`` a refusal log reads, the ``cookies`` mapping the ticket dependency
    identifies the caller from and the two connection states
    ``app.api.routes_logs._close_quietly`` and ``app.api.deps._deny`` branch on. What the
    tail route needs beyond it is a socket that outlives its script: a tail lives until one
    side closes it, so this double's ``receive`` blocks on its own queue until the test
    pushes the next browser frame or the disconnect sentinel, instead of reporting a
    disconnect as soon as a scripted inbound is spent.

    Everything the base class records is kept: ``sent`` holds each JSON frame the handler
    wrote, ``close_code`` and ``close_reason`` the close it chose, ``accepted`` the
    handshake. ``received`` counts the inbound frames the reader has taken, so a test waits
    for the reader to have applied a ``pause`` before it seeds the line that pause must hold.
    """

    def __init__(self, **kwargs: Any) -> None:
        inbound = list(kwargs.pop("inbound", ()) or ())
        super().__init__(**kwargs)
        self.client_state = WebSocketState.CONNECTING
        self.application_state = WebSocketState.CONNECTING
        self.received = 0
        self._queue: asyncio.Queue[Any] = asyncio.Queue()
        for item in inbound:
            self._queue.put_nowait(item)
        self._frames = asyncio.Event()
        self._reads = asyncio.Event()

    async def accept(self, subprotocol: str | None = None) -> None:
        """Record the handshake acceptance and move both sides to CONNECTED."""
        await super().accept(subprotocol)
        self.client_state = WebSocketState.CONNECTED
        self.application_state = WebSocketState.CONNECTED

    async def send_json(self, payload: Any) -> None:
        """Record one outbound frame and wake a test waiting for it."""
        await super().send_json(payload)
        self._frames.set()

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        """Record the close the handler chose and mark the connection closed."""
        await super().close(code=code, reason=reason)
        self.client_state = WebSocketState.DISCONNECTED
        self.application_state = WebSocketState.DISCONNECTED

    def push(self, frame: Mapping[str, Any] | str) -> None:
        """Queue one browser frame for the handler's reader."""
        self._queue.put_nowait(frame)

    def disconnect(self) -> None:
        """Queue the disconnect a browser sends when its tab closes."""
        self._queue.put_nowait(_DISCONNECT)

    async def receive(self) -> Any:
        """Answer the next queued browser frame, waiting for one to be queued."""
        item = await self._queue.get()
        self.received += 1
        self._reads.set()
        if item is _DISCONNECT:
            # Starlette moves both states to DISCONNECTED as soon as the peer's disconnect
            # frame arrives, which is what makes a close frame on a vanished peer a no-op.
            self.client_state = WebSocketState.DISCONNECTED
            self.application_state = WebSocketState.DISCONNECTED
            return {"type": "websocket.disconnect", "code": 1000}
        text = item if isinstance(item, str) else json.dumps(item)
        return {"type": "websocket.receive", "text": text}

    async def wait_for_frames(self, count: int, *, within: float) -> list[dict[str, Any]]:
        """Wait until at least ``count`` frames have been written, within a bound.

        Event-driven rather than polled: ``send_json`` sets the event, so the wait returns
        the instant the handler writes the frame, and a timeout is a statement about nothing
        arriving rather than a fixed sleep.
        """

        async def _wait() -> None:
            while len(self.sent) < count:
                self._frames.clear()
                if len(self.sent) >= count:
                    return
                await self._frames.wait()

        await asyncio.wait_for(_wait(), within)
        return list(self.sent[:count])

    async def wait_for_reads(self, count: int, *, within: float) -> None:
        """Wait until the handler's reader has taken ``count`` inbound frames."""

        async def _wait() -> None:
            while self.received < count:
                self._reads.clear()
                if self.received >= count:
                    return
                await self._reads.wait()

        await asyncio.wait_for(_wait(), within)


# ------------------------------------------------------------------------------- helpers


async def _until(condition: Callable[[], bool], *, within: float = _TAIL_BOUND_SECONDS) -> None:
    """Poll ``condition`` until it holds, failing if it has not inside ``within`` seconds.

    The bounded replacement for a fixed sleep, for the one condition in this module that has
    neither an event nor a frame behind it: the tail generator subscribes on its first
    ``anext``, which the route reaches only after the source check's database round trip
    returns, so the wait has to let real time pass. Every other wait here is event-driven.
    """
    deadline = time.monotonic() + within
    while not condition():
        if time.monotonic() >= deadline:
            raise AssertionError(f"the condition did not hold within {within:g}s")
        await asyncio.sleep(_POLL_INTERVAL_SECONDS)


def _instant(value: str) -> datetime:
    """Return the aware UTC instant a wire timestamp names."""
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


async def seed_lines(
    client: httpx.AsyncClient,
    host: Host,
    source: LogSource,
    lines: Sequence[Line],
    *,
    origin: datetime,
    headers: Mapping[str, str],
    dropped: int = 0,
) -> None:
    """Post one batch of lines through the real ``POST /api/v1/agent/logs`` route.

    Every row carries an explicit timestamp and level, so each test controls its own corpus
    and no count in this module depends on the store's fallback clock or on a line's own
    text. The route's ``202`` is asserted here rather than in each test: a batch that was
    refused would make the assertion that follows look like a search defect.
    """
    body = {
        "schema_version": 1,
        "host_id": host.id,
        "source_id": source.id,
        "sent_at": origin.isoformat(),
        "dropped": dropped,
        "lines": [
            {
                "ts": (origin + timedelta(seconds=line.offset_seconds)).isoformat(),
                "level": line.level,
                "message": line.message,
            }
            for line in lines
        ],
    }
    response = await client.post("/api/v1/agent/logs", json=body, headers=dict(headers))
    assert response.status_code == 202, response.text


async def _search(
    client: httpx.AsyncClient, headers: Mapping[str, str], **params: str
) -> httpx.Response:
    """Get one page of stored lines with the query parameters ``GET /logs`` publishes."""
    return await client.get("/api/v1/logs", params=params, headers=dict(headers))


def _page_of(response: httpx.Response) -> dict[str, Any]:
    """Return the page body a search answered, asserting the status and the envelope's keys.

    Every assertion in this module reads its rows through this function, so a page that
    answered anything but ``200 {items, next_cursor}`` fails here rather than looking like
    an empty result.
    """
    assert response.status_code == 200, response.text
    body = response.json()
    assert set(body) == _PAGE_KEYS
    return dict(body)


def _items_of(response: httpx.Response) -> list[dict[str, Any]]:
    """Return the rows of the page a search answered."""
    return list(_page_of(response)["items"])


def _b64(payload: str) -> str:
    """Encode one cursor payload the way the opaque cursor is spelled (plan 0.7.3)."""
    return base64.urlsafe_b64encode(payload.encode("ascii")).decode("ascii").rstrip("=")


async def _socket_cookie(client: httpx.AsyncClient, user: Any) -> dict[str, str]:
    """Return the handshake header carrying the refresh cookie a signed-in browser sends.

    A browser cannot set request headers on a WebSocket, so ``app.api.deps`` identifies the
    caller from the ``HttpOnly`` refresh cookie the login response set. Going through
    ``POST /api/v1/auth/login`` mints the session row, its argon2id digest and its expiry
    the way the browser does, instead of fabricating a cookie the store never issued.
    """
    response = await login(client, user.email, TEST_USER_PASSWORD)
    assert response.status_code == 200, response.text
    value = refresh_cookie(response)
    assert value, "the login response set no refresh cookie"
    return {"cookie": f"{jwt_module.REFRESH_COOKIE_NAME}={value}"}


async def _tail_ticket(websocket: TailWebSocket) -> Ticket:
    """Run the ticket gate ``/logs/tail`` declares for one socket, as FastAPI would.

    The dependency the route itself carries: it reads the session cookie off the handshake,
    consumes the single-use ticket for that user, that resource and that parameter digest,
    and re-checks the surface's role. A refusal is the ``WebSocketException`` carrying the
    close code the framework's middleware would put on the wire.
    """
    dependency = _TAIL_ROUTE.dependant.dependencies[0].call
    granted: Ticket = await dependency(websocket)
    return granted


async def _open_tail(websocket: TailWebSocket) -> asyncio.Task[Any]:
    """Resolve the socket's ticket, then start the route's handler on the pytest loop."""
    ticket = await _tail_ticket(websocket)
    return asyncio.create_task(run_ws_handler(_TAIL_ROUTE.endpoint, websocket, _ticket=ticket))


async def _close_tail(websocket: TailWebSocket, handler: asyncio.Task[Any]) -> None:
    """Hang the browser up and let the handler finish, bounded by the tail's own timeout."""
    websocket.disconnect()
    await asyncio.wait_for(handler, timeout=_TAIL_BOUND_SECONDS)


# ------------------------------------------------------------------------------ fixtures


@pytest.fixture(autouse=True)
def _restore_log_record_factory() -> Iterator[None]:
    """Put the process-wide log-record factory back after each test.

    The application lifespan installs ``app.settings.install_log_redaction``'s factory for
    the whole process, and this module enters that lifespan in every test through the
    ``client`` fixture. The lifespan never uninstalls that factory or the delegate beside
    it, and the chain is acyclic — each install builds its own closure over the delegate
    it found — so a later test that wraps the installed factory does not recurse; the
    factory is put back here to leave the process as it found it, for the same reason
    ``tests/unit/test_main_app.py`` restores it. The conftest ``reset_singletons`` fixture
    puts the interpreter's factory back around every test as well.
    """
    factory = logging.getLogRecordFactory()
    try:
        yield
    finally:
        logging.setLogRecordFactory(factory)


@pytest.fixture
def now(clock: Any) -> datetime:
    """The corpus instant: today in UTC at a fixed time of day, pinned into ``clock``.

    Derived from the current UTC date rather than written as a literal so the rows always
    fall in the day partition migration ``0002`` created for today; the time of day never
    moves, so every offset in the corpus is fixed for the whole run.
    """
    moment = datetime.combine(datetime.now(UTC).date(), _CORPUS_TIME_OF_DAY, tzinfo=UTC)
    clock.set(moment)
    return moment


@pytest.fixture
async def corpus(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_log_source: Callable[..., Any],
    now: datetime,
) -> Corpus:
    """Seed the two-host corpus above through the real ingest route."""
    host, token = await make_host()
    other_host, other_token = await make_host()
    app_source = await make_log_source(host, name="app")
    access_source = await make_log_source(host, name="access", path="/var/log/fleetview/access.log")
    peer_source = await make_log_source(other_host, name="app")
    headers = agent_headers(host, token)
    peer_headers = agent_headers(other_host, other_token)
    await seed_lines(client, host, app_source, APP_LINES, origin=now, headers=headers)
    await seed_lines(client, host, access_source, ACCESS_LINES, origin=now, headers=headers)
    await seed_lines(client, other_host, peer_source, PEER_LINES, origin=now, headers=peer_headers)
    return Corpus(
        origin=now,
        host=host,
        other_host=other_host,
        app=app_source,
        access=access_source,
        peer=peer_source,
        headers=headers,
        peer_headers=peer_headers,
    )


@pytest.fixture
def tail_socket() -> Callable[..., TailWebSocket]:
    """Return a factory for the tail socket double, naming the pair the ticket was minted for."""

    def _build(
        *,
        ticket: str,
        host_id: str,
        source_id: int,
        cookie: Mapping[str, str],
    ) -> TailWebSocket:
        return TailWebSocket(
            query={"ticket": ticket, "host_id": host_id, "source_id": str(source_id)},
            headers=dict(cookie),
            path="/api/v1/logs/tail",
        )

    return _build


# --------------------------------------------------------------------------------- search


async def test_the_page_carries_the_documented_wire_shape(
    client: httpx.AsyncClient, corpus: Corpus, viewer_headers: dict[str, str]
) -> None:
    """One page of ``GET /logs`` is ``{items, next_cursor}`` and one row has six members.

    The dashboard types an item as ``{id, ts, host_id, source, level, message}`` and reads
    the source by its name rather than its id, so both halves of the shape are asserted
    exactly: a renamed or added member is a breaking change to the contract, not a detail.
    """
    items = _items_of(await _search(client, viewer_headers, host_id=corpus.host.id))

    assert len(items) == 6, "five rows on the host's app source and one on its access source"
    for item in items:
        assert set(item) == _ITEM_KEYS
        assert item["host_id"] == corpus.host.id
        assert item["level"] in {"debug", "info", "warn", "error"}
    assert {item["source"] for item in items} == {corpus.app.name, corpus.access.name}
    # Newest first. The unrecognised `verbose` level spelling was stored as the `info`
    # fallback the store documents (plan 0.4.8), not refused.
    assert [item["message"] for item in items] == [
        "unstructured line without any level word",
        "same instant neighbour of the disk line",
        "disk latency spike on vda",
        "GET /healthz 200 in 4ms",
        "payment-gateway timeout retried on attempt 2",
        "payment-gateway timeout after 30s",
    ]


async def test_two_rows_sharing_an_instant_are_ordered_by_descending_id(
    client: httpx.AsyncClient, corpus: Corpus, viewer_headers: dict[str, str]
) -> None:
    """The page order is ``ts DESC, id DESC``: the identity breaks a tie inside one instant.

    Two rows at the same instant must be ordered by identity rather than left to the
    storage's discretion, because a page boundary between them is only meaningful if the
    order is total — which is what the ``(ts, id)`` cursor continues from.
    """
    items = _items_of(await _search(client, viewer_headers, host_id=corpus.host.id))

    instants = [_instant(item["ts"]) for item in items]
    assert instants == sorted(instants, reverse=True)

    tied = [item for item in items if _instant(item["ts"]) == corpus.offset(-200)]
    assert len(tied) == 2, "the corpus seeds two rows at one instant"
    assert tied[0]["id"] > tied[1]["id"]
    assert [item["message"] for item in tied] == [
        "same instant neighbour of the disk line",
        "disk latency spike on vda",
    ]


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        pytest.param(
            "payment-gateway",
            _PHRASE_HITS,
            id="phrase",
        ),
        pytest.param(
            "PAYMENT-GATEWAY",
            _PHRASE_HITS,
            id="case-insensitive",
        ),
        pytest.param(
            "payment-gateway timeout",
            _PHRASE_HITS,
            id="phrase-and-word",
        ),
        pytest.param("latencies", ("disk latency spike on vda",), id="stemmed"),
        pytest.param(
            "gateway payment",
            _PHRASE_HITS,
            id="word-order-ignored",
        ),
        pytest.param('"disk payment"', (), id="quoted-phrase-never-adjacent"),
    ],
)
async def test_full_text_queries_match_through_the_tsvector_column(
    client: httpx.AsyncClient,
    corpus: Corpus,
    viewer_headers: dict[str, str],
    query: str,
    expected: tuple[str, ...],
) -> None:
    """``q`` is a full-text query over ``ts_search``, not a substring match on the message.

    Each case is one a naive ``ILIKE`` gets wrong: ``latencies`` finds a row that only says
    ``latency`` (the term is stemmed), ``gateway payment`` finds two rows whose words are in
    the opposite order (the terms are combined as a conjunction, not as a phrase), and the
    quoted pair that never appears adjacently finds nothing (a quoted phrase is matched as
    one, which is what only a ``tsvector`` query does).
    """
    items = _items_of(await _search(client, viewer_headers, q=query))

    assert [item["message"] for item in items] == list(expected)


async def test_a_query_with_no_matches_is_an_empty_page(
    client: httpx.AsyncClient, corpus: Corpus, viewer_headers: dict[str, str]
) -> None:
    """A query that matched nothing is ``200`` with an empty page, never a 404 or a 500.

    The AAP's own negative case for log search (plan 0.10.2 row 6). The status is asserted
    explicitly here rather than through the shared helper, because the point of the case is
    the status code itself: a search with no hits is a successful answer.
    """
    response = await _search(client, viewer_headers, q="kubernetes")

    assert response.status_code == 200, "a query with no matches is a page, not an error"
    assert response.json() == {"items": [], "next_cursor": None}


@pytest.mark.parametrize(
    "query",
    [
        pytest.param('"', id="lone-quote"),
        pytest.param(":", id="punctuation-only"),
        pytest.param("the", id="stop-word-only"),
    ],
)
async def test_a_broken_or_wordless_query_answers_a_page(
    client: httpx.AsyncClient,
    corpus: Corpus,
    viewer_headers: dict[str, str],
    query: str,
) -> None:
    """A malformed or wordless term narrows the page to nothing instead of failing SQL.

    ``websearch_to_tsquery`` parses what an operator types, so a stray quote, a lone colon
    and a term made only of stop words all become an empty query rather than a syntax
    error. This is the regression guard for both halves of the contract: the term is parsed
    rather than concatenated, and the predicate is passed as a bound parameter, so no text
    a caller sends can reach PostgreSQL as syntax.
    """
    response = await _search(client, viewer_headers, q=query)

    assert response.status_code == 200, response.text
    assert response.json() == {"items": [], "next_cursor": None}


async def test_a_line_over_the_store_cap_is_truncated_rather_than_refused(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_log_source: Callable[..., Any],
    now: datetime,
    viewer_headers: dict[str, str],
) -> None:
    """A line larger than the store's 64 KiB cap is kept cut and marked, never refused.

    The agent's own contract caps a line at 65 536 characters while the store caps the
    stored message at 65 536 *bytes*, so a line of multi-byte text is the case where the two
    disagree: the batch is accepted and the stored line is cut at a character boundary with
    the truncation marker counted inside the cap, which is what a reader needs to see that
    the line was cut rather than silently shortened (plan 0.4.8).
    """
    host, token = await make_host()
    source = await make_log_source(host, name="app")
    oversized = "\u00e9" * 40_000
    assert len(oversized) < logs.MAX_MESSAGE_BYTES < len(oversized.encode("utf-8"))

    await seed_lines(
        client,
        host,
        source,
        (Line(0, "info", oversized),),
        origin=now,
        headers=agent_headers(host, token),
    )
    items = _items_of(await _search(client, viewer_headers, source_id=str(source.id)))

    assert len(items) == 1, "the line was stored cut, not refused"
    stored = items[0]["message"]
    assert stored.endswith("\u2026[truncated]")
    assert len(stored.encode("utf-8")) == logs.MAX_MESSAGE_BYTES
    assert len(stored) < len(oversized)


@pytest.mark.parametrize(
    ("level", "stored", "expected"),
    [
        pytest.param("error", "error", 2, id="error"),
        pytest.param("warn", "warn", 1, id="warn"),
        pytest.param("info", "info", 3, id="info"),
        pytest.param("critical", "error", 2, id="synonym-resolves"),
        pytest.param("fatal", None, 0, id="spelling-the-column-cannot-hold"),
    ],
)
async def test_the_level_filter_narrows_the_page(
    client: httpx.AsyncClient,
    corpus: Corpus,
    viewer_headers: dict[str, str],
    level: str,
    stored: str | None,
    expected: int,
) -> None:
    """``level`` filters on the stored spelling, resolving a synonym and refusing nothing.

    ``critical`` is the same severity as ``error`` and resolves to it, which is what a
    dashboard sending the rule's own vocabulary relies on; ``fatal`` is a level the parser
    can report but the column cannot hold, so the filter is compared as typed and matches
    no row rather than being widened to every ``error`` line.
    """
    items = _items_of(await _search(client, viewer_headers, level=level, host_id=corpus.host.id))

    assert len(items) == expected
    if stored is None:
        assert items == []
    else:
        assert {item["level"] for item in items} == {stored}


async def test_the_host_and_source_filters_narrow_the_page(
    client: httpx.AsyncClient, corpus: Corpus, viewer_headers: dict[str, str]
) -> None:
    """``host_id`` and ``source_id`` each scope the page, alone and together with ``q``.

    Both hosts call a source ``app``, so the source filter can only work by the id the
    agent ships: filtering on one host's ``app`` must not return the other host's rows.
    """
    fleet = _items_of(await _search(client, viewer_headers))
    assert len(fleet) == 7, "the corpus is seven rows across two hosts and three sources"

    on_host = _items_of(await _search(client, viewer_headers, host_id=corpus.host.id))
    assert len(on_host) == 6

    on_peer = _items_of(await _search(client, viewer_headers, host_id=corpus.other_host.id))
    assert [item["message"] for item in on_peer] == ["peer node heartbeat ok"]
    assert on_peer[0]["source"] == corpus.peer.name

    on_access = _items_of(await _search(client, viewer_headers, source_id=str(corpus.access.id)))
    assert [item["message"] for item in on_access] == ["GET /healthz 200 in 4ms"]

    combined = _items_of(
        await _search(
            client,
            viewer_headers,
            q="payment-gateway",
            source_id=str(corpus.app.id),
            host_id=corpus.host.id,
        )
    )
    assert [item["message"] for item in combined] == list(_PHRASE_HITS)


async def test_the_window_is_half_open_on_the_stored_instant(
    client: httpx.AsyncClient, corpus: Corpus, viewer_headers: dict[str, str]
) -> None:
    """``from`` is inclusive and ``to`` is exclusive, as the half-open ``[start, stop)`` is.

    A row stamped exactly at ``to`` is the boundary case: the window the plan publishes is
    half-open, so the row at the end of one window is the row at the start of the next and
    no line is counted twice by two adjacent queries.
    """
    inside = _items_of(
        await _search(
            client,
            viewer_headers,
            host_id=corpus.host.id,
            **{
                "from": corpus.offset(-350).isoformat(),
                "to": corpus.offset(-200).isoformat(),
            },
        )
    )
    assert [item["message"] for item in inside] == [
        "GET /healthz 200 in 4ms",
        "payment-gateway timeout retried on attempt 2",
    ], "the two rows stamped inside [-350, -200), newest first"

    from_the_boundary = _items_of(
        await _search(
            client,
            viewer_headers,
            host_id=corpus.host.id,
            **{"from": corpus.offset(-200).isoformat()},
        )
    )
    assert [item["message"] for item in from_the_boundary] == [
        "unstructured line without any level word",
        "same instant neighbour of the disk line",
        "disk latency spike on vda",
    ], "the boundary instant is inside the window `from` opens"


# The rows seeded for the page bound: one more than the largest page the plan publishes, in
# one batch, so a page at the ceiling has a row behind it and a cursor to continue with.
_BULK_LINES = logs.MAX_LIMIT + 1


@pytest.mark.parametrize(
    "limit",
    ["900", "0", "-3"],
    ids=["above-the-ceiling", "zero", "negative"],
)
async def test_a_limit_outside_the_published_bounds_is_a_validation_error(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    limit: str,
) -> None:
    """``limit`` outside 1-500 is refused at the parameter, never clamped to a page size.

    The query parameter declares the page window the plan publishes and the log store holds,
    so a dashboard asking for a thousand rows or for zero is told which parameter was
    rejected instead of being handed a page it did not ask for. ``source_id`` is the other
    parameter the route bounds, for the same reason: a comparison cannot bind an id outside
    the bigint.
    """
    response = await _search(client, viewer_headers, limit=limit)

    assert response.status_code == 422, response.text
    error = response.json()["error"]
    assert error["code"] == ErrorCode.validation_error.value
    assert set(error["details"]["fields"]) == {"limit"}


async def test_the_largest_published_page_is_served_whole_with_a_cursor(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_log_source: Callable[..., Any],
    now: datetime,
    viewer_headers: dict[str, str],
) -> None:
    """``limit=500`` answers the newest five hundred rows of 501 and a cursor for the rest.

    The page is ordered ``ts DESC, id DESC``, so the row at the ceiling's edge is the last
    one returned and the one behind it is reached through ``next_cursor`` — the page size is
    the caller's choice inside the window rather than a clamp the store applies on its own.
    """
    host, token = await make_host()
    source = await make_log_source(host, name="bulk")
    bulk = tuple(Line(-index, "info", f"bulk line {index}") for index in range(_BULK_LINES))
    await seed_lines(client, host, source, bulk, origin=now, headers=agent_headers(host, token))

    page = _page_of(await _search(client, viewer_headers, limit=str(logs.MAX_LIMIT)))

    items = page["items"]
    assert len(items) == logs.MAX_LIMIT
    assert items[0]["message"] == "bulk line 0", "the page starts at the newest row"
    assert items[-1]["message"] == f"bulk line {logs.MAX_LIMIT - 1}"
    assert page["next_cursor"] is not None, "the row behind the ceiling is still to come"

    rest = _page_of(
        await _search(client, viewer_headers, limit="1", cursor=str(page["next_cursor"]))
    )
    assert [item["message"] for item in rest["items"]] == [f"bulk line {logs.MAX_LIMIT}"]
    # A full page carries a cursor whatever it holds, so the walk ends on the page after it.
    after = _page_of(
        await _search(client, viewer_headers, limit="1", cursor=str(rest["next_cursor"]))
    )
    assert after == {"items": [], "next_cursor": None}


@pytest.mark.parametrize(
    "source_id",
    ["0", "-1", str(_MAX_SOURCE_ID + 1)],
    ids=["zero", "negative", "past-the-bigint"],
)
async def test_a_source_id_outside_the_bigint_range_is_a_validation_error(
    client: httpx.AsyncClient,
    corpus: Corpus,
    viewer_headers: dict[str, str],
    source_id: str,
) -> None:
    """A ``source_id`` the id column cannot hold is refused at the parameter, not in SQL.

    ``log_sources.id`` is a signed 64-bit bigint, so the route bounds the parameter to the
    positive range. Without that bound the value would reach the driver and become a
    500 for what is a malformed request.
    """
    response = await _search(client, viewer_headers, source_id=source_id)

    assert response.status_code == 422, response.text
    error = response.json()["error"]
    assert error["code"] == ErrorCode.validation_error.value
    assert set(error["details"]["fields"]) == {"source_id"}


# --------------------------------------------------------------------------- cursor paging


async def test_paging_with_the_cursor_neither_overlaps_nor_skips(
    client: httpx.AsyncClient, corpus: Corpus, viewer_headers: dict[str, str]
) -> None:
    """Walking the cursor page by page returns every row exactly once, in the unpaged order.

    The comparison is over ``(ts, id)`` pairs rather than ids alone, so a page that repeated
    a row or dropped one at a boundary could not pass on a coincidence of counts.
    """
    paged: list[tuple[str, int]] = []
    cursor: str | None = None
    pages = 0
    while True:
        params: dict[str, str] = {"limit": "2"}
        if cursor is not None:
            params["cursor"] = cursor
        page = _page_of(await _search(client, viewer_headers, **params))
        paged.extend((item["ts"], item["id"]) for item in page["items"])
        pages += 1
        cursor = page["next_cursor"]
        if cursor is None:
            break

    assert pages == 4, "seven rows in pages of two"
    assert len(paged) == len(set(paged)) == 7, "no page repeats a row and none is missing"
    whole = _items_of(await _search(client, viewer_headers, limit="10"))
    assert paged == [(item["ts"], item["id"]) for item in whole]


async def test_the_cursor_is_opaque_and_pages_across_two_rows_sharing_an_instant(
    client: httpx.AsyncClient, corpus: Corpus, viewer_headers: dict[str, str]
) -> None:
    """The cursor is an opaque ``(ts, id)`` pair, and it is the pair that makes a tie pageable.

    With the page boundary landing between the two rows the corpus stamps at one instant,
    the second page must still return the older of the two: a cursor carrying only the row
    id could not say where inside the tie to resume, and one carrying only the timestamp
    would skip the row the boundary fell before.
    """
    first = _page_of(await _search(client, viewer_headers, limit="2"))
    cursor = first["next_cursor"]
    assert isinstance(cursor, str)
    assert not cursor.lstrip("-").isdigit(), "the cursor is not a plain row id"
    with pytest.raises(ValueError):
        int(cursor)

    second = _page_of(await _search(client, viewer_headers, limit="2", cursor=cursor))

    boundary = first["items"][-1]
    resumed = second["items"][0]
    assert _instant(resumed["ts"]) == _instant(boundary["ts"]), "the boundary falls inside a tie"
    assert resumed["id"] < boundary["id"]
    assert {item["id"] for item in second["items"]}.isdisjoint(
        {item["id"] for item in first["items"]}
    )


@pytest.mark.parametrize(
    "case",
    [
        pytest.param("not-a-cursor", id="not-a-cursor"),
        pytest.param("retampered-id", id="retampered-payload"),
        pytest.param("zoneless-instant", id="zoneless-instant"),
    ],
)
async def test_a_tampered_cursor_is_refused_as_invalid_cursor(
    client: httpx.AsyncClient,
    corpus: Corpus,
    viewer_headers: dict[str, str],
    case: str,
) -> None:
    """A cursor this API never issued is ``422 invalid_cursor``, never a 500 and never ignored.

    The check is strict at every step of the decode — the alphabet, exactly one separator,
    an ISO-8601 instant carrying a zone and a non-negative id — so a value altered in
    transit is refused rather than becoming a comparison the database cannot make or a
    cursor the route silently drops. The refused text is echoed nowhere.
    """
    if case == "not-a-cursor":
        cursor = "not-a-cursor"
    elif case == "retampered-id":
        cursor = _b64(f"{corpus.offset(-200).isoformat()}|not-an-id")
    else:
        cursor = _b64(f"{corpus.offset(-200).replace(tzinfo=None).isoformat()}|7")

    response = await _search(client, viewer_headers, cursor=cursor)

    assert response.status_code == 422, response.text
    error = response.json()["error"]
    assert error["code"] == ErrorCode.invalid_cursor.value
    assert cursor not in response.text, "a refused cursor value is never echoed"


async def test_the_last_page_carries_no_next_cursor(
    client: httpx.AsyncClient, corpus: Corpus, viewer_headers: dict[str, str]
) -> None:
    """``next_cursor`` is null once the page came back short, and a full page always offers one.

    The cursor is produced only for a full page, so the page after the last one is a request
    that answers empty with no cursor of its own — which is how a client knows it is done
    without asking again.
    """
    short = _page_of(await _search(client, viewer_headers, limit="10"))
    assert len(short["items"]) == 7
    assert short["next_cursor"] is None

    full = _page_of(await _search(client, viewer_headers, limit="7"))
    assert len(full["items"]) == 7
    assert full["next_cursor"] is not None
    after = _page_of(await _search(client, viewer_headers, limit="7", cursor=full["next_cursor"]))
    assert after == {"items": [], "next_cursor": None}


# ------------------------------------------------------------------- the published limits


def _frozen_clock() -> float:
    """Return one constant instant, so no bucket refills while a test runs."""
    return 1_000.0


async def test_the_sixty_first_search_in_a_minute_is_rate_limited(
    client: httpx.AsyncClient,
    corpus: Corpus,
    viewer_headers: dict[str, str],
    auth_headers: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sixty searches a minute pass per user and the sixty-first is ``429`` with ``Retry-After``.

    The limit the plan publishes (plan 0.7.3) is a dependency on the route, so it answers
    before a row is read. Its limiter is replaced with one on a pinned clock — the seam the
    unit suite uses for the same route — so only the count decides the answer and a slow
    host cannot refill a token mid-test. A second user's allowance is their own.
    """
    monkeypatch.setattr(deps_module, "limiter", Limiter(clock=_frozen_clock))
    allowed, window = SEARCH_PER_USER
    assert (allowed, window) == (60, timedelta(minutes=1)), "the published search limit"

    for _ in range(allowed):
        response = await _search(client, viewer_headers)
        assert response.status_code == 200, response.text

    refused = await _search(client, viewer_headers)

    assert refused.status_code == 429, refused.text
    assert refused.json()["error"]["code"] == ErrorCode.rate_limited.value
    assert int(refused.headers["Retry-After"]) >= 1
    other = await _search(client, await auth_headers("operator"))
    assert other.status_code == 200, "another user's allowance is untouched"


# ----------------------------------------------------------------------------- the tail


@pytest.fixture
def operator_tail(
    client: httpx.AsyncClient,
    users: Any,
    operator_headers: dict[str, str],
    mint_ticket: Callable[..., Any],
    tail_socket: Callable[..., TailWebSocket],
) -> Callable[..., Any]:
    """Return an async factory that opens a ``WS /api/v1/logs/tail`` socket as an operator.

    Three steps, each the one a browser takes: sign in to obtain the session cookie the
    handshake identifies the caller by, mint the single-use ``logs`` ticket through
    ``POST /api/v1/stream/tickets`` with the pair the stream is scoped to, then present both
    to the socket. The handler is started but not awaited: the caller decides what to wait
    for and when to hang up.
    """

    async def _open(*, host_id: str, source_id: int) -> tuple[TailWebSocket, asyncio.Task[Any]]:
        operator = await users.operator()
        cookie = await _socket_cookie(client, operator)
        ticket = await mint_ticket(
            "logs", {"host_id": host_id, "source_id": source_id}, headers=operator_headers
        )
        socket = tail_socket(ticket=ticket, host_id=host_id, source_id=source_id, cookie=cookie)
        return socket, await _open_tail(socket)

    return _open


async def test_the_tail_stream_batches_the_lines_an_agent_ships(
    client: httpx.AsyncClient,
    corpus: Corpus,
    operator_tail: Callable[..., Any],
) -> None:
    """The tail delivers the lines stored after it subscribed, as one ``log`` batch frame.

    Only what the agent ships *after* the tail opens is delivered: the six corpus rows were
    stored before the socket existed and are the search's to return, not the stream's. The
    frame carries the lines and nothing else — ``dropped`` and ``reason`` are omitted when
    they are not set, which is the shape the dashboard's frame type declares.
    """
    socket, handler = await operator_tail(host_id=corpus.host.id, source_id=corpus.app.id)
    try:
        await _until(lambda: logs.subscriber_count(corpus.host.id, corpus.app.id) == 1)
        await seed_lines(
            client,
            corpus.host,
            corpus.app,
            (Line(0, "error", "live tail first line"), Line(1, "info", "live tail second line")),
            origin=corpus.origin,
            headers=corpus.headers,
        )

        (frame,) = await socket.wait_for_frames(1, within=_TAIL_BOUND_SECONDS)

        assert frame["type"] == "log"
        assert set(frame) == {"type", "lines"}, "dropped and reason stay off a plain batch"
        assert [line["message"] for line in frame["lines"]] == [
            "live tail first line",
            "live tail second line",
        ]
        assert all(set(line) == _ITEM_KEYS for line in frame["lines"])
        assert [line["level"] for line in frame["lines"]] == ["error", "info"]
        assert {line["source"] for line in frame["lines"]} == {corpus.app.name}
    finally:
        await _close_tail(socket, handler)

    assert logs.subscriber_count(corpus.host.id, corpus.app.id) == 0
    assert socket.close_code is None, "no close frame is attempted on a peer that is already gone"


async def test_pause_holds_delivery_back_and_resume_reports_the_gap(
    client: httpx.AsyncClient,
    corpus: Corpus,
    operator_tail: Callable[..., Any],
) -> None:
    """``pause`` stops delivery and ``resume`` reports what it held back in one notice.

    Two statements about plan 0.4.5 are made here. While paused nothing reaches the browser:
    the timeout is asserted against a bound well past the batcher's 500 ms flush window, so a
    relay that ignored the pause would have flushed inside it. And nothing is lost silently:
    on resume the lines the pause held back arrive as the coalesced "N lines dropped" notice,
    with no lines of its own, and delivery of new lines resumes behind it.
    """
    socket, handler = await operator_tail(host_id=corpus.host.id, source_id=corpus.app.id)
    try:
        await _until(lambda: logs.subscriber_count(corpus.host.id, corpus.app.id) == 1)

        socket.push({"type": "pause"})
        await socket.wait_for_reads(1, within=_TAIL_BOUND_SECONDS)
        await seed_lines(
            client,
            corpus.host,
            corpus.app,
            (Line(0, "error", "line the pause holds back"),),
            origin=corpus.origin,
            headers=corpus.headers,
        )
        with pytest.raises(TimeoutError):
            await socket.wait_for_frames(1, within=_PAUSE_BOUND_SECONDS)

        socket.push({"type": "resume"})
        await socket.wait_for_reads(2, within=_TAIL_BOUND_SECONDS)
        (notice,) = await socket.wait_for_frames(1, within=_TAIL_BOUND_SECONDS)

        assert notice == {"type": "log", "lines": [], "dropped": 1}

        await seed_lines(
            client,
            corpus.host,
            corpus.app,
            (Line(60, "info", "line after the resume"),),
            origin=corpus.origin,
            headers=corpus.headers,
        )
        frames = await socket.wait_for_frames(2, within=_TAIL_BOUND_SECONDS)
        assert [line["message"] for line in frames[1]["lines"]] == ["line after the resume"]
    finally:
        await _close_tail(socket, handler)


async def test_a_logs_ticket_is_bound_to_one_source(
    client: httpx.AsyncClient,
    corpus: Corpus,
    users: Any,
    operator_headers: dict[str, str],
    mint_ticket: Callable[..., Any],
    tail_socket: Callable[..., TailWebSocket],
) -> None:
    """A ``logs`` ticket names one ``(host_id, source_id)`` pair and opens no other stream.

    The mint digests the pair and the handshake digests the pair it was presented with, so a
    ticket minted for one source is refused on another — the property that stops a ticket
    captured for a benign source from reading a different one (plan 0.4.5). The socket is
    accepted before the refusal is raised, because a browser only sees an application close
    code on an established connection.
    """
    cookie = await _socket_cookie(client, await users.operator())
    ticket = await mint_ticket(
        "logs", {"host_id": corpus.host.id, "source_id": corpus.app.id}, headers=operator_headers
    )
    socket = tail_socket(
        ticket=ticket, host_id=corpus.host.id, source_id=corpus.access.id, cookie=cookie
    )

    with pytest.raises(WebSocketException) as refused:
        await _tail_ticket(socket)

    assert refused.value.code == 4403
    assert socket.accepted, "the handshake is accepted so the browser receives the code"


async def test_a_spent_ticket_is_refused_as_unauthorized(
    client: httpx.AsyncClient,
    corpus: Corpus,
    users: Any,
    operator_headers: dict[str, str],
    mint_ticket: Callable[..., Any],
    tail_socket: Callable[..., TailWebSocket],
) -> None:
    """A ticket is single use: the second presentation of the same value is ``4401``.

    The store removes the entry before it compares anything, so an attempted replay burns
    the ticket for the caller who legitimately holds it as well. The first presentation is
    made through the same gate the socket uses, which is what proves the value was valid
    before it was spent.
    """
    cookie = await _socket_cookie(client, await users.operator())
    ticket = await mint_ticket(
        "logs", {"host_id": corpus.host.id, "source_id": corpus.app.id}, headers=operator_headers
    )
    granted = await _tail_ticket(
        tail_socket(ticket=ticket, host_id=corpus.host.id, source_id=corpus.app.id, cookie=cookie)
    )
    assert granted.resource is TicketResource.logs

    replay = tail_socket(
        ticket=ticket, host_id=corpus.host.id, source_id=corpus.app.id, cookie=cookie
    )
    with pytest.raises(WebSocketException) as refused:
        await _tail_ticket(replay)

    assert refused.value.code == 4401


async def test_a_dashboard_stream_ticket_cannot_open_the_log_tail(
    client: httpx.AsyncClient,
    corpus: Corpus,
    users: Any,
    operator_headers: dict[str, str],
    mint_ticket: Callable[..., Any],
    tail_socket: Callable[..., TailWebSocket],
) -> None:
    """A ticket minted for the dashboard stream is refused on the log tail with ``4403``.

    Even an operator who may open both surfaces holds two separate tickets: a value minted
    for ``stream`` is bound to that resource and cannot be spent on ``logs``.
    """
    cookie = await _socket_cookie(client, await users.operator())
    ticket = await mint_ticket("stream", {}, headers=operator_headers)
    socket = tail_socket(
        ticket=ticket, host_id=corpus.host.id, source_id=corpus.app.id, cookie=cookie
    )

    with pytest.raises(WebSocketException) as refused:
        await _tail_ticket(socket)

    assert refused.value.code == 4403


async def test_disabling_the_source_ends_the_tail_with_source_removed(
    client: httpx.AsyncClient,
    corpus: Corpus,
    admin_headers: dict[str, str],
    operator_tail: Callable[..., Any],
) -> None:
    """Disabling a source under a live tail ends it with ``source removed`` and close ``1000``.

    The AAP's own negative case for the tail (plan 0.10.2 row 6). The administrator's change
    is what reports the removal — the socket never polls for it — and the reason is the
    literal the dashboard renders, so the browser can say why the stream closed instead of
    showing a socket that silently stopped carrying lines.
    """
    socket, handler = await operator_tail(host_id=corpus.host.id, source_id=corpus.app.id)
    await _until(lambda: logs.subscriber_count(corpus.host.id, corpus.app.id) == 1)

    disabled = await client.patch(
        f"/api/v1/hosts/{corpus.host.id}/log-sources/{corpus.app.id}",
        json={"enabled": False},
        headers=admin_headers,
    )
    assert disabled.status_code == 200, disabled.text

    await asyncio.wait_for(handler, timeout=_TAIL_BOUND_SECONDS)

    assert socket.sent == [{"type": "end", "lines": [], "reason": "source removed"}]
    assert_close_code(socket, 1000)
    assert logs.subscriber_count(corpus.host.id, corpus.app.id) == 0


async def test_a_tail_for_a_disabled_source_ends_without_subscribing(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_log_source: Callable[..., Any],
    users: Any,
    operator_headers: dict[str, str],
    mint_ticket: Callable[..., Any],
    tail_socket: Callable[..., TailWebSocket],
) -> None:
    """A tail opened for a source that is disabled answers one ``end`` frame and closes.

    The source can be disabled between the mint and the connect, which is why the route
    re-reads it after the handshake: the stream never subscribes, so a browser watching a
    retired source is told why rather than left on an empty socket.
    """
    host, _token = await make_host()
    source = await make_log_source(host, name="app", enabled=False)
    cookie = await _socket_cookie(client, await users.operator())
    ticket = await mint_ticket(
        "logs", {"host_id": host.id, "source_id": source.id}, headers=operator_headers
    )
    socket = tail_socket(ticket=ticket, host_id=host.id, source_id=source.id, cookie=cookie)

    handler = await _open_tail(socket)
    await asyncio.wait_for(handler, timeout=_TAIL_BOUND_SECONDS)

    assert socket.sent == [{"type": "end", "lines": [], "reason": "source removed"}]
    assert_close_code(socket, 1000)
    assert logs.subscriber_count(host.id, source.id) == 0


async def test_a_tail_for_another_hosts_source_ends_without_subscribing(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_log_source: Callable[..., Any],
    users: Any,
    operator_headers: dict[str, str],
    mint_ticket: Callable[..., Any],
    tail_socket: Callable[..., TailWebSocket],
) -> None:
    """A ``source_id`` belonging to another host names no stream, and the tail says so.

    The pair on the ticket is a host and a source id; the source is resolved for *that*
    host, so a pair naming a neighbour's source is a source that host does not have. No
    line of the other host's source can be reached by guessing an id, and the refusal is the
    same ``end`` frame a disabled source gets rather than a distinct answer that would tell
    a caller whether an id exists.
    """
    host, _token = await make_host()
    other_host, _other_token = await make_host()
    own = await make_log_source(host, name="app")
    foreign = await make_log_source(other_host, name="app")
    cookie = await _socket_cookie(client, await users.operator())
    ticket = await mint_ticket(
        "logs", {"host_id": host.id, "source_id": foreign.id}, headers=operator_headers
    )
    socket = tail_socket(ticket=ticket, host_id=host.id, source_id=foreign.id, cookie=cookie)

    handler = await _open_tail(socket)
    await asyncio.wait_for(handler, timeout=_TAIL_BOUND_SECONDS)

    assert socket.sent == [{"type": "end", "lines": [], "reason": "source removed"}]
    assert_close_code(socket, 1000)
    assert logs.subscriber_count(host.id, foreign.id) == 0
    assert logs.subscriber_count(host.id, own.id) == 0


async def test_a_viewer_cannot_mint_a_logs_ticket(
    client: httpx.AsyncClient, corpus: Corpus, viewer_headers: dict[str, str]
) -> None:
    """The tail is operator+: a viewer's mint is ``403``, before any socket is opened.

    The role check sits on the minting surface, not only on the socket: a caller who may
    not open the tail is told so by the HTTP call that asks for the ticket, in the same
    uniform envelope every other refusal uses.
    """
    response = await client.post(
        "/api/v1/stream/tickets",
        json={
            "resource": "logs",
            "params": {"host_id": corpus.host.id, "source_id": str(corpus.app.id)},
        },
        headers=viewer_headers,
    )

    assert response.status_code == 403, response.text
    assert response.json()["error"]["code"] == ErrorCode.forbidden.value
