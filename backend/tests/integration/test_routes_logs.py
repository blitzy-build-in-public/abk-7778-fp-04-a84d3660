"""Integration tests for ``app.api.routes_logs`` over the shared fixture layer.

What is asserted here is the wire contract of ``GET /api/v1/logs`` over the real log store:
the ``tsvector`` search the migration's trigger indexes, the outer join that renders the
source name, the ``ts DESC, id DESC`` order, the opaque ``(ts, id)`` cursor that pages it,
the half-open ``[start, stop)`` window, the relative ``from`` look-back resolved against the
wall clock, the 1-500 page bound the query parameter declares and the role gate of the
route. The router delegates all of that to ``app.services.logs.search``; the database is
what proves the delegation answers the contract an operator reads.

The harness is the shared one in ``tests/conftest.py``: the schema is the one the Alembic
migrations build — the ``log_entries`` parent, the ``tsvector`` trigger and the
``ensure_log_partition`` helper are the migration's own, not a copy — and it is truncated
around every test, the application is ``app.main.create_app`` driven through
``httpx.ASGITransport``, the hosts and sources come from ``make_host``/``make_log_source``
and the viewer's bearer header from the real ``create_access_token`` through
``auth_headers``. The corpus is ``fixtures/log-corpus.ndjson``, stored through
``app.services.logs.store`` into a day partition created by the migration's helper.

The tail socket is not driven here: the socket is covered by ``tests/integration/test_logs.py``
and its registration is asserted here.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
import sqlalchemy as sa
from fastapi.routing import APIWebSocketRoute
from sqlalchemy.ext.asyncio import AsyncSession

from app.api import routes_logs
from app.db.models import LogSource
from app.schemas.logs import LogLineIn
from app.services import logs

pytestmark = pytest.mark.integration

# The fixture corpus every search assertion is counted against, and the day it covers.
CORPUS_PATH = Path(__file__).resolve().parents[3] / "fixtures" / "log-corpus.ndjson"
CORPUS_DAY = date(2026, 5, 4)
CORPUS_INSTANT = datetime(2026, 5, 4, 12, 0, tzinfo=UTC)

# The phrase the acceptance suite searches for and the corpus hits that carry it.
SEARCH_PHRASE = "payment-gateway"
SEARCH_PHRASE_HITS = 6

# The page of 600 lines stored for the second host, so a 500-row page has something to cut.
BULK_LINES = 600
BULK_START = datetime(2026, 5, 4, 11, 0, tzinfo=UTC)

HOST_NAME = "web-1"
OTHER_HOST_NAME = "web-2"
APP_PATH = "/var/log/fleetview/app.log"
ACCESS_PATH = "/var/log/fleetview/access.log"
ALLOWED_ROOT = "/var/log/fleetview"


def _corpus() -> list[dict[str, Any]]:
    """Return the seeded log corpus, in ``seq`` order."""
    with CORPUS_PATH.open(encoding="utf-8") as handle:
        return [json.loads(line) for line in handle if line.strip()]


def _corpus_instant(record: dict[str, Any]) -> datetime:
    """Return the instant a corpus record names."""
    return datetime.fromisoformat(str(record["ts"]).replace("Z", "+00:00"))


def _corpus_lines() -> list[LogLineIn]:
    """Return the corpus as agent-shipped lines: the record's instant, level and text."""
    return [
        LogLineIn(ts=_corpus_instant(record), level=record["level"], message=record["line"])
        for record in _corpus()
    ]


async def _ensure_partition(session: AsyncSession, day: date) -> None:
    """Create one day's ``log_entries`` partition through the migration's own helper."""
    await session.execute(
        sa.text("SELECT ensure_log_partition(:day)").bindparams(
            sa.bindparam("day", value=day, type_=sa.Date)
        )
    )
    await session.commit()


async def _seed_corpus(session: AsyncSession, host_id: str, sources: Mapping[str, int]) -> None:
    """Store the corpus under ``host_id``, each record in the source its ``source`` names."""
    grouped: dict[str, list[LogLineIn]] = {}
    for record, line in zip(_corpus(), _corpus_lines(), strict=True):
        grouped.setdefault(str(record["source"]), []).append(line)
    for name, lines in grouped.items():
        await logs.store(session, host_id, sources[name], lines, now=CORPUS_INSTANT)


async def _seed_bulk_lines(session: AsyncSession, host_id: str, source_id: int) -> None:
    """Store ``BULK_LINES`` informational lines for one host, inside the corpus day."""
    lines = [
        LogLineIn(
            ts=BULK_START + timedelta(seconds=index),
            level="info",
            message=f"web-2 bulk line {index}",
        )
        for index in range(BULK_LINES)
    ]
    await logs.store(session, host_id, source_id, lines, now=CORPUS_INSTANT)


# ------------------------------------------------------------------------------- fixtures


@dataclass
class _Seeded:
    """The hosts, sources and corpus one search test reads back."""

    host_id: str
    other_host_id: str
    app_source_id: int
    access_source_id: int
    other_source_id: int


@pytest.fixture(autouse=True)
def _clean_log_store_module_state() -> Iterator[None]:
    """Start every test with no tail subscriber and no recorded partition gap."""
    logs._tail_subscribers.clear()
    logs._last_partition_gap = None
    yield
    logs._tail_subscribers.clear()
    logs._last_partition_gap = None


@pytest.fixture
async def seeded(db_session: AsyncSession, make_host: Callable[..., Any]) -> AsyncIterator[_Seeded]:
    """Seed the corpus day and both hosts' lines through the real log store.

    The corpus day is attached through the migration's ``ensure_log_partition`` and the
    partition this module created is dropped on the way out, so every other module in the
    session sees the migrated catalog the migrations produced — today's partition and
    nothing else.
    """
    migrated = set(await logs.partition_names(db_session))
    await _ensure_partition(db_session, CORPUS_DAY)
    host, _token = await make_host(name=HOST_NAME)
    other_host, _other_token = await make_host(name=OTHER_HOST_NAME)
    app_source = LogSource(
        host_id=host.id,
        name="app",
        path=APP_PATH,
        allowed_root=ALLOWED_ROOT,
    )
    access_source = LogSource(
        host_id=host.id,
        name="access",
        path=ACCESS_PATH,
        allowed_root=ALLOWED_ROOT,
    )
    other_source = LogSource(
        host_id=other_host.id,
        name="app",
        path=APP_PATH,
        allowed_root=ALLOWED_ROOT,
    )
    db_session.add_all([app_source, access_source, other_source])
    await db_session.flush()
    await db_session.commit()
    seeded = _Seeded(
        host_id=host.id,
        other_host_id=other_host.id,
        app_source_id=int(app_source.id),
        access_source_id=int(access_source.id),
        other_source_id=int(other_source.id),
    )
    await _seed_corpus(
        db_session,
        seeded.host_id,
        {"app": seeded.app_source_id, "access": seeded.access_source_id},
    )
    await _seed_bulk_lines(db_session, seeded.other_host_id, seeded.other_source_id)
    await db_session.commit()
    try:
        yield seeded
    finally:
        # Every partition a test attached (the corpus day, and the days the relative
        # look-back case adds) is dropped again; the migrated catalog is restored intact.
        for name in await logs.partition_names(db_session):
            if name not in migrated:
                await db_session.execute(sa.text(f'DROP TABLE IF EXISTS "{name}"'))
        await db_session.commit()


async def _search(
    client: httpx.AsyncClient,
    headers: Mapping[str, str],
    params: Mapping[str, str] | None = None,
) -> httpx.Response:
    """Issue one ``GET /api/v1/logs`` against the shared application."""
    return await client.get("/api/v1/logs", params=params, headers=headers)


def _tokens(items: list[dict[str, Any]], prefix: str = "evt=") -> list[str]:
    """Return the corpus event token of each returned message, in order."""
    found: list[str] = []
    for item in items:
        token = next((word for word in item["message"].split() if word.startswith(prefix)), "")
        found.append(token)
    return found


# ----------------------------------------------------------------------------- search


async def test_search_returns_the_corpus_hits_newest_first(
    client: httpx.AsyncClient, seeded: _Seeded, viewer_headers: dict[str, str]
) -> None:
    """The phrase finds the six corpus hits with source names, newest first."""
    response = await _search(client, viewer_headers, {"q": SEARCH_PHRASE})

    assert response.status_code == 200
    body = response.json()
    items = body["items"]
    assert len(items) == SEARCH_PHRASE_HITS
    assert body["next_cursor"] is None
    assert all(set(item) == {"id", "ts", "host_id", "source", "level", "message"} for item in items)
    assert all(item["host_id"] == seeded.host_id for item in items)
    assert {item["source"] for item in items} == {"app", "access"}
    assert all(SEARCH_PHRASE in item["message"] for item in items)
    assert _tokens(items) == [
        "evt=0026",
        "evt=0025",
        "evt=0024",
        "evt=0023",
        "evt=0022",
        "evt=0021",
    ]
    order = [(item["ts"], item["id"]) for item in items]
    assert order == sorted(order, reverse=True)


async def test_paging_with_the_cursor_walks_the_hits_without_overlap_or_gap(
    client: httpx.AsyncClient, seeded: _Seeded, viewer_headers: dict[str, str]
) -> None:
    """``limit`` bounds a page, ``next_cursor`` continues it and the last page ends it."""
    unpaged = await _search(client, viewer_headers, {"q": SEARCH_PHRASE})
    expected_ids = [item["id"] for item in unpaged.json()["items"]]

    walked: list[int] = []
    cursor: str | None = None
    empty: httpx.Response | None = None
    for _ in range(SEARCH_PHRASE_HITS + 1):
        params = {"q": SEARCH_PHRASE, "limit": "2"}
        if cursor is not None:
            params["cursor"] = cursor
        page = await _search(client, viewer_headers, params)
        assert page.status_code == 200
        body = page.json()
        if not body["items"]:
            empty = page
            break
        walked.extend(item["id"] for item in body["items"])
        cursor = body["next_cursor"]
        assert cursor is not None, "a full page always carries a cursor"
    assert walked == expected_ids
    assert len(walked) == len(set(walked))
    # The three full pages each carried a cursor; the page after the last row is empty and
    # carries none.
    assert empty is not None
    assert empty.json() == {"items": [], "next_cursor": None}

    # A page that is not full is the last page and carries no cursor at all.
    first = await _search(client, viewer_headers, {"q": SEARCH_PHRASE, "limit": "4"})
    first_body = first.json()
    assert len(first_body["items"]) == 4
    assert first_body["next_cursor"] is not None
    last = await _search(
        client,
        viewer_headers,
        {"q": SEARCH_PHRASE, "limit": "4", "cursor": first_body["next_cursor"]},
    )
    last_body = last.json()
    assert [item["id"] for item in last_body["items"]] == expected_ids[4:]
    assert last_body["next_cursor"] is None


async def test_a_query_that_matches_nothing_is_an_empty_200_page(
    client: httpx.AsyncClient, seeded: _Seeded, viewer_headers: dict[str, str]
) -> None:
    """A phrase nothing carries is a 200 with an empty page, never a 404 or a 500."""
    response = await _search(client, viewer_headers, {"q": "zzzznotinthecorpusanywhere"})

    assert response.status_code == 200
    assert response.json() == {"items": [], "next_cursor": None}


async def test_a_tampered_cursor_is_invalid_cursor_at_422(
    client: httpx.AsyncClient, seeded: _Seeded, viewer_headers: dict[str, str]
) -> None:
    """A cursor this API did not issue is refused 422 and never echoed."""
    response = await _search(
        client, viewer_headers, {"cursor": "this-is-not-a-cursor-this-api-issued"}
    )

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "invalid_cursor"
    assert "this-is-not-a-cursor-this-api-issued" not in response.text


@pytest.mark.parametrize(
    "limit",
    ["0", "-5", "501", "1000", "abc"],
    ids=["zero", "negative", "one-past-the-ceiling", "far-above-the-ceiling", "non-integer"],
)
async def test_a_limit_outside_the_page_bound_is_a_validation_error(
    client: httpx.AsyncClient,
    seeded: _Seeded,
    viewer_headers: dict[str, str],
    limit: str,
) -> None:
    """A page size off either end of 1-500, or not an integer, is refused 422 naming ``limit``.

    The store holds rows to page through, so the refusal is about the parameter and not
    about an empty result: ``limit`` is bounded on the query parameter with the same window
    the log service holds, the way ``GET /services/{id}/health`` bounds its own page size.
    """
    response = await _search(client, viewer_headers, {"limit": limit})

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "validation_error"
    assert set(error["details"]["fields"]) == {"limit"}


@pytest.mark.parametrize(
    ("params", "expected_rows"),
    [
        pytest.param({"limit": "1"}, 1, id="smallest-page"),
        pytest.param({"limit": "500"}, 500, id="largest-page"),
        pytest.param({}, 100, id="default-page"),
    ],
)
async def test_a_limit_inside_the_page_bound_sizes_the_page(
    client: httpx.AsyncClient,
    seeded: _Seeded,
    viewer_headers: dict[str, str],
    params: Mapping[str, str],
    expected_rows: int,
) -> None:
    """``limit`` within 1-500 sizes the page, and an absent ``limit`` takes the default 100."""
    response = await _search(client, viewer_headers, {"host_id": seeded.other_host_id, **params})

    assert response.status_code == 200
    body = response.json()
    items = body["items"]
    assert len(items) == expected_rows
    assert all(item["host_id"] == seeded.other_host_id for item in items)
    # The bulk lines are stamped one second apart, so the page is the newest rows in order.
    assert items[0]["message"] == f"web-2 bulk line {BULK_LINES - 1}"
    assert items[-1]["message"] == f"web-2 bulk line {BULK_LINES - expected_rows}"
    assert body["next_cursor"] is not None


async def test_level_host_and_source_filters_narrow_the_result(
    client: httpx.AsyncClient, seeded: _Seeded, viewer_headers: dict[str, str]
) -> None:
    """``level``, ``host_id`` and ``source_id`` are exact filters the service applies."""
    errors = await _search(client, viewer_headers, {"q": SEARCH_PHRASE, "level": "error"})
    assert errors.status_code == 200
    error_items = errors.json()["items"]
    assert [item["level"] for item in error_items] == ["error"] * 4
    assert _tokens(error_items) == ["evt=0026", "evt=0025", "evt=0023", "evt=0021"]

    warnings = await _search(client, viewer_headers, {"q": SEARCH_PHRASE, "level": "warn"})
    assert _tokens(warnings.json()["items"]) == ["evt=0024", "evt=0022"]

    # An unknown spelling is passed through as typed and matches no row.
    unknown = await _search(client, viewer_headers, {"q": SEARCH_PHRASE, "level": "fatal"})
    assert unknown.status_code == 200
    assert unknown.json()["items"] == []

    other_host = await _search(
        client, viewer_headers, {"q": SEARCH_PHRASE, "host_id": seeded.other_host_id}
    )
    assert other_host.json()["items"] == []

    host_errors = await _search(
        client, viewer_headers, {"level": "error", "host_id": seeded.host_id}
    )
    assert len(host_errors.json()["items"]) == 12
    assert all(item["level"] == "error" for item in host_errors.json()["items"])

    other_errors = await _search(
        client, viewer_headers, {"level": "error", "host_id": seeded.other_host_id}
    )
    assert other_errors.json()["items"] == []

    app_only = await _search(
        client, viewer_headers, {"q": SEARCH_PHRASE, "source_id": str(seeded.app_source_id)}
    )
    assert {item["source"] for item in app_only.json()["items"]} == {"app"}
    assert _tokens(app_only.json()["items"]) == ["evt=0026", "evt=0025", "evt=0023", "evt=0022"]

    access_only = await _search(
        client, viewer_headers, {"q": SEARCH_PHRASE, "source_id": str(seeded.access_source_id)}
    )
    assert {item["source"] for item in access_only.json()["items"]} == {"access"}
    assert _tokens(access_only.json()["items"]) == ["evt=0024", "evt=0021"]


async def test_a_window_outside_the_rows_is_empty_and_the_window_is_half_open(
    client: httpx.AsyncClient, seeded: _Seeded, viewer_headers: dict[str, str]
) -> None:
    """``from``/``to`` bound ``ts`` as ``[start, stop)``, and a naive value is read as UTC."""
    outside = await _search(
        client,
        viewer_headers,
        {"from": "2026-05-04T12:00:00Z", "to": "2026-05-04T13:00:00Z"},
    )
    assert outside.status_code == 200
    assert outside.json() == {"items": [], "next_cursor": None}

    inside = await _search(
        client,
        viewer_headers,
        {
            "q": SEARCH_PHRASE,
            "from": "2026-05-04T10:00:45Z",
            "to": "2026-05-04T10:00:51Z",
        },
    )
    assert _tokens(inside.json()["items"]) == ["evt=0026", "evt=0025", "evt=0024"]

    naive = await _search(
        client,
        viewer_headers,
        {
            "q": SEARCH_PHRASE,
            "from": "2026-05-04T10:00:45",
            "to": "2026-05-04T10:00:51",
        },
    )
    assert _tokens(naive.json()["items"]) == ["evt=0026", "evt=0025", "evt=0024"]

    # The start is inclusive and the stop exclusive: evt=0025 sits exactly on 10:00:48.
    boundary = await _search(
        client,
        viewer_headers,
        {
            "q": SEARCH_PHRASE,
            "from": "2026-05-04T10:00:48Z",
            "to": "2026-05-04T10:00:50Z",
        },
    )
    assert _tokens(boundary.json()["items"]) == ["evt=0025"]


async def test_a_relative_from_look_back_narrows_the_search_window(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    seeded: _Seeded,
    viewer_headers: dict[str, str],
) -> None:
    """``from=-1h`` resolves against now: the last hour's line returns, the older one does not."""
    now = datetime.now(UTC)
    older = now - timedelta(hours=3)
    # The fixture's only partition is the corpus day, far from the wall clock, so the day this
    # case writes to gets its partition here — both days, since a run just after midnight puts
    # the three-hour-old line on the previous one.
    for day in sorted({now.date(), older.date()}):
        await _ensure_partition(db_session, day)
    recent_message = "recent line from the last ten minutes"
    older_message = "older line from three hours ago"
    await logs.store(
        db_session,
        seeded.host_id,
        seeded.app_source_id,
        [
            LogLineIn(ts=older, level="info", message=older_message),
            LogLineIn(ts=now - timedelta(minutes=10), level="info", message=recent_message),
        ],
        now=now,
    )
    await db_session.commit()

    narrow = await _search(client, viewer_headers, {"from": "-1h"})

    assert narrow.status_code == 200
    assert [item["message"] for item in narrow.json()["items"]] == [recent_message]

    refused = await _search(client, viewer_headers, {"from": "-731d"})

    assert refused.status_code == 422
    error = refused.json()["error"]
    assert error["code"] == "invalid_range"
    assert error["message"] == "the from look-back must be greater than zero and at most 730 days"
    assert error["details"] == {"parameter": "from", "max_days": 730}


@pytest.mark.parametrize(
    ("params", "parameter"),
    [
        pytest.param({"from": "yesterday"}, "from", id="unparseable-from"),
        pytest.param({"to": "tomorrow"}, "to", id="unparseable-to"),
    ],
)
async def test_an_unparseable_window_parameter_is_invalid_range(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    params: Mapping[str, str],
    parameter: str,
) -> None:
    """A value that is not an ISO-8601 timestamp is 422 naming the parameter, never echoed."""
    response = await _search(client, viewer_headers, params)

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "invalid_range"
    assert error["details"] == {"parameter": parameter}
    assert error["message"] == f"the {parameter} parameter is not an ISO-8601 timestamp"
    assert params[parameter] not in response.text


@pytest.mark.parametrize(
    ("params", "expected"),
    [
        pytest.param(
            {"from": "2026-05-04T11:00:00Z", "to": "2026-05-04T10:00:00Z"},
            "the requested window ends before it starts",
            id="inverted",
        ),
        pytest.param(
            {"from": "2026-05-04T10:00:00Z", "to": "2026-05-04T10:00:00Z"},
            "the requested window ends before it starts",
            id="empty",
        ),
    ],
)
async def test_an_inverted_or_empty_window_is_invalid_range(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    params: Mapping[str, str],
    expected: str,
) -> None:
    """A window whose end is not after its start names no interval and is refused."""
    response = await _search(client, viewer_headers, params)

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "invalid_range"
    assert error["message"] == expected


async def test_blank_filters_are_read_as_absent_through_the_route(
    client: httpx.AsyncClient, seeded: _Seeded, viewer_headers: dict[str, str]
) -> None:
    """A form's empty fields do not filter: the route answers the newest page of everything."""
    response = await _search(
        client,
        viewer_headers,
        {"host_id": "", "q": " ", "level": "", "from": " ", "to": "", "cursor": " "},
    )

    assert response.status_code == 200
    body = response.json()
    assert len(body["items"]) == 100
    assert body["next_cursor"] is not None
    # The newest hundred rows are the bulk lines of the second host: nothing was filtered out.
    assert {item["host_id"] for item in body["items"]} == {seeded.other_host_id}


async def test_a_search_without_a_bearer_token_is_unauthorized(client: httpx.AsyncClient) -> None:
    """The route requires a bearer access token before it reads any row."""
    response = await _search(client, {}, {"q": SEARCH_PHRASE})

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"


async def test_openapi_lists_the_logs_route_and_the_socket(app_instance: Any) -> None:
    """``GET /api/v1/logs`` is documented and ``/logs/tail`` is registered under ``/api/v1``."""
    paths = app_instance.openapi()["paths"]
    assert "get" in paths["/api/v1/logs"]
    assert "/api/v1/logs/tail" not in paths

    sockets = [route for route in routes_logs.router.routes if isinstance(route, APIWebSocketRoute)]
    assert [route.path for route in sockets] == ["/logs/tail"]
    assert app_instance.url_path_for("tail_logs") == "/api/v1/logs/tail"
    assert app_instance.url_path_for("search_logs") == "/api/v1/logs"
