"""Integration tests for ``app.api.routes_logs`` against a real PostgreSQL 17 instance.

What is asserted here is the wire contract of ``GET /api/v1/logs`` over the real log store:
the ``tsvector`` search the migration's trigger indexes, the outer join that renders the
source name, the ``ts DESC, id DESC`` order, the opaque ``(ts, id)`` cursor that pages it,
the half-open ``[start, stop)`` window, the relative ``from`` look-back resolved against the
wall clock, the 1-500 page clamp and the role gate of the route. The router delegates all of
that to ``app.services.logs.search``; the database is what proves the delegation answers the
contract an operator reads.

The harness follows ``tests/integration/test_routes_deployments.py``: a small FastAPI
application carrying the router under ``/api/v1``, the project's ``AppError`` handler rendered
as the uniform envelope at the error's status code, ``get_session`` overridden with the test's
session, access tokens minted with the real ``create_access_token`` against a stubbed signing
key, and requests issued through ``httpx.ASGITransport``. The throwaway schema holds the ORM
metadata, the trigger and the partition helper loaded from migration ``0002`` itself — so the
fixture runs the statements the migration runs rather than a copy that could drift — and one
day partition for the corpus day created through that helper. The corpus is
``fixtures/log-corpus.ndjson``, stored through ``app.services.logs.store``.

The DSN is read from ``FLEETVIEW_DATABASE_URL`` and the run is skipped when it is unset, so a
unit-only run needs no database. The tail socket is not driven here: the socket is covered
by ``tests/unit/test_routes_logs.py`` and its registration is asserted here.
"""

from __future__ import annotations

import importlib.util
import json
import os
import uuid
from collections.abc import AsyncIterator, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import httpx
import pytest
import sqlalchemy as sa
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.routing import APIWebSocketRoute
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

import app.settings as settings_module
from app.api import routes_logs
from app.db.models import Base, Host, LogSource, User
from app.db.session import get_session
from app.schemas.common import AppError
from app.schemas.logs import LogLineIn
from app.security import jwt as jwt_module
from app.security.jwt import create_access_token
from app.security.ratelimit import reset_limiter
from app.services import logs

pytestmark = pytest.mark.integration

# The environment key the backend reads its PostgreSQL DSN from (AAP 0.4.7).
DSN_ENV = "FLEETVIEW_DATABASE_URL"

# The fixture corpus every search assertion is counted against, and the day it covers.
CORPUS_PATH = Path(__file__).resolve().parents[3] / "fixtures" / "log-corpus.ndjson"
CORPUS_DAY = date(2026, 5, 4)
CORPUS_INSTANT = datetime(2026, 5, 4, 12, 0, tzinfo=UTC)

# The phrase the acceptance suite searches for and the corpus hits that carry it.
SEARCH_PHRASE = "payment-gateway"
SEARCH_PHRASE_HITS = 6

# The page of 600 lines stored for the second host, so the 500-row clamp has something to cut.
BULK_LINES = 600
BULK_START = datetime(2026, 5, 4, 11, 0, tzinfo=UTC)

# Assembled at run time so no credential-shaped literal sits in this file; this is a test
# signing key, never a deployed secret.
SECRET = "integration-logs" + "-secret" * 8


def _database_url() -> str:
    """Return the async DSN of the test database, or skip when none is configured."""
    raw = os.environ.get(DSN_ENV, "").strip()
    if raw == "":
        pytest.skip(f"{DSN_ENV} is unset: the log route tests need a real PostgreSQL")
    scheme, separator, remainder = raw.partition("://")
    if separator == "" or remainder == "":
        pytest.skip(f"{DSN_ENV} is not a PostgreSQL DSN: cannot run the integration suite")
    if scheme == "postgresql+asyncpg":
        return raw
    if scheme in {"postgresql", "postgres"}:
        return f"postgresql+asyncpg://{remainder}"
    pytest.skip(f"{DSN_ENV} names another driver: the integration suite needs PostgreSQL")


def _migration_0002() -> ModuleType:
    """Load migration ``0002`` so the fixture installs the SQL the migration defines.

    The trigger, the trigger function and the two partition helpers are taken from the
    revision itself rather than transcribed here: a copy would be a second implementation of
    the statements production runs, and the two could drift apart unnoticed.
    """
    path = Path(__file__).resolve().parents[2] / "alembic" / "versions" / "0002_log_partitions.py"
    spec = importlib.util.spec_from_file_location("fleetview_migration_0002", path)
    if spec is None or spec.loader is None:  # pragma: no cover - the revision is in the tree
        raise RuntimeError(f"cannot load migration {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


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
class _Database:
    """The session, hosts, sources and caller one test works with."""

    session: AsyncSession
    factory: async_sessionmaker[AsyncSession]
    engine: AsyncEngine
    host_id: str
    other_host_id: str
    app_source_id: int
    access_source_id: int
    other_source_id: int
    viewer_id: int


@pytest.fixture(autouse=True)
def _process_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind the configuration the access-token helpers read to a stub, never the environment.

    ``app.security.jwt`` binds ``get_settings`` at import, so it is patched on that module too;
    the stub carries only the signing key every token in this suite is minted under.
    """
    stub = SimpleNamespace(jwt_secret=SECRET)
    monkeypatch.setattr(settings_module, "get_settings", lambda: stub)
    monkeypatch.setattr(jwt_module, "get_settings", lambda: stub)


@pytest.fixture(autouse=True)
def _clean_log_store_module_state() -> Iterator[None]:
    """Start every test with no tail subscriber and no recorded partition gap."""
    logs._tail_subscribers.clear()
    logs._last_partition_gap = None
    yield
    logs._tail_subscribers.clear()
    logs._last_partition_gap = None


@pytest.fixture(autouse=True)
def _clean_limiter() -> Iterator[None]:
    """Start and end every test with an empty rate limiter.

    Every private schema restarts user ids at 1, so this suite's viewer is ``user:1`` in the
    process-wide limiter — the same bucket every other integration module spends from for its
    own ``user:1``. The search routes allow sixty requests a minute for that key
    (:data:`app.security.ratelimit.SEARCH_PER_USER`), which this module's own searches exhaust
    as soon as another module has spent from it in the same session. Clearing the buckets per
    test keeps each test's budget its own, as ``tests/unit/test_routes_logs.py`` does.
    """
    reset_limiter()
    yield
    reset_limiter()


@pytest.fixture
async def database() -> AsyncIterator[_Database]:
    """Yield a seeded session in a private schema holding the log store's own objects."""
    dsn = _database_url()
    schema_name = f"routes_logs_test_{uuid.uuid4().hex[:12]}"
    admin_engine = create_async_engine(dsn, poolclass=NullPool)
    migration = _migration_0002()
    try:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'CREATE SCHEMA "{schema_name}"'))
        engine = create_async_engine(
            dsn,
            poolclass=NullPool,
            connect_args={"server_settings": {"search_path": schema_name}},
        )
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
                await connection.exec_driver_sql(migration.TS_SEARCH_FUNCTION)
                await connection.exec_driver_sql(migration.LOG_PARTITION_NAME_FUNCTION)
                await connection.exec_driver_sql(migration.ENSURE_LOG_PARTITION_FUNCTION)
                await connection.exec_driver_sql(migration.TS_SEARCH_TRIGGER)
                await connection.execute(
                    sa.text("SELECT ensure_log_partition(:day)").bindparams(
                        sa.bindparam("day", value=CORPUS_DAY, type_=sa.Date)
                    )
                )
            factory = async_sessionmaker(bind=engine, expire_on_commit=False)
            async with factory() as session:
                host = Host(name="web-1")
                other_host = Host(name="web-2")
                viewer = User(
                    email="viewer@fleetview.test",
                    password_hash="not-a-password-digest",
                    role="viewer",
                    is_active=True,
                )
                session.add_all([host, other_host, viewer])
                await session.flush()
                app_source = LogSource(
                    host_id=host.id,
                    name="app",
                    path="/var/log/fleetview/app.log",
                    allowed_root="/var/log/fleetview",
                )
                access_source = LogSource(
                    host_id=host.id,
                    name="access",
                    path="/var/log/fleetview/access.log",
                    allowed_root="/var/log/fleetview",
                )
                other_source = LogSource(
                    host_id=other_host.id,
                    name="app",
                    path="/var/log/fleetview/app.log",
                    allowed_root="/var/log/fleetview",
                )
                session.add_all([app_source, access_source, other_source])
                await session.flush()
                await session.commit()

                host_id = str(host.id)
                other_host_id = str(other_host.id)
                app_source_id = int(app_source.id)
                access_source_id = int(access_source.id)
                other_source_id = int(other_source.id)
                await _seed_corpus(
                    session,
                    host_id,
                    {"app": app_source_id, "access": access_source_id},
                )
                await _seed_bulk_lines(session, other_host_id, other_source_id)
                await session.commit()
                yield _Database(
                    session=session,
                    factory=factory,
                    engine=engine,
                    host_id=host_id,
                    other_host_id=other_host_id,
                    app_source_id=app_source_id,
                    access_source_id=access_source_id,
                    other_source_id=other_source_id,
                    viewer_id=int(viewer.id),
                )
        finally:
            await engine.dispose()
    finally:
        async with admin_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
        await admin_engine.dispose()


# --------------------------------------------------------------------------- harness


async def _app_error_response(_request: Request, error: AppError) -> JSONResponse:
    """Render an ``AppError`` as the uniform envelope and headers, as ``app.main`` does."""
    rendered = error.http_response()
    return JSONResponse(
        status_code=rendered.status_code,
        content=rendered.body,
        headers=rendered.headers,
    )


def _build_app(session: AsyncSession) -> FastAPI:
    """Build a FastAPI app carrying the router, the error handler and the session override."""
    app = FastAPI()
    app.include_router(routes_logs.router, prefix="/api/v1")
    app.add_exception_handler(AppError, _app_error_response)
    app.dependency_overrides[get_session] = lambda: session
    return app


async def _search(
    app: FastAPI,
    headers: Mapping[str, str],
    params: Mapping[str, str] | None = None,
) -> httpx.Response:
    """Issue one ``GET /api/v1/logs`` against the test app over ASGI, opening no socket."""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        return await client.get("/api/v1/logs", params=params, headers=headers)


def _viewer(database: _Database) -> dict[str, str]:
    """Return the ``Authorization`` header carrying a live access token for the viewer."""
    token, _expires_in = create_access_token(user_id=database.viewer_id, role="viewer")
    return {"Authorization": f"Bearer {token}"}


def _tokens(items: list[dict[str, Any]], prefix: str = "evt=") -> list[str]:
    """Return the corpus event token of each returned message, in order."""
    found: list[str] = []
    for item in items:
        token = next((word for word in item["message"].split() if word.startswith(prefix)), "")
        found.append(token)
    return found


# ----------------------------------------------------------------------------- search


async def test_search_returns_the_corpus_hits_newest_first(database: _Database) -> None:
    """The phrase finds the six corpus hits with source names, newest first."""
    app = _build_app(database.session)

    response = await _search(app, _viewer(database), {"q": SEARCH_PHRASE})

    assert response.status_code == 200
    body = response.json()
    items = body["items"]
    assert len(items) == SEARCH_PHRASE_HITS
    assert body["next_cursor"] is None
    assert all(set(item) == {"id", "ts", "host_id", "source", "level", "message"} for item in items)
    assert all(item["host_id"] == database.host_id for item in items)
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
    database: _Database,
) -> None:
    """``limit`` bounds a page, ``next_cursor`` continues it and the last page ends it."""
    app = _build_app(database.session)
    headers = _viewer(database)
    unpaged = await _search(app, headers, {"q": SEARCH_PHRASE})
    expected_ids = [item["id"] for item in unpaged.json()["items"]]

    walked: list[int] = []
    cursor: str | None = None
    empty: httpx.Response | None = None
    for _ in range(SEARCH_PHRASE_HITS + 1):
        params = {"q": SEARCH_PHRASE, "limit": "2"}
        if cursor is not None:
            params["cursor"] = cursor
        page = await _search(app, headers, params)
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
    first = await _search(app, headers, {"q": SEARCH_PHRASE, "limit": "4"})
    first_body = first.json()
    assert len(first_body["items"]) == 4
    assert first_body["next_cursor"] is not None
    last = await _search(
        app,
        headers,
        {"q": SEARCH_PHRASE, "limit": "4", "cursor": first_body["next_cursor"]},
    )
    last_body = last.json()
    assert [item["id"] for item in last_body["items"]] == expected_ids[4:]
    assert last_body["next_cursor"] is None


async def test_a_query_that_matches_nothing_is_an_empty_200_page(database: _Database) -> None:
    """A phrase nothing carries is a 200 with an empty page, never a 404 or a 500."""
    app = _build_app(database.session)

    response = await _search(app, _viewer(database), {"q": "zzzznotinthecorpusanywhere"})

    assert response.status_code == 200
    assert response.json() == {"items": [], "next_cursor": None}


async def test_a_tampered_cursor_is_invalid_cursor_at_422(database: _Database) -> None:
    """A cursor this API did not issue is refused 422 and never echoed."""
    app = _build_app(database.session)

    response = await _search(
        app, _viewer(database), {"cursor": "this-is-not-a-cursor-this-api-issued"}
    )

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "invalid_cursor"
    assert "this-is-not-a-cursor-this-api-issued" not in response.text


@pytest.mark.parametrize(
    ("params", "expected_rows"),
    [
        pytest.param({"limit": "1000"}, 500, id="clamped-down-to-500"),
        pytest.param({"limit": "0"}, 1, id="clamped-up-to-1"),
        pytest.param({"limit": "1"}, 1, id="exactly-one"),
    ],
)
async def test_the_page_clamp_applies_through_the_route(
    database: _Database, params: Mapping[str, str], expected_rows: int
) -> None:
    """``limit`` outside 1-500 is clamped by the service, never refused."""
    app = _build_app(database.session)

    response = await _search(app, _viewer(database), {"host_id": database.other_host_id, **params})

    assert response.status_code == 200
    body = response.json()
    assert len(body["items"]) == expected_rows
    assert all(item["host_id"] == database.other_host_id for item in body["items"])
    assert body["next_cursor"] is not None


async def test_level_host_and_source_filters_narrow_the_result(database: _Database) -> None:
    """``level``, ``host_id`` and ``source_id`` are exact filters the service applies."""
    app = _build_app(database.session)
    headers = _viewer(database)

    errors = await _search(app, headers, {"q": SEARCH_PHRASE, "level": "error"})
    assert errors.status_code == 200
    error_items = errors.json()["items"]
    assert [item["level"] for item in error_items] == ["error"] * 4
    assert _tokens(error_items) == ["evt=0026", "evt=0025", "evt=0023", "evt=0021"]

    warnings = await _search(app, headers, {"q": SEARCH_PHRASE, "level": "warn"})
    assert _tokens(warnings.json()["items"]) == ["evt=0024", "evt=0022"]

    # An unknown spelling is passed through as typed and matches no row.
    unknown = await _search(app, headers, {"q": SEARCH_PHRASE, "level": "fatal"})
    assert unknown.status_code == 200
    assert unknown.json()["items"] == []

    other_host = await _search(
        app, headers, {"q": SEARCH_PHRASE, "host_id": database.other_host_id}
    )
    assert other_host.json()["items"] == []

    host_errors = await _search(app, headers, {"level": "error", "host_id": database.host_id})
    assert len(host_errors.json()["items"]) == 12
    assert all(item["level"] == "error" for item in host_errors.json()["items"])

    other_errors = await _search(
        app, headers, {"level": "error", "host_id": database.other_host_id}
    )
    assert other_errors.json()["items"] == []

    app_only = await _search(
        app, headers, {"q": SEARCH_PHRASE, "source_id": str(database.app_source_id)}
    )
    assert {item["source"] for item in app_only.json()["items"]} == {"app"}
    assert _tokens(app_only.json()["items"]) == ["evt=0026", "evt=0025", "evt=0023", "evt=0022"]

    access_only = await _search(
        app, headers, {"q": SEARCH_PHRASE, "source_id": str(database.access_source_id)}
    )
    assert {item["source"] for item in access_only.json()["items"]} == {"access"}
    assert _tokens(access_only.json()["items"]) == ["evt=0024", "evt=0021"]


async def test_a_window_outside_the_rows_is_empty_and_the_window_is_half_open(
    database: _Database,
) -> None:
    """``from``/``to`` bound ``ts`` as ``[start, stop)``, and a naive value is read as UTC."""
    app = _build_app(database.session)
    headers = _viewer(database)

    outside = await _search(
        app,
        headers,
        {"from": "2026-05-04T12:00:00Z", "to": "2026-05-04T13:00:00Z"},
    )
    assert outside.status_code == 200
    assert outside.json() == {"items": [], "next_cursor": None}

    inside = await _search(
        app,
        headers,
        {
            "q": SEARCH_PHRASE,
            "from": "2026-05-04T10:00:45Z",
            "to": "2026-05-04T10:00:51Z",
        },
    )
    assert _tokens(inside.json()["items"]) == ["evt=0026", "evt=0025", "evt=0024"]

    naive = await _search(
        app,
        headers,
        {
            "q": SEARCH_PHRASE,
            "from": "2026-05-04T10:00:45",
            "to": "2026-05-04T10:00:51",
        },
    )
    assert _tokens(naive.json()["items"]) == ["evt=0026", "evt=0025", "evt=0024"]

    # The start is inclusive and the stop exclusive: evt=0025 sits exactly on 10:00:48.
    boundary = await _search(
        app,
        headers,
        {
            "q": SEARCH_PHRASE,
            "from": "2026-05-04T10:00:48Z",
            "to": "2026-05-04T10:00:50Z",
        },
    )
    assert _tokens(boundary.json()["items"]) == ["evt=0025"]


async def test_a_relative_from_look_back_narrows_the_search_window(database: _Database) -> None:
    """``from=-1h`` resolves against now: the last hour's line returns, the older one does not."""
    app = _build_app(database.session)
    now = datetime.now(UTC)
    older = now - timedelta(hours=3)
    # The fixture's only partition is the corpus day, far from the wall clock, so the day this
    # case writes to gets its partition here — both days, since a run just after midnight puts
    # the three-hour-old line on the previous one.
    async with database.engine.begin() as connection:
        for day in sorted({now.date(), older.date()}):
            await connection.execute(
                sa.text("SELECT ensure_log_partition(:day)").bindparams(
                    sa.bindparam("day", value=day, type_=sa.Date)
                )
            )
    recent_message = "recent line from the last ten minutes"
    older_message = "older line from three hours ago"
    await logs.store(
        database.session,
        database.host_id,
        database.app_source_id,
        [
            LogLineIn(ts=older, level="info", message=older_message),
            LogLineIn(ts=now - timedelta(minutes=10), level="info", message=recent_message),
        ],
        now=now,
    )
    await database.session.commit()

    narrow = await _search(app, _viewer(database), {"from": "-1h"})

    assert narrow.status_code == 200
    assert [item["message"] for item in narrow.json()["items"]] == [recent_message]

    refused = await _search(app, _viewer(database), {"from": "-731d"})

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
    database: _Database, params: Mapping[str, str], parameter: str
) -> None:
    """A value that is not an ISO-8601 timestamp is 422 naming the parameter, never echoed."""
    app = _build_app(database.session)

    response = await _search(app, _viewer(database), params)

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
    database: _Database, params: Mapping[str, str], expected: str
) -> None:
    """A window whose end is not after its start names no interval and is refused."""
    app = _build_app(database.session)

    response = await _search(app, _viewer(database), params)

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "invalid_range"
    assert error["message"] == expected


async def test_blank_filters_are_read_as_absent_through_the_route(database: _Database) -> None:
    """A form's empty fields do not filter: the route answers the newest page of everything."""
    app = _build_app(database.session)

    response = await _search(
        app,
        _viewer(database),
        {"host_id": "", "q": " ", "level": "", "from": " ", "to": "", "cursor": " "},
    )

    assert response.status_code == 200
    body = response.json()
    assert len(body["items"]) == 100
    assert body["next_cursor"] is not None
    # The newest hundred rows are the bulk lines of the second host: nothing was filtered out.
    assert {item["host_id"] for item in body["items"]} == {database.other_host_id}


async def test_a_search_without_a_bearer_token_is_unauthorized(database: _Database) -> None:
    """The route requires a bearer access token before it reads any row."""
    app = _build_app(database.session)

    response = await _search(app, {}, {"q": SEARCH_PHRASE})

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"


async def test_openapi_lists_the_logs_route_and_the_socket(database: _Database) -> None:
    """``GET /api/v1/logs`` is documented and ``/logs/tail`` is registered under ``/api/v1``."""
    app = _build_app(database.session)

    paths = app.openapi()["paths"]
    assert "get" in paths["/api/v1/logs"]
    assert "/api/v1/logs/tail" not in paths

    sockets = [route for route in routes_logs.router.routes if isinstance(route, APIWebSocketRoute)]
    assert [route.path for route in sockets] == ["/logs/tail"]
    assert app.url_path_for("tail_logs") == "/api/v1/logs/tail"
    assert app.url_path_for("search_logs") == "/api/v1/logs"
