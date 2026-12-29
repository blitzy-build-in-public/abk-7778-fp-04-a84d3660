"""Unit tests for ``app.api.routes_audit``: ``GET /api/v1/host-actions``.

The route answers the administrator's host-action audit trail as a plain JSON list of
``HostActionRead`` rows, newest first, filtered by the five parameters plan 0.7.3
publishes: ``host_id``, ``user_id``, ``action``, ``from`` and ``to``. This suite drives
the real router, the real ``app.api.deps`` authentication and role dependencies and the
real ``app.services.audit.list_actions`` over ASGI, replacing only the request's
PostgreSQL session with a fake that records every statement it is asked to run.

What the suite pins, and why each pin matters:

* **The response is a plain list.** The body is the JSON array of the contract's rows
  with exactly the twelve ``HostActionRead`` members — no ``items``/``next_cursor``
  wrapper and no cursor member — and the statement is the service's own: the joins for
  ``host_name`` and ``user_email``, the total ``started_at DESC, id DESC`` order and the
  default ``LIMIT 200`` bound.
* **The five filters reach the statement.** Each filter is rendered into the statement
  with ``literal_binds``, a blank or whitespace-only value is read as absent, and an
  undeclared ``cursor``, ``limit`` or ``step`` is discarded so the default bound stands.
* **The window and the actor filter.** ``from``/``to`` accept a trailing ``Z``, a
  numeric offset (normalised to UTC) and a naive value (read as UTC); an inverted window
  is ``422 invalid_range`` before any statement runs; an unparseable moment is
  ``422 invalid_range`` naming the parameter and never echoing the rejected text; a
  non-integer ``user_id`` is ``422 validation_error`` the same way. ``from`` also takes the
  relative look-backs the rest of the API takes (``-30m``, ``-1h``, ``-24h``, ``-7d``),
  resolved through ``app.influx.queries.parse_window`` against the current instant, while
  ``to`` stays an instant and a look-back outside that function's vocabulary or ceiling is
  refused before any statement runs.
* **Who may read it.** Admin reaches ``200``; viewer and operator are refused ``403
  forbidden`` before the audit query runs; a request with no bearer token, a malformed
  token or a credential-free scheme is refused ``401 unauthorized``.
* **The published contract.** The OpenAPI parameters are exactly the five filters, the
  200 response is an array of ``HostActionRead``, and the mounted application in
  ``app.main`` carries ``/api/v1/host-actions`` under the versioned prefix.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from sqlalchemy.dialects import postgresql

import app.settings as settings_module
from app.api import routes_audit
from app.db.session import get_session
from app.main import create_app
from app.schemas.common import AppError
from app.security import jwt as jwt_module
from app.security.jwt import create_access_token
from app.services.audit import args_digest

# One canonical 26-character ULID, the shape `hosts.id` holds.
HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"

# The dashboard user every admin token is minted for; `get_current_user` loads it by this id.
USER_ID = 7

# Assembled at run time so no credential-shaped literal sits in this file; this is a test
# signing key, never a deployed secret.
SECRET = "unit-audit" + "-secret" * 8

# The audit row timestamp every default row carries, and a fixed offset for window cases.
NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
PLUS_TWO = timezone(timedelta(hours=2))


# --- Doubles for the request session ---------------------------------------------


class FakeResult:
    """The ``.all()`` surface ``list_actions`` reads off a statement's result."""

    def __init__(self, rows: Sequence[SimpleNamespace]) -> None:
        self._rows = list(rows)

    def all(self) -> list[SimpleNamespace]:
        return list(self._rows)


class FakeSession:
    """The request-scoped session as the route and its auth dependency use it.

    ``get`` answers the user row ``get_current_user`` loads by primary key and ``execute``
    answers the audit read with the rows a test prepared. Every statement is recorded, so a
    test can prove that a refusal happened before any query reached the database, and there
    is no ``commit`` attribute, so a route that committed would raise here rather than pass
    silently.
    """

    def __init__(self, *, role: str = "admin", rows: Sequence[SimpleNamespace] = ()) -> None:
        self.role = role
        self.rows = list(rows)
        self.user = SimpleNamespace(id=USER_ID, role=role, is_active=True)
        self.statements: list[object] = []
        self.gets: list[tuple[object, object]] = []

    async def execute(self, statement: object) -> FakeResult:
        self.statements.append(statement)
        return FakeResult(self.rows)

    async def get(self, entity: object, ident: object) -> object:
        self.gets.append((entity, ident))
        return self.user


# --- The application under test --------------------------------------------------


async def _app_error_response(_request: Request, error: AppError) -> JSONResponse:
    """Render an ``AppError`` as the uniform envelope at its status code, as ``app.main`` does."""
    return JSONResponse(
        status_code=error.status_code,
        content=error.envelope().model_dump(mode="json"),
    )


def _build_app(session: FakeSession) -> FastAPI:
    """Build a FastAPI app carrying the router, the error handler and the session override."""
    app = FastAPI()
    app.include_router(routes_audit.router, prefix="/api/v1")
    app.add_exception_handler(AppError, _app_error_response)
    app.dependency_overrides[get_session] = lambda: session
    return app


async def _get(
    app: FastAPI,
    path: str,
    *,
    params: Mapping[str, str] | None = None,
    headers: Mapping[str, str] | None = None,
) -> httpx.Response:
    """Issue one ``GET`` against the test app over ASGI, opening no socket."""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        return await client.get(path, params=params, headers=headers)


def _bearer(role: str = "admin") -> dict[str, str]:
    """Return the ``Authorization`` header carrying a live access token for ``role``."""
    token, _expires_in = create_access_token(user_id=USER_ID, role=role)
    return {"Authorization": f"Bearer {token}"}


# --- Fixtures --------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _process_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind the configuration the access-token helpers read to a stub, never the environment.

    ``app.security.jwt`` binds ``get_settings`` at import, so it is patched on that module too;
    the stub carries only the signing key every token in this suite is minted under.
    """
    stub = SimpleNamespace(jwt_secret=SECRET)
    monkeypatch.setattr(settings_module, "get_settings", lambda: stub)
    monkeypatch.setattr(jwt_module, "get_settings", lambda: stub)


# --- Rows in the projection's column shape ---------------------------------------


def _page_row(**overrides: object) -> SimpleNamespace:
    """One joined row of the list statement: the projection's twelve labelled columns."""
    columns: dict[str, object] = {
        "id": 9,
        "host_id": HOST_ID,
        "host_name": "sim-a",
        "user_id": USER_ID,
        "user_email": "ops@fleetview.test",
        "action": "container.restart",
        "args_summary": "container=web-1",
        "args_digest": args_digest({"container": "web-1"}),
        "result": "ok",
        "error": None,
        "started_at": NOW,
        "duration_ms": 1_250,
    }
    columns.update(overrides)
    return SimpleNamespace(**columns)


def _literal_sql(session: FakeSession) -> str:
    """The one statement the route asked the session to run, as single-line literal SQL.

    ``literal_binds`` renders the bound parameters where they are used, so the assertions
    read the filter values and the page size exactly as PostgreSQL would receive them.
    """
    assert len(session.statements) == 1
    statement = session.statements[0]
    compiled = statement.compile(
        dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
    )
    return " ".join(str(compiled).split())


# --- The plain list response -----------------------------------------------------


async def test_the_trail_is_a_plain_list_projected_through_the_contract() -> None:
    """The body is the JSON array of rows, with the twelve contract members and no wrapper."""
    rows = [
        _page_row(id=12),
        _page_row(id=11, started_at=NOW - timedelta(minutes=1)),
    ]
    session = FakeSession(rows=rows)
    app = _build_app(session)

    response = await _get(app, "/api/v1/host-actions", headers=_bearer("admin"))

    assert response.status_code == 200
    body = response.json()
    assert isinstance(body, list)
    assert [row["id"] for row in body] == [12, 11]
    assert set(body[0]) == {
        "id",
        "host_id",
        "host_name",
        "user_id",
        "user_email",
        "action",
        "args_summary",
        "args_digest",
        "result",
        "error",
        "started_at",
        "duration_ms",
    }
    assert body[0] == {
        "id": 12,
        "host_id": HOST_ID,
        "host_name": "sim-a",
        "user_id": USER_ID,
        "user_email": "ops@fleetview.test",
        "action": "container.restart",
        "args_summary": "container=web-1",
        "args_digest": args_digest({"container": "web-1"}),
        "result": "ok",
        "error": None,
        "started_at": "2026-05-04T10:15:30Z",
        "duration_ms": 1_250,
    }
    sql = _literal_sql(session)
    assert (
        "FROM host_actions LEFT OUTER JOIN hosts ON hosts.id = host_actions.host_id "
        "LEFT OUTER JOIN users ON users.id = host_actions.user_id" in sql
    )
    assert sql.endswith("ORDER BY host_actions.started_at DESC, host_actions.id DESC LIMIT 200")


# --- Filters ---------------------------------------------------------------------


async def test_every_filter_reaches_the_list_statement() -> None:
    """All five filters are rendered into the service's statement, the window as UTC."""
    session = FakeSession()
    app = _build_app(session)

    response = await _get(
        app,
        "/api/v1/host-actions",
        params={
            "host_id": HOST_ID,
            "user_id": str(USER_ID),
            "action": "deploy.run",
            "from": "2026-03-01T12:00:00+02:00",
            "to": "2026-03-01T13:00:00+02:00",
        },
        headers=_bearer("admin"),
    )

    assert response.status_code == 200
    assert response.json() == []
    sql = _literal_sql(session)
    assert (
        f"WHERE host_actions.host_id = '{HOST_ID}' "
        f"AND host_actions.user_id = {USER_ID} "
        "AND host_actions.action = 'deploy.run' "
        "AND host_actions.started_at >= '2026-03-01 10:00:00+00:00' "
        "AND host_actions.started_at < '2026-03-01 11:00:00+00:00'" in sql
    )
    assert sql.endswith("ORDER BY host_actions.started_at DESC, host_actions.id DESC LIMIT 200")


async def test_blank_filter_values_are_read_as_absent() -> None:
    """A blank or whitespace-only value for any of the five filters adds no predicate."""
    session = FakeSession(rows=[_page_row()])
    app = _build_app(session)

    response = await _get(
        app,
        "/api/v1/host-actions",
        params={"host_id": "", "user_id": "  ", "action": " ", "from": "", "to": "\t"},
        headers=_bearer("admin"),
    )

    assert response.status_code == 200
    assert [row["id"] for row in response.json()] == [9]
    sql = _literal_sql(session)
    assert " WHERE " not in sql
    assert sql.endswith("LIMIT 200")


WINDOW_CASES = [
    pytest.param(
        {"from": "2026-05-04T10:15:30Z", "to": "2026-05-04T12:30:00+02:00"},
        "host_actions.started_at >= '2026-05-04 10:15:30+00:00' AND "
        "host_actions.started_at < '2026-05-04 10:30:00+00:00'",
        id="trailing-z-and-numeric-offset-normalised-to-utc",
    ),
    pytest.param(
        {"from": "2026-05-04T10:15:30", "to": "2026-05-04T11:15:30"},
        "host_actions.started_at >= '2026-05-04 10:15:30+00:00' AND "
        "host_actions.started_at < '2026-05-04 11:15:30+00:00'",
        id="naive-values-read-as-utc",
    ),
    pytest.param(
        {"from": "2026-05-04T10:15:30Z", "to": "2026-05-04T10:15:30Z"},
        "host_actions.started_at >= '2026-05-04 10:15:30+00:00' AND "
        "host_actions.started_at < '2026-05-04 10:15:30+00:00'",
        id="equal-ends-are-not-inverted",
    ),
]


@pytest.mark.parametrize(("window", "clause"), WINDOW_CASES)
async def test_from_and_to_are_parsed_as_iso_8601(window: dict[str, str], clause: str) -> None:
    """``Z``, a numeric offset and a naive value all reach the statement as UTC instants."""
    session = FakeSession()
    app = _build_app(session)

    response = await _get(app, "/api/v1/host-actions", params=window, headers=_bearer("admin"))

    assert response.status_code == 200
    assert clause in _literal_sql(session)


def _window_bound(session: FakeSession, operator: str = ">=") -> datetime:
    """Return the instant the statement compares ``started_at`` against, as UTC.

    The relative look-back is resolved against the wall clock, so a test cannot name the
    bound it expects; it reads the instant the statement carried and brackets it instead.
    """
    sql = _literal_sql(session)
    prefix = f"host_actions.started_at {operator} '"
    assert prefix in sql, sql
    open_quote = sql.index(prefix) + len(prefix)
    text = sql[open_quote : sql.index("'", open_quote)]
    return datetime.fromisoformat(text).astimezone(UTC)


@pytest.mark.parametrize(
    ("lookback", "delta"),
    [
        pytest.param("-30m", timedelta(minutes=30), id="thirty-minutes"),
        pytest.param("-1h", timedelta(hours=1), id="one-hour"),
        pytest.param("-24h", timedelta(hours=24), id="one-day"),
        pytest.param("-7d", timedelta(days=7), id="seven-days"),
    ],
)
async def test_a_relative_from_opens_the_window_at_that_look_back(
    lookback: str, delta: timedelta
) -> None:
    """``from=-1h`` bounds the window an hour back and leaves its end open."""
    session = FakeSession()
    app = _build_app(session)

    before = datetime.now(UTC)
    response = await _get(
        app, "/api/v1/host-actions", params={"from": lookback}, headers=_bearer("admin")
    )
    after = datetime.now(UTC)

    assert response.status_code == 200
    assert response.json() == []
    bound = _window_bound(session)
    # Bracketed by the clock either side of the request rather than pinned to a value: the
    # look-back is applied to the instant the route read, which lies inside the bracket.
    assert before - delta <= bound <= after - delta
    assert "host_actions.started_at <" not in _literal_sql(session)


@pytest.mark.parametrize(
    ("rejected", "message", "details"),
    [
        pytest.param(
            "-731d",
            "the from look-back must be greater than zero and at most 730 days",
            {"parameter": "from", "max_days": 730},
            id="past-the-look-back-ceiling",
        ),
        pytest.param(
            "-0h",
            "the from look-back must be greater than zero and at most 730 days",
            {"parameter": "from", "max_days": 730},
            id="zero-look-back",
        ),
        pytest.param(
            "-1w",
            "the from parameter is not an ISO-8601 timestamp",
            {"parameter": "from"},
            id="unit-outside-the-look-back-vocabulary",
        ),
    ],
)
async def test_a_look_back_out_of_range_is_refused_before_any_statement_is_run(
    rejected: str, message: str, details: dict[str, object]
) -> None:
    """A look-back past the ceiling, zero, or in an unknown unit never reaches SQL."""
    session = FakeSession()
    app = _build_app(session)

    response = await _get(
        app, "/api/v1/host-actions", params={"from": rejected}, headers=_bearer("admin")
    )

    assert response.status_code == 422
    body = response.json()
    assert set(body) == {"error"}
    assert body["error"]["code"] == "invalid_range"
    assert body["error"]["message"] == message
    assert body["error"]["details"] == details
    assert rejected not in response.text
    assert session.statements == []


async def test_a_relative_to_is_refused_because_only_from_takes_a_look_back() -> None:
    """A look-back on ``to`` would anchor the window at neither end, so it is refused."""
    session = FakeSession()
    app = _build_app(session)

    response = await _get(
        app, "/api/v1/host-actions", params={"to": "-1h"}, headers=_bearer("admin")
    )

    assert response.status_code == 422
    body = response.json()
    assert body["error"]["code"] == "invalid_range"
    assert body["error"]["message"] == "the to parameter is not an ISO-8601 timestamp"
    assert body["error"]["details"] == {"parameter": "to"}
    assert session.statements == []


async def test_an_inverted_window_is_refused_before_any_statement_is_run() -> None:
    """A window that ends before it starts is 422 invalid_range and never reaches SQL."""
    session = FakeSession()
    app = _build_app(session)

    response = await _get(
        app,
        "/api/v1/host-actions",
        params={"from": "2026-05-04T10:15:31Z", "to": "2026-05-04T10:15:30Z"},
        headers=_bearer("admin"),
    )

    assert response.status_code == 422
    body = response.json()
    assert set(body) == {"error"}
    assert body["error"]["code"] == "invalid_range"
    assert body["error"]["message"] == "the requested window ends before it starts"
    assert session.statements == []


@pytest.mark.parametrize("parameter", ["from", "to"])
async def test_an_unparseable_moment_is_refused_naming_the_parameter_without_echoing_it(
    parameter: str,
) -> None:
    """A value that is not a timestamp is 422 invalid_range and its text is not echoed."""
    rejected = "not-a-timestamp-9f3c"
    session = FakeSession()
    app = _build_app(session)

    response = await _get(
        app, "/api/v1/host-actions", params={parameter: rejected}, headers=_bearer("admin")
    )

    assert response.status_code == 422
    body = response.json()
    assert set(body) == {"error"}
    assert body["error"]["code"] == "invalid_range"
    assert body["error"]["message"] == f"the {parameter} parameter is not an ISO-8601 timestamp"
    assert body["error"]["details"] == {"parameter": parameter}
    assert rejected not in response.text
    assert session.statements == []


@pytest.mark.parametrize("rejected", ["ops", "7.0", "1_0", "-"])
async def test_a_non_integer_user_id_is_refused_without_echoing_it(rejected: str) -> None:
    """A ``user_id`` that is no decimal integer is 422 validation_error before any query."""
    session = FakeSession()
    app = _build_app(session)

    response = await _get(
        app, "/api/v1/host-actions", params={"user_id": rejected}, headers=_bearer("admin")
    )

    assert response.status_code == 422
    body = response.json()
    assert set(body) == {"error"}
    assert body["error"]["code"] == "validation_error"
    assert body["error"]["message"] == "the user_id parameter is not an integer"
    assert body["error"]["details"] == {"parameter": "user_id"}
    assert rejected not in response.text
    assert session.statements == []


@pytest.mark.parametrize(
    "rejected",
    [
        pytest.param("9223372036854775808", id="one-past-the-maximum"),
        pytest.param("99999999999999999999", id="far-past-the-maximum"),
        pytest.param("-9223372036854775809", id="one-past-the-minimum"),
    ],
)
async def test_a_user_id_too_wide_for_the_column_is_refused_without_echoing_it(
    rejected: str,
) -> None:
    """A decimal integer outside the BIGINT range is 422 validation_error before any query.

    ``host_actions.user_id`` is a ``BIGINT``, so the driver refuses to bind a wider parameter
    and the comparison would answer ``500 internal_error`` for a caller's typo. The filter
    therefore holds the value to the column's range, answers the uniform validation envelope
    and never echoes the rejected text.
    """
    session = FakeSession()
    app = _build_app(session)

    response = await _get(
        app, "/api/v1/host-actions", params={"user_id": rejected}, headers=_bearer("admin")
    )

    assert response.status_code == 422
    body = response.json()
    assert set(body) == {"error"}
    assert body["error"]["code"] == "validation_error"
    assert body["error"]["message"] == "the user_id parameter is outside the range of a user id"
    assert body["error"]["details"] == {"parameter": "user_id"}
    assert rejected not in response.text
    assert session.statements == []


@pytest.mark.parametrize(
    "extra",
    [
        pytest.param({"cursor": "b3BhcXVl"}, id="cursor"),
        pytest.param({"limit": "1"}, id="limit"),
        pytest.param({"step": "1h"}, id="step"),
    ],
)
async def test_an_undeclared_paging_parameter_is_discarded(extra: dict[str, str]) -> None:
    """No cursor, limit or step parameter is published, so none changes the statement."""
    plain_session = FakeSession(rows=[_page_row()])
    extra_session = FakeSession(rows=[_page_row()])
    headers = _bearer("admin")

    plain = await _get(_build_app(plain_session), "/api/v1/host-actions", headers=headers)
    with_extra = await _get(
        _build_app(extra_session), "/api/v1/host-actions", params=extra, headers=headers
    )

    assert plain.status_code == 200
    assert with_extra.status_code == 200
    assert with_extra.json() == plain.json()
    assert _literal_sql(extra_session) == _literal_sql(plain_session)
    assert _literal_sql(extra_session).endswith("LIMIT 200")


# --- Authentication and authorisation --------------------------------------------


@pytest.mark.parametrize(
    "headers",
    [
        pytest.param(None, id="no-bearer-token"),
        pytest.param({"Authorization": "Bearer not-a-jwt"}, id="malformed-token"),
        pytest.param({"Authorization": "Bearer"}, id="scheme-without-credential"),
    ],
)
async def test_a_request_without_a_valid_access_token_is_unauthorized(
    headers: dict[str, str] | None,
) -> None:
    """Missing, malformed and credential-free headers are all 401 unauthorized."""
    session = FakeSession()
    app = _build_app(session)

    response = await _get(app, "/api/v1/host-actions", headers=headers)

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"
    assert session.statements == []


@pytest.mark.parametrize(
    ("role", "expected_status", "expected_code"),
    [
        pytest.param("admin", 200, None, id="admin-is-admitted"),
        pytest.param("operator", 403, "forbidden", id="operator-is-forbidden"),
        pytest.param("viewer", 403, "forbidden", id="viewer-is-forbidden"),
    ],
)
async def test_the_route_is_admin_only(
    role: str, expected_status: int, expected_code: str | None
) -> None:
    """Only the admin role reaches the trail; the others are refused before any query."""
    session = FakeSession(role=role)
    app = _build_app(session)

    response = await _get(app, "/api/v1/host-actions", headers=_bearer(role))

    assert response.status_code == expected_status
    if expected_code is None:
        assert response.json() == []
        assert len(session.statements) == 1
    else:
        assert response.json()["error"]["code"] == expected_code
        assert session.statements == []


# --- The published contract ------------------------------------------------------


def test_openapi_declares_exactly_the_five_published_parameters() -> None:
    """The operation's query parameters are the five filters and the response is an array."""
    app = _build_app(FakeSession())

    operation = app.openapi()["paths"]["/api/v1/host-actions"]["get"]

    locations = {parameter["name"]: parameter["in"] for parameter in operation["parameters"]}
    assert locations == {
        "host_id": "query",
        "user_id": "query",
        "action": "query",
        "from": "query",
        "to": "query",
    }
    assert len(operation["parameters"]) == 5
    assert not any(parameter.get("required") for parameter in operation["parameters"])
    success = operation["responses"]["200"]["content"]["application/json"]["schema"]
    assert success["type"] == "array"
    assert success["items"] == {"$ref": "#/components/schemas/HostActionRead"}


def test_the_application_mounts_the_route_under_the_versioned_prefix() -> None:
    """``app.main`` serves the trail at ``/api/v1/host-actions`` beside the other routers."""
    paths = set(create_app().openapi()["paths"])

    assert "/api/v1/host-actions" in paths
    assert all(path.startswith("/api/v1/") for path in paths)
