"""Unit tests for ``app.api.routes_metrics``: ``GET /api/v1/hosts/{id}/metrics``.

The route answers one metric family for one host over a window the caller names and returns
``{resolution, series: [{field, tag, points}]}`` — the plan's ``{tag, points}`` series shape
(plan 0.7.3) plus the additive ``field`` member naming the InfluxDB ``_field`` each series
plots. This suite drives the real router, the real ``app.api.deps`` authentication and role
dependencies and the real ``app.influx.queries`` builders over ASGI, replacing only the two
stores a request reaches: the PostgreSQL session that answers the host lookup and the InfluxDB
store that runs the Flux query.

What the suite pins, and why each pin matters:

* **The resolution the server chooses.** The bucket comes from the window width alone
  (plan 0.4.4): at most six hours reads raw, at most 30 days reads the five-minute rollup,
  anything wider the hourly one. Both boundaries are exercised from each side — exactly six
  hours, six hours plus a second, exactly 30 days, 30 days plus a second — through relative
  look-backs and absolute ISO windows, and the refused windows (``-800d`` and inverted ones)
  answer ``422 invalid_range`` rather than an empty series.
* **No client-supplied step, bucket or window.** ``?from=-1h&step=1h`` is answered from raw
  with the same body as ``?from=-1h``; the other server-owned spellings are discarded the same
  way; and the OpenAPI parameters of the route are exactly ``{id, family, from, to}``.
* **The series shape.** Records group by ``_field`` together with the family's tag columns, so
  a cpu report carrying several fields under the one ``cpu=cpu-total`` tag becomes one series
  per field, each tagged ``{"cpu": "cpu-total"}`` with ``host_id`` and ``_field`` left out of
  ``tag`` and the record's ``_field`` echoed on the additive ``field`` member, so the five cpu
  series stay distinguishable. Disk echoes ``device``, ``path`` and ``fstype``, net echoes
  ``interface`` and mem echoes ``{}``.
* **Unusable samples.** A record whose value is null, NaN, infinite, a bool or a string, or
  whose timestamp is not a datetime, is dropped instead of emitted; a window holding no usable
  record is ``200`` with ``series: []`` and the chosen resolution.
* **The host lookup.** An unknown ULID is ``404 not_found`` and a malformed id is
  ``422 invalid_host_id`` with a fixed message that never echoes the rejected text — the one
  validation semantic a malformed host id answers on a path or in the ``host_ids`` query
  selection — and it is refused before either store is queried.
* **An unreachable store.** The ``AppError(storage_unavailable)`` the store raises is answered
  as ``503`` with code ``storage_unavailable`` and no ``series`` member, so an outage cannot
  read as a quiet host (plan 0.3.3).
* **Who may read it.** Viewer, operator and admin all reach ``200``; a request carrying no
  bearer token is refused ``401`` by the real ``get_current_user``.

The harness is a small FastAPI application built per test. The router is included under
``/api/v1``, the project's ``AppError`` handler is registered the way ``app.main`` does — the
uniform error envelope at the error's status code, and ``app.main`` does not exist in this tree
yet — ``get_session`` is overridden through ``app.dependency_overrides`` with a fake async
session that records every statement it is asked to run, and ``app.influx.client.get_influx``
is replaced with a fake store that answers the query with prepared records or a prepared
failure. The settings provider is a stub carrying the signing key and the bucket names, never
the process environment. Requests travel through ``httpx.ASGITransport``, so no socket,
database, time-series store or sleep is touched, and access tokens are minted with the real
``create_access_token`` against the stubbed key, so every authenticated request runs the real
``decode_token``, ``get_current_user`` and ``require_role``.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from urllib.parse import quote

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

import app.settings as settings_module
from app.api import routes_metrics
from app.db.models import User
from app.db.session import get_session
from app.influx import client as influx_client
from app.schemas.common import AppError, ErrorCode
from app.security import jwt as jwt_module
from app.security.jwt import create_access_token

# One canonical 26-character ULID, the shape `hosts.id` holds, and a second that names no row.
HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
UNKNOWN_HOST_ID = "01BX5ZZKBKACTAV9WEVGEMMVRZ"

# The dashboard user every token is minted for; `get_current_user` loads it by this id.
USER_ID = 7

# Assembled at run time so no credential-shaped literal sits in this file; this is a test
# signing key, never a deployed secret.
SECRET = "unit-metrics" + "-secret" * 8

# The bucket names a deployment configures through FLEETVIEW_INFLUX_BUCKET_*; bucket names are
# configuration (plan 0.4.7), so the suite binds its own mapping and never the local stack's.
BUCKETS = {"raw": "unit_raw", "5m": "unit_5m", "1h": "unit_1h"}

# Whole-second sample timestamps: the agent reports at a 30-second cadence and Flux reads
# whole seconds, so a sub-second value would only widen a predicate.
T0 = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
T1 = datetime(2026, 5, 4, 10, 16, 0, tzinfo=UTC)
T0_TEXT = "2026-05-04T10:15:30Z"
T1_TEXT = "2026-05-04T10:16:00Z"
PLUS_TWO = timezone(timedelta(hours=2))

# A fixed past anchor for absolute ISO windows: far enough back that `choose_resolution` never
# clamps their end to the wall clock, so every width below is exact.
WINDOW_END = datetime(2024, 3, 1, tzinfo=UTC)
SIX_HOURS = timedelta(hours=6)
THIRTY_DAYS = timedelta(days=30)


def _iso(moment: datetime) -> str:
    """Render a UTC instant as the ISO-8601 text a client sends in ``from`` or ``to``."""
    return moment.isoformat().replace("+00:00", "Z")


# --- Doubles for the two stores --------------------------------------------------


class FluxRecord:
    """The record shape ``influxdb_client`` answers with: columns kept in ``.values``."""

    def __init__(self, values: Mapping[str, object]) -> None:
        self.values = dict(values)


class FakeResult:
    """The result of one fake statement: ``first()`` answers the looked-up row or ``None``."""

    def __init__(self, row: object | None) -> None:
        self._row = row

    def first(self) -> object | None:
        return self._row


class FakeSession:
    """The request-scoped session as the route and its auth dependency use it.

    ``get`` answers the user row ``get_current_user`` loads by primary key and ``execute``
    answers the host lookup. Every statement either path is asked to run is recorded, so a test
    can prove that a malformed id was refused before any query reached the database.
    """

    def __init__(
        self,
        *,
        host_present: bool = True,
        role: str = "viewer",
    ) -> None:
        self.host_present = host_present
        self.user = SimpleNamespace(id=USER_ID, role=role, is_active=True)
        self.executed: list[object] = []
        self.gets: list[tuple[object, object]] = []

    async def execute(self, statement: object) -> FakeResult:
        self.executed.append(statement)
        return FakeResult((HOST_ID,) if self.host_present else None)

    async def get(self, entity: object, ident: object) -> object:
        self.gets.append((entity, ident))
        return self.user


class FakeStore:
    """The time-series store as the route reaches it: one async ``query``.

    Answers with the records a test prepared, or raises the ``AppError`` a test prepared — the
    failure ``InfluxStore.query`` raises for an unreachable store (plan 0.3.3).
    """

    def __init__(self, records: Sequence[object] = (), error: AppError | None = None) -> None:
        self.records = list(records)
        self.error = error
        self.queries: list[str] = []

    async def query(self, flux: str) -> list[object]:
        self.queries.append(flux)
        if self.error is not None:
            raise self.error
        return list(self.records)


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
    app.include_router(routes_metrics.router, prefix="/api/v1")
    app.add_exception_handler(AppError, _app_error_response)
    app.dependency_overrides[get_session] = lambda: session
    return app


def _metrics_path(host_id: str = HOST_ID) -> str:
    """Return the route's path for one host id, quoting the id as a URL path segment."""
    return f"/api/v1/hosts/{quote(host_id, safe='')}/metrics"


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


def _bearer(role: str = "viewer") -> dict[str, str]:
    """Return the ``Authorization`` header carrying a live access token for ``role``."""
    token, _expires_in = create_access_token(user_id=USER_ID, role=role)
    return {"Authorization": f"Bearer {token}"}


def _without_range_line(flux: str) -> list[str]:
    """Return the Flux pipeline's lines without its ``range`` line, which names the wall clock."""
    return [line for line in flux.splitlines() if "|> range(" not in line]


# --- Fixtures --------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _process_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind the configuration the request reads to a stub, never the process environment.

    ``app.security.jwt`` binds ``get_settings`` at import, so it is patched on that module too;
    ``app.influx.queries.bucket_for`` imports it inside the call, which the patch on
    ``app.settings`` therefore reaches.
    """
    stub = SimpleNamespace(jwt_secret=SECRET, influx_buckets=BUCKETS)
    monkeypatch.setattr(settings_module, "get_settings", lambda: stub)
    monkeypatch.setattr(jwt_module, "get_settings", lambda: stub)


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> FakeStore:
    """Replace the process-wide InfluxDB store with one prepared fake."""
    fake = FakeStore()
    monkeypatch.setattr(influx_client, "get_influx", lambda: fake)
    return fake


# --- Records in the column shape `metric_query` keeps ---------------------------


def _cpu_record(
    *,
    moment: object = T0,
    value: object = 97.5,
    field: str = "usage_idle",
) -> dict[str, object]:
    """Return one cpu record: the whole-host aggregate under the ``cpu-total`` tag."""
    return {
        "_time": moment,
        "_value": value,
        "_field": field,
        "host_id": HOST_ID,
        "cpu": "cpu-total",
    }


# --- Resolution boundaries -------------------------------------------------------

RESOLUTION_CASES = [
    pytest.param({}, "raw", id="default-six-hour-window"),
    pytest.param({"from": "-1h"}, "raw", id="relative-one-hour"),
    pytest.param({"from": "-6h"}, "raw", id="relative-exactly-six-hours"),
    pytest.param(
        {"from": _iso(WINDOW_END - SIX_HOURS), "to": _iso(WINDOW_END)},
        "raw",
        id="iso-exactly-six-hours",
    ),
    pytest.param(
        {"from": _iso(WINDOW_END - SIX_HOURS - timedelta(seconds=1)), "to": _iso(WINDOW_END)},
        "5m",
        id="iso-six-hours-plus-one-second",
    ),
    pytest.param({"from": "-20d"}, "5m", id="relative-twenty-days"),
    pytest.param(
        {"from": _iso(WINDOW_END - THIRTY_DAYS), "to": _iso(WINDOW_END)},
        "5m",
        id="iso-exactly-thirty-days",
    ),
    pytest.param(
        {"from": _iso(WINDOW_END - THIRTY_DAYS - timedelta(seconds=1)), "to": _iso(WINDOW_END)},
        "1h",
        id="iso-thirty-days-plus-one-second",
    ),
    pytest.param({"from": "-31d"}, "1h", id="relative-thirty-one-days"),
]

INVALID_WINDOWS = [
    pytest.param(
        {"from": "-800d"},
        {"parameter": "from", "max_days": 730},
        id="look-back-past-730-days",
    ),
    pytest.param({"from": _iso(WINDOW_END), "to": _iso(WINDOW_END)}, {}, id="empty-iso-window"),
    pytest.param(
        {"from": _iso(WINDOW_END + timedelta(seconds=1)), "to": _iso(WINDOW_END)},
        {},
        id="inverted-iso-window",
    ),
    pytest.param(
        {"from": "-1h", "to": _iso(WINDOW_END)},
        {},
        id="inverted-relative-and-iso-window",
    ),
]

# The query parameters the route does not declare: every one of them is server-owned, so a
# client cannot widen a chart's resolution or pull raw samples through one.
UNDECLARED_PARAMETERS = [
    pytest.param({"step": "1h"}, id="step"),
    pytest.param({"bucket": BUCKETS["5m"]}, id="bucket"),
    pytest.param({"interval": "1h"}, id="interval"),
    pytest.param({"resolution": "1h"}, id="resolution"),
    pytest.param({"window": "30d"}, id="window"),
]


@pytest.mark.parametrize(("window", "resolution"), RESOLUTION_CASES)
async def test_the_server_chooses_the_resolution_from_the_window_width(
    store: FakeStore, window: dict[str, str], resolution: str
) -> None:
    """The bucket follows the 0.4.4 width rule at every boundary and reaches the query."""
    app = _build_app(FakeSession())

    response = await _get(
        app, _metrics_path(), params={"family": "cpu", **window}, headers=_bearer()
    )

    assert response.status_code == 200
    assert response.json() == {"resolution": resolution, "series": []}
    assert len(store.queries) == 1
    assert store.queries[0].startswith(f'from(bucket: "{BUCKETS[resolution]}")')


@pytest.mark.parametrize(("window", "details"), INVALID_WINDOWS)
async def test_a_window_the_store_cannot_answer_is_refused_as_invalid_range(
    store: FakeStore, window: dict[str, str], details: dict[str, object]
) -> None:
    """An over-wide or inverted window is 422 invalid_range, never an empty series."""
    app = _build_app(FakeSession())

    response = await _get(
        app, _metrics_path(), params={"family": "cpu", **window}, headers=_bearer()
    )

    assert response.status_code == 422
    body = response.json()
    assert set(body) == {"error"}
    assert body["error"]["code"] == "invalid_range"
    assert body["error"]["message"]
    assert body["error"]["details"] == details
    assert store.queries == []


@pytest.mark.parametrize(("extra",), UNDECLARED_PARAMETERS)
async def test_an_undeclared_window_override_is_discarded_and_answers_as_without_it(
    store: FakeStore, extra: dict[str, str]
) -> None:
    """An undeclared step, bucket or window parameter is dropped before the route runs."""
    store.records = [FluxRecord(_cpu_record())]
    app = _build_app(FakeSession())

    with_extra = await _get(
        app,
        _metrics_path(),
        params={"family": "cpu", "from": "-1h", **extra},
        headers=_bearer(),
    )
    without_extra = await _get(
        app, _metrics_path(), params={"family": "cpu", "from": "-1h"}, headers=_bearer()
    )

    assert with_extra.status_code == 200
    assert without_extra.status_code == 200
    assert with_extra.json() == without_extra.json()
    assert with_extra.json() == {
        "resolution": "raw",
        "series": [
            {"field": "usage_idle", "tag": {"cpu": "cpu-total"}, "points": [[T0_TEXT, 97.5]]}
        ],
    }
    # The two queries differ only in the wall-clock range line, and no client value reached
    # the Flux text: an undeclared override changes neither the bucket nor the pipeline.
    assert len(store.queries) == 2
    with_extra_query, plain_query = store.queries
    assert _without_range_line(with_extra_query) == _without_range_line(plain_query)
    for query in store.queries:
        assert query.startswith(f'from(bucket: "{BUCKETS["raw"]}")')
        assert "aggregateWindow" not in query
    for value in extra.values():
        assert value not in with_extra_query


def test_openapi_declares_exactly_the_four_parameters_and_no_client_step() -> None:
    """The published contract is id, family, from and to — no server-owned override."""
    app = _build_app(FakeSession())

    operation = app.openapi()["paths"]["/api/v1/hosts/{id}/metrics"]["get"]

    locations = {parameter["name"]: parameter["in"] for parameter in operation["parameters"]}
    assert locations == {"id": "path", "family": "query", "from": "query", "to": "query"}
    assert len(operation["parameters"]) == 4
    required = {
        parameter["name"] for parameter in operation["parameters"] if parameter.get("required")
    }
    assert required == {"id", "family"}


# --- Series grouping -------------------------------------------------------------

FAMILY_CASES = [
    pytest.param(
        "cpu",
        [FluxRecord(_cpu_record())],
        [{"field": "usage_idle", "tag": {"cpu": "cpu-total"}, "points": [[T0_TEXT, 97.5]]}],
        id="cpu",
    ),
    pytest.param(
        "mem",
        [
            {
                "_time": T0,
                "_value": 63.4,
                "_field": "used_percent",
                "host_id": HOST_ID,
            }
        ],
        [{"field": "used_percent", "tag": {}, "points": [[T0_TEXT, 63.4]]}],
        id="mem",
    ),
    pytest.param(
        "disk",
        [
            {
                "_time": T0,
                "_value": 71.8,
                "_field": "used_percent",
                "host_id": HOST_ID,
                "device": "/dev/vda1",
                "path": "/",
                "fstype": "ext4",
            },
            {
                "_time": T0,
                "_value": 12.5,
                "_field": "used_percent",
                "host_id": HOST_ID,
                "device": "/dev/vdb1",
                "path": "/data",
                "fstype": "xfs",
            },
        ],
        [
            {
                "field": "used_percent",
                "tag": {"device": "/dev/vda1", "path": "/", "fstype": "ext4"},
                "points": [[T0_TEXT, 71.8]],
            },
            {
                "field": "used_percent",
                "tag": {"device": "/dev/vdb1", "path": "/data", "fstype": "xfs"},
                "points": [[T0_TEXT, 12.5]],
            },
        ],
        id="disk",
    ),
    pytest.param(
        "net",
        [
            {
                "_time": T0,
                "_value": 1827341.5,
                "_field": "recv_bps",
                "host_id": HOST_ID,
                "interface": "eth0",
            }
        ],
        [{"field": "recv_bps", "tag": {"interface": "eth0"}, "points": [[T0_TEXT, 1827341.5]]}],
        id="net",
    ),
]


async def test_cpu_records_with_several_fields_become_one_series_per_field(
    store: FakeStore,
) -> None:
    """The one cpu=cpu-total tag does not merge the five cpu fields; ``field`` separates them."""
    store.records = [
        FluxRecord(_cpu_record(moment=T0, value=41.2, field="usage_user")),
        FluxRecord(_cpu_record(moment=T0, value=12.7, field="usage_system")),
        FluxRecord(_cpu_record(moment=T0, value=97.5, field="usage_idle")),
        FluxRecord(_cpu_record(moment=T0, value=1.1, field="usage_iowait")),
        FluxRecord(_cpu_record(moment=T0, value=0.0, field="usage_steal")),
    ]
    app = _build_app(FakeSession())

    response = await _get(
        app, _metrics_path(), params={"family": "cpu", "from": "-1h"}, headers=_bearer()
    )

    assert response.status_code == 200
    body = response.json()
    assert body == {
        "resolution": "raw",
        "series": [
            {
                "field": "usage_idle",
                "tag": {"cpu": "cpu-total"},
                "points": [[T0_TEXT, 97.5]],
            },
            {
                "field": "usage_iowait",
                "tag": {"cpu": "cpu-total"},
                "points": [[T0_TEXT, 1.1]],
            },
            {
                "field": "usage_steal",
                "tag": {"cpu": "cpu-total"},
                "points": [[T0_TEXT, 0.0]],
            },
            {
                "field": "usage_system",
                "tag": {"cpu": "cpu-total"},
                "points": [[T0_TEXT, 12.7]],
            },
            {
                "field": "usage_user",
                "tag": {"cpu": "cpu-total"},
                "points": [[T0_TEXT, 41.2]],
            },
        ],
    }
    assert [series["field"] for series in body["series"]] == [
        "usage_idle",
        "usage_iowait",
        "usage_steal",
        "usage_system",
        "usage_user",
    ]
    assert len({series["field"] for series in body["series"]}) == 5
    for series in body["series"]:
        assert series["tag"] == {"cpu": "cpu-total"}
        assert "host_id" not in series["tag"]
        assert "_field" not in series["tag"]


@pytest.mark.parametrize(("family", "records", "expected_series"), FAMILY_CASES)
async def test_each_family_echoes_only_its_own_tag_columns(
    store: FakeStore,
    family: str,
    records: list[object],
    expected_series: list[dict[str, object]],
) -> None:
    """cpu tags cpu, disk tags device/path/fstype, net tags interface and mem has no tag."""
    store.records = records
    app = _build_app(FakeSession())

    response = await _get(
        app, _metrics_path(), params={"family": family, "from": "-1h"}, headers=_bearer()
    )

    assert response.status_code == 200
    assert response.json() == {"resolution": "raw", "series": expected_series}
    assert f'r._measurement == "{family}"' in store.queries[0]


async def test_a_missing_tag_column_reads_as_empty_text_and_a_typed_one_as_its_text(
    store: FakeStore,
) -> None:
    """An absent column is the empty string on a legend, never the word ``None``."""
    store.records = [
        {"_time": T0, "_value": 1200.0, "_field": "recv_bps", "host_id": HOST_ID},
        {"_time": T0, "_value": 2400.0, "_field": "recv_bps", "host_id": HOST_ID, "interface": 7},
    ]
    app = _build_app(FakeSession())

    response = await _get(
        app, _metrics_path(), params={"family": "net", "from": "-1h"}, headers=_bearer()
    )

    assert response.status_code == 200
    assert response.json() == {
        "resolution": "raw",
        "series": [
            {"field": "recv_bps", "tag": {"interface": ""}, "points": [[T0_TEXT, 1200.0]]},
            {"field": "recv_bps", "tag": {"interface": "7"}, "points": [[T0_TEXT, 2400.0]]},
        ],
    }


# --- Unusable samples ------------------------------------------------------------

UNUSABLE_VALUES = [
    pytest.param(None, id="null"),
    pytest.param(float("nan"), id="nan"),
    pytest.param(float("inf"), id="positive-infinite"),
    pytest.param(float("-inf"), id="negative-infinite"),
    pytest.param(True, id="bool-true"),
    pytest.param(False, id="bool-false"),
    pytest.param("97.5", id="numeric-string"),
]

UNUSABLE_TIMES = [
    pytest.param("2026-05-04T10:15:30Z", id="iso-string"),
    pytest.param(None, id="null"),
    pytest.param(1778000000, id="epoch-int"),
]


@pytest.mark.parametrize("value", UNUSABLE_VALUES)
async def test_a_record_whose_value_is_no_finite_number_is_dropped(
    store: FakeStore, value: object
) -> None:
    """Null, NaN, infinite, bool and string values are no sample; the usable one survives."""
    store.records = [
        FluxRecord(_cpu_record(moment=T0, value=value)),
        FluxRecord(_cpu_record(moment=T1, value=12.5)),
    ]
    app = _build_app(FakeSession())

    response = await _get(
        app, _metrics_path(), params={"family": "cpu", "from": "-1h"}, headers=_bearer()
    )

    assert response.status_code == 200
    assert response.json() == {
        "resolution": "raw",
        "series": [
            {"field": "usage_idle", "tag": {"cpu": "cpu-total"}, "points": [[T1_TEXT, 12.5]]}
        ],
    }


@pytest.mark.parametrize("moment", UNUSABLE_TIMES)
async def test_a_record_whose_time_is_no_datetime_is_dropped(
    store: FakeStore, moment: object
) -> None:
    """A record that carries no timestamp contributes no point and no series."""
    store.records = [
        FluxRecord(_cpu_record(moment=moment, value=97.5)),
        FluxRecord(_cpu_record(moment=T1, value=12.5)),
    ]
    app = _build_app(FakeSession())

    response = await _get(
        app, _metrics_path(), params={"family": "cpu", "from": "-1h"}, headers=_bearer()
    )

    assert response.status_code == 200
    assert response.json() == {
        "resolution": "raw",
        "series": [
            {"field": "usage_idle", "tag": {"cpu": "cpu-total"}, "points": [[T1_TEXT, 12.5]]}
        ],
    }


async def test_a_naive_timestamp_is_read_as_utc_and_an_offset_is_converted(
    store: FakeStore,
) -> None:
    """Every stored and emitted timestamp is UTC, whatever offset the record arrived in."""
    naive = datetime(2026, 5, 4, 10, 15, 30)
    offset = datetime(2026, 5, 4, 12, 16, 0, tzinfo=PLUS_TWO)
    store.records = [
        FluxRecord(_cpu_record(moment=offset, value=2.5)),
        FluxRecord(_cpu_record(moment=naive, value=97.5)),
    ]
    app = _build_app(FakeSession())

    response = await _get(
        app, _metrics_path(), params={"family": "cpu", "from": "-1h"}, headers=_bearer()
    )

    assert response.status_code == 200
    assert response.json() == {
        "resolution": "raw",
        "series": [
            {
                "field": "usage_idle",
                "tag": {"cpu": "cpu-total"},
                "points": [[T0_TEXT, 97.5], [T1_TEXT, 2.5]],
            }
        ],
    }


async def test_a_window_with_no_usable_record_is_200_with_the_resolution_and_empty_series(
    store: FakeStore,
) -> None:
    """A quiet window answers an empty series beside the resolution, never a null point."""
    store.records = [
        FluxRecord(_cpu_record(moment=T0, value=None)),
        FluxRecord(_cpu_record(moment=T1, value=float("nan"))),
        FluxRecord(_cpu_record(moment="2026-05-04T10:15:30Z", value=97.5)),
        {"_time": T0, "_value": True, "_field": "usage_idle", "host_id": HOST_ID},
        None,
        object(),
    ]
    app = _build_app(FakeSession())

    response = await _get(
        app, _metrics_path(), params={"family": "cpu", "from": "-24h"}, headers=_bearer()
    )

    assert response.status_code == 200
    assert response.json() == {"resolution": "5m", "series": []}


# --- The host lookup -------------------------------------------------------------


async def test_an_unknown_ulid_is_404_not_found_without_reading_the_store(
    store: FakeStore,
) -> None:
    """A well-formed id that names no host is not_found, and the store is never queried."""
    session = FakeSession(host_present=False)
    app = _build_app(session)

    response = await _get(
        app, _metrics_path(UNKNOWN_HOST_ID), params={"family": "cpu"}, headers=_bearer()
    )

    assert response.status_code == 404
    assert response.json() == {
        "error": {"code": "not_found", "message": "host not found", "details": {}}
    }
    assert len(session.executed) == 1
    assert store.queries == []


MALFORMED_IDS = [
    pytest.param("not-a-ulid", id="not-a-ulid"),
    pytest.param("01ARZ3NDEK", id="too-short"),
    pytest.param("01arz3ndektsv4rrffq69g5fav", id="lowercase"),
    pytest.param('01JQ8Z6T9K4M2X5V7B1C3D5E7F" or true or "', id="flux-injection"),
]


@pytest.mark.parametrize("host_id", MALFORMED_IDS)
async def test_a_malformed_host_id_is_422_invalid_host_id_and_issues_no_query(
    store: FakeStore, host_id: str
) -> None:
    """An id that cannot name a host is ``422 invalid_host_id`` before either store is asked.

    ``hosts.id`` is a 26-character uppercase ULID (plan 0.7.2), so a path id of any other
    shape is refused by the shared gate with a fixed message and no echo of the caller's
    text — the same answer a malformed ``host_ids`` selection gives from ``GET /reports/sla``.
    Neither the host lookup nor the time-series store is reached.
    """
    session = FakeSession()
    app = _build_app(session)

    response = await _get(app, _metrics_path(host_id), params={"family": "cpu"}, headers=_bearer())

    assert response.status_code == 422
    assert response.json() == {
        "error": {
            "code": "invalid_host_id",
            "message": "host_id must be a 26-character uppercase ULID",
            "details": {},
        }
    }
    assert host_id not in response.text
    assert session.gets == [(User, USER_ID)]
    assert session.executed == []
    assert store.queries == []


# --- An unreachable store --------------------------------------------------------


async def test_an_unreachable_store_is_503_storage_unavailable_with_no_series(
    store: FakeStore,
) -> None:
    """An outage reads as an outage: 503 storage_unavailable, never 200 with series []."""
    store.error = AppError(
        code=ErrorCode.storage_unavailable,
        message="time-series store unavailable while querying: connection refused",
        status_code=503,
        details={"operation": "query"},
    )
    app = _build_app(FakeSession())

    response = await _get(
        app, _metrics_path(), params={"family": "cpu", "from": "-1h"}, headers=_bearer()
    )

    assert response.status_code == 503
    body = response.json()
    assert body == {
        "error": {
            "code": "storage_unavailable",
            "message": store.error.message,
            "details": {"operation": "query"},
        }
    }
    assert "series" not in body
    assert len(store.queries) == 1


# --- Who may read it -------------------------------------------------------------


@pytest.mark.parametrize("role", ["viewer", "operator", "admin"])
async def test_every_dashboard_role_reaches_the_metrics_read(store: FakeStore, role: str) -> None:
    """The route requires viewer+, so every role in the hierarchy is admitted."""
    store.records = [FluxRecord(_cpu_record())]
    session = FakeSession(role=role)
    app = _build_app(session)

    response = await _get(
        app, _metrics_path(), params={"family": "cpu", "from": "-1h"}, headers=_bearer(role)
    )

    assert response.status_code == 200
    assert response.json() == {
        "resolution": "raw",
        "series": [
            {"field": "usage_idle", "tag": {"cpu": "cpu-total"}, "points": [[T0_TEXT, 97.5]]}
        ],
    }
    assert session.gets == [(User, USER_ID)]


MISSING_BEARER_HEADERS = [
    pytest.param(None, id="no-authorization-header"),
    pytest.param({}, id="empty-headers"),
    pytest.param({"Authorization": "Basic " + "viewer-credential"}, id="another-scheme"),
    pytest.param({"Authorization": "Bearer"}, id="scheme-without-credential"),
    pytest.param({"Authorization": "Bearer    "}, id="empty-credential"),
]


@pytest.mark.parametrize("headers", MISSING_BEARER_HEADERS)
async def test_a_request_without_a_bearer_token_is_refused_401(
    store: FakeStore, headers: dict[str, str] | None
) -> None:
    """The real ``get_current_user`` refuses a caller presenting no bearer access token."""
    session = FakeSession()
    app = _build_app(session)

    response = await _get(
        app,
        _metrics_path(),
        params={"family": "cpu", "from": "-1h"},
        headers=headers,
    )

    assert response.status_code == 401
    assert response.json() == {
        "error": {
            "code": "unauthorized",
            "message": "a bearer access token is required",
            "details": {},
        }
    }
    assert session.gets == []
    assert session.executed == []
    assert store.queries == []
