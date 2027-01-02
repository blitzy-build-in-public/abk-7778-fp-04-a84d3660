"""Integration tests for the fleet aggregate read ``GET /api/v1/hosts/summary``.

QA finding F08: the fleet overview used to issue one ``GET /hosts/{id}`` and one
``GET /hosts/{id}/metrics`` per visible host on every refresh — 46 requests at 23 hosts and
roughly 400 requests and a thousand Flux queries at the 200-host sizing target. The summary
route replaces that fan-out with one request: one SQL statement lists the fleet, and four
fleet-wide store reads answer every host's newest cpu, memory and disk sample plus its CPU
trend, however many hosts the fleet holds.

What is pinned here, against a real PostgreSQL 17 schema built by the Alembic migrations and
the conftest ``FakeInflux`` store double:

* **The response shape and order.** ``{total, hosts: [{host, metrics}]}`` in the fleet list's
  ``name, id`` order, each row carrying the fleet list's own ``HostRead`` and the five metric
  members.
* **``total`` is the fleet's size before the filters.** A label or status filter narrows the
  rows without shrinking ``total``, including when the filter matches nothing — where one
  extra count still answers the fleet's size and no store read is issued at all.
* **A fixed four store reads.** One cpu, one memory, one disk and one trend query answer a
  fleet of one host or five alike, because each query selects the host ids with
  ``contains(value: r.host_id, set: [...])``.
* **The per-host reduction.** ``cpu_percent`` and every trend point are ``100 - usage_idle``,
  the trend is in time order, ``disk_percent`` is the fullest filesystem's newest sample and
  ``collected_at`` the newest of the three families; a host with no sample answers nulls and
  an empty trend; a record with an unparseable time, a non-finite value or no host column is
  dropped.
* **The degraded answer.** A ``storage_unavailable`` read leaves every row's metrics empty and
  the response ``200``; any other store failure propagates, as ``GET /hosts/{id}`` does.
* **The request gates.** A malformed label, an unknown status and an unusable window are
  refused with the uniform envelope; a viewer can read the route and an anonymous call is
  refused.

The clock is pinned through ``routes_hosts._now`` so both windows are fixed instants, and each
scripted store answer is matched on the rendered query's own range line: the newest-sample
reads cover the last ten minutes and the trend covers the caller's window, so no test depends
on the wall clock.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from app.api import routes_hosts
from app.schemas.common import AppError, ErrorCode
from app.services import realtime
from tests.conftest import FakeInflux

pytestmark = pytest.mark.integration

NOW = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)

# The two range lines the four fleet-wide queries carry: the newest-sample reads cover the
# last ten minutes and the trend covers the caller's window.
LATEST_RANGE = "range(start: 2026-05-04T10:05:30Z, stop: 2026-05-04T10:15:30Z)"
TREND_RANGE_ONE_HOUR = "range(start: 2026-05-04T09:15:30Z, stop: 2026-05-04T10:15:30Z)"

# The host row the fleet list returns, so a summary row describes its host identically.
HOST_ROW_KEYS = [
    "id",
    "name",
    "status",
    "last_report_at",
    "report_interval_seconds",
    "clock_offset_ms",
    "agent_version",
    "token_last_four",
    "token_created_at",
    "token_revoked_at",
    "open_alerts",
    "labels",
]
METRIC_KEYS = [
    "collected_at",
    "cpu_percent",
    "mem_percent",
    "disk_percent",
    "cpu_trend",
]

# What a host the store answered nothing for carries: nulls and an empty trend.
EMPTY_METRICS = {
    "collected_at": None,
    "cpu_percent": None,
    "mem_percent": None,
    "disk_percent": None,
    "cpu_trend": [],
}


# ------------------------------------------------------------------- the fleet fixture


@dataclass(frozen=True)
class _Fleet:
    """The three hosts each test reads, by id."""

    alpha: str
    beta: str
    gamma: str


@pytest.fixture
def pinned_now(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin the router's clock so both the newest-sample and the trend windows are fixed."""
    monkeypatch.setattr(routes_hosts, "_now", lambda: NOW)


@pytest.fixture
async def fleet(make_host: Any) -> _Fleet:
    """Three hosts created out of name order, so the order assertion is not input order.

    ``alpha`` carries ``env=prod`` and is ``up``, ``beta`` carries ``env=prod`` and is
    ``down``, and ``gamma`` carries ``env=staging`` and is ``pending``: every filter below
    narrows the fleet without matching all of it.
    """
    gamma, _gamma_token = await make_host(name="gamma", labels={"env": "staging"}, status="pending")
    alpha, _alpha_token = await make_host(name="alpha", labels={"env": "prod"}, status="up")
    beta, _beta_token = await make_host(name="beta", labels={"env": "prod"}, status="down")
    return _Fleet(alpha=alpha.id, beta=beta.id, gamma=gamma.id)


# ------------------------------------------------------------- the InfluxDB store double


@dataclass(frozen=True)
class _Record:
    """One Flux record in the one shape the router reads: a column mapping under ``values``."""

    values: Mapping[str, Any]


class _RaisingStore:
    """A store double whose every read raises the error under test, recording the queries."""

    def __init__(self, error: BaseException) -> None:
        self.error = error
        self.queries: list[str] = []

    async def query(self, flux: str) -> list[Any]:
        self.queries.append(flux)
        raise self.error


def _record(field: str, value: object, moment: object, **columns: str) -> _Record:
    """Return one Flux record with the three standard columns beside its tag columns."""
    return _Record(values={"_time": moment, "_value": value, "_field": field, **columns})


def _latest_substring(family: str) -> str:
    """Return the text only one family's newest-sample query carries.

    The three newest-sample reads share a range and the trend shares the cpu family's
    filter, so the range line plus the measurement name exactly one of the four queries the
    route issues.
    """
    return f'{LATEST_RANGE}\n    |> filter(fn: (r) => r._measurement == "{family}"'


def _host_set(host_ids: Sequence[str]) -> str:
    """Return the ``contains`` predicate a fleet-wide query over ``host_ids`` renders."""
    rendered = ", ".join(f'"{host_id}"' for host_id in host_ids)
    return f"contains(value: r.host_id, set: [{rendered}])"


# ══════════════════════════════════════════════════════════════════════════════
# The aggregate response
# ══════════════════════════════════════════════════════════════════════════════


async def test_summary_answers_the_fleet_with_each_hosts_metrics(
    client: httpx.AsyncClient,
    fleet: _Fleet,
    viewer_headers: dict[str, str],
    fake_influx: FakeInflux,
    pinned_now: None,
) -> None:
    """The 200 shape, the fleet order, and the reduction of the four fleet-wide reads."""
    idle = 37.5
    fake_influx.queue_response(
        _latest_substring("cpu"),
        [_record("usage_idle", idle, NOW, host_id=fleet.alpha, cpu="cpu-total")],
    )
    fake_influx.queue_response(
        _latest_substring("mem"),
        [_record("used_percent", 61.5, NOW - timedelta(seconds=30), host_id=fleet.alpha)],
    )
    fake_influx.queue_response(
        _latest_substring("disk"),
        [
            _record(
                "used_percent",
                71.0,
                NOW - timedelta(seconds=60),
                host_id=fleet.alpha,
                path="/",
            ),
            _record(
                "used_percent",
                82.5,
                NOW - timedelta(seconds=60),
                host_id=fleet.alpha,
                path="/data",
            ),
        ],
    )
    fake_influx.queue_response(
        TREND_RANGE_ONE_HOUR,
        [_record("usage_idle", idle, NOW - timedelta(minutes=45), host_id=fleet.alpha)],
    )

    response = await client.get("/api/v1/hosts/summary?from=-1h", headers=viewer_headers)

    assert response.status_code == 200
    body = response.json()
    assert list(body) == ["total", "hosts"]
    assert body["total"] == 3
    assert [row["host"]["name"] for row in body["hosts"]] == ["alpha", "beta", "gamma"]
    assert all(list(row) == ["host", "metrics"] for row in body["hosts"])
    assert all(list(row["host"]) == HOST_ROW_KEYS for row in body["hosts"])
    assert all(list(row["metrics"]) == METRIC_KEYS for row in body["hosts"])
    assert [row["host"]["labels"] for row in body["hosts"]] == [
        {"env": "prod"},
        {"env": "prod"},
        {"env": "staging"},
    ]

    alpha = body["hosts"][0]["metrics"]
    assert alpha["cpu_percent"] == pytest.approx(100.0 - idle)
    assert alpha["mem_percent"] == pytest.approx(61.5)
    assert alpha["disk_percent"] == pytest.approx(82.5)
    assert datetime.fromisoformat(alpha["collected_at"]) == NOW
    assert len(alpha["cpu_trend"]) == 1
    assert datetime.fromisoformat(alpha["cpu_trend"][0][0]) == NOW - timedelta(minutes=45)
    assert alpha["cpu_trend"][0][1] == pytest.approx(100.0 - idle)

    # A host the store answered nothing for carries nulls and an empty trend.
    assert [row["metrics"] for row in body["hosts"][1:]] == [EMPTY_METRICS, EMPTY_METRICS]


async def test_summary_cpu_trend_complements_usage_idle_in_time_order(
    client: httpx.AsyncClient,
    fleet: _Fleet,
    viewer_headers: dict[str, str],
    fake_influx: FakeInflux,
    pinned_now: None,
) -> None:
    """The trend arrives interleaved across hosts, is reordered by time and drops bad rows."""
    first = NOW - timedelta(minutes=45)
    second = NOW - timedelta(minutes=15)
    fake_influx.queue_response(
        TREND_RANGE_ONE_HOUR,
        [
            _record("usage_idle", 60.0, second, host_id=fleet.alpha),
            _record("usage_idle", 80.0, first, host_id=fleet.alpha),
            _record("usage_idle", 50.0, NOW - timedelta(minutes=30), host_id=fleet.beta),
            # Dropped: a value JSON cannot carry, a time that is not an instant, and a
            # record whose host column is absent, so it names no row.
            _record("usage_idle", float("nan"), NOW - timedelta(minutes=5), host_id=fleet.alpha),
            _record("usage_idle", 20.0, "not-a-timestamp", host_id=fleet.alpha),
            _record("usage_idle", 10.0, NOW - timedelta(minutes=10)),
        ],
    )

    response = await client.get("/api/v1/hosts/summary?from=-1h", headers=viewer_headers)

    assert response.status_code == 200
    hosts = response.json()["hosts"]
    alpha = hosts[0]["metrics"]["cpu_trend"]
    beta = hosts[1]["metrics"]["cpu_trend"]
    assert [datetime.fromisoformat(point[0]) for point in alpha] == [first, second]
    assert [point[1] for point in alpha] == [pytest.approx(20.0), pytest.approx(40.0)]
    assert [point[1] for point in beta] == [pytest.approx(50.0)]
    assert hosts[2]["metrics"] == EMPTY_METRICS


async def test_summary_disk_percent_is_the_fullest_filesystems_newest_sample(
    client: httpx.AsyncClient,
    fleet: _Fleet,
    viewer_headers: dict[str, str],
    fake_influx: FakeInflux,
    pinned_now: None,
) -> None:
    """Each mount's newest sample is taken first, then the fullest mount wins."""
    fake_influx.queue_response(
        _latest_substring("cpu"),
        [_record("usage_idle", 20.0, NOW - timedelta(seconds=90), host_id=fleet.alpha)],
    )
    fake_influx.queue_response(
        _latest_substring("mem"),
        [_record("used_percent", 50.0, NOW - timedelta(seconds=30), host_id=fleet.alpha)],
    )
    fake_influx.queue_response(
        _latest_substring("disk"),
        [
            _record(
                "used_percent", 65.0, NOW - timedelta(minutes=5), host_id=fleet.alpha, path="/"
            ),
            _record(
                "used_percent",
                71.0,
                NOW - timedelta(seconds=60),
                host_id=fleet.alpha,
                path="/",
            ),
            _record(
                "used_percent",
                82.5,
                NOW - timedelta(seconds=120),
                host_id=fleet.alpha,
                path="/data",
            ),
        ],
    )

    response = await client.get("/api/v1/hosts/summary?from=-1h", headers=viewer_headers)

    assert response.status_code == 200
    metrics = response.json()["hosts"][0]["metrics"]
    assert metrics["disk_percent"] == pytest.approx(82.5)
    assert metrics["cpu_percent"] == pytest.approx(80.0)
    assert metrics["mem_percent"] == pytest.approx(50.0)
    # The newest sample across the three latest families is the memory one.
    assert datetime.fromisoformat(metrics["collected_at"]) == NOW - timedelta(seconds=30)


# ══════════════════════════════════════════════════════════════════════════════
# Filters and the fleet total
# ══════════════════════════════════════════════════════════════════════════════


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        pytest.param("label=env%3Dprod", ["alpha", "beta"], id="label"),
        pytest.param("status=up", ["alpha"], id="status"),
        pytest.param("label=env%3Dprod&status=down", ["beta"], id="label-and-status"),
    ],
)
async def test_a_filter_narrows_the_rows_but_not_the_fleet_total(
    client: httpx.AsyncClient,
    fleet: _Fleet,
    viewer_headers: dict[str, str],
    pinned_now: None,
    query: str,
    expected: list[str],
) -> None:
    """``total`` is the fleet's size before the label and status filters narrow the rows."""
    response = await client.get(f"/api/v1/hosts/summary?{query}", headers=viewer_headers)

    assert response.status_code == 200
    body = response.json()
    assert [row["host"]["name"] for row in body["hosts"]] == expected
    assert body["total"] == 3


async def test_a_filter_matching_nothing_still_answers_the_fleet_total(
    client: httpx.AsyncClient,
    fleet: _Fleet,
    viewer_headers: dict[str, str],
    fake_influx: FakeInflux,
    pinned_now: None,
) -> None:
    """An empty filtered fleet reads the fleet size and issues no store read at all."""
    response = await client.get("/api/v1/hosts/summary?label=env%3Dnope", headers=viewer_headers)

    assert response.status_code == 200
    assert response.json() == {"total": 3, "hosts": []}
    assert fake_influx.queries == []


# ══════════════════════════════════════════════════════════════════════════════
# The fixed store-read budget
# ══════════════════════════════════════════════════════════════════════════════


@pytest.mark.parametrize(
    "host_count",
    [pytest.param(1, id="one"), pytest.param(3, id="three"), pytest.param(5, id="five")],
)
async def test_the_store_read_count_does_not_grow_with_the_fleet(
    client: httpx.AsyncClient,
    make_host: Any,
    viewer_headers: dict[str, str],
    fake_influx: FakeInflux,
    pinned_now: None,
    host_count: int,
) -> None:
    """Four fleet-wide queries answer a fleet of one host or five hosts alike."""
    host_ids: list[str] = []
    for index in range(host_count):
        created, _token = await make_host(name=f"node-{index:02d}")
        host_ids.append(created.id)

    response = await client.get("/api/v1/hosts/summary?from=-1h", headers=viewer_headers)

    assert response.status_code == 200
    assert response.json()["total"] == host_count
    queries = fake_influx.queries
    assert len(queries) == 4
    for query in queries:
        assert _host_set(host_ids) in query
    assert sum('_measurement == "cpu"' in query for query in queries) == 2
    assert sum('_measurement == "mem"' in query for query in queries) == 1
    assert sum('_measurement == "disk"' in query for query in queries) == 1
    assert len([query for query in queries if TREND_RANGE_ONE_HOUR in query]) == 1
    assert len([query for query in queries if LATEST_RANGE in query]) == 3


# ══════════════════════════════════════════════════════════════════════════════
# Store failures
# ══════════════════════════════════════════════════════════════════════════════


async def test_summary_degrades_to_empty_metrics_when_the_store_is_unavailable(
    client: httpx.AsyncClient,
    fleet: _Fleet,
    viewer_headers: dict[str, str],
    fake_influx: FakeInflux,
    pinned_now: None,
) -> None:
    """A ``storage_unavailable`` read leaves every row's metrics empty and answers ``200``."""
    fake_influx.fail()

    response = await client.get("/api/v1/hosts/summary?from=-1h", headers=viewer_headers)

    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 3
    assert [row["host"]["name"] for row in body["hosts"]] == ["alpha", "beta", "gamma"]
    assert [row["metrics"] for row in body["hosts"]] == [EMPTY_METRICS] * 3
    assert len(fake_influx.queries) == 4


async def test_summary_surfaces_a_store_error_that_is_not_storage_unavailable(
    client: httpx.AsyncClient,
    fleet: _Fleet,
    viewer_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    pinned_now: None,
) -> None:
    """Any other ``AppError`` from the store reaches the caller with its own status and code."""
    store = _RaisingStore(
        AppError(
            code=ErrorCode.internal_error,
            message="unexpected store defect",
            status_code=500,
        )
    )
    monkeypatch.setattr(routes_hosts, "get_influx", lambda: store)

    response = await client.get("/api/v1/hosts/summary?from=-1h", headers=viewer_headers)

    assert response.status_code == 500
    assert response.json()["error"]["code"] == "internal_error"
    assert len(store.queries) == 4


async def test_summary_reraises_a_store_failure_that_is_not_an_app_error(
    client: httpx.AsyncClient,
    fleet: _Fleet,
    viewer_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    pinned_now: None,
) -> None:
    """A failure that is not an ``AppError`` propagates rather than answering empty metrics."""
    store = _RaisingStore(RuntimeError("store client exploded"))
    monkeypatch.setattr(routes_hosts, "get_influx", lambda: store)

    with pytest.raises(RuntimeError, match="store client exploded"):
        await client.get("/api/v1/hosts/summary?from=-1h", headers=viewer_headers)

    assert len(store.queries) == 4


# ══════════════════════════════════════════════════════════════════════════════
# Request gates
# ══════════════════════════════════════════════════════════════════════════════


@pytest.mark.parametrize(
    ("query", "code"),
    [
        pytest.param("label=prod", "validation_error", id="label-without-equals"),
        pytest.param("label=%3Dprod", "validation_error", id="label-without-key"),
        pytest.param("status=unknown", "validation_error", id="unknown-status"),
        pytest.param("from=not-a-timestamp", "invalid_range", id="unparseable-from"),
        pytest.param("to=yesterday", "invalid_range", id="unparseable-to"),
        pytest.param("from=-0m", "invalid_range", id="zero-look-back"),
        pytest.param("from=-900d", "invalid_range", id="window-wider-than-retention"),
        pytest.param("from=-1h&to=2020-01-01T00:00:00Z", "invalid_range", id="inverted-window"),
    ],
)
async def test_summary_refuses_an_unusable_filter_or_window(
    client: httpx.AsyncClient,
    fleet: _Fleet,
    viewer_headers: dict[str, str],
    fake_influx: FakeInflux,
    pinned_now: None,
    query: str,
    code: str,
) -> None:
    """A malformed filter or window answers the uniform envelope and reads no store."""
    response = await client.get(f"/api/v1/hosts/summary?{query}", headers=viewer_headers)

    assert response.status_code == 422
    assert response.json()["error"]["code"] == code
    assert fake_influx.queries == []


async def test_summary_is_readable_by_a_viewer_and_refuses_an_anonymous_call(
    client: httpx.AsyncClient,
    fleet: _Fleet,
    viewer_headers: dict[str, str],
    pinned_now: None,
) -> None:
    """The fleet overview's read is viewer+, and an unauthenticated call is ``401``."""
    anonymous = await client.get("/api/v1/hosts/summary")

    assert anonymous.status_code == 401
    assert anonymous.json()["error"]["code"] == "unauthorized"

    readable = await client.get("/api/v1/hosts/summary", headers=viewer_headers)

    assert readable.status_code == 200
    assert readable.json()["total"] == 3


async def test_summary_marks_every_returned_host_known_to_the_hub(
    client: httpx.AsyncClient,
    fleet: _Fleet,
    viewer_headers: dict[str, str],
    pinned_now: None,
) -> None:
    """Every host the summary returns may be subscribed to on the dashboard stream."""
    topics = [f"host:{host_id}" for host_id in (fleet.alpha, fleet.beta, fleet.gamma)]
    realtime.reset_hub()
    try:
        assert realtime.hub.unknown_host_ids(topics) == [
            fleet.alpha,
            fleet.beta,
            fleet.gamma,
        ]

        response = await client.get("/api/v1/hosts/summary", headers=viewer_headers)

        assert response.status_code == 200
        assert realtime.hub.unknown_host_ids(topics) == []
    finally:
        realtime.reset_hub()
