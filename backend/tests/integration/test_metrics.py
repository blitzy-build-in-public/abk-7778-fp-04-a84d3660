"""Integration tests for ``GET /api/v1/hosts/{id}/metrics``: the chart read path.

The route answers one metric family of one host over a window the caller names, and this
module proves the whole of that read against the real application: the real FastAPI app
from ``app.main.create_app``, the real ``app.api.routes_metrics`` router, the real
``app.influx.queries`` Flux builders and the real PostgreSQL schema built by the migrations.
Only the time-series store is replaced, and it is replaced at its boundary — ``fake_influx``
installs a double at ``app.influx.client.get_influx``, a network peer rather than the layer
under test, so the Flux text the route builds is *recorded* and asserted instead of executed.

What this module pins, and which plan item each pin serves:

* **The response shape (plan 0.7.3).** ``{resolution, series: [{field, tag, points}]}`` for
  each of ``cpu``, ``mem``, ``disk`` and ``net``, where every point is a two-element
  ``[ts, value]`` array — never an object — dwarfed by nothing: the timestamps are the
  samples the store answered with, the values the numbers it reported.
* **The cardinality model (plan 0.4.4) as the dashboard's contract.** A series echoes the
  family's own tag columns and nothing else — ``{"cpu": "cpu-total"}`` on cpu, ``device``,
  ``path`` and ``fstype`` on disk with one series per filesystem, ``interface`` on net with
  one series per interface, ``{}`` on mem — and ``host_id`` never appears in ``tag``. The
  tag keys are asserted exactly, so a tag added to a family breaks this suite before it
  reaches a chart legend.
* **The resolution rule applied server-side (plan 0.4.4).** A window of at most six hours
  reads the raw bucket and reports ``raw``; at most 30 days reports ``5m``; anything wider
  reports ``1h``. Each boundary is exercised from both sides, and each case asserts the
  bucket *named by the recorded Flux* as well as the echoed ``resolution``, because an echo
  that disagreed with the bucket would be a lie told in a response body. No resolution
  carries ``aggregateWindow``: each bucket already holds one point per interval or window,
  so the stored points are returned as stored and only the bucket differs between them.
* **No client-supplied step or bucket (plan 0.7.3).** The route declares ``family``, ``from``
  and ``to`` and nothing else, so ``step``, ``bucket``, ``resolution``, ``interval`` and
  ``window`` in the query string change neither the body nor the query: no caller can pull
  30 days of 30-second samples by asking for them.
* **The window contract (plan 0.7.2, 0.7.3).** An inverted or empty window and a window
  wider than the hourly bucket's 730-day retention answer ``422 invalid_range``; a stop in
  the future is clamped to the server's own now rather than refused.
* **A store outage is an outage, never an empty chart (plan 0.3.3, 0.7.5).** With the store
  failing, the route answers ``503`` with ``error.code == "storage_unavailable"`` and a body
  that carries no ``series`` member at all. ``series: []`` beside a resolution means "the
  host reported nothing in this window", which is a different claim, and the one test that
  asserts it is the one where the store answered.
* **Who may read it (plan 0.7.3).** Every authenticated role reads a chart; a request with
  no bearer token is ``401 unauthorized``; a well-formed host id that names no host is
  ``404 not_found``; and a malformed host id is ``422 invalid_host_id`` with a fixed message
  that never echoes the rejected text — one validation semantic on path and query alike
  (plan 0.7.2). Neither refusal issues a store query.

**Determinism (plan 0.14.2).** Every window is anchored at the injected ``clock``: the
``now`` fixture below reads the fixed instant that fixture holds (2026-05-04T10:15:30Z), so
no test computes an expectation from the wall clock and no test sleeps. There is one
deliberate exception and it is documented at the test that makes it: the route passes no
``now`` to ``parse_window``/``choose_resolution``, so its reference instant is the process
clock, which is the only clock a stop can be "in the future" of.

**The fakes and the harness.** ``client`` is the shared ASGI client from
``tests/conftest.py`` (lifespan entered, background loops suppressed), ``make_host``
creates a real ``hosts`` row with a real agent token, ``viewer_headers`` and
``auth_headers`` mint real access tokens, and ``fake_influx`` is the store boundary double
installed at ``app.influx.client.get_influx``. Nothing here patches a router body, a service
function, a schema validator or the Flux builders, and no InfluxDB, SMTP server or Slack
receiver is needed: the read path being proved never reaches one.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Awaitable, Callable, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import quote

import httpx
import pytest

from app import settings as settings_module
from app.influx.queries import (
    FIVE_MINUTES_MAX_WINDOW,
    MAX_WINDOW,
    RAW_MAX_WINDOW,
)
from app.settings import _REDACTED_LOGGER_NAMES
from tests.conftest import Clock, FakeInflux

pytestmark = pytest.mark.integration

# The bucket each resolution reads, as the pinned test environment names them
# (``FLEETVIEW_INFLUX_BUCKET_RAW``/``_5M``/``_1H`` in ``tests/conftest.py``). A chart read
# names one of these three in its Flux and echoes the matching resolution, so the two are
# asserted against this one mapping: a bucket renamed in the environment and not here fails
# loudly instead of passing either half of the agreement.
RAW_BUCKET = "fleetview_raw"
FIVE_MINUTE_BUCKET = "fleetview_5m"
HOURLY_BUCKET = "fleetview_1h"
BUCKET_BY_RESOLUTION: dict[str, str] = {
    "raw": RAW_BUCKET,
    "5m": FIVE_MINUTE_BUCKET,
    "1h": HOURLY_BUCKET,
}

# The metric families the agent reports and the route answers (plan 0.4.2), in the spelling
# both the agent and the dashboard use. "cpu_total" and "network" are not aliases.
FAMILIES: tuple[str, ...] = ("cpu", "mem", "disk", "net")

# Family spellings that name no metric the agent reports; each must be refused as a
# validation error rather than answered with an empty series.
UNREPORTED_FAMILIES: tuple[str, ...] = ("gpu", "network", "cpu_total", "CPU")

# The three dashboard roles (plan 0.7.2), lowest first; every one of them may read a chart.
READERS: tuple[str, ...] = ("viewer", "operator", "admin")

# A canonical 26-character ULID that names no host row: the ``hosts.id`` shape, and the id
# every "there is no host here" case uses.
UNKNOWN_HOST_ID = "01BX5ZZKBKACTAV9WEVGEMMVRZ"

# A host id shaped like a Flux filter breakout — the id a caller would send to try to end the
# string literal the query renders and append its own predicate. It is refused before any
# query is built, so nothing of it reaches the store; the test asserts the recorded query
# list is untouched.
INJECTION_HOST_ID = '01ARZ3NDEKTSV4RRFFQ69G5FAV" or r.host_id != "'

# The bucket a rendered query reads: ``from(bucket: "fleetview_raw")``.
_BUCKET_PATTERN = re.compile(r'from\(bucket: "(?P<bucket>[^"]+)"\)')

# The window a rendered query ranges over. Flux time literals are unquoted in ``range``, so
# the two bounds are everything between the parentheses that follows ``range(``.
_RANGE_PATTERN = re.compile(r"range\(start: (?P<start>[^,]+), stop: (?P<stop>[^)]+)\)")


@pytest.fixture
def now(clock: Clock) -> datetime:
    """The instant every window in this module is measured from.

    ``tests/conftest.py`` publishes the injected clock as ``clock``; this module reads the
    instant it holds as ``now`` so a window is written ``now - timedelta(...)``, and so no
    test reaches for the wall clock. The value is the fixed instant the fixture starts at
    (2026-05-04T10:15:30Z), whole seconds exactly as Flux renders both bounds.
    """
    return clock.now


@pytest.fixture(autouse=True)
def _restore_logging_state() -> Iterator[None]:
    """Put the process-global logging state the application lifespan changes back.

    The ``client`` fixture enters the lifespan, and that startup calls
    ``app.main.configure_logging`` — which adds a handler to the root logger and may raise
    its level — and ``app.settings.install_log_redaction``, which replaces the log-record
    factory and attaches a filter to every logger and handler named in
    ``_REDACTED_LOGGER_NAMES``. All of that outlives the test that caused it: the factory
    and the filters stay installed for whichever module runs next. Each test therefore
    snapshots the factory, its delegate and the handlers, filters, level and propagation
    of every logger the installer touches, and restores them afterwards — the same
    arrangement ``tests/unit/test_settings_redaction.py`` uses for the same reason.
    ``tests/conftest.py``'s ``reset_singletons`` also puts the interpreter's own record
    factory back around every test; what this fixture adds is the rest of what the lifespan
    changed — the root handler it installed, the root level it raised and the filters on the
    named loggers and their handlers.

    Autouse, so it is in place before the lifespan starts rather than after the first
    request has already configured logging.
    """
    factory = logging.getLogRecordFactory()
    delegate = settings_module._record_factory_delegate
    loggers = {name: logging.getLogger(name) for name in _REDACTED_LOGGER_NAMES}
    snapshot = {
        name: (list(logger.handlers), list(logger.filters), logger.level, logger.propagate)
        for name, logger in loggers.items()
    }
    # The handlers themselves are shared objects — pytest's own capture handler among them —
    # so their filter lists are restored beside the loggers that hold them.
    handler_filters = [
        (handler, list(handler.filters))
        for handlers, _filters, _level, _propagate in snapshot.values()
        for handler in handlers
    ]
    yield
    logging.setLogRecordFactory(factory)
    settings_module._record_factory_delegate = delegate
    for handler, filters in handler_filters:
        handler.filters = filters
    for name, (handlers, filters, level, propagate) in snapshot.items():
        logger = logging.getLogger(name)
        logger.handlers = handlers
        logger.filters = filters
        logger.setLevel(level)
        logger.propagate = propagate


# --------------------------------------------------------------------------- harness


def _iso(moment: datetime) -> str:
    """Render a UTC instant as the ISO-8601 text a client sends in ``from`` or ``to``."""
    return moment.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _metrics_url(host_id: str, family: str, *, start: datetime, stop: datetime) -> str:
    """Return the chart-read path for one family and one explicit window."""
    return f"/api/v1/hosts/{host_id}/metrics?family={family}&from={_iso(start)}&to={_iso(stop)}"


def _sample(
    host_id: str,
    moment: datetime,
    field: str,
    value: float,
    **tags: str,
) -> dict[str, Any]:
    """Return one store record in the shape a Flux read answers with.

    A plain dict rather than a ``FluxRecord``: ``app.api.routes_metrics`` reads a record's
    columns from ``.values`` or from a mapping, so a mapping reaches the grouping code by
    the same path the client's own record does. ``_time`` is a datetime because that is what
    the store hands over; a string timestamp is not a sample and the route drops it.
    """
    return {"_time": moment, "_value": value, "_field": field, "host_id": host_id, **tags}


def _only_query(fake_influx: FakeInflux) -> str:
    """Return the one Flux query the request issued, failing when it issued another."""
    assert len(fake_influx.queries) == 1, (
        f"a chart read issues one store query; recorded {len(fake_influx.queries)}"
    )
    return fake_influx.queries[0]


def _bucket_of(flux: str) -> str:
    """Return the bucket a rendered query reads."""
    match = _BUCKET_PATTERN.search(flux)
    assert match is not None, f"the rendered query names no bucket: {flux!r}"
    return match.group("bucket")


def _window_of(flux: str) -> tuple[str, str]:
    """Return the ``start`` and ``stop`` literals a rendered query ranges over."""
    match = _RANGE_PATTERN.search(flux)
    assert match is not None, f"the rendered query has no range: {flux!r}"
    return match.group("start"), match.group("stop")


def _assert_points_are_pairs(points: list[Any]) -> None:
    """Assert every point is a ``[ts, value]`` array: an ISO-8601 UTC string and a number.

    The pair shape is the dashboard's contract (plan 0.7.3): ``points: [[ts, value]]``. A
    point emitted as an object would type as neither, and a non-finite or boolean value
    would be a number no browser can chart, so both are refused here rather than trusted.
    """
    assert isinstance(points, list), f"points must be a list, not {type(points).__name__}"
    assert points, "a scripted series carries at least one point"
    for point in points:
        assert isinstance(point, list), f"a point is a [ts, value] array, not {point!r}"
        assert len(point) == 2, f"a point carries a timestamp and a value: {point!r}"
        moment, value = point
        assert isinstance(moment, str) and moment.endswith("Z"), f"point timestamp: {point!r}"
        assert datetime.fromisoformat(moment).tzinfo is not None, f"point timestamp: {point!r}"
        assert isinstance(value, (int, float)) and not isinstance(value, bool), (
            f"point value must be a number: {point!r}"
        )


def _assert_error_envelope(response: httpx.Response, status: int, code: str) -> dict[str, Any]:
    """Assert the uniform error envelope at ``status`` and return its ``error`` object.

    The envelope is the whole body (plan 0.7.3): a failing chart read carries ``error`` and
    nothing else, so a ``series`` member — empty or otherwise — beside an error is a
    violation in itself rather than a tolerated extra. That is asserted here once so every
    failure case in this module gets it.
    """
    assert response.status_code == status, (
        f"expected {status}, answered {response.status_code}: {response.text}"
    )
    body = response.json()
    assert set(body) == {"error"}, f"a failing read carries the envelope alone: {body!r}"
    assert "series" not in body, f"an error response must carry no series: {body!r}"
    error = body["error"]
    assert set(error) == {"code", "message", "details"}, f"error members: {error!r}"
    assert error["code"] == code, f"expected error.code {code!r}, answered {error['code']!r}"
    assert isinstance(error["message"], str) and error["message"], f"error message: {error!r}"
    assert isinstance(error["details"], dict), f"error details: {error!r}"
    return error


def _chart(
    response: httpx.Response,
) -> tuple[str, list[dict[str, Any]]]:
    """Assert the chart-read shape and return its ``resolution`` and ``series`` list.

    Every successful read answers exactly ``{resolution, series}`` with a resolution out of
    the closed set (plan 0.7.3), whatever family it served.
    """
    assert response.status_code == 200, response.text
    body = response.json()
    assert set(body) == {"resolution", "series"}, f"chart-read members: {body!r}"
    assert body["resolution"] in BUCKET_BY_RESOLUTION, f"resolution: {body['resolution']!r}"
    assert isinstance(body["series"], list), f"series must be a list: {body['series']!r}"
    for series in body["series"]:
        assert set(series) == {"field", "tag", "points"}, f"series members: {series!r}"
        assert isinstance(series["field"], str) and series["field"], f"series field: {series!r}"
        assert isinstance(series["tag"], dict), f"series tag: {series!r}"
        assert all(
            isinstance(name, str) and isinstance(value, str)
            for name, value in series["tag"].items()
        ), f"a tag maps a tag name to the value the host reported: {series!r}"
        _assert_points_are_pairs(series["points"])
    return body["resolution"], body["series"]


# ------------------------------------------------------------------ the shape per family
#
# One test per family, so a failure names the family. Each seeds the records the store would
# answer with, reads a one-hour window ending at ``now`` (inside the raw bucket) and asserts
# the response *and* the Flux the route built for it: the dashboard's contract and the
# cardinality model of plan 0.4.4 are the same assertions read from two sides.


async def test_cpu_series_carry_the_aggregate_tag_with_one_series_per_field(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Callable[..., Any],
    fake_influx: FakeInflux,
    now: datetime,
) -> None:
    """A cpu read groups by field as well as tag: five fields share one ``cpu-total`` tag.

    The report carries several fields under the single aggregate tag, and merging them would
    draw two different measurements as one line, so each field is its own series with the
    same ``{"cpu": "cpu-total"}`` tag. ``host_id`` and ``_field`` are not in ``tag``, and the
    per-core filter is part of the query: a chart never receives a per-core series.
    """
    host, _token = await make_host(name="web-1")
    first = now - timedelta(seconds=30)
    fake_influx.queue_response(
        '_measurement == "cpu"',
        [
            _sample(host.id, first, "usage_idle", 44.9, cpu="cpu-total"),
            _sample(host.id, now, "usage_idle", 46.1, cpu="cpu-total"),
            _sample(host.id, first, "usage_user", 41.2, cpu="cpu-total"),
        ],
    )

    response = await client.get(
        _metrics_url(host.id, "cpu", start=now - timedelta(hours=1), stop=now),
        headers=viewer_headers,
    )

    resolution, series = _chart(response)
    assert resolution == "raw"
    assert [item["field"] for item in series] == ["usage_idle", "usage_user"]
    idle, user = series
    assert idle["tag"] == {"cpu": "cpu-total"}
    assert user["tag"] == {"cpu": "cpu-total"}
    assert idle["points"] == [[_iso(first), 44.9], [_iso(now), 46.1]]
    assert user["points"] == [[_iso(first), 41.2]]

    flux = _only_query(fake_influx)
    assert _bucket_of(flux) == RAW_BUCKET
    assert 'r._measurement == "cpu"' in flux
    assert f'r.host_id == "{host.id}"' in flux
    assert 'r.cpu == "cpu-total"' in flux
    assert "aggregateWindow" not in flux


async def test_mem_series_is_one_whole_host_series_carrying_no_tag(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Callable[..., Any],
    fake_influx: FakeInflux,
    now: datetime,
) -> None:
    """Memory is one whole-host series, so its ``tag`` is ``{}`` and its query keeps no tag."""
    host, _token = await make_host(name="web-1")
    first = now - timedelta(seconds=30)
    fake_influx.queue_response(
        '_measurement == "mem"',
        [
            _sample(host.id, first, "used_percent", 63.4),
            _sample(host.id, now, "used_percent", 95.2),
        ],
    )

    response = await client.get(
        _metrics_url(host.id, "mem", start=now - timedelta(hours=1), stop=now),
        headers=viewer_headers,
    )

    resolution, series = _chart(response)
    assert resolution == "raw"
    assert series == [
        {
            "field": "used_percent",
            "tag": {},
            "points": [[_iso(first), 63.4], [_iso(now), 95.2]],
        }
    ]

    flux = _only_query(fake_influx)
    assert 'r._measurement == "mem"' in flux
    assert 'keep(columns: ["_time", "_value", "_field", "host_id"])' in flux


async def test_disk_series_carry_device_path_and_fstype_with_one_series_per_filesystem(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Callable[..., Any],
    fake_influx: FakeInflux,
    now: datetime,
) -> None:
    """Each filesystem is its own series, identified by all three of its tag columns.

    The store answer is handed over unsorted so the ordering the route imposes is exercised:
    series by field then tag value, points by time. A disk read over a host with two mounts
    answers two series, never one merged line.
    """
    host, _token = await make_host(name="web-1")
    root = _sample(host.id, now, "used_percent", 71.8, device="/dev/vda1", path="/", fstype="ext4")
    data = _sample(
        host.id, now, "used_percent", 12.5, device="/dev/vdb1", path="/data", fstype="xfs"
    )
    fake_influx.queue_response('_measurement == "disk"', [data, root])

    response = await client.get(
        _metrics_url(host.id, "disk", start=now - timedelta(hours=1), stop=now),
        headers=viewer_headers,
    )

    resolution, series = _chart(response)
    assert resolution == "raw"
    assert [item["tag"] for item in series] == [
        {"device": "/dev/vda1", "path": "/", "fstype": "ext4"},
        {"device": "/dev/vdb1", "path": "/data", "fstype": "xfs"},
    ]
    for item in series:
        assert set(item["tag"]) == {"device", "path", "fstype"}
        assert item["field"] == "used_percent"
    assert series[0]["points"] == [[_iso(now), 71.8]]
    assert series[1]["points"] == [[_iso(now), 12.5]]

    flux = _only_query(fake_influx)
    assert (
        'keep(columns: ["_time", "_value", "_field", "host_id", "device", "path", "fstype"])'
        in flux
    )


async def test_net_series_carry_the_interface_tag_with_one_series_per_interface(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Callable[..., Any],
    fake_influx: FakeInflux,
    now: datetime,
) -> None:
    """Each interface is its own series: a rate is per device, so it is never summed."""
    host, _token = await make_host(name="web-1")
    fake_influx.queue_response(
        '_measurement == "net"',
        [
            _sample(host.id, now, "recv_bps", 923_004.2, interface="eth1"),
            _sample(host.id, now, "recv_bps", 1_827_341.5, interface="eth0"),
        ],
    )

    response = await client.get(
        _metrics_url(host.id, "net", start=now - timedelta(hours=1), stop=now),
        headers=viewer_headers,
    )

    resolution, series = _chart(response)
    assert resolution == "raw"
    assert [item["tag"] for item in series] == [
        {"interface": "eth0"},
        {"interface": "eth1"},
    ]
    assert [item["field"] for item in series] == ["recv_bps", "recv_bps"]
    assert series[0]["points"] == [[_iso(now), 1_827_341.5]]
    assert series[1]["points"] == [[_iso(now), 923_004.2]]

    flux = _only_query(fake_influx)
    assert 'keep(columns: ["_time", "_value", "_field", "host_id", "interface"])' in flux


@pytest.mark.parametrize("family", FAMILIES)
async def test_a_window_the_host_did_not_report_in_answers_an_empty_series(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Callable[..., Any],
    family: str,
    now: datetime,
) -> None:
    """No samples is ``200`` with ``series: []`` beside the resolution, never an error.

    This is the legitimate empty answer (plan 0.7.5): the host reported nothing in this
    window, and the chart says so. The store answered — that is what makes it different from
    the outage case below, which is an error envelope with no ``series`` member at all.
    """
    host, _token = await make_host(name="web-1")

    response = await client.get(
        _metrics_url(host.id, family, start=now - timedelta(hours=1), stop=now),
        headers=viewer_headers,
    )

    resolution, series = _chart(response)
    assert resolution == "raw"
    assert series == []


@pytest.mark.parametrize("family", UNREPORTED_FAMILIES)
async def test_a_family_the_agent_does_not_report_is_refused_as_a_validation_error(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Callable[..., Any],
    fake_influx: FakeInflux,
    family: str,
) -> None:
    """``?family=gpu`` is ``422 validation_error``, not a ``500`` and not an empty series.

    The route declares ``family`` as the closed set the agent reports, so the refusal comes
    from the request contract before the handler runs: the store is never queried and the
    body is the uniform envelope naming the rejected field.
    """
    host, _token = await make_host(name="web-1")

    response = await client.get(
        f"/api/v1/hosts/{host.id}/metrics?family={family}&from=-1h",
        headers=viewer_headers,
    )

    error = _assert_error_envelope(response, 422, "validation_error")
    assert "family" in error["details"]["fields"]
    assert fake_influx.queries == []


async def test_a_host_that_does_not_exist_is_not_found_and_queries_nothing(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    fake_influx: FakeInflux,
    now: datetime,
) -> None:
    """A well-formed id that names no host is ``404 not_found``, never an empty series."""
    response = await client.get(
        _metrics_url(UNKNOWN_HOST_ID, "cpu", start=now - timedelta(hours=1), stop=now),
        headers=viewer_headers,
    )

    _assert_error_envelope(response, 404, "not_found")
    assert fake_influx.queries == []


async def test_a_malformed_host_id_is_refused_before_any_query_is_built(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Callable[..., Any],
    fake_influx: FakeInflux,
    now: datetime,
) -> None:
    """An id shaped like a Flux filter breakout is ``422 invalid_host_id`` and builds no query.

    Flux has no bind parameters, so a rendered query interpolates its host id. The id is
    gated by :func:`app.schemas.common.validated_host_id` before the row lookup, and this is
    the assertion that the refusal happens *before* the builder runs: the recorded query list
    stays empty, so no fragment of the caller's text can be found in a store query. The
    malformed id answers the same ``422 invalid_host_id`` a malformed ``host_ids`` selection
    gives, with the fixed message and no echo. A real host exists in the schema, so the
    refusal can only have come from the shape of the id.
    """
    await make_host(name="web-1")
    escaped = quote(INJECTION_HOST_ID, safe="")

    response = await client.get(
        f"/api/v1/hosts/{escaped}/metrics?family=cpu&from=-1h",
        headers=viewer_headers,
    )

    error = _assert_error_envelope(response, 422, "invalid_host_id")
    assert error == {
        "code": "invalid_host_id",
        "message": "host_id must be a 26-character uppercase ULID",
        "details": {},
    }
    assert INJECTION_HOST_ID not in response.text
    assert fake_influx.queries == []


async def test_the_recorded_query_filters_the_requested_host_and_no_other(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Callable[..., Any],
    fake_influx: FakeInflux,
    now: datetime,
) -> None:
    """The query reads one host: its own id is the only host filter it carries.

    Two hosts exist in the schema, so this asserts both directions — the requested id is in
    the rendered query and the other host's id is not.
    """
    wanted, _token = await make_host(name="web-1")
    other, _token = await make_host(name="web-2")

    response = await client.get(
        _metrics_url(wanted.id, "cpu", start=now - timedelta(hours=1), stop=now),
        headers=viewer_headers,
    )

    resolution, series = _chart(response)
    assert resolution == "raw"
    assert series == []
    flux = _only_query(fake_influx)
    assert f'r.host_id == "{wanted.id}"' in flux
    assert other.id not in flux


@pytest.mark.parametrize("role", READERS)
async def test_every_authenticated_role_may_read_a_chart(
    client: httpx.AsyncClient,
    auth_headers: Callable[..., Awaitable[dict[str, str]]],
    make_host: Callable[..., Any],
    role: str,
    now: datetime,
) -> None:
    """Viewer, operator and admin all reach the chart read; the plan gates it at viewer."""
    host, _token = await make_host(name="web-1")

    response = await client.get(
        _metrics_url(host.id, "cpu", start=now - timedelta(hours=1), stop=now),
        headers=await auth_headers(role),
    )

    resolution, series = _chart(response)
    assert resolution == "raw"
    assert series == []


async def test_an_unauthenticated_read_is_401_and_queries_nothing(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    fake_influx: FakeInflux,
    now: datetime,
) -> None:
    """No bearer token is ``401 unauthorized``, refused before the host lookup or the store."""
    host, _token = await make_host(name="web-1")

    response = await client.get(
        _metrics_url(host.id, "cpu", start=now - timedelta(hours=1), stop=now),
    )

    _assert_error_envelope(response, 401, "unauthorized")
    assert fake_influx.queries == []


# ------------------------------------------------------- the resolution rule, server-side
#
# Plan 0.4.4 is a rule about a request, not a preference a client states: the width of the
# window picks the bucket, the route echoes the pick, and the query it renders reads that
# bucket. Each case below therefore asserts both halves — the echoed ``resolution`` and the
# bucket named by the recorded Flux — because an echo that disagreed with the bucket would
# be a lie told in the response body. The lower bucket owns each boundary: exactly six hours
# is raw, six hours and a second is the five-minute rollup, exactly 30 days is five-minute
# and 30 days and a second is hourly.


@pytest.mark.parametrize(
    ("width", "resolution"),
    [
        pytest.param(RAW_MAX_WINDOW, "raw", id="exactly-six-hours-reads-raw"),
        pytest.param(
            RAW_MAX_WINDOW + timedelta(seconds=1),
            "5m",
            id="six-hours-and-a-second-reads-5m",
        ),
        pytest.param(FIVE_MINUTES_MAX_WINDOW, "5m", id="exactly-thirty-days-reads-5m"),
        pytest.param(
            FIVE_MINUTES_MAX_WINDOW + timedelta(seconds=1),
            "1h",
            id="thirty-days-and-a-second-reads-1h",
        ),
    ],
)
async def test_window_width_chooses_the_bucket_the_server_echoes(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Callable[..., Any],
    fake_influx: FakeInflux,
    now: datetime,
    width: timedelta,
    resolution: str,
) -> None:
    """The window's width picks the bucket, and the echo and the query agree on it."""
    host, _token = await make_host(name="web-1")

    response = await client.get(
        _metrics_url(host.id, "cpu", start=now - width, stop=now),
        headers=viewer_headers,
    )

    echoed, _series = _chart(response)
    assert echoed == resolution

    flux = _only_query(fake_influx)
    bucket = _bucket_of(flux)
    assert bucket == BUCKET_BY_RESOLUTION[resolution]
    assert bucket == BUCKET_BY_RESOLUTION[echoed], (
        f"the response echoes {echoed!r} but the query read {bucket!r}: {flux!r}"
    )
    for other in set(BUCKET_BY_RESOLUTION.values()) - {bucket}:
        assert other not in flux, f"a read names {bucket} alone: {flux!r}"

    # No resolution re-aggregates: the raw bucket holds one point per report and each rollup
    # bucket one already-aggregated point per window, so re-windowing would relabel them.
    assert "aggregateWindow" not in flux, f"no chart read aggregates its bucket: {flux!r}"

    # The window the query ranges over is the window the caller named, whole seconds because
    # every boundary above is whole seconds exactly.
    start_text, stop_text = _window_of(flux)
    assert start_text == _iso(now - width)
    assert stop_text == _iso(now)


async def test_a_relative_look_back_is_the_window_the_dashboard_asks_for(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Callable[..., Any],
    fake_influx: FakeInflux,
) -> None:
    """``?from=-1h`` with no ``to`` is the dashboard's call, and it reads one hour of raw.

    The relative form is resolved against the server's clock, so the assertions are about the
    shape of the window rather than about an instant: a one-hour look-back renders a range one
    hour wide (to within the second that rounding the two bounds can add) and is answered from
    the raw bucket, the resolution the width rule gives it.
    """
    host, _token = await make_host(name="web-1")

    response = await client.get(
        f"/api/v1/hosts/{host.id}/metrics?family=cpu&from=-1h",
        headers=viewer_headers,
    )

    resolution, series = _chart(response)
    assert resolution == "raw"
    assert series == []

    flux = _only_query(fake_influx)
    assert _bucket_of(flux) == RAW_BUCKET
    start_text, stop_text = _window_of(flux)
    width = datetime.fromisoformat(stop_text) - datetime.fromisoformat(start_text)
    assert timedelta(hours=1) <= width <= timedelta(hours=1, seconds=1), (
        f"a -1h look-back renders a one-hour range, not {width}: {flux!r}"
    )


async def test_a_client_supplied_step_bucket_or_resolution_changes_nothing(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Callable[..., Any],
    fake_influx: FakeInflux,
    now: datetime,
) -> None:
    """``step``, ``bucket``, ``resolution``, ``interval`` and ``window`` are all discarded.

    The route declares ``family``, ``from`` and ``to`` and nothing else, so a caller naming a
    step gets the same body and the same store query as one that does not: the server, not
    the request, decides the resolution (plan 0.7.3).
    """
    host, _token = await make_host(name="web-1")
    start = now - timedelta(hours=1)
    records = [_sample(host.id, now, "usage_idle", 44.9, cpu="cpu-total")]
    fake_influx.queue_response('_measurement == "cpu"', records)
    fake_influx.queue_response('_measurement == "cpu"', records)

    plain = await client.get(
        _metrics_url(host.id, "cpu", start=start, stop=now),
        headers=viewer_headers,
    )
    handled = await client.get(
        _metrics_url(host.id, "cpu", start=start, stop=now)
        + "&step=60s&bucket=5m&resolution=1h&interval=1h&window=6h"
        + f"&bucket_name={FIVE_MINUTE_BUCKET}",
        headers=viewer_headers,
    )

    plain_resolution, plain_series = _chart(plain)
    handled_resolution, handled_series = _chart(handled)
    assert plain_resolution == handled_resolution == "raw"
    assert handled_series == plain_series
    assert handled_series[0]["points"] == [[_iso(now), 44.9]]

    assert len(fake_influx.queries) == 2, "one store query per request"
    assert fake_influx.queries[0] == fake_influx.queries[1]
    assert _bucket_of(fake_influx.queries[1]) == RAW_BUCKET


async def test_a_client_supplied_step_cannot_pull_raw_samples_over_a_long_window(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Callable[..., Any],
    fake_influx: FakeInflux,
    now: datetime,
) -> None:
    """A week of samples asked for at a 30-second step is still answered from the rollup.

    This is the reason the step is not a request parameter: a client that could name one
    could pull a week of 30-second samples in a single read. The request below asks for
    precisely that and is answered from the five-minute bucket.
    """
    host, _token = await make_host(name="web-1")

    response = await client.get(
        _metrics_url(host.id, "cpu", start=now - timedelta(days=7), stop=now)
        + f"&step=30s&bucket={RAW_BUCKET}&resolution=raw",
        headers=viewer_headers,
    )

    echoed, series = _chart(response)
    assert echoed == "5m"
    assert series == []
    flux = _only_query(fake_influx)
    assert _bucket_of(flux) == FIVE_MINUTE_BUCKET
    assert RAW_BUCKET not in flux


# ------------------------------------------------------ range validation and store outage
#
# "The request was impossible" and "the host reported nothing" are different answers, and the
# dashboard renders them as different states (plan 0.7.5). A window the store cannot answer is
# refused as ``invalid_range`` before any query is built; a window whose stop is in the future
# is clamped rather than refused; and an unreachable store is a ``503`` envelope with no
# ``series`` member at all.


@pytest.mark.parametrize(
    ("start_back", "stop_back"),
    [
        pytest.param(timedelta(hours=1), timedelta(hours=2), id="from-after-to"),
        pytest.param(timedelta(hours=1), timedelta(hours=1), id="from-equal-to-to"),
    ],
)
async def test_an_inverted_or_empty_window_is_refused_as_invalid_range(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Callable[..., Any],
    fake_influx: FakeInflux,
    now: datetime,
    start_back: timedelta,
    stop_back: timedelta,
) -> None:
    """A window that ends at or before it starts never reaches the store."""
    host, _token = await make_host(name="web-1")

    response = await client.get(
        _metrics_url(host.id, "cpu", start=now - start_back, stop=now - stop_back),
        headers=viewer_headers,
    )

    _assert_error_envelope(response, 422, "invalid_range")
    assert fake_influx.queries == []


async def test_a_window_wider_than_the_hourly_retention_is_refused(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Callable[..., Any],
    fake_influx: FakeInflux,
    now: datetime,
) -> None:
    """A window past the 730-day hourly retention is ``invalid_range``, not a silent clamp.

    The hourly bucket is the longest retention the store has, so a wider request cannot be
    answered honestly; quietly truncating it would draw a chart that claims to cover a range
    it does not.
    """
    host, _token = await make_host(name="web-1")

    response = await client.get(
        _metrics_url(
            host.id,
            "cpu",
            start=now - MAX_WINDOW - timedelta(seconds=1),
            stop=now,
        ),
        headers=viewer_headers,
    )

    error = _assert_error_envelope(response, 422, "invalid_range")
    assert error["details"]["max_days"] == MAX_WINDOW.days
    assert fake_influx.queries == []


async def test_a_relative_look_back_past_the_retention_is_refused(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Callable[..., Any],
    fake_influx: FakeInflux,
) -> None:
    """``?from=-800d`` is refused by the parser, naming the parameter it rejected."""
    host, _token = await make_host(name="web-1")

    response = await client.get(
        f"/api/v1/hosts/{host.id}/metrics?family=cpu&from=-800d",
        headers=viewer_headers,
    )

    error = _assert_error_envelope(response, 422, "invalid_range")
    assert error["details"]["parameter"] == "from"
    assert error["details"]["max_days"] == MAX_WINDOW.days
    assert fake_influx.queries == []


async def test_a_stop_in_the_future_is_clamped_to_the_servers_own_now(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Callable[..., Any],
    fake_influx: FakeInflux,
) -> None:
    """A stop past the server's now narrows the window to ``now`` instead of erroring.

    The clamp is what ``choose_resolution`` applies to the width it measures: a client asking
    for "until tomorrow" cannot stretch its window into a coarser bucket. The assertion is
    therefore on the bucket the answer is served from — the window below is five days wide
    unclamped, which would read the five-minute rollup, and an hour wide clamped, which reads
    raw samples — and never on a fixed instant, so the test does not depend on when it runs.
    The range the query renders is another matter: it ends at the bound the caller named, and
    the bucket holds nothing beyond the present, so that bound adds no sample to the answer.

    This is the one test in this module that reads the process clock, and it must: the route
    passes no ``now`` to the functions it calls, so "in the future" is only expressible
    against the clock the server itself reads.
    """
    host, _token = await make_host(name="web-1")
    before = datetime.now(tz=UTC)

    response = await client.get(
        _metrics_url(
            host.id,
            "cpu",
            start=before - timedelta(hours=1),
            stop=before + timedelta(days=5),
        ),
        headers=viewer_headers,
    )

    resolution, series = _chart(response)
    assert resolution == "raw", (
        "five days of window would have read the five-minute rollup; the server clamps the "
        "width to its own now before choosing"
    )
    assert series == []

    flux = _only_query(fake_influx)
    assert _bucket_of(flux) == RAW_BUCKET
    for absent in (FIVE_MINUTE_BUCKET, HOURLY_BUCKET):
        assert absent not in flux, f"a clamped window reads one bucket: {flux!r}"
    assert "aggregateWindow" not in flux, f"a raw read is never windowed: {flux!r}"


async def test_a_store_outage_answers_503_and_never_an_empty_series(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Callable[..., Any],
    fake_influx: FakeInflux,
    now: datetime,
) -> None:
    """With the store failing the read is ``503 storage_unavailable`` and carries no ``series``.

    An empty ``series: []`` in a ``200`` would read as a quiet host, which is the failure this
    test exists to prevent (plan 0.3.3, 0.7.5). The same request answers ``200`` with an
    empty series once the store recovers, so the two answers are visibly different shapes.
    """
    host, _token = await make_host(name="web-1")
    url = _metrics_url(host.id, "cpu", start=now - timedelta(hours=1), stop=now)
    fake_influx.fail()

    failed = await client.get(url, headers=viewer_headers)

    _assert_error_envelope(failed, 503, "storage_unavailable")
    assert len(fake_influx.queries) == 1, "the route reached the store and reported the failure"

    fake_influx.recover()
    recovered = await client.get(url, headers=viewer_headers)
    resolution, series = _chart(recovered)
    assert resolution == "raw"
    assert series == []


async def test_a_store_outage_degrades_charts_and_leaves_the_host_list_answering(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Callable[..., Any],
    fake_influx: FakeInflux,
    now: datetime,
) -> None:
    """An unreachable time-series store costs the charts, not the whole control plane.

    The fleet list is answered from PostgreSQL alone, so an operator can still see which
    hosts exist and which are down while every chart explains the outage instead.
    """
    host, _token = await make_host(name="web-1")
    fake_influx.fail()

    chart = await client.get(
        _metrics_url(host.id, "cpu", start=now - timedelta(hours=1), stop=now),
        headers=viewer_headers,
    )

    _assert_error_envelope(chart, 503, "storage_unavailable")
    fleet = await client.get("/api/v1/hosts", headers=viewer_headers)
    assert fleet.status_code == 200, fleet.text
    listed = fleet.json()
    assert [row["id"] for row in listed] == [host.id]
