"""Unit tests for the fleet-wide Flux builders in ``app.influx.fleet_queries``.

``app/influx/fleet_queries.py`` renders the four fleet-wide queries the fleet overview's
aggregate read issues: the newest cpu, memory and disk sample of every host in view, and one
CPU trend over the caller's window. Issued one host at a time those four reads cost four
store reads per host; the builders collapse them into four queries for the whole fleet, which
is what QA finding F08 asked for. What the suite pins, and why each pin matters:

* **One query answers every host.** Each builder narrows to the selected hosts with
  ``contains(value: r.host_id, set: [...])`` and keeps ``host_id``, so every record names the
  host it belongs to and the query count is flat as the fleet grows.
* **One bucket rule, no literal, no aggregate.** The trend builder reads the bucket
  :func:`app.influx.queries.bucket_for` names for the resolution it is handed and aggregates
  nothing at any resolution — the rule :func:`app.influx.queries.metric_query` keeps for a chart
  read: the raw bucket already holds one point per report interval and each rollup bucket holds
  one already-aggregated point per window, so a rollup read returns its stored points as stored
  (plan 0.4.4). The module spells no bucket name of its own and no ``usage_total`` field, because
  bucket names are configuration and utilisation is derived (plan 0.4.7).
* **Only validated host ids are interpolated.** Flux has no bind parameters, so each id is
  checked against the shared ULID type before it reaches the query text; a tag value a host
  reports travels as a kept column and never as query text. An empty host set is refused
  rather than rendered as a filter no record can match.
* **The rendered pipelines, byte for byte.** The expected strings are literals rather than
  rebuilt from the module's own constants, so a template change fails here instead of
  agreeing with itself.

The module is pure, so no test here touches a store: the bucket mapping is patched on
``app.settings``, the clock is a fixed instant and the host ids are ULID literals.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest

import app.influx.fleet_queries as fleet_module
from app.influx.fleet_queries import fleet_latest_query, fleet_trend_query
from app.influx.queries import Resolution
from app.schemas.common import AppError, ErrorCode

NOW = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
OTHER_HOST_ID = "01BX5ZZKBKACTAV9WEVGEMMVRZ"

# The bucket mapping a deployment configures through FLEETVIEW_INFLUX_BUCKET_*.
BUCKETS = {"raw": "site_raw", "5m": "site_5m", "1h": "site_1h"}
RENAMED_BUCKETS = {"raw": "ops_raw", "5m": "ops_5m", "1h": "ops_1h"}

# The three newest-sample windows the route reads: the last ten minutes, ending now.
LATEST_START = NOW - timedelta(minutes=10)

# The Flux expression a hostile host id would smuggle in if it were interpolated unchecked.
INJECTION_HOST_ID = '01JQ8Z6T9K4M2X5V7B1C3D5E7F" or true or "'

BAD_HOST_IDS = [
    pytest.param(INJECTION_HOST_ID, id="flux-injection"),
    pytest.param("01ARZ3NDEK", id="too-short"),
    pytest.param("01arz3ndektsv4rrffq69g5fav", id="lowercase"),
    pytest.param("", id="empty"),
]

# Families a caller could name that the closed table does not hold.
UNKNOWN_FAMILIES = [
    pytest.param("net", id="net"),
    pytest.param("cpu-total", id="tag-value"),
    pytest.param("CPU", id="uppercase"),
    pytest.param("", id="empty"),
]

# Resolutions outside the three buckets. A caller cannot reach these through the API, but a
# direct caller must be refused rather than answered with a bucket lookup failure.
UNKNOWN_RESOLUTIONS = [
    pytest.param("30s", id="thirty-seconds"),
    pytest.param("1d", id="one-day"),
    pytest.param("", id="empty"),
]

# The two newest-sample pipelines over LATEST_START .. NOW, byte for byte. Each spells the
# filter with the host set inline, the standard columns plus host_id kept, and the closing
# sort, so a change to the template fails here rather than agreeing with itself.
CPU_LATEST_QUERY = (
    'from(bucket: "site_raw")\n'
    "    |> range(start: 2026-03-01T09:50:00Z, stop: 2026-03-01T10:00:00Z)\n"
    '    |> filter(fn: (r) => r._measurement == "cpu" and r._field == "usage_idle" '
    'and r.cpu == "cpu-total" and '
    f'contains(value: r.host_id, set: ["{HOST_ID}"]))\n'
    '    |> keep(columns: ["_time", "_value", "_field", "host_id"])\n'
    '    |> sort(columns: ["_time"])'
)
MEM_LATEST_QUERY = (
    'from(bucket: "site_raw")\n'
    "    |> range(start: 2026-03-01T09:50:00Z, stop: 2026-03-01T10:00:00Z)\n"
    '    |> filter(fn: (r) => r._measurement == "mem" and r._field == "used_percent" '
    f'and contains(value: r.host_id, set: ["{HOST_ID}"]))\n'
    '    |> keep(columns: ["_time", "_value", "_field", "host_id"])\n'
    '    |> sort(columns: ["_time"])'
)
DISK_LATEST_QUERY = (
    'from(bucket: "site_raw")\n'
    "    |> range(start: 2026-03-01T09:50:00Z, stop: 2026-03-01T10:00:00Z)\n"
    '    |> filter(fn: (r) => r._measurement == "disk" and r._field == "used_percent" '
    f'and contains(value: r.host_id, set: ["{HOST_ID}"]))\n'
    '    |> keep(columns: ["_time", "_value", "_field", "host_id", "path"])\n'
    '    |> sort(columns: ["_time"])'
)

# The three trend pipelines over three windows that choose each bucket: one hour, one day,
# forty-five days. None of them aggregates: each bucket already holds the points the read
# wants, and an aggregateWindow over them would relabel each to the next window's stop.
TREND_RAW_QUERY = (
    'from(bucket: "site_raw")\n'
    "    |> range(start: 2026-03-01T09:00:00Z, stop: 2026-03-01T10:00:00Z)\n"
    '    |> filter(fn: (r) => r._measurement == "cpu" and r._field == "usage_idle" '
    'and r.cpu == "cpu-total" and '
    f'contains(value: r.host_id, set: ["{HOST_ID}"]))\n'
    '    |> keep(columns: ["_time", "_value", "_field", "host_id"])\n'
    '    |> sort(columns: ["_time"])'
)
TREND_FIVE_MINUTES_QUERY = (
    'from(bucket: "site_5m")\n'
    "    |> range(start: 2026-02-28T10:00:00Z, stop: 2026-03-01T10:00:00Z)\n"
    '    |> filter(fn: (r) => r._measurement == "cpu" and r._field == "usage_idle" '
    'and r.cpu == "cpu-total" and '
    f'contains(value: r.host_id, set: ["{HOST_ID}"]))\n'
    '    |> keep(columns: ["_time", "_value", "_field", "host_id"])\n'
    '    |> sort(columns: ["_time"])'
)
TREND_ONE_HOUR_QUERY = (
    'from(bucket: "site_1h")\n'
    "    |> range(start: 2026-01-15T10:00:00Z, stop: 2026-03-01T10:00:00Z)\n"
    '    |> filter(fn: (r) => r._measurement == "cpu" and r._field == "usage_idle" '
    'and r.cpu == "cpu-total" and '
    f'contains(value: r.host_id, set: ["{HOST_ID}"]))\n'
    '    |> keep(columns: ["_time", "_value", "_field", "host_id"])\n'
    '    |> sort(columns: ["_time"])'
)

# Bucket names a deployment configures, which no rendered query may spell as a literal.
BUCKET_LITERALS = ("fleetview_raw", "fleetview_5m", "fleetview_1h")


def _patch_buckets(monkeypatch: pytest.MonkeyPatch, buckets: dict[str, str]) -> None:
    """Point ``bucket_for`` at a fixed bucket mapping without building ``Settings``.

    ``bucket_for`` imports ``get_settings`` inside its own body, so replacing the provider
    on ``app.settings`` takes effect at the call and no ``FLEETVIEW_*`` value is needed.
    """
    monkeypatch.setattr(
        "app.settings.get_settings",
        lambda: SimpleNamespace(influx_buckets=buckets),
    )


def _render_all(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Render one query from each builder, family and resolution over valid windows."""
    _patch_buckets(monkeypatch, BUCKETS)
    rendered = [
        fleet_latest_query(family, [HOST_ID], LATEST_START, NOW)
        for family in ("cpu", "mem", "disk")
    ]
    rendered.extend(
        fleet_trend_query([HOST_ID], NOW - width, NOW, resolution)
        for resolution, width in (
            (Resolution.raw, timedelta(hours=1)),
            (Resolution.five_minutes, timedelta(days=1)),
            (Resolution.one_hour, timedelta(days=45)),
        )
    )
    return rendered


# ------------------------------------------------------------ fleet_latest_query


@pytest.mark.parametrize(
    ("family", "expected"),
    [
        pytest.param("cpu", CPU_LATEST_QUERY, id="cpu"),
        pytest.param("mem", MEM_LATEST_QUERY, id="mem"),
        pytest.param("disk", DISK_LATEST_QUERY, id="disk"),
    ],
)
def test_fleet_latest_query_renders_each_family_byte_for_byte(
    monkeypatch: pytest.MonkeyPatch, family: str, expected: str
) -> None:
    """Each family's newest-sample pipeline in stage order, over the raw bucket."""
    _patch_buckets(monkeypatch, BUCKETS)

    rendered = fleet_latest_query(family, [HOST_ID], LATEST_START, NOW)

    assert rendered == expected
    assert rendered.splitlines()[0] == f'from(bucket: "{BUCKETS["raw"]}")'
    assert "aggregateWindow" not in rendered
    assert f'contains(value: r.host_id, set: ["{HOST_ID}"])' in rendered
    positions = [
        rendered.index(f'r._measurement == "{family}"'),
        rendered.index("contains(value: r.host_id"),
        rendered.index("keep(columns:"),
        rendered.index('sort(columns: ["_time"])'),
    ]
    assert positions == sorted(positions)


def test_fleet_latest_query_narrows_only_cpu_to_the_cpu_total_tag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The cpu aggregate filter stays on cpu; mem and disk filter on their own series only."""
    _patch_buckets(monkeypatch, BUCKETS)

    cpu = fleet_latest_query("cpu", [HOST_ID], LATEST_START, NOW)
    mem = fleet_latest_query("mem", [HOST_ID], LATEST_START, NOW)
    disk = fleet_latest_query("disk", [HOST_ID], LATEST_START, NOW)

    assert 'r.cpu == "cpu-total"' in cpu
    assert 'r.cpu == "cpu-total"' not in mem
    assert 'r.cpu == "cpu-total"' not in disk
    # Only disk groups by path: the summary takes the fullest filesystem's newest sample.
    assert '"path"' in disk
    assert '"path"' not in cpu
    assert '"path"' not in mem


def test_fleet_latest_query_follows_the_configured_bucket_names(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The newest samples always read the configured raw bucket, whatever it is named."""
    _patch_buckets(monkeypatch, RENAMED_BUCKETS)

    for family in ("cpu", "mem", "disk"):
        rendered = fleet_latest_query(family, [HOST_ID], LATEST_START, NOW)
        assert rendered.splitlines()[0] == f'from(bucket: "{RENAMED_BUCKETS["raw"]}")'


def test_fleet_latest_query_answers_several_hosts_with_one_query(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A host set is one query: one filter, one kept host column, each id quoted once."""
    _patch_buckets(monkeypatch, BUCKETS)

    rendered = fleet_latest_query("cpu", [HOST_ID, OTHER_HOST_ID], LATEST_START, NOW)

    assert f'contains(value: r.host_id, set: ["{HOST_ID}", "{OTHER_HOST_ID}"])' in rendered
    assert rendered.count("contains(value: r.host_id") == 1
    assert rendered.count("filter(fn: (r) =>") == 1
    assert rendered.count(HOST_ID) == 1
    assert rendered.count(OTHER_HOST_ID) == 1
    assert rendered.splitlines()[-1] == '    |> sort(columns: ["_time"])'


# -------------------------------------------------------------- fleet_trend_query


@pytest.mark.parametrize(
    ("resolution", "width", "expected", "bucket_key"),
    [
        pytest.param(
            Resolution.raw,
            timedelta(hours=1),
            TREND_RAW_QUERY,
            "raw",
            id="raw",
        ),
        pytest.param(
            Resolution.five_minutes,
            timedelta(days=1),
            TREND_FIVE_MINUTES_QUERY,
            "5m",
            id="five-minutes",
        ),
        pytest.param(
            Resolution.one_hour,
            timedelta(days=45),
            TREND_ONE_HOUR_QUERY,
            "1h",
            id="one-hour",
        ),
    ],
)
def test_fleet_trend_query_renders_each_resolution_byte_for_byte(
    monkeypatch: pytest.MonkeyPatch,
    resolution: Resolution,
    width: timedelta,
    expected: str,
    bucket_key: str,
) -> None:
    """The trend pipeline carries no aggregate at any resolution, byte for byte."""
    _patch_buckets(monkeypatch, BUCKETS)

    rendered = fleet_trend_query([HOST_ID], NOW - width, NOW, resolution)

    assert rendered == expected
    assert rendered.splitlines()[0] == f'from(bucket: "{BUCKETS[bucket_key]}")'
    assert "aggregateWindow" not in rendered
    assert "fn: mean" not in rendered
    positions = [
        rendered.index("range(start:"),
        rendered.index('r._measurement == "cpu"'),
        rendered.index("contains(value: r.host_id"),
        rendered.index("keep(columns:"),
        rendered.index('sort(columns: ["_time"])'),
    ]
    assert positions == sorted(positions)


def test_fleet_trend_query_follows_the_configured_bucket_names(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each resolution reads the bucket settings names for that rollup."""
    _patch_buckets(monkeypatch, RENAMED_BUCKETS)

    for resolution, width in (
        (Resolution.raw, timedelta(hours=1)),
        (Resolution.five_minutes, timedelta(days=1)),
        (Resolution.one_hour, timedelta(days=45)),
    ):
        rendered = fleet_trend_query([HOST_ID], NOW - width, NOW, resolution)
        expected = RENAMED_BUCKETS[resolution.value]
        assert rendered.splitlines()[0] == f'from(bucket: "{expected}")'


def test_fleet_trend_query_reads_the_cpu_total_series_and_keeps_the_host_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The trend is the cpu-total usage_idle series, one query for every host in the set."""
    _patch_buckets(monkeypatch, BUCKETS)

    rendered = fleet_trend_query(
        [HOST_ID, OTHER_HOST_ID], NOW - timedelta(hours=1), NOW, Resolution.raw
    )

    assert 'r._measurement == "cpu"' in rendered
    assert 'r._field == "usage_idle"' in rendered
    assert 'r.cpu == "cpu-total"' in rendered
    assert "usage_total" not in rendered
    assert f'contains(value: r.host_id, set: ["{HOST_ID}", "{OTHER_HOST_ID}"])' in rendered
    assert 'keep(columns: ["_time", "_value", "_field", "host_id"])' in rendered
    assert rendered.count(HOST_ID) == 1
    assert rendered.count(OTHER_HOST_ID) == 1


@pytest.mark.parametrize(
    ("start", "stop", "range_line"),
    [
        pytest.param(
            datetime(2026, 3, 1, 9, 0, 0, 500_000, tzinfo=UTC),
            datetime(2026, 3, 1, 10, 0, 0, 900_000, tzinfo=UTC),
            "    |> range(start: 2026-03-01T09:00:00Z, stop: 2026-03-01T10:00:01Z)",
            id="sub-second-bounds",
        ),
        pytest.param(
            datetime(2026, 3, 1, 9, 0, tzinfo=UTC).replace(tzinfo=None),
            datetime(2026, 3, 1, 10, 0, tzinfo=UTC).replace(tzinfo=None),
            "    |> range(start: 2026-03-01T09:00:00Z, stop: 2026-03-01T10:00:00Z)",
            id="naive-read-as-utc",
        ),
        pytest.param(
            datetime(2026, 3, 1, 12, 0, tzinfo=timezone(timedelta(hours=2))),
            datetime(2026, 3, 1, 11, 0, tzinfo=UTC),
            "    |> range(start: 2026-03-01T10:00:00Z, stop: 2026-03-01T11:00:00Z)",
            id="offset-converted-to-utc",
        ),
    ],
)
def test_both_builders_render_the_window_as_rfc3339_utc_bounds(
    monkeypatch: pytest.MonkeyPatch, start: datetime, stop: datetime, range_line: str
) -> None:
    """The start is floored, the stop rounded up, and both reach Flux in UTC."""
    _patch_buckets(monkeypatch, BUCKETS)

    latest = fleet_latest_query("cpu", [HOST_ID], start, stop)
    trend = fleet_trend_query([HOST_ID], start, stop, Resolution.raw)

    for rendered in (latest, trend):
        assert range_line in rendered.splitlines()


# ══════════════════════════════════════════════════════════════════════════════
# Refusals
# ══════════════════════════════════════════════════════════════════════════════


def test_both_builders_refuse_an_empty_host_set(monkeypatch: pytest.MonkeyPatch) -> None:
    """A query over no host would read as "every host has no samples"."""
    _patch_buckets(monkeypatch, BUCKETS)
    start = NOW - timedelta(hours=1)

    with pytest.raises(AppError) as latest_error:
        fleet_latest_query("cpu", [], start, NOW)
    with pytest.raises(AppError) as trend_error:
        fleet_trend_query([], start, NOW, Resolution.raw)

    for error in (latest_error.value, trend_error.value):
        assert error.code is ErrorCode.validation_error
        assert error.status_code == 422
        assert "at least one host id is required" in error.message


@pytest.mark.parametrize("host_id", BAD_HOST_IDS)
def test_a_non_ulid_host_id_is_refused_by_both_builders(host_id: str) -> None:
    """The one interpolated value is a ULID or nothing renders, and it is never echoed."""
    start = NOW - timedelta(hours=1)

    with pytest.raises(AppError) as latest_error:
        fleet_latest_query("cpu", [host_id], start, NOW)
    with pytest.raises(AppError) as trend_error:
        fleet_trend_query([host_id], start, NOW, Resolution.raw)

    for error in (latest_error.value, trend_error.value):
        assert error.code is ErrorCode.invalid_host_id
        assert error.status_code == 422
        assert error.details == {}
        assert error.message == "host_id must be a 26-character uppercase ULID"
        if host_id:
            assert host_id not in error.message


@pytest.mark.parametrize("host_id", BAD_HOST_IDS)
def test_a_non_ulid_id_beside_a_valid_one_is_refused(host_id: str) -> None:
    """Every id in the set is validated, not only the first."""
    start = NOW - timedelta(hours=1)

    with pytest.raises(AppError) as latest_error:
        fleet_latest_query("disk", [HOST_ID, host_id], start, NOW)
    with pytest.raises(AppError) as trend_error:
        fleet_trend_query([HOST_ID, host_id], start, NOW, Resolution.raw)

    for error in (latest_error.value, trend_error.value):
        assert error.code is ErrorCode.invalid_host_id
        assert error.status_code == 422
        if host_id:
            assert host_id not in error.message


@pytest.mark.parametrize("family", UNKNOWN_FAMILIES)
def test_fleet_latest_query_refuses_a_family_outside_the_closed_set(
    monkeypatch: pytest.MonkeyPatch, family: str
) -> None:
    """A caller cannot name a measurement, a field or a tag value through ``family``."""
    _patch_buckets(monkeypatch, BUCKETS)

    with pytest.raises(AppError) as excinfo:
        fleet_latest_query(family, [HOST_ID], LATEST_START, NOW)

    error = excinfo.value
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 422
    assert error.details == {"allowed": ["cpu", "disk", "mem"]}


@pytest.mark.parametrize("resolution", UNKNOWN_RESOLUTIONS)
def test_fleet_trend_query_refuses_a_resolution_outside_the_three_buckets(
    monkeypatch: pytest.MonkeyPatch, resolution: str
) -> None:
    """No step outside raw, 5m and 1h reaches a bucket lookup."""
    _patch_buckets(monkeypatch, BUCKETS)

    with pytest.raises(AppError) as excinfo:
        fleet_trend_query([HOST_ID], NOW - timedelta(hours=1), NOW, cast(Resolution, resolution))

    error = excinfo.value
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 422
    assert error.details == {"allowed": ["raw", "5m", "1h"]}


@pytest.mark.parametrize(
    ("start", "stop"),
    [
        pytest.param(NOW - timedelta(days=7), NOW - timedelta(days=7), id="empty"),
        pytest.param(NOW - timedelta(days=7), NOW - timedelta(days=8), id="inverted"),
        pytest.param(NOW - timedelta(days=731), NOW, id="wider-than-730-days"),
    ],
)
def test_both_builders_refuse_an_empty_inverted_or_too_wide_window(
    monkeypatch: pytest.MonkeyPatch, start: datetime, stop: datetime
) -> None:
    """A window the store cannot answer is refused rather than rendered."""
    _patch_buckets(monkeypatch, BUCKETS)

    with pytest.raises(AppError) as latest_error:
        fleet_latest_query("cpu", [HOST_ID], start, stop)
    with pytest.raises(AppError) as trend_error:
        fleet_trend_query([HOST_ID], start, stop, Resolution.raw)

    for error in (latest_error.value, trend_error.value):
        assert error.code is ErrorCode.invalid_range
        assert error.status_code == 422


# ══════════════════════════════════════════════════════════════════════════════
# Rendered text and module source
# ══════════════════════════════════════════════════════════════════════════════


def test_every_rendered_query_keeps_one_host_id_set_and_closed_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each rendered pipeline is closed text, with no injected predicate or unbalanced quote."""
    for query in _render_all(monkeypatch):
        assert query.count('"') % 2 == 0
        assert "or true" not in query
        assert "true" not in query
        assert query.count(HOST_ID) == 1
        assert f'"{HOST_ID}"' in query
        assert query.splitlines()[0].startswith("from(bucket: ")
        assert query.splitlines()[-1] == '    |> sort(columns: ["_time"])'
        assert query.count("contains(value: r.host_id") == 1


def test_no_rendered_query_names_a_bucket_literal_or_a_derived_field(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bucket names come from configuration and utilisation is derived, never stored."""
    for query in _render_all(monkeypatch):
        for forbidden in (*BUCKET_LITERALS, "usage_total"):
            assert forbidden not in query, forbidden


def test_the_module_source_spells_no_bucket_name_or_derived_field() -> None:
    """The module holds no bucket name literal and no ``usage_total`` field."""
    source = Path(fleet_module.__file__).read_text(encoding="utf-8")

    for forbidden in (*BUCKET_LITERALS, "usage_total"):
        assert forbidden not in source, forbidden

    # Positive controls: the file read is the module under test and what it does spell.
    assert "__all__" in source
    assert "bucket_for" in source
    assert '"usage_idle"' in source
    assert '"cpu-total"' in source


def test_no_fleet_read_aggregates_its_bucket_at_any_resolution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every fleet read returns its bucket's stored points as stored, at any resolution.

    The raw bucket holds one point per report interval and each rollup bucket one already
    aggregated, start-labelled point per window, so an ``aggregateWindow`` stage would
    re-window points that already lie on the epoch grid and relabel each to the next
    window's stop — the rule ``metric_query`` keeps for a chart read.
    """
    rendered = _render_all(monkeypatch)

    # The three newest-sample reads and the trend at all three resolutions.
    assert len(rendered) == 6
    for query in rendered:
        assert "aggregateWindow" not in query, query
        assert "fn: mean" not in query, query
