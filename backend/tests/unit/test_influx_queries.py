"""Unit tests for the Flux builders and the resolution rule in ``app.influx.queries``.

``app/influx/queries.py`` owns the one rule that decides which InfluxDB bucket answers a
chart read (plan 0.4.4): a window of at most six hours reads the raw bucket, at most 30 days
the five-minute rollup, anything wider the hourly one. The endpoint accepts no step, bucket
or window override (plan 0.7.3), so this module is the whole of the server-side decision and
nothing downstream re-checks it.

What the suite pins, and why each pin matters:

* **Import purity.** Importing the module needs no ``FLEETVIEW_*`` variable and pulls in
  neither ``app.settings`` nor ``influxdb_client``: configuration errors surface at process
  start, and the pure builders cannot reach a store.
* **The resolution boundaries at exactly six hours and exactly 30 days**, against an
  injected clock. An off-by-one at either boundary silently answers a chart from the wrong
  bucket, and a future ``stop`` that was not clamped would stretch a window into a coarser
  one.
* **The window parser.** ``from`` and ``to`` are untrusted query text: relative look-backs,
  naive timestamps read as UTC, offsets converted, and empty, inverted, unparseable or
  over-wide windows refused with ``invalid_range``.
* **The rendered pipelines, byte for byte.** Flux has no bind parameters, so every value in
  a query is text. The measurement, the aggregate tag value and every column name come from
  module constants; ``host_id`` is the only interpolated value and is validated as a ULID
  first. A tag value a host reports — a device name, a mount path, an interface — stays a
  filter result and a kept column, never query text.
* **The availability reconciliation: one grouped query over a host-id set.** The builder
  filters with ``contains(value: r.host_id, set: [...])`` and groups by ``host_id`` so one
  query answers a whole report, validates every id in the set as a ULID, refuses an empty
  set, and reads the hourly bucket at every window width: the plan fixes the derived
  availability series at a ``count()`` over ``cpu`` at 1 h resolution (plan 0.7.2) and
  sends SLA availability to the hourly bucket (plan 0.4.4), so the six-hour
  :data:`RAW_MAX_WINDOW` boundary a chart read draws does not reach it.
* **The rounding of the two range bounds.** The start is floored to the whole second and the
  stop is rounded up whenever it carries a fraction. Flux's ``range`` stop excludes the
  bound it renders, so a truncated stop drops every sample inside the window's final
  partial second — which is where a sample lands whenever ``clock_offset_ms`` leaves a
  sub-second remainder.
* **The absence of any bucket name, derived field name or empty-window aggregate in the
  module**, because bucket names are configuration (plan 0.4.7) and ``usage_total`` is
  derived at alert evaluation rather than stored (plan 0.4.4).
* **A configured bucket name Flux cannot carry is refused, not escaped.** The name is
  interpolated into a double-quoted string literal with no bind parameters, so a quote, a
  backslash, whitespace or a name longer than 64 characters is a 400 ``validation_error``
  naming the ``FLEETVIEW_INFLUX_BUCKET_*`` variable and never echoing the value, while
  letters, digits, ``_``, ``-`` and ``.`` pass through verbatim.

The expected query strings are spelled out as literals rather than rebuilt from the module's
own constants, so a template change fails here instead of agreeing with itself.
"""

from __future__ import annotations

import inspect
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta, timezone, tzinfo
from pathlib import Path
from types import SimpleNamespace
from typing import Any, get_args, get_type_hints

import pytest

import app.influx.queries as queries_module
from app.influx.queries import (
    FAMILY_TAGS,
    FIVE_MINUTES_MAX_WINDOW,
    MAX_WINDOW,
    RAW_MAX_WINDOW,
    Resolution,
    availability_query,
    bucket_for,
    choose_resolution,
    metric_query,
    parse_window,
)
from app.schemas.common import AppError, ErrorCode

NOW = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
OTHER_HOST_ID = "01BX5ZZKBKACTAV9WEVGEMMVRZ"

# The bucket mapping a deployment configures through FLEETVIEW_INFLUX_BUCKET_*; a second
# mapping proves nothing under test depends on the local stack's bucket names.
BUCKETS = {"raw": "site_raw", "5m": "site_5m", "1h": "site_1h"}
RENAMED_BUCKETS = {"raw": "ops_raw", "5m": "ops_5m", "1h": "ops_1h"}

# The Flux expression a hostile host id would smuggle in if it were interpolated unchecked.
INJECTION_HOST_ID = '01JQ8Z6T9K4M2X5V7B1C3D5E7F" or true or "'

BAD_HOST_IDS = [
    pytest.param(INJECTION_HOST_ID, id="flux-injection"),
    pytest.param("01ARZ3NDEK", id="too-short"),
    pytest.param("01arz3ndektsv4rrffq69g5fav", id="lowercase"),
    pytest.param("", id="empty"),
]

# Bucket names a misconfigured deployment could supply. Flux has no bind parameters, so
# each would be interpolated into a double-quoted string literal as it stands and render a
# query that does not parse (plan 0.4.7): the name is refused, never escaped.
UNRENDERABLE_BUCKET_NAMES = [
    pytest.param('site"raw', id="double-quote"),
    pytest.param("site\\raw", id="backslash"),
    pytest.param("site raw", id="space"),
    pytest.param("site\nraw", id="newline"),
    pytest.param("s" * 65, id="65-characters"),
]

# The characters a configured bucket name may be made of, at both ends of the length range.
RENDERABLE_BUCKET_NAMES = [
    pytest.param("site_raw", id="letters-and-underscore"),
    pytest.param("site-5m.v2", id="dash-and-dot"),
    pytest.param("Site_5M.2026-03", id="digits-and-mixed-case"),
    pytest.param("0", id="one-digit"),
    pytest.param("b" * 64, id="64-characters"),
]

PUBLIC_BUILDERS = (
    "availability_query",
    "bucket_for",
    "choose_resolution",
    "metric_query",
    "parse_window",
)

# The three cpu pipelines over NOW - 3h .. NOW, byte for byte.
CPU_RAW_QUERY = (
    'from(bucket: "site_raw")\n'
    "    |> range(start: 2026-03-01T07:00:00Z, stop: 2026-03-01T10:00:00Z)\n"
    '    |> filter(fn: (r) => r._measurement == "cpu")\n'
    f'    |> filter(fn: (r) => r.host_id == "{HOST_ID}")\n'
    '    |> filter(fn: (r) => r.cpu == "cpu-total")\n'
    '    |> keep(columns: ["_time", "_value", "_field", "host_id", "cpu"])\n'
    '    |> sort(columns: ["_time"])'
)
CPU_FIVE_MINUTES_QUERY = (
    'from(bucket: "site_5m")\n'
    "    |> range(start: 2026-03-01T07:00:00Z, stop: 2026-03-01T10:00:00Z)\n"
    '    |> filter(fn: (r) => r._measurement == "cpu")\n'
    f'    |> filter(fn: (r) => r.host_id == "{HOST_ID}")\n'
    '    |> filter(fn: (r) => r.cpu == "cpu-total")\n'
    '    |> keep(columns: ["_time", "_value", "_field", "host_id", "cpu"])\n'
    '    |> sort(columns: ["_time"])'
)
CPU_ONE_HOUR_QUERY = (
    'from(bucket: "site_1h")\n'
    "    |> range(start: 2026-03-01T07:00:00Z, stop: 2026-03-01T10:00:00Z)\n"
    '    |> filter(fn: (r) => r._measurement == "cpu")\n'
    f'    |> filter(fn: (r) => r.host_id == "{HOST_ID}")\n'
    '    |> filter(fn: (r) => r.cpu == "cpu-total")\n'
    '    |> keep(columns: ["_time", "_value", "_field", "host_id", "cpu"])\n'
    '    |> sort(columns: ["_time"])'
)

# The availability series over a 3-hour window and a 90-day window, both counted on the
# hourly bucket: the reconciliation reads the hourly rollup whatever the window's width.
AVAILABILITY_SHORT_WINDOW_QUERY = (
    'from(bucket: "site_1h")\n'
    "    |> range(start: 2026-03-01T07:00:00Z, stop: 2026-03-01T10:00:00Z)\n"
    '    |> filter(fn: (r) => r._measurement == "cpu"'
    f' and contains(value: r.host_id, set: ["{HOST_ID}"])'
    ' and r._field == "usage_idle")\n'
    '    |> group(columns: ["host_id"])\n'
    "    |> aggregateWindow(every: 1h, fn: count, createEmpty: false)\n"
    '    |> keep(columns: ["host_id", "_time", "_value"])\n'
    '    |> sort(columns: ["_time"])'
)
AVAILABILITY_ONE_HOUR_QUERY = (
    'from(bucket: "site_1h")\n'
    "    |> range(start: 2025-12-01T10:00:00Z, stop: 2026-03-01T10:00:00Z)\n"
    '    |> filter(fn: (r) => r._measurement == "cpu"'
    f' and contains(value: r.host_id, set: ["{HOST_ID}"])'
    ' and r._field == "usage_idle")\n'
    '    |> group(columns: ["host_id"])\n'
    "    |> aggregateWindow(every: 1h, fn: count, createEmpty: false)\n"
    '    |> keep(columns: ["host_id", "_time", "_value"])\n'
    '    |> sort(columns: ["_time"])'
)


class _FloatingTz(tzinfo):
    """A zone that reports no offset, as a wall-clock value carrying a zone does."""

    def utcoffset(self, dt: datetime | None) -> timedelta | None:
        return None


def _patch_buckets(monkeypatch: pytest.MonkeyPatch, buckets: dict[str, str]) -> None:
    """Point ``bucket_for`` at a fixed bucket mapping without building ``Settings``.

    ``bucket_for`` imports ``get_settings`` inside its own body, so replacing the provider
    on ``app.settings`` takes effect at the call and no ``FLEETVIEW_*`` value is needed.
    """
    monkeypatch.setattr(
        "app.settings.get_settings",
        lambda: SimpleNamespace(influx_buckets=buckets),
    )


def _contains_any(hint: object) -> bool:
    """True when ``hint`` is, or embeds, ``typing.Any``."""
    if hint is Any:
        return True
    return any(_contains_any(argument) for argument in get_args(hint))


def test_import_needs_no_environment_and_pulls_in_no_settings_or_client() -> None:
    """Assertion 1: with no FLEETVIEW_* set the module imports and stays out of config.

    Run in a subprocess so the parent suite's ``sys.modules`` is never disturbed and no
    other test's import of ``app.settings`` can mask a regression here.
    """
    backend_root = Path(__file__).resolve().parents[2]
    environment = {
        key: value for key, value in os.environ.items() if not key.startswith("FLEETVIEW_")
    }
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys\n"
                "import app.influx.queries as queries\n"
                "assert 'influxdb_client' not in sys.modules, 'imported influxdb_client'\n"
                "assert 'app.settings' not in sys.modules, 'imported app.settings'\n"
                "print(','.join(member.value for member in queries.Resolution))\n"
            ),
        ],
        cwd=backend_root,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        shell=False,
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "raw,5m,1h"


def test_resolution_values_are_the_three_wire_spellings() -> None:
    """Assertion 2: the enum values are the MetricResolution strings, in order."""
    assert [member.value for member in Resolution] == ["raw", "5m", "1h"]
    assert [member.name for member in Resolution] == ["raw", "five_minutes", "one_hour"]
    assert isinstance(Resolution.raw, str)


def test_window_constants_bound_the_bucket_retentions() -> None:
    """Assertion 2: the 6h / 30d / 730d limits and the per-family tag columns."""
    assert timedelta(hours=6) == RAW_MAX_WINDOW
    assert timedelta(days=30) == FIVE_MINUTES_MAX_WINDOW
    assert timedelta(days=730) == MAX_WINDOW
    assert FAMILY_TAGS == {
        "cpu": ("cpu",),
        "mem": (),
        "disk": ("device", "path", "fstype"),
        "net": ("interface",),
    }


@pytest.mark.parametrize(
    ("resolution", "expected"),
    [
        pytest.param(Resolution.raw, "site_raw", id="raw"),
        pytest.param(Resolution.five_minutes, "site_5m", id="five_minutes"),
        pytest.param(Resolution.one_hour, "site_1h", id="one_hour"),
        pytest.param("5m", "site_5m", id="bare-wire-spelling"),
    ],
)
def test_bucket_for_returns_the_configured_bucket(
    monkeypatch: pytest.MonkeyPatch, resolution: Resolution | str, expected: str
) -> None:
    """Assertion 2: the bucket comes from settings, for a member or its wire spelling."""
    _patch_buckets(monkeypatch, BUCKETS)

    assert bucket_for(resolution) == expected


def test_bucket_for_follows_a_renamed_bucket_mapping(monkeypatch: pytest.MonkeyPatch) -> None:
    """Assertion 2: nothing in the module pins a bucket name of its own."""
    _patch_buckets(monkeypatch, RENAMED_BUCKETS)

    assert [bucket_for(member) for member in Resolution] == ["ops_raw", "ops_5m", "ops_1h"]


@pytest.mark.parametrize("resolution", list(Resolution))
@pytest.mark.parametrize(
    "unusable",
    [
        pytest.param(None, id="missing"),
        pytest.param("", id="empty"),
        pytest.param("   ", id="blank"),
    ],
)
def test_bucket_for_refuses_a_missing_or_blank_bucket_naming_the_key(
    monkeypatch: pytest.MonkeyPatch, resolution: Resolution, unusable: str | None
) -> None:
    """Assertion 2: an unusable bucket mapping is a 400 validation_error naming the key."""
    buckets = dict(BUCKETS)
    if unusable is None:
        del buckets[resolution.value]
    else:
        buckets[resolution.value] = unusable
    _patch_buckets(monkeypatch, buckets)

    with pytest.raises(AppError) as excinfo:
        bucket_for(resolution)

    error = excinfo.value
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 400
    assert error.details == {"bucket_key": resolution.value}
    assert f"for the {resolution.value!r} resolution" in error.message


@pytest.mark.parametrize("resolution", list(Resolution))
@pytest.mark.parametrize("name", UNRENDERABLE_BUCKET_NAMES)
def test_bucket_for_refuses_a_bucket_name_flux_cannot_carry(
    monkeypatch: pytest.MonkeyPatch, resolution: Resolution, name: str
) -> None:
    """Assertion 2: an unrenderable name is a 400 naming the variable, never echoed."""
    buckets = dict(BUCKETS)
    buckets[resolution.value] = name
    _patch_buckets(monkeypatch, buckets)

    with pytest.raises(AppError) as excinfo:
        bucket_for(resolution)

    error = excinfo.value
    env_key = f"FLEETVIEW_INFLUX_BUCKET_{resolution.value.upper()}"
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 400
    assert error.details == {"bucket_key": resolution.value}
    assert env_key in error.message
    # The refused name is operator input on its way to a log line, so it is not echoed.
    assert name not in error.message


@pytest.mark.parametrize("name", RENDERABLE_BUCKET_NAMES)
def test_bucket_for_accepts_a_bucket_name_flux_can_carry(
    monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    """Assertion 2: letters, digits, '_', '-' and '.' pass through verbatim."""
    _patch_buckets(monkeypatch, {"raw": name, "5m": name, "1h": name})

    assert bucket_for(Resolution.raw) == name


def test_no_builder_renders_a_query_from_an_unrenderable_bucket_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Assertion 7: both builders refuse a bad name before any Flux text is produced.

    A chart read refuses the raw bucket's name and the availability count the hourly
    bucket's, each naming the one variable an operator has to correct.
    """
    buckets = dict(BUCKETS)
    buckets["raw"] = 'site"raw'
    buckets["1h"] = 'site"1h'
    _patch_buckets(monkeypatch, buckets)

    with pytest.raises(AppError) as metric_error:
        metric_query("cpu", HOST_ID, NOW - timedelta(hours=1), NOW, Resolution.raw)
    with pytest.raises(AppError) as availability_error:
        availability_query([HOST_ID], NOW - timedelta(hours=1), NOW)

    for error, bucket_key, env_key in (
        (metric_error.value, "raw", "FLEETVIEW_INFLUX_BUCKET_RAW"),
        (availability_error.value, "1h", "FLEETVIEW_INFLUX_BUCKET_1H"),
    ):
        assert error.code is ErrorCode.validation_error
        assert error.status_code == 400
        assert error.details == {"bucket_key": bucket_key}
        assert env_key in error.message


@pytest.mark.parametrize("resolution", ["", "daily", "RAW", "30s", "5M"])
def test_an_unknown_resolution_is_refused_with_the_closed_set(
    monkeypatch: pytest.MonkeyPatch, resolution: str
) -> None:
    """Assertion 2: a resolution outside the closed set is a 422 naming the allowed set."""
    _patch_buckets(monkeypatch, BUCKETS)

    with pytest.raises(AppError) as excinfo:
        bucket_for(resolution)

    error = excinfo.value
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 422
    assert error.details == {"allowed": ["raw", "5m", "1h"]}


@pytest.mark.parametrize(
    ("width", "expected"),
    [
        pytest.param(timedelta(hours=5), Resolution.raw, id="five-hours"),
        pytest.param(timedelta(hours=6), Resolution.raw, id="exactly-six-hours"),
        pytest.param(
            timedelta(hours=6, seconds=1), Resolution.five_minutes, id="six-hours-one-second"
        ),
        pytest.param(timedelta(days=30), Resolution.five_minutes, id="exactly-thirty-days"),
        pytest.param(
            timedelta(days=30, seconds=1), Resolution.one_hour, id="thirty-days-one-second"
        ),
        pytest.param(timedelta(days=730), Resolution.one_hour, id="exactly-730-days"),
    ],
)
def test_choose_resolution_picks_the_bucket_at_each_boundary(
    width: timedelta, expected: Resolution
) -> None:
    """Assertion 3: the lower bucket owns each boundary, measured against the injected now."""
    assert choose_resolution(NOW - width, NOW, now=NOW) is expected


@pytest.mark.parametrize(
    ("start", "stop"),
    [
        pytest.param(NOW, NOW, id="empty"),
        pytest.param(NOW, NOW - timedelta(seconds=1), id="inverted"),
        pytest.param(NOW - timedelta(days=731), NOW, id="wider-than-730-days"),
    ],
)
def test_choose_resolution_refuses_an_empty_inverted_or_too_wide_window(
    start: datetime, stop: datetime
) -> None:
    """Assertion 3: an empty, inverted or over-wide window is invalid_range, not a bucket."""
    with pytest.raises(AppError) as excinfo:
        choose_resolution(start, stop, now=NOW)

    error = excinfo.value
    assert error.code is ErrorCode.invalid_range
    assert error.status_code == 422


def test_a_window_wider_than_the_retention_names_the_maximum() -> None:
    """Assertion 3: the 731-day refusal carries the hourly bucket's 730-day ceiling."""
    with pytest.raises(AppError) as excinfo:
        choose_resolution(NOW - timedelta(days=731), NOW, now=NOW)

    assert excinfo.value.details == {"max_days": 730}
    assert "730-day retention" in excinfo.value.message


def test_choose_resolution_clamps_a_future_stop_to_now() -> None:
    """Assertion 3: a stop after now is clamped, so it cannot stretch the window."""
    assert (
        choose_resolution(NOW - timedelta(hours=2), NOW + timedelta(days=1), now=NOW)
        is Resolution.raw
    )
    # A 30-day look-back with a stop an hour ahead would be 30 days plus an hour — the hourly
    # bucket — if the clamp were missing; clamped to now it is exactly 30 days, still 5m.
    assert (
        choose_resolution(NOW - timedelta(days=30), NOW + timedelta(hours=1), now=NOW)
        is Resolution.five_minutes
    )


def test_choose_resolution_refuses_a_window_entirely_in_the_future() -> None:
    """Assertion 3: clamping both ends to now leaves an empty window, which is refused."""
    with pytest.raises(AppError) as excinfo:
        choose_resolution(NOW + timedelta(hours=1), NOW + timedelta(days=1), now=NOW)

    assert excinfo.value.code is ErrorCode.invalid_range
    assert excinfo.value.status_code == 422


def test_choose_resolution_reads_a_naive_start_and_now_as_utc() -> None:
    """Assertion 3: a naive datetime is UTC, never the server's local time."""
    naive_start = datetime(2026, 3, 1, 4, 0)
    aware_start = datetime(2026, 3, 1, 4, 0, tzinfo=UTC)

    assert choose_resolution(naive_start, NOW, now=NOW) is Resolution.raw
    assert choose_resolution(naive_start, NOW, now=NOW) is choose_resolution(
        aware_start, NOW, now=NOW
    )
    assert choose_resolution(aware_start, NOW, now=datetime(2026, 3, 1, 10, 0)) is Resolution.raw


def test_choose_resolution_converts_an_offset_start_to_utc() -> None:
    """Assertion 3: an aware start carrying an offset is converted, not shifted."""
    shifted = datetime(2026, 3, 1, 6, 0, tzinfo=timezone(timedelta(hours=2)))

    # 06:00+02:00 is 04:00Z: exactly six hours before NOW, so still the raw bucket.
    assert choose_resolution(shifted, NOW, now=NOW) is Resolution.raw


def test_choose_resolution_reads_a_tzinfo_without_an_offset_as_utc() -> None:
    """Assertion 3: a zone that reports no offset is read as naive, so as UTC."""
    floating = datetime(2026, 3, 1, 4, 0, tzinfo=_FloatingTz())

    assert choose_resolution(floating, NOW, now=NOW) is Resolution.raw


def test_the_wall_clock_is_read_only_when_no_clock_is_injected() -> None:
    """Assertion 3 and 4: with now omitted the module reads the clock, on widths alone."""
    past = choose_resolution(
        datetime(2000, 1, 1, 0, 0, tzinfo=UTC), datetime(2000, 1, 1, 1, 0, tzinfo=UTC)
    )
    assert past is Resolution.raw

    start, stop = parse_window("-1h", None)
    assert stop.tzinfo is UTC
    assert stop - start == timedelta(hours=1)
    start, stop = parse_window(None, None)
    assert stop - start == timedelta(hours=6)


@pytest.mark.parametrize(
    ("frm", "width"),
    [
        pytest.param("-30m", timedelta(minutes=30), id="thirty-minutes"),
        pytest.param("-1h", timedelta(hours=1), id="one-hour"),
        pytest.param("-6h", timedelta(hours=6), id="six-hours"),
        pytest.param("-24h", timedelta(hours=24), id="twenty-four-hours"),
        pytest.param("-7d", timedelta(days=7), id="seven-days"),
        pytest.param("-30d", timedelta(days=30), id="thirty-days"),
        pytest.param("-730d", timedelta(days=730), id="the-730-day-ceiling"),
        pytest.param("-1H", timedelta(hours=1), id="case-insensitive"),
        pytest.param("  -1h  ", timedelta(hours=1), id="surrounding-whitespace"),
    ],
)
def test_parse_window_subtracts_a_relative_look_back_from_now(frm: str, width: timedelta) -> None:
    """Assertion 4: every relative form is measured back from the injected now, in UTC."""
    start, stop = parse_window(frm, None, now=NOW)

    assert (start, stop) == (NOW - width, NOW)
    assert start.tzinfo is UTC
    assert stop.tzinfo is UTC


def test_parse_window_defaults_to_the_six_hour_raw_window() -> None:
    """Assertion 4: no parameter is the widest window the raw bucket answers."""
    assert parse_window(None, None, now=NOW) == (NOW - timedelta(hours=6), NOW)


def test_parse_window_anchors_the_six_hour_window_at_an_explicit_stop() -> None:
    """Assertion 4: ``to`` alone is the same width anchored at the caller's end."""
    stop = datetime(2026, 3, 1, 8, 0, tzinfo=UTC)

    assert parse_window(None, "2026-03-01T08:00:00Z", now=NOW) == (
        stop - timedelta(hours=6),
        stop,
    )


def test_parse_window_combines_a_relative_from_with_an_iso_stop() -> None:
    """Assertion 4: a relative ``from`` meets an absolute ``to``, both aware UTC."""
    start, stop = parse_window("-6h", "2026-03-01T09:30:00Z", now=NOW)

    assert start == datetime(2026, 3, 1, 4, 0, tzinfo=UTC)
    assert stop == datetime(2026, 3, 1, 9, 30, tzinfo=UTC)
    assert (start.utcoffset(), stop.utcoffset()) == (timedelta(0), timedelta(0))


@pytest.mark.parametrize(
    ("frm", "to", "expected"),
    [
        pytest.param(
            "2026-03-01T08:00:00",
            "2026-03-01T10:00:00",
            (datetime(2026, 3, 1, 8, 0, tzinfo=UTC), datetime(2026, 3, 1, 10, 0, tzinfo=UTC)),
            id="naive-pair",
        ),
        pytest.param(
            "2026-03-01T10:00:00+02:00",
            "2026-03-01T12:00:00+02:00",
            (datetime(2026, 3, 1, 8, 0, tzinfo=UTC), datetime(2026, 3, 1, 10, 0, tzinfo=UTC)),
            id="offset-pair",
        ),
        pytest.param(
            "2026-03-01T08:00:00Z",
            "2026-03-01T11:00:00+01:00",
            (datetime(2026, 3, 1, 8, 0, tzinfo=UTC), datetime(2026, 3, 1, 10, 0, tzinfo=UTC)),
            id="mixed-z-and-offset",
        ),
        pytest.param(
            " 2026-03-01T08:00:00Z ",
            " 2026-03-01T10:00:00Z ",
            (datetime(2026, 3, 1, 8, 0, tzinfo=UTC), datetime(2026, 3, 1, 10, 0, tzinfo=UTC)),
            id="padded",
        ),
    ],
)
def test_parse_window_reads_timestamps_as_utc_instants(
    frm: str, to: str, expected: tuple[datetime, datetime]
) -> None:
    """Assertion 4: naive values are UTC, offset values are converted, never refused."""
    assert parse_window(frm, to, now=NOW) == expected


@pytest.mark.parametrize(
    ("frm", "to", "parameter"),
    [
        pytest.param("yesterday", None, "from", id="from-not-iso"),
        pytest.param("-1h", "yesterday", "to", id="to-not-iso"),
        pytest.param("-1h", "-2h", "to", id="relative-offset-as-to"),
        pytest.param("1h", None, "from", id="unsigned-relative-from"),
        pytest.param("", None, "from", id="from-empty"),
        pytest.param("   ", None, "from", id="from-blank"),
        pytest.param("-1h", "", "to", id="to-empty"),
        pytest.param("-1h", "   ", "to", id="to-blank"),
    ],
)
def test_parse_window_refuses_an_unparseable_or_empty_parameter(
    frm: str, to: str | None, parameter: str
) -> None:
    """Assertion 4: the refused end is named in details, and the text is not echoed."""
    with pytest.raises(AppError) as excinfo:
        parse_window(frm, to, now=NOW)

    error = excinfo.value
    assert error.code is ErrorCode.invalid_range
    assert error.status_code == 422
    assert error.details == {"parameter": parameter}
    assert parameter in error.message


@pytest.mark.parametrize("frm", ["-0m", "-0h", "-0d", "-731d", "-900d"])
def test_parse_window_refuses_a_zero_or_too_wide_look_back(frm: str) -> None:
    """Assertion 4: a zero look-back and anything past 730 days are invalid_range."""
    with pytest.raises(AppError) as excinfo:
        parse_window(frm, None, now=NOW)

    error = excinfo.value
    assert error.code is ErrorCode.invalid_range
    assert error.status_code == 422
    assert error.details == {"parameter": "from", "max_days": 730}


@pytest.mark.parametrize(
    ("frm", "to"),
    [
        pytest.param("-1h", "2026-03-01T09:00:00Z", id="empty"),
        pytest.param("-1h", "2026-03-01T08:00:00Z", id="inverted"),
    ],
)
def test_parse_window_refuses_an_empty_or_inverted_window(frm: str, to: str) -> None:
    """Assertion 4: both ends parse but the window holds nothing, so it is refused."""
    with pytest.raises(AppError) as excinfo:
        parse_window(frm, to, now=NOW)

    error = excinfo.value
    assert error.code is ErrorCode.invalid_range
    assert error.status_code == 422
    assert error.details == {}
    assert error.message == "the requested window ends before it starts"


@pytest.mark.parametrize(
    ("resolution", "expected"),
    [
        pytest.param(Resolution.raw, CPU_RAW_QUERY, id="raw"),
        pytest.param(Resolution.five_minutes, CPU_FIVE_MINUTES_QUERY, id="five-minutes"),
        pytest.param(Resolution.one_hour, CPU_ONE_HOUR_QUERY, id="one-hour"),
    ],
)
def test_metric_query_renders_the_cpu_pipeline_byte_for_byte(
    monkeypatch: pytest.MonkeyPatch,
    resolution: Resolution,
    expected: str,
) -> None:
    """Assertion 5: the cpu pipeline in stage order, aggregating at no resolution.

    The raw bucket already holds one point per report interval and each rollup bucket
    holds one already-aggregated point per window; ``aggregateWindow`` on a rollup read
    would re-window those stored points on the epoch grid and relabel each to the next
    window's stop.
    """
    _patch_buckets(monkeypatch, BUCKETS)

    rendered = metric_query("cpu", HOST_ID, NOW - timedelta(hours=3), NOW, resolution)

    assert rendered == expected
    assert rendered.splitlines()[0] == f'from(bucket: "{BUCKETS[resolution.value]}")'
    assert 'r._measurement == "cpu"' in rendered
    assert f'r.host_id == "{HOST_ID}"' in rendered
    assert 'r.cpu == "cpu-total"' in rendered
    assert 'keep(columns: ["_time", "_value", "_field", "host_id", "cpu"])' in rendered
    assert 'sort(columns: ["_time"])' in rendered
    assert "aggregateWindow" not in rendered
    positions = [
        rendered.index('r._measurement == "cpu"'),
        rendered.index(f'r.host_id == "{HOST_ID}"'),
        rendered.index('r.cpu == "cpu-total"'),
        rendered.index("keep(columns:"),
        rendered.index('sort(columns: ["_time"])'),
    ]
    assert positions == sorted(positions)


def test_metric_query_follows_the_configured_bucket_names(monkeypatch: pytest.MonkeyPatch) -> None:
    """Assertion 5: the bucket is read from settings, and a bare wire spelling works."""
    _patch_buckets(monkeypatch, RENAMED_BUCKETS)

    for resolution, bucket in RENAMED_BUCKETS.items():
        rendered = metric_query("cpu", HOST_ID, NOW - timedelta(hours=1), NOW, resolution)
        assert rendered.splitlines()[0] == f'from(bucket: "{bucket}")'


@pytest.mark.parametrize(
    "resolution",
    [pytest.param(member, id=member.value) for member in Resolution],
)
@pytest.mark.parametrize(
    "microsecond",
    [
        pytest.param(1, id="one-microsecond"),
        pytest.param(500_000, id="half-second"),
        pytest.param(999_999, id="last-microsecond"),
    ],
)
def test_metric_query_rounds_a_sub_second_window_outward(
    monkeypatch: pytest.MonkeyPatch, resolution: Resolution, microsecond: int
) -> None:
    """Assertion 5: the stop reaches the next whole second, the start is floored.

    Flux's ``range`` stop excludes the bound it renders, so a truncated stop would drop a
    sample inside the final partial second of the window, and a sample carries milliseconds
    because ``build_points`` shifts ``collected_at`` by ``clock_offset_ms``. The start only
    widens by flooring, which reaches back by less than a second.
    """
    _patch_buckets(monkeypatch, BUCKETS)
    start = datetime(2026, 3, 1, 7, 0, 0, 480_000, tzinfo=UTC)
    stop = datetime(2026, 3, 1, 10, 0, 0, microsecond, tzinfo=UTC)

    rendered = metric_query("cpu", HOST_ID, start, stop, resolution)

    assert (
        "    |> range(start: 2026-03-01T07:00:00Z, stop: 2026-03-01T10:00:01Z)"
        in rendered.splitlines()
    )


@pytest.mark.parametrize(
    ("family", "columns"),
    [
        pytest.param("cpu", ["_time", "_value", "_field", "host_id", "cpu"], id="cpu"),
        pytest.param("mem", ["_time", "_value", "_field", "host_id"], id="mem"),
        pytest.param(
            "disk",
            ["_time", "_value", "_field", "host_id", "device", "path", "fstype"],
            id="disk",
        ),
        pytest.param("net", ["_time", "_value", "_field", "host_id", "interface"], id="net"),
    ],
)
def test_metric_query_keeps_each_familys_tag_columns_and_only_cpu_filters_its_tag(
    monkeypatch: pytest.MonkeyPatch, family: str, columns: list[str]
) -> None:
    """Assertion 6: kept columns per family, the cpu aggregate filter on cpu only.

    No host-reported tag value is interpolated: device, path, fstype and interface appear
    as kept column names and never as an equality filter on a value.
    """
    _patch_buckets(monkeypatch, BUCKETS)

    rendered = metric_query(family, HOST_ID, NOW - timedelta(hours=3), NOW, Resolution.raw)

    quoted = ", ".join(f'"{column}"' for column in columns)
    assert f"    |> keep(columns: [{quoted}])" in rendered.splitlines()
    assert f'r._measurement == "{family}"' in rendered
    if family == "cpu":
        assert 'r.cpu == "cpu-total"' in rendered
    else:
        assert "cpu-total" not in rendered
        assert "r.cpu ==" not in rendered
    for tag in ("device", "path", "fstype", "interface"):
        assert f"r.{tag} ==" not in rendered


@pytest.mark.parametrize("family", ["cpu_total", "network", "CPU", "", "mem_total"])
def test_metric_query_refuses_a_family_outside_the_closed_set(
    monkeypatch: pytest.MonkeyPatch, family: str
) -> None:
    """Assertion 5: a family is validation_error naming the four allowed measurements."""
    _patch_buckets(monkeypatch, BUCKETS)

    with pytest.raises(AppError) as excinfo:
        metric_query(family, HOST_ID, NOW - timedelta(hours=1), NOW, Resolution.raw)

    error = excinfo.value
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 422
    assert error.details == {"allowed": ["cpu", "disk", "mem", "net"]}


def test_metric_query_refuses_an_unknown_resolution(monkeypatch: pytest.MonkeyPatch) -> None:
    """Assertion 2: metric_query validates the resolution before looking up a bucket."""
    _patch_buckets(monkeypatch, BUCKETS)

    with pytest.raises(AppError) as excinfo:
        metric_query("cpu", HOST_ID, NOW - timedelta(hours=1), NOW, "daily")

    error = excinfo.value
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 422
    assert error.details == {"allowed": ["raw", "5m", "1h"]}


@pytest.mark.parametrize(
    ("start", "stop", "details"),
    [
        pytest.param(NOW - timedelta(hours=1), NOW - timedelta(hours=1), {}, id="empty"),
        pytest.param(NOW - timedelta(hours=1), NOW - timedelta(hours=2), {}, id="inverted"),
        pytest.param(NOW - timedelta(days=731), NOW, {"max_days": 730}, id="too-wide"),
    ],
)
def test_metric_query_refuses_an_empty_inverted_or_too_wide_window(
    monkeypatch: pytest.MonkeyPatch,
    start: datetime,
    stop: datetime,
    details: dict[str, int],
) -> None:
    """Assertion 5: a query is never rendered for a window the store cannot answer."""
    _patch_buckets(monkeypatch, BUCKETS)

    with pytest.raises(AppError) as excinfo:
        metric_query("cpu", HOST_ID, start, stop, Resolution.raw)

    error = excinfo.value
    assert error.code is ErrorCode.invalid_range
    assert error.status_code == 422
    assert error.details == details


@pytest.mark.parametrize(
    ("start", "stop", "expected"),
    [
        pytest.param(
            NOW - timedelta(hours=3), NOW, AVAILABILITY_SHORT_WINDOW_QUERY, id="three-hours"
        ),
        pytest.param(NOW - timedelta(days=90), NOW, AVAILABILITY_ONE_HOUR_QUERY, id="ninety-days"),
    ],
)
def test_availability_query_renders_the_hourly_count_pipeline(
    monkeypatch: pytest.MonkeyPatch,
    start: datetime,
    stop: datetime,
    expected: str,
) -> None:
    """Assertion 8: the reconciliation series is an hourly count of usage_idle samples.

    A short window and a long one render the same pipeline over the hourly bucket, byte
    for byte: only the range literals differ.
    """
    _patch_buckets(monkeypatch, BUCKETS)

    rendered = availability_query([HOST_ID], start, stop)

    assert rendered == expected
    assert rendered.splitlines()[0] == f'from(bucket: "{BUCKETS["1h"]}")'
    assert "aggregateWindow(every: 1h, fn: count, createEmpty: false)" in rendered
    assert 'r._field == "usage_idle"' in rendered
    assert 'keep(columns: ["host_id", "_time", "_value"])' in rendered
    assert rendered.count("aggregateWindow(") == 1
    positions = [
        rendered.index('r._measurement == "cpu"'),
        rendered.index('group(columns: ["host_id"])'),
        rendered.index("aggregateWindow("),
        rendered.index("keep(columns:"),
        rendered.index('sort(columns: ["_time"])'),
    ]
    assert positions == sorted(positions)


def test_availability_query_groups_a_host_id_set_into_one_query(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Assertion 8: one grouped query answers several hosts and keeps the host column."""
    _patch_buckets(monkeypatch, BUCKETS)

    rendered = availability_query([HOST_ID, OTHER_HOST_ID], NOW - timedelta(hours=3), NOW)

    assert f'contains(value: r.host_id, set: ["{HOST_ID}", "{OTHER_HOST_ID}"])' in rendered
    assert '    |> group(columns: ["host_id"])' in rendered
    assert '    |> keep(columns: ["host_id", "_time", "_value"])' in rendered
    # The host id is the only per-call value and appears once per host, quoted.
    assert rendered.count(HOST_ID) == 1
    assert rendered.count(OTHER_HOST_ID) == 1
    assert rendered.count("aggregateWindow(") == 1
    assert rendered.splitlines()[-1] == '    |> sort(columns: ["_time"])'


@pytest.mark.parametrize(
    ("start", "stop", "range_line"),
    [
        pytest.param(
            datetime(2026, 3, 1, 7, 0, 0, 500_000, tzinfo=UTC),
            datetime(2026, 3, 1, 10, 0, 0, 900_000, tzinfo=UTC),
            "    |> range(start: 2026-03-01T07:00:00Z, stop: 2026-03-01T10:00:01Z)",
            id="short-window",
        ),
        pytest.param(
            datetime(2025, 12, 1, 10, 0, 0, 500_000, tzinfo=UTC),
            datetime(2026, 3, 1, 10, 0, 0, 900_000, tzinfo=UTC),
            "    |> range(start: 2025-12-01T10:00:00Z, stop: 2026-03-01T10:00:01Z)",
            id="long-window",
        ),
    ],
)
def test_availability_query_rounds_a_sub_second_window_outward(
    monkeypatch: pytest.MonkeyPatch,
    start: datetime,
    stop: datetime,
    range_line: str,
) -> None:
    """Assertion 8: the reconciliation series rounds its bounds as a chart query does.

    The last hour of the window is counted from the stop rounded up, so a sample in the
    window's final partial second still contributes to its hourly count. Both windows are
    counted on the hourly bucket.
    """
    _patch_buckets(monkeypatch, BUCKETS)

    rendered = availability_query([HOST_ID], start, stop)

    assert rendered.splitlines()[0] == f'from(bucket: "{BUCKETS["1h"]}")'
    assert range_line in rendered.splitlines()


@pytest.mark.parametrize(
    "width",
    [
        pytest.param(timedelta(hours=1), id="one-hour"),
        pytest.param(timedelta(hours=6), id="exactly-six-hours"),
        pytest.param(timedelta(hours=6, seconds=1), id="six-hours-one-second"),
        pytest.param(timedelta(hours=24), id="twenty-four-hours"),
        pytest.param(timedelta(days=30), id="thirty-days"),
        pytest.param(timedelta(days=400), id="four-hundred-days"),
        pytest.param(timedelta(days=730), id="exactly-730-days"),
    ],
)
def test_availability_query_reads_the_hourly_bucket_at_every_window_width(
    monkeypatch: pytest.MonkeyPatch, width: timedelta
) -> None:
    """Assertion 8: the count reads the hourly bucket at every width (plan 0.4.6, 0.7.2).

    The six-hour mark switches a chart read's bucket, never the reconciliation's: counting
    raw samples for a short window would read the same hour about 120 times beside the one
    the hourly bucket reports for a long one.
    """
    _patch_buckets(monkeypatch, BUCKETS)

    rendered = availability_query([HOST_ID], NOW - width, NOW)

    assert rendered.splitlines()[0] == f'from(bucket: "{BUCKETS["1h"]}")'
    assert BUCKETS["raw"] not in rendered
    assert BUCKETS["5m"] not in rendered


@pytest.mark.parametrize(
    ("start", "stop"),
    [
        pytest.param(NOW - timedelta(days=7), NOW - timedelta(days=7), id="empty"),
        pytest.param(NOW - timedelta(days=7), NOW - timedelta(days=8), id="inverted"),
        pytest.param(NOW - timedelta(days=731), NOW, id="wider-than-730-days"),
    ],
)
def test_availability_query_refuses_an_empty_inverted_or_too_wide_window(
    monkeypatch: pytest.MonkeyPatch, start: datetime, stop: datetime
) -> None:
    """Assertion 8: the availability series is held to the same window ceiling."""
    _patch_buckets(monkeypatch, BUCKETS)

    with pytest.raises(AppError) as excinfo:
        availability_query([HOST_ID], start, stop)

    error = excinfo.value
    assert error.code is ErrorCode.invalid_range
    assert error.status_code == 422


def test_availability_query_refuses_an_empty_host_set(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Assertion 8: a query over no host would read as "every host has no samples"."""
    _patch_buckets(monkeypatch, BUCKETS)

    with pytest.raises(AppError) as excinfo:
        availability_query([], NOW - timedelta(hours=1), NOW)

    error = excinfo.value
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 422
    assert "at least one host id is required" in error.message


@pytest.mark.parametrize("host_id", BAD_HOST_IDS)
def test_a_non_ulid_host_id_is_refused_by_every_builder(host_id: str) -> None:
    """Assertion 7: the one interpolated value is a ULID or nothing renders.

    The refused value is never echoed into the message: it is attacker-supplied text and
    the message would carry it into a log line or an error body.
    """
    start = NOW - timedelta(hours=1)

    with pytest.raises(AppError) as metric_error:
        metric_query("cpu", host_id, start, NOW, Resolution.raw)
    with pytest.raises(AppError) as availability_error:
        availability_query([host_id], start, NOW)

    for error in (metric_error.value, availability_error.value):
        assert error.code is ErrorCode.invalid_host_id
        assert error.status_code == 422
        assert error.details == {}
        assert error.message == "host_id must be a 26-character uppercase ULID"
        if host_id:
            assert host_id not in error.message


@pytest.mark.parametrize("host_id", BAD_HOST_IDS)
def test_availability_query_refuses_a_non_ulid_id_beside_a_valid_one(host_id: str) -> None:
    """Assertion 7: every id in the set is validated, not only the first."""
    start = NOW - timedelta(hours=1)

    with pytest.raises(AppError) as excinfo:
        availability_query([HOST_ID, host_id], start, NOW)

    error = excinfo.value
    assert error.code is ErrorCode.invalid_host_id
    assert error.status_code == 422
    if host_id:
        assert host_id not in error.message


def test_every_rendered_query_keeps_balanced_quotes_and_no_unconditional_true(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Assertion 7: each rendered pipeline is closed text, with no ``or true`` injected.

    The host id is the only interpolated value and it appears exactly once, quoted, in
    every query; no other value the caller or a host supplies reaches the Flux text.
    """
    _patch_buckets(monkeypatch, BUCKETS)

    rendered = [
        metric_query(family, HOST_ID, NOW - timedelta(hours=3), NOW, resolution)
        for family in ("cpu", "mem", "disk", "net")
        for resolution in Resolution
    ]
    rendered.append(availability_query([HOST_ID], NOW - timedelta(hours=3), NOW))
    rendered.append(availability_query([HOST_ID], NOW - timedelta(days=90), NOW))

    for query in rendered:
        assert query.count('"') % 2 == 0
        assert "or true" not in query
        assert "true" not in query
        assert query.count(HOST_ID) == 1
        assert f'"{HOST_ID}"' in query
        assert query.splitlines()[0].startswith("from(bucket: ")
        assert query.splitlines()[-1] == '    |> sort(columns: ["_time"])'


def test_the_module_source_spells_no_bucket_name_derived_field_or_empty_window() -> None:
    """Assertion 9: bucket names are configuration, usage_total is derived, no empty window."""
    source = Path(queries_module.__file__).read_text(encoding="utf-8")

    for forbidden in (
        "fleetview_raw",
        "fleetview_5m",
        "fleetview_1h",
        "usage_total",
        "aggregateWindow(every: 30s",
        "createEmpty: true",
    ):
        assert forbidden not in source, forbidden

    # Positive controls: the file read is the module under test and what it does spell.
    assert "__all__" in source
    assert "createEmpty: false" in source
    assert '"usage_idle"' in source


def test_no_public_callable_carries_any_and_none_takes_a_step_or_bucket_override() -> None:
    """Assertion 10: the public signatures are fully typed and take no query override.

    The module and the route that calls it accept no step, bucket or window override
    (plan 0.7.3); ``inspect.signature`` over the exported callables is where that shows.
    """
    inspected: list[str] = []
    reserved = {"step", "bucket", "bucket_name", "window"}

    for name in queries_module.__all__:
        public = getattr(queries_module, name)
        if not inspect.isfunction(public):
            continue
        inspected.append(name)
        signature = inspect.signature(public)
        for parameter in signature.parameters.values():
            if isinstance(parameter.annotation, str):
                assert "Any" not in parameter.annotation, f"{name}.{parameter.name}"
        assert isinstance(signature.return_annotation, str)
        assert "Any" not in signature.return_annotation, name
        for hint in get_type_hints(public).values():
            assert not _contains_any(hint), name
        assert set(signature.parameters).isdisjoint(reserved), name

    assert sorted(inspected) == sorted(PUBLIC_BUILDERS)
