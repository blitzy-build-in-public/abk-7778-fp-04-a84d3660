"""Unit tests for the pure InfluxDB layer: the Flux builders and ``build_points``.

``app/influx/queries.py`` owns the one server-side rule that decides which bucket answers a
read (plan 0.4.4): a window of at most six hours is answered from ``fleetview_raw``, at most
30 days from the five-minute rollup, and anything wider from the hourly one, whose 730-day
retention is the ceiling — a wider request is refused rather than answered with a truncated
series. ``GET /api/v1/hosts/{id}/metrics`` accepts no ``step`` (plan 0.7.3), so this module
is the whole of the decision and nothing downstream re-checks it.

``app/influx/client.py``'s ``build_points`` is the matching write half: the only translation
from an :class:`~app.schemas.agent.AgentReport` to the line protocol of plan 0.7.2. Its point
timestamp is the host's ``collected_at`` shifted by ``clock_offset_ms`` onto the fleet clock
(plan 0.4.2), and ``usage_total`` is never written because it is derived at alert evaluation.

Nothing here reaches a store: no client is constructed, no write or query is issued and no
session is opened, so the module runs with no InfluxDB and no network (plan 0.10.1). Every
assertion reads the generated Flux text or a point's own ``to_line_protocol()`` rendering, so
a renamed private helper does not break a test and a change to the wire schema does.

What the suite pins:

* **The resolution boundaries at exactly six hours and exactly 30 days**, against the injected
  clock, with a future ``stop`` clamped to ``now`` and an over-wide window refused as
  ``invalid_range`` rather than answered as an empty series (plan 0.4.4, 0.3.3).
* **The rendered per-family pipeline**: bucket, range, measurement, host filter, the
  ``cpu=cpu-total`` aggregate filter, the family's kept tag columns, the absence of any
  aggregate at any resolution — the rollup buckets already hold one aggregated point per
  window, so re-windowing them would relabel every point to the next window's stop — the
  closing sort, and the RFC3339 UTC bound literals.
* **No client-supplied step**: no builder in the module declares a ``step`` parameter, and one
  window rendered at two resolutions differs only where the resolution decides.
* **The injection refusal**: ``host_id`` is the only interpolated value in a query and it is
  validated as a ULID before it reaches the string, so two renders of one query with two hosts
  differ only at the id.
* **``availability_query``**: an hourly ``count()`` of the host's cpu samples, read from the
  hourly bucket at every window width (plan 0.4.4, 0.7.2) with ``createEmpty: false``, so a
  silent hour is a missing point and never a zero.
* **``parse_window``**: relative look-backs, explicit ISO pairs, the six-hour default, and
  ``invalid_range`` for anything else.
* **The line protocol**: the four measurements, the tag sets of plan 0.7.2 with no other tag,
  the plan's field names rendered as floats, no ``usage_total``, ``tmpfs`` stored like any
  other filesystem, and the clock-offset shift.
"""

from __future__ import annotations

import inspect
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone
from typing import Any, get_args

import pytest

from app.influx import queries as queries_module
from app.influx.client import build_points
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
from app.schemas.agent import AgentReport
from app.schemas.common import AppError, ErrorCode
from app.schemas.metrics import MetricFamily, MetricResolution
from app.settings import Settings
from tests.conftest import Clock

# Fixed instants: every window in this module is measured against an injected clock, never
# the wall clock (plan 0.14.2).
NOW = datetime(2026, 5, 4, 12, 0, 0, tzinfo=UTC)
COLLECTED_AT = datetime(2026, 5, 4, 10, 15, 30, tzinfo=UTC)
UNIX_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

# Two canonical ULIDs of the length the plan's host ids have (plan 0.4.2).
HOST_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
OTHER_HOST_ID = "01BX5ZZKBKACTAV9WEVGEMMVRZ"

# Values that must never survive into a Flux string: a quote, a pipe, a newline and a
# backslash each end the string literal a host filter would be written into.
HOSTILE_HOST_IDS = (
    pytest.param('01ARZ3NDEKTSV4RRFFQ69G5F"', id="double-quote"),
    pytest.param('01ARZ3NDEKTSV4RRFFQ69G5F" or true or "', id="flux-expression"),
    pytest.param("01ARZ3NDEKTSV4RRFFQ69G5FAV|>drop()", id="pipe"),
    pytest.param("01ARZ3NDEKTSV4RRFFQ69G5FAV\n|> drop()", id="newline"),
    pytest.param("01ARZ3NDEKTSV4RRFFQ69G5FA\\", id="backslash"),
    pytest.param("01arz3ndektsv4rrffq69g5fav", id="lowercase"),
    pytest.param("01ARZ3NDEK", id="too-short"),
    pytest.param("", id="empty"),
)

# The quoting ``keep`` stage is expected to name per family: the record identity the caller
# groups series by (plan 0.4.4), plus the family's own tag columns.
EXPECTED_KEEP_COLUMNS: dict[str, tuple[str, ...]] = {
    "cpu": ("_time", "_value", "_field", "host_id", "cpu"),
    "mem": ("_time", "_value", "_field", "host_id"),
    "disk": ("_time", "_value", "_field", "host_id", "device", "path", "fstype"),
    "net": ("_time", "_value", "_field", "host_id", "interface"),
}

# The tag keys of plan 0.7.2: ``host_id`` on every measurement, the aggregate tag on cpu, the
# filesystem identity on disk and the interface name on net — and nothing else.
EXPECTED_TAG_KEYS: dict[str, frozenset[str]] = {
    "cpu": frozenset({"host_id", "cpu"}),
    "mem": frozenset({"host_id"}),
    "disk": frozenset({"host_id", "device", "path", "fstype"}),
    "net": frozenset({"host_id", "interface"}),
}

# The field names of plan 0.4.2, per family. ``usage_total`` is deliberately absent: it is
# derived as ``100 - usage_idle`` at alert evaluation and never stored.
EXPECTED_FIELDS: dict[str, frozenset[str]] = {
    "cpu": frozenset({"usage_user", "usage_system", "usage_idle", "usage_iowait", "usage_steal"}),
    "mem": frozenset(
        {
            "used_percent",
            "used_bytes",
            "available_bytes",
            "total_bytes",
            "cached_bytes",
            "swap_used_percent",
        }
    ),
    "disk": frozenset({"used_percent", "used_bytes", "free_bytes", "total_bytes", "inodes_free"}),
    "net": frozenset({"recv_bps", "sent_bps", "recv_errors", "sent_errors"}),
}

# A rendered field value: InfluxDB spells an integer field with an ``i`` suffix, a boolean as
# ``true``/``false`` and a string in quotes, so matching the bare float literal is what proves
# every field of a point is a float (plan 0.4.2 renders every metric field as a float).
_FLOAT_LITERAL = re.compile(r"-?\d+(?:\.\d+)?")

# The metrics block of the plan 0.4.2 ingest payload, kept verbatim so the points asserted
# below are the points that payload produces.
_DEFAULT_CPU: Mapping[str, float] = {
    "usage_user": 41.2,
    "usage_system": 12.7,
    "usage_idle": 44.9,
    "usage_iowait": 1.1,
    "usage_steal": 0.0,
}
_DEFAULT_MEM: Mapping[str, float] = {
    "used_percent": 63.4,
    "used_bytes": 4257218560,
    "available_bytes": 2458353664,
    "total_bytes": 8323203072,
    "cached_bytes": 1752207360,
    "swap_used_percent": 2.0,
}
_DEFAULT_DISK: tuple[Mapping[str, object], ...] = (
    {
        "device": "/dev/vda1",
        "path": "/",
        "fstype": "ext4",
        "used_percent": 71.8,
        "used_bytes": 26843545600,
        "free_bytes": 10737418240,
        "total_bytes": 40265318400,
        "inodes_free": 1183422,
    },
)
_DEFAULT_NET: tuple[Mapping[str, object], ...] = (
    {
        "interface": "eth0",
        "recv_bps": 1827341.5,
        "sent_bps": 923004.2,
        "recv_errors": 0,
        "sent_errors": 0,
    },
)


@pytest.fixture(autouse=True)
def _configured_buckets(monkeypatch: pytest.MonkeyPatch, settings: Settings) -> None:
    """Serve ``bucket_for`` the configured ``Settings`` of the session fixture.

    ``bucket_for`` resolves the three bucket names through ``app.settings.get_settings`` at
    call time, and the ``settings`` fixture restores the environment it borrowed as soon as
    it has built the object — so a run that exported no DSN would find no configuration. The
    autouse fixture installs that same object at the provider, which is the whole of the
    configuration these pure builders need (plan 0.10.1: no store, no network, no session).
    """
    monkeypatch.setattr("app.settings.get_settings", lambda: settings)


def _epoch_ns(moment: datetime) -> int:
    """Return the epoch nanosecond count a point carries for ``moment``."""
    delta = moment.astimezone(UTC) - UNIX_EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1_000


def _kept_columns(query: str) -> list[str]:
    """Return the column names the rendered ``keep`` stage names.

    Exactly one such stage is expected; anything else raises rather than passing a query that
    kept no columns or kept them twice.
    """
    (line,) = [line for line in query.splitlines() if "keep(columns:" in line]
    return re.findall(r'"([^"]*)"', line)


def _quoted_literals(query: str) -> set[str]:
    """Return every double-quoted literal a rendered query carries."""
    return set(re.findall(r'"([^"]*)"', query))


def _disk_entry(**overrides: object) -> dict[str, object]:
    """Return one filesystem block of the plan 0.4.2 payload with named fields replaced."""
    entry = dict(_DEFAULT_DISK[0])
    entry.update(overrides)
    return entry


def _net_entry(**overrides: object) -> dict[str, object]:
    """Return one interface block of the plan 0.4.2 payload with named fields replaced."""
    entry = dict(_DEFAULT_NET[0])
    entry.update(overrides)
    return entry


def _metrics(
    *,
    cpu: Mapping[str, float] | None = _DEFAULT_CPU,
    mem: Mapping[str, float] | None = None,
    disk: Sequence[Mapping[str, object]] | None = None,
    net: Sequence[Mapping[str, object]] | None = None,
) -> dict[str, object]:
    """Return the ``metrics`` block of the plan 0.4.2 payload with named parts replaced.

    ``cpu=None`` omits the cpu block, which is what a report whose collection cycle carried
    no CPU reading looks like; an empty ``disk`` or ``net`` sequence leaves that family with
    no point at all.
    """
    block: dict[str, object] = {
        "mem": dict(mem) if mem is not None else dict(_DEFAULT_MEM),
        "disk": [dict(item) for item in (_DEFAULT_DISK if disk is None else disk)],
        "net": [dict(item) for item in (_DEFAULT_NET if net is None else net)],
    }
    if cpu is not None:
        block["cpu"] = dict(cpu)
    return block


def _report(
    *,
    host_id: str = HOST_ID,
    sequence: int = 1842,
    collected_at: datetime = COLLECTED_AT,
    clock_offset_ms: int = 0,
    metrics: Mapping[str, object] | None = None,
) -> AgentReport:
    """Return a validated ``AgentReport`` shaped like the plan 0.4.2 ingest payload."""
    payload: dict[str, object] = {
        "schema_version": 1,
        "host_id": host_id,
        "sequence": sequence,
        "collected_at": collected_at.isoformat().replace("+00:00", "Z"),
        "interval_seconds": 30,
        "clock_offset_ms": clock_offset_ms,
        "agent_version": "1.0.0",
        "metrics": dict(metrics) if metrics is not None else _metrics(),
        "inventory": {"hostname": "web-1", "fqdn": "web-1.eu-west-1.internal", "systemd": True},
        "services": [],
    }
    return AgentReport.model_validate(payload)


@dataclass(frozen=True, slots=True)
class _Point:
    """One rendered line of line protocol, split into the sections InfluxDB reads."""

    measurement: str
    tags: dict[str, str]
    fields: dict[str, str]
    timestamp_ns: int


def _pairs(tokens: Sequence[str]) -> dict[str, str]:
    pairs: dict[str, str] = {}
    for token in tokens:
        key, _, value = token.partition("=")
        pairs[key] = value
    return pairs


def _parse_line(line: str) -> _Point:
    """Split one rendered line ``measurement,tag=v,... field=v,... timestamp``.

    The fixture values this module renders carry no comma, space or equals sign, so the
    plain separators InfluxDB uses are unambiguous here.
    """
    head, fields_and_time = line.split(" ", 1)
    fields_text, timestamp_text = fields_and_time.rsplit(" ", 1)
    measurement, *tag_pairs = head.split(",")
    return _Point(
        measurement=measurement,
        tags=_pairs(tag_pairs),
        fields=_pairs(fields_text.split(",")),
        timestamp_ns=int(timestamp_text),
    )


def _rendered(points: Sequence[Any]) -> list[_Point]:
    """Render each point to line protocol and parse it back.

    ``build_points`` returns ``influxdb_client`` ``Point`` objects; this module reads them
    only through their own ``to_line_protocol()`` output, which is the wire text the store
    receives, and never through a private attribute.
    """
    return [_parse_line(point.to_line_protocol()) for point in points]


# ---------------------------------------------------------------------------------------
# Resolution: the three bucket boundaries — six-hour raw, 30-day 5m, hourly beyond
# ---------------------------------------------------------------------------------------


def test_the_window_limits_are_the_plan_retentions() -> None:
    """The three limits are the raw, five-minute and hourly bucket retentions."""
    assert timedelta(hours=6) == RAW_MAX_WINDOW
    assert timedelta(days=30) == FIVE_MINUTES_MAX_WINDOW
    assert timedelta(days=730) == MAX_WINDOW


def test_resolution_spellings_are_the_wire_literals() -> None:
    """``Resolution`` carries exactly the ``MetricResolution`` literals and no others."""
    assert {member.value for member in Resolution} == set(get_args(MetricResolution))
    assert {member.value for member in Resolution} == {"raw", "5m", "1h"}
    assert set(FAMILY_TAGS) == set(get_args(MetricFamily)) == {"cpu", "mem", "disk", "net"}


@pytest.mark.parametrize(
    ("width", "expected"),
    [
        pytest.param(timedelta(minutes=15), "raw", id="fifteen-minutes"),
        pytest.param(timedelta(hours=6), "raw", id="exactly-six-hours"),
        pytest.param(timedelta(hours=6, seconds=1), "5m", id="six-hours-plus-one-second"),
        pytest.param(timedelta(days=20), "5m", id="twenty-days"),
        pytest.param(timedelta(days=30), "5m", id="exactly-thirty-days"),
        pytest.param(timedelta(days=30, seconds=1), "1h", id="thirty-days-plus-one-second"),
        pytest.param(timedelta(days=60), "1h", id="sixty-days"),
        pytest.param(timedelta(days=730), "1h", id="exactly-the-730-day-retention"),
    ],
)
def test_choose_resolution_picks_the_bucket_the_plan_names(
    width: timedelta, expected: str, clock: Clock
) -> None:
    """The lower bucket owns each boundary (plan 0.4.4)."""
    clock.set(NOW)
    resolution = choose_resolution(clock.now - width, clock.now, now=clock.now)
    assert isinstance(resolution, Resolution)
    assert resolution.value == expected
    assert resolution == expected


def test_choose_resolution_refuses_a_window_wider_than_the_hourly_retention(clock: Clock) -> None:
    """A 731-day window is ``invalid_range``, never an empty series (plan 0.3.3)."""
    clock.set(NOW)
    with pytest.raises(AppError) as excinfo:
        choose_resolution(clock.now - timedelta(days=730, seconds=1), clock.now, now=clock.now)
    assert excinfo.value.code is ErrorCode.invalid_range
    assert excinfo.value.status_code == 422
    assert excinfo.value.details["max_days"] == 730


@pytest.mark.parametrize(
    ("start_offset", "stop_offset"),
    [
        pytest.param(timedelta(0), timedelta(0), id="zero-length"),
        pytest.param(timedelta(0), timedelta(seconds=-30), id="inverted-by-one-report"),
        pytest.param(timedelta(hours=-1), timedelta(hours=-2), id="inverted-by-an-hour"),
    ],
)
def test_choose_resolution_refuses_an_empty_or_inverted_window(
    start_offset: timedelta, stop_offset: timedelta, clock: Clock
) -> None:
    """``stop <= start`` is ``invalid_range``, including a zero-length window."""
    clock.set(NOW)
    with pytest.raises(AppError) as excinfo:
        choose_resolution(clock.now + start_offset, clock.now + stop_offset, now=clock.now)
    assert excinfo.value.code is ErrorCode.invalid_range
    assert excinfo.value.status_code == 422


def test_choose_resolution_clamps_a_future_stop_to_now(clock: Clock) -> None:
    """A stop after ``now`` is clamped, so it cannot stretch the window into a coarser bucket."""
    clock.set(NOW)
    # Forty days wide if the stop were not clamped; thirty minutes wide once it is.
    stop = clock.now + timedelta(days=40)
    assert choose_resolution(clock.now - timedelta(minutes=30), stop, now=clock.now) == "raw"


def test_choose_resolution_clamps_a_future_stop_onto_the_six_hour_boundary(clock: Clock) -> None:
    """Clamping lands on exactly six hours, which the raw bucket still owns."""
    clock.set(NOW)
    start = clock.now - RAW_MAX_WINDOW
    assert choose_resolution(start, clock.now + timedelta(days=1), now=clock.now) == "raw"


def test_choose_resolution_measures_a_zoned_and_a_naive_window_alike(clock: Clock) -> None:
    """An offset is converted to UTC and a naive value is read as UTC, never as local time."""
    clock.set(NOW)
    start = clock.now - timedelta(hours=7)
    zoned_start = start.astimezone(timezone(timedelta(hours=2)))
    assert choose_resolution(zoned_start, clock.now, now=clock.now) == "5m"
    naive_start = start.replace(tzinfo=None)
    naive_stop = clock.now.replace(tzinfo=None)
    assert choose_resolution(naive_start, naive_stop, now=clock.now) == "5m"


@pytest.mark.parametrize(
    ("resolution", "bucket_attribute"),
    [
        pytest.param(Resolution.raw, "influx_bucket_raw", id="raw"),
        pytest.param(Resolution.five_minutes, "influx_bucket_5m", id="5m"),
        pytest.param(Resolution.one_hour, "influx_bucket_1h", id="1h"),
    ],
)
def test_bucket_for_maps_each_resolution_to_the_configured_bucket(
    resolution: Resolution, bucket_attribute: str, settings: Settings
) -> None:
    """Bucket names are configuration (plan 0.4.7), answered for a member or its spelling."""
    expected = getattr(settings, bucket_attribute)
    assert bucket_for(resolution) == expected
    assert bucket_for(resolution.value) == expected


# ---------------------------------------------------------------------------------------
# metric_query: the per-family Flux pipeline and the series identity it carries
# ---------------------------------------------------------------------------------------


@pytest.mark.parametrize("family", ["cpu", "mem", "disk", "net"])
def test_metric_query_names_the_family_the_host_the_bucket_and_the_range(
    family: str, settings: Settings
) -> None:
    """A raw read names the measurement, the host, the raw bucket and the RFC3339 bounds."""
    query = metric_query(family, HOST_ID, NOW - timedelta(hours=1), NOW, Resolution.raw)
    assert query.startswith(f'from(bucket: "{settings.influx_bucket_raw}")')
    assert "range(start: 2026-05-04T11:00:00Z, stop: 2026-05-04T12:00:00Z)" in query
    assert query.count("_measurement ==") == 1
    assert f'|> filter(fn: (r) => r._measurement == "{family}")' in query
    assert query.count(f'r.host_id == "{HOST_ID}"') == 1
    assert query.count(HOST_ID) == 1
    assert sorted(_kept_columns(query)) == sorted(EXPECTED_KEEP_COLUMNS[family])
    assert '    |> sort(columns: ["_time"])' in query
    assert query.endswith('sort(columns: ["_time"])')
    assert "aggregateWindow" not in query


@pytest.mark.parametrize("family", ["cpu", "mem", "disk", "net"])
def test_metric_query_keeps_the_family_tag_columns_and_nothing_else(family: str) -> None:
    """``keep`` narrows the record to the identity, the value and the family's tag columns."""
    query = metric_query(family, HOST_ID, NOW - timedelta(hours=1), NOW, Resolution.raw)
    kept = _kept_columns(query)
    assert {"_time", "_value", "_field"} <= set(kept)
    for tag_column in EXPECTED_TAG_KEYS[family] - {"host_id"}:
        assert tag_column in kept
    assert sorted(kept) == sorted(EXPECTED_KEEP_COLUMNS[family])


def test_metric_query_pins_cpu_to_the_aggregate_series() -> None:
    """Only the ``cpu-total`` aggregate series may reach a chart (plan 0.4.4)."""
    query = metric_query("cpu", HOST_ID, NOW - timedelta(hours=1), NOW, Resolution.raw)
    assert '|> filter(fn: (r) => r.cpu == "cpu-total")' in query
    assert query.count("|> filter(") == 3


@pytest.mark.parametrize("family", ["mem", "disk", "net"])
def test_metric_query_filters_only_the_measurement_and_the_host_for_the_other_families(
    family: str,
) -> None:
    """No family but cpu carries a tag filter: the rest are identified by their kept tags."""
    query = metric_query(family, HOST_ID, NOW - timedelta(hours=1), NOW, Resolution.raw)
    assert query.count("|> filter(") == 2
    assert "r.cpu ==" not in query
    assert f'r._measurement == "{family}"' in query
    assert f'r.host_id == "{HOST_ID}"' in query


@pytest.mark.parametrize("family", ["cpu", "mem", "disk", "net"])
@pytest.mark.parametrize(
    ("resolution", "bucket_attribute"),
    [
        pytest.param(Resolution.raw, "influx_bucket_raw", id="raw"),
        pytest.param(Resolution.five_minutes, "influx_bucket_5m", id="five-minutes"),
        pytest.param(Resolution.one_hour, "influx_bucket_1h", id="one-hour"),
    ],
)
def test_metric_query_leaves_every_resolution_unwindowed(
    family: str, resolution: Resolution, bucket_attribute: str, settings: Settings
) -> None:
    """No chart read aggregates: each bucket already holds one point per interval or window.

    A five-minute or hourly point is stored at its window's start by the rollup tasks, so an
    ``aggregateWindow`` here would re-window it on the epoch grid and relabel it to the next
    window's stop.
    """
    start = NOW - timedelta(days=2)
    query = metric_query(family, HOST_ID, start, NOW, resolution)
    assert query.startswith(f'from(bucket: "{getattr(settings, bucket_attribute)}")')
    assert "aggregateWindow" not in query


def test_metric_query_renders_the_resolution_it_is_given(settings: Settings) -> None:
    """The same window renders differently only where the resolution decides."""
    start = NOW - timedelta(days=7)
    coarse = metric_query("mem", HOST_ID, start, NOW, Resolution.one_hour)
    medium = metric_query("mem", HOST_ID, start, NOW, Resolution.five_minutes)
    assert f'from(bucket: "{settings.influx_bucket_1h}")' in coarse
    assert f'from(bucket: "{settings.influx_bucket_5m}")' in medium
    differing = [
        line
        for line, other in zip(coarse.splitlines(), medium.splitlines(), strict=True)
        if line != other
    ]
    assert len(differing) == 1
    assert differing[0].startswith("from(bucket:")


def test_metric_query_takes_no_client_supplied_step() -> None:
    """``GET /hosts/{id}/metrics`` accepts no step, so the builder declares none (plan 0.7.3)."""
    parameters = list(inspect.signature(metric_query).parameters)
    assert parameters == ["family", "host_id", "start", "stop", "resolution"]
    assert "step" not in parameters


def test_no_builder_in_the_module_declares_a_step_parameter() -> None:
    """No function of the module accepts a step, a bucket or any other render override."""
    builders = {
        name: member for name, member in vars(queries_module).items() if inspect.isfunction(member)
    }
    assert "metric_query" in builders
    assert "availability_query" in builders
    for name, builder in builders.items():
        assert "step" not in inspect.signature(builder).parameters, name
        assert "bucket" not in inspect.signature(builder).parameters, name


def test_metric_query_accepts_the_wire_spelling_of_a_resolution(settings: Settings) -> None:
    """The spellings the API echoes back are accepted, not only the enum members."""
    query = metric_query("mem", HOST_ID, NOW - timedelta(days=2), NOW, "5m")
    assert query.startswith(f'from(bucket: "{settings.influx_bucket_5m}")')
    assert "aggregateWindow" not in query
    assert query.endswith('sort(columns: ["_time"])')


@pytest.mark.parametrize("host_id", HOSTILE_HOST_IDS)
def test_metric_query_refuses_a_host_id_that_is_not_a_ulid(host_id: str) -> None:
    """A quote, a pipe, a newline or a backslash cannot survive the ULID check."""
    with pytest.raises(AppError) as excinfo:
        metric_query("cpu", host_id, NOW - timedelta(hours=1), NOW, Resolution.raw)
    assert excinfo.value.code is ErrorCode.invalid_host_id
    assert excinfo.value.status_code == 422
    assert not host_id or host_id not in excinfo.value.message


def test_metric_query_interpolates_a_valid_ulid_exactly_once() -> None:
    """The host id appears once, in the host filter, and no other value varies per call."""
    query = metric_query("cpu", HOST_ID, NOW - timedelta(hours=1), NOW, Resolution.raw)
    assert len(HOST_ID) == 26
    assert query.count(HOST_ID) == 1
    assert f'r.host_id == "{HOST_ID}"' in query


def test_metric_query_renders_only_the_plan_vocabulary_as_literals(settings: Settings) -> None:
    """Every double-quoted literal is a bucket name, the host id, a family or a column name."""
    query = metric_query("disk", HOST_ID, NOW - timedelta(hours=1), NOW, Resolution.raw)
    assert _quoted_literals(query) == {
        settings.influx_bucket_raw,
        HOST_ID,
        "disk",
        "_time",
        "_value",
        "_field",
        "host_id",
        "device",
        "path",
        "fstype",
    }


def test_the_only_per_call_interpolated_value_of_a_metric_query_is_the_host_id() -> None:
    """Two hosts render one query that differs only at the validated id."""
    start, stop = NOW - timedelta(days=2), NOW
    for family in ("cpu", "mem", "disk", "net"):
        for resolution in Resolution:
            first = metric_query(family, HOST_ID, start, stop, resolution)
            second = metric_query(family, OTHER_HOST_ID, start, stop, resolution)
            assert first.replace(HOST_ID, "HOST-ID") == second.replace(OTHER_HOST_ID, "HOST-ID")


def test_metric_query_refuses_a_family_or_a_resolution_outside_the_closed_sets() -> None:
    """A family the agent never reports or a resolution outside the three is invalid input."""
    start, stop = NOW - timedelta(hours=1), NOW
    with pytest.raises(AppError) as family_error:
        metric_query("network", HOST_ID, start, stop, Resolution.raw)
    assert family_error.value.code is ErrorCode.validation_error
    assert family_error.value.status_code == 422
    with pytest.raises(AppError) as resolution_error:
        metric_query("cpu", HOST_ID, start, stop, "2m")
    assert resolution_error.value.code is ErrorCode.validation_error
    assert resolution_error.value.status_code == 422


@pytest.mark.parametrize(
    ("start_offset", "stop_offset"),
    [
        pytest.param(timedelta(0), timedelta(0), id="zero-length"),
        pytest.param(timedelta(0), timedelta(seconds=-30), id="inverted"),
        pytest.param(timedelta(days=-731), timedelta(0), id="wider-than-the-retention"),
    ],
)
def test_metric_query_refuses_a_window_the_store_cannot_answer(
    start_offset: timedelta, stop_offset: timedelta
) -> None:
    """The builder applies the same window rules as the resolution rule."""
    with pytest.raises(AppError) as excinfo:
        metric_query("mem", HOST_ID, NOW + start_offset, NOW + stop_offset, Resolution.raw)
    assert excinfo.value.code is ErrorCode.invalid_range


def test_metric_query_rounds_the_range_bounds_outward_to_whole_seconds() -> None:
    """The start floors and the stop rounds up, so no sample inside the window is dropped."""
    start = NOW - timedelta(hours=1) + timedelta(microseconds=250_000)
    stop = NOW.replace(microsecond=500_000)
    query = metric_query("mem", HOST_ID, start, stop, Resolution.raw)
    assert "range(start: 2026-05-04T11:00:00Z, stop: 2026-05-04T12:00:01Z)" in query


def _all_rendered_queries() -> dict[str, str]:
    """Return one render of every query shape this module can produce."""
    start, stop = NOW - timedelta(days=2), NOW
    queries = {
        f"metric:{family}:{resolution.value}": metric_query(
            family, HOST_ID, start, stop, resolution
        )
        for family in ("cpu", "mem", "disk", "net")
        for resolution in Resolution
    }
    queries["availability:one-host"] = availability_query([HOST_ID], start, stop)
    queries["availability:fleet"] = availability_query(
        [HOST_ID, OTHER_HOST_ID], NOW - timedelta(days=7), NOW
    )
    return queries


def test_no_built_query_carries_the_configured_influx_token(settings: Settings) -> None:
    """The token is the store's secret and belongs in no query text (plan 0.4.7)."""
    assert settings.influx_token
    queries = _all_rendered_queries()
    assert queries
    for name, query in queries.items():
        assert settings.influx_token not in query, name


# ---------------------------------------------------------------------------------------
# availability_query: the hourly count that reconciles contractual uptime (plan 0.4.6)
# ---------------------------------------------------------------------------------------


def test_availability_query_counts_cpu_samples_per_hour_for_the_hosts(settings: Settings) -> None:
    """One hourly count of the host's cpu samples, read from the hourly bucket."""
    query = availability_query([HOST_ID], NOW - timedelta(days=7), NOW)
    assert query.startswith(f'from(bucket: "{settings.influx_bucket_1h}")')
    assert "range(start: 2026-04-27T12:00:00Z, stop: 2026-05-04T12:00:00Z)" in query
    assert 'r._measurement == "cpu"' in query
    assert f'contains(value: r.host_id, set: ["{HOST_ID}"])' in query
    assert 'group(columns: ["host_id"])' in query
    assert "aggregateWindow(every: 1h, fn: count, createEmpty: false)" in query
    assert query.count(HOST_ID) == 1
    assert sorted(_kept_columns(query)) == ["_time", "_value", "host_id"]
    assert query.endswith('sort(columns: ["_time"])')
    assert query.count("from(bucket:") == 1


def test_availability_query_leaves_a_silent_hour_out() -> None:
    """``createEmpty: false`` is what turns a stalled agent into a gap rather than a zero."""
    query = availability_query([HOST_ID], NOW - timedelta(days=7), NOW)
    assert query.count("createEmpty: false") == 1
    assert "createEmpty: true" not in query
    assert "fn: count" in query
    assert "fn: mean" not in query


def test_availability_query_answers_a_short_window_from_the_hourly_bucket(
    settings: Settings,
) -> None:
    """A window of at most six hours reads the hourly bucket too: six hours is a chart mark."""
    start = NOW - RAW_MAX_WINDOW
    query = availability_query([HOST_ID], start, NOW)
    assert query.startswith(f'from(bucket: "{settings.influx_bucket_1h}")')
    assert settings.influx_bucket_raw not in query
    assert "aggregateWindow(every: 1h, fn: count, createEmpty: false)" in query


def test_availability_query_covers_a_fleet_in_one_query() -> None:
    """Every host is filtered together and grouped by ``host_id``, so one read answers all."""
    query = availability_query([HOST_ID, OTHER_HOST_ID], NOW - timedelta(days=7), NOW)
    assert f'set: ["{HOST_ID}", "{OTHER_HOST_ID}"]' in query
    assert 'group(columns: ["host_id"])' in query
    assert query.count("from(bucket:") == 1


def test_the_only_per_call_interpolated_value_of_the_availability_query_is_the_host_ids() -> None:
    """Two host sets render one query that differs only at the validated ids."""
    start, stop = NOW - timedelta(days=7), NOW
    first = availability_query([HOST_ID], start, stop)
    second = availability_query([OTHER_HOST_ID], start, stop)
    assert first.replace(HOST_ID, "HOST-ID") == second.replace(OTHER_HOST_ID, "HOST-ID")


@pytest.mark.parametrize("host_id", HOSTILE_HOST_IDS)
def test_availability_query_refuses_a_host_id_that_is_not_a_ulid(host_id: str) -> None:
    """One bad id in the set refuses the whole query, since Flux has no bind parameters."""
    with pytest.raises(AppError) as excinfo:
        availability_query([HOST_ID, host_id], NOW - timedelta(hours=1), NOW)
    assert excinfo.value.code is ErrorCode.invalid_host_id
    assert excinfo.value.status_code == 422
    assert not host_id or host_id not in excinfo.value.message


def test_availability_query_refuses_an_empty_host_set() -> None:
    """A query over no host would read as "nobody has samples", which reconciles nothing."""
    with pytest.raises(AppError) as excinfo:
        availability_query([], NOW - timedelta(hours=1), NOW)
    assert excinfo.value.code is ErrorCode.validation_error
    assert excinfo.value.status_code == 422


@pytest.mark.parametrize(
    ("start_offset", "stop_offset"),
    [
        pytest.param(timedelta(0), timedelta(0), id="zero-length"),
        pytest.param(timedelta(0), timedelta(seconds=-30), id="inverted"),
        pytest.param(timedelta(days=-731), timedelta(0), id="wider-than-the-retention"),
    ],
)
def test_availability_query_applies_the_same_window_rules(
    start_offset: timedelta, stop_offset: timedelta
) -> None:
    """An empty, inverted or over-wide window is ``invalid_range`` here too."""
    with pytest.raises(AppError) as excinfo:
        availability_query([HOST_ID], NOW + start_offset, NOW + stop_offset)
    assert excinfo.value.code is ErrorCode.invalid_range


# ---------------------------------------------------------------------------------------
# parse_window: the relative and absolute `from`/`to` query parameters
# ---------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("relative", "width"),
    [
        pytest.param("-30m", timedelta(minutes=30), id="thirty-minutes"),
        pytest.param("-1h", timedelta(hours=1), id="one-hour"),
        pytest.param("-6h", timedelta(hours=6), id="six-hours"),
        pytest.param("-24h", timedelta(hours=24), id="twenty-four-hours"),
        pytest.param("-7d", timedelta(days=7), id="seven-days"),
        pytest.param("-30d", timedelta(days=30), id="thirty-days"),
        pytest.param("-730d", timedelta(days=730), id="the-longest-look-back"),
        pytest.param("-1H", timedelta(hours=1), id="an-uppercase-unit"),
    ],
)
def test_parse_window_resolves_a_relative_look_back(
    relative: str, width: timedelta, clock: Clock
) -> None:
    """A relative ``from`` is subtracted from the injected now and ends there."""
    clock.set(NOW)
    start, stop = parse_window(relative, None, now=clock.now)
    assert stop == NOW
    assert stop - start == width
    assert start.utcoffset() == timedelta(0)
    assert stop.utcoffset() == timedelta(0)


def test_parse_window_defaults_to_the_six_hour_raw_window(clock: Clock) -> None:
    """Both parameters absent is the widest window the raw bucket answers (plan 0.4.4)."""
    clock.set(NOW)
    start, stop = parse_window(None, None, now=clock.now)
    assert stop == NOW
    assert stop - start == timedelta(hours=6)
    assert stop - start == RAW_MAX_WINDOW


def test_parse_window_anchors_the_default_width_at_an_explicit_stop(clock: Clock) -> None:
    """``to`` alone anchors the six-hour default at the caller's end."""
    clock.set(NOW)
    start, stop = parse_window(None, "2026-05-04T09:00:00Z", now=clock.now)
    assert stop == datetime(2026, 5, 4, 9, 0, tzinfo=UTC)
    assert stop - start == RAW_MAX_WINDOW
    assert stop < NOW


def test_parse_window_honours_an_explicit_iso_pair(clock: Clock) -> None:
    """Two ISO timestamps are used exactly as given, whatever the injected now is."""
    clock.set(NOW)
    start, stop = parse_window("2026-05-04T06:00:00Z", "2026-05-04T09:30:00Z", now=clock.now)
    assert start == datetime(2026, 5, 4, 6, 0, tzinfo=UTC)
    assert stop == datetime(2026, 5, 4, 9, 30, tzinfo=UTC)
    assert (start.utcoffset(), stop.utcoffset()) == (timedelta(0), timedelta(0))


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        pytest.param(
            "2026-05-04T08:00:00+02:00",
            datetime(2026, 5, 4, 6, 0, tzinfo=UTC),
            id="offset-converted-to-utc",
        ),
        pytest.param(
            "2026-05-04T06:00:00",
            datetime(2026, 5, 4, 6, 0, tzinfo=UTC),
            id="naive-read-as-utc",
        ),
        pytest.param(
            "2026-05-04T06:00:00.250000Z",
            datetime(2026, 5, 4, 6, 0, 0, 250000, tzinfo=UTC),
            id="fractional-seconds",
        ),
    ],
)
def test_parse_window_reads_every_iso_spelling_as_utc(
    raw: str, expected: datetime, clock: Clock
) -> None:
    """A ``Z`` suffix, an offset and a naive value all land on the same UTC instant."""
    clock.set(NOW)
    start, _ = parse_window(raw, "2026-05-04T09:30:00Z", now=clock.now)
    assert start == expected
    assert start.utcoffset() == timedelta(0)


MALFORMED_WINDOW_VALUES = (
    pytest.param("yesterday", id="a-word"),
    pytest.param("-1y", id="an-unknown-unit"),
    pytest.param("-1w", id="weeks-are-not-a-relative-unit"),
    pytest.param("1h", id="missing-sign"),
    pytest.param("2026-13-01", id="impossible-month"),
    pytest.param("2026-05-04T25:00:00Z", id="impossible-hour"),
    pytest.param("", id="empty"),
)


@pytest.mark.parametrize("value", MALFORMED_WINDOW_VALUES)
@pytest.mark.parametrize("parameter", ["from", "to"])
def test_parse_window_refuses_a_malformed_value(value: str, parameter: str, clock: Clock) -> None:
    """Unparseable input at either end of the window is ``invalid_range``, never a guess."""
    clock.set(NOW)
    frm, to = (value, None) if parameter == "from" else (None, value)
    with pytest.raises(AppError) as excinfo:
        parse_window(frm, to, now=clock.now)
    assert excinfo.value.code is ErrorCode.invalid_range
    assert excinfo.value.status_code == 422
    assert excinfo.value.details["parameter"] == parameter
    assert not value or value not in excinfo.value.message


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("-0h", id="zero-hours"),
        pytest.param("-0m", id="zero-minutes"),
        pytest.param("-731d", id="wider-than-the-hourly-retention"),
        pytest.param("-17545h", id="hours-beyond-730-days"),
    ],
)
def test_parse_window_refuses_a_look_back_outside_the_api_window(value: str, clock: Clock) -> None:
    """A zero or wider-than-730-day look-back is refused rather than clamped."""
    clock.set(NOW)
    with pytest.raises(AppError) as excinfo:
        parse_window(value, None, now=clock.now)
    assert excinfo.value.code is ErrorCode.invalid_range
    assert excinfo.value.details["parameter"] == "from"


@pytest.mark.parametrize(
    ("frm", "to"),
    [
        pytest.param("2026-05-04T09:00:00Z", "2026-05-04T06:00:00Z", id="from-after-to"),
        pytest.param("2026-05-04T09:00:00Z", "2026-05-04T09:00:00Z", id="zero-width-explicit"),
        pytest.param("-1h", "2026-05-04T11:00:00Z", id="relative-from-at-the-stop"),
    ],
)
def test_parse_window_refuses_an_inverted_or_empty_window(frm: str, to: str, clock: Clock) -> None:
    """A window that ends before it starts, or does not start, is ``invalid_range``."""
    clock.set(NOW)
    with pytest.raises(AppError) as excinfo:
        parse_window(frm, to, now=clock.now)
    assert excinfo.value.code is ErrorCode.invalid_range


# ---------------------------------------------------------------------------------------
# build_points: the InfluxDB line protocol of a report's metric points
# ---------------------------------------------------------------------------------------


def test_build_points_writes_one_point_per_family_and_per_series() -> None:
    """cpu and mem once each, one disk point per filesystem and one net point per interface."""
    report = _report(
        metrics=_metrics(
            disk=(
                _disk_entry(),
                _disk_entry(device="/dev/vdb1", path="/var", fstype="xfs"),
            ),
            net=(
                _net_entry(),
                _net_entry(interface="eth1"),
                _net_entry(interface="lo", recv_bps=0.0, sent_bps=0.0),
            ),
        )
    )
    rendered = _rendered(build_points(report))
    assert len(rendered) == 1 + 1 + 2 + 3
    assert [point.measurement for point in rendered] == [
        "cpu",
        "mem",
        "disk",
        "disk",
        "net",
        "net",
        "net",
    ]


def test_build_points_tags_each_point_with_exactly_the_plan_tag_set() -> None:
    """No measurement carries a tag beyond its own set, and every point carries ``host_id``."""
    rendered = _rendered(build_points(_report()))
    assert {point.measurement for point in rendered} == {"cpu", "mem", "disk", "net"}
    for point in rendered:
        assert set(point.tags) == EXPECTED_TAG_KEYS[point.measurement]
        assert point.tags["host_id"] == HOST_ID
        assert all(point.tags.values())


def test_build_points_tags_the_cpu_point_as_the_aggregate_series() -> None:
    """The single cpu series of a host is the ``cpu-total`` aggregate (plan 0.4.4)."""
    cpu_point = next(
        point for point in _rendered(build_points(_report())) if point.measurement == "cpu"
    )
    assert cpu_point.tags["cpu"] == "cpu-total"


def test_build_points_carries_the_filesystem_identity_on_each_disk_point() -> None:
    """``device``, ``path`` and ``fstype`` identify the disk series, in the report's order."""
    report = _report(
        metrics=_metrics(
            disk=(_disk_entry(), _disk_entry(device="/dev/vda2", path="/var", fstype="xfs"))
        )
    )
    disk_points = [
        point for point in _rendered(build_points(report)) if point.measurement == "disk"
    ]
    assert [(p.tags["device"], p.tags["path"], p.tags["fstype"]) for p in disk_points] == [
        ("/dev/vda1", "/", "ext4"),
        ("/dev/vda2", "/var", "xfs"),
    ]


def test_build_points_carries_the_interface_name_on_each_net_point() -> None:
    """``interface`` identifies the net series, in the report's order."""
    report = _report(metrics=_metrics(net=(_net_entry(), _net_entry(interface="eth1"))))
    net_points = [point for point in _rendered(build_points(report)) if point.measurement == "net"]
    assert [point.tags["interface"] for point in net_points] == ["eth0", "eth1"]


@pytest.mark.parametrize("family", ["cpu", "mem", "disk", "net"])
def test_build_points_writes_exactly_the_plan_fields_of_the_family(family: str) -> None:
    """The field keys are the plan's, and nothing outside them reaches the series."""
    rendered = _rendered(build_points(_report()))
    point = next(point for point in rendered if point.measurement == family)
    assert set(point.fields) == EXPECTED_FIELDS[family]


def test_build_points_renders_every_field_as_a_float() -> None:
    """An integer write would poison the series: every field renders as a bare float."""
    rendered = _rendered(build_points(_report()))
    for point in rendered:
        assert point.fields
        for name, value in point.fields.items():
            assert _FLOAT_LITERAL.fullmatch(value), f"{point.measurement}.{name}={value}"


def test_build_points_never_writes_the_derived_usage_total_field() -> None:
    """``usage_total`` is derived at alert evaluation and is stored by no point."""
    lines = [point.to_line_protocol() for point in build_points(_report())]
    assert "usage_total" not in "\n".join(lines)
    cpu_point = _parse_line(next(line for line in lines if line.startswith("cpu,")))
    assert "usage_total" not in cpu_point.fields
    assert "usage_idle" in cpu_point.fields


def test_build_points_stores_a_tmpfs_filesystem_like_any_other() -> None:
    """``tmpfs`` is excluded from alert evaluation, not from storage, and carries no marker."""
    report = _report(
        metrics=_metrics(
            disk=(_disk_entry(), _disk_entry(device="tmpfs", path="/run", fstype="tmpfs"))
        )
    )
    disk_points = [
        point for point in _rendered(build_points(report)) if point.measurement == "disk"
    ]
    assert [point.tags["fstype"] for point in disk_points] == ["ext4", "tmpfs"]
    assert disk_points[1].tags == {
        "host_id": HOST_ID,
        "device": "tmpfs",
        "path": "/run",
        "fstype": "tmpfs",
    }
    assert set(disk_points[1].fields) == EXPECTED_FIELDS["disk"]


@pytest.mark.parametrize(
    ("offset_ms", "shift"),
    [
        pytest.param(0, timedelta(0), id="no-offset"),
        pytest.param(5000, timedelta(seconds=5), id="five-seconds-ahead"),
        pytest.param(-2500, timedelta(seconds=-2.5), id="two-and-a-half-seconds-behind"),
    ],
)
def test_build_points_shifts_every_point_timestamp_by_the_clock_offset(
    offset_ms: int, shift: timedelta
) -> None:
    """Points land on the fleet clock: ``collected_at`` plus ``clock_offset_ms`` (plan 0.4.2)."""
    rendered = _rendered(build_points(_report(clock_offset_ms=offset_ms)))
    expected = _epoch_ns(COLLECTED_AT + shift)
    assert rendered
    for point in rendered:
        assert point.timestamp_ns == expected


def test_build_points_writes_the_collected_at_instant_when_the_offset_is_zero() -> None:
    """With no offset the timestamp is the host's own ``collected_at``."""
    rendered = _rendered(build_points(_report(clock_offset_ms=0)))
    assert {point.timestamp_ns for point in rendered} == {_epoch_ns(COLLECTED_AT)}


def test_build_points_keeps_consecutive_reports_thirty_seconds_apart() -> None:
    """A shift applies to every point, so the report cadence is preserved."""
    first = _rendered(build_points(_report(sequence=1, clock_offset_ms=5000)))
    second = _rendered(
        build_points(
            _report(
                sequence=2,
                collected_at=COLLECTED_AT + timedelta(seconds=30),
                clock_offset_ms=5000,
            )
        )
    )
    assert [b.timestamp_ns - a.timestamp_ns for a, b in zip(first, second, strict=True)] == [
        30_000_000_000
    ] * len(first)


def test_build_points_writes_no_point_for_an_empty_disk_or_net_list() -> None:
    """A host with no reported filesystem or interface yields only the cpu and mem points."""
    rendered = _rendered(build_points(_report(metrics=_metrics(disk=(), net=()))))
    assert [point.measurement for point in rendered] == ["cpu", "mem"]


def test_build_points_writes_no_cpu_point_when_the_report_carried_no_cpu_reading() -> None:
    """A collection cycle with no cpu reading leaves a gap rather than a zeroed point."""
    rendered = _rendered(build_points(_report(metrics=_metrics(cpu=None))))
    assert [point.measurement for point in rendered] == ["mem", "disk", "net"]


def test_build_points_substitutes_unknown_for_a_blank_tag_value() -> None:
    """An empty tag value fails the whole batch, so a blank one lands as ``unknown``."""
    report = _report(metrics=_metrics(net=(_net_entry(interface="   "),)))
    net_point = next(
        point for point in _rendered(build_points(report)) if point.measurement == "net"
    )
    assert net_point.tags["interface"] == "unknown"
    assert all(value for value in net_point.tags.values())
