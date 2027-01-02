"""Flux builders and the server-side resolution rule for chart and SLA reads.

``GET /api/v1/hosts/{id}/metrics`` answers one metric family for one host over a
window the caller names, and picks the bucket that answers that window itself
(plan 0.4.4): a window of at most six hours reads the raw bucket, at most 30
days the five-minute rollup, and anything longer the hourly one. The rule lives
here and nowhere else, so every screen gets the same resolution for the same
range and no client can ask for 30 days of 30-second samples. Neither this
module nor the route that calls it accepts a step, a bucket or a window
override: :func:`choose_resolution` takes a window and returns the bucket, and
:func:`metric_query` takes that bucket as the resolution it renders.

The availability reconciliation (:func:`availability_query`) reads the hourly
rollup bucket for every window, whatever its width: the plan fixes the derived
availability series at a ``count()`` over ``cpu`` at 1h resolution (plan 0.7.2)
and sends SLA and long-range availability reads to the hourly bucket, whose
730-day retention is this read's ceiling (plan 0.4.4). Each stored hourly point
is itself an hourly mean, so the count is 1 for an hour that has data, and a
silent hour produces no record at all rather than a zero. The six-hour
:data:`RAW_MAX_WINDOW` boundary below belongs to chart reads alone.

A rollup read returns its bucket's stored points as stored. Both rollup buckets
are filled by the Flux tasks in ``app.influx.tasks``, which write one
already-aggregated point per window, so re-aggregating a rollup here would
corrupt the series rather than summarise it: Flux's ``aggregateWindow`` aligns
its windows to the epoch grid, treats them as half-open ``[start, stop)`` and
labels each result with the window's stop by default. A stored rollup point
sits exactly on a grid boundary, so it would fall into the window starting at
its own timestamp and come back stamped with that window's stop — five minutes
later, an hour in the hourly bucket — while the request's own stop, which is
rarely on the grid, would cut the newest window short and relabel that point to
the stop the caller named. The rollup bucket already answers at the resolution
the rule chose, so :func:`metric_query` ranges, filters, keeps and sorts its
points and aggregates nothing; only the availability count
(:func:`availability_query`) aggregates, reducing the hourly bucket's stored
points to one count per hour for the reconciliation figure.

The module is pure: it performs no I/O, opens no client, starts no query and
touches no session. ``app.influx.client`` runs the strings built here. It
imports ``app.settings`` inside :func:`bucket_for` only, so importing this
module succeeds with no ``FLEETVIEW_*`` variable set and constructs no
configuration.

Two rules bound what may be interpolated into a Flux string. Flux has no bind
parameters, so every value in a rendered query arrives as text. ``host_id`` is
the only value that varies per call — one id for a chart, a set of them for the
availability reconciliation — and each is validated against the shared ULID type
before it reaches a string; the measurement, the aggregate tag value and every
column name come from constants in this module. A bucket name is
configuration, and it is validated where it is configured rather than escaped
here: ``app.settings.validate_influx_bucket_name`` admits only 1 to 64
characters of letters, digits, ``_``, ``-`` and ``.`` (plan 0.4.7), so a name
holding a quote, a backslash or whitespace is a configuration error named at
process start. Escaping it at this end would instead repair one renderer and
leave the malformed name in the rollup task bodies, which interpolate the same
names, and would turn an operator's mistake into a query that parses to
something other than the bucket they meant. :func:`bucket_for` passes the name
it reads through the same rule, because a mapping supplied outside the settings
object — patched in a test, assembled by a caller — never met the settings
validators. No tag value a host reports — a device name, a mount path, a
filesystem type, an interface name — is ever interpolated: those appear only as
filter results and as kept columns. A later edit that interpolates a tag or
field name taken from a report must not be accepted.

The failures raised here are the caller's mistakes and nothing else:
``invalid_range`` for a window that is inverted, empty or wider than the hourly
bucket's 730-day retention, ``invalid_host_id`` for an id that is not a ULID,
and ``validation_error`` for a family, a resolution, an empty host-id set, a
bucket mapping outside the closed sets or a configured bucket name that cannot
be rendered into a Flux string literal. A store that cannot be reached is
``storage_unavailable`` from
``app.influx.client``, and is never converted here into an empty series: an
empty series reads as a quiet host (plan 0.3.3).

An empty answer and an empty series are different statements, and the reader of
a response keeps them apart. The queries here are rendered for the window the
caller named whether or not the host reported in it, so a window with no samples
comes back as no series at all and the chart says so; a store that cannot be
reached is an error, not that shape. A consumer turning records into chart
points drops a record whose value is null or non-finite rather than emitting a
point for it, because a point's value is a finite float and a NaN would
serialise to JSON no browser can parse. ``createEmpty: false`` on the
availability count is what stops a silent hour from producing such a point in
the first place.

The unit suite in ``backend/tests/unit`` mirrors the module surface against this
contract: the resolution boundaries at exactly six hours and exactly 30 days,
the injected clock on every window calculation, the rendered pipelines byte for
byte, the injection refusal on ``host_id``, the absence of any aggregate in a
chart read at any resolution, and the absence of any bucket name, derived field
name or empty-window aggregate in this file.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Final

from pydantic import TypeAdapter, ValidationError

from app.schemas.common import ULID, AppError, ErrorCode
from app.schemas.metrics import MetricFamily

__all__ = [
    "FAMILY_TAGS",
    "FIVE_MINUTES_MAX_WINDOW",
    "MAX_WINDOW",
    "RAW_MAX_WINDOW",
    "Resolution",
    "availability_query",
    "bucket_for",
    "choose_resolution",
    "metric_query",
    "parse_window",
]

# The window widths of plan 0.4.4, each tied to the retention of the bucket that
# answers it: the raw bucket keeps 30-second samples for 30 days, the
# five-minute rollup for 180 days and the hourly rollup for 730. A read of at
# most six hours is answered from raw samples, one of at most 30 days from the
# five-minute bucket, and anything wider from the hourly bucket — which is the
# longest retention the store has, so a wider request is refused rather than
# answered with a silently truncated series.
RAW_MAX_WINDOW: Final[timedelta] = timedelta(hours=6)
FIVE_MINUTES_MAX_WINDOW: Final[timedelta] = timedelta(days=30)
MAX_WINDOW: Final[timedelta] = timedelta(days=730)

# The tag columns that identify one series of each family, in the order the
# caller groups records by (plan 0.4.4). Memory is a single whole-host series
# and has no tag of its own; cpu carries the one aggregate tag, which
# `metric_query` also filters on so a per-core series can never reach a chart;
# disk carries one series per filesystem and net one per interface. These are
# column *names* only — the values a host reports stay in the data.
FAMILY_TAGS: Final[dict[str, tuple[str, ...]]] = {
    "cpu": ("cpu",),
    "mem": (),
    "disk": ("device", "path", "fstype"),
    "net": ("interface",),
}

_CPU_FAMILY: Final[str] = "cpu"
_CPU_TAG_COLUMN: Final[str] = "cpu"
_CPU_TOTAL: Final[str] = "cpu-total"
_CPU_SAMPLE_FIELD: Final[str] = "usage_idle"
_HOST_ID_COLUMN: Final[str] = "host_id"
_TIME_COLUMN: Final[str] = "_time"
_VALUE_COLUMN: Final[str] = "_value"
_FIELD_COLUMN: Final[str] = "_field"
_BASE_COLUMNS: Final[tuple[str, ...]] = (_TIME_COLUMN, _VALUE_COLUMN, _FIELD_COLUMN)

# One hour of the cpu series counted for the availability reconciliation, read
# from the hourly rollup bucket: each stored point there is itself an hourly
# mean, so the count is 1 for an hour that has data and a silent hour produces
# no record at all.
_AVAILABILITY_WINDOW: Final[str] = "1h"

# The relative forms a caller may send as `from` (plan 0.7.3): a negative offset
# in minutes, hours or days. Case-insensitive so `-1H` is the same request.
_RELATIVE_WINDOW = re.compile(r"^-(?P<count>\d+)(?P<unit>[mhd])$", re.IGNORECASE)
_UNIT_SECONDS: Final[dict[str, int]] = {"m": 60, "h": 3600, "d": 86_400}
_MAX_LOOKBACK_SECONDS: Final[int] = int(MAX_WINDOW.total_seconds())

# The RFC3339 spelling Flux reads as a time literal, at whole seconds: samples
# arrive at a 30-second cadence, so a whole-second bound widens a range
# predicate by less than a second and costs no precision, provided each end
# rounds the way the predicate needs. The start is floored, which reaches back
# by less than a second before the window the caller named; the stop is rounded
# up, because Flux excludes the stop bound it renders and a truncated stop drops
# every sample inside the window's final partial second — which is where a
# sample lands whenever `clock_offset_ms` leaves a millisecond remainder.
_FLUX_TIME_FORMAT: Final[str] = "%Y-%m-%dT%H:%M:%SZ"

# One adapter for the whole module: building it per call would re-compile the
# ULID pattern on every chart read.
_ULID_ADAPTER: TypeAdapter[str] = TypeAdapter(ULID)


class Resolution(StrEnum):
    """The bucket a chart or an SLA read is answered from.

    The values are the resolution spellings the API echoes back and the
    dashboard types (``"raw"``, ``"5m"``, ``"1h"``) — exactly the three strings
    ``MetricResolution`` in ``app.schemas.metrics`` validates against, so a
    response built with a member serialises without translation. The member
    names read as durations in Python while the wire stays short. The values are
    also the keys of ``app.settings.Settings.influx_buckets``, which is what
    :func:`bucket_for` looks a bucket name up by.
    """

    raw = "raw"
    five_minutes = "5m"
    one_hour = "1h"


# The environment variable each resolution's bucket name is configured through
# (plan 0.4.7), named in the refusal so an operator knows which one to correct.
_BUCKET_ENV_KEYS: Final[dict[Resolution, str]] = {
    Resolution.raw: "FLEETVIEW_INFLUX_BUCKET_RAW",
    Resolution.five_minutes: "FLEETVIEW_INFLUX_BUCKET_5M",
    Resolution.one_hour: "FLEETVIEW_INFLUX_BUCKET_1H",
}


def _as_utc(moment: datetime) -> datetime:
    """Return ``moment`` in UTC, reading a naive value as UTC.

    ``UtcDatetime`` refuses a naive timestamp on the wire, but a value that
    reached this module from a query parameter can still be naive, and reading
    it as the server's local time would shift the window by an operator's
    timezone offset.
    """
    if moment.tzinfo is None or moment.utcoffset() is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def _reference_now(now: datetime | None) -> datetime:
    """Return the UTC instant a window is measured against."""
    return datetime.now(tz=UTC) if now is None else _as_utc(now)


def _rfc3339(moment: datetime) -> str:
    """Render ``moment`` as the RFC3339 UTC literal a range ``start`` reads, floored.

    Flooring to the whole second is what a start wants: it reaches back by less
    than a second before the instant the caller named and never past the window.
    A stop bound must not use this renderer — see :func:`_rfc3339_ceiling`.
    """
    return _as_utc(moment).strftime(_FLUX_TIME_FORMAT)


def _rfc3339_ceiling(moment: datetime) -> str:
    """Render ``moment`` as the RFC3339 UTC literal a range ``stop`` reads, rounded up.

    Flux's ``range`` stop excludes the instant it renders, so truncating it to
    the whole second would drop every sample inside the final partial second of
    the window the caller named. Samples routinely carry milliseconds —
    ``app.influx.client.build_points`` shifts the host's ``collected_at`` by
    ``clock_offset_ms`` — so that second is where the newest sample usually
    lands. A moment already on a whole second renders as it stands; one with a
    fraction rounds up to the next whole second, which widens the range past the
    window by less than a second and never loses a sample inside it.
    """
    utc = _as_utc(moment)
    floored = utc.replace(microsecond=0)
    if floored < utc:
        floored += timedelta(seconds=1)
    return floored.strftime(_FLUX_TIME_FORMAT)


def _validated_host_id(host_id: str) -> str:
    """Return ``host_id`` when it is a canonical ULID, or raise ``invalid_host_id``.

    The Flux counterpart of the no-free-text rule (plan 0.4.3): Flux has no bind
    parameters, so the only way a value reaches a rendered query is
    interpolation, and ``host_id`` is the one interpolated value in this module.
    Checking it against the shared ULID pattern is what makes that safe — a
    quote, a pipe, a backslash or an expression cannot survive the character
    class. An edit that interpolates a tag value or a field name has no such
    guard and must not be made.

    The rejected value is never echoed into the message: it is attacker-supplied
    text and the message would carry it into a log line or an error body.
    """
    try:
        return _ULID_ADAPTER.validate_python(host_id)
    except ValidationError as error:
        raise AppError(
            code=ErrorCode.invalid_host_id,
            message="host_id must be a 26-character uppercase ULID",
            status_code=422,
        ) from error


def _validated_resolution(resolution: Resolution) -> Resolution:
    """Return ``resolution`` as a member of :class:`Resolution`, or refuse it.

    A ``StrEnum`` is a string, so a caller may hand this module the bare
    spelling the API echoes (``"5m"``); it compares and hashes equal to the
    member, which is why the lookup tables here answer for either. The check
    keeps anything outside the closed set away from a bucket lookup.
    """
    try:
        return Resolution(resolution)
    except ValueError as error:
        raise AppError(
            code=ErrorCode.validation_error,
            message="resolution must be one of raw, 5m, 1h",
            status_code=422,
            details={"allowed": [member.value for member in Resolution]},
        ) from error


def _flux_string_list(values: tuple[str, ...]) -> str:
    """Render ``values`` as a Flux array of string literals."""
    return "[" + ", ".join(f'"{value}"' for value in values) + "]"


def _check_window(begin: datetime, end: datetime) -> timedelta:
    """Return the width of a UTC window, refusing an empty, inverted or too wide one.

    A window the store cannot answer is an ``invalid_range`` failure rather than
    an empty series: the dashboard shows an empty series as "the host reported
    nothing", which is a different claim from "the request was impossible"
    (plan 0.7.5).
    """
    if end <= begin:
        raise AppError(
            code=ErrorCode.invalid_range,
            message="the requested window ends before it starts",
            status_code=422,
        )
    span = end - begin
    if span > MAX_WINDOW:
        raise AppError(
            code=ErrorCode.invalid_range,
            message="the requested window is wider than the 730-day retention of the hourly bucket",
            status_code=422,
            details={"max_days": MAX_WINDOW.days},
        )
    return span


def bucket_for(resolution: Resolution) -> str:
    """Return the configured bucket name that answers ``resolution``.

    The names come from ``Settings.influx_buckets`` and are never spelled in
    this module: the local stack, a deployment and an operator renaming a bucket
    all configure them through the ``FLEETVIEW_INFLUX_BUCKET_*`` variables (plan
    0.4.7), so a literal here would silently diverge from the store the backend
    writes to.

    A name is returned only when Flux can carry it: the string literal this
    module renders from it is unescaped, so a quote, a backslash or whitespace
    would produce a malformed query whose only symptom is an opaque
    ``storage_unavailable``. ``app.settings`` refuses such a name at process
    start; this re-check catches a mapping that never met those validators.

    ``get_settings`` is imported inside the function on purpose: importing this
    module must not pull in the configuration layer, and a test that patches the
    settings provider sees the patch take effect at the call.
    """
    from app.settings import get_settings, validate_influx_bucket_name

    resolved = _validated_resolution(resolution)
    buckets = get_settings().influx_buckets
    name = buckets.get(resolved.value, "")
    if not name.strip():
        raise AppError(
            code=ErrorCode.validation_error,
            message=(
                f"settings have no usable InfluxDB bucket for the {resolved.value!r} resolution"
            ),
            details={"bucket_key": resolved.value},
        )
    try:
        return validate_influx_bucket_name(name, _BUCKET_ENV_KEYS[resolved])
    except ValueError as error:
        # The validator's message names the variable and never echoes the
        # rejected name, which is operator input.
        raise AppError(
            code=ErrorCode.validation_error,
            message=str(error),
            details={"bucket_key": resolved.value},
        ) from error


def choose_resolution(
    start: datetime,
    stop: datetime,
    *,
    now: datetime | None = None,
) -> Resolution:
    """Pick the bucket that answers a read of ``start`` to ``stop`` (plan 0.4.4).

    The rule, in order: both ends are normalised to UTC; a ``stop`` later than
    ``now`` is clamped to ``now``, so a client asking for "until tomorrow"
    cannot stretch its window into a coarser bucket; a window that is empty,
    inverted or wider than 730 days raises ``invalid_range``. Then a window of
    at most six hours is answered from the raw bucket, one of at most 30 days
    from the five-minute rollup and anything wider from the hourly rollup.

    The lower bucket owns each boundary: exactly six hours is raw and six hours
    plus a second is five-minute; exactly 30 days is five-minute and 30 days
    plus a second is hourly. ``now`` is keyword-only and injectable so no test
    depends on the wall clock.
    """
    begin = _as_utc(start)
    end = _as_utc(stop)
    reference = _reference_now(now)
    if end > reference:
        end = reference
    span = _check_window(begin, end)
    if span <= RAW_MAX_WINDOW:
        return Resolution.raw
    if span <= FIVE_MINUTES_MAX_WINDOW:
        return Resolution.five_minutes
    return Resolution.one_hour


def metric_query(
    family: MetricFamily,
    host_id: str,
    start: datetime,
    stop: datetime,
    resolution: Resolution,
) -> str:
    """Return the Flux query for one metric family of one host over a window.

    ``resolution`` is the one :func:`choose_resolution` chose. This function
    never chooses it, and there is no parameter through which a caller could
    name a step or a bucket instead.

    The pipeline reads ``bucket_for(resolution)``, ranges over ``start`` to
    ``stop``, and filters to the measurement and the host — plus, for cpu only,
    to the ``cpu-total`` aggregate tag, which is what keeps per-core series out
    of a chart (plan 0.4.4 excludes them deliberately). No resolution carries an
    aggregate: the raw bucket holds one point per report interval and each
    rollup bucket holds one already-aggregated point per window, written
    start-labelled by the tasks in ``app.influx.tasks``. Wrapping a rollup read
    in ``aggregateWindow`` would re-window those stored points on the epoch grid
    and relabel every one of them to the next window's stop, so the rollup
    bucket's points are returned as stored and the resolution is the bucket.

    ``keep`` names ``_time``, ``_value``, ``_field``, ``host_id`` and the
    family's tag columns, because the caller groups records into series by
    ``_field`` and tag value. No field is enumerated: a chart wants every field
    of a family and the record's ``_field`` names it. The derived CPU total an
    alert rule evaluates is computed at evaluation time and is not a stored
    field, so no family query could ask for it. The closing ``sort`` is
    unconditional, so a chart never receives out-of-order points.
    """
    if family not in FAMILY_TAGS:
        raise AppError(
            code=ErrorCode.validation_error,
            message="family must be one of cpu, mem, disk, net",
            status_code=422,
            details={"allowed": sorted(FAMILY_TAGS)},
        )
    # Flux has no bind parameters, so every value in this query is text. host_id
    # is the only value that varies and it is validated here, before it reaches
    # the string; the measurement, the aggregate tag value and every column name
    # below are constants of this module. A tag value a host reports is a filter
    # result and a kept column, never query text.
    validated_host = _validated_host_id(host_id)
    resolved = _validated_resolution(resolution)
    begin = _as_utc(start)
    end = _as_utc(stop)
    _check_window(begin, end)

    columns = (*_BASE_COLUMNS, _HOST_ID_COLUMN, *FAMILY_TAGS[family])
    lines = [
        f'from(bucket: "{bucket_for(resolved)}")',
        f"    |> range(start: {_rfc3339(begin)}, stop: {_rfc3339_ceiling(end)})",
        f'    |> filter(fn: (r) => r._measurement == "{family}")',
        f'    |> filter(fn: (r) => r.{_HOST_ID_COLUMN} == "{validated_host}")',
    ]
    if family == _CPU_FAMILY:
        lines.append(f'    |> filter(fn: (r) => r.{_CPU_TAG_COLUMN} == "{_CPU_TOTAL}")')
    lines.append(f"    |> keep(columns: {_flux_string_list(columns)})")
    lines.append(f'    |> sort(columns: ["{_TIME_COLUMN}"])')
    return "\n".join(lines)


def availability_query(host_ids: Sequence[str], start: datetime, stop: datetime) -> str:
    """Return the availability reconciliation series for a set of hosts over a window.

    The figure reconciles the contractual uptime the SLA report computes from
    ``host_status_events``: it is displayed beside that figure and never
    reported in its place (plan 0.4.6). The query is an hourly ``count()`` of
    each host's cpu samples, and one query answers the whole report: the hosts
    are filtered together with ``contains(value: r.host_id, set: [...])`` and
    the records are grouped by ``host_id``, so every record carries the host its
    hourly count belongs to and a fleet-wide report costs one store query
    however many hosts it covers.

    The query reads the hourly rollup bucket whatever width the window has: the
    plan fixes the derived availability series at a ``count()`` over ``cpu`` at
    1h resolution (plan 0.7.2) and sends SLA and long-range availability reads
    to the hourly bucket, whose 730-day retention is also this read's ceiling
    (plan 0.4.4). Every stored point there is itself an hourly mean, so the count
    is 1 for an hour the host reported in, and the same hour reads the same at
    any width — :data:`RAW_MAX_WINDOW` is a chart boundary
    (:func:`choose_resolution`) and does not apply to this read.

    ``count()`` rather than ``mean()`` is the point of the query: an hour the
    host was silent produces a missing point, never a zero, so a gap in
    availability cannot be mistaken for a quiet host. The ``createEmpty: false``
    window is what leaves the silent hour out instead of writing a zero into it.

    Every host id is validated exactly as :func:`metric_query` validates its one,
    and the window as :func:`choose_resolution` does, including the 730-day
    ceiling of the hourly bucket. A selection that names no host is
    ``validation_error``: a query over an empty set would read as "every host has
    no samples", which is not a reconciliation of anything.
    """
    if not host_ids:
        raise AppError(
            code=ErrorCode.validation_error,
            message="at least one host id is required to build the availability query",
            status_code=422,
        )
    # Flux has no bind parameters, so every value in this query is text. Each host
    # id is validated here, before it reaches the string; the measurement, the
    # field name and every column name below are constants of this module.
    validated_hosts = tuple(_validated_host_id(host_id) for host_id in host_ids)
    begin = _as_utc(start)
    end = _as_utc(stop)
    _check_window(begin, end)
    # The reconciliation count always reads the hourly rollup bucket, whatever width the
    # window has: the plan fixes the derived availability series at a count() over cpu at
    # 1h resolution (plan 0.7.2) and sends SLA availability to the hourly bucket (plan
    # 0.4.4). RAW_MAX_WINDOW bounds a chart read only, never this one.
    resolution = Resolution.one_hour
    condition = (
        f'r._measurement == "{_CPU_FAMILY}"'
        f" and contains(value: r.{_HOST_ID_COLUMN}, set: {_flux_string_list(validated_hosts)})"
        f' and r.{_FIELD_COLUMN} == "{_CPU_SAMPLE_FIELD}"'
    )
    return "\n".join(
        [
            f'from(bucket: "{bucket_for(resolution)}")',
            f"    |> range(start: {_rfc3339(begin)}, stop: {_rfc3339_ceiling(end)})",
            f"    |> filter(fn: (r) => {condition})",
            f"    |> group(columns: {_flux_string_list((_HOST_ID_COLUMN,))})",
            (
                f"    |> aggregateWindow(every: {_AVAILABILITY_WINDOW}, "
                "fn: count, createEmpty: false)"
            ),
            (
                f"    |> keep(columns: "
                f"{_flux_string_list((_HOST_ID_COLUMN, _TIME_COLUMN, _VALUE_COLUMN))})"
            ),
            f'    |> sort(columns: ["{_TIME_COLUMN}"])',
        ]
    )


def parse_window(
    frm: str | None,
    to: str | None,
    *,
    now: datetime | None = None,
) -> tuple[datetime, datetime]:
    """Resolve the ``from`` and ``to`` query parameters into an aware UTC pair.

    ``frm`` accepts an ISO-8601 timestamp or the plan's relative forms
    (``-30m``, ``-1h``, ``-6h``, ``-24h``, ``-7d``, ``-30d``), which are
    subtracted from ``now``; a zero look-back or one wider than 730 days is
    refused. ``to`` is an ISO-8601 timestamp only: a relative offset there would
    anchor a window at neither end an operator could predict.

    Both ends are parsed with ``datetime.fromisoformat``, which reads the
    trailing ``Z`` of the timestamps this API emits. A naive value is read as
    UTC rather than as the server's local time, because a browser may send a
    bare local string while every stored and recorded timestamp is UTC (plan
    0.7.2); an aware value carrying an offset is converted rather than refused.

    Both parameters absent is the default window: six hours wide and ending at
    ``now``, the widest window the raw bucket answers. ``to`` alone anchors the
    same width at the caller's end. Unparseable input, or a window that turns
    out empty or inverted, raises ``invalid_range``. ``now`` is keyword-only and
    injectable so no test depends on the wall clock.
    """
    reference = _reference_now(now)
    stop = reference if to is None else _parse_timestamp(to, parameter="to")
    start = stop - RAW_MAX_WINDOW if frm is None else _parse_from_parameter(frm, reference)
    if stop <= start:
        raise AppError(
            code=ErrorCode.invalid_range,
            message="the requested window ends before it starts",
            status_code=422,
        )
    return start, stop


def _parse_from_parameter(value: str, reference: datetime) -> datetime:
    """Resolve the ``from`` parameter: a relative look-back or an ISO timestamp."""
    match = _RELATIVE_WINDOW.match(value.strip())
    if match is None:
        return _parse_timestamp(value, parameter="from")
    seconds = int(match.group("count")) * _UNIT_SECONDS[match.group("unit").lower()]
    if seconds <= 0 or seconds > _MAX_LOOKBACK_SECONDS:
        raise AppError(
            code=ErrorCode.invalid_range,
            message="the from look-back must be greater than zero and at most 730 days",
            status_code=422,
            details={"parameter": "from", "max_days": MAX_WINDOW.days},
        )
    return reference - timedelta(seconds=seconds)


def _parse_timestamp(value: str, *, parameter: str) -> datetime:
    """Parse one ISO-8601 window parameter into UTC, or raise ``invalid_range``.

    ``parameter`` names the refused end in the error details so a client can
    tell which half of its window was rejected. The rejected text is not echoed:
    it is attacker-supplied and its only fate here would be a log line.
    """
    text = value.strip()
    if not text:
        raise AppError(
            code=ErrorCode.invalid_range,
            message=f"the {parameter} parameter is empty",
            status_code=422,
            details={"parameter": parameter},
        )
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as error:
        raise AppError(
            code=ErrorCode.invalid_range,
            message=f"the {parameter} parameter is not an ISO-8601 timestamp",
            status_code=422,
            details={"parameter": parameter},
        ) from error
    return _as_utc(parsed)
