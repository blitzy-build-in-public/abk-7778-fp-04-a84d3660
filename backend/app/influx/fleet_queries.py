"""Fleet-wide Flux builders: one query answers every host of one family.

The fleet overview reads the newest sample of the cpu, memory and disk families
and a CPU trend for every host it lists. Issued one host at a time that costs
four store reads per host, so the request count and the Flux query count grow
linearly with the fleet: at 200 hosts one 15-second poll cycle would issue
roughly a thousand queries from a single open tab. The two builders here render
the same three newest samples and the same trend as *four* queries in total,
however many hosts the fleet holds — the hosts are filtered together with
``contains(value: r.host_id, set: [...])``, the predicate
:func:`app.influx.queries.availability_query` already uses, and each record
keeps the ``host_id`` column so the caller can attribute it to its host.

The single-host builders' choices are reused rather than restated, save for the
aggregate a rollup trend read carries, which is this module's own:

* **Which bucket answers a window.** The trend builder takes the
  :class:`~app.influx.queries.Resolution` that
  :func:`app.influx.queries.choose_resolution` picked for the caller's window
  (plan 0.4.4) and asks :func:`app.influx.queries.bucket_for` for the bucket
  name: a window of at most six hours reads the raw bucket, at most 30 days the
  five-minute rollup, anything wider the hourly one. There is no second
  resolution rule and no bucket literal here — bucket names are configuration
  (plan 0.4.7) — and nothing in this module accepts a step, a bucket or a window
  override.
* **What the pipeline renders.** The measurement, the field name and every tag
  column come from constants of this module (``cpu``/``usage_idle``/``cpu-total``
  for cpu, ``mem``/``used_percent``, ``disk``/``used_percent`` with its ``path``
  tag) and never from caller text. The trend builder adds
  ``aggregateWindow(every: <5m|1h>, fn: mean, createEmpty: false)`` for a
  five-minute or hourly read, and a raw read carries no aggregate because the raw
  bucket already holds one point per report interval. By contrast,
  :func:`app.influx.queries.metric_query` adds none at any resolution and returns
  the rollup buckets' stored points as stored.
  The window bounds render as the same RFC3339 UTC literals that module uses:
  the start floored to the whole second, the stop rounded up so Flux's exclusive
  stop bound cannot drop a sample inside the window's final partial second.
* **What may be interpolated.** Flux has no bind parameters, so every value in a
  rendered query arrives as text. The host ids are the only values that vary per
  call, and each is validated against the shared ULID type before it reaches the
  string; a tag value a host reports — a mount path, a device name — appears only
  as a kept column, never as query text. A later edit that interpolates a tag or
  a field name taken from a report must not be accepted.

The failures raised here are the caller's mistakes and nothing else:
``invalid_host_id`` for an id that is not a canonical ULID, ``invalid_range`` for
an inverted or over-wide window and ``validation_error`` for an empty host-id
set, a family outside the closed set or a resolution outside the three buckets.
A query over an empty host set would read as "every host has no samples", which
is not a fleet-wide read of anything, so it is refused rather than rendered.

The module is pure: it performs no I/O, opens no client, starts no query and
touches no session. ``app.influx.client`` runs the strings built here, and
``app.influx.queries.bucket_for`` reads the configured bucket name at call time.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Final

from pydantic import TypeAdapter, ValidationError

from app.influx.queries import MAX_WINDOW, Resolution, bucket_for
from app.schemas.common import ULID, AppError, ErrorCode

__all__ = ["fleet_latest_query", "fleet_trend_query"]

# The measurements, fields and tags the fleet reads filter on (plan 0.4.4). They
# are column and value *names* only: the values a host reports stay in the data,
# as kept tag columns the caller groups by.
_CPU_FAMILY: Final[str] = "cpu"
_CPU_SAMPLE_FIELD: Final[str] = "usage_idle"
_CPU_TAG_COLUMN: Final[str] = "cpu"
_CPU_TOTAL: Final[str] = "cpu-total"
_MEM_FAMILY: Final[str] = "mem"
_MEM_FIELD: Final[str] = "used_percent"
_DISK_FAMILY: Final[str] = "disk"
_DISK_FIELD: Final[str] = "used_percent"
_DISK_PATH_COLUMN: Final[str] = "path"
_HOST_ID_COLUMN: Final[str] = "host_id"
_TIME_COLUMN: Final[str] = "_time"
_VALUE_COLUMN: Final[str] = "_value"
_FIELD_COLUMN: Final[str] = "_field"
_BASE_COLUMNS: Final[tuple[str, ...]] = (_TIME_COLUMN, _VALUE_COLUMN, _FIELD_COLUMN)

# The aggregateWindow period of each rollup bucket, keyed by resolution. The raw
# bucket is absent on purpose: it already holds one point per report interval, so
# a raw read is never windowed, and the missing entry is this module's own switch
# that leaves `aggregateWindow` out of the pipeline. `metric_query` has no such
# switch because it aggregates nothing at any resolution.
_ROLLUP_EVERY: Final[dict[Resolution, str]] = {
    Resolution.five_minutes: "5m",
    Resolution.one_hour: "1h",
}

# The RFC3339 spelling Flux reads as a time literal, at whole seconds: the same
# form `app.influx.queries` renders, so a chart read and a fleet read of one
# window name the same bounds.
_FLUX_TIME_FORMAT: Final[str] = "%Y-%m-%dT%H:%M:%SZ"

# One adapter for the whole module: building it per call would re-compile the
# ULID pattern on every fleet read.
_ULID_ADAPTER: TypeAdapter[str] = TypeAdapter(ULID)


@dataclass(frozen=True)
class _FamilySpec:
    """The fixed Flux names one metric family's newest-sample read carries.

    ``tag_filters`` holds the tag column/value pairs the family is narrowed by
    (cpu carries the ``cpu-total`` aggregate tag, which is what keeps per-core
    series out of the read); ``keep_columns`` names the columns the caller reads
    records by — the three standard columns, ``host_id`` so a fleet-wide record
    can be attributed to its host, and the tag columns the summary groups by.
    """

    measurement: str
    field: str
    tag_filters: tuple[tuple[str, str], ...]
    keep_columns: tuple[str, ...]


# The three families the fleet overview summarises. A family absent from this
# table is refused rather than rendered from a caller-supplied name.
_FAMILY_SPECS: Final[dict[str, _FamilySpec]] = {
    _CPU_FAMILY: _FamilySpec(
        measurement=_CPU_FAMILY,
        field=_CPU_SAMPLE_FIELD,
        tag_filters=((_CPU_TAG_COLUMN, _CPU_TOTAL),),
        keep_columns=(*_BASE_COLUMNS, _HOST_ID_COLUMN),
    ),
    _MEM_FAMILY: _FamilySpec(
        measurement=_MEM_FAMILY,
        field=_MEM_FIELD,
        tag_filters=(),
        keep_columns=(*_BASE_COLUMNS, _HOST_ID_COLUMN),
    ),
    _DISK_FAMILY: _FamilySpec(
        measurement=_DISK_FAMILY,
        field=_DISK_FIELD,
        tag_filters=(),
        # The path tag travels with the record: the summary reports the fullest
        # filesystem per host, which needs each mount's own newest sample.
        keep_columns=(*_BASE_COLUMNS, _HOST_ID_COLUMN, _DISK_PATH_COLUMN),
    ),
}


def _as_utc(moment: datetime) -> datetime:
    """Return ``moment`` in UTC, reading a naive value as UTC.

    A value that reached this module from a caller can still be naive, and
    reading it as the server's local time would shift the window by an
    operator's timezone offset.
    """
    if moment.tzinfo is None or moment.utcoffset() is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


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
    the window — which is where the newest sample usually lands, because samples
    routinely carry milliseconds.
    """
    utc = _as_utc(moment)
    floored = utc.replace(microsecond=0)
    if floored < utc:
        floored += timedelta(seconds=1)
    return floored.strftime(_FLUX_TIME_FORMAT)


def _validated_host_id(host_id: str) -> str:
    """Return ``host_id`` when it is a canonical ULID, or raise ``invalid_host_id``.

    Flux has no bind parameters, so ``host_id`` is the one value that reaches a
    rendered query by interpolation. Checking it against the shared ULID pattern
    is what makes that safe: a quote, a pipe, a backslash or an expression cannot
    survive the character class. The rejected value is never echoed into the
    message, because it is untrusted text and the message would carry it into a
    log line or an error body.
    """
    try:
        return _ULID_ADAPTER.validate_python(host_id)
    except ValidationError as error:
        raise AppError(
            code=ErrorCode.invalid_host_id,
            message="host_id must be a 26-character uppercase ULID",
            status_code=422,
        ) from error


def _validated_host_ids(host_ids: Sequence[str]) -> tuple[str, ...]:
    """Return every host id as a validated ULID, refusing an empty selection.

    A selection that names no host is ``validation_error``: the fleet queries
    would render a filter no record can match, which reads as "no host has
    samples" rather than as the empty request it is. Each id is validated before
    any query text is built, so a rejected set never reaches the store.
    """
    if not host_ids:
        raise AppError(
            code=ErrorCode.validation_error,
            message="at least one host id is required to build a fleet query",
            status_code=422,
        )
    return tuple(_validated_host_id(host_id) for host_id in host_ids)


def _validated_resolution(resolution: Resolution) -> Resolution:
    """Return ``resolution`` as a member of :class:`Resolution`, or refuse it.

    A ``StrEnum`` is a string, so a caller may hand this module the bare spelling
    the API echoes (``"5m"``); it compares and hashes equal to the member. The
    check keeps anything outside the closed set away from a bucket lookup and
    from an ``aggregateWindow`` period.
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


def _check_window(begin: datetime, end: datetime) -> None:
    """Refuse an empty, inverted or over-wide window as ``invalid_range``.

    The route parses the caller's window before it gets here, so these are the
    refusal a direct caller sees: a window the store cannot answer is an
    ``invalid_range`` failure rather than an empty series, because "the request
    was impossible" and "the host reported nothing" are different claims.
    """
    if end <= begin:
        raise AppError(
            code=ErrorCode.invalid_range,
            message="the requested window ends before it starts",
            status_code=422,
        )
    if end - begin > MAX_WINDOW:
        raise AppError(
            code=ErrorCode.invalid_range,
            message="the requested window is wider than the 730-day retention of the hourly bucket",
            status_code=422,
            details={"max_days": MAX_WINDOW.days},
        )


def _flux_string_list(values: Sequence[str]) -> str:
    """Render ``values`` as a Flux array of string literals."""
    return "[" + ", ".join(f'"{value}"' for value in values) + "]"


def _fleet_query(
    spec: _FamilySpec,
    host_ids: tuple[str, ...],
    begin: datetime,
    end: datetime,
    resolution: Resolution,
) -> str:
    """Render one fleet-wide query for ``spec`` over ``begin``-``end``.

    One pipeline answers every host in ``host_ids``: the measurement, the field
    and the family's tag predicates narrow the read to the family, and
    ``contains(value: r.host_id, set: [...])`` narrows it to the selected hosts.
    ``keep`` carries ``host_id`` and the family's tag columns beside the three
    standard columns, so every record names the host it belongs to; the closing
    ``sort`` is unconditional, so the caller never receives out-of-order points.
    """
    # Flux has no bind parameters, so every value here is text. host_ids are the
    # only interpolated values and were validated as ULIDs by the caller; the
    # measurement, the field name and every column name below are constants of
    # this module.
    conditions = [
        f'r._measurement == "{spec.measurement}"',
        f'r.{_FIELD_COLUMN} == "{spec.field}"',
        *(f'r.{column} == "{value}"' for column, value in spec.tag_filters),
        (f"contains(value: r.{_HOST_ID_COLUMN}, set: {_flux_string_list(host_ids)})"),
    ]
    lines = [
        f'from(bucket: "{bucket_for(resolution)}")',
        f"    |> range(start: {_rfc3339(begin)}, stop: {_rfc3339_ceiling(end)})",
        f"    |> filter(fn: (r) => {' and '.join(conditions)})",
    ]
    every = _ROLLUP_EVERY.get(resolution)
    if every is not None:
        lines.append(f"    |> aggregateWindow(every: {every}, fn: mean, createEmpty: false)")
    lines.append(f"    |> keep(columns: {_flux_string_list(spec.keep_columns)})")
    lines.append(f'    |> sort(columns: ["{_TIME_COLUMN}"])')
    return "\n".join(lines)


def fleet_latest_query(
    family: str,
    host_ids: Sequence[str],
    start: datetime,
    stop: datetime,
) -> str:
    """Return the Flux query for one metric family's newest samples across hosts.

    One query answers every host in ``host_ids`` for ``family`` over
    ``start``-``stop``, read from the raw bucket: the newest sample of each host
    is at most one report interval old, so a window of minutes is what a caller
    passes and the raw samples are the answer (plan 0.4.4). ``family`` is one of
    the closed set ``cpu``, ``mem``, ``disk``; the measurement, the field and the
    family's tag predicates come from the table above rather than from the
    caller, so no request text can name a measurement, a field or a tag value.

    * ``cpu`` narrows to ``cpu-total`` and keeps the standard columns and
    ``host_id``: the caller complements the newest ``usage_idle`` into a
    utilisation percentage.
    * ``mem`` narrows to ``used_percent`` on the whole-host series.
    * ``disk`` narrows to ``used_percent`` and keeps the ``path`` tag as well, so
    the caller can take the fullest filesystem's newest sample per host.

    An empty host set is ``validation_error``, an id that is not a ULID is
    ``invalid_host_id``, a family outside the closed set is ``validation_error``
    and an inverted or over-wide window is ``invalid_range``.
    """
    spec = _FAMILY_SPECS.get(family)
    if spec is None:
        raise AppError(
            code=ErrorCode.validation_error,
            message="family must be one of cpu, mem, disk",
            status_code=422,
            details={"allowed": sorted(_FAMILY_SPECS)},
        )
    validated_hosts = _validated_host_ids(host_ids)
    begin = _as_utc(start)
    end = _as_utc(stop)
    _check_window(begin, end)
    return _fleet_query(spec, validated_hosts, begin, end, Resolution.raw)


def fleet_trend_query(
    host_ids: Sequence[str],
    start: datetime,
    stop: datetime,
    resolution: Resolution,
) -> str:
    """Return the Flux query for whole-host CPU utilisation across hosts.

    One query answers every host in ``host_ids``: the ``cpu-total``
    ``usage_idle`` series over ``start``-``stop``, in the bucket
    ``bucket_for(resolution)`` names. ``resolution`` is the one
    :func:`app.influx.queries.choose_resolution` chose for the caller's window;
    this function never chooses it, and there is no parameter through which a
    caller could name a step or a bucket instead. A five-minute or hourly read
    adds this module's own ``aggregateWindow`` — a ``mean`` over the resolution's
    period and no empty windows — and a raw read has no aggregate at all. The
    sibling chart builder behaves differently: :func:`app.influx.queries.metric_query`
    adds no aggregate at any resolution and returns the rollup buckets' stored
    points as stored.

    The query keeps ``host_id`` with the three standard columns, so the caller
    groups records into one trend per host and complements each point into a
    utilisation percentage. An empty host set is ``validation_error``, an id that
    is not a ULID is ``invalid_host_id``, a resolution outside the three buckets
    is ``validation_error`` and an inverted or over-wide window is
    ``invalid_range``.
    """
    resolved = _validated_resolution(resolution)
    validated_hosts = _validated_host_ids(host_ids)
    begin = _as_utc(start)
    end = _as_utc(stop)
    _check_window(begin, end)
    return _fleet_query(_FAMILY_SPECS[_CPU_FAMILY], validated_hosts, begin, end, resolved)
