"""Chart reads for one metric family of one host: ``GET /api/v1/hosts/{id}/metrics``.

``router`` carries the ``/hosts`` prefix and is mounted by ``app.main`` under
``/api/v1``, so the single route below answers ``/api/v1/hosts/{id}/metrics``:
one family (``cpu``, ``mem``, ``disk`` or ``net``) of one host over a window the
caller names, as ``{resolution, series: [{field, tag, points}]}``: the plan's
``{tag, points}`` series shape (plan 0.7.3) with the additive ``field`` member
that carries the InfluxDB field each series plots. The path parameter is spelled
``id``, the API's own spelling; its value is the ``host_id`` of ``hosts.id``.

Three decisions belong to the server, and none of them is a request parameter.

* **Which bucket answers the window.** A window of at most six hours reads the
  raw bucket, at most 30 days the five-minute rollup, anything wider the hourly
  one (plan 0.4.4). The rule is :func:`app.influx.queries.choose_resolution`;
  this module only echoes the answer in ``resolution``. There is no ``step``,
  ``bucket``, ``interval``, ``resolution`` or ``window`` query parameter, and
  FastAPI discards a query parameter a route does not declare, so
  ``?from=-1h&step=1h`` is served from the raw bucket with the same points as
  ``?from=-1h`` would be: no client can pull 30 days of 30-second samples by
  asking for them.
* **What the window is.** ``from`` takes the plan's relative look-backs
  (``-30m``, ``-1h``, ``-24h``, ``-7d``, ...) or an ISO-8601 timestamp, ``to``
  an ISO-8601 timestamp, and both absent is the six-hour default window ending
  now. An empty, inverted or over-wide window is refused by the parser as
  ``invalid_range`` and is never answered as an empty series: "the request was
  impossible" and "the host reported nothing" are different claims, and the
  dashboard says so in words (plan 0.7.5).
* **Which series exist.** The Flux query keeps ``_time``, ``_value``, ``_field``,
  ``host_id`` and the family's tag columns — ``cpu`` for cpu, ``device``,
  ``path`` and ``fstype`` for disk, ``interface`` for net and none for mem — so
  records are grouped by the field together with those axis columns. Grouping by
  the field as well as by the tags is what keeps two fields of one tag tuple
  apart: a cpu report carries five fields under the single ``cpu=cpu-total``
  tag, and merging them would draw two different measurements as one line. The
  ``tag`` map a series echoes holds the family's tag columns and nothing else —
  ``host_id`` is left out because the query is already scoped to this host, and
  ``_field`` is left out of ``tag`` because ``app.schemas.metrics.MetricSeries``
  fixes ``tag`` as the InfluxDB *tag* set of the family. The field identity is
  published on the series' additive ``field`` member instead, which is what
  separates the several series that share one tag tuple.

A record contributes a point only when it carries a timestamp and a finite
number. A null, a non-numeric or a NaN or infinite value is dropped instead of
emitted: ``SeriesPoint``'s value is a finite float because JSON cannot carry a
non-finite number, and pydantic would serialise one as ``null`` in the value
slot — a point the dashboard types as a number and a browser reads as data the
host never reported. Points are sorted by time and the series by field and tag,
so the same window answers deterministically.

Thin-handler discipline
-----------------------
Plan 0.7.1 gives the metrics endpoint no service module of its own, so this
router is the one place on the dashboard API path that touches InfluxDB, and it
reaches the store in exactly two ways, both of them another module's contract:
the Flux text comes from :func:`app.influx.queries.metric_query`, and the query
runs through :meth:`app.influx.client.InfluxStore.query` on the process-wide
store from :func:`app.influx.client.get_influx`. There is no Flux string, no
bucket name, no resolution threshold and no ``influxdb_client`` symbol in this
file. A later reader who wants another filter, a different aggregate or a bucket
override adds it to the builder in ``app.influx.queries``, not here: two copies
of the resolution rule would be two answers to the same question.

An unreachable store is never answered as ``series: []`` (plan 0.3.3).
:meth:`InfluxStore.query` raises ``AppError(storage_unavailable, 503)`` and that
error propagates untouched, so an outage reads as an outage; the empty series is
the separate, legitimate answer for a window the host did not report in, and it
still carries the resolution the server chose.

Nothing is cached here. The dashboard polls this route once per report interval
(plan 0.4.5), the reads are cheap and idempotent, and a cache would be the one
thing standing between a fresh sample and an honest gap.
"""

from __future__ import annotations

import logging
import math
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from typing import Final

from fastapi import APIRouter, Query
from pydantic import TypeAdapter, ValidationError
from sqlalchemy import select

from app.api.deps import SessionDep, ViewerDep
from app.db.models import Host
from app.influx import client as influx_client
from app.influx.queries import (
    FAMILY_TAGS,
    Resolution,
    choose_resolution,
    metric_query,
    parse_window,
)
from app.schemas.common import ULID, AppError, ErrorCode, ErrorEnvelope
from app.schemas.metrics import (
    MetricFamily,
    MetricResolution,
    MetricResponse,
    MetricSeries,
)

__all__ = ["RESOLUTION_LITERALS", "router"]

logger = logging.getLogger(__name__)

# The columns a record of `metric_query` carries (plan 0.7.2): the sample's time
# and value, the field it belongs to, the host it was written for, and the
# family's tag columns. These are names read out of a record, never query text:
# the values they hold are the host's own and stay in the data.
_TIME_COLUMN: Final[str] = "_time"
_VALUE_COLUMN: Final[str] = "_value"
_FIELD_COLUMN: Final[str] = "_field"
_HOST_ID_COLUMN: Final[str] = "host_id"

# One adapter for the ULID pattern, shared by every request: building it per
# call would recompile the pattern on every chart read.
_ULID_ADAPTER: TypeAdapter[str] = TypeAdapter(ULID)

# The bucket each resolution answers with. `Resolution` is a `StrEnum` whose
# values are already these three strings, so a member would validate against
# `MetricResolution` and serialise without a lookup; the explicit map keeps the
# wire spelling of the three buckets in one readable place, where a renamed
# member cannot silently change a response body.
RESOLUTION_LITERALS: Final[dict[Resolution, MetricResolution]] = {
    Resolution.raw: "raw",
    Resolution.five_minutes: "5m",
    Resolution.one_hour: "1h",
}

router = APIRouter(prefix="/hosts", tags=["metrics"])


def _host_not_found() -> AppError:
    """Return the single refusal for a host id that names no host."""
    return AppError(code=ErrorCode.not_found, message="host not found", status_code=404)


def _validated_host_id(value: str) -> str:
    """Return ``value`` when it can name a host, or raise ``not_found``.

    ``hosts.id`` is a 26-character ULID, so an id of any other shape cannot name
    a host and would raise a database error if it reached a comparison against
    that column. It is answered with the same ``not_found`` as a well-formed id
    that names nothing: from a caller's side both are "there is no host here",
    and one answer cannot be used to probe which ids exist. The refused text is
    not echoed — it is caller-supplied and its only fate would be a log line.
    """
    try:
        return _ULID_ADAPTER.validate_python(value)
    except ValidationError as error:
        raise _host_not_found() from error


def _record_values(record: object) -> Mapping[str, object]:
    """Return the columns of one query record as a mapping.

    A ``FluxRecord`` keeps its columns in ``.values`` and answers ``__getitem__``
    but is not a mapping, while a test double or another client shape may hand
    over a plain dict. Both arrive here as one mapping, so the grouping below
    reads a column without knowing which shape the store returned.
    """
    values = getattr(record, "values", None)
    if isinstance(values, Mapping):
        return values
    if isinstance(record, Mapping):
        return record
    return {}


def _as_utc(value: object) -> datetime | None:
    """Return ``value`` as a UTC instant, or ``None`` when it is no timestamp.

    A naive value is read as UTC rather than as the server's local time, the
    rule the window parser applies as well: every timestamp this API stores,
    records and emits is UTC (plan 0.7.2), so reading a bare value as local time
    would shift a chart by an operator's timezone offset.
    """
    if not isinstance(value, datetime):
        return None
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _finite_number(value: object) -> float | None:
    """Return ``value`` as a finite float, or ``None`` when it is no sample.

    A null, a non-numeric value and a NaN or infinite one are all "no sample":
    a point's value is a finite float because JSON cannot carry a non-finite
    number. A bool is refused with the rest — ``True`` is not a measurement —
    and so is a numeric string, which a metric field never holds.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _axis_text(value: object) -> str:
    """Return a record column as the text of a grouping key or of a tag.

    A tag value is a string the host reported — an interface name, a mount path
    — and a column the store left out reads as the empty string rather than as
    ``"None"``, a word the host never chose and would not want on a legend.
    """
    if isinstance(value, str):
        return value
    return "" if value is None else str(value)


def _series_from_records(family: MetricFamily, records: Iterable[object]) -> list[MetricSeries]:
    """Group query records into the series of one metric response (plan 0.7.3).

    Records are grouped by ``_field``, ``host_id`` and the family's tag columns,
    and a record whose timestamp or value cannot be a point is dropped. Each
    series echoes the family's tag columns in ``tag`` and nothing else: see the
    module docstring for why ``host_id`` and ``_field`` are not among them. The
    group's field is published on the series' additive ``field`` member, so two
    series sharing one tag tuple — cpu's five fields under ``cpu=cpu-total`` —
    stay distinguishable.

    Points are sorted by time and series by field and tag, so a window answers
    deterministically. No records at all returns no series, which is the
    legitimate "the host reported nothing in this window" answer.
    """
    tag_columns = FAMILY_TAGS[family]
    grouped: dict[tuple[str, str, tuple[str, ...]], list[tuple[datetime, float]]] = {}
    for record in records:
        values = _record_values(record)
        moment = _as_utc(values.get(_TIME_COLUMN))
        number = _finite_number(values.get(_VALUE_COLUMN))
        if moment is None or number is None:
            continue
        key = (
            _axis_text(values.get(_FIELD_COLUMN)),
            _axis_text(values.get(_HOST_ID_COLUMN)),
            tuple(_axis_text(values.get(column)) for column in tag_columns),
        )
        grouped.setdefault(key, []).append((moment, number))
    return [
        MetricSeries(
            field=field,
            tag=dict(zip(tag_columns, tags, strict=True)),
            points=sorted(points, key=lambda point: point[0]),
        )
        for (field, _host, tags), points in sorted(grouped.items())
    ]


@router.get(
    "/{id}/metrics",
    response_model=MetricResponse,
    summary="One metric family of one host over a window",
    responses={
        404: {"model": ErrorEnvelope, "description": "No host has this id"},
        503: {
            "model": ErrorEnvelope,
            "description": "The time-series store is unreachable (storage_unavailable)",
        },
    },
)
async def read_host_metrics(
    id: str,
    session: SessionDep,
    _viewer: ViewerDep,
    family: MetricFamily = Query(
        description="The metric family to read: cpu, mem, disk or net (plan 0.4.2).",
    ),
    from_: str | None = Query(
        default=None,
        alias="from",
        description=(
            "Start of the window: a relative look-back such as -30m, -1h, -24h or -7d, "
            "or an ISO-8601 timestamp. Absent, the window starts six hours before its end."
        ),
    ),
    to: str | None = Query(
        default=None,
        alias="to",
        description="End of the window as an ISO-8601 timestamp. Absent, the window ends now.",
    ),
) -> MetricResponse:
    """Answer one metric family of one host over a window at the server's resolution.

    The caller names the family and the window and nothing else: the bucket is
    chosen from the window's width by :func:`app.influx.queries.choose_resolution`
    and echoed back in ``resolution``, so the dashboard labels a chart from the
    answer instead of duplicating the rule (plan 0.4.4). A window the host did
    not report in answers ``series: []`` beside that resolution; a store that
    cannot be reached answers ``503 storage_unavailable`` and is never mistaken
    for a quiet host (plan 0.3.3).
    """
    host_id = _validated_host_id(id)
    # The id column alone, not the entity: `Host.labels` is loaded with
    # `selectin`, so selecting the row would issue a second query for a
    # collection no chart reads.
    present = (await session.execute(select(Host.id).where(Host.id == host_id))).first()
    if present is None:
        raise _host_not_found()

    start, stop = parse_window(from_, to)
    resolution = choose_resolution(start, stop)
    flux = metric_query(family, host_id, start, stop, resolution)
    records = await influx_client.get_influx().query(flux)
    series = _series_from_records(family, records)
    logger.debug(
        "metrics read host_id=%s family=%s resolution=%s series=%d",
        host_id,
        family,
        resolution.value,
        len(series),
        extra={
            "host_id": host_id,
            "family": family,
            "resolution": resolution.value,
            "series": len(series),
        },
    )
    return MetricResponse(resolution=RESOLUTION_LITERALS[resolution], series=series)
