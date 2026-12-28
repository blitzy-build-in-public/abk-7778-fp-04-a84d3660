"""Chart-read contracts for ``GET /api/v1/hosts/{id}/metrics``.

The endpoint answers one metric family for one host over a window the caller
names and returns ``{resolution, series: [{field, tag, points}]}``: the plan's
``{tag, points}`` series shape (plan 0.7.3) with the additive ``field`` member
that carries the InfluxDB field a series plots. Two decisions belong to the
server: which bucket answers the range — the ``MetricResolution`` boundaries
below — and which tag set identifies each series. Both are echoed rather than
requested. The caller sends ``family``, ``from`` and ``to`` and nothing else;
``app.api.routes_metrics`` declares those three as query parameters and accepts
no ``step``, so no client can pull 30 days of raw 30-second samples.

This module owns ``MetricFamily`` because ``app.influx.queries`` takes it as a
parameter: the dependency runs from the stores toward the contracts, never the
other way, so nothing here imports the Influx, database, service or router
layers.
"""

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

from app.schemas.common import UtcDatetime

__all__ = [
    "MetricFamily",
    "MetricResolution",
    "MetricResponse",
    "MetricSeries",
    "SeriesPoint",
]

# The four metric families the agent reports every 30 seconds (plan 0.4.2),
# spelled exactly as the agent and the dashboard spell them: "cpu_total" and
# "network" are not aliases, they are invalid input.
MetricFamily = Literal["cpu", "mem", "disk", "net"]

# The bucket a chart read was served from, chosen by the server from the width
# of the requested window (plan 0.4.4): "raw" reads fleetview_raw (30-second
# samples as reported, retained 30 days) for a window of at most 6 hours; "5m"
# reads fleetview_5m (5-minute means from the raw_to_5m Flux task, retained 180
# days) for a window of at most 30 days; "1h" reads fleetview_1h (hourly means
# from the 5m_to_1h task, retained 730 days) for anything longer.
MetricResolution = Literal["raw", "5m", "1h"]

# One sample of a series. A plain two-element tuple rather than a model because
# the wire shape is ``points: [[ts, value]]``: the timestamp serialises as an
# ISO-8601 UTC string and the value as a JSON number, which keeps a 24-hour
# range of 5-minute points small and lets a chart index the pair directly.
#
# The timestamp is UTC-normalised on the way in, so a point cannot carry a
# local offset the frontend would have to guess at. The value is a float
# because every InfluxDB metric field is a float (plan 0.4.4) and an integral
# value is coerced rather than rejected.
#
# A non-finite float (NaN, Infinity) is refused at validation, on the value
# element itself so a bare ``TypeAdapter(SeriesPoint)`` refuses it too: JSON
# has no representation for a non-finite number, so pydantic would serialise
# it as ``null`` in the value slot — a point the dashboard types as a number
# and a browser reads as data the host never reported. A real gap is absent
# from ``points`` instead, dropped where the series is read.
_FiniteValue = Annotated[float, Field(allow_inf_nan=False)]

SeriesPoint = tuple[UtcDatetime, _FiniteValue]


class MetricSeries(BaseModel):
    """One time series of a metric response: its field, identifying tags and samples.

    ``field`` is the InfluxDB ``_field`` of the samples (plan 0.4.2) — for
    example ``usage_idle`` of cpu or ``used_percent`` of mem — so the series
    names the numeric metric field it plots. It is the identity that separates
    the several series sharing one tag tuple: cpu reports five fields under the
    single ``cpu=cpu-total`` tag, and each is its own series. It is additive to
    the ``{tag, points}`` shape plan 0.7.3 prints: the plan's members keep their
    names and shapes, and ``field`` is carried beside them. Every series knows
    the field it was grouped by, so the member is required rather than
    defaulted. ``docs/api.md`` records it in the additive-contract-members
    table.

    ``tag`` maps an InfluxDB tag name to its tag value and holds the family's
    own tag columns only (plan 0.4.4): ``{"cpu": "cpu-total"}`` for cpu,
    ``device``, ``path`` and ``fstype`` for each filesystem of disk,
    ``interface`` for each interface of net, and ``{}`` for mem — memory is one
    whole-host series with no tag column of its own.

    ``host_id`` — which the agent tags every sample with — is deliberately not
    in ``tag``: the response is already scoped to one host by the path
    parameter and the Flux filter, so echoing the same value in every series
    would repeat it on every line. ``_field`` is not in ``tag`` either, because
    ``tag`` is the family's InfluxDB tag set: the field identity is published on
    ``field`` instead.

    Records are grouped per ``_field`` as well as by the tag columns, so one
    tag tuple answers one series per field: a cpu report carries several
    fields under the single ``cpu=cpu-total`` tag, and each becomes its own
    series with that same tag and its own ``field``. Series are ordered by field
    name and then tag values, and the points within a series by time.

    Tag values are strings the host chose — an interface name, a mount path —
    so they are labels and nothing more. The client renders them as legend
    entries and never interpolates one into a Flux query or an expression: a
    compromised host must not be able to steer a query by naming its interface.
    """

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    field: str
    tag: dict[str, str] = Field(default_factory=dict)
    points: list[SeriesPoint] = Field(default_factory=list)


class MetricResponse(BaseModel):
    """The body of ``GET /api/v1/hosts/{id}/metrics`` for one family and window.

    ``resolution`` is an echo of the bucket the server chose for the window,
    never an input: the rule lives in one place so every screen gets the same
    resolution for the same range (plan 0.4.4). A window of at most 6 hours
    answers from ``raw``, at most 30 days from ``5m`` and anything longer from
    ``1h``; the frontend labels the chart from this field instead of
    duplicating the rule.

    ``series == []`` is a legitimate answer: the host reported nothing in this
    window, and a chart must say so rather than draw an empty axis. A read that
    failed because InfluxDB was unreachable is not this shape at all — it is an
    error envelope with ``code`` ``storage_unavailable`` (plan 0.3.3, 0.7.5).
    The two must never be confused: an outage reported as an empty series would
    read as a quiet host.
    """

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    resolution: MetricResolution
    series: list[MetricSeries] = Field(default_factory=list)
