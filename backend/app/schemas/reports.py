"""Response contracts for the SLA report and the incident timeline.

``GET /api/v1/reports/sla`` and ``GET /api/v1/incidents`` are computed at
request time from the availability intervals in ``host_status_events`` and the
alert history in ``alert_instances`` and ``alert_events``; nothing here is
snapshotted, so a corrected acknowledgement or a newly closed interval shows up
on the next call (plan 0.4.6). Every model is a response model: no field carries
a secret, a credential or a raw alert payload, because a report is rendered in
the browser and may be copied out of it.

Percentages are ``float`` on a ``0`` to ``100`` scale rather than a ``0`` to
``1`` fraction, so the dashboard formats them once (plan 0.6.3); durations are
seconds as ``float`` so a sub-second interval survives the arithmetic.
"""

from __future__ import annotations

from typing import Final, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, computed_field, model_validator

from app.schemas.common import ULID, UtcDatetime

__all__ = [
    "DEFAULT_SLA_TARGET",
    "IncidentKind",
    "IncidentRead",
    "SlaFleetReport",
    "SlaHostReport",
    "SlaReportResponse",
    "SlaWindow",
]

# The percentage an SLA report is judged against when its request names no
# target: the 99.9 % figure plan 0.4.8 checks a report against.
DEFAULT_SLA_TARGET: Final[float] = 99.9

# The incident kinds the backend emits today. ``IncidentRead.kind`` stays a
# plain ``str`` so a new kind cannot break an older client; this alias records
# today's vocabulary without closing it.
IncidentKind = Literal[
    "host_down",
    "host_up",
    "alert_firing",
    "alert_acknowledged",
    "alert_resolved",
    "alert_silenced",
    "deployment_failed",
]


class IncidentRead(BaseModel):
    """One entry of the incident timeline returned by ``GET /api/v1/incidents``.

    The timeline interleaves host status changes, alert transitions and failed
    deployments in chronological order (plan 0.4.6). ``kind`` names which
    source produced the row; the vocabulary emitted today is
    :data:`IncidentKind`: ``host_down``, ``host_up``, ``alert_firing``,
    ``alert_acknowledged``, ``alert_resolved``, ``alert_silenced`` and
    ``deployment_failed``. It is deliberately a plain ``str`` and not a
    ``Literal`` so a later event type cannot break an older client: an unknown
    kind renders neutrally instead of failing validation of the whole response.

    ``alert_id`` links the row to the instance in ``GET /api/v1/alerts`` for a
    drill-down and is ``None`` for rows that did not come from an alert.
    ``host_id`` and ``host_name`` are optional, so an event naming no single
    host can still be represented. ``summary`` is one human sentence assembled
    server-side and carries no secret, credential or raw alert payload: the
    timeline is visible to a ``viewer`` and safe to read aloud or paste.
    """

    model_config = ConfigDict(extra="forbid")

    at: UtcDatetime
    kind: str
    host_id: ULID | None = None
    host_name: str | None = None
    summary: str
    alert_id: int | None = None

    @computed_field  # type: ignore[prop-decorator]
    @property
    def host(self) -> str | None:
        """The host name under the spelling ``GET /api/v1/incidents`` documents.

        Plan 0.7.3 writes an incident row as ``{at, kind, host, summary,
        alert_id}`` and the dashboard's ``Incident`` type reads ``host``, while
        this model names the field ``host_name`` for symmetry with
        :class:`SlaHostReport`. The mirror keeps both contracts satisfied from
        one stored value, so the two spellings cannot drift apart.
        """
        return self.host_name


class SlaHostReport(BaseModel):
    """One host's row of the SLA report returned by ``GET /api/v1/reports/sla``.

    ``available_seconds`` is the sum of the host's availability intervals in
    state ``up`` that overlap the window (plan 0.4.6); ``downtime_seconds`` is
    the rest of the window. ``total_seconds`` is the window length clipped to
    the host's ``registered_at``, so a host added yesterday is not judged over a
    month it did not exist for. ``availability_percent`` is
    ``available_seconds / total_seconds * 100`` on the ``0`` to ``100`` scale,
    and ``incident_count`` counts the alert instances overlapping the window; a
    silenced instance still counts its downtime (plan 0.4.8).

    ``incident_downtime_seconds`` is the alert-instance-derived downtime the plan
    derives from ``alert_instances`` overlapping the window (plan 0.4.6): the sum
    of the seconds each overlapping instance covers inside it, from its
    ``started_at`` to its ``resolved_at`` or the window end, clipped at both ends.
    It is published beside the interval-derived ``downtime_seconds``, which stays
    the contractual figure (plan 0.4.4): a host that stopped reporting with no
    alert instance still shows its downtime minutes and zero incidents, with
    ``incident_downtime_seconds`` of ``0.0``.

    ``mtta_seconds`` and ``mttr_seconds`` are the mean time to acknowledge and
    to resolve over those incidents. Each is ``None`` when nothing was
    acknowledged or resolved in the window, never ``0``, so the UI can say "not
    measured" instead of reporting a perfect instant response.

    ``reconciled_sample_count`` is the optional InfluxDB ``count()`` of ``cpu``
    points for the host at 1 h resolution (plan 0.4.4). It is a reconciliation
    figure only: the contractual availability is the interval-derived
    ``availability_percent`` above, this count is displayed beside it and never
    in its place, and it is ``None`` when InfluxDB is unavailable rather than
    reported as zero (plan 0.4.6).

    ``meets_target`` is the per-host counterpart of the fleet's
    ``hosts_below_target``: it compares ``availability_percent`` with the
    ``target`` of the report the row belongs to, and the SLA service sets it. A
    row constructed without it falls back to comparing against
    :data:`DEFAULT_SLA_TARGET`.
    """

    model_config = ConfigDict(extra="forbid")

    host_id: ULID
    host_name: str
    available_seconds: float
    total_seconds: float
    availability_percent: float
    downtime_seconds: float
    incident_count: int
    incident_downtime_seconds: float = 0.0
    mtta_seconds: float | None = None
    mttr_seconds: float | None = None
    reconciled_sample_count: int | None = None
    meets_target: bool = False

    @model_validator(mode="after")
    def _default_meets_target(self) -> Self:
        """Judge against the default target when the caller left it unset."""
        if "meets_target" not in self.model_fields_set:
            self.meets_target = self.availability_percent >= DEFAULT_SLA_TARGET
        return self


class SlaFleetReport(BaseModel):
    """Fleet-wide roll-up of the same window over the selected hosts.

    ``available_seconds``, ``total_seconds`` and ``downtime_seconds`` are the
    sums of the per-host rows, and ``availability_percent`` is
    ``available_seconds / total_seconds * 100``: time-weighted, not a mean of
    the per-host percentages, so a hundred healthy hosts do not outvote one
    that was down. ``incident_count`` is the total over the hosts,
    ``incident_downtime_seconds`` the sum of the per-host alert-instance-derived
    downtimes published beside the interval-derived ``downtime_seconds`` for the
    same reason as on a host row (plan 0.4.6), ``host_count`` how many hosts the
    report covers and ``hosts_below_target`` how many of them fell short of the
    requested ``target``, which is the number an operator reports upward.
    ``mtta_seconds`` and ``mttr_seconds`` are ``None`` when no incident in the
    window was acknowledged or resolved, for the same reason as on a host row.
    """

    model_config = ConfigDict(extra="forbid")

    available_seconds: float
    total_seconds: float
    availability_percent: float
    downtime_seconds: float
    incident_count: int
    incident_downtime_seconds: float = 0.0
    host_count: int
    hosts_below_target: int
    mtta_seconds: float | None = None
    mttr_seconds: float | None = None


class SlaWindow(BaseModel):
    """The window an SLA report covers, as the server resolved it.

    ``from`` and ``to`` are the two instants the requested range resolved to:
    a relative request such as ``-7d`` is echoed back as concrete timestamps the
    client can display and re-request, so the window a report was computed over
    is never a guess. Both are required and the model is closed, matching the
    dashboard's ``SlaWindow`` interface key for key: an open dictionary would let
    a report with no stated window pass validation and break the screen that
    labels it (plan 0.7.3).

    ``from`` is a Python keyword, so the attribute is ``from_`` and both
    ``alias`` and ``serialization_alias`` are ``"from"``, following
    :class:`app.schemas.system.EmailChannelStatus`: FastAPI serialises response
    models with ``response_model_by_alias`` enabled, so the JSON body carries
    ``{"from": ..., "to": ...}``, while ``populate_by_name`` accepts the
    ``from_`` attribute spelling as well as the wire keys the SLA service
    passes.
    """

    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    from_: UtcDatetime = Field(alias="from", serialization_alias="from")
    to: UtcDatetime


class SlaReportResponse(BaseModel):
    """The body of ``GET /api/v1/reports/sla`` behind the Uptime and SLA screen.

    ``per_host`` holds one row per selected host and ``fleet`` their roll-up.
    ``incidents`` is the chronological timeline ``GET /api/v1/incidents`` returns
    for the same window when that window is at most 180 days wide; for a wider
    report window the timeline covers only the newest 180 days — the retention of
    its failed-deployment source (plan 0.4.4) — while ``per_host`` and ``fleet``
    cover the whole window, so the screen can draw the report and the timeline
    from one response.

    ``window`` is the required closed :class:`SlaWindow` carrying the two
    resolved timestamps ``from`` and ``to`` exactly as the server resolved them,
    so a relative request such as ``-7d`` is echoed back as concrete timestamps
    the client can display and re-request; a report that named no window is
    rejected rather than serialised as an empty object. ``target`` is a
    parameter of this request, the percentage ``hosts_below_target`` is counted
    against, and not a stored per-host commitment: the SLO is not modelled
    (plan 0.4.8). The report is computed on request and never snapshotted, so a
    corrected acknowledgement is reflected immediately.
    """

    model_config = ConfigDict(extra="forbid")

    per_host: list[SlaHostReport] = Field(default_factory=list)
    fleet: SlaFleetReport
    incidents: list[IncidentRead] = Field(default_factory=list)
    window: SlaWindow
    target: float = DEFAULT_SLA_TARGET
