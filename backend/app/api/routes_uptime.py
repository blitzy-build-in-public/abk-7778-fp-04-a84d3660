"""Availability intervals and the incident timeline: ``GET /api/v1/uptime`` and
``GET /api/v1/incidents``.

The two reads plan 0.7.3 gives feature 9 ("Uptime tracking with SLA reports and an incident
timeline"). Both are readable by any authenticated role, both are computed at request time
from PostgreSQL and never snapshotted, and neither returns a metric value or a sample
count: contractual availability comes from the availability intervals ``host_status_events``
holds, never from InfluxDB (plan 0.4.4), and the InfluxDB reconciliation count belongs to
``GET /api/v1/reports/sla`` alone.

``GET /api/v1/uptime``
----------------------
Answers :class:`app.schemas.uptime.UptimeResponse` — ``{intervals, totals}`` — for the
window ``?from=&to=`` resolves through :func:`app.influx.queries.parse_window`: an ISO-8601
timestamp or a look-back such as ``-1h``, six hours wide ending now when both are absent,
and a ``422 invalid_range`` refusal for a window that is unparseable or inverted. ``host_id``
is an optional filter: with it the read covers one host, without it the whole fleet. The
totals divide by judged host-time: the requested window clipped per host to its
``registered_at`` and to the present instant, summed over the hosts the read covers, so a
host enrolled mid-window is charged only for the time it existed and ``availability_percent``
stays the time-weighted fleet figure that agrees with ``GET /api/v1/reports/sla`` over the
same window and can never exceed 100 %. Every interval is clipped to the window, and a window
wider than the 400-day retention of ``host_status_events`` is refused with
``invalid_range`` rather than answered with a partial history that reads as complete
availability. The answer carries at most :data:`app.services.uptime.MAX_INTERVALS`
intervals: a window holding more is refused with the same ``invalid_range`` rather than
truncated, because a shortened list would understate availability while the totals summed
from it disagreed with the truth the table holds.

``GET /api/v1/incidents``
-------------------------
Answers a chronological ``list[IncidentRead]`` — the timeline plan 0.4.6 defines as
"``alert_events`` plus ``host_status_events``" (docs/api.md, "Uptime, SLA reports and
incidents"). The projection lives in :func:`app.services.sla.timeline` — the same builder
``SlaReportResponse.incidents`` carries — so the timeline endpoint and the SLA report
answer from one builder and cannot disagree about a window:

* host boundaries through :func:`app.services.uptime.status_transitions`: a ``down``
  interval opens a ``host_down`` row at its ``started_at``; an ``up`` interval opens a
  ``host_up`` row only when the host's preceding interval was ``down``, so the first
  report of a newly enrolled host is not reported as a recovery;
* alert transitions from ``alert_events`` joined to their instance and rule, one row per
  transition at ``created_at`` with ``alert_id`` the instance id;
* failed deployments in state ``failed``, dated by ``finished_at`` falling back to
  ``started_at``.

``summary`` is one sentence assembled in the service from the host's stored display name,
the rule's name, the rule's target and a controlled reason token; it carries no
credential, no raw alert payload and no free text a user or a host supplied. ``host_id``,
``host_name`` and the computed ``host`` mirror are ``None`` only for a row that names no
host, and every row the builder emits names one. ``at`` is inclusive of ``from`` and
exclusive of ``to`` — the half-open window ``routes_services`` and ``routes_hosts`` use —
so two adjacent windows never both report the event on their shared boundary. A window
wider than the 180-day retention of its failed-deployment source is refused ``422
invalid_range``: the interval and alert tables are retained 400 days, but
``deployments`` are retained 180 days (plan 0.4.4), so a wider timeline would silently
omit every ``deployment_failed`` row.

The answer is bounded: at most :data:`app.services.sla.MAX_INCIDENTS` rows are returned,
the newest of the window, ordered by ``at`` ascending with a total tie-break on kind, host,
summary and alert id so the timeline cannot reshuffle between two reads. A fleet with a
long, busy history therefore cannot stream an unbounded response into the browser, and
what a bounded answer keeps is the recent end of the window, which is what an incident
timeline is read for.

``host_id`` narrows the read to one host: a blank value is still read as no filter, a value
that is not a 26-character uppercase ULID is refused ``422 invalid_host_id`` with a fixed
message that never echoes the rejected text — the same refusal the SLA report's ``host_ids``
selection carries, because :func:`app.services.sla.timeline` validates its selection the
way the report does — and a well-formed id that matches no host answers an empty timeline
rather than a refusal, which is a valid answer here.

No user rules govern this file (plan 0.12 records that none were provided).
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Annotated, Final

from fastapi import APIRouter, Query

from app.api.deps import SessionDep, ViewerDep
from app.influx.queries import parse_window
from app.schemas.common import AppError, ErrorCode, ErrorEnvelope
from app.schemas.reports import IncidentRead
from app.schemas.uptime import UptimeResponse, UptimeTotals
from app.services import sla, uptime

__all__ = ["router"]

router = APIRouter(tags=["uptime"])

# The shortest retention of the incident timeline's three sources: failed deployments are
# retained 180 days while ``host_status_events``, ``alert_instances`` and ``alert_events``
# are retained 400 days (plan 0.4.4), so a wider timeline window could only be answered
# without its ``deployment_failed`` rows.
_INCIDENT_WINDOW_MAX: Final[timedelta] = sla.INCIDENT_WINDOW_MAX


def _filter_value(raw: str | None) -> str | None:
    """Return ``raw`` as a filter value, or ``None`` when the parameter carries nothing.

    An empty or whitespace-only value is read as an absent filter rather than as a value
    to match: ``?host_id=`` is what an HTML form and several HTTP clients emit for a field
    left unset, and answering it with an empty timeline would tell an operator the fleet
    had been quiet when the query simply named no host. A present value is compared
    exactly, and an id nothing matches yields an empty answer, which is a valid one here.
    """
    if raw is None:
        return None
    value = raw.strip()
    return value or None


def _refuse_wide_window(start: datetime, stop: datetime) -> None:
    """Refuse a timeline window wider than the shortest retention of its three sources.

    Failed deployments are retained 180 days while ``host_status_events``,
    ``alert_instances`` and ``alert_events`` are retained 400 days (plan 0.4.4), so a wider
    window could only be answered with a timeline that silently omits every
    ``deployment_failed`` row and reads as a complete one. It is the same ``422
    invalid_range`` refusal :func:`app.services.sla.timeline` raises for that width, so the
    route and the service answer a wide timeline window identically.
    """
    if stop - start > _INCIDENT_WINDOW_MAX:
        raise AppError(
            code=ErrorCode.invalid_range,
            message=(
                "the requested window is wider than the 180-day retention of the incident timeline"
            ),
            status_code=422,
            details={"max_days": _INCIDENT_WINDOW_MAX.days},
        )


@router.get(
    "/uptime",
    response_model=UptimeResponse,
    summary="Read availability intervals and their totals",
    responses={
        422: {
            "model": ErrorEnvelope,
            "description": (
                "The window is inverted, unparseable, wider than the 400-day retention "
                "of the availability intervals or holds more intervals than one "
                "response carries."
            ),
        },
    },
)
async def read_uptime(
    session: SessionDep,
    _viewer: ViewerDep,
    host_id: Annotated[
        str | None,
        Query(description="Restrict the read to one host (a host ULID); omit for the fleet."),
    ] = None,
    from_: Annotated[
        str | None,
        Query(
            alias="from",
            description="Window start: an ISO-8601 timestamp or a look-back such as -1h.",
        ),
    ] = None,
    to: Annotated[
        str | None,
        Query(description="Window end as an ISO-8601 timestamp; defaults to now."),
    ] = None,
) -> UptimeResponse:
    """Return the availability intervals of a window and their interval-derived totals.

    The window is resolved by ``app.influx.queries.parse_window`` — the six-hour default
    when both ends are absent, a look-back such as ``-1h`` for ``from``, and ``422
    invalid_range`` for a window that is unparseable or inverted. ``host_id`` narrows the
    read to one host; without it the answer covers the whole fleet. The totals measure
    judged host-time — the requested window clipped per host to its ``registered_at`` and
    to the present instant, summed over the hosts the read covers — so
    ``availability_percent`` stays at most 100 and agrees with ``GET /api/v1/reports/sla``
    over the same window.

    The rows and the totals both come from ``app.services.uptime`` — the module that owns
    ``host_status_events`` — and the totals are taken from the very rows the list carries,
    so one read of the window answers both halves of the response and the figures cannot
    describe a different interval set from the list beside them. A window holding more than
    :data:`app.services.uptime.MAX_INTERVALS` intervals is refused ``422 invalid_range``
    rather than truncated, so an accepted answer always carries every interval of its
    window. An empty interval list is never an error: a host that has not reported yet (or
    a window before it was enrolled) answers ``200`` with ``intervals: []`` and its totals,
    and the dashboard says "no availability data" rather than showing downtime.
    """
    start, stop = parse_window(from_, to)
    scope = _filter_value(host_id)
    # An omitted ``to`` resolves to the instant ``parse_window`` read the clock for, so that
    # instant is the reference the interval read has to judge openness against: a second,
    # later clock reading would place the window end microseconds in the past and close an
    # interval that is still open with an ``ended_at`` it does not have. A window that
    # closed in the past keeps clipping an open interval to its own end.
    reference = stop if to is None else None
    rows = await uptime.intervals(session, scope, start, stop, now=reference)
    # The totals are summed from ``rows`` rather than re-read: a second select would take
    # its own snapshot, and an interval written between the two reads would make the list
    # and the figures of one response disagree.
    figures = await uptime.totals(session, scope, start, stop, now=reference, rows=rows)
    return UptimeResponse(intervals=rows, totals=UptimeTotals.model_validate(figures))


@router.get(
    "/incidents",
    response_model=list[IncidentRead],
    summary="Read the incident timeline",
    responses={
        422: {
            "model": ErrorEnvelope,
            "description": (
                "The window is inverted, unparseable or wider than the 180-day retention "
                "of the incident timeline's failed-deployment source, or the host_id "
                "filter is not a 26-character uppercase ULID (invalid_host_id, with a "
                "fixed message that never echoes the rejected text)."
            ),
        },
    },
)
async def list_incidents(
    session: SessionDep,
    _viewer: ViewerDep,
    host_id: Annotated[
        str | None,
        Query(description="Restrict the timeline to one host (a host ULID); omit for the fleet."),
    ] = None,
    from_: Annotated[
        str | None,
        Query(
            alias="from",
            description="Window start: an ISO-8601 timestamp or a look-back such as -1h.",
        ),
    ] = None,
    to: Annotated[
        str | None,
        Query(description="Window end as an ISO-8601 timestamp; defaults to now."),
    ] = None,
) -> list[IncidentRead]:
    """Return the merged incident timeline of a window, oldest first.

    Host availability boundaries, alert transitions and failed deployments inside
    ``[from, to)`` are merged by :func:`app.services.sla.timeline` — the same builder the
    SLA report carries — into one chronologically ordered list over the half-open window,
    so two adjacent windows never both report the event on their shared boundary. The
    answer is bounded at :data:`app.services.sla.MAX_INCIDENTS` rows, keeping the newest of
    the window, and every row's ``summary`` is one sentence assembled in the service with
    no credential or raw alert payload in it.

    An empty list is a valid answer: a quiet window has no incidents, and the timeline
    renders that as "no incidents in this window" rather than as a failure. A window that
    is unparseable, inverted or wider than the 180-day retention of the failed-deployment
    source is ``422 invalid_range`` with ``details={"max_days": 180}``, because a timeline
    missing its ``deployment_failed`` rows would read as a complete one.

    ``host_id`` is one host filter: a blank value is read as no filter over the whole fleet,
    a value that is not a 26-character uppercase ULID is refused ``422 invalid_host_id``
    with a fixed message that never echoes the rejected text, and a well-formed id that
    matches no host answers ``200`` with an empty timeline rather than a refusal.
    """
    start, stop = parse_window(from_, to)
    _refuse_wide_window(start, stop)
    scope = _filter_value(host_id)
    return await sla.timeline(
        session,
        start=start,
        stop=stop,
        host_ids=[scope] if scope is not None else None,
    )
