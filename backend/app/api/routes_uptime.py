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
is an optional filter: with it the read covers one host, without it the whole fleet. A
fleet read keeps the per-host meaning of the totals — every host contributes the window's
width to ``total_seconds`` — so ``availability_percent`` stays the time-weighted fleet
figure and can never exceed 100 %. Every interval is clipped to the window, and a window
wider than the 400-day retention of ``host_status_events`` is refused with
``invalid_range`` rather than answered with a partial history that reads as complete
availability.

``GET /api/v1/incidents``
-------------------------
Answers a chronological ``list[IncidentRead]`` — the timeline plan 0.4.6 defines as
"``alert_events`` plus ``host_status_events``" (docs/api.md, "Uptime, SLA reports and
incidents"). Three sources are merged:

* ``host_status_events`` through :func:`app.services.uptime.status_transitions`: a ``down``
  interval opens a ``host_down`` row at its ``started_at``; an ``up`` interval opens a
  ``host_up`` row at its ``started_at`` only when the host's preceding interval was
  ``down``, so the first report of a newly enrolled host is not reported as a recovery.
  The preceding status is read over the intervals that began before the window too, so a
  recovery inside the window from an outage that began before it is still a ``host_up``.
* ``alert_events`` joined to ``alert_instances``, ``hosts`` and ``alert_rules``: one row
  per transition at ``created_at``, kind ``alert_firing`` / ``alert_acknowledged`` /
  ``alert_resolved`` / ``alert_silenced`` (any other ``event_type`` keeps the
  ``alert_<type>`` spelling so a transition this build does not know renders neutrally
  rather than disappearing), and ``alert_id`` the instance id.
* ``deployments`` in state ``failed``: a ``deployment_failed`` row at ``finished_at``,
  falling back to ``started_at`` for a row that carries no finish time.

``summary`` is one sentence assembled here from the host's stored display name, the rule's
name, the rule's target and a controlled reason token; it carries no credential, no raw
alert payload and no free text a user or a host supplied. ``host_id``, ``host_name`` and the
computed ``host`` mirror are ``None`` only for a row that names no host, and every row this
router builds names one. ``at`` is inclusive of ``from`` and exclusive of ``to`` — the
half-open window ``routes_services`` and ``routes_hosts`` use — so two adjacent windows never
both report the event on their shared boundary. A window wider than the 400-day retention
of the interval and alert tables is refused ``422 invalid_range``.

The answer is bounded: at most :data:`MAX_INCIDENTS` rows are returned, the newest of the
window, ordered by ``at`` ascending with a total tie-break on kind, host, summary and alert
id so the timeline cannot reshuffle between two reads. A fleet with a long, busy history
therefore cannot stream an unbounded response into the browser, and what a bounded answer
keeps is the recent end of the window, which is what an incident timeline is read for.

Where the incident read lives, and why
--------------------------------------
The projection lives in this router rather than in a service module because it merges three
tables for one response contract: ``app.services.uptime`` stays the sole reader and writer
of ``host_status_events`` for availability arithmetic (which is what ``GET /api/v1/uptime``
calls), and no alerting service is imported because ``alert_events`` is read here the same
way ``routes_services`` reads its own history. ``GET /api/v1/reports/sla`` builds its own
incident list from the same tables for its own response; the two surfaces keep the same
kinds, order and half-open window semantics so the report and the timeline agree.

No user rules govern this file (plan 0.12 records that none were provided).
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Annotated, Final

from fastapi import APIRouter, Query
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import SessionDep, ViewerDep
from app.db.models import (
    AlertEvent,
    AlertInstance,
    AlertRule,
    Deployment,
    DeploymentKind,
    DeploymentStatus,
    Host,
)
from app.influx.queries import parse_window
from app.schemas.common import AppError, ErrorCode, ErrorEnvelope
from app.schemas.reports import IncidentRead
from app.schemas.uptime import UptimeResponse, UptimeTotals
from app.services import uptime

__all__ = ["router"]

router = APIRouter(tags=["uptime"])

# The most incident rows one response carries: the newest of the window. The timeline is a
# transition record rather than a sample stream, so even a busy 200-host fleet over a month
# sits well below this; the bound exists so a pathological window (or a flapping host) can
# never turn one request into an unbounded response.
MAX_INCIDENTS: Final[int] = 1_000

# ``host_status_events``, ``alert_instances`` and ``alert_events`` are retained 400 days
# (plan 0.4.4), so a wider timeline window could only be answered partially.
_INCIDENT_WINDOW_MAX: Final[timedelta] = uptime.MAX_WINDOW

# The controlled reason tokens ``host_status_events.reason`` carries and the phrase each
# one reads as in a timeline sentence. An unknown or absent token falls back to "went down",
# which is true of every ``down`` interval whatever opened it.
_HOST_DOWN_PHRASES: Final[dict[str, str]] = {
    "silence": "stopped reporting",
    "agent_disconnected": "lost its agent connection",
    "auth_failed": "failed agent authentication",
    "host_down": "went down",
}

# The alert transition names ``alert_events.event_type`` holds and the incident kind each
# publishes (plan 0.7.3, ``app.schemas.reports.IncidentKind``).
_ALERT_KIND_BY_EVENT: Final[dict[str, str]] = {
    "firing": "alert_firing",
    "acknowledged": "alert_acknowledged",
    "resolved": "alert_resolved",
    "silenced": "alert_silenced",
}

# The verb each known alert kind reads as in a timeline sentence.
_ALERT_VERBS: Final[dict[str, str]] = {
    "alert_firing": "fired",
    "alert_acknowledged": "was acknowledged",
    "alert_resolved": "was resolved",
    "alert_silenced": "was silenced",
}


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


def _utc(moment: datetime) -> datetime:
    """Return ``moment`` as an aware UTC datetime, reading a naive value as UTC.

    Every timestamp this API stores and emits is UTC (plan 0.7.2). A driver result is
    already aware for a ``timestamptz`` column, and reading a naive one as UTC keeps a row
    from failing :class:`app.schemas.common.UtcDatetime` on the way out instead of placing
    it hours away in the server's local zone.
    """
    if moment.tzinfo is None or moment.utcoffset() is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def _refuse_wide_window(start: datetime, stop: datetime) -> None:
    """Refuse a timeline window wider than the tables that answer it are retained for.

    ``host_status_events``, ``alert_instances`` and ``alert_events`` are retained 400 days
    (plan 0.4.4), so a wider window could only be answered with a partial timeline that
    reads as a complete one. It is the same ``422 invalid_range`` refusal
    :mod:`app.services.uptime` raises for an interval read of that width.
    """
    if stop - start > _INCIDENT_WINDOW_MAX:
        raise AppError(
            code=ErrorCode.invalid_range,
            message=(
                "the requested window is wider than the 400-day retention of the incident timeline"
            ),
            status_code=422,
            details={"max_days": _INCIDENT_WINDOW_MAX.days},
        )


def _alert_kind(event_type: str) -> str:
    """Map an ``alert_events.event_type`` onto the incident kind the timeline publishes.

    ``alert_events`` stores the transition's own name — ``firing``, ``acknowledged``,
    ``resolved``, ``silenced`` — and the incident row publishes the ``alert_``-prefixed
    spelling :data:`app.schemas.reports.IncidentKind` lists. An event type this build does
    not know keeps the same ``alert_<type>`` spelling instead of being dropped: the kind is
    a plain string on the wire so a newer transition renders neutrally (plan 0.7.3), and a
    type that already carries the prefix is passed through unchanged.
    """
    token = event_type.strip().lower()
    if token == "":
        return "alert_event"
    if token.startswith("alert_"):
        return token
    return _ALERT_KIND_BY_EVENT.get(token, f"alert_{token}")


def _host_down_summary(host_name: str, reason: str | None) -> str:
    """Return the one-sentence timeline entry for a host that stopped being available."""
    phrase = _HOST_DOWN_PHRASES.get((reason or "").strip().lower(), "went down")
    return f"Host {host_name} {phrase}."


def _host_up_summary(host_name: str) -> str:
    """Return the one-sentence timeline entry for a host that recovered."""
    return f"Host {host_name} recovered."


def _alert_summary(kind: str, rule_name: str, host_name: str, target: str | None) -> str:
    """Return the one-sentence timeline entry for an alert transition.

    The sentence names the rule, its target when it has one (a mount path for a disk rule,
    the watched process or unit for an absence rule) and the host. It carries no threshold
    reading, no note and no recipient: none of those is a field of ``IncidentRead``, and
    the timeline is readable by every role and safe to paste.
    """
    verb = _ALERT_VERBS.get(kind, "changed")
    subject = f"Alert {rule_name}" + (f" ({target})" if target else "")
    return f"{subject} {verb} on {host_name}."


def _deployment_summary(host_name: str, kind: str) -> str:
    """Return the one-sentence timeline entry for a failed deployment or rollback."""
    label = "Rollback" if kind == DeploymentKind.rollback else "Deployment"
    return f"{label} failed on {host_name}."


def _incident_key(item: IncidentRead) -> tuple[datetime, str, str, str, int]:
    """Return the total order the timeline is sorted by.

    ``at`` first, then the remaining members so two rows that happened in the same instant
    — a host marked down in the second its CPU alert fired — never swap places between two
    reads of the same window.
    """
    return (
        item.at,
        item.kind,
        item.host_name or "",
        item.summary,
        item.alert_id or 0,
    )


def _chronological(items: Sequence[IncidentRead]) -> list[IncidentRead]:
    """Return ``items`` oldest-first, keeping at most :data:`MAX_INCIDENTS` newest rows."""
    ordered = sorted(items, key=_incident_key)
    if len(ordered) > MAX_INCIDENTS:
        return ordered[-MAX_INCIDENTS:]
    return ordered


async def _host_status_incidents(
    session: AsyncSession, start: datetime, stop: datetime, host_id: str | None
) -> list[IncidentRead]:
    """Return the ``host_down`` and ``host_up`` rows of the timeline for one window.

    The boundaries come from :func:`app.services.uptime.status_transitions`, which keeps
    this router out of ``host_status_events`` and applies the interval module's own window
    and status rules.
    """
    incidents: list[IncidentRead] = []
    boundaries = await uptime.status_transitions(
        session, start, stop, host_id=host_id, limit=MAX_INCIDENTS
    )
    for boundary in boundaries:
        if boundary.status == "down":
            incidents.append(
                IncidentRead(
                    at=boundary.started_at,
                    kind="host_down",
                    host_id=boundary.host_id,
                    host_name=boundary.host_name,
                    summary=_host_down_summary(boundary.host_name, boundary.reason),
                    alert_id=None,
                )
            )
        elif boundary.recovery:
            incidents.append(
                IncidentRead(
                    at=boundary.started_at,
                    kind="host_up",
                    host_id=boundary.host_id,
                    host_name=boundary.host_name,
                    summary=_host_up_summary(boundary.host_name),
                    alert_id=None,
                )
            )
    return incidents


async def _alert_incidents(
    session: AsyncSession, start: datetime, stop: datetime, host_id: str | None
) -> list[IncidentRead]:
    """Return the alert-transition rows of the timeline for one window.

    One row per ``alert_events`` transition whose ``created_at`` falls inside
    ``[start, stop)``, joined to the instance it belongs to, the host that instance names
    and the rule that opened it. ``alert_id`` is the instance id so the timeline can link
    to ``GET /api/v1/alerts``; the actor and the numeric reading stay in the tables because
    :class:`app.schemas.reports.IncidentRead` carries neither.
    """
    statement = (
        select(
            AlertEvent.id.label("event_id"),
            AlertEvent.event_type.label("event_type"),
            AlertEvent.created_at.label("created_at"),
            AlertInstance.id.label("instance_id"),
            AlertInstance.host_id.label("host_id"),
            AlertInstance.target.label("target"),
            Host.name.label("host_name"),
            AlertRule.name.label("rule_name"),
        )
        .join(AlertInstance, AlertInstance.id == AlertEvent.instance_id)
        .join(Host, Host.id == AlertInstance.host_id)
        .join(AlertRule, AlertRule.id == AlertInstance.rule_id)
        .where(AlertEvent.created_at >= start, AlertEvent.created_at < stop)
    )
    if host_id is not None:
        statement = statement.where(AlertInstance.host_id == host_id)
    statement = statement.order_by(AlertEvent.created_at.desc(), AlertEvent.id.desc()).limit(
        MAX_INCIDENTS
    )
    rows = (await session.execute(statement)).all()

    incidents: list[IncidentRead] = []
    for row in rows:
        kind = _alert_kind(row.event_type)
        incidents.append(
            IncidentRead(
                at=_utc(row.created_at),
                kind=kind,
                host_id=row.host_id,
                host_name=row.host_name,
                summary=_alert_summary(kind, row.rule_name, row.host_name, row.target),
                alert_id=int(row.instance_id),
            )
        )
    return incidents


async def _deployment_incidents(
    session: AsyncSession, start: datetime, stop: datetime, host_id: str | None
) -> list[IncidentRead]:
    """Return the ``deployment_failed`` rows of the timeline for one window.

    A deployment row is a failure when its ``status`` is ``failed``; its instant is
    ``finished_at``, falling back to ``started_at`` for a row that carries no finish time,
    and it must fall inside ``[start, stop)``.
    """
    event_at = func.coalesce(Deployment.finished_at, Deployment.started_at)
    statement = (
        select(
            Deployment.id.label("deployment_id"),
            Deployment.host_id.label("host_id"),
            Deployment.kind.label("kind"),
            Host.name.label("host_name"),
            event_at.label("event_at"),
        )
        .join(Host, Host.id == Deployment.host_id)
        .where(
            Deployment.status == DeploymentStatus.failed,
            event_at >= start,
            event_at < stop,
        )
    )
    if host_id is not None:
        statement = statement.where(Deployment.host_id == host_id)
    statement = statement.order_by(event_at.desc(), Deployment.id.desc()).limit(MAX_INCIDENTS)
    rows = (await session.execute(statement)).all()

    return [
        IncidentRead(
            at=_utc(row.event_at),
            kind="deployment_failed",
            host_id=row.host_id,
            host_name=row.host_name,
            summary=_deployment_summary(row.host_name, row.kind),
            alert_id=None,
        )
        for row in rows
    ]


@router.get(
    "/uptime",
    response_model=UptimeResponse,
    summary="Read availability intervals and their totals",
    responses={
        422: {
            "model": ErrorEnvelope,
            "description": (
                "The window is inverted, unparseable or wider than the 400-day retention "
                "of the availability intervals."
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
    read to one host; without it the answer covers the whole fleet, its totals measuring
    host-time so ``availability_percent`` stays a fraction of 100.

    The rows and the totals both come from ``app.services.uptime`` — the module that owns
    ``host_status_events`` — so the list and the figures in one response cannot disagree.
    An empty interval list is never an error: a host that has not reported yet (or a window
    before it was enrolled) answers ``200`` with ``intervals: []`` and its totals, and the
    dashboard says "no availability data" rather than showing downtime.
    """
    start, stop = parse_window(from_, to)
    scope = _filter_value(host_id)
    rows = await uptime.intervals(session, scope, start, stop)
    figures = await uptime.totals(session, scope, start, stop)
    return UptimeResponse(intervals=rows, totals=UptimeTotals.model_validate(figures))


@router.get(
    "/incidents",
    response_model=list[IncidentRead],
    summary="Read the incident timeline",
    responses={
        422: {
            "model": ErrorEnvelope,
            "description": (
                "The window is inverted, unparseable or wider than the 400-day retention "
                "of the incident timeline."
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
    ``[from, to)`` are merged into one chronologically ordered list — the half-open window
    so two adjacent windows never both report the event on their shared boundary. The
    answer is bounded at :data:`MAX_INCIDENTS` rows, keeping the newest of the window, and
    every row's ``summary`` is one sentence assembled here with no credential or raw alert
    payload in it.

    An empty list is a valid answer: a quiet window has no incidents, and the timeline
    renders that as "no incidents in this window" rather than as a failure. A window that
    is unparseable, inverted or wider than the 400-day retention of the tables that answer
    it is ``422 invalid_range``, because a shortened timeline would read as a complete one.
    """
    start, stop = parse_window(from_, to)
    _refuse_wide_window(start, stop)
    scope = _filter_value(host_id)
    incidents: list[IncidentRead] = []
    incidents.extend(await _host_status_incidents(session, start, stop, scope))
    incidents.extend(await _alert_incidents(session, start, stop, scope))
    incidents.extend(await _deployment_incidents(session, start, stop, scope))
    return _chronological(incidents)
