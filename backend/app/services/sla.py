"""Contractual SLA reporting and the incident timeline from the interval record.

``GET /api/v1/reports/sla`` and ``GET /api/v1/incidents`` (plan 0.7.3) are the two reads
of feature 9 — uptime, SLA and the incident timeline (plan 0.4.8) — and both are computed
on request from PostgreSQL and never snapshotted (plan 0.4.6), so a corrected
acknowledgement or a newly closed interval shows up on the next call. Six invariants keep
the report truthful, and each one is the reason a line below exists.

* **Availability is interval-derived.** Plan 0.4.4 makes ``host_status_events`` the
  contract: available time is the sum of the host's ``up`` intervals clipped to the
  window, and downtime is the rest of the window. InfluxDB is never the reported figure —
  the hourly ``count()`` from :func:`app.influx.queries.availability_query` is a
  reconciliation number displayed beside it and never in its place. One grouped query
  answers the whole report: the builder takes every selected host id, groups by
  ``host_id`` and returns each record with the host it counts, so a fleet-wide report
  costs one store read however many hosts it covers. A store that is down leaves every
  host's figure ``None`` (rendered as ``null``) instead of failing the report; the
  contractual numbers come from PostgreSQL and survive an InfluxDB outage. A store that
  does not answer its ping is asked nothing at all, so an outage costs the report one
  bounded probe instead of a ten-second query.
* **The window is half-open, ``[begin, end)``, capped at 400 days and cut at now.** Both
  ends are read as UTC, a naive value being UTC rather than the server's local time. A
  window that is empty, inverted or wider than :data:`app.services.uptime.MAX_WINDOW`
  raises ``invalid_range`` (422) rather than answering from a table whose retention worker
  has already dropped the older rows: a shortened history reads as complete availability,
  which is the one thing an SLA screen must never show (plan 0.4.4: ``alert_instances``,
  ``alert_events`` and ``host_status_events`` are retained 400 days). The incident
  timeline has a tighter ceiling of its own — :data:`INCIDENT_WINDOW_MAX`, 180 days, the
  retention of its failed-deployment source (plan 0.4.4: ``deployments`` are retained 180
  days) — and a wider timeline window is refused rather than answered with a timeline that
  silently omits every ``deployment_failed`` row. The end is then
  clamped to the current instant, because a window reaching into the future holds no
  measured time: without the clamp a request ending tomorrow would charge every host a day
  of downtime it has not had. A window lying wholly in the future is left with no width
  and refused as ``invalid_range`` like any other empty one.
* **A host is judged only over the time it existed.** ``total_seconds`` is the window
  clipped to ``hosts.registered_at``, so a host enrolled yesterday is not charged for a
  month it was not in the fleet, and an ``up`` interval that started before enrolment
  cannot add time the host did not have. A host whose registered time is at or past the
  window end has no width at all and reads ``100.0`` percent — an empty window holds no
  unavailable time to report.
* **Incidents come from the alert instances that have fired and overlap the window, and
  MTTA/MTTR are ``None`` when nothing was measured.** ``incident_count`` counts every
  ``alert_instances`` row overlapping the window that has fired: the alerting service has
  written its firing ``alert_events`` row (``alert_firing``, or the bare ``firing``
  spelling earlier rows carry — :data:`_FIRING_EVENT_TYPES`) and the instance is not
  ``pending``. A ``pending`` instance has only breached under the rule's
  ``consecutive_breaches`` — it has no firing row and sends nothing — and a pending
  instance the next healthy evaluation closes resolves without ever having fired, its only
  event being ``alert_resolved``; neither counts as an incident nor adds incident
  downtime, so a single-sample spike reports nothing in the SLA figures (plan 0.10.2 #4).
  An instance that fired stays counted when it is acknowledged, silenced or resolved
  (plan 0.4.8: maintenance windows are not exclusions; plan 0.10.2 #9). The mean time to
  acknowledge and to resolve are taken over the acknowledgement and resolution instants
  that fall inside the window, clamped at zero so a clock oddity cannot produce a negative
  duration, and each is ``None`` rather than ``0.0`` when that set is empty, so the
  dashboard can say "not measured" instead of reporting an instant response. The fleet's
  two means are pooled over every incident of the selected hosts, never a mean of the
  per-host means: a host with one incident and a host with ten must not count the same.
  ``incident_downtime_seconds`` is the downtime the plan derives from those same
  ``alert_instances`` rows (plan 0.4.6): the sum, over the counted instances, of the
  seconds each covers inside it — ``started_at`` to ``resolved_at`` or the window end,
  clipped at both ends. It is published beside the interval-derived ``downtime_seconds``
  and never replaces it: the contractual figure stays interval-derived (plan 0.4.4), so a
  host down with no alert instance still shows its downtime minutes and zero incidents.
* **The fleet availability is time-weighted.** ``available_seconds``, ``total_seconds``,
  ``downtime_seconds`` and ``incident_downtime_seconds`` are sums of the per-host rows and
  the percentage is the ratio of the first two, so a hundred healthy hosts do not outvote
  one that was down. ``hosts_below_target`` counts the rows whose explicit ``meets_target``
  flag is false, and each row's flag is set here against the ``target`` of the report the
  row belongs to — the schema's default would compare against
  :data:`app.schemas.reports.DEFAULT_SLA_TARGET` and silently judge every custom-target
  report against 99.9 %.
* **The timeline is one chronological list from three sources, built once.** Host status
  boundaries (``app.services.uptime.status_transitions``: every ``down`` interval, and an
  ``up`` interval only when it recovers from a ``down`` one), alert transitions
  (``alert_events`` created inside the window for an instance of a selected host) and
  failed deployments (``coalesce(finished_at, started_at)`` inside the window) are each
  bounded in SQL to the newest :data:`MAX_INCIDENTS` rows of the window before they are
  merged in ascending time order with a deterministic tiebreak, and the merge keeps the
  newest :data:`MAX_INCIDENTS` of all three, so the same window always answers the same
  order and a window at the :data:`INCIDENT_WINDOW_MAX` ceiling reads thousands of rows
  rather than the whole retained history. No timeline window is ever wider than that
  ceiling — the retention of its shortest-lived source — so a timeline answer is never
  partial; a report window wider than it carries the timeline of its newest
  :data:`INCIDENT_WINDOW_MAX` span, the part every source is complete for, while its
  availability and incident counts stay over the full window. The same projection answers
  ``GET /api/v1/incidents`` and ``SlaReportResponse.incidents``, so the timeline endpoint
  and the report cannot disagree. A summary is one sentence assembled here from the rule
  name, the verb and the host: no alert value, payload or credential is read or rendered
  (plan 0.4.7).

Selection and refusal
---------------------
``host_ids`` absent or empty selects every host, ordered by name then id so a report's
rows do not move between calls. All three entry points — :func:`report`, :func:`incidents`
and :func:`timeline` — pass the selection through :func:`_validated_host_ids` before any
statement is issued, so every one of them validates each supplied entry against the shared
:data:`app.schemas.common.ULID` type: a malformed id is ``invalid_host_id`` (422) with the
rejected text never echoed. Duplicates collapse before the selection is counted, and a
selection naming more than :data:`MAX_SELECTED_HOSTS` (500) distinct hosts is
``validation_error`` (422) with ``details={"max_selected_hosts": 500}`` and none of the ids
echoed: an over-wide list is refused as the caller's mistake rather than allowed to fail
the ``Host.id.in_`` bind as an ``internal_error`` (500). A well-formed id that names no
host is ``not_found`` (404) whose ``details["host_ids"]`` echoes at most
:data:`MAX_ECHOED_UNKNOWN_HOST_IDS` (10) of them, sorted, with ``details["unknown_count"]``
carrying how many in all were unknown when more were named — an operator asking about a
deleted host is told so rather than shown a report over the remaining ones, while one
refusal over a :data:`MAX_SELECTED_HOSTS`-wide selection stays a small error body rather
than echoing every caller-supplied id. :func:`timeline` is the exception: it answers ``[]``
for a selection that matches no host, because the incident endpoint reads an unknown filter
as a quiet timeline rather than as a mistake.
An unexpected ``host_status_events.status`` value is an invariant failure
(``internal_error``, 500) rather than a guess: the table's CHECK admits only ``up`` and
``down``, and inventing availability for a row nobody can read would overstate uptime.

Every statement here is an SQLAlchemy 2.0 typed ``select()`` with bind parameters and no
string interpolation. The only I/O is the session the caller hands in plus the one grouped
InfluxDB read for the reconciliation, so a report over a large fleet opens one store query
rather than one per host.
"""

from __future__ import annotations

import logging
import math
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Final, NoReturn

from pydantic import TypeAdapter, ValidationError
from sqlalchemy import func, literal, or_, select, true
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import (
    AlertEvent,
    AlertInstance,
    AlertRule,
    AlertState,
    Deployment,
    DeploymentKind,
    DeploymentStatus,
    DeploymentTarget,
    Host,
    HostStatusEvent,
    HostStatusEventStatus,
)
from app.influx import client as influx_client
from app.influx.queries import availability_query
from app.schemas.common import ULID, AppError, ErrorCode
from app.schemas.reports import (
    DEFAULT_SLA_TARGET,
    IncidentRead,
    SlaFleetReport,
    SlaHostReport,
    SlaReportResponse,
    SlaWindow,
)
from app.services.uptime import MAX_WINDOW, status_transitions

__all__ = [
    "INCIDENT_WINDOW_MAX",
    "MAX_ECHOED_UNKNOWN_HOST_IDS",
    "MAX_INCIDENTS",
    "MAX_SELECTED_HOSTS",
    "availability_percent",
    "incidents",
    "mean_seconds",
    "overlap_seconds",
    "report",
    "timeline",
]

logger = logging.getLogger(__name__)

# The most incident rows one timeline carries: the newest of the window. ``GET
# /api/v1/incidents`` and ``SlaReportResponse.incidents`` are the same projection, so both
# apply the same bound; a transition record even for a busy 200-host fleet over a month sits
# well below it, and the bound keeps a pathological window from streaming an unbounded
# response into the browser.
MAX_INCIDENTS: Final[int] = 1_000

# The most hosts one report selection may name, counted after duplicates collapse: well
# past the 200-host sizing the plan targets (plan 0.1.3) and far below the per-statement
# parameter ceiling the PostgreSQL driver allows, so an over-wide ``host_ids`` list is
# refused as ``validation_error`` (422) instead of failing the ``Host.id.in_`` bind as an
# ``internal_error`` (500).
MAX_SELECTED_HOSTS: Final[int] = 500

# The most unknown host ids one ``not_found`` refusal echoes back, sorted. The caller
# already has its own selection, so a handful of ids names the mistake and
# ``unknown_count`` says how many were unknown in all; without the bound a refusal over a
# 500-id selection would echo every caller-supplied identifier back as a ~13 KB body.
MAX_ECHOED_UNKNOWN_HOST_IDS: Final[int] = 10

# The widest incident timeline window that can be answered completely: 180 days. The
# timeline's three sources do not share one retention — failed deployments are retained 180
# days (plan 0.4.4) while ``alert_instances``, ``alert_events`` and ``host_status_events``
# are retained 400 days — so a wider timeline window would silently omit every
# ``deployment_failed`` row and read as a complete history. The SLA report's availability
# and incident counts keep reading the 400-day tables (:data:`app.services.uptime.MAX_WINDOW`)
# and are unaffected; only its timeline is bounded to this ceiling.
INCIDENT_WINDOW_MAX: Final[timedelta] = timedelta(days=180)

# The two columns the availability reconciliation reads out of a record (plan 0.7.2): the
# host the grouped query counted, and that host's hourly count of cpu samples. Column names,
# never query text.
_HOST_ID_COLUMN: Final[str] = "host_id"
_VALUE_COLUMN: Final[str] = "_value"

# The availability of a window that holds no judged time at all: an empty window, or a host
# that was enrolled after the window closed. It carries no unavailable time to report, so
# it reads full rather than unknown.
_FULL_AVAILABILITY: Final[float] = 100.0

# A percentage is rounded here and a duration to whole seconds in :func:`mean_seconds`, so
# two reports over the same rows serialise byte for byte the same (plan 0.14.2: a report is
# evidence, and evidence that moves in the eighth decimal between two calls is not).
_PERCENT_DECIMALS: Final[int] = 4

# One adapter for the ULID pattern, shared by every request: building it per call would
# recompile the pattern on every report.
_ULID_ADAPTER: TypeAdapter[str] = TypeAdapter(ULID)

# The HTTP status each refusal carries: the window and the target are the caller's input
# (422), an unknown host is absent (404), and a row the schema forbids is our fault (500).
_INVALID_RANGE_STATUS: Final[int] = 422
_VALIDATION_STATUS: Final[int] = 422
_INVALID_HOST_ID_STATUS: Final[int] = 422
_NOT_FOUND_STATUS: Final[int] = 404
_INTERNAL_STATUS: Final[int] = 500

# The ``alert_events.event_type`` tokens a client sends today, mapped to the timeline
# kind they render as (plan 0.7.3). A token outside this table keeps its own spelling
# under the ``alert_`` prefix instead of being dropped, so a later event type still shows
# up in the timeline rather than disappearing from it.
_ALERT_EVENT_KINDS: Final[dict[str, str]] = {
    "firing": "alert_firing",
    "acknowledged": "alert_acknowledged",
    "ack": "alert_acknowledged",
    "resolved": "alert_resolved",
    "silenced": "alert_silenced",
    "silence": "alert_silenced",
    "pending": "alert_pending",
}

# The verb each alert kind renders with in its one-sentence summary.
_ALERT_EVENT_VERBS: Final[dict[str, str]] = {
    "alert_firing": "fired",
    "alert_acknowledged": "acknowledged",
    "alert_resolved": "resolved",
    "alert_silenced": "silenced",
    "alert_pending": "pending",
}

# The ``alert_events.event_type`` spellings that record an instance firing: the
# ``alert_firing`` token ``app.services.alerting`` writes (its ``EVENT_FIRING``) and the
# bare ``firing`` spelling earlier rows and the test fixtures carry — :func:`_alert_event_kind`
# renders both as the ``alert_firing`` timeline kind.
_FIRING_EVENT_TYPES: Final[tuple[str, ...]] = ("firing", "alert_firing")

# The wording each controlled ``host_status_events.reason`` token renders with in a
# host-down summary (the vocabulary is ``app.services.uptime.OPEN_REASONS``). The
# dashboard words the same tokens identically
# (``frontend/src/features/uptime/IncidentTimeline.tsx``), so the sentence the API returns
# reads the same as the one the timeline shows. A token outside this table is still
# worded for the operator by :func:`_reason_wording`.
_REASON_LABELS: Final[dict[str, str]] = {
    "silence": "stopped reporting",
    "agent_disconnected": "agent disconnected",
    "host_down": "host down",
    "closed": "interval closed",
    "auth_failed": "authentication failed",
}

# The shape of a reason token, the pattern ``app.services.uptime`` enforces on a reason it
# records. Used only to tell a snake_case token to humanise from free text a manual row
# carries and must keep as recorded; the length bound is omitted because any snake_case
# value is a token.
_REASON_TOKEN: Final[re.Pattern[str]] = re.compile(r"^[a-z][a-z0-9_]*$")


def _fail(
    code: ErrorCode,
    message: str,
    *,
    details: dict[str, object] | None = None,
    status_code: int = 400,
) -> NoReturn:
    """Raise the single error shape this module produces and stop."""
    raise AppError(code=code, message=message, status_code=status_code, details=details)


def _as_utc(moment: datetime) -> datetime:
    """Return ``moment`` as an aware UTC datetime, reading a naive value as UTC.

    The rule ``app.influx.queries`` and ``app.services.uptime`` apply as well: every
    timestamp this API stores and emits is UTC (plan 0.7.2), and a naive value — from a
    caller that forgot its zone, or from a fake session in a unit test — means UTC rather
    than the server's local time, which would shift the window by an operator's offset.
    """
    if moment.tzinfo is None or moment.utcoffset() is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def overlap_seconds(
    start: datetime,
    stop: datetime,
    *,
    host_registered_at: datetime,
    now: datetime,
) -> float:
    """Return the seconds of ``[start, stop)`` the host is judged over.

    That is the window cut at both ends: it cannot begin before the host was enrolled, so
    a host added yesterday is not charged for a month it did not exist for, and it cannot
    extend past ``now``, so a window reaching into the future cannot invent downtime. The
    result is never negative: a host enrolled after the window closed, or a window that
    has not started, has no judged width at all and returns ``0.0``.

    All four arguments are read as UTC, a naive value being UTC rather than the server's
    local time, matching :func:`app.influx.queries.parse_window`.
    """
    begin = _as_utc(start)
    end = min(_as_utc(stop), _as_utc(now))
    host_begin = max(begin, _as_utc(host_registered_at))
    if end <= host_begin:
        return 0.0
    return (end - host_begin).total_seconds()


def availability_percent(available: float, total: float) -> float:
    """Return ``available / total`` as a percentage on the ``0`` to ``100`` scale.

    A ``total`` of zero or less means the host was judged over no time at all — a window
    that closed before it was enrolled, or one that has not started — and reads
    :data:`_FULL_AVAILABILITY`, because an empty window holds no unavailable time to
    report. The result is rounded to four decimals so the same row always serialises the
    same way.
    """
    if total <= 0.0:
        return _FULL_AVAILABILITY
    return round(available / total * 100.0, _PERCENT_DECIMALS)


def mean_seconds(values: Sequence[float]) -> float | None:
    """Return the mean of ``values`` in whole seconds, or ``None`` when there are none.

    ``None`` rather than ``0.0`` is the point (plan 0.4.6): an empty set means nothing was
    acknowledged or resolved in the window, which the dashboard renders as "not measured",
    while ``0.0`` would report a perfect instant response. ``math.fsum`` sums the samples
    exactly, so the mean of a long list does not drift with the order they arrived in.
    """
    if not values:
        return None
    return float(round(math.fsum(values) / len(values)))


def _check_window(start: datetime, stop: datetime) -> tuple[datetime, datetime]:
    """Return ``(start, stop)`` in UTC, refusing an empty, inverted or too wide window.

    Four hundred days is the retention of ``host_status_events``, ``alert_instances`` and
    ``alert_events`` (plan 0.4.4). A wider window cannot be answered from those tables —
    the retention worker has already dropped the older rows — so it is refused rather than
    answered with a partial history that reads as complete availability. Both refusals are
    ``invalid_range`` at 422 with a message naming the reason, matching what
    :func:`app.services.uptime.intervals` and :func:`app.influx.queries.parse_window`
    answer for the same request.
    """
    begin = _as_utc(start)
    end = _as_utc(stop)
    if end <= begin:
        _fail(
            ErrorCode.invalid_range,
            "the requested window is empty or ends before it starts",
            status_code=_INVALID_RANGE_STATUS,
        )
    if end - begin > MAX_WINDOW:
        _fail(
            ErrorCode.invalid_range,
            "the requested window is wider than the 400-day retention of the "
            "availability intervals",
            details={"max_days": MAX_WINDOW.days},
            status_code=_INVALID_RANGE_STATUS,
        )
    return begin, end


def _check_timeline_window(begin: datetime, end: datetime) -> None:
    """Refuse a timeline window wider than the shortest of its sources' retentions.

    The timeline merges host status boundaries, alert transitions and failed deployments,
    and those tables are not retained for the same time: ``deployments`` rows are retained
    180 days (plan 0.4.4) while the interval and alert tables are retained 400 days. A
    window wider than :data:`INCIDENT_WINDOW_MAX` would therefore answer a timeline that
    silently omits every ``deployment_failed`` row, which is the "a shortened history reads
    as complete" failure the report's own 400-day refusal exists to prevent. Both instants
    are expected in UTC already; an empty or inverted window is not this check's concern
    and is refused by :func:`_check_window`. The message and ``details`` shape are the ones
    ``app.api.routes_uptime._refuse_wide_window`` emits, so the route and the service
    answer the same refusal for the same request.
    """
    if end - begin > INCIDENT_WINDOW_MAX:
        _fail(
            ErrorCode.invalid_range,
            "the requested window is wider than the 180-day retention of the incident timeline",
            details={"max_days": INCIDENT_WINDOW_MAX.days},
            status_code=_INVALID_RANGE_STATUS,
        )


def _resolve_window(
    start: datetime,
    stop: datetime,
    now: datetime | None,
) -> tuple[datetime, datetime]:
    """Return the ``(begin, end)`` a report is computed over, cut at the current instant.

    :func:`_check_window` judges the window as it was requested; this then clamps its end
    to ``now``, because a window that reaches into the future holds no measured time and
    charging a host for it would report downtime that has not happened. ``now`` is passed
    in by the entry point rather than read here, so a caller may inject it and no test
    depends on the wall clock; ``None`` means the wall clock is the reference.

    A window that lies wholly in the future has nothing left once its end is clamped and
    is refused as ``invalid_range``, exactly like any other window with no width: a report
    over no time is not an answer to the question that was asked.
    """
    begin, end = _check_window(start, stop)
    reference = datetime.now(UTC) if now is None else _as_utc(now)
    clamped = min(end, reference)
    if clamped <= begin:
        _fail(
            ErrorCode.invalid_range,
            "the requested window has not started yet",
            status_code=_INVALID_RANGE_STATUS,
        )
    return begin, clamped


def _validated_target(target: float) -> float:
    """Return ``target`` as a finite percentage in ``(0, 100]``, or refuse it.

    The route bounds the parameter with ``Query(gt=0, le=100)``, but this service is the
    gate for every caller, and a NaN compares false against both bounds yet would make
    every ``meets_target`` false and every ``hosts_below_target`` the whole fleet.
    """
    value = float(target)
    if not math.isfinite(value) or value <= 0.0 or value > 100.0:
        _fail(
            ErrorCode.validation_error,
            "target must be a finite percentage greater than 0 and at most 100",
            details={"min_exclusive": 0.0, "max": 100.0},
            status_code=_VALIDATION_STATUS,
        )
    return value


def _validated_host_ids(host_ids: Sequence[str] | None) -> list[str] | None:
    """Return the validated host selection, or ``None`` when it selects every host.

    An absent or empty selection means the whole fleet. Each supplied entry must be a
    26-character uppercase ULID — the shape ``hosts.id`` holds — so a malformed id is
    refused as ``invalid_host_id`` at 422 before it can reach a comparison against that
    column or a Flux string. The rejected text is never echoed: it is caller-supplied and
    its only fate here would be a log line. Duplicates collapse, because a host appears
    once in a report however many times the client named it, and a selection that still
    names more than :data:`MAX_SELECTED_HOSTS` distinct hosts once they have collapsed is
    refused as ``validation_error`` at 422 with ``details={"max_selected_hosts": ...}`` —
    again echoing none of the ids — because a list that wide would drive the
    ``Host.id.in_`` bind past the driver's per-statement parameter ceiling and answer a
    500 rather than tell the caller the selection is too wide.
    """
    if not host_ids:
        return None
    validated: list[str] = []
    for raw in host_ids:
        try:
            host_id = _ULID_ADAPTER.validate_python(raw)
        except ValidationError as error:
            raise AppError(
                code=ErrorCode.invalid_host_id,
                message="host_ids must be 26-character uppercase ULIDs",
                status_code=_INVALID_HOST_ID_STATUS,
            ) from error
        if host_id not in validated:
            validated.append(host_id)
    if len(validated) > MAX_SELECTED_HOSTS:
        _fail(
            ErrorCode.validation_error,
            f"host_ids may name at most {MAX_SELECTED_HOSTS} distinct hosts",
            details={"max_selected_hosts": MAX_SELECTED_HOSTS},
            status_code=_VALIDATION_STATUS,
        )
    return validated


@dataclass(frozen=True, slots=True)
class _HostRef:
    """One selected host: the identity, the display name and the enrolment instant."""

    host_id: str
    name: str
    registered_at: datetime


@dataclass(slots=True)
class _HostIncidents:
    """One host's incident arithmetic inside the window.

    ``count`` counts every instance that fired and overlaps the window — the rows
    :func:`_incidents_by_host` admits. The two duration lists hold the samples whose
    acknowledgement or resolution instant fell inside the window, so a mean over either is
    over measured incidents only. ``downtime_seconds`` is the alert-instance-derived
    downtime: the sum of the seconds each counted instance covers inside the window (plan
    0.4.6).
    """

    count: int = 0
    acknowledge_durations: list[float] = field(default_factory=list)
    resolve_durations: list[float] = field(default_factory=list)
    downtime_seconds: float = 0.0


async def _selected_hosts(session: AsyncSession, host_ids: Sequence[str] | None) -> list[_HostRef]:
    """Return the selected hosts ordered by name then id, refusing unknown ids.

    Ordering by ``Host.name ASC, Host.id ASC`` gives every report the same row order for
    the same selection, with the trailing id making it total. A well-formed id that names
    no host is ``not_found`` at 404 whose ``details["host_ids"]`` echoes at most
    :data:`MAX_ECHOED_UNKNOWN_HOST_IDS` of the unknown ids, sorted, with
    ``details["unknown_count"]`` carrying how many in all were unknown when more than that
    were named: the report would otherwise silently cover fewer hosts than the operator
    asked about, which reads as a healthy subset rather than a mistake, and the bound keeps
    one refusal over a :data:`MAX_SELECTED_HOSTS`-wide selection a small error body rather
    than an echo of every id the caller sent. A list of unknown ids that fits within the
    bound carries exactly ``{"host_ids": [...]}``, so the common typo's refusal is
    unchanged.
    """
    statement = select(Host.id, Host.name, Host.registered_at).order_by(
        Host.name.asc(), Host.id.asc()
    )
    if host_ids is not None:
        statement = statement.where(Host.id.in_(host_ids))
    selected = [
        _HostRef(host_id=host_id, name=name, registered_at=_as_utc(registered_at))
        for host_id, name, registered_at in (await session.execute(statement)).all()
    ]
    if host_ids is not None:
        found = {host.host_id for host in selected}
        missing = sorted(set(host_ids) - found)
        if missing:
            details: dict[str, object] = {"host_ids": missing[:MAX_ECHOED_UNKNOWN_HOST_IDS]}
            if len(missing) > MAX_ECHOED_UNKNOWN_HOST_IDS:
                details["unknown_count"] = len(missing)
            _fail(
                ErrorCode.not_found,
                "no host has that id" if len(missing) == 1 else "no host has those ids",
                details=details,
                status_code=_NOT_FOUND_STATUS,
            )
    return selected


async def _available_seconds_by_host(
    session: AsyncSession,
    *,
    begin: datetime,
    end: datetime,
    hosts: Sequence[_HostRef],
) -> dict[str, float]:
    """Return each host's available seconds inside the window, from its ``up`` intervals.

    The statement reads the intervals that overlap the half-open window — started before
    the end and either still open or ended after the start — so an interval that began
    before the window or continues past it is counted only for the part inside it. Each
    row is then clipped at both ends: the start to ``max(started_at, host_begin)``, where
    ``host_begin`` is the window clipped to the host's ``registered_at``, and the end to
    the window end for an interval still open.

    An ``up`` interval adds its clipped width; a ``down`` interval adds nothing, because
    downtime is the window minus availability and a gap in the record is downtime too. A
    status outside the two the table's CHECK admits is reported as an invariant failure
    instead of guessed at: inventing availability for a row nobody can read would
    overstate uptime.
    """
    keys = [host.host_id for host in hosts]
    statement = (
        select(
            HostStatusEvent.host_id,
            HostStatusEvent.status,
            HostStatusEvent.started_at,
            HostStatusEvent.ended_at,
        )
        .where(
            HostStatusEvent.host_id.in_(keys),
            HostStatusEvent.started_at < end,
            or_(HostStatusEvent.ended_at.is_(None), HostStatusEvent.ended_at > begin),
        )
        .order_by(HostStatusEvent.started_at.asc(), HostStatusEvent.id.asc())
    )
    host_begin_by_id = {host.host_id: max(begin, host.registered_at) for host in hosts}
    available: dict[str, float] = dict.fromkeys(keys, 0.0)
    for host_id, status, started_at, ended_at in (await session.execute(statement)).all():
        host_begin = host_begin_by_id[host_id]
        started = _as_utc(started_at)
        clip_start = started if started > host_begin else host_begin
        clip_end = end if ended_at is None else min(_as_utc(ended_at), end)
        if status == HostStatusEventStatus.up:
            available[host_id] += max(0.0, (clip_end - clip_start).total_seconds())
        elif status != HostStatusEventStatus.down:
            _fail(
                ErrorCode.internal_error,
                "host_status_events.status must be 'up' or 'down'",
                status_code=_INTERNAL_STATUS,
            )
    return available


async def _incidents_by_host(
    session: AsyncSession,
    *,
    begin: datetime,
    end: datetime,
    hosts: Sequence[_HostRef],
) -> dict[str, _HostIncidents]:
    """Return each host's incident count and in-window acknowledgement/resolution samples.

    The instances read are those overlapping the half-open window — started before the end
    and either unresolved or resolved after the start — so an incident that began before
    the window and is still open counts in it. Only instances that have fired count
    towards ``incident_count``: the row is not ``pending`` and the alerting service has
    written its firing ``alert_events`` row (:data:`_FIRING_EVENT_TYPES`). A ``pending``
    instance is opened on the first breaching evaluation under the rule's
    ``consecutive_breaches`` with no ``alert_events`` row and sends nothing, and one the
    next healthy evaluation closes resolves without ever having fired — its only event is
    ``alert_resolved`` — so neither counts: counting either would report an incident and
    its downtime for a single-sample spike that never fired (plan 0.10.2 #4). An instance
    that fired still counts its downtime when it is acknowledged, silenced or resolved
    (plan 0.10.2 #9).

    ``downtime_seconds`` accumulates, for every counted instance, the part of it that lies
    inside the window — ``max(started_at, begin)`` to ``min(resolved_at or end, end)`` —
    which is the alert-instance-derived downtime the plan's SLA report derives from
    ``alert_instances`` (plan 0.4.6). It is published beside the interval-derived downtime
    and never replaces it (plan 0.4.4), and it costs no extra query: the two bounds are
    columns this statement already selects.

    The two duration samples are taken only from instances whose acknowledgement or
    resolution instant lies inside ``[begin, end)``: an incident acknowledged before the
    window was not acknowledged in this period, and counting it would drag this period's
    mean towards an older response. A duration is clamped at zero so a clock oddity
    cannot produce a negative mean.
    """
    keys = [host.host_id for host in hosts]
    # Whether an instance ever fired is asked per candidate instance, as a lateral probe
    # into ``alert_events`` by ``instance_id`` — the column ``ix_alert_events_instance_id``
    # leads with — rather than as an uncorrelated ``id IN (SELECT instance_id ...)``: that
    # form resolves the set of every instance that ever fired across the whole 400-day
    # retained event history (plan 0.4.4) before the window predicates can exclude a single
    # row, so the report would scan the whole history instead of reading the events of the
    # instances the window already selected.
    fired_event = (
        select(literal(1).label("fired"))
        .where(
            AlertEvent.instance_id == AlertInstance.id,
            AlertEvent.event_type.in_(_FIRING_EVENT_TYPES),
        )
        .limit(1)
        .correlate(AlertInstance)
        .lateral("fired_event")
    )
    statement = (
        select(
            AlertInstance.host_id,
            AlertInstance.started_at,
            AlertInstance.acknowledged_at,
            AlertInstance.resolved_at,
        )
        .select_from(AlertInstance)
        # One row at most per instance (the probe's LIMIT 1), so this is the firing
        # requirement and never a multiplier of the incident rows.
        .join(fired_event, true())
        .where(
            AlertInstance.host_id.in_(keys),
            AlertInstance.state != AlertState.pending.value,
            AlertInstance.started_at < end,
            or_(AlertInstance.resolved_at.is_(None), AlertInstance.resolved_at > begin),
        )
    )
    per_host = {key: _HostIncidents() for key in keys}
    for host_id, started_at, acknowledged_at, resolved_at in (
        await session.execute(statement)
    ).all():
        bucket = per_host[host_id]
        bucket.count += 1
        started = _as_utc(started_at)
        # An instance that began before the window, or is still open, is clipped at both
        # ends; the statement already excludes one starting at or after the window end.
        instance_end = end if resolved_at is None else min(_as_utc(resolved_at), end)
        bucket.downtime_seconds += max(0.0, (instance_end - max(started, begin)).total_seconds())
        if acknowledged_at is not None:
            acknowledged = _as_utc(acknowledged_at)
            if begin <= acknowledged < end:
                bucket.acknowledge_durations.append(
                    max(0.0, (acknowledged - started).total_seconds())
                )
        if resolved_at is not None:
            resolved = _as_utc(resolved_at)
            if begin <= resolved < end:
                bucket.resolve_durations.append(max(0.0, (resolved - started).total_seconds()))
    return per_host


def _record_values(record: object) -> Mapping[str, object]:
    """Return the columns of one query record as a mapping.

    A ``FluxRecord`` keeps its columns in ``.values`` and answers ``__getitem__`` but is
    not a mapping, while a test double may hand over a plain dict. Both arrive here as one
    mapping, so the sum below reads a column without knowing which shape the store
    returned.
    """
    values = getattr(record, "values", None)
    if isinstance(values, Mapping):
        return values
    if isinstance(record, Mapping):
        return record
    return {}


def _finite_number(value: object) -> float | None:
    """Return ``value`` as a finite float, or ``None`` when it is not a number.

    A null, a non-numeric value and a NaN or infinite one carry no count and are skipped;
    a bool is refused with them because ``True`` is not a sample count, and so is a
    numeric string, which an InfluxDB count column never holds.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _summed_counts(records: Iterable[object], host_ids: Sequence[str]) -> dict[str, int]:
    """Return each selected host's sum of the finite ``_value`` column over ``records``.

    ``availability_query`` groups the reconciliation count by ``host_id``, so each record
    names the host its hourly count belongs to and a host's figure is the sum of its
    records, as an integer. A host with no record reports ``0``: the store answered, and
    it holds no samples for that window. A record whose ``host_id`` column is absent, is
    not a string or names a host outside the selection is ignored rather than inventing a
    row for a host the report does not carry, and a record whose value is null,
    non-numeric or non-finite carries no count and is skipped.
    """
    totals: dict[str, float] = dict.fromkeys(host_ids, 0.0)
    for record in records:
        values = _record_values(record)
        host_id = values.get(_HOST_ID_COLUMN)
        if not isinstance(host_id, str) or host_id not in totals:
            continue
        number = _finite_number(values.get(_VALUE_COLUMN))
        if number is not None:
            totals[host_id] += number
    return {host_id: int(total) for host_id, total in totals.items()}


async def _reconciled_sample_counts(
    host_ids: Sequence[str],
    *,
    begin: datetime,
    end: datetime,
) -> dict[str, int | None]:
    """Return each host's InfluxDB availability count, or ``None`` when the store is down.

    The figure reconciles the contractual availability the report computes from
    ``host_status_events``; it is displayed beside that figure and never reported in its
    place (plan 0.4.4). The whole selection is asked in one grouped query from
    :func:`app.influx.queries.availability_query`, run through the process-wide store from
    :func:`app.influx.client.get_influx`, so a fleet-wide report costs one store query
    rather than one per host (plan 0.4.6).

    An ``AppError(storage_unavailable)`` means the store could not answer, so every host's
    reconciliation figure is ``None`` and one warning is logged for the report: the
    contractual numbers are in PostgreSQL and an InfluxDB outage must not fail the SLA
    screen (plan 0.4.6). Any other failure propagates — it is not an outage this module
    knows how to report around, and swallowing it would hide a defect. The caller passes
    the selected hosts, so a selection that names none issues no query at all.

    The store is pinged once before the query is issued: a store that is down answers
    nothing, and querying it would cost its full timeout to learn the same thing.
    :meth:`app.influx.client.InfluxStore.ping` never raises and is bounded by a short
    timeout, so the whole reconciliation of an unreachable store costs the report one probe
    and one warning.
    """
    store = influx_client.get_influx()
    if not await store.ping():
        logger.warning(
            "availability reconciliation skipped: the time-series store is not answering, "
            "so reconciled_sample_count is reported as null for %d host(s)",
            len(host_ids),
        )
        return dict.fromkeys(host_ids)
    flux = availability_query(list(host_ids), begin, end)
    try:
        records = await store.query(flux)
    except AppError as error:
        if error.code is not ErrorCode.storage_unavailable:
            raise
        logger.warning(
            "availability reconciliation unavailable for %d host(s): "
            "reconciled_sample_count reported as null",
            len(host_ids),
        )
        return dict.fromkeys(host_ids)
    counts: dict[str, int | None] = {}
    for host_id, total in _summed_counts(records, host_ids).items():
        counts[host_id] = total
    return counts


def _alert_event_kind(event_type: str | None) -> str:
    """Return the timeline kind for an ``alert_events.event_type`` token.

    The event type is free text in the schema, so it is normalised — trimmed and
    lower-cased — before it selects a kind. The five tokens the alerting service writes
    today map to the ``alert_*`` kinds the API documents (plan 0.7.3); a token that
    already carries the prefix is kept as it stands; any other non-empty token keeps its
    own spelling under the prefix, and an empty one becomes ``alert_event``, so an
    unfamiliar event still appears in the timeline instead of vanishing from it.
    """
    token = (event_type or "").strip().lower()
    if token == "":
        return "alert_event"
    mapped = _ALERT_EVENT_KINDS.get(token)
    if mapped is not None:
        return mapped
    if token.startswith("alert_"):
        return token
    return f"alert_{token}"


def _alert_event_verb(kind: str) -> str:
    """Return the verb an alert kind renders with in its summary sentence."""
    verb = _ALERT_EVENT_VERBS.get(kind)
    if verb is not None:
        return verb
    remainder = kind.removeprefix("alert_").replace("_", " ")
    return remainder or "event"


def _reason_wording(reason: str) -> str:
    """Return the operator wording a recorded ``host_status_events.reason`` renders with.

    The controlled vocabulary (``app.services.uptime.OPEN_REASONS``) is worded the way
    the dashboard words it, so ``silence`` reads ``stopped reporting`` and
    ``agent_disconnected`` reads ``agent disconnected``. The reason column carries no
    CHECK constraint, so any other snake_case token has its underscores turned into
    spaces (``custom_reason`` reads ``custom reason``) rather than being dropped, and a
    value that is not a token at all — free text a manual row carries — is kept verbatim
    so the recorded cause is never lost.
    """
    label = _REASON_LABELS.get(reason)
    if label is not None:
        return label
    if _REASON_TOKEN.fullmatch(reason) is None:
        return reason
    return reason.replace("_", " ")


def _incident_sort_key(row: IncidentRead) -> tuple[datetime, str, str, str, bool, int]:
    """Return the chronological sort key of one timeline row.

    Ascending ``at`` first, then a tiebreak on the remaining rendered values so two rows
    recorded in the same instant — a host going down and its alert firing, say — always
    come back in the same order. Among rows equal on every rendered value an alert id
    breaks the tie and a row without one sorts last, so no dict or row order decides what
    the timeline shows.
    """
    return (
        row.at,
        row.kind,
        row.host_name or "",
        row.summary,
        row.alert_id is None,
        row.alert_id or 0,
    )


async def _collect_incidents(
    session: AsyncSession,
    *,
    begin: datetime,
    end: datetime,
    hosts: Sequence[_HostRef],
) -> list[IncidentRead]:
    """Merge the three timeline sources of the selected hosts into one ascending list.

    The one projection behind both incident surfaces — ``GET /api/v1/incidents`` through
    :func:`timeline` and ``SlaReportResponse.incidents`` through :func:`report` — so the
    two can never disagree about what happened in a window. Each source is restricted to
    the selected hosts and the half-open window ``[begin, end)``:

    * The host boundaries come from :func:`app.services.uptime.status_transitions`, the
      interval module's own rule: a ``down`` interval becomes a ``host_down`` row naming
      the recorded reason in operator wording when there is one, and an ``up`` interval
      becomes a ``host_up`` row only when the host's preceding interval was ``down`` — the
      first ``up`` interval after enrolment is not a recovery and is left out of the
      timeline.
    * ``alert_events`` created in the window, joined to their instance and rule, become
      one ``alert_*`` row each naming the rule, the verb and the host, with the instance's
      target in parentheses when it has one. The event's ``value`` is not read: a summary
      carries no alert value, payload or credential (plan 0.4.7).
    * A failed deployment whose ``coalesce(finished_at, started_at)`` falls in the window
      becomes a ``deployment_failed`` row naming the action, the target's service and the
      host, falling back to a sentence without the service when the target names none.

    Each source is bounded in SQL to the newest :data:`MAX_INCIDENTS` rows of the window
    before the three are merged — the alert events and the failed deployments by a
    descending ``ORDER BY`` with ``LIMIT``, the boundaries by ``limit=`` on
    :func:`app.services.uptime.status_transitions` — so a window at the
    :data:`INCIDENT_WINDOW_MAX` ceiling, the widest this builder admits, reads at most
    three thousand rows instead of the whole retained history. The merged newest
    :data:`MAX_INCIDENTS` is unchanged: a source's dropped rows are older than the rows it
    kept, so they would be cut from the merged list anyway.

    The ceiling is enforced here, as this shared builder's own contract, so no caller can
    obtain a partial timeline: a window wider than :data:`INCIDENT_WINDOW_MAX` is
    ``invalid_range`` (422) before a single query is issued, because the failed-deployment
    source is retained 180 days while the interval and alert tables are retained 400.
    """
    _check_timeline_window(begin, end)
    names = {host.host_id: host.name for host in hosts}
    keys = list(names)
    rows: list[IncidentRead] = []

    # The boundary rule is ``app.services.uptime.status_transitions``'s, never re-derived
    # here: both incident surfaces must agree on what a host's intervals mean. The limit
    # is the same bound the merge applies, so the bound is enforced in SQL, not memory.
    boundaries = await status_transitions(session, begin, end, host_ids=keys, limit=MAX_INCIDENTS)
    for boundary in boundaries:
        host_name = names[boundary.host_id]
        if boundary.status == "down":
            reason = boundary.reason
            summary = (
                f"{host_name} went down ({_reason_wording(reason)})"
                if reason
                else f"{host_name} went down"
            )
            rows.append(
                IncidentRead(
                    at=_as_utc(boundary.started_at),
                    kind="host_down",
                    host_id=boundary.host_id,
                    host_name=host_name,
                    summary=summary,
                )
            )
        elif boundary.recovery:
            rows.append(
                IncidentRead(
                    at=_as_utc(boundary.started_at),
                    kind="host_up",
                    host_id=boundary.host_id,
                    host_name=host_name,
                    summary=f"{host_name} came back up",
                )
            )

    alert_statement = (
        select(
            AlertEvent.event_type,
            AlertEvent.created_at,
            AlertInstance.id,
            AlertInstance.host_id,
            AlertInstance.target,
            AlertRule.name,
        )
        .join(AlertInstance, AlertEvent.instance_id == AlertInstance.id)
        .join(AlertRule, AlertInstance.rule_id == AlertRule.id)
        .where(
            AlertInstance.host_id.in_(keys),
            AlertEvent.created_at >= begin,
            AlertEvent.created_at < end,
        )
        # Newest first in SQL so the LIMIT keeps the rows the merged timeline keeps: a
        # window at the INCIDENT_WINDOW_MAX ceiling over a busy fleet holds far more events
        # than one response carries.
        .order_by(AlertEvent.created_at.desc(), AlertEvent.id.desc())
        .limit(MAX_INCIDENTS)
    )
    for event_type, created_at, instance_id, host_id, target, rule_name in (
        await session.execute(alert_statement)
    ).all():
        kind = _alert_event_kind(event_type)
        host_name = names[host_id]
        summary = f"{rule_name} {_alert_event_verb(kind)} on {host_name}"
        if target and target.strip():
            summary = f"{summary} ({target})"
        rows.append(
            IncidentRead(
                at=_as_utc(created_at),
                kind=kind,
                host_id=host_id,
                host_name=host_name,
                summary=summary,
                alert_id=instance_id,
            )
        )

    # A deployment row records when it finished; one that never finished is dated by its
    # start, which is what "the failure happened in this window" means for both shapes.
    happened_at = func.coalesce(Deployment.finished_at, Deployment.started_at)
    deployment_statement = (
        select(
            Deployment.kind,
            Deployment.host_id,
            Deployment.started_at,
            Deployment.finished_at,
            DeploymentTarget.service_name,
        )
        .outerjoin(DeploymentTarget, Deployment.target_id == DeploymentTarget.id)
        .where(
            Deployment.host_id.in_(keys),
            Deployment.status == DeploymentStatus.failed.value,
            happened_at >= begin,
            happened_at < end,
        )
        # Ordered by the same coalesce the window filters on, so the newest failures are
        # the ones the LIMIT keeps.
        .order_by(happened_at.desc(), Deployment.id.desc())
        .limit(MAX_INCIDENTS)
    )
    for dkind, host_id, started_at, finished_at, service_name in (
        await session.execute(deployment_statement)
    ).all():
        host_name = names[host_id]
        # The CHECK on deployments.kind admits only 'deploy' and 'rollback', so anything
        # that is not a rollback is a deploy.
        action = "Rollback" if dkind == DeploymentKind.rollback else "Deployment"
        service = service_name.strip() if service_name else ""
        rows.append(
            IncidentRead(
                at=_as_utc(finished_at if finished_at is not None else started_at),
                kind="deployment_failed",
                host_id=host_id,
                host_name=host_name,
                summary=(
                    f"{action} of {service} failed on {host_name}"
                    if service
                    else f"{action} failed on {host_name}"
                ),
            )
        )

    rows.sort(key=_incident_sort_key)
    if len(rows) > MAX_INCIDENTS:
        return rows[-MAX_INCIDENTS:]
    return rows


def _fleet_report(
    rows: Sequence[SlaHostReport],
    acknowledge_durations: Sequence[float],
    resolve_durations: Sequence[float],
) -> SlaFleetReport:
    """Roll the per-host rows up into the fleet figure.

    The seconds are sums of the per-host rows and the percentage is their ratio —
    time-weighted, so a hundred healthy hosts do not outvote one that was down (plan
    0.7.3) — and the two means are pooled over every incident of the selected hosts
    rather than averaged from the per-host means, so a host with one incident does not
    weigh as much as a host with ten. ``incident_downtime_seconds`` is the sum of the
    per-host alert-instance-derived downtimes, matching the interval-derived
    ``downtime_seconds`` it sits beside (plan 0.4.6). ``hosts_below_target`` counts the
    rows the report marked as missing its target. A roll-up over no hosts has no width and
    therefore reads ``100.0`` percent, matching the per-host rule for an empty window.
    """
    available = math.fsum(row.available_seconds for row in rows)
    total = math.fsum(row.total_seconds for row in rows)
    return SlaFleetReport(
        available_seconds=available,
        total_seconds=total,
        availability_percent=availability_percent(available, total),
        downtime_seconds=math.fsum(row.downtime_seconds for row in rows),
        incident_count=sum(row.incident_count for row in rows),
        incident_downtime_seconds=math.fsum(row.incident_downtime_seconds for row in rows),
        host_count=len(rows),
        hosts_below_target=sum(1 for row in rows if not row.meets_target),
        mtta_seconds=mean_seconds(acknowledge_durations),
        mttr_seconds=mean_seconds(resolve_durations),
    )


async def report(
    session: AsyncSession,
    *,
    start: datetime,
    stop: datetime,
    host_ids: Sequence[str] | None = None,
    target: float = DEFAULT_SLA_TARGET,
    now: datetime | None = None,
) -> SlaReportResponse:
    """Return the SLA report of ``[start, stop)`` for the selected hosts (plan 0.7.3).

    The window is half-open and read as UTC; an empty, inverted or wider-than-400-days
    window is ``invalid_range`` at 422 and a ``target`` outside ``(0, 100]`` is
    ``validation_error`` at 422. ``host_ids`` absent or empty selects every host ordered
    by name then id; a malformed entry is ``invalid_host_id`` at 422, a selection naming
    more than :data:`MAX_SELECTED_HOSTS` distinct hosts after duplicates collapse is
    ``validation_error`` at 422 with ``details={"max_selected_hosts": ...}``, and a
    well-formed id naming no host is ``not_found`` at 404. The window's end is clamped to
    ``now`` — the wall clock unless a caller injects one — so a request that ends in the
    future is answered over the time that has actually elapsed; a window wholly in the
    future has no width left and is ``invalid_range``.

    Each per-host row pairs the interval-derived availability with the incidents that
    overlap the window, the two mean response times measured inside it and the optional
    InfluxDB reconciliation count — ``None`` when the store is unavailable, never
    substituted for the contractual figure. ``downtime_seconds`` stays the interval-derived
    figure (plan 0.4.4); ``incident_downtime_seconds`` publishes the alert-instance-derived
    downtime beside it (plan 0.4.6), so a host down with no alert instance still reports
    its downtime minutes and zero incidents. ``meets_target`` is set here against this
    request's ``target`` rather than left to the schema's default, and the fleet row
    rolls the hosts up by time and pools their response times. ``incidents`` is the same
    chronological timeline :func:`incidents` returns for the same window and selection when
    the window is at most :data:`INCIDENT_WINDOW_MAX` (180 days) wide; a wider report's
    timeline covers only the newest 180 days of the window, the span every timeline source
    is retained for, while ``per_host`` and ``fleet`` cover the whole window.
    ``window`` echoes the two instants the report was computed over, so a relative
    request is answered with concrete timestamps the client can display and re-request.
    """
    begin, end = _resolve_window(start, stop, now)
    resolved_target = _validated_target(target)
    hosts = await _selected_hosts(session, _validated_host_ids(host_ids))
    if not hosts:
        return SlaReportResponse(
            per_host=[],
            fleet=_fleet_report([], (), ()),
            incidents=[],
            window=SlaWindow(from_=begin, to=end),
            target=resolved_target,
        )

    available_by_host = await _available_seconds_by_host(session, begin=begin, end=end, hosts=hosts)
    incidents_by_host = await _incidents_by_host(session, begin=begin, end=end, hosts=hosts)
    reconciled = await _reconciled_sample_counts(
        [host.host_id for host in hosts], begin=begin, end=end
    )
    # The timeline's failed-deployment source is retained 180 days (plan 0.4.4), so a wider
    # report's timeline covers the newest 180 days of its window — the span every source is
    # complete for — while the per-host availability and incident figures above cover the
    # whole window.
    timeline_begin = max(begin, end - INCIDENT_WINDOW_MAX)
    timeline = await _collect_incidents(session, begin=timeline_begin, end=end, hosts=hosts)

    per_host: list[SlaHostReport] = []
    acknowledge_pool: list[float] = []
    resolve_pool: list[float] = []
    for host in hosts:
        # The host is judged only over the window it existed for: an up interval that
        # predates enrolment must not add time the host did not have, and a window that
        # reaches past the current instant is not charged for time that has not happened.
        # ``end`` is already the window cut at the present instant, so passing it as
        # ``now`` asks for the host's judged width, not the width of the requested window.
        total_seconds = overlap_seconds(begin, end, host_registered_at=host.registered_at, now=end)
        available_seconds = available_by_host[host.host_id]
        downtime_seconds = max(0.0, total_seconds - available_seconds)
        percent = availability_percent(available_seconds, total_seconds)
        bucket = incidents_by_host[host.host_id]
        per_host.append(
            SlaHostReport(
                host_id=host.host_id,
                host_name=host.name,
                available_seconds=available_seconds,
                total_seconds=total_seconds,
                availability_percent=percent,
                downtime_seconds=downtime_seconds,
                incident_count=bucket.count,
                incident_downtime_seconds=bucket.downtime_seconds,
                mtta_seconds=mean_seconds(bucket.acknowledge_durations),
                mttr_seconds=mean_seconds(bucket.resolve_durations),
                reconciled_sample_count=reconciled[host.host_id],
                # Passed explicitly so the schema's default — which compares against
                # 99.9 % — cannot judge a report that asked for another target. It is
                # judged against the percentage the row reports, so the flag and the
                # figure beside it cannot disagree.
                meets_target=percent >= resolved_target,
            )
        )
        acknowledge_pool.extend(bucket.acknowledge_durations)
        resolve_pool.extend(bucket.resolve_durations)

    return SlaReportResponse(
        per_host=per_host,
        fleet=_fleet_report(per_host, acknowledge_pool, resolve_pool),
        incidents=timeline,
        window=SlaWindow(from_=begin, to=end),
        target=resolved_target,
    )


async def timeline(
    session: AsyncSession,
    *,
    start: datetime,
    stop: datetime,
    host_ids: Sequence[str] | None = None,
    now: datetime | None = None,
) -> list[IncidentRead]:
    """Return the incident timeline of ``[start, stop)`` for a host selection.

    The shared entry point of the two surfaces that publish the timeline:
    ``GET /api/v1/incidents`` (which arrives with a single ``host_id`` filter and counts
    an id that matches no host as an empty answer) and :func:`incidents`, which is the
    same projection behind ``SlaReportResponse.incidents`` after its own validation and
    unknown-host refusal. ``host_ids`` is validated exactly as :func:`report` validates it,
    before any statement is issued: absent or empty selects the whole fleet, a malformed
    entry is ``invalid_host_id`` at 422 without echoing the rejected text, duplicates
    collapse, and a selection naming more than :data:`MAX_SELECTED_HOSTS` distinct hosts
    is ``validation_error`` at 422 with ``details={"max_selected_hosts": ...}``. A
    well-formed selection that matches no host still answers ``[]`` rather than a refusal,
    which is what the incident endpoint documents for an id nothing matches.

    The window is judged on the request as it arrived: a window wider than
    :data:`INCIDENT_WINDOW_MAX` (180 days) is refused ``invalid_range`` at 422 with
    ``details={"max_days": 180}`` before any query is issued, because the timeline's
    failed-deployment source is retained only that long (plan 0.4.4) and a wider answer
    would silently omit every ``deployment_failed`` row. The window is then resolved
    exactly as :func:`report` resolves it — refused when empty or inverted, and cut at
    ``now`` — so the timeline a report carries is the timeline this returns for the same
    window, and a window of at most 180 days answers identically on both surfaces.
    """
    _check_timeline_window(_as_utc(start), _as_utc(stop))
    begin, end = _resolve_window(start, stop, now)
    selection = _validated_host_ids(host_ids)
    statement = select(Host.id, Host.name, Host.registered_at).order_by(
        Host.name.asc(), Host.id.asc()
    )
    if selection is not None:
        statement = statement.where(Host.id.in_(selection))
    hosts = [
        _HostRef(host_id=host_id, name=name, registered_at=_as_utc(registered_at))
        for host_id, name, registered_at in (await session.execute(statement)).all()
    ]
    if not hosts:
        return []
    return await _collect_incidents(session, begin=begin, end=end, hosts=hosts)


async def incidents(
    session: AsyncSession,
    *,
    start: datetime,
    stop: datetime,
    host_ids: Sequence[str] | None = None,
    now: datetime | None = None,
) -> list[IncidentRead]:
    """Return the incident timeline of ``[start, stop)`` oldest first (plan 0.7.3).

    The rows are the same chronological merge :func:`report` carries in
    ``SlaReportResponse.incidents``: host status changes, alert transitions and failed
    deployments of the selected hosts whose instant falls inside the half-open window,
    sorted ascending by ``at`` with a deterministic tiebreak. The window, ``host_ids``
    and the host-selection refusals are the report's own — ``invalid_range``,
    ``invalid_host_id``, the ``validation_error`` of an over-wide selection and
    ``not_found`` as :func:`report` documents — so the two endpoints cannot disagree
    about what a bad request means, with the timeline's own ceiling on top of the
    report's: a window wider than :data:`INCIDENT_WINDOW_MAX` (180 days, the retention
    of the failed-deployment source) is ``invalid_range`` at 422 with
    ``details={"max_days": 180}`` before any query, because a wider answer would silently
    omit every ``deployment_failed`` row. An empty selection and a window with no event
    both answer ``[]``.
    """
    _check_timeline_window(_as_utc(start), _as_utc(stop))
    begin, end = _resolve_window(start, stop, now)
    hosts = await _selected_hosts(session, _validated_host_ids(host_ids))
    if not hosts:
        return []
    return await _collect_incidents(session, begin=begin, end=end, hosts=hosts)
