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
  reconciliation number displayed beside it and never in its place. A store that is down
  leaves that one figure ``None`` (rendered as ``null``) instead of failing the report;
  the contractual numbers come from PostgreSQL and survive an InfluxDB outage.
* **The window is half-open, ``[begin, end)``, and capped at 400 days.** Both ends are
  read as UTC, a naive value being UTC rather than the server's local time. A window
  that is empty, inverted or wider than :data:`app.services.uptime.MAX_WINDOW` raises
  ``invalid_range`` (422) rather than answering from a table whose retention worker has
  already dropped the older rows: a shortened history reads as complete availability,
  which is the one thing an SLA screen must never show (plan 0.4.4: ``alert_instances``,
  ``alert_events`` and ``host_status_events`` are retained 400 days).
* **A host is judged only over the time it existed.** ``total_seconds`` is the window
  clipped to ``hosts.registered_at``, so a host enrolled yesterday is not charged for a
  month it was not in the fleet, and an ``up`` interval that started before enrolment
  cannot add time the host did not have. A host whose registered time is at or past the
  window end has no width at all and reads ``100.0`` percent — an empty window holds no
  unavailable time to report.
* **Incidents come from the alert instances that overlap the window, and MTTA/MTTR are
  ``None`` when nothing was measured.** ``incident_count`` counts every ``alert_instances``
  row overlapping the window whatever its state, because a silenced instance still counts
  its downtime (plan 0.4.8: maintenance windows are not exclusions). The mean time to
  acknowledge and to resolve are taken over the acknowledgement and resolution instants
  that fall inside the window, clamped at zero so a clock oddity cannot produce a negative
  duration, and each is ``None`` rather than ``0.0`` when that set is empty, so the
  dashboard can say "not measured" instead of reporting an instant response. The fleet's
  two means are pooled over every incident of the selected hosts, never a mean of the
  per-host means: a host with one incident and a host with ten must not count the same.
* **The fleet availability is time-weighted.** ``available_seconds``, ``total_seconds``
  and ``downtime_seconds`` are sums of the per-host rows and the percentage is their
  ratio, so a hundred healthy hosts do not outvote one that was down. ``hosts_below_target``
  counts the rows whose explicit ``meets_target`` flag is false, and each row's flag is
  set here against the ``target`` of the report the row belongs to — the schema's default
  would compare against :data:`app.schemas.reports.DEFAULT_SLA_TARGET` and silently judge
  every custom-target report against 99.9 %.
* **The timeline is one chronological list from three sources, built once.** Host status
  boundaries (``app.services.uptime.status_transitions``: every ``down`` interval, and an
  ``up`` interval only when it recovers from a ``down`` one), alert transitions
  (``alert_events`` created inside the window for an instance of a selected host) and
  failed deployments (``coalesce(finished_at, started_at)`` inside the window) are merged
  in ascending time order with a deterministic tiebreak, bounded to the newest
  :data:`MAX_INCIDENTS` rows, so the same window always answers the same order. The same
  projection answers ``GET /api/v1/incidents`` and ``SlaReportResponse.incidents``, so the
  timeline endpoint and the report cannot disagree. A summary is one sentence assembled
  here from the rule name, the verb and the host: no alert value, payload or credential is
  read or rendered (plan 0.4.7).

Selection and refusal
---------------------
``host_ids`` absent or empty selects every host, ordered by name then id so a report's
rows do not move between calls. Each supplied entry is validated against the shared
:data:`app.schemas.common.ULID` type before it reaches a query: a malformed id is
``invalid_host_id`` (422) with the rejected text never echoed, and a well-formed id that
names no host is ``not_found`` (404) listing the unknown ids in ``details`` — an operator
asking about a deleted host is told so rather than shown a report over the remaining ones.
An unexpected ``host_status_events.status`` value is an invariant failure
(``internal_error``, 500) rather than a guess: the table's CHECK admits only ``up`` and
``down``, and inventing availability for a row nobody can read would overstate uptime.

Every statement here is an SQLAlchemy 2.0 typed ``select()`` with bind parameters and no
string interpolation. The only I/O is the session the caller hands in plus the InfluxDB
read for the reconciliation, bounded to :data:`RECONCILE_CONCURRENCY` queries in flight so
one report over a large fleet cannot open an unbounded number of store connections.
"""

from __future__ import annotations

import asyncio
import logging
import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Final, NoReturn

from pydantic import TypeAdapter, ValidationError
from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import (
    AlertEvent,
    AlertInstance,
    AlertRule,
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

__all__ = ["MAX_INCIDENTS", "RECONCILE_CONCURRENCY", "incidents", "report", "timeline"]

logger = logging.getLogger(__name__)

# The ceiling on reconciliation queries in flight for one report. A fleet of 200 hosts
# would otherwise open 200 store queries at once; eight keeps one report from crowding
# the dashboard's own chart reads (plan 0.3.3).
RECONCILE_CONCURRENCY: Final[int] = 8

# The most incident rows one timeline carries: the newest of the window. ``GET
# /api/v1/incidents`` and ``SlaReportResponse.incidents`` are the same projection, so both
# apply the same bound; a transition record even for a busy 200-host fleet over a month sits
# well below it, and the bound keeps a pathological window from streaming an unbounded
# response into the browser.
MAX_INCIDENTS: Final[int] = 1_000

# The one column the availability reconciliation reads out of a record (plan 0.7.2): the
# hourly count of cpu samples. A column name, never query text.
_VALUE_COLUMN: Final[str] = "_value"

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
    once in a report however many times the client named it.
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

    ``count`` counts every instance overlapping the window whatever its state. The two
    duration lists hold the samples whose acknowledgement or resolution instant fell
    inside the window, so a mean over either is over measured incidents only.
    """

    count: int = 0
    acknowledge_durations: list[float] = field(default_factory=list)
    resolve_durations: list[float] = field(default_factory=list)


async def _selected_hosts(session: AsyncSession, host_ids: Sequence[str] | None) -> list[_HostRef]:
    """Return the selected hosts ordered by name then id, refusing unknown ids.

    Ordering by ``Host.name ASC, Host.id ASC`` gives every report the same row order for
    the same selection, with the trailing id making it total. A well-formed id that names
    no host is ``not_found`` at 404 listing the unknown ids in ``details``: the report
    would otherwise silently cover fewer hosts than the operator asked about, which reads
    as a healthy subset rather than a mistake.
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
            _fail(
                ErrorCode.not_found,
                "no host has that id" if len(missing) == 1 else "no host has those ids",
                details={"host_ids": missing},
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
    the window and is still open counts in it. Every overlapping instance counts towards
    ``incident_count`` whatever its state, because a silenced instance still counts its
    downtime (plan 0.4.8).

    The two duration samples are taken only from instances whose acknowledgement or
    resolution instant lies inside ``[begin, end)``: an incident acknowledged before the
    window was not acknowledged in this period, and counting it would drag this period's
    mean towards an older response. A duration is clamped at zero so a clock oddity
    cannot produce a negative mean.
    """
    keys = [host.host_id for host in hosts]
    statement = select(
        AlertInstance.host_id,
        AlertInstance.started_at,
        AlertInstance.acknowledged_at,
        AlertInstance.resolved_at,
    ).where(
        AlertInstance.host_id.in_(keys),
        AlertInstance.started_at < end,
        or_(AlertInstance.resolved_at.is_(None), AlertInstance.resolved_at > begin),
    )
    per_host = {key: _HostIncidents() for key in keys}
    for host_id, started_at, acknowledged_at, resolved_at in (
        await session.execute(statement)
    ).all():
        bucket = per_host[host_id]
        bucket.count += 1
        started = _as_utc(started_at)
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


def _mean(values: Sequence[float]) -> float | None:
    """Return the mean of ``values``, or ``None`` when there is nothing to average.

    ``None`` rather than ``0.0`` is the whole point: an empty set means nothing was
    acknowledged or resolved in the window, which the dashboard renders as "not measured"
    (plan 0.4.6); ``0.0`` would read as an instant response.
    """
    if not values:
        return None
    return math.fsum(values) / len(values)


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


def _summed_count(records: Iterable[object]) -> int:
    """Return the sum of the finite ``_value`` column over ``records``, as an integer.

    ``availability_query`` counts cpu samples per hour, so each record's value is a count
    and the host's reconciliation figure is their sum. A host whose query returned no
    record reports ``0``: the store answered, and it holds no samples for that window.
    """
    total = 0.0
    for record in records:
        number = _finite_number(_record_values(record).get(_VALUE_COLUMN))
        if number is not None:
            total += number
    return int(total)


async def _reconcile_host(
    store: influx_client.InfluxStore,
    semaphore: asyncio.Semaphore,
    flux: str,
) -> int:
    """Run one host's reconciliation query under the module's concurrency bound."""
    async with semaphore:
        records = await store.query(flux)
    return _summed_count(records)


async def _reconciled_sample_counts(
    host_ids: Sequence[str],
    *,
    begin: datetime,
    end: datetime,
) -> dict[str, int | None]:
    """Return each host's InfluxDB availability count, or ``None`` when the store is down.

    The figure reconciles the contractual availability the report computes from
    ``host_status_events``; it is displayed beside that figure and never reported in its
    place (plan 0.4.4). Each host's query comes from
    :func:`app.influx.queries.availability_query` and runs through the process-wide store
    from :func:`app.influx.client.get_influx`.

    An ``AppError(storage_unavailable)`` means the store could not answer, so that host's
    reconciliation figure is ``None`` and one warning is logged for the report: the
    contractual numbers are in PostgreSQL and an InfluxDB outage must not fail the SLA
    screen (plan 0.4.6). Any other failure propagates — it is not an outage this module
    knows how to report around, and swallowing it would hide a defect. The caller passes
    the selected hosts, so a selection that names none issues no query at all.
    """
    store = influx_client.get_influx()
    semaphore = asyncio.Semaphore(RECONCILE_CONCURRENCY)
    outcomes = await asyncio.gather(
        *(
            _reconcile_host(store, semaphore, availability_query(host_id, begin, end))
            for host_id in host_ids
        ),
        return_exceptions=True,
    )
    counts: dict[str, int | None] = {}
    missing = 0
    for host_id, outcome in zip(host_ids, outcomes, strict=True):
        if isinstance(outcome, BaseException):
            if isinstance(outcome, AppError) and outcome.code is ErrorCode.storage_unavailable:
                counts[host_id] = None
                missing += 1
                continue
            raise outcome
        counts[host_id] = outcome
    if missing:
        logger.warning(
            "availability reconciliation unavailable for %d of %d host(s): "
            "reconciled_sample_count reported as null",
            missing,
            len(host_ids),
        )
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
      the recorded reason when there is one, and an ``up`` interval becomes a ``host_up``
      row only when the host's preceding interval was ``down`` — the first ``up`` interval
      after enrolment is not a recovery and is left out of the timeline.
    * ``alert_events`` created in the window, joined to their instance and rule, become
      one ``alert_*`` row each naming the rule, the verb and the host, with the instance's
      target in parentheses when it has one. The event's ``value`` is not read: a summary
      carries no alert value, payload or credential (plan 0.4.7).
    * A failed deployment whose ``coalesce(finished_at, started_at)`` falls in the window
      becomes a ``deployment_failed`` row naming the action, the target's service and the
      host, falling back to a sentence without the service when the target names none.
    """
    names = {host.host_id: host.name for host in hosts}
    keys = list(names)
    rows: list[IncidentRead] = []

    # The boundary rule is ``app.services.uptime.status_transitions``'s, never re-derived
    # here: both incident surfaces must agree on what a host's intervals mean.
    boundaries = await status_transitions(session, begin, end, host_ids=keys)
    for boundary in boundaries:
        host_name = names[boundary.host_id]
        if boundary.status == "down":
            reason = boundary.reason
            summary = f"{host_name} went down ({reason})" if reason else f"{host_name} went down"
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
    weigh as much as a host with ten. ``hosts_below_target`` counts the rows the report
    marked as missing its target. A roll-up over no hosts has no width and therefore
    reads ``100.0`` percent, matching the per-host rule for an empty window.
    """
    available = math.fsum(row.available_seconds for row in rows)
    total = math.fsum(row.total_seconds for row in rows)
    return SlaFleetReport(
        available_seconds=available,
        total_seconds=total,
        availability_percent=100.0 if total <= 0.0 else available / total * 100.0,
        downtime_seconds=math.fsum(row.downtime_seconds for row in rows),
        incident_count=sum(row.incident_count for row in rows),
        host_count=len(rows),
        hosts_below_target=sum(1 for row in rows if not row.meets_target),
        mtta_seconds=_mean(acknowledge_durations),
        mttr_seconds=_mean(resolve_durations),
    )


async def report(
    session: AsyncSession,
    *,
    start: datetime,
    stop: datetime,
    host_ids: Sequence[str] | None = None,
    target: float = DEFAULT_SLA_TARGET,
) -> SlaReportResponse:
    """Return the SLA report of ``[start, stop)`` for the selected hosts (plan 0.7.3).

    The window is half-open and read as UTC; an empty, inverted or wider-than-400-days
    window is ``invalid_range`` at 422 and a ``target`` outside ``(0, 100]`` is
    ``validation_error`` at 422. ``host_ids`` absent or empty selects every host ordered
    by name then id; a malformed entry is ``invalid_host_id`` at 422 and a well-formed id
    naming no host is ``not_found`` at 404.

    Each per-host row pairs the interval-derived availability with the incidents that
    overlap the window, the two mean response times measured inside it and the optional
    InfluxDB reconciliation count — ``None`` when the store is unavailable, never
    substituted for the contractual figure. ``meets_target`` is set here against this
    request's ``target`` rather than left to the schema's default, and the fleet row
    rolls the hosts up by time and pools their response times. ``incidents`` is the same
    chronological timeline :func:`incidents` returns for the same window and selection.
    ``window`` echoes the two instants the report was computed over, so a relative
    request is answered with concrete timestamps the client can display and re-request.
    """
    begin, end = _check_window(start, stop)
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
    timeline = await _collect_incidents(session, begin=begin, end=end, hosts=hosts)

    per_host: list[SlaHostReport] = []
    acknowledge_pool: list[float] = []
    resolve_pool: list[float] = []
    for host in hosts:
        # The host is judged only over the window it existed for: an up interval that
        # predates enrolment must not add time the host did not have, and a host enrolled
        # before the window is judged over the whole window.
        host_begin = max(begin, host.registered_at)
        total_seconds = max(0.0, (end - host_begin).total_seconds())
        available_seconds = available_by_host[host.host_id]
        downtime_seconds = max(0.0, total_seconds - available_seconds)
        availability_percent = (
            100.0 if total_seconds <= 0.0 else available_seconds / total_seconds * 100.0
        )
        bucket = incidents_by_host[host.host_id]
        per_host.append(
            SlaHostReport(
                host_id=host.host_id,
                host_name=host.name,
                available_seconds=available_seconds,
                total_seconds=total_seconds,
                availability_percent=availability_percent,
                downtime_seconds=downtime_seconds,
                incident_count=bucket.count,
                mtta_seconds=_mean(bucket.acknowledge_durations),
                mttr_seconds=_mean(bucket.resolve_durations),
                reconciled_sample_count=reconciled[host.host_id],
                # Passed explicitly so the schema's default — which compares against
                # 99.9 % — cannot judge a report that asked for another target.
                meets_target=availability_percent >= resolved_target,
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
) -> list[IncidentRead]:
    """Return the incident timeline of ``[start, stop)`` for a host selection.

    The shared entry point of the two surfaces that publish the timeline:
    ``GET /api/v1/incidents`` (which arrives with a single ``host_id`` filter and counts
    an id that matches no host as an empty answer) and :func:`incidents`, which is the
    same projection behind ``SlaReportResponse.incidents`` after its own validation and
    unknown-host refusal. ``host_ids`` is taken as given — ``None`` is the whole fleet —
    and a selection that matches no host answers ``[]`` rather than a refusal, which is
    what the incident endpoint documents for an id nothing matches.
    """
    begin, end = _check_window(start, stop)
    statement = select(Host.id, Host.name, Host.registered_at).order_by(
        Host.name.asc(), Host.id.asc()
    )
    if host_ids is not None:
        statement = statement.where(Host.id.in_(list(host_ids)))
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
) -> list[IncidentRead]:
    """Return the incident timeline of ``[start, stop)`` oldest first (plan 0.7.3).

    The rows are the same chronological merge :func:`report` carries in
    ``SlaReportResponse.incidents``: host status changes, alert transitions and failed
    deployments of the selected hosts whose instant falls inside the half-open window,
    sorted ascending by ``at`` with a deterministic tiebreak. The window, ``host_ids``
    and the host-selection refusals are the report's own — ``invalid_range``,
    ``invalid_host_id`` and ``not_found`` as :func:`report` documents — so the two
    endpoints cannot disagree about what a bad request means. An empty selection and a
    window with no event both answer ``[]``.
    """
    begin, end = _check_window(start, stop)
    hosts = await _selected_hosts(session, _validated_host_ids(host_ids))
    if not hosts:
        return []
    return await _collect_incidents(session, begin=begin, end=end, hosts=hosts)
