"""Availability intervals: the sole input to contractual uptime (plan 0.4.6).

Plan 0.4.4 makes ``host_status_events`` the contract the SLA report reads — "the
report is served from the intervals" — and forbids deriving availability from sample
counts. This module is the only writer and the only reader of that table, and four
rules keep an interval truthful.

* **Only ``up`` and ``down`` become intervals.** ``degraded`` is a display state of
  ``hosts.status`` that the liveness sweep writes once a host is past 1.5 report
  intervals; recording it here would split one availability window into segments and
  move every SLA figure computed from it (plan 0.4.6). A late host therefore stays
  ``up`` in this table and only changes what the fleet list shows.
* **The open interval is the state.** A host's current liveness is its newest row
  whose ``ended_at`` is still NULL, so a backend restart recovers the state by reading
  the table instead of remembering it, and :func:`reconcile_open_intervals` repairs the
  rows a crash could have left behind without touching a healthy one (plan 0.7.4).
* **Every transition is one guarded write.** Closing an interval is
  ``UPDATE ... WHERE id = :id AND ended_at IS NULL``, so a repeated worker tick, a
  retried report or two callers racing cannot close an interval twice, reopen it or
  lose it. The open interval a transition reads is taken ``FOR UPDATE``, so the caller
  that closes it is the only one that can.
* **The caller owns the transaction.** Nothing here commits and nothing here opens a
  session: the liveness sweep and the ingest path provide the transaction, and the
  request transaction does so for ``GET /api/v1/uptime``. A status change reaches the
  dashboard through :func:`app.services.realtime.publish` — one ``host.status``
  envelope on topic ``fleet`` per actual change, never one per accepted report
  (plan 0.4.5).

A read is bounded rather than truncated. ``GET /api/v1/uptime`` answers a flat array with
no pagination (plan 0.7.3's ``{intervals, totals}`` body), so :func:`intervals` carries at
most :data:`MAX_INTERVALS` intervals into one response and refuses a window holding more
with ``invalid_range`` instead of shortening the list: a truncated interval list would
understate availability while the totals summed from it would agree with the shortened
list and disagree with the truth the table holds.

Nothing here sleeps, polls, spawns a process or opens a socket: the only I/O is the
session the caller hands in plus a synchronous publish that cannot fail into its
caller. Every function takes the instant it acts on (``at``) and the reference clock
(``now``), so a test drives a whole silence-and-recovery cycle without waiting for one.
"""

from __future__ import annotations

import logging
import math
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Final, NoReturn

from sqlalchemy import func, or_, select, tuple_, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased
from sqlalchemy.orm.attributes import set_committed_value

from app.db.models import Host, HostStatus, HostStatusEvent, HostStatusEventStatus
from app.schemas.common import AppError, ErrorCode
from app.schemas.uptime import AvailabilityIntervalRead, UptimeStatus
from app.services import realtime

__all__ = [
    "MAX_INTERVALS",
    "MAX_WINDOW",
    "OPEN_REASONS",
    "StatusTransition",
    "close_open_interval",
    "current_status",
    "intervals",
    "mark_down",
    "mark_up",
    "reconcile_open_intervals",
    "status_transitions",
    "totals",
]

logger = logging.getLogger(__name__)

# The reasons this module records, and the vocabulary a caller is expected to choose
# from (plan 0.4.3: a reason is a controlled token, never free text from a request).
# ``report`` opens an ``up`` interval from an accepted report; ``silence`` and
# ``agent_disconnected`` open a ``down`` interval; ``host_down`` is the synthetic cause
# the liveness sweep and the reconciler record; ``closed`` stands in for an interval
# that was closed without one of its own. ``auth_failed`` is a ``hosts.status`` value
# the agent authentication path writes without opening an interval, kept in the
# vocabulary as an accepted token no caller passes here.
OPEN_REASONS: Final[tuple[str, ...]] = (
    "report",
    "silence",
    "agent_disconnected",
    "auth_failed",
    "host_down",
    "closed",
)

# The four hundred days ``host_status_events`` is retained for (plan 0.4.4). A window
# wider than that cannot be answered from the table — the retention worker has already
# dropped the older intervals — so it is refused instead of answered with a partial
# history that reads as complete availability.
MAX_WINDOW: Final[timedelta] = timedelta(days=400)

# The ceiling on one interval read. ``GET /api/v1/uptime`` answers a flat array with no
# pagination (plan 0.7.3's ``{intervals, totals}`` body), so one request has to bound what
# it reads and serialises: a 200-host fleet holding 25 intervals each sits well inside it,
# while a fleet whose hosts flap across the 400-day retention would otherwise put tens of
# thousands of rows into one list and one response. A window holding a row more is refused
# rather than shortened — a truncated list would understate availability, and the totals
# summed from it would disagree with the truth the table holds.
MAX_INTERVALS: Final[int] = 5_000

_REASON_REPORT: Final[str] = "report"
_REASON_HOST_DOWN: Final[str] = "host_down"
_REASON_CLOSED: Final[str] = "closed"

# A reason is a lower-case snake_case token. The bound keeps it well inside the
# column's 255 characters and inside the single line the timeline renders it on.
_REASON_PATTERN: Final[re.Pattern[str]] = re.compile(r"^[a-z][a-z0-9_]{0,63}$")

# The one envelope this module publishes (plan 0.4.5): a host's liveness changed.
_FLEET_TOPIC: Final[str] = "fleet"
_HOST_STATUS_TYPE: Final[str] = "host.status"

# The status an ``invalid_range`` refusal carries: the window was understood and is
# impossible to answer, which is what the metric reads answer with the same code
# (app.influx.queries).
_INVALID_RANGE_STATUS: Final[int] = 422


def _fail(
    code: ErrorCode,
    message: str,
    *,
    details: dict[str, Any] | None = None,
    status_code: int = 400,
) -> NoReturn:
    """Raise the single error shape this module produces and stop."""
    raise AppError(code=code, message=message, status_code=status_code, details=details)


def _invalid_range(message: str, details: dict[str, Any] | None = None) -> NoReturn:
    """Refuse a window the intervals cannot answer (``invalid_range``, HTTP 422)."""
    _fail(ErrorCode.invalid_range, message, details=details, status_code=_INVALID_RANGE_STATUS)


def _as_utc(moment: datetime) -> datetime:
    """Return ``moment`` as an aware UTC datetime, reading a naive value as UTC.

    The same rule ``app.influx.queries`` and ``app.services.realtime`` apply: every
    timestamp this API stores and emits is UTC (plan 0.7.2), and a naive value — from a
    caller that forgot its zone, or from a fake session in a unit test — means UTC
    rather than the server's local time, which would place an interval hours away from
    the instant the caller meant.
    """
    if moment.tzinfo is None or moment.utcoffset() is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def _resolve_moment(at: datetime | None, now: datetime | None) -> datetime:
    """Return the instant an interval transition is recorded at.

    ``at`` is the moment the transition happened. When it is omitted the caller's
    reference clock ``now`` stands in for it, and when that is omitted too the wall
    clock does. Both are injectable so no test depends on when the suite ran.
    """
    if at is not None:
        return _as_utc(at)
    if now is not None:
        return _as_utc(now)
    return datetime.now(tz=UTC)


def _reference_now(now: datetime | None) -> datetime:
    """Return the reference clock the read paths compare an open interval against."""
    return datetime.now(tz=UTC) if now is None else _as_utc(now)


def _check_window(start: datetime, stop: datetime) -> tuple[datetime, datetime]:
    """Return ``(start, stop)`` in UTC, refusing an empty, inverted or too wide window.

    A window the intervals cannot answer is an ``invalid_range`` failure rather than a
    clipped or partial answer: a shortened list would render as complete availability,
    which is the one thing an SLA screen must never show (plan 0.7.3). Four hundred
    days is the retention of ``host_status_events`` (plan 0.4.4).
    """
    begin = _as_utc(start)
    end = _as_utc(stop)
    if end <= begin:
        _invalid_range("the requested window ends before it starts")
    if end - begin > MAX_WINDOW:
        _invalid_range(
            "the requested window is wider than the 400-day retention of the "
            "availability intervals",
            {"max_days": MAX_WINDOW.days},
        )
    return begin, end


def _uptime_status(value: str) -> UptimeStatus:
    """Return ``value`` narrowed to the two statuses an interval may hold.

    ``ck_host_status_events_status_allowed`` admits only ``up`` and ``down``, so the
    branch that raises describes a row the schema forbids rather than a caller's
    mistake. It is reported as an invariant failure instead of guessed at: inventing
    ``up`` for a row nobody can read would overstate availability.
    """
    if value == HostStatusEventStatus.up:
        return "up"
    if value == HostStatusEventStatus.down:
        return "down"
    _fail(
        ErrorCode.internal_error,
        "host_status_events.status must be 'up' or 'down'",
        status_code=500,
    )


def _validated_reason(reason: str) -> str:
    """Return ``reason`` when it is a controlled token, else raise ``validation_error``.

    The column is ``sa.String(255)`` with no check constraint and its value is displayed
    and filtered on, so the service holds the vocabulary instead: a reason is a
    lower-case snake_case token. :data:`OPEN_REASONS` is the vocabulary this module
    records and the set the refusal advertises in ``details["allowed"]``; ``docs/api.md``
    publishes that same vocabulary. Free text from a request is refused here, which is
    what keeps a sentence out of the timeline and out of anything a filter reads
    (plan 0.4.3).
    """
    if not isinstance(reason, str) or _REASON_PATTERN.fullmatch(reason) is None:
        _fail(
            ErrorCode.validation_error,
            "reason must be a lower-case snake_case token of at most 64 characters",
            details={"allowed": list(OPEN_REASONS)},
        )
    return reason


def _expected_status(host_status: str) -> UptimeStatus | None:
    """Return the interval status ``hosts.status`` implies, or ``None`` when it implies none.

    ``up`` and ``degraded`` both sit over an ``up`` interval — ``degraded`` is a late
    host, not a down one (plan 0.4.6) — and ``down`` sits over a ``down`` interval.
    ``pending`` (never reported), ``auth_failed`` and ``disabled`` are states this
    module repairs nothing against: an interval invented for any of them would record
    availability or downtime the plan never claims.
    """
    if host_status in (HostStatus.up.value, HostStatus.degraded.value):
        return "up"
    if host_status == HostStatus.down.value:
        return "down"
    return None


def _status_change(host: Host, status: HostStatus) -> bool:
    """Set ``host.status`` to ``status`` and return whether it actually changed."""
    if host.status == status.value:
        return False
    host.status = status.value
    return True


def _announce(host_id: str, status: HostStatus, moment: datetime, *, changed: bool) -> None:
    """Tell the realtime hub that the host exists, and publish the change when there is one.

    The hub is told the host exists on every call, idempotently: a subscriber that
    reacts to the event has to be able to subscribe to ``host:<id>`` immediately
    afterwards, and a report from a host the hub has not heard of yet is exactly when
    that matters. The envelope itself carries only the host id, the status and the
    instant the new state began — no name, no metric, nothing a browser could leak
    (plan 0.4.7).
    """
    realtime.hub.mark_host_known(host_id)
    if not changed:
        return
    realtime.publish(
        _FLEET_TOPIC,
        _HOST_STATUS_TYPE,
        {"host_id": host_id, "status": status.value, "since": moment.isoformat()},
    )


async def _open_interval_row(session: AsyncSession, host_id: str) -> HostStatusEvent | None:
    """Return the host's newest open interval, locked for the transition that follows.

    ``FOR UPDATE`` is what makes the read-then-write of a transition safe: two callers
    that arrive together — an accepted report and the liveness sweep, say — serialize
    on this row, and the second reads the state the first committed instead of closing
    the interval a second time. ``started_at DESC, id DESC`` names the newest row
    explicitly, so a pair left open by a crash is resolved the same way every time.
    """
    statement = (
        select(HostStatusEvent)
        .where(
            HostStatusEvent.host_id == host_id,
            HostStatusEvent.ended_at.is_(None),
        )
        .order_by(HostStatusEvent.started_at.desc(), HostStatusEvent.id.desc())
        .limit(1)
        .with_for_update()
    )
    result = await session.execute(statement)
    row: HostStatusEvent | None = result.scalar_one_or_none()
    return row


async def _close_interval(
    session: AsyncSession,
    row: HostStatusEvent,
    moment: datetime,
    *,
    reason: str | None = None,
) -> bool:
    """Close ``row`` at ``moment``; return whether this call was the one that closed it.

    The ``ended_at IS NULL`` predicate in the statement is the guard plan 0.7.4 asks
    for: a worker tick that repeats, a retried report or a second reconciler run
    matches no row and reports ``False``, so an interval is closed once and once only
    and no caller can lose one by closing it twice.

    ``reason``, when given, fills the row's cause only where none was recorded: an
    interval already carrying ``silence`` keeps it, because that is the fact an
    operator reads off the timeline.

    ``set_committed_value`` mirrors the write onto the row the caller already holds
    without marking it dirty, so returning that row shows the end time the database now
    holds and no second ``UPDATE`` is emitted for a value that is already there.
    """
    statement = (
        update(HostStatusEvent)
        .where(HostStatusEvent.id == row.id, HostStatusEvent.ended_at.is_(None))
        .values(ended_at=moment)
        .returning(HostStatusEvent.id)
        .execution_options(synchronize_session=False)
    )
    if reason is not None:
        statement = statement.values(reason=func.coalesce(HostStatusEvent.reason, reason))
    result = await session.execute(statement)
    closed_id: int | None = result.scalar_one_or_none()
    if closed_id is None:
        return False
    set_committed_value(row, "ended_at", moment)
    if reason is not None and row.reason is None:
        set_committed_value(row, "reason", reason)
    return True


async def _open_interval(
    session: AsyncSession,
    host_id: str,
    status: UptimeStatus,
    moment: datetime,
    reason: str,
) -> HostStatusEvent:
    """Insert one open interval and flush it so the caller holds a row with its id."""
    row = HostStatusEvent(
        host_id=host_id,
        status=status,
        started_at=moment,
        ended_at=None,
        reason=reason,
    )
    session.add(row)
    await session.flush()
    return row


async def current_status(session: AsyncSession, host_id: str) -> UptimeStatus | None:
    """Return the status of ``host_id``'s newest open interval, or ``None`` when none is open.

    The newest row whose ``ended_at`` is still NULL is the host's liveness, which is why
    a backend restart needs no state of its own to recover: the table holds it.
    ``None`` means the host has no interval at all — it has never reported — and the
    liveness sweep reads that as ``pending`` rather than down, because a host enrolled a
    minute ago has not missed a report yet (plan 0.4.6).
    """
    statement = (
        select(HostStatusEvent.status)
        .where(HostStatusEvent.host_id == host_id, HostStatusEvent.ended_at.is_(None))
        .order_by(HostStatusEvent.started_at.desc(), HostStatusEvent.id.desc())
        .limit(1)
    )
    result = await session.execute(statement)
    status: str | None = result.scalar_one_or_none()
    if status is None:
        return None
    return _uptime_status(status)


async def mark_up(
    session: AsyncSession,
    host: Host,
    at: datetime | None = None,
    *,
    now: datetime | None = None,
) -> HostStatusEvent | None:
    """Record that ``host`` reported, opening an ``up`` interval when it was not up.

    Three cases, and the return value names which one applied:

    * **Already up** — the open interval is an ``up`` one, so no interval is written and
      ``None`` is returned. This is the idempotent path every accepted report takes, and
      it is why a report every 30 seconds leaves one interval behind rather than 2,880 a
      day. The display state is still lifted back to ``up`` when the liveness sweep had
      marked the host ``degraded``: that state is written over an ``up`` interval, so
      recovery needs no new interval, only the status (plan 0.4.6).
    * **Down** — the open ``down`` interval is closed at ``at`` and an ``up`` interval
      opens at the same instant, so a two-minute silence leaves exactly one closed
      ``down`` interval between two ``up`` ones.
    * **No interval** — the host's first report after enrolment, or after every interval
      was closed, opens an ``up`` interval at ``at``.

    ``host.status`` becomes ``up`` when it differed, and the change is published on the
    ``fleet`` topic; nothing is published when the status was already ``up``.
    """
    moment = _resolve_moment(at, now)
    open_row = await _open_interval_row(session, host.id)
    if open_row is not None and open_row.status == HostStatusEventStatus.up:
        changed = _status_change(host, HostStatus.up)
        await session.flush()
        _announce(host.id, HostStatus.up, moment, changed=changed)
        return None

    if open_row is not None:
        await _close_interval(session, open_row, moment)
    opened = await _open_interval(session, host.id, "up", moment, _REASON_REPORT)
    changed = _status_change(host, HostStatus.up)
    await session.flush()
    _announce(host.id, HostStatus.up, moment, changed=changed)
    logger.info(
        "availability interval opened: host_id=%s status=up reason=%s",
        host.id,
        _REASON_REPORT,
        extra={"host_id": host.id, "status": "up", "reason": _REASON_REPORT},
    )
    return opened


async def mark_down(
    session: AsyncSession,
    host: Host,
    reason: str,
    at: datetime | None = None,
    *,
    now: datetime | None = None,
) -> HostStatusEvent | None:
    """Record that ``host`` stopped reporting, opening a ``down`` interval when it was up.

    Two production paths call this: the liveness sweep when a host is three report
    intervals silent, passing ``silence``, and the control-channel presence listener
    (``app.services.presence``) when a silent host's control socket drops, passing
    ``agent_disconnected`` (plan 0.4.6). ``auth_failed`` is not a reason any caller
    passes here: it is the ``hosts.status`` value the agent authentication path
    (``app.api.deps``) writes directly when it revokes a token, opening no interval at
    all, and it stays in :data:`OPEN_REASONS`, the vocabulary this module expects a
    caller to choose from and advertises in a refused reason's ``details["allowed"]``.

    If the open interval is already a ``down`` one this is a no-op that returns ``None``,
    so a sweep that fires every 15 seconds writes one interval for an outage and not
    one per tick. Otherwise the open interval, if any, is closed at ``at`` and a
    ``down`` interval opens at the same instant, so the end of one and the start of the
    next meet exactly and no time falls between them.

    ``host.status`` becomes ``down`` when it differed and the change is published on the
    ``fleet`` topic; a host the sweep had marked ``degraded`` is moved to ``down`` here
    with the publish that a reader needs to notice it.
    """
    moment = _resolve_moment(at, now)
    cause = _validated_reason(reason)
    open_row = await _open_interval_row(session, host.id)
    if open_row is not None and open_row.status == HostStatusEventStatus.down:
        changed = _status_change(host, HostStatus.down)
        await session.flush()
        _announce(host.id, HostStatus.down, moment, changed=changed)
        return None

    if open_row is not None:
        await _close_interval(session, open_row, moment)
    opened = await _open_interval(session, host.id, "down", moment, cause)
    changed = _status_change(host, HostStatus.down)
    await session.flush()
    _announce(host.id, HostStatus.down, moment, changed=changed)
    logger.info(
        "availability interval opened: host_id=%s status=down reason=%s",
        host.id,
        cause,
        extra={"host_id": host.id, "status": "down", "reason": cause},
    )
    return opened


async def close_open_interval(
    session: AsyncSession,
    host: Host,
    at: datetime | None = None,
    reason: str = _REASON_CLOSED,
    *,
    now: datetime | None = None,
) -> HostStatusEvent | None:
    """Close the host's open interval at ``at`` and return it; ``None`` when none was open.

    Closing an already-closed interval is a no-op: the guard lives in the ``UPDATE``'s
    ``ended_at IS NULL`` predicate, so a worker tick that repeats after a restart, or
    two callers that both decided an interval should end, cannot duplicate an interval
    or lose one (plan 0.7.4). ``host.status`` is left alone — the liveness sweep owns the
    ``degraded`` state and :func:`mark_up` / :func:`mark_down` own the two interval
    states, so a bare closure records the end of an interval without claiming a new
    liveness.

    ``reason`` fills the row's cause only when it has none, so the cause an interval was
    opened with is never overwritten by the fact that it ended.
    """
    moment = _resolve_moment(at, now)
    cause = _validated_reason(reason)
    open_row = await _open_interval_row(session, host.id)
    if open_row is None:
        return None
    if not await _close_interval(session, open_row, moment, reason=cause):
        return None
    logger.info(
        "availability interval closed: host_id=%s status=%s at=%s",
        host.id,
        open_row.status,
        moment.isoformat(),
        extra={
            "host_id": host.id,
            "status": open_row.status,
            "ended_at": moment.isoformat(),
        },
    )
    return open_row


async def intervals(
    session: AsyncSession,
    host_id: str | None,
    start: datetime,
    stop: datetime,
    *,
    now: datetime | None = None,
) -> list[AvailabilityIntervalRead]:
    """Return the intervals overlapping ``[start, stop)``, clipped to the window.

    ``host_id`` scopes the read to one host; ``None`` reads every host in the fleet, which
    is the scope ``GET /api/v1/uptime`` asks for when its optional ``host_id`` filter is
    absent.

    Every returned interval is bounded by the window it was asked about:
    ``started_at = max(row.started_at, start)`` and ``ended_at = min(row.ended_at, stop)``.
    An interval still open (``ended_at IS NULL``) ends at the window end when the window
    closed in the past, and stays ``ended_at=None`` while the window reaches the
    reference clock — the dashboard renders that row as ongoing rather than inventing a
    future end time for it.

    The statement reads the six columns an interval is built from — ``id``, ``host_id``,
    ``status``, ``started_at``, ``ended_at`` and ``reason`` — instead of hydrating whole
    entities, and it asks for one row more than :data:`MAX_INTERVALS`. That extra row is
    what tells a window holding more than the ceiling apart from one that fits inside it.

    A window that is empty, inverted or wider than :data:`MAX_WINDOW` raises
    ``invalid_range`` instead of answering with a partial history, and so does a window
    holding more than :data:`MAX_INTERVALS` intervals: a shortened interval list would
    understate availability, and the totals a caller sums from the rows returned would
    then agree with the shortened list and disagree with the truth the table holds. An
    accepted answer therefore always carries every interval of its window. Intervals are
    ordered ``started_at ASC``, and a host (or a fleet) with no interval in the window
    returns an empty list — that is the truth for a host that has not reported yet, and it
    is not an error.
    """
    begin, end = _check_window(start, stop)
    reference = _reference_now(now)
    statement = select(
        HostStatusEvent.id,
        HostStatusEvent.host_id,
        HostStatusEvent.status,
        HostStatusEvent.started_at,
        HostStatusEvent.ended_at,
        HostStatusEvent.reason,
    ).where(
        HostStatusEvent.started_at < end,
        or_(HostStatusEvent.ended_at.is_(None), HostStatusEvent.ended_at > begin),
    )
    if host_id is not None:
        statement = statement.where(HostStatusEvent.host_id == host_id)
    statement = statement.order_by(
        HostStatusEvent.started_at.asc(), HostStatusEvent.id.asc()
    ).limit(MAX_INTERVALS + 1)
    rows = (await session.execute(statement)).all()
    if len(rows) > MAX_INTERVALS:
        _invalid_range(
            "the requested window holds more availability intervals than one response "
            "carries; narrow the window or select a host",
            {"max_intervals": MAX_INTERVALS},
        )

    clipped: list[AvailabilityIntervalRead] = []
    for event_id, row_host_id, row_status, row_started_at, row_ended_at, row_reason in rows:
        row_start = _as_utc(row_started_at)
        row_end = None if row_ended_at is None else _as_utc(row_ended_at)
        window_start = row_start if row_start > begin else begin
        if row_end is None:
            # Still open: an end exists only when the window itself closed in the past.
            window_end = end if end < reference else None
        else:
            window_end = row_end if row_end < end else end
        clipped.append(
            AvailabilityIntervalRead(
                id=event_id,
                host_id=row_host_id,
                status=_uptime_status(row_status),
                started_at=window_start,
                ended_at=window_end,
                reason=row_reason,
            )
        )
    return clipped


async def _judged_windows(
    session: AsyncSession,
    host_id: str | None,
    begin: datetime,
    end: datetime,
    reference: datetime,
) -> dict[str, tuple[datetime, datetime]]:
    """Return the judged window ``[host_begin, host_end)`` of every host in scope.

    The judged window is the rule :func:`app.services.sla.overlap_seconds` applies — the
    requested window cut at both ends so it cannot begin before the host was enrolled and
    cannot extend past ``reference`` — kept local because ``app.services.sla`` imports this
    module. A host registered mid-window is therefore judged only over the time it existed,
    a window reaching into the future is not charged for time that has not happened, and a
    host enrolled after the window closed carries a window with no width.

    One statement reads ``hosts.id`` and ``hosts.registered_at`` for the scope: ``host_id``
    when given, every host otherwise. An id that names no host therefore yields an empty
    map and a fleet read yields every host's judged window — the exact set of host-times
    the fleet denominator sums and the windows the interval rows are measured inside.
    """
    stop = min(end, reference)
    statement = select(Host.id, Host.registered_at)
    if host_id is not None:
        statement = statement.where(Host.id == host_id)
    return {
        row_host_id: (max(begin, _as_utc(registered_at)), stop)
        for row_host_id, registered_at in (await session.execute(statement)).all()
    }


def _clipped_seconds(
    row: AvailabilityIntervalRead,
    window_begin: datetime,
    window_end: datetime,
) -> float:
    """Return the seconds of ``row`` inside its host's judged window ``[window_begin, window_end)``.

    Both ends are clipped: the row starts no earlier than the judged window begins (the
    requested start, cut to the host's enrolment), and it ends no later than the judged
    window ends — at the requested end cut to ``min(end, reference)`` for an interval still
    open — so a row cannot contribute more time than its host has judged time. The result
    is clamped at zero for a row that lies wholly outside the judged window.
    """
    row_start = max(_as_utc(row.started_at), window_begin)
    row_end = window_end if row.ended_at is None else min(_as_utc(row.ended_at), window_end)
    return max(0.0, (row_end - row_start).total_seconds())


async def totals(
    session: AsyncSession,
    host_id: str | None,
    start: datetime,
    stop: datetime,
    *,
    now: datetime | None = None,
    rows: Sequence[AvailabilityIntervalRead] | None = None,
) -> dict[str, float]:
    """Return the ``GET /api/v1/uptime`` totals of one window, derived from the intervals.

    The four keys are :class:`app.schemas.uptime.UptimeTotals`' fields, so the route can
    hand them straight to the model. Every figure is measured in judged host-time: the
    requested window clipped per host to ``[max(begin, registered_at), min(end, now))``, the
    same rule :func:`app.services.sla.overlap_seconds` applies, so a host enrolled
    mid-window is charged only for the time it existed and a window reaching into the future
    is not charged for time that has not happened.

    * ``up_seconds`` / ``down_seconds`` — the seconds of the window's ``up`` and ``down``
      intervals that fall inside their host's judged window, so an interval still open
      counts only up to the judged window's end and neither figure can outgrow
      ``total_seconds``.
    * ``total_seconds`` — the judged host-time denominator: the clipped width of every host
      in scope summed (the single host when ``host_id`` is given, the whole fleet when it is
      ``None``). Time before a host existed counts in neither the numerator nor the
      denominator, a host enrolled after the window closed contributes nothing, and a host
      id naming no host has no host-time at all — the same ``0.0`` an empty fleet reads.
      The figure agrees with ``GET /api/v1/reports/sla``'s fleet ``total_seconds`` over the
      same window, and ``availability_percent`` is the time-weighted fleet figure
      :class:`app.schemas.reports.SlaFleetReport` reports, not a mean of per-host
      percentages.
    * ``availability_percent`` — ``up_seconds / total_seconds * 100``, and ``100.0`` when
      the judged host-time has no width at all, because an empty judged window has no
      unavailable time to report.

    The sum comes from the window's intervals — :func:`intervals` unless the caller hands
    its own rows in through ``rows`` — so the list and the totals a single response carries
    can never disagree. ``rows`` is for a caller that has already read the window: the
    ``GET /api/v1/uptime`` route passes the rows it is about to return, so the response is
    answered from one read in one snapshot instead of two reads a concurrent commit could
    put out of step (a statement-per-statement snapshot under READ COMMITTED would let the
    list and the figures describe different interval sets). The rows handed in must be
    those :func:`intervals` returned for the same window and scope, already clipped to it,
    and each is measured inside its own host's judged window; a row whose host is not in
    the judged set — only possible for hand-supplied rows — falls back to the requested
    window cut at the reference clock. These are the interval figures; the contractual SLA
    report recomputes its own from the same rows (plan 0.7.2).
    """
    begin, end = _check_window(start, stop)
    # One reference instant for both the interval read and the denominator, so an open
    # interval's clipping and the host's share describe the same moment.
    reference = _reference_now(now)
    window_rows = (
        await intervals(session, host_id, begin, end, now=reference) if rows is None else list(rows)
    )
    judged = await _judged_windows(session, host_id, begin, end, reference)
    fallback = (begin, min(end, reference))
    up_parts: list[float] = []
    down_parts: list[float] = []
    for row in window_rows:
        window_begin, window_end = judged.get(row.host_id, fallback)
        seconds = _clipped_seconds(row, window_begin, window_end)
        if row.status == "up":
            up_parts.append(seconds)
        else:
            down_parts.append(seconds)
    up_seconds = math.fsum(up_parts)
    down_seconds = math.fsum(down_parts)
    total_seconds = math.fsum(
        max(0.0, (window_end - window_begin).total_seconds())
        for window_begin, window_end in judged.values()
    )
    availability_percent = 100.0 if total_seconds <= 0.0 else up_seconds / total_seconds * 100.0
    return {
        "up_seconds": up_seconds,
        "down_seconds": down_seconds,
        "total_seconds": total_seconds,
        "availability_percent": availability_percent,
    }


@dataclass(frozen=True, slots=True)
class StatusTransition:
    """One availability boundary of one host, as the incident timeline reads it.

    ``started_at`` is the instant the host entered ``status``. ``recovery`` is ``True``
    only for an ``up`` interval whose predecessor was a ``down`` one, so the first report
    of a newly enrolled host is not read as a recovery. ``host_name`` is the host's stored
    display name, joined in the same query so the timeline costs no lookup per row.
    """

    host_id: str
    host_name: str
    status: UptimeStatus
    started_at: datetime
    reason: str | None
    recovery: bool


async def status_transitions(
    session: AsyncSession,
    start: datetime,
    stop: datetime,
    *,
    host_id: str | None = None,
    host_ids: Sequence[str] | None = None,
    limit: int | None = None,
) -> list[StatusTransition]:
    """Return the availability boundaries inside ``[start, stop)``, newest first.

    The one rule both incident surfaces read: the incident timeline
    (``GET /api/v1/incidents``) and the SLA report's timeline
    (``SlaReportResponse.incidents``) both take their host boundaries from here, so the
    two can never disagree about what a host did (plan 0.4.6). A boundary is the start of
    an interval: a ``down`` interval opens a downtime event, and an ``up`` interval opens a
    recovery only when the host's preceding interval was ``down`` — the first ``up``
    interval after enrolment is not a recovery and is left out of the timeline.

    The preceding status is one index-backed lookup per returned row rather than a
    ``lag()`` window over the host's intervals: for each row a correlated scalar subquery
    reads the single interval immediately before it on
    ``ix_host_status_events_host_started`` (``host_id, started_at DESC, id DESC``), so the
    work is bounded by the rows the window selects instead of by every interval the host
    ever had over the 400-day retention. The lookup still sees the intervals that began
    before the window — the subquery is not restricted to it — so a recovery inside the
    window from an outage that began before it is still read as a recovery. The row
    comparison ``(started_at, id) < (started_at, id)`` keeps the composite index condition
    that an OR of two predicates would lose.

    ``host_id`` scopes the read to one host and ``host_ids`` to a selection of hosts
    (``None`` reads the whole fleet). ``limit`` caps the answer at the newest ``limit``
    boundaries, which is the bound the incident route applies; the window itself already
    bounds the scan, and a window that is empty, inverted or wider than :data:`MAX_WINDOW`
    raises ``invalid_range`` exactly as the interval reads do.
    """
    begin, end = _check_window(start, stop)
    # The previous interval is read per row from the composite index, with the row
    # comparison written as a tuple so PostgreSQL keeps it as an index condition; the
    # alias is the only table the subquery selects from, which makes the outer row the
    # one correlation.
    previous = aliased(HostStatusEvent)
    previous_status = (
        select(previous.status)
        .where(
            previous.host_id == HostStatusEvent.host_id,
            tuple_(previous.started_at, previous.id)
            < tuple_(HostStatusEvent.started_at, HostStatusEvent.id),
        )
        .order_by(previous.started_at.desc(), previous.id.desc())
        .limit(1)
        .correlate(HostStatusEvent)
        .scalar_subquery()
        .label("previous_status")
    )
    statement = (
        select(
            HostStatusEvent.host_id,
            Host.name,
            HostStatusEvent.status,
            HostStatusEvent.started_at,
            HostStatusEvent.reason,
            previous_status,
        )
        .join(Host, Host.id == HostStatusEvent.host_id)
        .where(HostStatusEvent.started_at >= begin, HostStatusEvent.started_at < end)
    )
    if host_id is not None:
        statement = statement.where(HostStatusEvent.host_id == host_id)
    if host_ids is not None:
        statement = statement.where(HostStatusEvent.host_id.in_(list(host_ids)))
    statement = statement.order_by(HostStatusEvent.started_at.desc(), HostStatusEvent.id.desc())
    if limit is not None:
        statement = statement.limit(limit)
    rows = (await session.execute(statement)).all()

    transitions: list[StatusTransition] = []
    for row in rows:
        status = _uptime_status(row.status)
        transitions.append(
            StatusTransition(
                host_id=row.host_id,
                host_name=row.name,
                status=status,
                started_at=_as_utc(row.started_at),
                reason=row.reason,
                recovery=status == "up" and row.previous_status == HostStatusEventStatus.down,
            )
        )
    return transitions


async def reconcile_open_intervals(session: AsyncSession, *, now: datetime | None = None) -> int:
    """Repair the open intervals a crash or a restart could have left inconsistent.

    Called from the application's lifespan, before any worker runs (plan 0.7.4: "On
    restart, orphaned open intervals are reconciled against ``hosts.status``"), and then
    every 60 seconds by the scheduler's ``uptime_closer`` job, so a host whose report was
    lost around a status change is repaired without waiting for a restart. Two defects are
    repaired, and the number of repairs is returned:

    1. **More than one open interval for a host.** A crash between closing one interval
       and opening the next leaves two rows open at once, which would count one moment
       of time twice. Every open interval but the newest is closed at the newest one's
       ``started_at``, so the host's history is continuous.
    2. **The newest open interval disagrees with ``hosts.status``.** A host recorded
       ``down`` whose newest open interval is ``up`` (or the reverse) is closed at its
       last accepted report — or at ``now`` when it has never reported — and an interval
       of the matching status opens at that instant. A replacement opens only when the
       guarded close was the write that ended the old interval: a transition that closed
       it first has already opened the interval of the new state, and that row is left in
       place.

    Idempotent by construction: after one pass every host has at most one open interval
    and it matches its status, so a second pass finds nothing to repair and returns 0.
    An empty database returns 0 and raises nothing; a host whose status implies no
    interval (``pending``, ``auth_failed``, ``disabled``) is left exactly as it is.
    """
    reference = _reference_now(now)
    open_statement = (
        select(HostStatusEvent)
        .where(HostStatusEvent.ended_at.is_(None))
        .order_by(
            HostStatusEvent.host_id.asc(),
            HostStatusEvent.started_at.desc(),
            HostStatusEvent.id.desc(),
        )
    )
    open_rows = (await session.execute(open_statement)).scalars().all()

    # The query orders by host and newest-first, so each group's first row is the
    # newest open interval and the rest are duplicates to close.
    grouped: dict[str, list[HostStatusEvent]] = {}
    for row in open_rows:
        grouped.setdefault(row.host_id, []).append(row)
    if not grouped:
        return 0

    host_statement = select(Host.id, Host.status, Host.last_report_at).where(
        Host.id.in_(list(grouped))
    )
    host_rows = (await session.execute(host_statement)).all()
    states: dict[str, tuple[str, datetime | None]] = {}
    for host_id, status, last_report_at in host_rows:
        states[host_id] = (status, last_report_at)

    repairs = 0
    for host_id, rows in grouped.items():
        newest = rows[0]
        newest_start = _as_utc(newest.started_at)
        for duplicate in rows[1:]:
            if await _close_interval(session, duplicate, newest_start, reason=_REASON_CLOSED):
                repairs += 1

        state = states.get(host_id)
        if state is None:
            # A foreign key cascade removes a deleted host's intervals, so this names a
            # row that is already gone from the table this pass reads.
            continue
        host_status, last_report_at = state
        expected = _expected_status(host_status)
        if expected is None or expected == _uptime_status(newest.status):
            continue
        repaired_at = _as_utc(last_report_at) if last_report_at is not None else reference
        if repaired_at < newest_start:
            repaired_at = newest_start
        if not await _close_interval(session, newest, repaired_at, reason=_REASON_CLOSED):
            # The guarded UPDATE matched no open row: a transition committed between the
            # open-row read and here, closed this interval and opened its own for the new
            # state. Opening a replacement would leave two rows open for one host and
            # count one moment of uptime twice, so the winner's interval stands.
            continue
        await _open_interval(
            session,
            host_id,
            expected,
            repaired_at,
            _REASON_HOST_DOWN if expected == "down" else _REASON_REPORT,
        )
        repairs += 1

    if repairs:
        await session.flush()
        logger.info("availability intervals reconciled: repairs=%d", repairs)
    return repairs
