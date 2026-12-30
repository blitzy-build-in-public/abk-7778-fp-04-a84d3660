"""Unit tests for ``app.services.sla``: the SLA report and the incident timeline.

The service is driven through its two public functions over a fake async session that
answers each statement by the table it selects from, and a fake InfluxDB store installed
on ``app.influx.client.get_influx``. Nothing here depends on the wall clock: every window,
interval, acknowledgement and resolution instant is a fixed UTC constant, so a failure is a
defect rather than a flake (plan 0.14.2).

What the suite pins:

* **Refusals.** An empty, inverted or wider-than-400-days report window is ``invalid_range``
  422 (with ``details={"max_days": 400}`` on the width refusal), and a timeline window wider
  than the 180-day ceiling of its failed-deployment source is refused the same way with
  ``details={"max_days": 180}``; a target of 0, a negative, an over-100, a NaN or an
  infinite value is ``validation_error`` 422; a malformed host id is ``invalid_host_id`` 422
  without echoing the rejected text; a well-formed id that names no host is ``not_found``
  404 listing the unknown ids sorted.
* **Per-host arithmetic.** An ``up`` interval is clipped to the window and to the host's
  ``registered_at``, an interval still open counts to the window end, an interval wholly
  outside the window contributes nothing, downtime is the window minus availability and a
  host with no window width at all reads ``100.0`` percent.
* **The target.** ``meets_target`` is set against the requested target rather than the
  schema's 99.9 % default, and the fleet's ``hosts_below_target`` counts the rows that
  missed it.
* **Incident metrics.** Every instance overlapping the window that has fired is counted —
  its state is not ``pending`` and the alerting service has written its firing
  ``alert_events`` row — while a pending instance, and a pending one the next healthy
  evaluation resolved without ever firing, adds no incident and no incident downtime
  (plan 0.10.2 #4); MTTA/MTTR are means over the acknowledgement and resolution instants
  inside the window (clamped at zero, rounded to whole seconds) and each is ``None`` —
  never ``0.0`` — when nothing was measured.
* **The incident-derived downtime.** ``incident_downtime_seconds`` is the seconds each
  counted alert instance covers inside the window — clipped at both ends and counted to
  the window end while unresolved — summed per host and rolled up across the fleet, while
  the contractual ``downtime_seconds`` stays interval-derived so a host down with no alert
  instance still reports its downtime minutes and zero incidents.
* **The fleet roll-up.** Availability is time-weighted and the two response-time means are
  pooled over every incident of the selected hosts, not averaged from the per-host means.
* **The reconciliation.** One grouped query answers the whole report and every record names
  its host in the ``host_id`` column; records are summed from ``.values`` (a ``FluxRecord``
  shape) and from plain mappings alike, a host with no record reports ``0``, a record whose
  value is null, non-numeric or non-finite or whose ``host_id`` is missing or outside the
  selection is ignored, a ``storage_unavailable`` store leaves every host's figure ``None``
  with one warning and never fails the report or replaces the contractual availability, any
  other failure propagates, a store that does not answer its ping is asked nothing at all,
  and an empty selection issues no query at all.
* **The window's end.** It is clamped to the current instant, so a request that ends in
  the future is answered over the time that has elapsed, and a window lying wholly in the
  future is refused as ``invalid_range``.
* **The timeline.** Kinds and one-sentence summaries for host status changes, alert events
  and failed deployments; ascending order with a deterministic tiebreak; and the wire body
  carrying the window under ``{"from", "to"}``.
"""

from __future__ import annotations

import logging
import math
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy.dialects import postgresql

from app.api import routes_uptime
from app.influx import client as influx_client
from app.schemas.common import AppError, ErrorCode
from app.schemas.reports import DEFAULT_SLA_TARGET, IncidentRead
from app.services import sla

# Three canonical 26-character ULIDs: two hosts this suite seeds and one that names none.
HOST_A = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
HOST_B = "01BX5ZZKBKACTAV9WEVGEMMVRZ"
UNKNOWN_A = "01BX5ZZKBKACTAV9WEVGEMMVRY"
UNKNOWN_B = "01ARZ3NDEKTSV4RRFFQ69G5FAW"

# One hour wide, so a full availability row reads 3600 seconds.
START = datetime(2026, 5, 1, 12, 0, tzinfo=UTC)
STOP = START + timedelta(hours=1)

# A host enrolled long before the window, so its total is the whole window.
ENROLLED = START - timedelta(days=30)


@dataclass
class _Data:
    """The rows the fake session answers with, in each statement's column order."""

    hosts: list[tuple[str, str, datetime]] = field(default_factory=list)
    intervals: list[tuple[str, str, datetime, datetime | None]] = field(default_factory=list)
    status_events: list[tuple[str, str, datetime, str | None, str | None]] = field(
        default_factory=list
    )
    instances: list[tuple[str, datetime, datetime | None, datetime | None]] = field(
        default_factory=list
    )
    alert_events: list[tuple[str, datetime, int, str, str, str]] = field(default_factory=list)
    deployments: list[tuple[str, str, datetime, datetime | None, str | None]] = field(
        default_factory=list
    )


class _FakeResult:
    """The one slice of ``sqlalchemy.Result`` the service reads."""

    def __init__(self, rows: list[Any]) -> None:
        self._rows = rows

    def all(self) -> list[Any]:
        return list(self._rows)


class _FakeSession:
    """A session double that answers each statement by the table it selects from.

    Routing on the compiled SQL keeps the test independent of the order in which the
    service issues its statements, and the status-event read is split by its selected
    columns: the availability read takes ``ended_at`` and the timeline read takes
    ``reason``.
    """

    def __init__(self, data: _Data) -> None:
        self.data = data
        self.statements: list[str] = []

    async def execute(self, statement: Any) -> _FakeResult:
        sql = str(statement)
        self.statements.append(sql)
        if "FROM hosts" in sql:
            return _FakeResult(list(self.data.hosts))
        if "FROM host_status_events" in sql:
            if "host_status_events.reason" in sql:
                # ``app.services.uptime.status_transitions`` reads named columns of its
                # lag() subquery, so the timeline rows are attribute-bearing like a Row.
                names = {host_id: name for host_id, name, _enrolled in self.data.hosts}
                return _FakeResult(
                    [
                        SimpleNamespace(
                            host_id=host_id,
                            name=names.get(host_id, host_id),
                            status=status,
                            started_at=started_at,
                            reason=reason,
                            previous_status=previous_status,
                        )
                        for host_id, status, started_at, reason, previous_status in (
                            self.data.status_events
                        )
                    ]
                )
            return _FakeResult(list(self.data.intervals))
        if "FROM alert_instances" in sql:
            return _FakeResult(list(self.data.instances))
        if "FROM alert_events" in sql:
            return _FakeResult(list(self.data.alert_events))
        if "FROM deployments" in sql:
            return _FakeResult(list(self.data.deployments))
        raise AssertionError(f"unexpected statement issued by the service: {sql}")


class _FakeStore:
    """A store double that answers the report's one grouped reconciliation query.

    ``records`` is the whole record set the grouped query returns: each record names its
    host in the ``host_id`` column, as InfluxDB's ``group(columns: ["host_id"])`` returns
    it, so one answer covers every selected host. ``error``, when set, is raised by the
    query, which is how the ``storage_unavailable`` path and an unexpected failure are
    exercised. ``ping`` answers :attr:`ping_ok`, the switch the outage test flips to prove
    that a store which is not answering is asked nothing at all.
    """

    def __init__(
        self,
        records: list[object] | None = None,
        *,
        error: BaseException | None = None,
        ping_ok: bool = True,
    ) -> None:
        self.records: list[object] = list(records or [])
        self.error = error
        self.ping_ok = ping_ok
        self.pings = 0
        self.queries: list[str] = []

    async def ping(self) -> bool:
        self.pings += 1
        return self.ping_ok

    async def query(self, flux: str) -> list[object]:
        self.queries.append(flux)
        if self.error is not None:
            raise self.error
        return list(self.records)


@pytest.fixture(autouse=True)
def _bucket_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Point ``availability_query`` at fixed bucket names without building ``Settings``."""
    buckets = {"raw": "fleetview_raw", "5m": "fleetview_5m", "1h": "fleetview_1h"}
    monkeypatch.setattr(
        "app.settings.get_settings", lambda: SimpleNamespace(influx_buckets=buckets)
    )


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> _FakeStore:
    """Install a fake InfluxDB store behind ``app.influx.client.get_influx``."""
    fake = _FakeStore()
    monkeypatch.setattr(influx_client, "get_influx", lambda: fake)
    return fake


def _window_data(**overrides: Any) -> _Data:
    """Return one enrolled host with no intervals, instances or events, plus overrides."""
    payload: dict[str, Any] = {"hosts": [(HOST_A, "web-1", ENROLLED)]}
    payload.update(overrides)
    return _Data(**payload)


def _full_availability_data() -> _Data:
    """Return the 70 % host: 2100 available seconds of a 3000-second window."""
    enrolled = START + timedelta(minutes=10)
    return _Data(
        hosts=[(HOST_A, "web-1", enrolled)],
        intervals=[
            # An up interval that began before enrolment: only its part after enrolment counts.
            (HOST_A, "up", START - timedelta(minutes=20), START + timedelta(minutes=15)),
            # An up interval wholly inside the window.
            (HOST_A, "up", START + timedelta(minutes=20), START + timedelta(minutes=35)),
            # An interval still open at the window end: counted up to the window end.
            (HOST_A, "up", START + timedelta(minutes=45), None),
            # A down interval: never added to availability, counted as downtime by subtraction.
            (HOST_A, "down", START + timedelta(minutes=35), START + timedelta(minutes=45)),
            # An interval wholly before the window: clipped to nothing, never negative.
            (HOST_A, "up", START - timedelta(hours=2), START - timedelta(hours=1)),
        ],
    )


def _error(raised: pytest.ExceptionInfo[AppError]) -> AppError:
    """Return the raised ``AppError`` narrowed for the assertions below."""
    return raised.value


def _naive(moment: datetime) -> datetime:
    """Return ``moment`` without its zone, as a caller that forgot one would send it."""
    return moment.replace(tzinfo=None)


# ----------------------------------------------------------------------------- refusals


@pytest.mark.parametrize(
    ("start", "stop"),
    [
        (STOP, START),
        (START, START),
    ],
    ids=["inverted", "empty"],
)
async def test_empty_or_inverted_window_is_invalid_range(
    store: _FakeStore, start: datetime, stop: datetime
) -> None:
    session = _FakeSession(_Data())

    with pytest.raises(AppError) as raised:
        await sla.report(session, start=start, stop=stop)

    error = _error(raised)
    assert error.code is ErrorCode.invalid_range
    assert error.status_code == 422
    assert "empty or ends before it starts" in error.message
    assert session.statements == []


async def test_window_wider_than_retention_is_invalid_range(store: _FakeStore) -> None:
    session = _FakeSession(_Data())

    with pytest.raises(AppError) as raised:
        await sla.report(session, start=STOP - timedelta(days=400, seconds=1), stop=STOP)

    error = _error(raised)
    assert error.code is ErrorCode.invalid_range
    assert error.status_code == 422
    assert "400-day retention" in error.message
    assert error.details == {"max_days": 400}
    assert session.statements == []


async def test_window_of_exactly_the_retention_is_accepted(store: _FakeStore) -> None:
    result = await sla.report(_FakeSession(_Data()), start=STOP - timedelta(days=400), stop=STOP)

    assert result.per_host == []
    assert result.window.from_ == STOP - timedelta(days=400)
    assert result.window.to == STOP


def test_incident_window_ceiling_is_the_failed_deployment_retention() -> None:
    """The timeline's ceiling is 180 days — the retention of its failed-deployment source.

    ``deployments`` rows are retained 180 days while ``alert_instances``, ``alert_events``
    and ``host_status_events`` are retained 400 days (plan 0.4.4), so the route and the
    service share one ceiling at the shortest source's retention.
    """
    assert timedelta(days=180) == sla.INCIDENT_WINDOW_MAX
    assert routes_uptime._INCIDENT_WINDOW_MAX == sla.INCIDENT_WINDOW_MAX


@pytest.mark.parametrize("entry", ["timeline", "incidents"], ids=["timeline", "incidents"])
async def test_timeline_entry_points_accept_a_window_at_the_incident_ceiling(
    store: _FakeStore, entry: str
) -> None:
    """A window of exactly ``INCIDENT_WINDOW_MAX`` (180 days) is answered, not refused."""
    result = await getattr(sla, entry)(
        _FakeSession(_window_data()), start=STOP - timedelta(days=180), stop=STOP
    )

    assert result == []


@pytest.mark.parametrize("entry", ["timeline", "incidents"], ids=["timeline", "incidents"])
@pytest.mark.parametrize(
    "span",
    [timedelta(days=180, seconds=1), timedelta(days=401)],
    ids=["one-second-over-the-ceiling", "beyond-the-report-retention"],
)
async def test_timeline_entry_points_refuse_a_window_wider_than_the_incident_ceiling(
    store: _FakeStore, entry: str, span: timedelta
) -> None:
    """A timeline window over 180 days is refused before any query, whatever the entry point."""
    session = _FakeSession(_window_data())

    with pytest.raises(AppError) as raised:
        await getattr(sla, entry)(session, start=STOP - span, stop=STOP)

    error = _error(raised)
    assert error.code is ErrorCode.invalid_range
    assert error.status_code == 422
    assert "180-day retention of the incident timeline" in error.message
    assert error.details == {"max_days": 180}
    assert session.statements == []


async def test_a_stop_past_the_current_instant_is_clamped_to_it(store: _FakeStore) -> None:
    """A window reaching into the future is judged only over the time that has elapsed.

    Without the clamp the hour would be charged in full: the host was up for the half that
    happened and would be reported at 50 % for a silence it has not yet had.
    """
    now = START + timedelta(minutes=30)
    data = _window_data(intervals=[(HOST_A, "up", START, None)])

    result = await sla.report(_FakeSession(data), start=START, stop=STOP, now=now)

    assert result.window.from_ == START
    assert result.window.to == now
    row = result.per_host[0]
    assert row.total_seconds == pytest.approx(1800.0)
    assert row.available_seconds == pytest.approx(1800.0)
    assert row.downtime_seconds == 0.0
    assert row.availability_percent == 100.0


async def test_a_window_wholly_in_the_future_has_no_width_and_is_refused(
    store: _FakeStore,
) -> None:
    session = _FakeSession(_Data())

    with pytest.raises(AppError) as raised:
        await sla.report(session, start=START, stop=STOP, now=START - timedelta(minutes=1))

    error = _error(raised)
    assert error.code is ErrorCode.invalid_range
    assert error.status_code == 422
    assert "has not started yet" in error.message
    assert session.statements == []


async def test_a_future_stop_is_clamped_to_the_wall_clock_when_no_now_is_injected(
    store: _FakeStore,
) -> None:
    start = datetime.now(UTC) - timedelta(hours=1)
    stop = datetime.now(UTC) + timedelta(hours=1)
    data = _window_data(intervals=[(HOST_A, "up", start, None)])

    result = await sla.report(_FakeSession(data), start=start, stop=stop)

    assert start < result.window.to <= datetime.now(UTC)
    row = result.per_host[0]
    assert row.downtime_seconds == 0.0
    assert row.availability_percent == 100.0


@pytest.mark.parametrize(
    "target",
    [0.0, -5.0, 100.5, float("nan"), float("inf")],
    ids=["zero", "negative", "over100", "nan", "inf"],
)
async def test_target_outside_the_allowed_range_is_validation_error(
    store: _FakeStore, target: float
) -> None:
    session = _FakeSession(_Data())

    with pytest.raises(AppError) as raised:
        await sla.report(session, start=START, stop=STOP, target=target)

    error = _error(raised)
    assert error.code is ErrorCode.validation_error
    assert error.status_code == 422
    assert error.details == {"min_exclusive": 0.0, "max": 100.0}
    assert session.statements == []


@pytest.mark.parametrize(
    "rejected",
    ["not-a-ulid!", HOST_A.lower(), "I" * 26, ""],
    ids=["punctuation", "lowercase", "excluded-letter", "blank"],
)
async def test_malformed_host_id_is_refused_without_echoing_it(
    store: _FakeStore, rejected: str
) -> None:
    session = _FakeSession(_Data(hosts=[(HOST_A, "web-1", ENROLLED)]))

    with pytest.raises(AppError) as raised:
        await sla.report(session, start=START, stop=STOP, host_ids=[HOST_A, rejected])

    error = _error(raised)
    assert error.code is ErrorCode.invalid_host_id
    assert error.status_code == 422
    assert error.message == "host_ids must be 26-character uppercase ULIDs"
    if rejected:
        assert rejected not in error.message
        assert rejected not in str(error.details)
    assert session.statements == []


async def test_unknown_host_id_is_not_found_listing_the_sorted_ids(store: _FakeStore) -> None:
    session = _FakeSession(_Data(hosts=[(HOST_A, "web-1", ENROLLED)]))

    with pytest.raises(AppError) as raised:
        await sla.report(session, start=START, stop=STOP, host_ids=[HOST_A, UNKNOWN_B, UNKNOWN_A])

    error = _error(raised)
    assert error.code is ErrorCode.not_found
    assert error.status_code == 404
    assert error.message == "no host has those ids"
    assert error.details == {"host_ids": sorted([UNKNOWN_A, UNKNOWN_B])}


async def test_one_unknown_host_id_is_not_found_in_the_singular(store: _FakeStore) -> None:
    session = _FakeSession(_Data(hosts=[(HOST_A, "web-1", ENROLLED)]))

    with pytest.raises(AppError) as raised:
        await sla.report(session, start=START, stop=STOP, host_ids=[UNKNOWN_A])

    error = _error(raised)
    assert error.code is ErrorCode.not_found
    assert error.message == "no host has that id"
    assert error.details == {"host_ids": [UNKNOWN_A]}


# ------------------------------------------------------------------------ per-host maths


async def test_per_host_availability_clips_to_the_window_and_the_enrolment(
    store: _FakeStore,
) -> None:
    result = await sla.report(_FakeSession(_full_availability_data()), start=START, stop=STOP)

    row = result.per_host[0]
    assert row.host_id == HOST_A
    assert row.host_name == "web-1"
    assert row.total_seconds == pytest.approx(3000.0)
    assert row.available_seconds == pytest.approx(2100.0)
    assert row.downtime_seconds == pytest.approx(900.0)
    assert row.availability_percent == pytest.approx(70.0)


async def test_host_enrolled_after_the_window_reads_full_availability(store: _FakeStore) -> None:
    data = _window_data(
        hosts=[(HOST_A, "web-1", STOP + timedelta(days=1))],
        intervals=[(HOST_A, "up", START, STOP)],
    )

    result = await sla.report(_FakeSession(data), start=START, stop=STOP)

    row = result.per_host[0]
    assert row.total_seconds == 0.0
    assert row.available_seconds == 0.0
    assert row.downtime_seconds == 0.0
    assert row.availability_percent == 100.0
    assert row.meets_target is True
    assert result.fleet.availability_percent == 100.0


async def test_meets_target_is_set_against_the_requested_target(store: _FakeStore) -> None:
    strict = await sla.report(_FakeSession(_full_availability_data()), start=START, stop=STOP)
    lenient = await sla.report(
        _FakeSession(_full_availability_data()), start=START, stop=STOP, target=50.0
    )

    assert strict.target == DEFAULT_SLA_TARGET
    assert strict.per_host[0].availability_percent == pytest.approx(70.0)
    assert strict.per_host[0].meets_target is False
    assert strict.fleet.hosts_below_target == 1
    assert lenient.target == 50.0
    assert lenient.per_host[0].meets_target is True
    assert lenient.fleet.hosts_below_target == 0


async def test_target_at_the_upper_bound_is_accepted(store: _FakeStore) -> None:
    data = _window_data(intervals=[(HOST_A, "up", START, STOP)])

    result = await sla.report(_FakeSession(data), start=START, stop=STOP, target=100.0)

    assert result.per_host[0].availability_percent == pytest.approx(100.0)
    assert result.per_host[0].meets_target is True


async def test_naive_bounds_and_stored_instants_are_read_as_utc(store: _FakeStore) -> None:
    data = _Data(
        hosts=[(HOST_A, "web-1", _naive(ENROLLED))],
        intervals=[(HOST_A, "up", _naive(START), _naive(STOP))],
    )

    result = await sla.report(_FakeSession(data), start=_naive(START), stop=_naive(STOP))

    assert result.window.from_ == START
    assert result.window.to == STOP
    assert result.per_host[0].available_seconds == pytest.approx(3600.0)
    assert result.per_host[0].availability_percent == pytest.approx(100.0)


async def test_unexpected_interval_status_is_an_internal_error(store: _FakeStore) -> None:
    data = _window_data(intervals=[(HOST_A, "degraded", START, STOP)])

    with pytest.raises(AppError) as raised:
        await sla.report(_FakeSession(data), start=START, stop=STOP)

    error = _error(raised)
    assert error.code is ErrorCode.internal_error
    assert error.status_code == 500


async def test_unexpected_status_in_the_timeline_is_an_internal_error(store: _FakeStore) -> None:
    data = _window_data(status_events=[(HOST_A, "degraded", START, None, None)])

    with pytest.raises(AppError) as raised:
        await sla.incidents(_FakeSession(data), start=START, stop=STOP)

    error = _error(raised)
    assert error.code is ErrorCode.internal_error
    assert error.status_code == 500


# -------------------------------------------------------------------- incident metrics


async def test_incident_metrics_count_overlaps_and_measure_only_in_window_instants(
    store: _FakeStore,
) -> None:
    data = _window_data(
        instances=[
            # Started before the window; acknowledged and resolved inside it.
            (
                HOST_A,
                START - timedelta(minutes=10),
                START + timedelta(minutes=5),
                START + timedelta(minutes=20),
            ),
            # Acknowledged before the window: counted, acknowledged duration not sampled,
            # resolved inside the window: resolution duration sampled.
            (
                HOST_A,
                START - timedelta(minutes=30),
                START - timedelta(minutes=10),
                START + timedelta(minutes=10),
            ),
            # Still open and unacknowledged: counted, no sample at all.
            (HOST_A, START + timedelta(minutes=10), None, None),
            # Acknowledged inside the window, resolved after it: resolution not sampled.
            (
                HOST_A,
                START + timedelta(minutes=30),
                START + timedelta(minutes=50),
                START + timedelta(hours=2),
            ),
            # A clock oddity: acknowledged before it started, clamped to a zero duration.
            (HOST_A, START + timedelta(minutes=40), START + timedelta(minutes=30), None),
        ]
    )

    result = await sla.report(_FakeSession(data), start=START, stop=STOP)

    row = result.per_host[0]
    assert row.incident_count == 5
    assert row.mtta_seconds == pytest.approx((900.0 + 1200.0 + 0.0) / 3.0)
    assert row.mttr_seconds == pytest.approx((1800.0 + 2400.0) / 2.0)


async def test_the_alert_instance_statement_requires_a_fired_instance_in_sql(
    store: _FakeStore,
) -> None:
    """Only a fired instance counts, and both filters are predicates in the SQL.

    A ``pending`` row is opened on breach 1 under the rule's ``consecutive_breaches`` with
    no ``alert_events`` row and sends nothing, and one the next healthy evaluation closes
    resolves with only an ``alert_resolved`` event, so neither has fired: counting either
    would report an incident and its downtime for a single-sample spike (plan 0.10.2 #4).
    Both the state and the firing-event subquery — ``alert_firing`` and the bare ``firing``
    spelling the earlier rows carry — are SQL predicates; the statement still selects the
    four columns the report reads.
    """

    class _StatementSession(_FakeSession):
        """A fake session that keeps each statement object beside its SQL text."""

        def __init__(self, data: _Data) -> None:
            super().__init__(data)
            self.issued: list[Any] = []

        async def execute(self, statement: Any) -> _FakeResult:
            self.issued.append(statement)
            return await super().execute(statement)

    session = _StatementSession(_window_data())
    await sla.report(session, start=START, stop=STOP)

    statement = next(stmt for stmt in session.issued if "FROM alert_instances" in str(stmt))
    compiled = statement.compile(
        dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
    )
    sql = " ".join(str(compiled).split())

    assert re.search(r"alert_instances\.state != 'pending'", sql)
    assert (
        "alert_instances.id IN (SELECT alert_events.instance_id FROM alert_events "
        "WHERE alert_events.event_type IN ('firing', 'alert_firing'))"
    ) in sql
    assert list(statement.selected_columns.keys()) == [
        "host_id",
        "started_at",
        "acknowledged_at",
        "resolved_at",
    ]


async def test_incident_downtime_sums_each_instance_overlap_inside_the_window(
    store: _FakeStore,
) -> None:
    """The alert-instance-derived downtime is the part of each instance inside the window."""
    data = _window_data(
        instances=[
            # Began before the window and resolved inside it: only its in-window part counts.
            (
                HOST_A,
                START - timedelta(minutes=10),
                START + timedelta(minutes=5),
                START + timedelta(minutes=20),
            ),
            # Still open at the window end: counted up to the window end.
            (HOST_A, START + timedelta(minutes=15), None, None),
            # Resolved after the window: clipped back to the window end.
            (
                HOST_A,
                START + timedelta(minutes=30),
                STOP + timedelta(minutes=30),
                STOP + timedelta(hours=1),
            ),
        ]
    )

    result = await sla.report(_FakeSession(data), start=START, stop=STOP)

    row = result.per_host[0]
    # 20 min + 45 min + 30 min = 5700 s, beside the hour of interval-derived downtime.
    assert row.incident_count == 3
    assert row.incident_downtime_seconds == pytest.approx(5700.0)
    assert row.downtime_seconds == pytest.approx(3600.0)
    assert result.fleet.incident_downtime_seconds == pytest.approx(5700.0)


async def test_a_host_down_with_no_alert_instance_keeps_its_interval_downtime(
    store: _FakeStore,
) -> None:
    """The contractual downtime stays interval-derived; incident downtime stays at 0.0."""
    data = _window_data(intervals=[(HOST_A, "down", START, STOP)])

    result = await sla.report(_FakeSession(data), start=START, stop=STOP)

    row = result.per_host[0]
    assert row.downtime_seconds == pytest.approx(3600.0)
    assert row.availability_percent == pytest.approx(0.0)
    assert row.incident_count == 0
    assert row.incident_downtime_seconds == 0.0
    assert result.fleet.downtime_seconds == pytest.approx(3600.0)
    assert result.fleet.incident_count == 0
    assert result.fleet.incident_downtime_seconds == 0.0


async def test_fleet_incident_downtime_sums_the_per_host_figures(store: _FakeStore) -> None:
    data = _Data(
        hosts=[(HOST_A, "web-1", ENROLLED), (HOST_B, "web-2", ENROLLED)],
        instances=[
            (HOST_A, START + timedelta(minutes=10), None, None),
            (HOST_B, START, START + timedelta(minutes=5), START + timedelta(minutes=25)),
        ],
    )

    result = await sla.report(_FakeSession(data), start=START, stop=STOP)

    web1, web2 = result.per_host
    assert web1.incident_downtime_seconds == pytest.approx(3000.0)
    assert web2.incident_downtime_seconds == pytest.approx(1500.0)
    assert result.fleet.incident_downtime_seconds == pytest.approx(4500.0)


@pytest.mark.parametrize(
    ("instances", "expected_count"),
    [
        ([], 0),
        ([(HOST_B, START + timedelta(minutes=5), None, None)], 1),
        ([(HOST_B, START + timedelta(minutes=5), START + timedelta(hours=3), None)], 1),
    ],
    ids=["no-instances", "open-instance", "acknowledged-after-window"],
)
async def test_mtta_and_mttr_are_none_when_nothing_was_measured(
    store: _FakeStore,
    instances: list[tuple[str, datetime, datetime | None, datetime | None]],
    expected_count: int,
) -> None:
    data = _Data(hosts=[(HOST_B, "db-1", ENROLLED)], instances=instances)

    result = await sla.report(_FakeSession(data), start=START, stop=STOP)

    row = result.per_host[0]
    assert row.incident_count == expected_count
    assert row.mtta_seconds is None
    assert row.mttr_seconds is None
    assert result.fleet.incident_count == expected_count
    assert result.fleet.mtta_seconds is None
    assert result.fleet.mttr_seconds is None


# ------------------------------------------------------------------------- fleet roll-up


async def test_fleet_rollup_is_time_weighted_and_pools_response_times(store: _FakeStore) -> None:
    data = _Data(
        hosts=[
            (HOST_A, "web-1", ENROLLED),
            (HOST_B, "web-2", START + timedelta(minutes=30)),
        ],
        intervals=[
            (HOST_A, "up", START, None),
            (HOST_B, "up", START + timedelta(minutes=30), START + timedelta(minutes=45)),
        ],
        instances=[
            (HOST_A, START + timedelta(minutes=1), START + timedelta(minutes=1, seconds=100), None),
            (
                HOST_A,
                START + timedelta(minutes=10),
                START + timedelta(minutes=15),
                START + timedelta(minutes=20),
            ),
            (
                HOST_B,
                START + timedelta(minutes=31),
                START + timedelta(minutes=41),
                None,
            ),
        ],
    )

    result = await sla.report(_FakeSession(data), start=START, stop=STOP)

    web1, web2 = result.per_host
    assert web1.availability_percent == pytest.approx(100.0)
    assert web1.mtta_seconds == pytest.approx(200.0)
    assert web1.mttr_seconds == pytest.approx(600.0)
    assert web2.total_seconds == pytest.approx(1800.0)
    assert web2.availability_percent == pytest.approx(50.0)
    assert web2.mtta_seconds == pytest.approx(600.0)
    assert web2.mttr_seconds is None

    fleet = result.fleet
    assert fleet.host_count == 2
    assert fleet.available_seconds == pytest.approx(4500.0)
    assert fleet.total_seconds == pytest.approx(5400.0)
    assert fleet.downtime_seconds == pytest.approx(900.0)
    assert fleet.availability_percent == pytest.approx(4500.0 / 5400.0 * 100.0)
    assert fleet.incident_count == 3
    assert fleet.hosts_below_target == 1
    # Pooled over the three incidents, not the mean of the per-host means (which is 400),
    # and reported in whole seconds so the figure does not move in the decimal places.
    assert fleet.mtta_seconds == 333.0
    assert fleet.mttr_seconds == pytest.approx(600.0)


# ------------------------------------------------------------------------ reconciliation


async def test_reconciled_sample_count_sums_flux_records_of_both_shapes(
    store: _FakeStore,
) -> None:
    store.records = [
        SimpleNamespace(values={"host_id": HOST_A, "_value": 3.0}),
        {"host_id": HOST_A, "_value": 4.0},
        {"host_id": HOST_A, "_value": None},
        {"host_id": HOST_A, "_value": float("nan")},
        {"host_id": HOST_A, "_value": "12"},
        {"host_id": HOST_A, "_value": True},
        {"host_id": HOST_A, "other": 9.0},
        {"host_id": HOST_A},
        {"_value": 11.0},
        {"host_id": None, "_value": 13.0},
        {"host_id": 42, "_value": 15.0},
        {"host_id": UNKNOWN_A, "_value": 17.0},
        object(),
    ]
    data = _Data(hosts=[(HOST_A, "web-1", ENROLLED), (HOST_B, "web-2", ENROLLED)])

    result = await sla.report(_FakeSession(data), start=START, stop=STOP)

    web1, web2 = result.per_host
    assert web1.reconciled_sample_count == 7
    assert web2.reconciled_sample_count == 0
    # The reconciliation is displayed beside the contractual figure and never replaces it.
    assert web1.availability_percent == pytest.approx(0.0)
    # One grouped query covers both hosts, and each id rides in its filter set.
    assert len(store.queries) == 1
    assert f'contains(value: r.host_id, set: ["{HOST_A}", "{HOST_B}"])' in store.queries[0]
    assert 'group(columns: ["host_id"])' in store.queries[0]
    assert "aggregateWindow" in store.queries[0]


async def test_unavailable_store_reports_null_reconciliation_without_failing(
    store: _FakeStore, caplog: pytest.LogCaptureFixture
) -> None:
    store.records = [{"host_id": HOST_B, "_value": 5.0}]
    store.error = AppError(
        code=ErrorCode.storage_unavailable, message="time-series store down", status_code=503
    )
    data = _Data(
        hosts=[(HOST_A, "web-1", ENROLLED), (HOST_B, "web-2", ENROLLED)],
        intervals=[(HOST_A, "up", START, STOP)],
    )

    with caplog.at_level(logging.WARNING, logger="app.services.sla"):
        result = await sla.report(_FakeSession(data), start=START, stop=STOP)

    web1, web2 = result.per_host
    assert web1.reconciled_sample_count is None
    assert web2.reconciled_sample_count is None
    assert web1.availability_percent == pytest.approx(100.0)
    assert len(store.queries) == 1
    warnings = [record for record in caplog.records if record.levelno == logging.WARNING]
    assert len(warnings) == 1


async def test_a_store_that_does_not_answer_its_ping_is_never_queried(
    store: _FakeStore, caplog: pytest.LogCaptureFixture
) -> None:
    """One probe replaces a ten-second timeout when the store is down."""
    store.ping_ok = False
    store.records = [{"host_id": HOST_A, "_value": 60.0}]
    data = _Data(
        hosts=[(HOST_A, "web-1", ENROLLED), (HOST_B, "web-2", ENROLLED)],
        intervals=[(HOST_A, "up", START, STOP)],
    )

    with caplog.at_level(logging.WARNING, logger="app.services.sla"):
        result = await sla.report(_FakeSession(data), start=START, stop=STOP)

    assert store.pings == 1
    assert store.queries == []
    assert [row.reconciled_sample_count for row in result.per_host] == [None, None]
    assert result.per_host[0].availability_percent == pytest.approx(100.0)
    warnings = [record for record in caplog.records if record.levelno == logging.WARNING]
    assert len(warnings) == 1


@pytest.mark.parametrize(
    "failure",
    [
        RuntimeError("unexpected store defect"),
        AppError(code=ErrorCode.validation_error, message="bad query", status_code=422),
    ],
    ids=["runtime", "non-storage-app-error"],
)
async def test_any_other_reconciliation_failure_propagates(
    store: _FakeStore, failure: BaseException
) -> None:
    store.error = failure

    with pytest.raises(type(failure)):
        await sla.report(_FakeSession(_window_data()), start=START, stop=STOP)


async def test_no_reconciliation_query_when_no_host_is_selected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _forbidden() -> object:
        raise AssertionError("get_influx must not be called for an empty selection")

    monkeypatch.setattr(influx_client, "get_influx", _forbidden)

    result = await sla.report(_FakeSession(_Data()), start=START, stop=STOP)

    assert result.per_host == []
    assert result.incidents == []
    assert result.fleet.host_count == 0
    assert result.fleet.availability_percent == 100.0
    assert result.fleet.mtta_seconds is None


# ------------------------------------------------------------------- host ordering/selection


async def test_hosts_are_reported_in_query_order_and_filtered_when_selected(
    store: _FakeStore,
) -> None:
    data = _Data(hosts=[(HOST_A, "alpha", ENROLLED), (HOST_B, "beta", ENROLLED)])
    whole_fleet_session = _FakeSession(data)

    whole_fleet = await sla.report(whole_fleet_session, start=START, stop=STOP)

    assert [row.host_name for row in whole_fleet.per_host] == ["alpha", "beta"]
    assert "ORDER BY hosts.name ASC, hosts.id ASC" in whole_fleet_session.statements[0]
    assert "hosts.id IN" not in whole_fleet_session.statements[0]

    selected_session = _FakeSession(_Data(hosts=[(HOST_B, "beta", ENROLLED)]))
    selected = await sla.report(selected_session, start=START, stop=STOP, host_ids=[HOST_B])

    assert [row.host_id for row in selected.per_host] == [HOST_B]
    assert "hosts.id IN" in selected_session.statements[0]

    empty_selection = await sla.report(_FakeSession(data), start=START, stop=STOP, host_ids=[])

    assert [row.host_name for row in empty_selection.per_host] == ["alpha", "beta"]


async def test_repeated_host_ids_collapse_to_one_row_and_one_query(store: _FakeStore) -> None:
    data = _Data(hosts=[(HOST_A, "web-1", ENROLLED)])

    result = await sla.report(_FakeSession(data), start=START, stop=STOP, host_ids=[HOST_A, HOST_A])

    assert [row.host_id for row in result.per_host] == [HOST_A]
    assert len(store.queries) == 1


# ----------------------------------------------------------------------------- timeline


@pytest.mark.parametrize(
    ("event_type", "expected_kind", "expected_verb"),
    [
        ("firing", "alert_firing", "fired"),
        ("  FIRING  ", "alert_firing", "fired"),
        ("acknowledged", "alert_acknowledged", "acknowledged"),
        ("ack", "alert_acknowledged", "acknowledged"),
        ("resolved", "alert_resolved", "resolved"),
        ("silenced", "alert_silenced", "silenced"),
        ("silence", "alert_silenced", "silenced"),
        ("pending", "alert_pending", "pending"),
        ("alert_custom", "alert_custom", "custom"),
        ("escalated", "alert_escalated", "escalated"),
        ("", "alert_event", "event"),
        ("   ", "alert_event", "event"),
    ],
)
async def test_alert_event_kinds_and_summaries(
    store: _FakeStore,
    event_type: str,
    expected_kind: str,
    expected_verb: str,
) -> None:
    session = _FakeSession(
        _window_data(
            alert_events=[
                (event_type, START + timedelta(minutes=5), 42, HOST_A, "", "CPU above 90%")
            ]
        )
    )

    rows = await sla.incidents(session, start=START, stop=STOP)

    assert [(row.kind, row.summary) for row in rows] == [
        (expected_kind, f"CPU above 90% {expected_verb} on web-1")
    ]
    row = rows[0]
    assert row.alert_id == 42
    assert row.host_id == HOST_A
    assert row.host_name == row.host == "web-1"
    # No alert value or payload is selected into the timeline at all.
    alert_sql = next(sql for sql in session.statements if "FROM alert_events" in sql)
    assert "alert_events.value" not in alert_sql


async def test_alert_summary_names_the_instance_target_in_parentheses(store: _FakeStore) -> None:
    session = _FakeSession(
        _window_data(
            alert_events=[
                ("firing", START + timedelta(minutes=5), 7, HOST_A, "/var/lib", "Disk above 85%")
            ]
        )
    )

    rows = await sla.incidents(session, start=START, stop=STOP)

    assert rows[0].summary == "Disk above 85% fired on web-1 (/var/lib)"


async def test_host_status_and_deployment_summaries_and_instants(store: _FakeStore) -> None:
    data = _window_data(
        status_events=[
            (HOST_A, "down", START + timedelta(minutes=1), "silence", None),
            (HOST_A, "down", START + timedelta(minutes=2), None, "down"),
            (HOST_A, "up", START + timedelta(minutes=3), "report", "down"),
        ],
        deployments=[
            (
                "deploy",
                HOST_A,
                START + timedelta(minutes=20),
                START + timedelta(minutes=25),
                "web-app",
            ),
            ("rollback", HOST_A, START + timedelta(minutes=30), None, "web-app"),
            ("rollback", HOST_A, START + timedelta(minutes=40), START + timedelta(minutes=42), ""),
            (
                "deploy",
                HOST_A,
                START + timedelta(minutes=50),
                START + timedelta(minutes=51),
                None,
            ),
        ],
    )

    rows = await sla.incidents(_FakeSession(data), start=START, stop=STOP)

    assert [(row.kind, row.summary) for row in rows] == [
        ("host_down", "web-1 went down (silence)"),
        ("host_down", "web-1 went down"),
        ("host_up", "web-1 came back up"),
        ("deployment_failed", "Deployment of web-app failed on web-1"),
        ("deployment_failed", "Rollback of web-app failed on web-1"),
        ("deployment_failed", "Rollback failed on web-1"),
        ("deployment_failed", "Deployment failed on web-1"),
    ]
    # A finished deployment is dated by its finish; one that never finished by its start.
    assert rows[3].at == START + timedelta(minutes=25)
    assert rows[4].at == START + timedelta(minutes=30)
    assert all(row.alert_id is None for row in rows)
    assert all(row.host_id == HOST_A and row.host_name == "web-1" for row in rows)


async def test_an_up_interval_that_is_not_a_recovery_is_not_a_host_up(
    store: _FakeStore,
) -> None:
    """The first up interval after enrolment is not a recovery: it stays out of the timeline.

    The rule is :func:`app.services.uptime.status_transitions`'s, which the timeline shares
    with the incident endpoint; a host whose preceding interval is not ``down`` was not
    recovering.
    """
    data = _window_data(
        status_events=[
            (HOST_A, "up", START + timedelta(minutes=1), "report", None),
            (HOST_A, "down", START + timedelta(minutes=10), "silence", "up"),
            (HOST_A, "up", START + timedelta(minutes=20), "report", "down"),
        ]
    )

    rows = await sla.incidents(_FakeSession(data), start=START, stop=STOP)

    assert [(row.kind, row.summary) for row in rows] == [
        ("host_down", "web-1 went down (silence)"),
        ("host_up", "web-1 came back up"),
    ]


async def test_timeline_is_ascending_with_a_deterministic_tiebreak(store: _FakeStore) -> None:
    moment = START + timedelta(minutes=10)
    data = _window_data(
        status_events=[(HOST_A, "up", moment, None, "down")],
        alert_events=[
            ("firing", moment, 5, HOST_A, "", "CPU above 90%"),
            ("firing", moment, 2, HOST_A, "", "CPU above 90%"),
        ],
        deployments=[
            (
                "deploy",
                HOST_A,
                START + timedelta(minutes=1),
                START + timedelta(minutes=2),
                "web-app",
            )
        ],
    )

    rows = await sla.incidents(_FakeSession(data), start=START, stop=STOP)

    assert [(row.at, row.kind, row.alert_id) for row in rows] == [
        (START + timedelta(minutes=2), "deployment_failed", None),
        (moment, "alert_firing", 2),
        (moment, "alert_firing", 5),
        (moment, "host_up", None),
    ]

    shuffled = _window_data(
        status_events=list(reversed(data.status_events)),
        alert_events=list(reversed(data.alert_events)),
        deployments=list(reversed(data.deployments)),
    )
    assert await sla.incidents(_FakeSession(shuffled), start=START, stop=STOP) == rows


def test_incident_sort_key_orders_none_alert_id_last() -> None:
    without_alert = IncidentRead(
        at=START, kind="alert_firing", host_id=HOST_A, host_name="web-1", summary="same"
    )
    with_alert = IncidentRead(
        at=START,
        kind="alert_firing",
        host_id=HOST_A,
        host_name="web-1",
        summary="same",
        alert_id=3,
    )

    assert sorted([without_alert, with_alert], key=sla._incident_sort_key) == [
        with_alert,
        without_alert,
    ]


async def test_each_timeline_source_is_bounded_in_sql(store: _FakeStore) -> None:
    """Every timeline source orders and limits its rows in SQL before the merge.

    Without the SQL bound a 400-day window loads the whole retained history, builds one
    ``IncidentRead`` per row and only then keeps the newest ``MAX_INCIDENTS``. Each source
    is bounded to the newest ``MAX_INCIDENTS`` instead — by ``ORDER BY ... LIMIT`` for the
    alert events and the failed deployments, and by an index-backed correlated lookup for
    the boundary rows, which no longer computes ``lag()`` over the host's whole history.
    """

    class _StatementSession(_FakeSession):
        """A fake session that keeps each statement object beside its SQL text."""

        def __init__(self, data: _Data) -> None:
            super().__init__(data)
            self.issued: list[Any] = []

        async def execute(self, statement: Any) -> _FakeResult:
            self.issued.append(statement)
            return await super().execute(statement)

    session = _StatementSession(_window_data())
    await sla.incidents(session, start=START, stop=STOP)

    def _literal_sql(fragment: str) -> str:
        statement = next(stmt for stmt in session.issued if fragment in str(stmt))
        compiled = statement.compile(
            dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
        )
        return " ".join(str(compiled).split())

    alert_sql = _literal_sql("FROM alert_events")
    assert (
        "ORDER BY alert_events.created_at DESC, alert_events.id DESC "
        f"LIMIT {sla.MAX_INCIDENTS}" in alert_sql
    )

    deployment_sql = _literal_sql("FROM deployments")
    assert (
        "ORDER BY coalesce(deployments.finished_at, deployments.started_at) DESC, "
        f"deployments.id DESC LIMIT {sla.MAX_INCIDENTS}" in deployment_sql
    )

    boundary_sql = _literal_sql("FROM host_status_events")
    assert "lag(" not in boundary_sql
    assert re.search(
        r"\(host_status_events_\d+\.started_at, host_status_events_\d+\.id\) "
        r"< \(host_status_events\.started_at, host_status_events\.id\)",
        boundary_sql,
    )
    assert boundary_sql.endswith(f"LIMIT {sla.MAX_INCIDENTS}")


async def test_the_boundary_source_is_bounded_to_the_newest_incidents(
    store: _FakeStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The boundary read is given ``limit=MAX_INCIDENTS``, not only the merge's cut."""
    seen: list[dict[str, Any]] = []

    async def _spy(session: Any, start: datetime, stop: datetime, **kwargs: Any) -> list[Any]:
        seen.append({"start": start, "stop": stop, **kwargs})
        return []

    monkeypatch.setattr(sla, "status_transitions", _spy)

    await sla.incidents(_FakeSession(_window_data()), start=START, stop=STOP)

    assert seen == [
        {"start": START, "stop": STOP, "host_ids": [HOST_A], "limit": sla.MAX_INCIDENTS}
    ]


# --------------------------------------------------------------------------- public API


async def test_incidents_returns_the_same_timeline_the_report_carries(store: _FakeStore) -> None:
    data = _window_data(
        status_events=[(HOST_A, "down", START + timedelta(minutes=1), "silence", None)],
        alert_events=[("firing", START + timedelta(minutes=2), 4, HOST_A, "", "CPU above 90%")],
        deployments=[
            (
                "deploy",
                HOST_A,
                START + timedelta(minutes=3),
                START + timedelta(minutes=4),
                "web-app",
            )
        ],
    )

    report = await sla.report(_FakeSession(data), start=START, stop=STOP)
    timeline = await sla.incidents(_FakeSession(data), start=START, stop=STOP)
    unfiltered = await sla.incidents(_FakeSession(data), start=START, stop=STOP, host_ids=[])

    assert timeline == report.incidents
    assert unfiltered == timeline
    assert [row.kind for row in timeline] == ["host_down", "alert_firing", "deployment_failed"]


async def test_incidents_refuses_the_same_bad_requests_as_the_report(store: _FakeStore) -> None:
    data = _Data(hosts=[(HOST_A, "web-1", ENROLLED)])

    with pytest.raises(AppError) as inverted:
        await sla.incidents(_FakeSession(data), start=STOP, stop=START)
    assert _error(inverted).code is ErrorCode.invalid_range

    with pytest.raises(AppError) as wide:
        await sla.incidents(_FakeSession(data), start=STOP - timedelta(days=401), stop=STOP)
    assert _error(wide).code is ErrorCode.invalid_range
    assert _error(wide).details == {"max_days": 180}

    with pytest.raises(AppError) as malformed:
        await sla.incidents(_FakeSession(data), start=START, stop=STOP, host_ids=["nope"])
    assert _error(malformed).code is ErrorCode.invalid_host_id

    with pytest.raises(AppError) as unknown:
        await sla.incidents(_FakeSession(data), start=START, stop=STOP, host_ids=[UNKNOWN_A])
    assert _error(unknown).code is ErrorCode.not_found

    assert await sla.incidents(_FakeSession(_Data()), start=START, stop=STOP) == []


async def test_report_serialises_the_window_under_from_and_to(store: _FakeStore) -> None:
    data = _window_data(intervals=[(HOST_A, "up", START, STOP)])

    result = await sla.report(_FakeSession(data), start=START, stop=STOP, target=99.5)

    body = result.model_dump(mode="json", by_alias=True)
    assert set(body) == {"per_host", "fleet", "incidents", "window", "target"}
    assert set(body["window"]) == {"from", "to"}
    assert datetime.fromisoformat(body["window"]["from"]) == START
    assert datetime.fromisoformat(body["window"]["to"]) == STOP
    assert body["target"] == 99.5
    assert math.isclose(body["fleet"]["availability_percent"], 100.0)


async def test_a_report_wider_than_the_incident_ceiling_keeps_its_figures_and_shortens_its_timeline(
    store: _FakeStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A 400-day report keeps full-window figures and windows its timeline to the newest 180 days.

    ``host_status_events``, ``alert_instances`` and ``alert_events`` are retained 400 days, so
    the per-host availability and incident counts still cover the whole window; the timeline's
    failed-deployment source is retained 180 days (plan 0.4.4), so the timeline's three reads
    are bounded to ``[end - 180 days, end)``.
    """
    start = STOP - timedelta(days=400)
    timeline_begin = STOP - sla.INCIDENT_WINDOW_MAX
    data = _Data(
        hosts=[(HOST_A, "web-1", start - timedelta(days=30))],
        # An up interval over the window's first 220 days: windowed to the newest 180 days it
        # would contribute nothing and the host would read a 180-day total instead.
        intervals=[(HOST_A, "up", start, start + timedelta(days=220))],
        # An open instance from ten days in: counted, its downtime measured over all 390 days.
        instances=[(HOST_A, start + timedelta(days=10), None, None)],
    )
    seen: list[dict[str, Any]] = []

    async def _spy(session: Any, begin: datetime, end: datetime, **kwargs: Any) -> list[Any]:
        seen.append({"begin": begin, "end": end, **kwargs})
        return []

    monkeypatch.setattr(sla, "status_transitions", _spy)

    class _StatementSession(_FakeSession):
        """A fake session that keeps each statement object beside its SQL text."""

        def __init__(self, data: _Data) -> None:
            super().__init__(data)
            self.issued: list[Any] = []

        async def execute(self, statement: Any) -> _FakeResult:
            self.issued.append(statement)
            return await super().execute(statement)

    session = _StatementSession(data)
    result = await sla.report(session, start=start, stop=STOP)

    row = result.per_host[0]
    assert row.total_seconds == pytest.approx(400 * 86_400.0)
    assert row.available_seconds == pytest.approx(220 * 86_400.0)
    assert row.downtime_seconds == pytest.approx(180 * 86_400.0)
    assert row.incident_count == 1
    assert row.incident_downtime_seconds == pytest.approx(390 * 86_400.0)

    assert seen == [
        {
            "begin": timeline_begin,
            "end": STOP,
            "host_ids": [HOST_A],
            "limit": sla.MAX_INCIDENTS,
        }
    ]

    def _datetime_params(fragment: str) -> list[datetime]:
        # The report issues the incident-count statement before the timeline, and its
        # firing-event subquery reads ``alert_events`` too, so the timeline's own read is
        # the last statement carrying the fragment.
        statement = [stmt for stmt in session.issued if fragment in str(stmt)][-1]
        compiled = statement.compile(dialect=postgresql.dialect())
        return sorted(value for value in compiled.params.values() if isinstance(value, datetime))

    assert _datetime_params("FROM alert_events") == [timeline_begin, STOP]
    assert _datetime_params("FROM deployments") == [timeline_begin, STOP]


# -------------------------------------------------------------------------- pure helpers


def test_overlap_seconds_clips_the_window_to_enrolment_and_now() -> None:
    assert sla.overlap_seconds(START, STOP, host_registered_at=ENROLLED, now=STOP) == 3600.0
    assert (
        sla.overlap_seconds(START, STOP, host_registered_at=START + timedelta(minutes=15), now=STOP)
        == 2700.0
    )
    assert (
        sla.overlap_seconds(START, STOP, host_registered_at=STOP + timedelta(days=1), now=STOP)
        == 0.0
    )
    assert sla.overlap_seconds(START, STOP, host_registered_at=ENROLLED, now=START) == 0.0
    # A naive instant is UTC, the rule every timestamp in this module follows.
    assert (
        sla.overlap_seconds(
            _naive(START), _naive(STOP), host_registered_at=_naive(ENROLLED), now=_naive(STOP)
        )
        == 3600.0
    )


@pytest.mark.parametrize(
    ("available", "total", "expected"),
    [
        (0.0, 0.0, 100.0),
        (0.0, -5.0, 100.0),
        (0.0, 3600.0, 0.0),
        (3600.0, 3600.0, 100.0),
        (3480.0, 3600.0, 96.6667),
        (3900.0, 6600.0, 59.0909),
    ],
    ids=[
        "no-width",
        "negative-width",
        "never-available",
        "fully-available",
        "two-minutes",
        "mixed",
    ],
)
def test_availability_percent_rounds_to_four_decimals(
    available: float, total: float, expected: float
) -> None:
    assert sla.availability_percent(available, total) == expected


@pytest.mark.parametrize(
    ("values", "expected"),
    [
        ((), None),
        ((0.0,), 0.0),
        ((900.0, 1200.0, 0.0), 700.0),
        ((100.0, 300.0, 600.0), 333.0),
    ],
    ids=["empty", "instant", "exact-mean", "fractional-rounded"],
)
def test_mean_seconds_rounds_to_whole_seconds_and_none_is_not_zero(
    values: tuple[float, ...], expected: float | None
) -> None:
    assert sla.mean_seconds(values) == expected


async def test_two_reports_of_the_same_window_serialise_identically(store: _FakeStore) -> None:
    """Same rows and same injected clock, byte for byte the same report."""
    now = START + timedelta(minutes=45)
    first = await sla.report(
        _FakeSession(_full_availability_data()), start=START, stop=STOP, now=now
    )
    second = await sla.report(
        _FakeSession(_full_availability_data()), start=START, stop=STOP, now=now
    )

    assert first.model_dump_json() == second.model_dump_json()
