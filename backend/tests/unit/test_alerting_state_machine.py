"""Unit tests for the alert state machine and the breach window of ``app.services.alerting``.

Plan 0.14.2 holds the alert state machine and the breach window at 100 % branch coverage,
because a defect in either is a paging problem: a breach that fires a sample early wakes
somebody for a blip, and a transition that leaves no record makes the incident timeline
lie. This module is that gate. It drives every function of the service through a fake
``AsyncSession`` with a fixed clock, so nothing here needs PostgreSQL, a network or the
wall clock, and the run below shows the whole module covered::

    pytest tests/unit/test_alerting_state_machine.py \
        --cov=app.services.alerting --cov-branch --cov-fail-under=100

Plan 0.4.6 is the requirement each section pins:

* **time** — every instant a call acts on is the one its caller supplies.
* **comparisons and the breach window** — ``consecutive_breaches`` consecutive breaching
  evaluations before a rule fires, equality never a breach, an unobserved target never
  a breach.
* **observations and override resolution** — the four request rules, the ``tmpfs``
  exclusion, and the per-host override that replaces only the members it sets.
* **transitions** — the single writer of ``alert_instances.state``: the legal moves, the
  idempotent acknowledgement, and the ``alert_events`` row every transition writes.
* **evaluation** — one report against every rule, the pending → firing → acknowledged →
  resolved machine, and the notification the firing and the resolution hand over.
* **sweep** — the 15-second safety net: re-judging stored values without counting a
  breach, skipping silent and in-flight hosts, and committing each batch.
* **the synthetic host_down alert** — the system-owned ``host.alive`` rule: created on first
  use, opened once per outage at the backdated threshold instant, resolved with the
  resolution announced only when a firing was, and skipped by both the metric evaluation
  and the sweep, which leaves the liveness worker as the rule's only writer.
* **operator actions** — acknowledge, resolve and silence with their error contract.
* **rule CRUD and alert reads** — the rule, override and alert reads the routers call,
  with the wire shapes they return.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone, tzinfo
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import ValidationError
from sqlalchemy.dialects import postgresql

from app.db.models import (
    AlertEvent,
    AlertInstance,
    AlertRule,
    AlertRuleOverride,
    AlertRuleState,
    Host,
)
from app.schemas.agent import (
    AgentReport,
    CpuMetrics,
    DiskMetrics,
    InventoryBlock,
    MemMetrics,
    MetricsBlock,
    ProcessInfo,
    SystemdUnit,
)
from app.schemas.alerts import (
    AlertInstanceRead,
    AlertRuleCreate,
    AlertRuleOverridePut,
    AlertRuleUpdate,
    ChannelConfig,
)
from app.schemas.common import AppError, ErrorCode
from app.services import alerting, notifications, realtime
from app.services.alerting import (
    ACKNOWLEDGED,
    EVENT_ACKNOWLEDGED,
    EVENT_FIRING,
    EVENT_RESOLVED,
    EVENT_SILENCED,
    FIRING,
    PENDING,
    RESOLVED,
    Transition,
    effective_rule,
)

HOST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7F"
OTHER_HOST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7G"
NOW = datetime(2026, 5, 4, 10, 15, 0, tzinfo=UTC)
RULE_ID = 3
INSTANCE_ID = 7
ACTOR_ID = 41
UNKNOWN_ID = 987_654
RECIPIENTS = ChannelConfig(recipients=["ops@example.com"])


# ------------------------------------------------------------------------------- fakes


class _Scalars:
    """The ``.scalars()`` view of a result: the one column a statement selected."""

    def __init__(self, rows: Sequence[Any]) -> None:
        self._rows = list(rows)

    def all(self) -> list[Any]:
        return list(self._rows)

    def first(self) -> Any:
        return self._rows[0] if self._rows else None

    def one(self) -> Any:
        # ``one()`` is what the override upsert reads back: a statement that must
        # return exactly the row it wrote.
        if len(self._rows) != 1:
            raise AssertionError(f"expected exactly one row, found {len(self._rows)}")
        return self._rows[0]


class _Result:
    """The slice of SQLAlchemy's ``Result`` the service reads off a statement."""

    def __init__(self, rows: Sequence[Any] = ()) -> None:
        self._rows = list(rows)

    def scalars(self) -> _Scalars:
        return _Scalars(self._rows)

    def first(self) -> Any:
        return self._rows[0] if self._rows else None

    def all(self) -> list[Any]:
        return list(self._rows)


def _rows(*rows: Any) -> _Result:
    """A statement answer carrying ``rows``."""
    return _Result(rows)


def _sql(statement: Any) -> str:
    """Render a statement with its binds inlined, so a test can read what was asked."""
    compiled = statement.compile(
        dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
    )
    return " ".join(str(compiled).split())


def _alerting_records(caplog: pytest.LogCaptureFixture, level: int) -> list[logging.LogRecord]:
    """Return the records this module's logger emitted at ``level``, in order."""
    return [
        record
        for record in caplog.records
        if record.name == alerting.__name__ and record.levelno == level
    ]


def _only_alerting_record(caplog: pytest.LogCaptureFixture, level: int) -> logging.LogRecord:
    """Return the single record this module's logger emitted at ``level``."""
    records = _alerting_records(caplog, level)
    assert len(records) == 1
    return records[0]


class _Session:
    """A stand-in for ``AsyncSession`` that answers statements in scripted order.

    It offers exactly the calls the service makes — ``execute``, ``add``, ``flush``,
    ``get`` and ``commit`` — and nothing else, so a call the service is not meant to make
    raises here rather than passing silently. Each ``execute`` pops the next scripted
    answer, so a test reads the whole sequence of statements a function issues out of
    ``statements``; an empty answer that is an exception is raised, which is how a failing
    statement is simulated. ``flush`` stamps the generated id on the rows that get one from
    an ``IDENTITY`` column, because the service reads ``instance.id`` before its next
    statement and ``AlertRuleRead`` needs the rule's id.
    """

    def __init__(self, *answers: Any, objects: Sequence[Any] = ()) -> None:
        self.answers = list(answers)
        self.objects = list(objects)
        self.statements: list[Any] = []
        self.added: list[Any] = []
        self.gets: list[tuple[Any, Any, dict[str, Any]]] = []
        self.flushes = 0
        self.commits = 0
        self._next_id = 1

    @property
    def sqls(self) -> list[str]:
        """Every statement executed, rendered with its binds inlined."""
        return [_sql(statement) for statement in self.statements]

    def added_of(self, kind: type) -> list[Any]:
        """The rows of ``kind`` the service handed to ``add``."""
        return [row for row in self.added if isinstance(row, kind)]

    def add(self, row: Any) -> None:
        self.added.append(row)

    async def execute(self, statement: Any, *, execution_options: Any = None) -> _Result:
        # ``execution_options`` is accepted because the override upsert asks for
        # ``populate_existing``; the scripted answer is the row the service reads back.
        self.statements.append(statement)
        if not self.answers:
            raise AssertionError(f"the test scripted no answer for: {_sql(statement)}")
        answer = self.answers.pop(0)
        if isinstance(answer, BaseException):
            raise answer
        return answer

    async def flush(self) -> None:
        self.flushes += 1
        for row in self.added:
            if isinstance(row, (AlertInstance, AlertRule)) and row.id is None:
                row.id = self._next_id
                self._next_id += 1

    async def commit(self) -> None:
        self.commits += 1

    async def get(self, model: Any, ident: Any, **kwargs: Any) -> Any:
        self.gets.append((model, ident, kwargs))
        for obj in self.objects:
            if type(obj) is not model:
                continue
            if isinstance(ident, dict):
                if all(getattr(obj, key) == value for key, value in ident.items()):
                    return obj
            elif getattr(obj, "id", None) == ident:
                return obj
        return None


@dataclass(frozen=True)
class _Queued:
    """One delivery the engine handed to the notification dispatcher.

    ``flushed`` is the session's flush count at the moment of the call: the
    dispatcher hands a job to its channel queue only once the transaction that
    wrote the delivery rows commits, so a test reads the ordering of the flush and
    the enqueue straight off this number.
    """

    instance: AlertInstance
    rule: Any
    host: Any
    channels: list[str]
    event_type: str
    value: float | None
    now: datetime | None
    flushed: int


class _Outbox:
    """Records ``notifications.enqueue`` calls instead of writing delivery rows."""

    def __init__(self) -> None:
        self.queued: list[_Queued] = []

    async def enqueue(
        self,
        session: Any,
        *,
        instance: AlertInstance,
        rule: Any,
        host: Any,
        channels: Sequence[str],
        event_type: str = "firing",
        value: float | None = None,
        now: datetime | None = None,
    ) -> list[int]:
        self.queued.append(
            _Queued(
                instance=instance,
                rule=rule,
                host=host,
                channels=list(channels),
                event_type=event_type,
                value=value,
                now=now,
                flushed=int(getattr(session, "flushes", 0)),
            )
        )
        return []


@dataclass(frozen=True)
class _Published:
    """One envelope the engine published on the realtime hub."""

    topic: str
    type_: str
    data: dict[str, Any]
    now: datetime | None


@pytest.fixture(autouse=True)
def _cold_alerting() -> Iterator[None]:
    """Start and end every test from a cold in-flight set."""
    alerting.reset_alerting()
    yield
    alerting.reset_alerting()


@pytest.fixture(autouse=True)
def outbox(monkeypatch: pytest.MonkeyPatch) -> _Outbox:
    """Capture the deliveries the engine hands the dispatcher, so nothing is sent."""
    box = _Outbox()
    monkeypatch.setattr(notifications, "enqueue", box.enqueue)
    return box


@pytest.fixture(autouse=True)
def published(monkeypatch: pytest.MonkeyPatch) -> list[_Published]:
    """Capture the envelopes the engine publishes on the ``alerts`` topic."""
    seen: list[_Published] = []

    def _record(
        topic: str, type_: str, data: dict[str, Any], *, now: datetime | None = None
    ) -> int:
        seen.append(_Published(topic=topic, type_=type_, data=dict(data), now=now))
        return 0

    monkeypatch.setattr(realtime, "publish", _record)
    return seen


# ---------------------------------------------------------------------------- builders


def _rule(**overrides: Any) -> AlertRule:
    """An unsaved ``alert_rules`` row carrying the defaults plan 0.4.6 names."""
    values: dict[str, Any] = {
        "id": RULE_ID,
        "name": "High CPU",
        "metric": "cpu.usage_total",
        "comparison": "gt",
        "threshold": 90.0,
        "unit": "%",
        "target": "",
        "consecutive_breaches": 2,
        "severity": "critical",
        "channels": [],
        "channel_config": None,
        "repeat_interval_seconds": 3600,
        "enabled": True,
    }
    values.update(overrides)
    return AlertRule(**values)


def _override(**overrides: Any) -> AlertRuleOverride:
    """An unsaved ``alert_rule_overrides`` row for the test host."""
    values: dict[str, Any] = {
        "rule_id": RULE_ID,
        "host_id": HOST_ID,
        "threshold": None,
        "consecutive_breaches": None,
        "target": None,
        "enabled": None,
    }
    values.update(overrides)
    return AlertRuleOverride(**values)


def _instance(**overrides: Any) -> AlertInstance:
    """An unsaved, open ``alert_instances`` row for the test host and rule."""
    values: dict[str, Any] = {
        "id": INSTANCE_ID,
        "host_id": HOST_ID,
        "rule_id": RULE_ID,
        "target": "",
        "state": FIRING,
        "severity": "critical",
        "started_at": NOW,
    }
    values.update(overrides)
    return AlertInstance(**values)


def _state(**overrides: Any) -> AlertRuleState:
    """An unsaved ``alert_rule_state`` row: nothing open, nothing counted."""
    values: dict[str, Any] = {
        "host_id": HOST_ID,
        "rule_id": RULE_ID,
        "target": "",
        "breach_count": 0,
        "state": RESOLVED,
        "last_value": None,
        "last_evaluated_at": None,
    }
    values.update(overrides)
    return AlertRuleState(**values)


def _host(**overrides: Any) -> Host:
    """An unsaved ``hosts`` row that reported at ``NOW`` on the default 30 s interval."""
    values: dict[str, Any] = {
        "id": HOST_ID,
        "name": "web-1",
        "status": "up",
        "last_report_at": NOW,
        "report_interval_seconds": 30,
        "clock_offset_ms": None,
        "agent_version": "0.1.0",
        "labels": [],
    }
    values.update(overrides)
    return Host(**values)


def _rule_create(**overrides: Any) -> AlertRuleCreate:
    """The create body of the request's CPU > 90 % rule, with ``overrides`` applied."""
    values: dict[str, Any] = {
        "name": "High CPU",
        "metric": "cpu.usage_total",
        "comparison": "gt",
        "threshold": 90.0,
        "unit": "%",
        "consecutive_breaches": 2,
        "severity": "critical",
    }
    values.update(overrides)
    return AlertRuleCreate(**values)


def _disk(
    path: str, used_percent: float, *, fstype: str = "ext4", device: str = "/dev/sda1"
) -> DiskMetrics:
    return DiskMetrics(
        device=device,
        path=path,
        fstype=fstype,
        used_percent=used_percent,
        used_bytes=1_000,
        free_bytes=1_000,
        total_bytes=2_000,
        inodes_free=100,
    )


def _report(
    *,
    usage_idle: float = 50.0,
    used_percent: float = 40.0,
    disks: list[DiskMetrics] | None = None,
    processes: list[ProcessInfo] | None = None,
    units: list[SystemdUnit] | None = None,
    sequence: int = 0,
    cpu_measured: bool = True,
) -> AgentReport:
    """One valid report for the test host, carrying only the families a case needs.

    ``cpu_measured=False`` omits the ``cpu`` family the way an agent does for a
    cycle with nothing to measure: the payload then carries no ``cpu`` object.
    """
    return AgentReport(
        schema_version=1,
        host_id=HOST_ID,
        sequence=sequence,
        collected_at=NOW,
        metrics=MetricsBlock(
            cpu=(
                CpuMetrics(
                    usage_user=10.0,
                    usage_system=5.0,
                    usage_idle=usage_idle,
                    usage_iowait=0.0,
                    usage_steal=0.0,
                )
                if cpu_measured
                else None
            ),
            mem=MemMetrics(
                used_percent=used_percent,
                used_bytes=4_000,
                available_bytes=6_000,
                total_bytes=10_000,
                cached_bytes=1_000,
                swap_used_percent=0.0,
            ),
            disk=disks or [],
        ),
        inventory=InventoryBlock(
            hostname="sim-host-a",
            processes=processes or [],
            units=units or [],
        ),
    )


def _stored(last_value: float | None, breach_count: int) -> SimpleNamespace:
    """One ``(last_value, breach_count)`` row as the two-column reads return it."""
    return SimpleNamespace(last_value=last_value, breach_count=breach_count)


# --------------------------------------------------------------------------------- time


class _NoOffset(tzinfo):
    """A zone object whose offset is unknown — the shape a naive-like datetime carries."""

    def utcoffset(self, dt: datetime | None) -> None:
        return None

    def dst(self, dt: datetime | None) -> None:
        return None

    def tzname(self, dt: datetime | None) -> str:
        return "NO-OFFSET"


class _Clock(datetime):
    """A ``datetime`` whose ``now`` is the suite's fixed instant."""

    @classmethod
    def now(cls, tz: tzinfo | None = None) -> datetime:
        return NOW


def test_as_utc_reads_a_naive_instant_as_utc() -> None:
    naive = datetime(2026, 5, 4, 10, 15, 0)
    assert alerting._as_utc(naive) == NOW
    assert alerting._as_utc(naive).tzinfo is UTC


def test_as_utc_converts_an_aware_instant_to_utc() -> None:
    shifted = datetime(2026, 5, 4, 12, 15, 0, tzinfo=timezone(timedelta(hours=2)))
    assert alerting._as_utc(shifted) == NOW
    assert alerting._as_utc(shifted).tzinfo is UTC


def test_as_utc_reads_a_zone_without_an_offset_as_utc() -> None:
    moment = datetime(2026, 5, 4, 10, 15, 0, tzinfo=_NoOffset())
    assert alerting._as_utc(moment) == NOW
    assert alerting._as_utc(moment).tzinfo is UTC


def test_moment_returns_the_instant_the_caller_supplied() -> None:
    naive = datetime(2026, 5, 4, 10, 15, 0)
    assert alerting._moment(naive) == NOW
    assert alerting._moment(naive).tzinfo is UTC


def test_moment_without_an_instant_reads_the_modules_utc_clock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(alerting, "datetime", _Clock)
    assert alerting._moment(None) == NOW


def test_now_iso_renders_a_realtime_timestamp() -> None:
    assert alerting._now_iso(NOW) == "2026-05-04T10:15:00+00:00"


# -------------------------------------------- comparisons and the breach window


@pytest.mark.parametrize(
    ("comparison", "value", "threshold", "expected"),
    [
        ("gt", 90.1, 90.0, True),
        ("gt", 90.0, 90.0, False),
        ("gt", 89.9, 90.0, False),
        ("gt", None, 90.0, False),
        ("gt", 5.0, None, False),
        ("lt", 9.9, 10.0, True),
        ("lt", 10.0, 10.0, False),
        ("lt", 10.1, 10.0, False),
        ("lt", None, 10.0, False),
        ("lt", 5.0, None, False),
        ("absent", 0.0, None, True),
        ("absent", 1.0, None, False),
        ("absent", None, None, False),
        ("neq", 5.0, 1.0, False),
    ],
)
def test_the_breach_comparison_matrix(
    comparison: str, value: float | None, threshold: float | None, expected: bool
) -> None:
    assert alerting._breaches(comparison, value, threshold) is expected


async def test_a_breach_under_the_window_opens_a_pending_instance_and_sends_nothing(
    outbox: _Outbox, published: list[_Published]
) -> None:
    rule = _rule()
    state = _state()
    session = _Session()
    taken = await alerting._advance(
        session,
        host=_host(),
        rule=rule,
        effective=effective_rule(rule, None),
        target="",
        value=95.0,
        state_row=state,
        instance=None,
        moment=NOW,
        advance=True,
    )
    assert taken == Transition(
        instance_id=1,
        host_id=HOST_ID,
        rule_id=RULE_ID,
        target="",
        from_state=None,
        to_state=PENDING,
        event_type=None,
        value=95.0,
    )
    assert (state.breach_count, state.state, state.last_value, state.last_evaluated_at) == (
        1,
        PENDING,
        95.0,
        NOW,
    )
    opened = session.added_of(AlertInstance)
    assert [(row.state, row.target, row.severity, row.started_at) for row in opened] == [
        (PENDING, "", "critical", NOW)
    ]
    # A pending instance is visible but has not fired: no event row, no delivery.
    assert session.added_of(AlertEvent) == []
    assert outbox.queued == []
    assert [(item.topic, item.type_, item.data) for item in published] == [
        (
            "alerts",
            "alert.state",
            {
                "instance_id": 1,
                "host_id": HOST_ID,
                "rule_id": RULE_ID,
                "state": PENDING,
                "severity": "critical",
            },
        )
    ]
    assert session.flushes == 1


async def test_a_breach_at_the_window_opens_a_firing_instance(
    outbox: _Outbox, published: list[_Published]
) -> None:
    rule = _rule(consecutive_breaches=1)
    state = _state()
    session = _Session()
    taken = await alerting._advance(
        session,
        host=_host(),
        rule=rule,
        effective=effective_rule(rule, None),
        target="",
        value=99.0,
        state_row=state,
        instance=None,
        moment=NOW,
        advance=True,
    )
    assert taken == Transition(1, HOST_ID, RULE_ID, "", None, FIRING, EVENT_FIRING, 99.0)
    opened = session.added_of(AlertInstance)
    assert [(row.state, row.started_at, row.severity) for row in opened] == [
        (FIRING, NOW, "critical")
    ]
    events = session.added_of(AlertEvent)
    assert [
        (event.instance_id, event.event_type, event.value, event.actor, event.created_at)
        for event in events
    ] == [(1, EVENT_FIRING, 99.0, None, NOW)]
    # One flush for the instance's id, one for the event that names it.
    assert session.flushes == 2
    assert (state.breach_count, state.state) == (1, FIRING)
    assert [(item.event_type, item.value, item.now) for item in outbox.queued] == [
        ("firing", 99.0, NOW)
    ]
    assert [item.type_ for item in published] == ["alert.state", "alert.event"]


async def test_the_next_breach_promotes_the_pending_instance_to_firing(
    outbox: _Outbox, published: list[_Published]
) -> None:
    rule = _rule()
    state = _state(breach_count=1, state=PENDING, last_value=95.0, last_evaluated_at=NOW)
    instance = _instance(state=PENDING)
    session = _Session()
    taken = await alerting._advance(
        session,
        host=_host(),
        rule=rule,
        effective=effective_rule(rule, None),
        target="",
        value=97.0,
        state_row=state,
        instance=instance,
        moment=NOW,
        advance=True,
    )
    assert taken == Transition(
        INSTANCE_ID, HOST_ID, RULE_ID, "", PENDING, FIRING, EVENT_FIRING, 97.0
    )
    assert instance.state == FIRING
    assert [
        (event.event_type, event.value, event.actor, event.instance_id)
        for event in session.added_of(AlertEvent)
    ] == [(EVENT_FIRING, 97.0, None, INSTANCE_ID)]
    assert (state.breach_count, state.state, state.last_value) == (2, FIRING, 97.0)
    assert [(item.event_type, item.value) for item in outbox.queued] == [("firing", 97.0)]
    assert [item.type_ for item in published] == ["alert.state", "alert.event"]


async def test_a_repeat_breach_while_firing_reenqueues_and_opens_nothing(
    outbox: _Outbox, published: list[_Published]
) -> None:
    rule = _rule()
    state = _state(breach_count=2, state=FIRING, last_value=95.0, last_evaluated_at=NOW)
    instance = _instance(state=FIRING)
    session = _Session()
    taken = await alerting._advance(
        session,
        host=_host(),
        rule=rule,
        effective=effective_rule(rule, None),
        target="",
        value=96.0,
        state_row=state,
        instance=instance,
        moment=NOW,
        advance=True,
    )
    assert taken is None
    assert session.added == []
    assert session.flushes == 0
    assert (state.breach_count, state.state, state.last_value) == (3, FIRING, 96.0)
    assert [(item.event_type, item.value) for item in outbox.queued] == [("firing", 96.0)]
    assert published == []


async def test_a_breach_on_an_acknowledged_instance_does_not_repage(
    outbox: _Outbox, published: list[_Published]
) -> None:
    rule = _rule()
    state = _state(breach_count=2, state=ACKNOWLEDGED, last_value=95.0, last_evaluated_at=NOW)
    instance = _instance(state=ACKNOWLEDGED)
    session = _Session()
    taken = await alerting._advance(
        session,
        host=_host(),
        rule=rule,
        effective=effective_rule(rule, None),
        target="",
        value=96.0,
        state_row=state,
        instance=instance,
        moment=NOW,
        advance=True,
    )
    assert taken is None
    assert (state.breach_count, state.state, state.last_value) == (3, ACKNOWLEDGED, 96.0)
    assert session.added == []
    assert outbox.queued == []
    assert published == []


async def test_a_breach_that_is_still_under_the_window_leaves_the_pending_instance_alone(
    outbox: _Outbox, published: list[_Published]
) -> None:
    rule = _rule(consecutive_breaches=3)
    state = _state(breach_count=1, state=PENDING, last_value=95.0, last_evaluated_at=NOW)
    instance = _instance(state=PENDING)
    session = _Session()
    taken = await alerting._advance(
        session,
        host=_host(),
        rule=rule,
        effective=effective_rule(rule, None),
        target="",
        value=96.0,
        state_row=state,
        instance=instance,
        moment=NOW,
        advance=True,
    )
    assert taken is None
    assert instance.state == PENDING
    assert (state.breach_count, state.state, state.last_value) == (2, PENDING, 96.0)
    assert session.added == []
    assert outbox.queued == []
    assert published == []


async def test_the_sweep_judges_a_stored_breach_without_counting_another(
    outbox: _Outbox,
) -> None:
    rule = _rule()
    state = _state(breach_count=1, state=PENDING, last_value=95.0, last_evaluated_at=NOW)
    instance = _instance(state=PENDING)
    session = _Session()
    taken = await alerting._advance(
        session,
        host=_host(),
        rule=rule,
        effective=effective_rule(rule, None),
        target="",
        value=95.0,
        state_row=state,
        instance=instance,
        moment=NOW,
        advance=False,
    )
    assert taken is None
    assert instance.state == PENDING
    assert (state.breach_count, state.state) == (1, PENDING)
    assert outbox.queued == []


async def test_the_sweep_promotes_a_stored_breach_that_already_met_the_window(
    outbox: _Outbox,
) -> None:
    rule = _rule()
    state = _state(breach_count=2, state=PENDING, last_value=95.0, last_evaluated_at=NOW)
    instance = _instance(state=PENDING)
    session = _Session()
    taken = await alerting._advance(
        session,
        host=_host(),
        rule=rule,
        effective=effective_rule(rule, None),
        target="",
        value=95.0,
        state_row=state,
        instance=instance,
        moment=NOW,
        advance=False,
    )
    assert taken == Transition(
        INSTANCE_ID, HOST_ID, RULE_ID, "", PENDING, FIRING, EVENT_FIRING, 95.0
    )
    assert instance.state == FIRING
    assert [(item.event_type, item.value) for item in outbox.queued] == [("firing", 95.0)]


@pytest.mark.parametrize(
    ("previous", "notified"),
    [(PENDING, False), (FIRING, True), (ACKNOWLEDGED, True)],
)
async def test_a_recovery_resolves_the_instance_and_announces_only_what_was_announced(
    previous: str, notified: bool, outbox: _Outbox, published: list[_Published]
) -> None:
    rule = _rule()
    state = _state(breach_count=2, state=previous, last_value=95.0, last_evaluated_at=NOW)
    instance = _instance(state=previous)
    session = _Session()
    taken = await alerting._advance(
        session,
        host=_host(),
        rule=rule,
        effective=effective_rule(rule, None),
        target="",
        value=40.0,
        state_row=state,
        instance=instance,
        moment=NOW,
        advance=True,
    )
    assert taken == Transition(
        INSTANCE_ID, HOST_ID, RULE_ID, "", previous, RESOLVED, EVENT_RESOLVED, 40.0
    )
    assert (instance.state, instance.resolved_at) == (RESOLVED, NOW)
    assert (state.breach_count, state.state, state.last_value, state.last_evaluated_at) == (
        0,
        RESOLVED,
        40.0,
        NOW,
    )
    assert [event.event_type for event in session.added_of(AlertEvent)] == [EVENT_RESOLVED]
    expected = [("resolved", 40.0)] if notified else []
    assert [(item.event_type, item.value) for item in outbox.queued] == expected
    assert [item.type_ for item in published] == ["alert.state", "alert.event"]


async def test_an_unobserved_target_clears_the_state_row_without_an_instance(
    outbox: _Outbox, published: list[_Published]
) -> None:
    rule = _rule()
    state = _state(breach_count=2, state=FIRING, last_value=95.0, last_evaluated_at=NOW)
    session = _Session()
    taken = await alerting._advance(
        session,
        host=_host(),
        rule=rule,
        effective=effective_rule(rule, None),
        target="",
        value=None,
        state_row=state,
        instance=None,
        moment=NOW,
        advance=True,
    )
    assert taken is None
    assert (state.breach_count, state.state, state.last_value, state.last_evaluated_at) == (
        0,
        RESOLVED,
        None,
        NOW,
    )
    assert session.added == []
    assert session.flushes == 0
    assert outbox.queued == []
    assert published == []


# ------------------------------------------- observations and override resolution


@pytest.mark.parametrize(
    ("metric", "target", "report", "expected"),
    [
        ("cpu.usage_total", "", _report(usage_idle=12.5), {"": 87.5}),
        ("mem.used_percent", "", _report(used_percent=96.5), {"": 96.5}),
        (
            "disk.used_percent",
            "",
            _report(
                disks=[
                    _disk("/data", 40.0),
                    _disk("/data", 70.0),
                    _disk("/data", 55.0),
                    _disk("/boot", 55.0, fstype="vfat", device="/dev/sda2"),
                    _disk("/run", 99.0, fstype="tmpfs", device="tmpfs"),
                    _disk("/mnt/ram", 99.0, fstype=" TMPFS ", device="tmpfs"),
                ]
            ),
            {"/data": 70.0, "/boot": 55.0},
        ),
        (
            "process.present",
            "nginx",
            _report(processes=[ProcessInfo(pid=21, name="nginx")]),
            {"nginx": 1.0},
        ),
        (
            "process.present",
            "nginx.service",
            _report(units=[SystemdUnit(name="nginx.service", active_state="active")]),
            {"nginx.service": 1.0},
        ),
        (
            "process.present",
            "redis",
            _report(
                processes=[ProcessInfo(pid=21, name="nginx")],
                units=[SystemdUnit(name="nginx.service", active_state="failed")],
            ),
            {"redis": 0.0},
        ),
        ("process.present", "   ", _report(), {}),
        ("net.recv_bps", "", _report(), {}),
    ],
    ids=[
        "cpu-total-is-one-minus-idle",
        "memory-used-percent",
        "disk-per-path-without-tmpfs",
        "process-by-name",
        "process-by-active-unit",
        "process-absent",
        "blank-target",
        "unknown-metric",
    ],
)
def test_observe_maps_each_request_rule_to_its_observation(
    metric: str, target: str, report: AgentReport, expected: dict[str, float]
) -> None:
    absent = metric == "process.present"
    rule = _rule(
        metric=metric,
        comparison="absent" if absent else "gt",
        threshold=None if absent else 90.0,
        target=target,
    )
    assert alerting._observe(effective_rule(rule, None), report) == expected


def test_observe_without_a_cpu_measurement_is_none() -> None:
    """An unmeasured CPU cycle has no observation at all, never a zero-idle 100 %."""
    rule = _rule(metric="cpu.usage_total")
    assert alerting._observe(effective_rule(rule, None), _report(cpu_measured=False)) is None


def test_disk_observations_without_filesystems_is_empty() -> None:
    assert alerting._disk_observations(_report()) == {}


@pytest.mark.parametrize(
    ("report", "target", "expected"),
    [
        (_report(), "nginx", False),
        (_report(processes=[ProcessInfo(pid=1, name="nginx")]), "nginx", True),
        (
            _report(units=[SystemdUnit(name="nginx.service", active_state="active")]),
            "nginx.service",
            True,
        ),
        (
            _report(units=[SystemdUnit(name="nginx.service", active_state="inactive")]),
            "nginx.service",
            False,
        ),
        (
            _report(units=[SystemdUnit(name="nginx.service", active_state="failed")]),
            "nginx.service",
            False,
        ),
        (
            _report(units=[SystemdUnit(name="nginx.service", active_state="activating")]),
            "nginx.service",
            False,
        ),
        (
            _report(units=[SystemdUnit(name="redis.service", active_state="active")]),
            "nginx.service",
            False,
        ),
    ],
    ids=[
        "empty-report",
        "process-running",
        "unit-active",
        "unit-inactive",
        "unit-failed",
        "unit-activating",
        "another-unit",
    ],
)
def test_process_present_reads_the_process_table_and_active_units(
    report: AgentReport, target: str, expected: bool
) -> None:
    assert alerting._process_present(report, target) is expected


def test_effective_rule_without_an_override_is_the_rules_own_values() -> None:
    rule = _rule()
    effective = effective_rule(rule, None)
    assert effective.rule is rule
    assert (
        effective.threshold,
        effective.consecutive_breaches,
        effective.target,
        effective.enabled,
    ) == (90.0, 2, "", True)


def test_effective_rule_override_replaces_only_the_members_it_sets() -> None:
    rule = _rule()
    threshold_only = effective_rule(rule, _override(threshold=80.0))
    assert (
        threshold_only.threshold,
        threshold_only.consecutive_breaches,
        threshold_only.target,
        threshold_only.enabled,
    ) == (80.0, 2, "", True)

    count_only = effective_rule(rule, _override(consecutive_breaches=5))
    assert (count_only.threshold, count_only.consecutive_breaches) == (90.0, 5)

    target_only = effective_rule(rule, _override(target="nginx.service"))
    assert (target_only.threshold, target_only.target) == (90.0, "nginx.service")

    assert effective_rule(rule, _override(enabled=False)).enabled is False
    # A NULL column inherits the rule's own value.
    assert effective_rule(rule, _override()).enabled is True


def test_effective_rule_keeps_an_absent_rules_null_threshold() -> None:
    rule = _rule(metric="process.present", comparison="absent", threshold=None, target="nginx")
    effective = effective_rule(rule, _override(target="nginx.service"))
    assert (effective.threshold, effective.target) == (None, "nginx.service")


def test_effective_rule_switches_a_disabled_rule_on_for_one_host() -> None:
    rule = _rule(enabled=False)
    assert effective_rule(rule, None).enabled is False
    assert effective_rule(rule, _override(enabled=True)).enabled is True


def test_override_for_walks_the_overrides_the_rule_carries() -> None:
    other = _override(host_id=OTHER_HOST_ID, threshold=70.0)
    mine = _override(host_id=HOST_ID, threshold=80.0)
    assert alerting._override_for(_rule(), HOST_ID) is None
    assert alerting._override_for(_rule(overrides=[other]), HOST_ID) is None
    assert alerting._override_for(_rule(overrides=[other, mine]), HOST_ID) is mine


def test_group_states_and_instances_index_rows_by_host_rule_and_target() -> None:
    assert alerting._group_states([]) == {}
    assert alerting._group_instances([]) == {}

    cpu_state = _state(target="")
    data_state = _state(target="/data")
    assert alerting._group_states([cpu_state, data_state]) == {
        HOST_ID: {RULE_ID: {"": cpu_state, "/data": data_state}}
    }

    cpu_instance = _instance(id=7)
    data_instance = _instance(id=8, target="/data")
    assert alerting._group_instances([cpu_instance, data_instance]) == {
        HOST_ID: {RULE_ID: {"": cpu_instance, "/data": data_instance}}
    }


async def test_the_row_loads_return_nothing_for_an_empty_host_list() -> None:
    session = _Session()
    assert await alerting._state_rows_for(session, []) == {}
    assert await alerting._open_instances_for(session, []) == {}
    assert session.statements == []


async def test_state_rows_are_loaded_under_a_row_lock_and_grouped_by_target() -> None:
    row = _state()
    session = _Session(_rows(row))
    loaded = await alerting._state_rows_for(session, [HOST_ID])
    assert loaded == {HOST_ID: {RULE_ID: {"": row}}}
    assert f"alert_rule_state.host_id IN ('{HOST_ID}')" in session.sqls[0]
    assert "FOR UPDATE" in session.sqls[0]


async def test_open_instances_are_loaded_under_a_row_lock_and_grouped_by_target() -> None:
    instance = _instance()
    session = _Session(_rows(instance))
    loaded = await alerting._open_instances_for(session, [HOST_ID])
    assert loaded == {HOST_ID: {RULE_ID: {"": instance}}}
    assert "alert_instances.state != 'resolved'" in session.sqls[0]
    assert "FOR UPDATE" in session.sqls[0]


async def test_load_rules_keys_every_rule_by_its_id() -> None:
    cpu_rule = _rule()
    mem_rule = _rule(id=9, name="High Memory", metric="mem.used_percent", threshold=95.0)
    session = _Session(_rows(cpu_rule, mem_rule))
    assert await alerting._load_rules(session, [HOST_ID]) == {RULE_ID: cpu_rule, 9: mem_rule}
    assert "ORDER BY alert_rules.id" in session.sqls[0]


# ------------------------------------------------------------------------- transitions


async def test_transition_records_the_event_and_announces_the_change(
    outbox: _Outbox, published: list[_Published]
) -> None:
    session = _Session()
    instance = _instance(state=PENDING)
    moved = await alerting.transition(session, instance, FIRING, value=95.0, now=NOW)
    assert moved is instance
    assert instance.state == FIRING
    assert [
        (event.instance_id, event.event_type, event.value, event.actor, event.created_at)
        for event in session.added_of(AlertEvent)
    ] == [(INSTANCE_ID, EVENT_FIRING, 95.0, None, NOW)]
    assert session.flushes == 1
    assert session.commits == 0
    assert [(item.topic, item.type_, item.data) for item in published] == [
        (
            "alerts",
            "alert.state",
            {
                "instance_id": INSTANCE_ID,
                "host_id": HOST_ID,
                "rule_id": RULE_ID,
                "state": FIRING,
                "severity": "critical",
            },
        ),
        (
            "alerts",
            "alert.event",
            {
                "instance_id": INSTANCE_ID,
                "host_id": HOST_ID,
                "event_type": EVENT_FIRING,
                "at": NOW.isoformat(),
            },
        ),
    ]
    assert all(item.now == NOW for item in published)
    assert outbox.queued == []


async def test_acknowledging_records_the_actor_and_keeps_the_note_unstored() -> None:
    session = _Session()
    instance = _instance(state=FIRING)
    await alerting.transition(
        session, instance, ACKNOWLEDGED, actor=ACTOR_ID, value=95.0, note="triaged", now=NOW
    )
    assert (instance.state, instance.acknowledged_at, instance.acknowledged_by) == (
        ACKNOWLEDGED,
        NOW,
        ACTOR_ID,
    )
    events = session.added_of(AlertEvent)
    assert [(event.event_type, event.actor, event.value) for event in events] == [
        (EVENT_ACKNOWLEDGED, ACTOR_ID, 95.0)
    ]


async def test_resolving_records_the_resolution_instant() -> None:
    session = _Session()
    instance = _instance(state=ACKNOWLEDGED)
    await alerting.transition(session, instance, RESOLVED, actor=ACTOR_ID, now=NOW)
    assert (instance.state, instance.resolved_at) == (RESOLVED, NOW)
    assert [event.event_type for event in session.added_of(AlertEvent)] == [EVENT_RESOLVED]


async def test_a_second_acknowledgement_is_idempotent(published: list[_Published]) -> None:
    first = NOW - timedelta(minutes=5)
    instance = _instance(state=ACKNOWLEDGED, acknowledged_at=first, acknowledged_by=11)
    session = _Session()
    returned = await alerting.transition(session, instance, ACKNOWLEDGED, actor=ACTOR_ID, now=NOW)
    assert returned is instance
    assert (instance.acknowledged_at, instance.acknowledged_by) == (first, 11)
    assert session.added == []
    assert session.flushes == 0
    assert published == []


@pytest.mark.parametrize("state", [PENDING, FIRING])
async def test_transition_to_the_state_the_instance_already_holds_is_a_no_op(
    state: str, published: list[_Published]
) -> None:
    instance = _instance(state=state)
    session = _Session()
    returned = await alerting.transition(session, instance, state, now=NOW)
    assert returned is instance
    assert instance.state == state
    assert session.added == []
    assert session.flushes == 0
    assert published == []


@pytest.mark.parametrize(
    ("from_state", "to_state", "status", "code", "details"),
    [
        (
            PENDING,
            "unset",
            422,
            ErrorCode.validation_error,
            {"fields": {"state": "unknown alert state"}},
        ),
        (RESOLVED, ACKNOWLEDGED, 409, ErrorCode.conflict, {"alert_id": INSTANCE_ID}),
        (RESOLVED, RESOLVED, 409, ErrorCode.conflict, {"alert_id": INSTANCE_ID}),
        (FIRING, PENDING, 409, ErrorCode.conflict, {"alert_id": INSTANCE_ID}),
        (ACKNOWLEDGED, FIRING, 409, ErrorCode.conflict, {"alert_id": INSTANCE_ID}),
    ],
    ids=[
        "unknown-state",
        "out-of-resolved",
        "resolved-repeat",
        "back-to-pending",
        "acknowledged-to-firing",
    ],
)
async def test_transition_refuses_an_illegal_move(
    from_state: str,
    to_state: str,
    status: int,
    code: ErrorCode,
    details: dict[str, Any],
    published: list[_Published],
) -> None:
    instance = _instance(state=from_state)
    session = _Session()
    with pytest.raises(AppError) as excinfo:
        await alerting.transition(session, instance, to_state, now=NOW)
    assert (excinfo.value.code, excinfo.value.status_code) == (code, status)
    assert excinfo.value.details == details
    assert instance.state == from_state
    assert session.added == []
    assert session.flushes == 0
    assert published == []


async def test_transition_refuses_a_note_over_the_bound() -> None:
    instance = _instance(state=FIRING)
    session = _Session()
    with pytest.raises(AppError) as excinfo:
        await alerting.transition(session, instance, RESOLVED, note="n" * 1_001, now=NOW)
    assert excinfo.value.code == ErrorCode.validation_error
    assert excinfo.value.status_code == 422
    assert excinfo.value.details == {"fields": {"note": "note must be at most 1000 characters"}}
    assert instance.state == FIRING
    assert session.added == []


# -------------------------------------------------------------------------- evaluation


def test_write_state_stamps_only_a_row_whose_judgement_changed() -> None:
    unchanged = _state(breach_count=2, state=FIRING, last_value=95.0, last_evaluated_at=NOW)
    later = NOW + timedelta(seconds=30)
    alerting._write_state(unchanged, breach_count=2, state=FIRING, last_value=95.0, moment=later)
    assert unchanged.last_evaluated_at == NOW

    # A row that was never evaluated is stamped even when the judged values match its
    # defaults, so its first evaluation is recorded.
    fresh = _state()
    alerting._write_state(fresh, breach_count=0, state=RESOLVED, last_value=None, moment=later)
    assert fresh.last_evaluated_at == later

    changed = _state(breach_count=2, state=FIRING, last_value=95.0, last_evaluated_at=NOW)
    alerting._write_state(changed, breach_count=3, state=FIRING, last_value=96.0, moment=later)
    assert (changed.breach_count, changed.last_value, changed.last_evaluated_at) == (
        3,
        96.0,
        later,
    )


async def test_evaluate_report_skips_a_host_whose_evaluation_is_already_in_flight(
    caplog: pytest.LogCaptureFixture,
) -> None:
    alerting._in_flight.add(HOST_ID)
    session = _Session()
    with caplog.at_level(logging.INFO, logger="app.services.alerting"):
        transitions = await alerting.evaluate_report(
            _host(), _report(usage_idle=5.0), session=session, now=NOW
        )
    assert transitions == []
    assert _only_alerting_record(caplog, logging.INFO).host_id == HOST_ID
    assert session.statements == []
    assert alerting._in_flight == {HOST_ID}


async def test_evaluate_report_records_a_first_breach_as_a_pending_instance(
    outbox: _Outbox,
) -> None:
    rule = _rule()
    session = _Session(_rows(rule), _rows(), _rows())
    transitions = await alerting.evaluate_report(
        _host(), _report(usage_idle=5.0), session=session, now=NOW
    )
    assert transitions == [Transition(1, HOST_ID, RULE_ID, "", None, PENDING, None, 95.0)]
    state_row = session.added_of(AlertRuleState)[0]
    assert (state_row.host_id, state_row.rule_id, state_row.target) == (HOST_ID, RULE_ID, "")
    assert (
        state_row.breach_count,
        state_row.state,
        state_row.last_value,
        state_row.last_evaluated_at,
    ) == (1, PENDING, 95.0, NOW)
    assert [(row.state, row.started_at, row.target) for row in session.added_of(AlertInstance)] == [
        (PENDING, NOW, "")
    ]
    assert session.added_of(AlertEvent) == []
    assert outbox.queued == []
    # The instance's own flush for its id, then the evaluation's one batched write.
    assert session.flushes == 2
    assert len(session.statements) == 3
    assert alerting._in_flight == set()


async def test_evaluate_report_promotes_the_pending_instance_on_the_next_breach(
    outbox: _Outbox,
) -> None:
    rule = _rule()
    state = _state(breach_count=1, state=PENDING, last_value=95.0, last_evaluated_at=NOW)
    instance = _instance(state=PENDING)
    session = _Session(_rows(rule), _rows(state), _rows(instance))
    transitions = await alerting.evaluate_report(
        _host(), _report(usage_idle=3.0), session=session, now=NOW
    )
    assert transitions == [
        Transition(INSTANCE_ID, HOST_ID, RULE_ID, "", PENDING, FIRING, EVENT_FIRING, 97.0)
    ]
    assert instance.state == FIRING
    assert session.added_of(AlertRuleState) == []
    assert [(item.event_type, item.value, item.now) for item in outbox.queued] == [
        ("firing", 97.0, NOW)
    ]
    assert [event.event_type for event in session.added_of(AlertEvent)] == [EVENT_FIRING]


async def test_evaluate_report_leaves_the_open_instance_alone_when_the_rule_is_disabled(
    outbox: _Outbox,
) -> None:
    rule = _rule(enabled=False)
    session = _Session(_rows(rule), _rows(), _rows())
    transitions = await alerting.evaluate_report(
        _host(), _report(usage_idle=5.0), session=session, now=NOW
    )
    assert transitions == []
    assert session.added == []
    # Nothing was judged, so nothing was written and no flush ran.
    assert session.flushes == 0
    assert outbox.queued == []


async def test_evaluate_report_runs_a_disabled_rule_the_host_override_switches_on(
    outbox: _Outbox,
) -> None:
    rule = _rule(
        enabled=False,
        overrides=[_override(enabled=True, threshold=80.0, consecutive_breaches=1)],
    )
    session = _Session(_rows(rule), _rows(), _rows())
    transitions = await alerting.evaluate_report(
        _host(), _report(usage_idle=15.0), session=session, now=NOW
    )
    # 85 % breaches the override's 80 % threshold but not the rule's own 90 %.
    assert transitions == [Transition(1, HOST_ID, RULE_ID, "", None, FIRING, EVENT_FIRING, 85.0)]
    assert [(item.event_type, item.value) for item in outbox.queued] == [("firing", 85.0)]


async def test_evaluate_report_skips_a_rule_its_report_has_no_measurement_for(
    outbox: _Outbox,
) -> None:
    """An unmeasured CPU cycle is not judged: nothing counted, nothing opened or resolved."""
    rule = _rule()
    state = _state(breach_count=2, state=FIRING, last_value=95.0, last_evaluated_at=NOW)
    instance = _instance(state=FIRING)
    session = _Session(_rows(rule), _rows(state), _rows(instance))
    transitions = await alerting.evaluate_report(
        _host(), _report(cpu_measured=False), session=session, now=NOW
    )
    assert transitions == []
    assert instance.state == FIRING
    assert (
        state.breach_count,
        state.state,
        state.last_value,
        state.last_evaluated_at,
    ) == (2, FIRING, 95.0, NOW)
    assert session.added == []
    # Nothing was judged, so nothing was written and no flush ran.
    assert session.flushes == 0
    assert outbox.queued == []
    assert alerting._in_flight == set()


async def test_evaluate_report_warns_and_skips_a_process_rule_with_a_blank_target(
    caplog: pytest.LogCaptureFixture,
) -> None:
    rule = _rule(metric="process.present", comparison="absent", threshold=None, target="")
    session = _Session(_rows(rule), _rows(), _rows())
    with caplog.at_level(logging.WARNING, logger="app.services.alerting"):
        transitions = await alerting.evaluate_report(_host(), _report(), session=session, now=NOW)
    assert transitions == []
    assert "process.present rule has a blank target" in caplog.text
    record = _only_alerting_record(caplog, logging.WARNING)
    assert (record.rule_id, record.host_id) == (RULE_ID, HOST_ID)
    assert session.added == []


async def test_evaluate_report_skips_a_rule_that_observes_no_target() -> None:
    rule = _rule(metric="disk.used_percent", threshold=85.0)
    session = _Session(_rows(rule), _rows(), _rows())
    transitions = await alerting.evaluate_report(_host(), _report(), session=session, now=NOW)
    assert transitions == []
    assert session.added == []


async def test_evaluate_report_skips_the_system_owned_host_down_rule() -> None:
    """No report observes ``host.alive``: only ``host_down``/``host_up`` judge that rule."""
    host_down_rule = _host_down_rule(
        id=9, overrides=[_override(rule_id=9, enabled=True, target="nginx.service")]
    )
    rule = _rule()
    session = _Session(_rows(host_down_rule, rule), _rows(), _rows())
    transitions = await alerting.evaluate_report(
        _host(), _report(usage_idle=5.0), session=session, now=NOW
    )
    # The override is never consulted: the skip sits before the override is resolved, so
    # no per-host override can switch a host's outage alert on or off.
    assert transitions == [Transition(1, HOST_ID, RULE_ID, "", None, PENDING, None, 95.0)]
    assert [row.rule_id for row in session.added_of(AlertRuleState)] == [RULE_ID]
    assert [row.rule_id for row in session.added_of(AlertInstance)] == [RULE_ID]


async def test_evaluate_report_judges_the_union_of_observed_stored_and_open_targets(
    outbox: _Outbox,
) -> None:
    rule = _rule(metric="disk.used_percent", threshold=85.0, consecutive_breaches=1)
    stored_only = _state(
        target="/old", breach_count=0, state=RESOLVED, last_value=90.0, last_evaluated_at=NOW
    )
    instance_only = _instance(id=8, target="/gone", state=FIRING)
    session = _Session(_rows(rule), _rows(stored_only), _rows(instance_only))
    transitions = await alerting.evaluate_report(
        _host(), _report(disks=[_disk("/data", 90.0)]), session=session, now=NOW
    )
    assert [(item.target, item.from_state, item.to_state) for item in transitions] == [
        ("/data", None, FIRING),
        ("/gone", FIRING, RESOLVED),
    ]
    # The stored target is not in the report, so its value is unobserved: not a breach,
    # and its state row takes neither an instance nor a count.
    assert (stored_only.breach_count, stored_only.state, stored_only.last_value) == (
        0,
        RESOLVED,
        None,
    )
    assert [row.target for row in session.added_of(AlertRuleState)] == ["/data", "/gone"]
    assert [(item.event_type, item.value) for item in outbox.queued] == [
        ("firing", 90.0),
        ("resolved", None),
    ]


async def test_evaluate_report_releases_its_claim_when_evaluation_fails() -> None:
    session = _Session(RuntimeError("connection lost"))
    with pytest.raises(RuntimeError, match="connection lost"):
        await alerting.evaluate_report(_host(), _report(), session=session, now=NOW)
    assert alerting._in_flight == set()


def test_reset_alerting_clears_the_in_flight_claims() -> None:
    alerting._in_flight.add(HOST_ID)
    alerting.reset_alerting()
    assert alerting._in_flight == set()


# ------------------------------------------------------------------------------- sweep


async def test_sweep_returns_early_when_no_host_holds_rule_state() -> None:
    session = _Session(_rows())
    assert await alerting.sweep(session, now=NOW) == []
    assert session.commits == 0
    assert len(session.statements) == 1
    assert "SELECT DISTINCT alert_rule_state.host_id" in session.sqls[0]


async def test_sweep_skips_a_host_that_never_reported() -> None:
    session = _Session(_rows(_host(last_report_at=None)))
    assert await alerting.sweep(session, now=NOW) == []
    assert session.commits == 0
    assert len(session.statements) == 1


async def test_sweep_skips_a_host_silent_for_more_than_three_report_intervals(
    caplog: pytest.LogCaptureFixture,
) -> None:
    stale = _host(last_report_at=NOW - timedelta(seconds=91))
    session = _Session(_rows(stale))
    with caplog.at_level(logging.DEBUG, logger="app.services.alerting"):
        assert await alerting.sweep(session, now=NOW) == []
    assert "alert sweep skipped host" in caplog.text
    assert "last report is 91 s old" in caplog.text
    assert _only_alerting_record(caplog, logging.DEBUG).host_id == HOST_ID
    assert session.commits == 0
    assert len(session.statements) == 1


async def test_sweep_covers_a_host_silent_for_exactly_three_report_intervals() -> None:
    host = _host(last_report_at=NOW - timedelta(seconds=90))
    rule = _rule()
    state = _state(breach_count=2, state=PENDING, last_value=95.0, last_evaluated_at=NOW)
    instance = _instance(state=PENDING)
    session = _Session(_rows(host), _rows(rule), _rows(state), _rows(instance))
    transitions = await alerting.sweep(session, now=NOW)
    assert transitions == [
        Transition(INSTANCE_ID, HOST_ID, RULE_ID, "", PENDING, FIRING, EVENT_FIRING, 95.0)
    ]
    assert instance.state == FIRING
    assert session.commits == 1
    assert len(session.statements) == 4
    assert alerting._in_flight == set()


async def test_sweep_skips_a_host_whose_evaluation_is_in_flight(
    caplog: pytest.LogCaptureFixture,
) -> None:
    session = _Session(_rows(_host()), _rows(_rule()))
    alerting._in_flight.add(HOST_ID)
    with caplog.at_level(logging.INFO, logger="app.services.alerting"):
        assert await alerting.sweep(session, now=NOW) == []
    assert _only_alerting_record(caplog, logging.INFO).host_id == HOST_ID
    # The rules are loaded before the claim is tried; no state row is read for a host the
    # tick did not claim, and nothing is committed.
    assert len(session.statements) == 2
    assert session.commits == 0
    assert alerting._in_flight == {HOST_ID}


async def test_sweep_commits_each_batch_and_releases_the_claims_of_every_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(alerting, "SWEEP_BATCH_SIZE", 1)
    first = _host()
    second = _host(id=OTHER_HOST_ID, name="web-2")
    rule = _rule()
    promoted = _state(breach_count=2, state=PENDING, last_value=95.0, last_evaluated_at=NOW)
    idle = _state(
        host_id=OTHER_HOST_ID,
        breach_count=0,
        state=RESOLVED,
        last_value=40.0,
        last_evaluated_at=NOW,
    )
    pending = _instance(state=PENDING)
    session = _Session(
        _rows(first, second),
        _rows(rule),
        _rows(promoted),
        _rows(pending),
        _rows(idle),
        _rows(),
    )
    transitions = await alerting.sweep(session, now=NOW)
    assert transitions == [
        Transition(INSTANCE_ID, HOST_ID, RULE_ID, "", PENDING, FIRING, EVENT_FIRING, 95.0)
    ]
    assert session.commits == 2
    assert len(session.statements) == 6
    assert alerting._in_flight == set()


async def test_sweep_judges_only_the_hosts_that_hold_state_rows() -> None:
    first = _host()
    second = _host(id=OTHER_HOST_ID, name="web-2")
    rule = _rule()
    state = _state(breach_count=2, state=PENDING, last_value=95.0, last_evaluated_at=NOW)
    session = _Session(
        _rows(first, second), _rows(rule), _rows(state), _rows(_instance(state=PENDING))
    )
    transitions = await alerting.sweep(session, now=NOW)
    assert [item.host_id for item in transitions] == [HOST_ID]
    assert session.commits == 1


async def test_sweep_ignores_a_state_row_whose_rule_is_gone() -> None:
    session = _Session(_rows(_host()), _rows(), _rows(_state(rule_id=99)), _rows())
    assert await alerting.sweep(session, now=NOW) == []
    assert session.commits == 1


async def test_sweep_leaves_a_disabled_rules_open_instance_alone() -> None:
    rule = _rule(enabled=False)
    state = _state(breach_count=1, state=PENDING, last_value=95.0, last_evaluated_at=NOW)
    session = _Session(_rows(_host()), _rows(rule), _rows(state), _rows(_instance(state=PENDING)))
    assert await alerting.sweep(session, now=NOW) == []
    assert state.breach_count == 1
    assert session.commits == 1


async def test_sweep_warns_and_skips_a_process_rule_with_a_blank_target(
    caplog: pytest.LogCaptureFixture,
) -> None:
    rule = _rule(metric="process.present", comparison="absent", threshold=None, target="")
    state = _state(breach_count=1, state=PENDING, last_value=0.0, last_evaluated_at=NOW)
    session = _Session(_rows(_host()), _rows(rule), _rows(state), _rows())
    with caplog.at_level(logging.WARNING, logger="app.services.alerting"):
        assert await alerting.sweep(session, now=NOW) == []
    assert "process.present rule has a blank target" in caplog.text
    record = _only_alerting_record(caplog, logging.WARNING)
    assert (record.rule_id, record.host_id) == (RULE_ID, HOST_ID)
    assert session.commits == 1


async def test_sweep_opens_a_pending_instance_when_the_stored_value_now_breaches(
    outbox: _Outbox,
) -> None:
    rule = _rule()
    state = _state(breach_count=0, state=RESOLVED, last_value=95.0, last_evaluated_at=NOW)
    session = _Session(_rows(_host()), _rows(rule), _rows(state), _rows())
    transitions = await alerting.sweep(session, now=NOW)
    # The sweep counts no breach of its own: the fresh state row stays at zero and the
    # instance opens pending rather than firing.
    assert transitions == [Transition(1, HOST_ID, RULE_ID, "", None, PENDING, None, 95.0)]
    assert (state.breach_count, state.state) == (0, PENDING)
    assert outbox.queued == []
    assert session.commits == 1


async def test_sweep_releases_its_claims_and_commits_nothing_when_a_batch_fails() -> None:
    session = _Session(_rows(_host()), _rows(_rule()), RuntimeError("connection lost"))
    with pytest.raises(RuntimeError, match="connection lost"):
        await alerting.sweep(session, now=NOW)
    assert alerting._in_flight == set()
    assert session.commits == 0


async def test_sweep_skips_the_system_owned_host_down_rule() -> None:
    """The liveness worker owns ``host.alive`` instances; the sweep only reads the state."""
    state = _state(rule_id=9, breach_count=1, state=PENDING, last_value=None, last_evaluated_at=NOW)
    session = _Session(_rows(_host()), _rows(_host_down_rule(id=9)), _rows(state), _rows())
    assert await alerting.sweep(session, now=NOW) == []
    assert (state.breach_count, state.state, state.last_value) == (1, PENDING, None)
    assert session.added == []
    assert session.flushes == 1
    assert session.commits == 1


# ----------------------------------------------------------- synthetic host_down alert


async def test_get_or_create_host_down_rule_returns_the_stored_system_rule() -> None:
    stored = _host_down_rule()
    session = _Session(_rows(stored))
    found = await alerting.get_or_create_host_down_rule(session)
    assert found is stored
    assert session.added == []
    assert session.flushes == 0
    assert session.commits == 0
    # The rule is found by its liveness metric, the identity no request body may name.
    assert "alert_rules.metric = 'host.alive'" in session.sqls[0]


async def test_get_or_create_host_down_rule_creates_the_rule_with_the_documented_defaults() -> None:
    session = _Session(_rows())
    created = await alerting.get_or_create_host_down_rule(session)
    assert session.added == [created]
    assert session.flushes == 1
    assert session.commits == 0
    assert created.id == 1
    assert (
        created.name,
        created.metric,
        created.comparison,
        created.threshold,
        created.unit,
        created.target,
        created.consecutive_breaches,
        created.severity,
        created.repeat_interval_seconds,
        created.enabled,
    ) == ("Host down", "host.alive", "absent", None, "", "", 1, "critical", 3600, True)
    assert list(created.channels) == ["email", "slack"]
    assert created.channel_config == {"recipients": list(alerting.HOST_DOWN_RECIPIENTS)}


async def test_host_down_opens_a_firing_instance_backdated_to_the_threshold_instant(
    outbox: _Outbox, published: list[_Published]
) -> None:
    opened_at = NOW - timedelta(seconds=90)
    session = _Session(_rows(_host_down_rule()), _rows())
    taken = await alerting.host_down(session, _host(), opened_at=opened_at, now=NOW)
    assert taken == Transition(1, HOST_ID, RULE_ID, "", None, FIRING, EVENT_FIRING, None)
    opener = session.added_of(AlertInstance)
    assert [(row.state, row.target, row.severity, row.started_at) for row in opener] == [
        (FIRING, "", "critical", opened_at)
    ]
    # The incident starts at the backdated threshold instant; the event records when the
    # sweep decided it (plan 0.4.6, 0.10.2 row 9).
    assert [
        (event.instance_id, event.event_type, event.value, event.actor, event.created_at)
        for event in session.added_of(AlertEvent)
    ] == [(1, EVENT_FIRING, None, None, NOW)]
    assert [(item.topic, item.type_) for item in published] == [
        ("alerts", "alert.state"),
        ("alerts", "alert.event"),
    ]
    assert (published[0].data["instance_id"], published[0].data["state"]) == (1, FIRING)
    queued = outbox.queued[0]
    assert (queued.event_type, queued.value, queued.now, queued.flushed) == ("firing", None, NOW, 2)
    assert queued.channels == ["email", "slack"]
    assert (queued.rule.name, queued.rule.metric, queued.rule.target) == (
        alerting.HOST_DOWN_RULE_NAME,
        alerting.HOST_DOWN_METRIC,
        "",
    )
    # The rule lookup, then the open-instance lookup that finds none.
    assert len(session.statements) == 2
    assert "alert_rules.metric = 'host.alive'" in session.sqls[0]
    assert "alert_instances.rule_id = 3" in session.sqls[1]
    assert "alert_instances.state != 'resolved'" in session.sqls[1]
    # One flush for the instance's id and one for its event row, both before the enqueue.
    assert session.flushes == 2
    assert session.commits == 0


async def test_host_down_creates_the_system_rule_when_no_row_exists_yet(outbox: _Outbox) -> None:
    session = _Session(_rows(), _rows())
    taken = await alerting.host_down(session, _host(), opened_at=NOW, now=NOW)
    assert taken == Transition(2, HOST_ID, 1, "", None, FIRING, EVENT_FIRING, None)
    assert [type(row).__name__ for row in session.added] == [
        "AlertRule",
        "AlertInstance",
        "AlertEvent",
    ]
    # The rule is stored first, so the instance names the id the insert generated.
    assert session.added_of(AlertInstance)[0].rule_id == 1
    assert [(item.event_type, item.flushed) for item in outbox.queued] == [("firing", 3)]


async def test_host_down_leaves_an_open_instance_alone(
    outbox: _Outbox, published: list[_Published]
) -> None:
    session = _Session(_rows(_host_down_rule()), _rows(_instance(id=INSTANCE_ID)))
    assert await alerting.host_down(session, _host(), opened_at=NOW, now=NOW) is None
    assert session.added == []
    assert session.flushes == 0
    assert session.commits == 0
    assert outbox.queued == []
    assert published == []


async def test_host_up_resolves_the_open_instance_and_announces_the_resolution(
    outbox: _Outbox, published: list[_Published]
) -> None:
    rule = _host_down_rule()
    instance = _instance()
    session = _Session(_rows(instance), objects=[rule])
    taken = await alerting.host_up(session, _host(), now=NOW)
    assert taken == Transition(
        INSTANCE_ID, HOST_ID, RULE_ID, "", FIRING, RESOLVED, EVENT_RESOLVED, None
    )
    assert (instance.state, instance.resolved_at) == (RESOLVED, NOW)
    assert [
        (event.instance_id, event.event_type, event.value, event.actor, event.created_at)
        for event in session.added_of(AlertEvent)
    ] == [(INSTANCE_ID, EVENT_RESOLVED, None, None, NOW)]
    assert [(item.topic, item.type_) for item in published] == [
        ("alerts", "alert.state"),
        ("alerts", "alert.event"),
    ]
    assert published[0].data["state"] == RESOLVED
    assert session.gets == [(AlertRule, RULE_ID, {})]
    queued = outbox.queued[0]
    assert (queued.event_type, queued.value, queued.now, queued.flushed) == (
        "resolved",
        None,
        NOW,
        1,
    )
    assert queued.channels == ["email", "slack"]
    # One statement under a row lock, then the transition the resolution is announced through.
    assert len(session.statements) == 1
    assert "JOIN alert_rules ON alert_rules.id = alert_instances.rule_id" in session.sqls[0]
    assert "alert_rules.metric = 'host.alive'" in session.sqls[0]
    assert "FOR UPDATE OF alert_instances" in session.sqls[0]
    assert session.commits == 0


async def test_host_up_returns_none_when_the_host_has_no_open_host_down_instance(
    outbox: _Outbox, published: list[_Published]
) -> None:
    session = _Session(_rows())
    assert await alerting.host_up(session, _host(), now=NOW) is None
    assert session.gets == []
    assert session.added == []
    assert session.flushes == 0
    assert outbox.queued == []
    assert published == []


async def test_host_up_closes_a_pending_instance_without_a_resolution_notice(
    outbox: _Outbox,
) -> None:
    instance = _instance(state=PENDING)
    session = _Session(_rows(instance), objects=[_host_down_rule()])
    taken = await alerting.host_up(session, _host(), now=NOW)
    assert taken == Transition(
        INSTANCE_ID, HOST_ID, RULE_ID, "", PENDING, RESOLVED, EVENT_RESOLVED, None
    )
    assert (instance.state, instance.resolved_at) == (RESOLVED, NOW)
    assert [event.event_type for event in session.added_of(AlertEvent)] == [EVENT_RESOLVED]
    # A pending instance never sent a firing, so closing it announces no resolution.
    assert outbox.queued == []


async def test_host_up_skips_the_resolution_notice_when_the_rule_row_is_gone(
    outbox: _Outbox,
) -> None:
    instance = _instance(state=ACKNOWLEDGED)
    session = _Session(_rows(instance), objects=[])
    taken = await alerting.host_up(session, _host(), now=NOW)
    assert taken == Transition(
        INSTANCE_ID, HOST_ID, RULE_ID, "", ACKNOWLEDGED, RESOLVED, EVENT_RESOLVED, None
    )
    assert instance.state == RESOLVED
    assert session.gets == [(AlertRule, RULE_ID, {})]
    assert outbox.queued == []


# ------------------------------------------------------------------- operator actions


@pytest.mark.parametrize(
    ("action", "arguments"),
    [
        ("acknowledge", {}),
        ("resolve", {}),
        ("silence", {"until": NOW + timedelta(hours=1), "reason": "maintenance"}),
    ],
)
async def test_an_operator_action_on_an_unknown_instance_is_a_404(
    action: str, arguments: dict[str, Any]
) -> None:
    session = _Session(_rows())
    with pytest.raises(AppError) as excinfo:
        if action == "acknowledge":
            await alerting.acknowledge(session, UNKNOWN_ID, ACTOR_ID, now=NOW)
        elif action == "resolve":
            await alerting.resolve(session, UNKNOWN_ID, ACTOR_ID, now=NOW)
        else:
            await alerting.silence(
                session,
                UNKNOWN_ID,
                arguments["until"],
                arguments["reason"],
                ACTOR_ID,
                now=NOW,
            )
    assert excinfo.value.code == ErrorCode.not_found
    assert excinfo.value.status_code == 404
    assert excinfo.value.details == {"alert_id": UNKNOWN_ID}
    assert session.added == []


async def test_acknowledge_records_the_actor_and_reports_the_stored_state(
    outbox: _Outbox,
) -> None:
    instance = _instance(state=FIRING)
    stored = _stored(95.0, 2)
    session = _Session(_rows(stored), _rows(stored), objects=[instance])
    read = await alerting.acknowledge(session, INSTANCE_ID, ACTOR_ID, note="triaged", now=NOW)
    assert (read.state, read.acknowledged_by, read.acknowledged_at) == (ACKNOWLEDGED, ACTOR_ID, NOW)
    assert (read.value, read.breach_count) == (95.0, 2)
    assert instance.state == ACKNOWLEDGED
    assert [
        (event.event_type, event.actor, event.value) for event in session.added_of(AlertEvent)
    ] == [(EVENT_ACKNOWLEDGED, ACTOR_ID, 95.0)]
    assert session.gets[0] == (AlertInstance, INSTANCE_ID, {"with_for_update": True})
    assert session.commits == 0
    assert outbox.queued == []


async def test_a_second_acknowledge_keeps_the_first_actor_and_stamp(
    outbox: _Outbox,
) -> None:
    first = NOW - timedelta(minutes=5)
    instance = _instance(state=ACKNOWLEDGED, acknowledged_at=first, acknowledged_by=11)
    stored = _stored(95.0, 2)
    session = _Session(_rows(stored), _rows(stored), objects=[instance])
    read = await alerting.acknowledge(session, INSTANCE_ID, ACTOR_ID, now=NOW)
    assert (read.state, read.acknowledged_at, read.acknowledged_by) == (ACKNOWLEDGED, first, 11)
    assert session.added == []
    assert outbox.queued == []


async def test_acknowledge_without_a_state_row_records_no_value() -> None:
    instance = _instance(state=FIRING)
    session = _Session(_rows(), _rows(), objects=[instance])
    read = await alerting.acknowledge(session, INSTANCE_ID, ACTOR_ID, now=NOW)
    assert (read.state, read.value, read.breach_count) == (ACKNOWLEDGED, None, None)
    assert session.added_of(AlertEvent)[0].value is None


async def test_acknowledge_of_a_resolved_instance_is_a_conflict() -> None:
    instance = _instance(state=RESOLVED)
    session = _Session(_rows(_stored(None, 0)), objects=[instance])
    with pytest.raises(AppError) as excinfo:
        await alerting.acknowledge(session, INSTANCE_ID, ACTOR_ID, now=NOW)
    assert (excinfo.value.code, excinfo.value.status_code) == (ErrorCode.conflict, 409)
    assert excinfo.value.details == {"alert_id": INSTANCE_ID}
    assert instance.state == RESOLVED
    assert session.added == []


async def test_acknowledge_refuses_a_note_over_the_bound_before_reading_anything() -> None:
    session = _Session(objects=[_instance(state=FIRING)])
    with pytest.raises(AppError) as excinfo:
        await alerting.acknowledge(session, INSTANCE_ID, ACTOR_ID, note="n" * 1_001, now=NOW)
    assert excinfo.value.code == ErrorCode.validation_error
    assert excinfo.value.status_code == 422
    assert excinfo.value.details == {"fields": {"note": "note must be at most 1000 characters"}}
    assert session.gets == []
    assert session.statements == []


async def test_resolve_closes_the_instance_and_resets_its_rule_state() -> None:
    instance = _instance(state=FIRING)
    state_row = _state(breach_count=2, state=FIRING, last_value=95.0, last_evaluated_at=NOW)
    key = SimpleNamespace(host_id=HOST_ID, rule_id=RULE_ID, target="")
    session = _Session(_rows(key), _rows(state_row), objects=[instance])
    read = await alerting.resolve(session, INSTANCE_ID, ACTOR_ID, note="fixed", now=NOW)
    assert (read.state, read.resolved_at, read.value, read.breach_count) == (
        RESOLVED,
        NOW,
        None,
        None,
    )
    # The operator closed the incident, so a still-breaching rule has to count a fresh
    # sequence before it can fire again.
    assert (state_row.breach_count, state_row.state, state_row.last_value) == (0, RESOLVED, 95.0)
    assert [
        (event.event_type, event.value, event.actor) for event in session.added_of(AlertEvent)
    ] == [(EVENT_RESOLVED, 95.0, ACTOR_ID)]
    assert session.gets[0] == (AlertInstance, INSTANCE_ID, {"with_for_update": True})
    # The rule state is locked before the instance, which is the lock order evaluation uses.
    assert "alert_rule_state" in session.sqls[1]
    assert "FOR UPDATE" in session.sqls[1]
    assert len(session.statements) == 2
    assert session.commits == 0


async def test_resolve_leaves_an_absent_state_row_absent() -> None:
    instance = _instance(state=PENDING)
    key = SimpleNamespace(host_id=HOST_ID, rule_id=RULE_ID, target="")
    session = _Session(_rows(key), _rows(), objects=[instance])
    read = await alerting.resolve(session, INSTANCE_ID, ACTOR_ID, now=NOW)
    assert read.state == RESOLVED
    assert session.added_of(AlertEvent)[0].value is None
    assert session.added_of(AlertRuleState) == []


async def test_resolve_of_an_unknown_instance_is_a_404_before_any_lock() -> None:
    session = _Session(_rows())
    with pytest.raises(AppError) as excinfo:
        await alerting.resolve(session, UNKNOWN_ID, ACTOR_ID, now=NOW)
    assert excinfo.value.code == ErrorCode.not_found
    assert excinfo.value.details == {"alert_id": UNKNOWN_ID}
    assert len(session.statements) == 1
    assert "FOR UPDATE" not in session.sqls[0]
    assert session.gets == []


async def test_silence_suppresses_delivery_and_keeps_the_state(
    outbox: _Outbox, published: list[_Published]
) -> None:
    instance = _instance(state=FIRING)
    # An offset-carrying instant, so the overlay is stored in UTC.
    until = datetime(2026, 5, 4, 14, 15, 0, tzinfo=timezone(timedelta(hours=2)))
    expected_until = NOW + timedelta(hours=2)
    session = _Session(_rows(_stored(95.0, 2)), objects=[instance])
    read = await alerting.silence(
        session, INSTANCE_ID, until, "maintenance window", ACTOR_ID, now=NOW
    )
    assert instance.state == FIRING
    assert instance.silenced_until == expected_until
    assert instance.silence_reason == "maintenance window"
    assert (read.state, read.silenced_until, read.silence_reason) == (
        FIRING,
        expected_until,
        "maintenance window",
    )
    assert (read.value, read.breach_count) == (95.0, 2)
    assert [
        (event.event_type, event.actor, event.value) for event in session.added_of(AlertEvent)
    ] == [(EVENT_SILENCED, ACTOR_ID, None)]
    assert session.flushes == 1
    assert [item.type_ for item in published] == ["alert.state", "alert.event"]
    assert outbox.queued == []


@pytest.mark.parametrize(
    ("until", "reason", "field"),
    [
        (NOW - timedelta(seconds=1), "too late", "until"),
        (NOW, "not later than now", "until"),
        (NOW + timedelta(hours=1), "   ", "reason"),
        (NOW + timedelta(hours=1), "r" * 501, "reason"),
    ],
    ids=["until-in-the-past", "until-is-now", "blank-reason", "reason-too-long"],
)
async def test_silence_refuses_an_unusable_request(
    until: datetime, reason: str, field: str
) -> None:
    instance = _instance(state=FIRING)
    session = _Session(objects=[instance])
    with pytest.raises(AppError) as excinfo:
        await alerting.silence(session, INSTANCE_ID, until, reason, ACTOR_ID, now=NOW)
    assert excinfo.value.code == ErrorCode.validation_error
    assert excinfo.value.status_code == 422
    assert set(excinfo.value.details["fields"]) == {field}
    assert (instance.silenced_until, instance.silence_reason) == (None, None)
    assert session.added == []


async def test_silence_of_a_resolved_instance_is_a_conflict() -> None:
    instance = _instance(state=RESOLVED)
    session = _Session(objects=[instance])
    with pytest.raises(AppError) as excinfo:
        await alerting.silence(
            session, INSTANCE_ID, NOW + timedelta(hours=1), "maintenance", ACTOR_ID, now=NOW
        )
    assert (excinfo.value.code, excinfo.value.status_code) == (ErrorCode.conflict, 409)
    assert excinfo.value.details == {"alert_id": INSTANCE_ID}
    assert instance.silenced_until is None


async def test_the_stored_state_and_value_are_absent_without_a_state_row() -> None:
    instance = _instance()
    session = _Session(_rows(), _rows())
    assert await alerting._stored_state(session, instance) is None
    assert await alerting._stored_value(session, instance) is None


async def test_instance_read_reports_a_resolved_instance_without_reading_state() -> None:
    instance = _instance(state=RESOLVED, resolved_at=NOW)
    session = _Session()
    read = await alerting._instance_read(session, instance)
    assert (read.state, read.value, read.breach_count, read.resolved_at) == (
        RESOLVED,
        None,
        None,
        NOW,
    )
    assert session.statements == []


async def test_instance_read_fills_the_value_and_count_of_an_open_instance() -> None:
    instance = _instance(state=FIRING)
    session = _Session(_rows(_stored(95.0, 2)))
    read = await alerting._instance_read(session, instance)
    assert (read.value, read.breach_count) == (95.0, 2)


async def test_instance_read_leaves_an_open_instance_without_a_state_row_unset() -> None:
    instance = _instance(state=FIRING)
    session = _Session(_rows())
    read = await alerting._instance_read(session, instance)
    assert (read.value, read.breach_count) == (None, None)


def test_with_stored_state_applies_only_the_members_it_was_given() -> None:
    read = AlertInstanceRead.model_validate(_instance())
    assert alerting._with_stored_state(read, last_value=None, breach_count=None) is read
    with_value = alerting._with_stored_state(read, last_value=95.0, breach_count=None)
    assert (with_value.value, with_value.breach_count) == (95.0, None)
    with_count = alerting._with_stored_state(read, last_value=None, breach_count=2)
    assert (with_count.value, with_count.breach_count) == (None, 2)
    with_both = alerting._with_stored_state(read, last_value=95.0, breach_count=2)
    assert (with_both.value, with_both.breach_count) == (95.0, 2)
    assert (read.value, read.breach_count) == (None, None)


# -------------------------------------------------------------------- rule reads and writes


async def test_list_rules_returns_each_rule_with_its_overrides_ordered_by_host() -> None:
    rule = _rule(
        overrides=[
            _override(host_id=OTHER_HOST_ID, threshold=70.0),
            _override(host_id=HOST_ID, threshold=80.0),
        ]
    )
    session = _Session(_rows(rule))
    listed = await alerting.list_rules(session)
    assert [item.rule.id for item in listed] == [RULE_ID]
    assert [row.host_id for row in listed[0].overrides] == [HOST_ID, OTHER_HOST_ID]
    assert [row.threshold for row in listed[0].overrides] == [80.0, 70.0]
    assert "ORDER BY alert_rules.id" in session.sqls[0]


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        ({}, None),
        ({"channels": ["email"], "channel_config": RECIPIENTS}, RECIPIENTS),
    ],
    ids=["without-a-channel-config", "with-email-recipients"],
)
async def test_create_rule_claims_the_name_and_returns_the_stored_row(
    overrides: dict[str, Any], expected: ChannelConfig | None
) -> None:
    session = _Session(_rows())
    created = await alerting.create_rule(session, _rule_create(**overrides))
    assert created.id == 1
    assert created.channel_config == expected
    assert created.channels == list(overrides.get("channels", []))
    rule = session.added[0]
    assert isinstance(rule, AlertRule)
    assert session.flushes == 1
    assert session.commits == 0
    assert "alert_rules.name = 'High CPU'" in session.sqls[0]
    assert "alert_rules.id !=" not in session.sqls[0]


async def test_create_rule_refuses_a_name_another_rule_holds() -> None:
    session = _Session(_rows((RULE_ID,)))
    with pytest.raises(AppError) as excinfo:
        await alerting.create_rule(session, _rule_create(name="High CPU"))
    assert (excinfo.value.code, excinfo.value.status_code) == (ErrorCode.conflict, 409)
    assert excinfo.value.details == {"name": "High CPU"}
    assert session.added == []
    assert session.flushes == 0


async def test_create_rule_refuses_the_reserved_host_down_name() -> None:
    """The system-owned rule's name stays free for the row ``get_or_create`` creates."""
    session = _Session()
    with pytest.raises(AppError) as excinfo:
        await alerting.create_rule(session, _rule_create(name=alerting.HOST_DOWN_RULE_NAME))
    assert (excinfo.value.code, excinfo.value.status_code) == (ErrorCode.conflict, 409)
    assert excinfo.value.details == {"name": alerting.HOST_DOWN_RULE_NAME}
    # The reserved name is refused before any statement is issued or any row is added.
    assert session.statements == []
    assert session.added == []
    assert session.flushes == 0


async def test_update_rule_of_an_unknown_rule_is_a_404() -> None:
    session = _Session(objects=[])
    with pytest.raises(AppError) as excinfo:
        await alerting.update_rule(session, 424_242, AlertRuleUpdate(threshold=50.0))
    assert excinfo.value.code == ErrorCode.not_found
    assert excinfo.value.status_code == 404
    assert excinfo.value.details == {"rule_id": 424_242}


async def test_update_rule_writes_only_the_members_the_request_supplied() -> None:
    rule = _rule()
    session = _Session(objects=[rule])
    updated = await alerting.update_rule(session, RULE_ID, AlertRuleUpdate(threshold=80.0))
    assert updated.threshold == 80.0
    assert rule.threshold == 80.0
    assert (rule.name, rule.metric, rule.enabled) == ("High CPU", "cpu.usage_total", True)
    assert session.statements == []
    assert session.flushes == 1


async def test_update_rule_renaming_claims_the_new_name_against_the_other_rules() -> None:
    rule = _rule()
    session = _Session(_rows(), objects=[rule])
    updated = await alerting.update_rule(session, RULE_ID, AlertRuleUpdate(name="Edge CPU"))
    assert updated.name == "Edge CPU"
    assert "alert_rules.name = 'Edge CPU' AND alert_rules.id != 3" in session.sqls[0]


async def test_update_rule_refuses_a_name_another_rule_already_holds() -> None:
    rule = _rule()
    session = _Session(_rows((9,)), objects=[rule])
    with pytest.raises(AppError) as excinfo:
        await alerting.update_rule(session, RULE_ID, AlertRuleUpdate(name="High Memory"))
    assert (excinfo.value.code, excinfo.value.status_code) == (ErrorCode.conflict, 409)
    assert excinfo.value.details == {"name": "High Memory"}
    assert rule.name == "High CPU"
    assert session.flushes == 0


async def test_update_rule_refuses_a_patch_that_is_illegal_on_the_stored_rule() -> None:
    rule = _rule()
    session = _Session(objects=[rule])
    with pytest.raises(AppError) as excinfo:
        await alerting.update_rule(session, RULE_ID, AlertRuleUpdate(comparison="absent"))
    assert excinfo.value.code == ErrorCode.validation_error
    assert excinfo.value.status_code == 422
    assert set(excinfo.value.details["fields"]) == {"body"}
    assert "process.present" in excinfo.value.details["fields"]["body"]
    assert rule.comparison == "gt"
    assert session.flushes == 0


async def test_update_rule_with_no_supplied_member_writes_nothing() -> None:
    rule = _rule()
    session = _Session(objects=[rule])
    updated = await alerting.update_rule(session, RULE_ID, AlertRuleUpdate())
    assert updated.threshold == 90.0
    assert session.added == []
    assert session.flushes == 1


async def test_update_rule_writes_the_channels_list_and_the_enabled_flag() -> None:
    rule = _rule()
    session = _Session(objects=[rule])
    updated = await alerting.update_rule(
        session, RULE_ID, AlertRuleUpdate(channels=["slack"], enabled=False)
    )
    assert updated.channels == ["slack"]
    assert updated.enabled is False
    assert rule.channels == ["slack"]
    assert rule.enabled is False


async def test_update_rule_sets_and_clears_the_channel_configuration() -> None:
    stored = _rule(channel_config={"recipients": ["ops@example.com"]})
    session = _Session(objects=[stored])
    cleared = await alerting.update_rule(session, RULE_ID, AlertRuleUpdate(channel_config=None))
    assert cleared.channel_config is None
    assert stored.channel_config is None

    fresh = _rule(channel_config=None)
    session = _Session(objects=[fresh])
    configured = await alerting.update_rule(
        session, RULE_ID, AlertRuleUpdate(channel_config=RECIPIENTS)
    )
    assert configured.channel_config == RECIPIENTS
    assert fresh.channel_config == {"recipients": ["ops@example.com"]}


# ------------------------------------------------------ a rule stored before the text rule


@pytest.mark.parametrize(
    ("stored", "judged"),
    [
        pytest.param("nginx.service", "nginx.service", id="storable-text-unchanged"),
        pytest.param("", "", id="storable-empty-text-unchanged"),
        pytest.param("on call: ops@example.com", "on call: ops@example.com", id="spaces-kept"),
        pytest.param(90.0, 90.0, id="non-string-number-unchanged"),
        pytest.param(None, None, id="non-string-none-unchanged"),
        pytest.param(["email"], ["email"], id="non-string-list-unchanged"),
        pytest.param("ngi\x07nx", "x", id="refused-bell-becomes-a-word"),
        pytest.param("cpu\x7f", "x", id="refused-del-becomes-a-word"),
        pytest.param("a\ud800b", "x", id="refused-lone-surrogate-becomes-a-word"),
        pytest.param("\n", "", id="refused-blank-stays-blank"),
        pytest.param("\t \r", "", id="refused-whitespace-stays-blank"),
        pytest.param("\x1c", "", id="refused-separator-whitespace-stays-blank"),
    ],
)
def test_the_merged_rule_judges_a_refused_stored_text_only_for_its_blankness(
    stored: object, judged: object
) -> None:
    """A stored value's characters are not re-judged; its blankness is.

    The stand-in a refused stored string becomes keeps the one property the cross-field
    checks read: whether an ``absent`` rule's target is blank (plan 0.7.2). Everything else
    — a string the character rule accepts, and every member that is not a string at all —
    reaches the create body as it stands.
    """
    assert alerting._stored_text_stand_in(stored) == judged


async def test_update_rule_accepts_an_edit_on_a_rule_whose_stored_name_is_legacy() -> None:
    """A name saved before the character rule landed does not block a threshold edit.

    The rule keeps the name it was saved with: the patch named only ``threshold``, and
    silently rewriting the operator's stored text would be an edit nobody asked for.
    """
    rule = _rule(name="High\x07 CPU")
    session = _Session(objects=[rule])

    updated = await alerting.update_rule(session, RULE_ID, AlertRuleUpdate(threshold=80.0))

    assert updated.threshold == 80.0
    assert updated.name == "High\x07 CPU"
    assert rule.name == "High\x07 CPU"
    assert session.flushes == 1


async def test_update_rule_accepts_an_edit_on_an_absent_rule_with_a_legacy_target() -> None:
    """A legacy absent-rule target is still a target: the rule stays editable.

    The stand-in the merged validation sees is non-blank, which is all the absent-rule check
    reads, so the patch of the breach count succeeds and the stored target is left alone.
    """
    rule = _rule(
        metric="process.present",
        comparison="absent",
        threshold=None,
        unit="",
        target="ngi\x07nx.service",
    )
    session = _Session(objects=[rule])

    updated = await alerting.update_rule(session, RULE_ID, AlertRuleUpdate(consecutive_breaches=3))

    assert updated.consecutive_breaches == 3
    assert updated.target == "ngi\x07nx.service"
    assert rule.target == "ngi\x07nx.service"
    assert session.flushes == 1


async def test_update_rule_still_refuses_a_violation_behind_a_legacy_stored_name() -> None:
    """The legacy text does not weaken the merged-rule checks the patch itself trips.

    The row itself is a state a create would refuse — the email channel with no recipients —
    so any patch that leaves it in that state is refused 422 with the refused field named,
    and nothing is written.
    """
    rule = _rule(name="High\x07 CPU", channels=["email"], channel_config=None)
    session = _Session(objects=[rule])

    with pytest.raises(AppError) as excinfo:
        await alerting.update_rule(session, RULE_ID, AlertRuleUpdate(severity="warning"))

    assert (excinfo.value.code, excinfo.value.status_code) == (ErrorCode.validation_error, 422)
    assert set(excinfo.value.details["fields"]) == {"body"}
    assert "channel_config.recipients" in excinfo.value.details["fields"]["body"]
    assert rule.severity == "critical"
    assert session.flushes == 0


async def test_update_rule_refuses_an_absent_rule_whose_legacy_target_is_blank() -> None:
    """A target that is nothing but a control character is still a blank target.

    The stand-in keeps the blankness a create body refuses, so an ``absent`` rule stored
    with such a target is refused 422 until the patch supplies a real one.
    """
    rule = _rule(
        metric="process.present", comparison="absent", threshold=None, unit="", target="\x1c"
    )
    session = _Session(objects=[rule])

    with pytest.raises(AppError) as excinfo:
        await alerting.update_rule(session, RULE_ID, AlertRuleUpdate(severity="warning"))

    assert (excinfo.value.code, excinfo.value.status_code) == (ErrorCode.validation_error, 422)
    assert set(excinfo.value.details["fields"]) == {"body"}
    assert "target is required" in excinfo.value.details["fields"]["body"]
    assert rule.severity == "critical"
    assert session.flushes == 0


async def test_update_rule_judges_a_target_the_patch_itself_supplies() -> None:
    """A supplied value is judged as the request sent it, never as a stand-in.

    The rule's stored target carries a control character, but the patch replaces it: the
    merged rule is then judged on the storable value the request supplied, which an
    ``absent`` rule needs to be non-blank.
    """
    rule = _rule(
        metric="process.present",
        comparison="absent",
        threshold=None,
        unit="",
        target="ngi\x07nx.service",
    )
    session = _Session(objects=[rule])

    with pytest.raises(AppError) as excinfo:
        await alerting.update_rule(session, RULE_ID, AlertRuleUpdate(target="   "))

    assert excinfo.value.status_code == 422
    assert set(excinfo.value.details["fields"]) == {"body"}
    assert rule.target == "ngi\x07nx.service"
    assert session.flushes == 0


def _host_down_rule(**overrides: Any) -> AlertRule:
    """The system-owned ``host.alive`` rule as ``get_or_create_host_down_rule`` creates it."""
    values: dict[str, Any] = {
        "name": alerting.HOST_DOWN_RULE_NAME,
        "metric": alerting.HOST_DOWN_METRIC,
        "comparison": "absent",
        "threshold": None,
        "unit": "",
        "target": "",
        "consecutive_breaches": 1,
        "severity": "critical",
        "channels": ["email", "slack"],
        "channel_config": {"recipients": list(alerting.HOST_DOWN_RECIPIENTS)},
        "repeat_interval_seconds": 3600,
        "enabled": True,
    }
    values.update(overrides)
    return _rule(**values)


async def test_update_rule_on_the_system_owned_rule_edits_the_channels_and_recipients() -> None:
    rule = _host_down_rule()
    session = _Session(objects=[rule])
    updated = await alerting.update_rule(
        session, RULE_ID, AlertRuleUpdate(channels=["email"], channel_config=RECIPIENTS)
    )
    assert updated.channels == ["email"]
    assert updated.channel_config == RECIPIENTS
    assert rule.channels == ["email"]
    assert rule.channel_config == {"recipients": ["ops@example.com"]}
    assert (rule.name, rule.metric, rule.target, rule.enabled) == (
        alerting.HOST_DOWN_RULE_NAME,
        alerting.HOST_DOWN_METRIC,
        "",
        True,
    )
    assert session.statements == []
    assert session.flushes == 1


async def test_update_rule_on_the_system_owned_rule_keeps_the_stored_channel_config() -> None:
    rule = _host_down_rule()
    session = _Session(objects=[rule])
    updated = await alerting.update_rule(session, RULE_ID, AlertRuleUpdate(channels=["slack"]))
    assert updated.channels == ["slack"]
    assert updated.channel_config == ChannelConfig(recipients=["ops@fleetview.local"])
    assert rule.channel_config == {"recipients": ["ops@fleetview.local"]}
    assert session.flushes == 1


async def test_update_rule_on_the_system_owned_rule_clears_a_slack_only_channel_config() -> None:
    rule = _host_down_rule(channels=["slack"])
    session = _Session(objects=[rule])
    cleared = await alerting.update_rule(session, RULE_ID, AlertRuleUpdate(channel_config=None))
    assert cleared.channel_config is None
    assert rule.channel_config is None
    assert rule.channels == ["slack"]
    assert session.flushes == 1


async def test_update_rule_on_the_system_owned_rule_with_an_empty_patch_writes_nothing() -> None:
    rule = _host_down_rule(channels=["slack"], channel_config=None)
    session = _Session(objects=[rule])
    updated = await alerting.update_rule(session, RULE_ID, AlertRuleUpdate())
    assert updated.channels == ["slack"]
    assert updated.channel_config is None
    assert (rule.channels, rule.channel_config, rule.enabled) == (["slack"], None, True)
    assert session.added == []
    assert session.flushes == 1


async def test_update_rule_on_the_system_owned_rule_refuses_email_without_recipients() -> None:
    slack_only = _host_down_rule(channels=["slack"], channel_config=None)
    session = _Session(objects=[slack_only])
    with pytest.raises(AppError) as excinfo:
        await alerting.update_rule(session, RULE_ID, AlertRuleUpdate(channels=["email"]))
    assert excinfo.value.code == ErrorCode.validation_error
    assert excinfo.value.status_code == 422
    assert set(excinfo.value.details["fields"]) == {"body"}
    assert "channel_config.recipients" in excinfo.value.details["fields"]["body"]
    assert slack_only.channels == ["slack"]
    assert session.flushes == 0

    # Clearing the recipients of a rule that still uses email is the same refusal: the
    # merged pair is what is judged, never the patch alone.
    stored = _host_down_rule()
    session = _Session(objects=[stored])
    with pytest.raises(AppError) as excinfo:
        await alerting.update_rule(session, RULE_ID, AlertRuleUpdate(channel_config=None))
    assert excinfo.value.code == ErrorCode.validation_error
    assert excinfo.value.status_code == 422
    assert "channel_config.recipients" in excinfo.value.details["fields"]["body"]
    assert stored.channel_config == {"recipients": ["ops@fleetview.local"]}
    assert session.flushes == 0


@pytest.mark.parametrize(
    ("patch", "fields"),
    [
        (AlertRuleUpdate(name="Outage"), {"name"}),
        (AlertRuleUpdate(metric="cpu.usage_total"), {"metric"}),
        (AlertRuleUpdate(comparison="gt"), {"comparison"}),
        (AlertRuleUpdate(threshold=50.0), {"threshold"}),
        (AlertRuleUpdate(unit="%"), {"unit"}),
        (AlertRuleUpdate(target="nginx.service"), {"target"}),
        (AlertRuleUpdate(consecutive_breaches=3), {"consecutive_breaches"}),
        (AlertRuleUpdate(severity="warning"), {"severity"}),
        (AlertRuleUpdate(repeat_interval_seconds=60), {"repeat_interval_seconds"}),
        (AlertRuleUpdate(enabled=False), {"enabled"}),
        (
            AlertRuleUpdate(channels=["slack"], enabled=False, threshold=50.0),
            {"enabled", "threshold"},
        ),
    ],
    ids=[
        "name",
        "metric",
        "comparison",
        "threshold",
        "unit",
        "target",
        "consecutive_breaches",
        "severity",
        "repeat_interval_seconds",
        "enabled",
        "several-at-once",
    ],
)
async def test_update_rule_on_the_system_owned_rule_refuses_every_immutable_member(
    patch: AlertRuleUpdate, fields: set[str]
) -> None:
    rule = _host_down_rule()
    session = _Session(objects=[rule])
    with pytest.raises(AppError) as excinfo:
        await alerting.update_rule(session, RULE_ID, patch)
    assert excinfo.value.code == ErrorCode.validation_error
    assert excinfo.value.status_code == 422
    assert list(excinfo.value.details["fields"]) == sorted(fields)
    assert set(excinfo.value.details["fields"].values()) == {
        "only channels and channel_config may be edited on the system-owned host-down rule"
    }
    assert (rule.name, rule.metric, rule.comparison, rule.enabled) == (
        alerting.HOST_DOWN_RULE_NAME,
        alerting.HOST_DOWN_METRIC,
        "absent",
        True,
    )
    assert rule.channels == ["email", "slack"]
    assert session.flushes == 0


async def test_put_override_on_the_system_owned_rule_is_a_404() -> None:
    session = _Session(objects=[_host_down_rule(), _host()])
    with pytest.raises(AppError) as excinfo:
        await alerting.put_override(session, RULE_ID, HOST_ID, AlertRuleOverridePut(enabled=False))
    assert (excinfo.value.code, excinfo.value.status_code) == (ErrorCode.not_found, 404)
    assert excinfo.value.details == {"rule_id": RULE_ID}
    assert session.statements == []
    assert session.flushes == 0


async def test_put_override_creates_a_row_that_inherits_what_it_was_not_given() -> None:
    session = _Session(_rows(_override(threshold=80.0)), objects=[_rule(), _host()])
    override = await alerting.put_override(
        session, RULE_ID, HOST_ID, AlertRuleOverridePut(threshold=80.0)
    )
    assert override.threshold == 80.0
    assert (override.consecutive_breaches, override.target, override.enabled) == (None, None, None)
    assert (override.rule_id, override.host_id) == (RULE_ID, HOST_ID)
    assert session.added == []
    assert session.flushes == 1
    assert session.commits == 0
    # One statement claims the composite primary key itself: the losing half of two
    # concurrent puts is resolved by the database instead of a check-then-act.
    assert len(session.sqls) == 1
    sql = session.sqls[0]
    assert "INSERT INTO alert_rule_overrides (rule_id, host_id, threshold) VALUES" in sql
    assert f"({RULE_ID}, '{HOST_ID}', 80.0)" in sql
    assert "ON CONFLICT (rule_id, host_id) DO UPDATE SET threshold = excluded.threshold" in sql
    assert "RETURNING alert_rule_overrides.rule_id" in sql


async def test_put_override_replaces_only_the_members_the_request_names_and_clears_nulls() -> None:
    stored = _override(threshold=80.0, consecutive_breaches=2, target=None, enabled=True)
    session = _Session(_rows(stored), objects=[_rule(), _host()])
    override = await alerting.put_override(
        session, RULE_ID, HOST_ID, AlertRuleOverridePut(consecutive_breaches=2, target=None)
    )
    assert (
        override.threshold,
        override.consecutive_breaches,
        override.target,
        override.enabled,
    ) == (80.0, 2, None, True)
    assert session.added == []
    assert session.flushes == 1
    # Only the members the body supplied appear in the update list, and no others: an
    # omitted member keeps the column it already holds and an explicit null writes NULL.
    assert (
        "ON CONFLICT (rule_id, host_id) DO UPDATE SET "
        "consecutive_breaches = excluded.consecutive_breaches, target = excluded.target "
        "RETURNING"
    ) in session.sqls[0]


async def test_put_override_with_an_empty_body_still_claims_the_row() -> None:
    session = _Session(_rows(_override()), objects=[_rule(), _host()])
    override = await alerting.put_override(session, RULE_ID, HOST_ID, AlertRuleOverridePut())
    assert (override.rule_id, override.host_id) == (RULE_ID, HOST_ID)
    assert (override.threshold, override.consecutive_breaches, override.target) == (
        None,
        None,
        None,
    )
    assert override.enabled is None
    assert session.added == []
    assert session.flushes == 1
    assert session.commits == 0
    # The body assigns nothing, so the update writes the key back to itself: the row
    # is created when it was absent and left standing when it was already there.
    sql = session.sqls[0]
    assert "INSERT INTO alert_rule_overrides (rule_id, host_id) VALUES" in sql
    assert f"({RULE_ID}, '{HOST_ID}')" in sql
    assert "ON CONFLICT (rule_id, host_id) DO UPDATE SET rule_id = excluded.rule_id" in sql


async def test_put_override_refuses_an_unknown_rule_or_an_unknown_host() -> None:
    with pytest.raises(AppError) as excinfo:
        await alerting.put_override(
            _Session(objects=[_host()]), 424_242, HOST_ID, AlertRuleOverridePut(threshold=50.0)
        )
    assert excinfo.value.code == ErrorCode.not_found
    assert excinfo.value.details == {"rule_id": 424_242}

    with pytest.raises(AppError) as excinfo:
        await alerting.put_override(
            _Session(objects=[_rule()]),
            RULE_ID,
            OTHER_HOST_ID,
            AlertRuleOverridePut(threshold=50.0),
        )
    assert excinfo.value.code == ErrorCode.not_found
    assert excinfo.value.status_code == 404
    assert excinfo.value.details == {"host_id": OTHER_HOST_ID}


def test_field_messages_names_the_field_after_its_location_prefix() -> None:
    error = ValidationError.from_exception_data(
        "Body",
        [
            {"type": "missing", "loc": ("body", "threshold"), "input": {}},
            {"type": "missing", "loc": ("items", 0), "input": {}},
            {"type": "missing", "loc": (0,), "input": {}},
        ],
    )
    # A loc starting with body/query/path/header/cookie loses that prefix; a loc with no
    # string part at all falls back to the unnamed body field.
    assert alerting._field_messages(error) == {
        "threshold": "Field required",
        "items": "Field required",
        "body": "Field required",
    }


# ------------------------------------------------------------------------- alert reads


async def test_list_alerts_without_instances_issues_one_unfiltered_statement() -> None:
    session = _Session(_rows())
    assert await alerting.list_alerts(session) == []
    assert len(session.statements) == 1
    assert "WHERE" not in session.sqls[0]
    assert "ORDER BY alert_instances.started_at DESC, alert_instances.id DESC" in session.sqls[0]


async def test_list_alerts_filters_by_state_host_and_window() -> None:
    session = _Session(_rows())
    alerts = await alerting.list_alerts(
        session,
        state=FIRING,
        host_id=HOST_ID,
        start=NOW,
        stop=NOW + timedelta(hours=1),
    )
    assert alerts == []
    sql = session.sqls[0]
    assert "alert_instances.state = 'firing'" in sql
    assert f"alert_instances.host_id = '{HOST_ID}'" in sql
    assert "alert_instances.started_at < '2026-05-04 11:15:00+00:00'" in sql
    assert (
        "(alert_instances.resolved_at IS NULL OR "
        "alert_instances.resolved_at >= '2026-05-04 10:15:00+00:00')" in sql
    )
    assert "LIMIT 2000" in sql


def _instance_row(**overrides: Any) -> tuple[Any, ...]:
    """One row of ``list_alerts``'s instance select, in the order it selects its columns.

    The statement selects the instance's columns and then the two members the outer
    join brings from its state row, so the tuple is built from the module's own field
    list: a column added to that list shows up here rather than silently shifting a
    value onto the wrong member.
    """
    values: dict[str, Any] = {
        "id": INSTANCE_ID,
        "host_id": HOST_ID,
        "rule_id": RULE_ID,
        "target": "",
        "state": FIRING,
        "severity": "critical",
        "started_at": NOW,
        "acknowledged_at": None,
        "acknowledged_by": None,
        "resolved_at": None,
        "silenced_until": None,
        "silence_reason": None,
        "value": None,
        "breach_count": None,
    }
    values.update(overrides)
    return tuple(values[field] for field in alerting._INSTANCE_FIELDS)


def _rule_row(**overrides: Any) -> tuple[Any, ...]:
    """One row of ``list_alerts``'s rule select, in the order it selects its columns."""
    rule = _rule(**overrides)
    return tuple(getattr(rule, field) for field in alerting._RULE_FIELDS)


def _host_row(**overrides: Any) -> tuple[Any, ...]:
    """One row of ``list_alerts``'s host select, in the order it selects its columns."""
    values: dict[str, Any] = {
        "id": HOST_ID,
        "name": "web-1",
        "status": "up",
        "last_report_at": NOW,
        "report_interval_seconds": 30,
        "clock_offset_ms": None,
        "agent_version": "0.1.0",
        "labels": {},
        "open_alerts": 0,
    }
    values.update(overrides)
    return tuple(values[field] for field in alerting._HOST_FIELDS)


async def test_list_alerts_returns_each_instance_with_its_rule_host_and_stored_state(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """One instance row carries its rule, its host and the state its outer join joined."""
    session = _Session(
        _rows(
            # The instance's own row carries the observed value and breach count the
            # outer join brings in: an open instance with a state row, an open one
            # without, a resolved one whose state row has moved on, and two orphans.
            _instance_row(id=11, state=FIRING, target="", value=95.0, breach_count=3),
            _instance_row(id=12, state=PENDING, target="/data"),
            _instance_row(id=13, state=RESOLVED, resolved_at=NOW),
            _instance_row(id=14, rule_id=99),
            _instance_row(id=15, host_id=OTHER_HOST_ID),
        ),
        _rows(_rule_row()),
        _rows(_host_row(open_alerts=2)),
    )
    with caplog.at_level(logging.DEBUG, logger="app.services.alerting"):
        alerts = await alerting.list_alerts(session)
    assert [alert.instance.id for alert in alerts] == [11, 12, 13]
    by_id = {alert.instance.id: alert for alert in alerts}
    assert (by_id[11].instance.value, by_id[11].instance.breach_count) == (95.0, 3)
    # An open instance whose state row is absent keeps both unset rather than a count of 0.
    assert (by_id[12].instance.value, by_id[12].instance.breach_count) == (None, None)
    # A resolved instance carries neither: its state row has moved on.
    assert (by_id[13].instance.value, by_id[13].instance.breach_count) == (None, None)
    assert (by_id[11].rule.id, by_id[11].rule.name) == (RULE_ID, "High CPU")
    assert by_id[11].host.id == HOST_ID
    assert by_id[11].host.open_alerts == 2
    assert by_id[11].host.labels == {}
    skipped = _alerting_records(caplog, logging.DEBUG)
    assert [record.instance_id for record in skipped] == [14, 15]
    assert all("skipped" in record.getMessage() for record in skipped)
    assert len(session.statements) == 3
    # The observed value and breach count arrive from the instance's own state row.
    assert "LEFT OUTER JOIN alert_rule_state" in session.sqls[0]
    assert "alert_rule_state.host_id = alert_instances.host_id" in session.sqls[0]
