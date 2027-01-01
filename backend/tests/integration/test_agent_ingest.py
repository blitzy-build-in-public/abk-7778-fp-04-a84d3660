"""Integration tests for the agent write path over HTTP against a real PostgreSQL.

What is asserted here is the load-bearing promise of plan 0.4.2 and plan 0.3.2: a host's
report reaches PostgreSQL and InfluxDB exactly once, is evaluated against the thresholds in
the report's own handwriting, and keeps alerting alive when the time-series store is down.
Every case goes through the router, the real :mod:`app.services.ingest`, the real alert
engine and real SQL.

The plan items this module proves:

* **0.4.2 transport** — ``POST /api/v1/agent/reports`` answers ``202`` with
  ``{"accepted": true, "duplicate": false}``, authenticates on ``Authorization: Bearer
  <agent token>`` *plus* ``X-Fleetview-Host-Id``, and is idempotent on
  ``(host_id, sequence)`` against the bounded recent-sequence window of
  :mod:`app.services.ingest` (:data:`~app.services.ingest.RECENT_SEQUENCES_PER_HOST`
  sequences per host, so the window is a set of recent pairs and never a high-water mark).
* **0.3.2 / 0.4.4 ordering** — the report in hand is evaluated first, then the host row was
  already updated, then one InfluxDB batch is written, so a storage outage cannot blind
  alerting.
* **0.4.2 duplicate semantics** — a duplicate skips evaluation *only*: its samples are
  still written at their original ``collected_at``, because after a storage outage the
  retry is that window's only chance to reach InfluxDB.
* **0.4.2 revocation** — five consecutive authentication failures revoke the host's token
  and set ``hosts.status = 'auth_failed'``, and a revocation whose host is deleted while
  the digest runs still answers the uniform ``401`` rather than ``500 internal_error``.
* **0.7.3 scheme separation** — agent routes accept only agent tokens and dashboard routes
  accept only access JWTs, in both directions.
* **0.4.4 log ingest** — ``POST /api/v1/agent/logs`` writes into today's day partition,
  refuses a source that is not the authenticated host's or is disabled, and the migration's
  trigger populates the full-text vector search reads.
* **0.7.3 limits** — reports ten per minute per host and log batches sixty per minute per
  host, each its own budget, each refused ``429`` with ``Retry-After``.

**The store is faked at one seam and nothing else.** ``fake_influx`` installs the conftest
double at ``app.influx.client`` (and at every module that bound ``get_influx`` by name), so
no InfluxDB runs: a write is recorded as one batch of points and ``fake_influx.fail()``
makes that write answer ``storage_unavailable``. The alert engine, the ingest service, the
schemas and every SQL statement stay the product's own, which is what lets a test observe
that the alert rows were committed before the store was touched. No InfluxDB, SMTP relay or
Slack receiver is reachable from this module; a connection attempt to the local port of any
of them would mean a boundary leaked.

No user rules govern this folder (plan 0.12). Every instant a report or a log line carries
comes from the injected ``clock`` fixture and nothing here sleeps. Two reads of the wall
clock remain, and each is the contract under test rather than a dependency: the day a log
batch lands in, which is what "today's partition" means (the ``log_day`` fixture reads the
current UTC day once), and the pair of instants bracketing the one request whose
``last_report_at`` must fall between them.
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
import sqlalchemy as sa
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

import app.api.deps as deps_module
from app.db.models import (
    AlertEvent,
    AlertInstance,
    AlertRuleState,
    Host,
    HostStatus,
    HostToken,
    LogEntry,
    NotificationDelivery,
)
from app.db.session import get_session
from app.schemas.agent import AgentLogBatch, AgentLogLine, AgentReport
from app.schemas.common import ErrorCode
from app.security.ratelimit import Limiter
from app.security.tokens import MAX_AUTH_FAILURES, auth_failures
from app.services import alerting, ingest, logs
from tests.conftest import TEST_ALERT_RECIPIENT, Clock, agent_headers, wrong_agent_headers

pytestmark = pytest.mark.integration

REPORTS_PATH = "/api/v1/agent/reports"
LOGS_PATH = "/api/v1/agent/logs"
LOG_SEARCH_PATH = "/api/v1/logs"
HOSTS_PATH = "/api/v1/hosts"

# The message every refused agent credential gets: one answer, one message, whatever was
# wrong with the token, the header or the host (plan 0.4.2).
AGENT_UNAUTHORIZED_MESSAGE = "agent authentication failed"

# The two published per-host ingest budgets this module drives to their edge (plan 0.7.3).
PUBLISHED_REPORTS_PER_MINUTE = 10
PUBLISHED_LOG_BATCHES_PER_MINUTE = 60

# What the alert engine calls the state of an instance that reached its breach count.
FIRING_EVENT = alerting.EVENT_FIRING

# The epoch a rendered line-protocol timestamp counts nanoseconds from, and the resolution
# a Python ``datetime`` and a ``timestamptz`` column share.
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_NANOSECONDS_PER_MICROSECOND = 1_000

# A line in a format no level heuristic recognises: an access-log line carrying no level at
# all, which the log store must file as ``info`` rather than refusing (plan 0.4.8).
_UNCLASSIFIABLE_LINE = '10.0.0.4 - - [04/May/2026:10:15:30 +0000] "GET /health HTTP/1.1" 200 12'


# --------------------------------------------------------------------------------------
# Shared helpers
# --------------------------------------------------------------------------------------


def host_id_of(host: Host | str) -> str:
    """Return the ULID of ``host``, accepting either a row or an id."""
    return host if isinstance(host, str) else host.id


def wire_body(report: AgentReport) -> dict[str, Any]:
    """Return ``report`` as the agent marshals it, ready to be mutated by a test."""
    return report.model_dump(mode="json")


def log_batch(
    host: Host | str,
    source_id: int,
    lines: Sequence[Mapping[str, Any]],
    *,
    dropped: int = 0,
) -> dict[str, Any]:
    """Return the wire body of one log batch for ``host`` and ``source_id``.

    The batch is built through :class:`~app.schemas.agent.AgentLogBatch`, the contract the
    Go agent shares, so a field named wrongly here is a validation error rather than a
    silently ignored default. ``dropped`` is the count of lines the agent's own bounded
    ring discarded since its last accepted batch.
    """
    batch = AgentLogBatch(
        host_id=host_id_of(host),
        source_id=source_id,
        dropped=dropped,
        lines=[AgentLogLine(**dict(line)) for line in lines],
    )
    return batch.model_dump(mode="json")


def _credential_headers(host: Host | str, credential: Mapping[str, str] | str) -> Mapping[str, str]:
    """Return the headers a request presents, pairing a raw token with ``host``'s id.

    A test names a ready header mapping where *which* credential is presented is the
    assertion — a dashboard JWT, a missing header, another host's id — and a bare agent
    token everywhere else, which :func:`tests.conftest.agent_headers` turns into the two
    headers the agent scheme requires.
    """
    if isinstance(credential, str):
        return agent_headers(host, credential)
    return credential


async def post_report(
    client: httpx.AsyncClient,
    host: Host | str,
    report: AgentReport | Mapping[str, Any],
    headers: Mapping[str, str] | str,
) -> httpx.Response:
    """Post one report to the ingest route and return the raw response.

    ``report`` is an :class:`~app.schemas.agent.AgentReport` — dumped to the wire body, so
    the shared schema validates it — or an already-built payload mapping for a case that
    has to send something the model refuses. The response is returned rather than its body
    so a case can assert the status, the envelope and the headers together.
    """
    body = report if isinstance(report, Mapping) else report.model_dump(mode="json")
    return await client.post(
        REPORTS_PATH,
        json=body,
        headers=_credential_headers(host, headers),
    )


async def post_log_batch(
    client: httpx.AsyncClient,
    host: Host | str,
    batch: Mapping[str, Any],
    headers: Mapping[str, str] | str,
) -> httpx.Response:
    """Post one log batch to the ingest route and return the raw response."""
    return await client.post(
        LOGS_PATH,
        json=batch,
        headers=_credential_headers(host, headers),
    )


def assert_error_envelope(
    response: httpx.Response,
    *,
    status_code: int,
    code: ErrorCode,
    message: str | None = None,
) -> dict[str, Any]:
    """Assert the uniform error envelope of plan 0.7.3 and return its ``error`` member.

    The body is exactly ``{"error": {"code", "message", "details"}}``: one member, three
    inner members, ``details`` always an object so a client reads it without a null check.
    ``message`` is asserted where the refusal is documented as one fixed sentence.
    """
    assert response.status_code == status_code, (
        f"expected {status_code} {code.value}, got {response.status_code}: {response.text}"
    )
    body = response.json()
    assert set(body) == {"error"}, f"the envelope carries one member: {sorted(body)}"
    error = body["error"]
    assert set(error) == {"code", "message", "details"}, f"unexpected envelope: {sorted(error)}"
    assert error["code"] == code.value
    assert isinstance(error["message"], str)
    assert error["message"].strip(), "an error message is never blank"
    assert isinstance(error["details"], dict)
    if message is not None:
        assert error["message"] == message
    return error


@dataclass(frozen=True, slots=True)
class PointRecord:
    """One InfluxDB point as the line protocol renders it."""

    measurement: str
    tags: dict[str, str]
    fields: dict[str, float]
    timestamp: datetime


def point_record(point: Any) -> PointRecord:
    """Parse one point of a recorded batch into its measurement, tags, fields and instant.

    ``Point.to_line_protocol()`` is the format the write would have carried, so a test
    reads the measurement, the tag set and the field set without touching the client's
    private attributes. The nanosecond timestamp is converted through whole microseconds,
    the resolution a ``datetime`` and a ``timestamptz`` column share.
    """
    head, fields_text, timestamp = str(point.to_line_protocol()).split(" ")
    measurement, *tag_parts = head.split(",")
    tags = dict(tag_part.split("=", 1) for tag_part in tag_parts)
    fields = {
        name: float(value)
        for name, value in (field.split("=", 1) for field in fields_text.split(","))
    }
    moment = _EPOCH + timedelta(microseconds=int(timestamp) // _NANOSECONDS_PER_MICROSECOND)
    return PointRecord(measurement=measurement, tags=tags, fields=fields, timestamp=moment)


def batch_records(batch: Sequence[Any]) -> list[PointRecord]:
    """Return every point of one recorded batch, in the order the write carried them."""
    return [point_record(point) for point in batch]


# --- reading what ingest wrote ---------------------------------------------------------


@dataclass(frozen=True, slots=True)
class RuleStateRecord:
    """The judged fields of one ``alert_rule_state`` row."""

    breach_count: int
    state: str
    last_value: float | None
    last_evaluated_at: datetime | None


async def read_rule_state(
    session: AsyncSession,
    host: Host | str,
    rule_id: int,
    target: str = "",
) -> RuleStateRecord | None:
    """Return the ``alert_rule_state`` row for one rule of one host, or ``None``.

    A column select rather than an entity read, so the values come from the row that was
    committed rather than from an instance the test's session is holding.
    """
    row = (
        await session.execute(
            sa.select(
                AlertRuleState.breach_count,
                AlertRuleState.state,
                AlertRuleState.last_value,
                AlertRuleState.last_evaluated_at,
            ).where(
                AlertRuleState.host_id == host_id_of(host),
                AlertRuleState.rule_id == rule_id,
                AlertRuleState.target == target,
            )
        )
    ).first()
    if row is None:
        return None
    return RuleStateRecord(
        breach_count=int(row.breach_count),
        state=str(row.state),
        last_value=row.last_value,
        last_evaluated_at=row.last_evaluated_at,
    )


async def read_instances(session: AsyncSession, host: Host | str) -> list[Any]:
    """Return every ``alert_instances`` row of ``host``, oldest first."""
    return list(
        (
            await session.execute(
                sa.select(
                    AlertInstance.id,
                    AlertInstance.rule_id,
                    AlertInstance.target,
                    AlertInstance.state,
                    AlertInstance.severity,
                    AlertInstance.resolved_at,
                )
                .where(AlertInstance.host_id == host_id_of(host))
                .order_by(AlertInstance.id)
            )
        ).all()
    )


async def read_deliveries(session: AsyncSession, instance_id: int) -> list[Any]:
    """Return every ``notification_deliveries`` row of one alert instance, oldest first."""
    return list(
        (
            await session.execute(
                sa.select(
                    NotificationDelivery.instance_id,
                    NotificationDelivery.channel,
                    NotificationDelivery.recipient,
                    NotificationDelivery.status,
                )
                .where(NotificationDelivery.instance_id == instance_id)
                .order_by(NotificationDelivery.id)
            )
        ).all()
    )


async def read_events(session: AsyncSession, instance_id: int) -> list[Any]:
    """Return every ``alert_events`` row of one alert instance, oldest first."""
    return list(
        (
            await session.execute(
                sa.select(AlertEvent.event_type, AlertEvent.value)
                .where(AlertEvent.instance_id == instance_id)
                .order_by(AlertEvent.id)
            )
        ).all()
    )


async def read_host(session: AsyncSession, host: Host | str) -> Any:
    """Return the committed ``hosts`` row for ``host`` as a column-select row."""
    return (
        await session.execute(
            sa.select(
                Host.id,
                Host.name,
                Host.status,
                Host.last_report_at,
                Host.report_interval_seconds,
                Host.clock_offset_ms,
                Host.agent_version,
            ).where(Host.id == host_id_of(host))
        )
    ).one()


async def count_log_lines(session: AsyncSession) -> int:
    """Return how many rows the partitioned ``log_entries`` parent holds right now."""
    total = await session.scalar(sa.select(sa.func.count()).select_from(LogEntry))
    return int(total or 0)


async def read_host_token(session: AsyncSession, host: Host | str) -> Any:
    """Return the committed ``host_tokens`` row of ``host``."""
    return (
        await session.execute(
            sa.select(
                HostToken.token_hash,
                HostToken.last_four,
                HostToken.revoked_at,
            ).where(HostToken.host_id == host_id_of(host))
        )
    ).one()


# --------------------------------------------------------------------------------------
# Module-local fixtures
# --------------------------------------------------------------------------------------


@pytest.fixture
def now(clock: Clock) -> datetime:
    """The fixed aware UTC instant the reports in this module are stamped with.

    It is the same instant :func:`tests.conftest.make_report` defaults ``collected_at`` to,
    and it comes from the injected ``clock`` fixture rather than from the wall clock, so a
    test that says ``collected_at=now`` and one that takes the default describe one window.
    """
    return clock.now


@pytest.fixture
async def log_day(db_session: AsyncSession) -> datetime:
    """Return midday UTC today, with that day's log partition in place.

    The day partition is the one value in this module that cannot come from the injected
    clock: ``POST /api/v1/agent/logs`` files a line in the partition of the UTC day it was
    written on, so "today" *is* the behaviour under test. Midday keeps the assertion away
    from a day boundary, and :func:`app.services.logs.ensure_partition` — the product's own
    idempotent helper, the one the partition worker calls ahead of midnight — makes the day
    exist even when the schema was migrated on an earlier day.
    """
    midday = datetime.now(UTC).replace(hour=12, minute=0, second=0, microsecond=0)
    await logs.ensure_partition(db_session, midday.date())
    return midday


@pytest.fixture
def frozen_limiter(monkeypatch: pytest.MonkeyPatch, clock: Clock) -> Limiter:
    """Install a limiter whose clock is the injected ``clock``, so a burst is judged exactly.

    The token buckets refill continuously — one report every six seconds per host — so a
    dozen requests over HTTP would refill as they run and never exhaust the published
    allowance. ``app.api.deps.rate_limit`` reads ``app.api.deps.limiter`` at call time, so
    replacing it there covers every route in the test, and advancing ``clock`` moves the
    window without sleeping.
    """
    limiter = Limiter(clock=lambda: clock.now.timestamp())
    monkeypatch.setattr(deps_module, "limiter", limiter)
    return limiter


# --------------------------------------------------------------------------------------
# Phase 2 — the accepted report and the order ingest writes in
# --------------------------------------------------------------------------------------


async def test_a_valid_report_is_accepted_with_the_two_member_ack(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    fake_registry: Any,
) -> None:
    """One valid report answers ``202`` with exactly ``{"accepted", "duplicate"}``.

    The body is :class:`app.schemas.agent.ReportAck`'s two members and nothing else, so the
    key set itself is an assertion. The agent's control channel is not part of the write
    path: the host has no socket in ``fake_registry`` and its report is accepted all the
    same, which is what lets an agent behind a closed inbound port keep reporting.
    """
    host, token = await make_host()
    report = make_report(host, sequence=1)

    response = await post_report(client, host, report, token)

    assert response.status_code == 202, response.text
    assert response.json() == {"accepted": True, "duplicate": False}
    assert fake_registry.is_connected(host.id) is False


async def test_one_batch_carries_every_metric_family_for_the_host(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    fake_influx: Any,
) -> None:
    """One accepted report writes one batch: the four families, point per disk and interface.

    The CPU point is tagged ``cpu=cpu-total`` and its field set is the five stored fields —
    no ``usage_total``, which the evaluator derives as ``100 - usage_idle`` and the store
    never holds twice (plan 0.4.4). Every filesystem is one point carrying its
    ``device``/``path``/``fstype`` tags, including a ``tmpfs`` mount: excluding tmpfs from
    alerting is the evaluator's decision, not the store's, and the point is still written.
    """
    host, token = await make_host()
    disk = [
        {
            "device": "/dev/vda1",
            "path": "/",
            "fstype": "ext4",
            "used_percent": 50.0,
            "used_bytes": 20 * 1024**3,
            "free_bytes": 20 * 1024**3,
            "total_bytes": 40 * 1024**3,
            "inodes_free": 1_000_000,
        },
        {
            "device": "tmpfs",
            "path": "/run",
            "fstype": "tmpfs",
            "used_percent": 3.0,
            "used_bytes": 3 * 1024**2,
            "free_bytes": 97 * 1024**2,
            "total_bytes": 100 * 1024**2,
            "inodes_free": 24_000,
        },
    ]
    net = [
        {
            "interface": "eth0",
            "recv_bps": 2048.0,
            "sent_bps": 1024.0,
            "recv_errors": 0,
            "sent_errors": 0,
        },
        {
            "interface": "eth1",
            "recv_bps": 0.0,
            "sent_bps": 0.0,
            "recv_errors": 3,
            "sent_errors": 1,
        },
    ]
    report = make_report(host, sequence=1, disk=disk, net=net)

    response = await post_report(client, host, report, token)

    assert response.status_code == 202, response.text
    assert len(fake_influx.batches) == 1
    records = batch_records(fake_influx.batches[0])
    assert [record.measurement for record in records].count("cpu") == 1
    assert [record.measurement for record in records].count("mem") == 1
    assert [record.measurement for record in records].count("disk") == 2
    assert [record.measurement for record in records].count("net") == 2
    assert all(record.tags["host_id"] == host.id for record in records)

    cpu = next(record for record in records if record.measurement == "cpu")
    assert cpu.tags == {"host_id": host.id, "cpu": "cpu-total"}
    assert set(cpu.fields) == {
        "usage_user",
        "usage_system",
        "usage_idle",
        "usage_iowait",
        "usage_steal",
    }
    assert "usage_total" not in cpu.fields
    assert cpu.fields["usage_idle"] == pytest.approx(90.0)

    mem = next(record for record in records if record.measurement == "mem")
    assert mem.tags == {"host_id": host.id}
    assert set(mem.fields) == {
        "used_percent",
        "used_bytes",
        "available_bytes",
        "total_bytes",
        "cached_bytes",
        "swap_used_percent",
    }
    assert mem.fields["used_percent"] == pytest.approx(40.0)

    disk_records = [record for record in records if record.measurement == "disk"]
    assert [record.tags for record in disk_records] == [
        {"host_id": host.id, "device": "/dev/vda1", "path": "/", "fstype": "ext4"},
        {"host_id": host.id, "device": "tmpfs", "path": "/run", "fstype": "tmpfs"},
    ]
    for record in disk_records:
        assert set(record.fields) == {
            "used_percent",
            "used_bytes",
            "free_bytes",
            "total_bytes",
            "inodes_free",
        }

    net_records = [record for record in records if record.measurement == "net"]
    assert [record.tags for record in net_records] == [
        {"host_id": host.id, "interface": "eth0"},
        {"host_id": host.id, "interface": "eth1"},
    ]
    for record in net_records:
        assert set(record.fields) == {"recv_bps", "sent_bps", "recv_errors", "sent_errors"}


async def test_point_timestamps_are_collected_at_shifted_by_the_clock_offset(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    fake_influx: Any,
    now: datetime,
) -> None:
    """Every point lands on the fleet clock: ``collected_at`` plus ``clock_offset_ms``.

    ``clock_offset_ms`` is the backend minus the host clock (plan 0.4.2), so a host whose
    clock drifts settles on the fleet clock instead of opening a phantom gap in its charts.
    The instant is asserted per point rather than as "some timestamp is present", because a
    family that ignored the offset would be invisible in the batch as a whole.
    """
    host, token = await make_host()
    offset_ms = 1_250
    collected_at = now - timedelta(seconds=30)
    report = make_report(
        host,
        sequence=1,
        collected_at=collected_at,
        clock_offset_ms=offset_ms,
        interval_seconds=30,
    )
    expected = collected_at + timedelta(milliseconds=offset_ms)

    response = await post_report(client, host, report, token)

    assert response.status_code == 202, response.text
    records = batch_records(fake_influx.batches[0])
    assert len(records) == 4
    for record in records:
        assert record.timestamp == expected, f"{record.measurement} landed at {record.timestamp}"
    assert all(record.timestamp != collected_at for record in records)


async def test_the_host_row_takes_the_receipt_time_and_the_payload_settings(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    db_session: AsyncSession,
    now: datetime,
) -> None:
    """``last_report_at`` is the backend receipt time, and three columns come from the report.

    The host is seeded with settings that differ from the report's on purpose: an ingest
    that left them alone or copied ``collected_at`` would fail here. ``last_report_at`` is
    bracketed by the instants the request was issued, so it is provably the moment the
    control plane received the report and never the host's own clock (plan 0.4.2).
    """
    host, token = await make_host(
        report_interval_seconds=5,
        clock_offset_ms=0,
        agent_version="0.0.0-seed",
    )
    report = make_report(
        host,
        sequence=1,
        collected_at=now,
        interval_seconds=45,
        clock_offset_ms=-1_200,
        agent_version="2.5.1+test",
    )

    before = datetime.now(UTC)
    response = await post_report(client, host, report, token)
    after = datetime.now(UTC)

    assert response.status_code == 202, response.text
    row = await read_host(db_session, host)
    assert row.last_report_at is not None
    assert row.last_report_at != report.collected_at
    assert before <= row.last_report_at <= after
    assert row.report_interval_seconds == 45
    assert row.clock_offset_ms == -1_200
    assert row.agent_version == "2.5.1+test"


async def test_a_rule_that_did_not_breach_still_gets_an_evaluated_state_row(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_alert_rule: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    db_session: AsyncSession,
) -> None:
    """Evaluation runs on every report, and its judgement is recorded even when nothing fires.

    A rule the report does not breach leaves an ``alert_rule_state`` row at zero breaches
    with the value it was judged on, which is what proves the report was evaluated rather
    than merely stored — and it opens no instance and queues no notification.
    """
    host, token = await make_host()
    rule = await make_alert_rule(
        metric="cpu.usage_total",
        comparison="gt",
        threshold=90.0,
        consecutive_breaches=2,
    )
    report = make_report(host, sequence=1, cpu_used_percent=10.0)

    response = await post_report(client, host, report, token)

    assert response.status_code == 202, response.text
    state = await read_rule_state(db_session, host, int(rule.id))
    assert state is not None
    assert state.breach_count == 0
    assert state.state == alerting.RESOLVED
    assert state.last_value == pytest.approx(10.0)
    assert state.last_evaluated_at is not None
    assert await read_instances(db_session, host) == []


async def test_a_per_host_override_decides_the_breach_ingest_counts(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_alert_rule: Callable[..., Any],
    make_alert_rule_override: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    db_session: AsyncSession,
) -> None:
    """Ingest judges a report against the rule that applies to that host, override included.

    The global rule fires above 90 % and one host carries an override at 50 %, so the same
    60 % report breaches for one host and not for the other (plan 0.4.6). The override is
    resolved before a value is judged rather than when an instance is presented to an
    operator, which is what makes a per-host threshold a threshold the alert engine really
    evaluates.
    """
    overridden, overridden_token = await make_host()
    plain, plain_token = await make_host()
    rule = await make_alert_rule(
        metric="cpu.usage_total",
        comparison="gt",
        threshold=90.0,
        consecutive_breaches=1,
        channels=(),
    )
    await make_alert_rule_override(rule, overridden, threshold=50.0)

    for host, token in ((overridden, overridden_token), (plain, plain_token)):
        response = await post_report(
            client,
            host,
            make_report(host, sequence=1, cpu_used_percent=60.0),
            token,
        )
        assert response.status_code == 202, response.text

    breached = await read_rule_state(db_session, overridden, int(rule.id))
    assert breached is not None
    assert breached.breach_count == 1
    assert breached.state == alerting.FIRING
    assert breached.last_value == pytest.approx(60.0)
    assert [row.state for row in await read_instances(db_session, overridden)] == [alerting.FIRING]

    unbreached = await read_rule_state(db_session, plain, int(rule.id))
    assert unbreached is not None
    assert unbreached.breach_count == 0
    assert unbreached.state == alerting.RESOLVED
    assert await read_instances(db_session, plain) == []


# --------------------------------------------------------------------------------------
# Phase 3 — evaluate before write: the storage-outage property
# --------------------------------------------------------------------------------------


async def test_a_store_outage_still_records_the_alert_and_queues_the_notification(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_alert_rule: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    fake_influx: Any,
    db_session: AsyncSession,
) -> None:
    """A failing store answers ``503`` after the alert state was already committed.

    This is plan 0.3.2's guarantee made observable: the two rules judge the same 91 % CPU
    report differently — the two-breach rule opens a ``pending`` instance, the one-breach
    rule fires — and both judgements, the queued delivery row they imply and the host row
    are durable before InfluxDB is touched, so the outage costs the agent a retry and costs
    the operator nothing.
    """
    host, token = await make_host()
    patient_rule = await make_alert_rule(
        metric="cpu.usage_total",
        comparison="gt",
        threshold=90.0,
        consecutive_breaches=2,
        channels=(),
    )
    immediate_rule = await make_alert_rule(
        metric="cpu.usage_total",
        comparison="gt",
        threshold=50.0,
        consecutive_breaches=1,
        channels=("email",),
    )
    report = make_report(host, sequence=1, cpu_used_percent=91.0)
    fake_influx.fail()

    response = await post_report(client, host, report, token)

    error = assert_error_envelope(
        response,
        status_code=503,
        code=ErrorCode.storage_unavailable,
    )
    assert error["details"] == {}
    assert fake_influx.batches == []

    instances = {int(row.rule_id): row for row in await read_instances(db_session, host)}
    assert set(instances) == {int(patient_rule.id), int(immediate_rule.id)}
    assert instances[int(patient_rule.id)].state == alerting.PENDING
    assert instances[int(immediate_rule.id)].state == alerting.FIRING
    assert instances[int(patient_rule.id)].target == ""
    assert instances[int(immediate_rule.id)].severity == "critical"

    pending_state = await read_rule_state(db_session, host, int(patient_rule.id))
    assert pending_state is not None
    assert pending_state.breach_count == 1
    assert pending_state.state == alerting.PENDING
    assert pending_state.last_value == pytest.approx(91.0)

    firing_state = await read_rule_state(db_session, host, int(immediate_rule.id))
    assert firing_state is not None
    assert firing_state.breach_count == 1
    assert firing_state.state == alerting.FIRING
    assert firing_state.last_value == pytest.approx(91.0)

    events = await read_events(db_session, int(instances[int(immediate_rule.id)].id))
    assert [(row.event_type, row.value) for row in events] == [(FIRING_EVENT, 91.0)]
    assert await read_events(db_session, int(instances[int(patient_rule.id)].id)) == []

    deliveries = await read_deliveries(db_session, int(instances[int(immediate_rule.id)].id))
    assert [(row.channel, row.recipient, row.status) for row in deliveries] == [
        ("email", TEST_ALERT_RECIPIENT, "queued")
    ]
    assert await read_deliveries(db_session, int(instances[int(patient_rule.id)].id)) == []

    row = await read_host(db_session, host)
    assert row.last_report_at is not None
    assert row.status == HostStatus.up.value


async def test_a_retry_during_the_outage_does_not_re_score_and_the_next_sequence_fires(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_alert_rule: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    fake_influx: Any,
    db_session: AsyncSession,
    now: datetime,
) -> None:
    """The retry of a report whose store write failed is a duplicate: scored once, written once.

    The sequence is claimed before it is evaluated and kept claimed once its evaluation is
    durable, so the agent's retry during the outage is answered as a duplicate and cannot
    advance the breach count twice. When the store recovers the duplicate's samples land at
    their original ``collected_at``, and the *next* sequence then takes the count to two and
    fires the alert.
    """
    host, token = await make_host()
    patient_rule = await make_alert_rule(
        metric="cpu.usage_total",
        comparison="gt",
        threshold=90.0,
        consecutive_breaches=2,
        channels=("email",),
    )
    collected_at = now - timedelta(seconds=30)
    first = make_report(host, sequence=1, cpu_used_percent=91.0, collected_at=collected_at)
    fake_influx.fail()

    for attempt in range(2):
        outage = await post_report(client, host, first, token)
        assert_error_envelope(outage, status_code=503, code=ErrorCode.storage_unavailable)
        state = await read_rule_state(db_session, host, int(patient_rule.id))
        assert state is not None
        assert state.breach_count == 1, f"attempt {attempt} moved the breach count"
        assert state.state == alerting.PENDING
    assert fake_influx.batches == []

    fake_influx.recover()

    replayed = await post_report(client, host, first, token)

    assert replayed.status_code == 202, replayed.text
    assert replayed.json() == {"accepted": True, "duplicate": True}
    assert len(fake_influx.batches) == 1
    assert [record.timestamp for record in batch_records(fake_influx.batches[0])] == [
        collected_at
    ] * 4
    state = await read_rule_state(db_session, host, int(patient_rule.id))
    assert state is not None
    assert state.breach_count == 1

    second = make_report(
        host,
        sequence=2,
        cpu_used_percent=92.0,
        collected_at=collected_at + timedelta(seconds=30),
    )
    advanced = await post_report(client, host, second, token)

    assert advanced.status_code == 202, advanced.text
    assert advanced.json() == {"accepted": True, "duplicate": False}
    assert len(fake_influx.batches) == 2
    fired_state = await read_rule_state(db_session, host, int(patient_rule.id))
    assert fired_state is not None
    assert fired_state.breach_count == 2
    assert fired_state.state == alerting.FIRING
    assert fired_state.last_value == pytest.approx(92.0)

    instances = await read_instances(db_session, host)
    assert len(instances) == 1
    assert instances[0].state == alerting.FIRING
    assert [
        (row.event_type, row.value) for row in await read_events(db_session, instances[0].id)
    ] == [(FIRING_EVENT, 92.0)]
    deliveries = await read_deliveries(db_session, int(instances[0].id))
    assert [(row.channel, row.status) for row in deliveries] == [("email", "queued")]


# --------------------------------------------------------------------------------------
# Phase 4 — duplicate semantics: evaluation skipped, samples still written
# --------------------------------------------------------------------------------------


async def test_a_replayed_sequence_skips_evaluation_and_still_writes_its_samples(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_alert_rule: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    fake_influx: Any,
    db_session: AsyncSession,
    now: datetime,
) -> None:
    """A replayed sequence answers ``duplicate: true``, scores nothing and still writes.

    The two halves are asserted independently, because a regression in either stays hidden
    behind the other: the breach count and the absence of any delivery show that evaluation
    was skipped — a re-score would have taken the count to two and fired — and the second
    recorded batch at the identical ``collected_at`` shows that the samples were written
    again, which is the retry's whole purpose after a storage outage (plan 0.4.2).
    """
    host, token = await make_host()
    rule = await make_alert_rule(
        metric="cpu.usage_total",
        comparison="gt",
        threshold=90.0,
        consecutive_breaches=2,
        channels=("email",),
    )
    collected_at = now - timedelta(seconds=30)
    report = make_report(host, sequence=1, cpu_used_percent=91.0, collected_at=collected_at)

    first = await post_report(client, host, report, token)

    assert first.status_code == 202, first.text
    assert first.json() == {"accepted": True, "duplicate": False}
    state = await read_rule_state(db_session, host, int(rule.id))
    assert state is not None
    assert state.breach_count == 1
    assert len(fake_influx.batches) == 1

    replay = await post_report(client, host, report, token)

    assert replay.status_code == 202, replay.text
    assert replay.json() == {"accepted": True, "duplicate": True}
    replayed_state = await read_rule_state(db_session, host, int(rule.id))
    assert replayed_state is not None
    assert replayed_state.breach_count == 1
    assert replayed_state.state == alerting.PENDING
    assert len(fake_influx.batches) == 2
    assert [record.timestamp for record in batch_records(fake_influx.batches[1])] == [
        record.timestamp for record in batch_records(fake_influx.batches[0])
    ]
    assert {record.timestamp for record in batch_records(fake_influx.batches[1])} == {collected_at}

    instances = await read_instances(db_session, host)
    assert len(instances) == 1
    assert instances[0].state == alerting.PENDING
    assert await read_deliveries(db_session, int(instances[0].id)) == []


async def test_the_dedupe_window_treats_a_jump_as_fresh_and_a_recent_lower_sequence_as_a_duplicate(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_alert_rule: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    db_session: AsyncSession,
) -> None:
    """The window holds recent ``(host_id, sequence)`` pairs, not every sequence below a maximum.

    :data:`app.services.ingest.RECENT_SEQUENCES_PER_HOST` bounds how many pairs a host's
    window keeps, and this case sends fewer than that, so every pair it has sent is still
    remembered when the replay arrives. ``sequence=1001`` is fresh after ``sequence=1`` — a
    high-water-mark implementation would wrongly call it a duplicate — while ``sequence=2``
    arriving after ``1001`` is a duplicate, because the pair was seen a moment ago. Each
    outcome is proved by the breach count the evaluation moved.
    """
    assert ingest.RECENT_SEQUENCES_PER_HOST >= 5, (
        "the window must hold the sequences this case sends"
    )
    host, token = await make_host()
    rule = await make_alert_rule(
        metric="cpu.usage_total",
        comparison="gt",
        threshold=90.0,
        consecutive_breaches=2,
        channels=(),
    )
    cases = (
        (1, 1, False),
        (1, 1, True),
        (1_001, 2, False),
        (2, 3, False),
        (2, 3, True),
    )

    for sequence, expected_breaches, expected_duplicate in cases:
        report = make_report(host, sequence=sequence, cpu_used_percent=91.0)
        response = await post_report(client, host, report, token)
        assert response.status_code == 202, response.text
        assert response.json() == {"accepted": True, "duplicate": expected_duplicate}, (
            f"sequence={sequence} should have been duplicate={expected_duplicate}"
        )
        state = await read_rule_state(db_session, host, int(rule.id))
        assert state is not None
        assert state.breach_count == expected_breaches
    assert state.state == alerting.FIRING


# --------------------------------------------------------------------------------------
# Phase 5 — authentication, scheme separation and validation
# --------------------------------------------------------------------------------------


async def test_a_wrong_agent_token_is_refused_and_writes_nothing(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    fake_influx: Any,
    db_session: AsyncSession,
) -> None:
    """An unknown token answers the one ``401`` and leaves every store untouched."""
    host, _token = await make_host()
    report = make_report(host, sequence=1)

    response = await post_report(client, host, report, wrong_agent_headers(host))

    assert_error_envelope(
        response,
        status_code=401,
        code=ErrorCode.unauthorized,
        message=AGENT_UNAUTHORIZED_MESSAGE,
    )
    assert fake_influx.batches == []
    row = await read_host(db_session, host)
    assert row.last_report_at is None
    assert row.status == HostStatus.up.value


async def test_five_consecutive_failures_revoke_the_token_and_rotate_restores_ingest(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    admin_headers: dict[str, str],
    db_session: AsyncSession,
) -> None:
    """The fifth wrong token revokes the credential; the sixth fails; rotation brings it back.

    Plan 0.4.2's escalation is a durable state change rather than a counter: the token row
    is revoked and the host reads ``auth_failed`` in the dashboard, which is what tells an
    operator to rotate. Rotation clears both halves and the very next report is accepted.
    """
    host, token = await make_host()
    report = make_report(host, sequence=1)

    for attempt in range(1, 6):
        refused = await post_report(client, host, report, wrong_agent_headers(host))
        assert_error_envelope(
            refused,
            status_code=401,
            code=ErrorCode.unauthorized,
            message=AGENT_UNAUTHORIZED_MESSAGE,
        )
        if attempt < 5:
            assert (await read_host_token(db_session, host)).revoked_at is None, (
                f"the token was revoked on failure {attempt}"
            )

    revoked_token = await read_host_token(db_session, host)
    assert revoked_token.revoked_at is not None
    assert (await read_host(db_session, host)).status == HostStatus.auth_failed.value

    sixth = await post_report(client, host, report, token)

    assert_error_envelope(
        sixth,
        status_code=401,
        code=ErrorCode.unauthorized,
        message=AGENT_UNAUTHORIZED_MESSAGE,
    )

    listed = await client.get(HOSTS_PATH, headers=admin_headers)

    assert listed.status_code == 200, listed.text
    shown = {row["id"]: row for row in listed.json()}
    assert shown[host.id]["status"] == HostStatus.auth_failed.value

    rotated = await client.post(f"{HOSTS_PATH}/{host.id}/token", headers=admin_headers)

    assert rotated.status_code == 200, rotated.text
    fresh_token = rotated.json()["agent_token"]
    assert fresh_token != token

    accepted = await post_report(client, host, report, fresh_token)

    assert accepted.status_code == 202, accepted.text
    assert accepted.json() == {"accepted": True, "duplicate": False}
    assert (await read_host(db_session, host)).status == HostStatus.up.value


# --------------------------------------------------------------------------------------
# A revocation that overlaps a host delete
# --------------------------------------------------------------------------------------
#
# The fifth consecutive failure writes the revocation in two halves: the host's
# ``host_tokens`` row is revoked and ``hosts.status`` becomes ``auth_failed``. The verifier
# loads those two rows without a row lock and then spends tens of milliseconds in argon2id
# on a worker thread, so an administrator's ``DELETE /hosts/{id}`` can commit inside that
# window and take both rows with it (``hosts.id`` cascades, plan 0.7.2). A revocation
# staged as ORM attribute writes would then flush an UPDATE matching no row, which
# SQLAlchemy answers with StaleDataError and the API answers ``500 internal_error`` — an
# authentication refusal reported as a server defect (plan 0.14.1). The refusal is the
# uniform ``401`` whether or not the host still exists, because a deleted host's credential
# can never authenticate again (plan 0.4.2).

# How long the paused verification is held and how long the test waits for it to be
# reached, in seconds. A bound rather than a wait: the handshake releases the verification
# the moment the delete has committed, so a healthy run pays nothing and a broken one fails
# rather than hanging the suite.
_REVOCATION_PAUSE_SECONDS = 5.0


async def test_a_revocation_overlapping_a_host_delete_answers_401_never_500(
    client: httpx.AsyncClient,
    app_instance: FastAPI,
    db_engine: AsyncEngine,
    admin_headers: dict[str, str],
    make_host: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A fifth wrong token whose host is deleted mid-digest answers 401, never a 500.

    The delete commits while the agent's argon2id verification is held on its worker
    thread — the window in which the credential's rows are loaded but not yet revoked — and
    the refusal that follows is still the one ``401``: an authentication answer, not
    ``500 internal_error``.
    """
    host, _token = await make_host()
    report = make_report(host, sequence=1)
    for _ in range(MAX_AUTH_FAILURES - 1):
        auth_failures.record_failure(host.id)

    # One session per request: the shared application hands every request the test's one
    # session, which would put the agent's request and the delete on one connection and one
    # transaction, so the delete could not commit inside the paused verification.
    factory = async_sessionmaker(bind=db_engine, expire_on_commit=False)

    async def _per_request_session() -> AsyncIterator[AsyncSession]:
        """Yield one session per request, rolled back on any exception as ``get_session``."""
        async with factory() as session:
            try:
                yield session
            except BaseException:
                await session.rollback()
                raise

    app_instance.dependency_overrides[get_session] = _per_request_session

    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    release = threading.Event()
    original_verify = deps_module.verify_agent_token

    def _gated_verify(token: str, token_hash: str) -> bool:
        """Signal the pause, wait to be released, then verify the presented token."""
        loop.call_soon_threadsafe(entered.set)
        if not release.wait(timeout=_REVOCATION_PAUSE_SECONDS):
            raise AssertionError("the test never released the paused token verification")
        return original_verify(token, token_hash)

    monkeypatch.setattr(deps_module, "verify_agent_token", _gated_verify)

    task = asyncio.create_task(post_report(client, host, report, wrong_agent_headers(host)))
    try:
        await asyncio.wait_for(entered.wait(), timeout=_REVOCATION_PAUSE_SECONDS)
        deleted = await client.request("DELETE", f"{HOSTS_PATH}/{host.id}", headers=admin_headers)
    finally:
        release.set()
        refused = await asyncio.wait_for(task, timeout=_REVOCATION_PAUSE_SECONDS)

    assert deleted.status_code == 204, deleted.text
    assert_error_envelope(
        refused,
        status_code=401,
        code=ErrorCode.unauthorized,
        message=AGENT_UNAUTHORIZED_MESSAGE,
    )
    assert auth_failures.failures(host.id) == MAX_AUTH_FAILURES
    # The delete committed the cascade: the host row and its token row are both gone, so
    # there was nothing left for the revocation to write.
    async with db_engine.connect() as probe:
        hosts_left = await probe.scalar(
            sa.select(sa.func.count()).select_from(Host).where(Host.id == host.id)
        )
        tokens_left = await probe.scalar(
            sa.select(sa.func.count()).select_from(HostToken).where(HostToken.host_id == host.id)
        )
    assert (hosts_left, tokens_left) == (0, 0)


async def test_the_host_id_header_is_required_and_must_name_the_tokens_own_host(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    fake_influx: Any,
    db_session: AsyncSession,
) -> None:
    """Three refusals: no host header, another host's id, and a body naming another host.

    The agent token authenticates one host (plan 0.4.2), so it is only half the credential —
    the header names the host it belongs to and the pair must agree, and a report whose body
    claims a different host is refused rather than attributed to the host that presented the
    token. Nothing is written in any of the three cases.
    """
    host, token = await make_host()
    other, _other_token = await make_host()
    report = make_report(host, sequence=1)

    without_header = await post_report(client, host, report, {"Authorization": f"Bearer {token}"})

    assert_error_envelope(
        without_header,
        status_code=401,
        code=ErrorCode.unauthorized,
        message=AGENT_UNAUTHORIZED_MESSAGE,
    )

    foreign_header = await post_report(client, host, report, agent_headers(other, token))

    assert_error_envelope(
        foreign_header,
        status_code=401,
        code=ErrorCode.unauthorized,
        message=AGENT_UNAUTHORIZED_MESSAGE,
    )

    claimed_elsewhere = wire_body(report)
    claimed_elsewhere["host_id"] = other.id
    mismatched = await post_report(client, other, claimed_elsewhere, agent_headers(host, token))

    assert_error_envelope(
        mismatched,
        status_code=403,
        code=ErrorCode.forbidden,
        message="the report names a host other than the authenticated agent",
    )
    assert fake_influx.batches == []
    for candidate in (host, other):
        assert (await read_host(db_session, candidate)).last_report_at is None


async def test_the_two_authentication_schemes_do_not_admit_one_another(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    fake_influx: Any,
    admin_headers: dict[str, str],
) -> None:
    """A dashboard access JWT is refused on the agent route, and an agent token on ``GET /hosts``.

    Plan 0.7.3's separation is structural — two tables, two verifiers — and it has to hold
    in both directions: the agent route must not be a way for a human session to write
    samples, and the dashboard must not accept a credential that lives on every host.
    """
    host, token = await make_host()
    report = make_report(host, sequence=1)

    as_dashboard_user = await post_report(client, host, report, admin_headers)

    assert_error_envelope(
        as_dashboard_user,
        status_code=401,
        code=ErrorCode.unauthorized,
        message=AGENT_UNAUTHORIZED_MESSAGE,
    )
    assert fake_influx.batches == []

    as_agent = await client.get(HOSTS_PATH, headers=agent_headers(host, token))

    assert_error_envelope(
        as_agent,
        status_code=401,
        code=ErrorCode.unauthorized,
    )


async def test_an_unsupported_schema_version_is_a_validation_error(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    fake_influx: Any,
) -> None:
    """A report whose ``schema_version`` this backend cannot read is refused ``422``.

    The version is validated before a handler runs, so an incompatible agent is a visible
    rejection rather than a payload the control plane misreads, and no sample is written.
    """
    host, token = await make_host()
    payload = wire_body(make_report(host, sequence=1))
    payload["schema_version"] = 2

    response = await post_report(client, host, payload, token)

    error = assert_error_envelope(
        response,
        status_code=422,
        code=ErrorCode.validation_error,
    )
    assert "schema_version" in error["details"]["fields"]
    assert fake_influx.batches == []


@pytest.mark.parametrize(
    ("mutation", "expected_field"),
    [
        pytest.param("missing-sequence", "sequence", id="missing-sequence"),
        pytest.param("not-a-timestamp", "collected_at", id="collected_at-unparseable"),
    ],
)
async def test_a_malformed_report_body_is_a_validation_error(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    fake_influx: Any,
    mutation: str,
    expected_field: str,
) -> None:
    """A body the wire contract cannot read answers ``422 validation_error`` by field name.

    The envelope keeps pydantic's message keyed by the field so the dashboard and the agent
    both learn what was wrong without the response echoing what was sent.
    """
    host, token = await make_host()
    payload = wire_body(make_report(host, sequence=1))
    if mutation == "missing-sequence":
        payload.pop("sequence")
    else:
        payload["collected_at"] = mutation

    response = await post_report(client, host, payload, token)

    error = assert_error_envelope(response, status_code=422, code=ErrorCode.validation_error)
    assert expected_field in error["details"]["fields"]
    assert fake_influx.batches == []


async def test_a_nan_metric_is_refused_at_the_boundary(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    fake_influx: Any,
) -> None:
    """A NaN reading is refused ``422`` rather than written into a series every chart reads.

    ``allow_inf_nan=False`` on the metric models is what stops a broken host's arithmetic
    from poisoning every aggregate computed over its CPU series (plan 0.7.2), so the body
    is refused before a point is built. The request body is serialised by the standard
    library rather than by ``httpx``'s ``json=`` argument, which refuses to encode a
    non-finite float at all: a NaN can still reach this endpoint from an agent whose own
    encoder is less careful, which is why the boundary must refuse it.
    """
    host, token = await make_host()
    payload = wire_body(make_report(host, sequence=1))
    payload["metrics"]["cpu"]["usage_user"] = float("nan")

    response = await client.post(
        REPORTS_PATH,
        content=json.dumps(payload).encode("utf-8"),
        headers={**agent_headers(host, token), "Content-Type": "application/json"},
    )

    error = assert_error_envelope(response, status_code=422, code=ErrorCode.validation_error)
    assert error["details"]["fields"]
    assert set(error["details"]["fields"]) & {"usage_user", "cpu", "metrics"}
    assert fake_influx.batches == []


async def test_the_eleventh_report_in_a_minute_is_rate_limited_per_host(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_report: Callable[..., AgentReport],
    frozen_limiter: Limiter,
) -> None:
    """Ten reports a minute pass, the eleventh is ``429`` with ``Retry-After``.

    The budget is published per host (plan 0.7.3) and drawn from a bucket keyed on the
    authenticated host id, so one host spending its whole allowance cannot slow its
    neighbours: the second host's report is accepted. The limiter's clock is the injected
    one, which makes the burst the exact test of the published budget rather than of how
    long the requests took.
    """
    assert deps_module.AGENT_REPORTS_LIMIT[0] == PUBLISHED_REPORTS_PER_MINUTE
    host, token = await make_host()
    other, other_token = await make_host()

    for sequence in range(PUBLISHED_REPORTS_PER_MINUTE):
        accepted = await post_report(client, host, make_report(host, sequence=sequence), token)
        assert accepted.status_code == 202, accepted.text

    throttled = await post_report(
        client,
        host,
        make_report(host, sequence=PUBLISHED_REPORTS_PER_MINUTE),
        token,
    )

    error = assert_error_envelope(throttled, status_code=429, code=ErrorCode.rate_limited)
    assert int(throttled.headers["Retry-After"]) >= 1
    assert error["details"]["retry_after"] >= 1

    unaffected = await post_report(client, other, make_report(other, sequence=1), other_token)

    assert unaffected.status_code == 202, unaffected.text
    # One bucket per host: the two hosts drew on the same published limit, keyed apart.
    assert frozen_limiter.size() == 2


# --------------------------------------------------------------------------------------
# Phase 6 — log ingest: the current day partition, refusal and the published limit
# --------------------------------------------------------------------------------------


async def test_a_log_batch_lands_in_the_day_partition_and_is_searchable(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_log_source: Callable[..., Any],
    admin_headers: dict[str, str],
    log_day: datetime,
    db_session: AsyncSession,
) -> None:
    """A batch for the host's own enabled source answers ``202`` and comes back through the API.

    Three facts, each observable rather than assumed: the lines are stored with their own
    ``ts``, ``level`` and ``message`` and are returned newest-first by the same search an
    operator uses; they sit in the partition of the current UTC day, which the parent's
    ``tableoid`` names; and the full-text vector the migration's trigger writes is what
    makes ``q=timeout`` match, since nothing else in the query looks at the message text.
    """
    host, token = await make_host()
    source = await make_log_source(host, name="app", path="/var/log/fleetview/app.log")
    lines = [
        {"ts": log_day, "level": "error", "message": "payment gateway timeout after 30s"},
        {
            "ts": log_day + timedelta(seconds=1),
            "level": "info",
            "message": "checkout latched evt=1001",
        },
        {
            "ts": log_day + timedelta(seconds=2),
            "level": "warn",
            "message": "retry scheduled for the payment gateway",
        },
    ]

    response = await post_log_batch(client, host, log_batch(host, int(source.id), lines), token)

    assert response.status_code == 202, response.text
    assert response.content == b""

    page = await client.get(
        LOG_SEARCH_PATH,
        params={"host_id": host.id, "source_id": int(source.id)},
        headers=admin_headers,
    )

    assert page.status_code == 200, page.text
    body = page.json()
    assert body["next_cursor"] is None
    items = body["items"]
    assert [item["message"] for item in items] == [
        lines[2]["message"],
        lines[1]["message"],
        lines[0]["message"],
    ]
    assert [item["level"] for item in items] == ["warn", "info", "error"]
    assert [datetime.fromisoformat(item["ts"]).astimezone(UTC) for item in items] == [
        log_day + timedelta(seconds=2),
        log_day + timedelta(seconds=1),
        log_day,
    ]
    assert {item["source"] for item in items} == {"app"}
    assert {item["host_id"] for item in items} == {host.id}

    expected_partition = await logs.partition_name(db_session, log_day.date())
    holders = (
        (
            await db_session.execute(
                sa.text(
                    "SELECT DISTINCT child.relname "
                    "FROM log_entries AS entry "
                    "JOIN pg_class AS child ON child.oid = entry.tableoid "
                    "WHERE entry.host_id = :host_id"
                ),
                {"host_id": host.id},
            )
        )
        .scalars()
        .all()
    )
    assert list(holders) == [expected_partition]
    assert log_day.date().strftime("%Y%m%d") in expected_partition

    hit = await client.get(
        LOG_SEARCH_PATH,
        params={"host_id": host.id, "q": "timeout"},
        headers=admin_headers,
    )

    assert hit.status_code == 200, hit.text
    assert [item["message"] for item in hit.json()["items"]] == [lines[0]["message"]]

    miss = await client.get(
        LOG_SEARCH_PATH,
        params={"host_id": host.id, "q": "kubernetes"},
        headers=admin_headers,
    )

    assert miss.status_code == 200, miss.text
    assert miss.json() == {"items": [], "next_cursor": None}


@pytest.mark.parametrize("dropped", [0, 3])
async def test_an_accepted_log_batch_logs_its_outcome_at_debug_and_dropped_lines_at_warn(
    dropped: int,
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_log_source: Callable[..., Any],
    log_day: datetime,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """An accepted batch writes one DEBUG record, and a non-zero ``dropped`` adds one WARN.

    Sixty batches a minute per host (plan 0.7.3) makes this the highest-frequency record on
    the ingest path, so it is DEBUG like :mod:`app.services.ingest`'s per-report outcome and
    writes no INFO record. The host, source, inserted and dropped values are structured
    fields, never prose a collector has to parse (plan 0.14.1); the lines the agent's ring
    discarded are the one thing here an operator must see, so they warn once.
    """
    host, token = await make_host()
    source = await make_log_source(host, name="app")
    lines = [
        {"ts": log_day, "level": "info", "message": "first line"},
        {"ts": log_day + timedelta(seconds=1), "level": "info", "message": "second line"},
    ]

    with caplog.at_level(logging.DEBUG, logger="app.api.routes_agent"):
        response = await post_log_batch(
            client,
            host,
            log_batch(host, int(source.id), lines, dropped=dropped),
            token,
        )

    assert response.status_code == 202, response.text
    records = [record for record in caplog.records if record.name == "app.api.routes_agent"]
    assert [record for record in records if record.levelno == logging.INFO] == []
    outcomes = [record for record in records if record.levelno == logging.DEBUG]
    assert len(outcomes) == 1
    outcome = outcomes[0]
    assert outcome.host_id == host.id
    assert outcome.source_id == int(source.id)
    assert outcome.inserted == len(lines)
    assert outcome.dropped == dropped
    warnings = [record for record in records if record.levelno == logging.WARNING]
    if dropped == 0:
        assert warnings == []
    else:
        assert len(warnings) == 1
        assert warnings[0].getMessage() == f"agent log batch dropped {dropped} line(s)"
        assert warnings[0].host_id == host.id
        assert warnings[0].source_id == int(source.id)
        assert warnings[0].dropped == dropped


async def test_a_batch_for_another_hosts_source_is_refused_and_stores_nothing(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_log_source: Callable[..., Any],
    log_day: datetime,
    db_session: AsyncSession,
) -> None:
    """A host cannot inject lines into a source it does not own, and nothing is inserted.

    The source is resolved by ``(id, host_id)``, so an agent that names another host's
    ``source_id`` finds no source of its own and the batch is refused with the same answer
    an unknown source gets.
    """
    owner, _owner_token = await make_host()
    source = await make_log_source(owner, name="app")
    intruder, intruder_token = await make_host()

    response = await post_log_batch(
        client,
        intruder,
        log_batch(intruder, int(source.id), [{"ts": log_day, "message": "injected line"}]),
        intruder_token,
    )

    assert_error_envelope(
        response,
        status_code=404,
        code=ErrorCode.not_found,
        message="log source not found",
    )
    assert await count_log_lines(db_session) == 0


async def test_a_batch_for_a_disabled_source_is_refused_and_stores_nothing(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_log_source: Callable[..., Any],
    log_day: datetime,
    db_session: AsyncSession,
) -> None:
    """An administrator's disabled source accepts no shipped lines either.

    Enforcement is the store's, so the refusal is the same one an unknown source gets and
    the agent's batch is dropped rather than stored where a search would find it.
    """
    host, token = await make_host()
    source = await make_log_source(host, name="app", enabled=False)

    response = await post_log_batch(
        client,
        host,
        log_batch(host, int(source.id), [{"ts": log_day, "message": "unwanted line"}]),
        token,
    )

    assert_error_envelope(
        response,
        status_code=404,
        code=ErrorCode.not_found,
        message="log source not found",
    )
    assert await count_log_lines(db_session) == 0


async def test_an_unrecognised_line_format_is_stored_as_info(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_log_source: Callable[..., Any],
    operator_headers: dict[str, str],
    log_day: datetime,
) -> None:
    """A line in no recognised format is filed as ``info`` rather than refused or guessed at.

    The level is a heuristic over the line with an ``info`` fallback (plan 0.4.8): the
    alternative is losing a line an operator needs. The declared field is left blank here so
    the heuristic itself is what runs, and the neighbouring ``warn`` line proves the filter
    tells the two apart.
    """
    host, token = await make_host()
    source = await make_log_source(
        host,
        name="access",
        path="/var/log/nginx/access.log",
        allowed_root="/var/log/nginx",
    )
    lines = [
        {"ts": log_day, "level": "", "message": _UNCLASSIFIABLE_LINE},
        {"ts": log_day + timedelta(seconds=1), "level": "warn", "message": "disk almost full on /"},
    ]

    accepted = await post_log_batch(client, host, log_batch(host, int(source.id), lines), token)

    assert accepted.status_code == 202, accepted.text

    as_info = await client.get(
        LOG_SEARCH_PATH,
        params={"host_id": host.id, "level": "info"},
        headers=operator_headers,
    )

    assert as_info.status_code == 200, as_info.text
    assert [(item["level"], item["message"]) for item in as_info.json()["items"]] == [
        ("info", _UNCLASSIFIABLE_LINE)
    ]

    as_warn = await client.get(
        LOG_SEARCH_PATH,
        params={"host_id": host.id, "level": "warn"},
        headers=operator_headers,
    )

    assert as_warn.status_code == 200, as_warn.text
    assert [item["message"] for item in as_warn.json()["items"]] == [lines[1]["message"]]


async def test_the_sixty_first_log_batch_in_a_minute_is_rate_limited_per_host(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_log_source: Callable[..., Any],
    frozen_limiter: Limiter,
    log_day: datetime,
) -> None:
    """Sixty batches a minute pass, the sixty-first is ``429`` with ``Retry-After``.

    The log budget is its own published limit (plan 0.7.3) and its own bucket, keyed on the
    authenticated host id, so a host at its ceiling leaves every other host's batches
    accepted.
    """
    assert deps_module.AGENT_LOGS_LIMIT[0] == PUBLISHED_LOG_BATCHES_PER_MINUTE
    host, token = await make_host()
    source = await make_log_source(host, name="app")
    other, other_token = await make_host()
    other_source = await make_log_source(other, name="app")
    batch = log_batch(host, int(source.id), [{"ts": log_day, "message": "one line per batch"}])

    for index in range(PUBLISHED_LOG_BATCHES_PER_MINUTE):
        accepted = await post_log_batch(client, host, batch, token)
        assert accepted.status_code == 202, f"batch {index}: {accepted.text}"

    throttled = await post_log_batch(client, host, batch, token)

    error = assert_error_envelope(throttled, status_code=429, code=ErrorCode.rate_limited)
    assert int(throttled.headers["Retry-After"]) >= 1
    assert error["details"]["retry_after"] >= 1

    unaffected = await post_log_batch(
        client,
        other,
        log_batch(other, int(other_source.id), [{"ts": log_day, "message": "another host"}]),
        other_token,
    )

    assert unaffected.status_code == 202, unaffected.text
    # One bucket per host: the two hosts drew on the same published limit, keyed apart.
    assert frozen_limiter.size() == 2
