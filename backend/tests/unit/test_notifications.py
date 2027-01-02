"""Unit tests for the notification dispatcher in ``app.services.notifications``.

``app.services.notifications`` is the bulkhead of plan 0.4.6: a bounded queue, a
worker and a circuit breaker per channel, adapters that raise and a worker that
decides whether to try again. Its docstrings are the specification, and this
suite pins them without a database, a network or a real sleep:

* the constants are the plan's numbers, and the public surface is the one
  ``app.services.alerting`` and ``app.main`` call;
* ``enqueue`` writes a ``queued`` row and hands the job to the channel's queue,
  never touching an adapter, and fails the row when the queue is full;
* repeat suppression lives in ``notification_state``: a repeat of the same state
  inside ``repeat_interval_seconds`` increments ``suppressed_count`` and writes
  no delivery row, a state change sends again, the schema's 60-second floor is
  honoured, and the audit table is never consulted to decide any of it;
* a disabled channel produces no row and a warning, a silenced instance and an
  empty channel list produce nothing at all;
* the worker records ``sent`` with its attempt count and latency and advances
  ``notification_state``; a 429 waits the ``Retry-After`` delay rather than
  failing the row; a 4xx other than 429 stops after one attempt; a 5xx is
  retried three times and the email channel is unaffected by it;
* five consecutive failures open a channel's breaker for 60 seconds, the opening
  logs one WARNING naming the channel, its failure count and the cooldown, the
  next job is recorded ``circuit_open`` with no adapter call, a failed probe after
  the cooldown re-opens it for another minute, a success closes it, and one
  channel's open breaker leaves the other sending;
* the two channels are separate bulkheads: an email attempt hanging on its relay
  does not delay a Slack post, and an unexpected failure in one worker leaves the
  other delivering;
* Slack posts are serialised a second apart on the injected clock, and the email
  worker never waits on that gate;
* the content builders render the four documented labels, the exact subject, an
  escaped plain and HTML body and a Slack payload under the size cap;
* no webhook URL or SMTP password reaches a log line or ``.error``;
* ``stop`` fails every still-queued row with ``error="shutdown"`` inside its
  budget, cancels a worker stuck in a slow relay just as promptly, and the worker
  loop survives an unexpected exception;
* every failure writer stamps ``sent_at`` — the terminal timestamp the 30-day
  retention window ages a row out by — and every recording write takes the row
  lock a host delete's cascade would otherwise win.

The session is a fake that records rows and answers the module's two queries,
the SMTP and Slack transports are scripted stubs, and ``notifications.monotonic``
and ``notifications.sleeper`` are replaced by a fake clock whose sleeper records
each delay and advances that clock by it. Each double is a peer of the dispatcher
— a persistence edge, a network edge or the timing edge — and never the unit under
test: ``enqueue``, the dedup decision, the retry classification, the backoff, the
Slack gate and the breaker are the real code. Persistence across a real session
belongs to ``backend/tests/integration/test_notifications.py``.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import subprocess
import sys
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.message import EmailMessage
from email.utils import format_datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import aiosmtplib
import httpx
import pytest

from app.db.models import (
    AlertInstance,
    DeliveryStatus,
    NotificationDelivery,
    NotificationState,
)
from app.schemas.alerts import AlertInstanceRead, AlertRuleRead, ChannelConfig
from app.services import notifications
from app.services.notifications import (
    ATTEMPT_TIMEOUT_SECONDS,
    BACKOFF_SECONDS,
    BREAKER_COOLDOWN_SECONDS,
    BREAKER_THRESHOLD,
    CHANNELS,
    EMAIL,
    JITTER_FRACTION,
    MAX_ATTEMPTS,
    QUEUE_SIZE,
    SLACK,
    SLACK_MIN_INTERVAL_SECONDS,
    DeliveryJob,
    RuleFacts,
    build_html_body,
    build_plain_body,
    build_slack_payload,
    build_subject,
    deliver_email,
    deliver_slack,
    display_label,
    enqueue,
)

# The checkout's backend root: the working directory of the subprocess that
# proves the module imports with no environment and touches no store.
BACKEND_ROOT = Path(__file__).resolve().parents[2]

HOST_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7F"
INSTANCE_ID = 42
RULE_ID = 7
FIRST_SEEN = datetime(2026, 5, 4, 10, 12, 0, tzinfo=UTC)
OCCURRED = datetime(2026, 5, 4, 10, 15, 0, tzinfo=UTC)
NOW = datetime(2026, 5, 4, 10, 15, 0, tzinfo=UTC)

PUBLIC_URL = "http://127.0.0.1:20180"
# Assembled at run time so no credential-shaped literal sits in the file.
_WEBHOOK_PATH = "unit-" + "webhook-" + "secret"
WEBHOOK_URL = f"http://127.0.0.1:20185/webhook/{_WEBHOOK_PATH}"
SMTP_PASSWORD = "unit-" + "smtp-" + "secret"
RECIPIENT = "ops@example.com"


# --------------------------------------------------------------------------- fakes


class _Clock:
    """A fake monotonic clock whose sleeper records and advances each delay."""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = start
        self.delays: list[float] = []

    def monotonic(self) -> float:
        return self.now

    async def sleep(self, delay: float) -> None:
        self.delays.append(delay)
        self.now += delay


class _Result:
    """The slice of a SQLAlchemy result this module reads."""

    def __init__(self, items: Sequence[Any]) -> None:
        self._items = list(items)

    def scalar_one_or_none(self) -> Any:
        return self._items[0] if self._items else None

    def scalars(self) -> _Result:
        return self

    def all(self) -> list[Any]:
        return list(self._items)


class _FakeSession:
    """A session that records rows, assigns ids on flush and answers the queries.

    ``select(NotificationState)`` is answered from the prepared state rows,
    matched on the bound ``instance_id`` and ``channel`` parameters, and
    ``select(NotificationDelivery)`` from the recorded deliveries — filtered to
    the queued ones when the statement asks for a status, which is the only
    delivery query this module issues.

    ``get`` answers the delivery rows and the alert instance row the recorder
    locks: ``instance_exists=False`` is a host delete that has already committed,
    and every call is recorded with its options so a test can assert the row lock
    the recording transaction takes.
    """

    def __init__(
        self, states: Sequence[NotificationState] = (), *, instance_exists: bool = True
    ) -> None:
        self.deliveries: dict[int, NotificationDelivery] = {}
        self.states: list[NotificationState] = list(states)
        self.pending: list[NotificationDelivery] = []
        self.flushed_ids: set[int] = set()
        self.flushes = 0
        self.statements: list[Any] = []
        self.instance_exists = instance_exists
        self.get_calls: list[tuple[Any, Any, dict[str, Any]]] = []
        self._next_id = 0

    def add(self, row: Any) -> None:
        if isinstance(row, NotificationDelivery):
            self.pending.append(row)
        elif isinstance(row, NotificationState):
            self.states.append(row)
        else:
            raise AssertionError(f"unexpected row type {type(row).__name__}")

    async def flush(self) -> None:
        self.flushes += 1
        for row in self.pending:
            if row.id is None:
                self._next_id += 1
                row.id = self._next_id
            self.deliveries[row.id] = row
            self.flushed_ids.add(row.id)
        self.pending.clear()

    async def get(self, model: Any, ident: Any, **kwargs: Any) -> Any:
        self.get_calls.append((model, ident, dict(kwargs)))
        if model is NotificationDelivery:
            return self.deliveries.get(ident)
        if model is AlertInstance:
            return SimpleNamespace(id=ident) if self.instance_exists else None
        raise AssertionError(f"unexpected get for {getattr(model, '__name__', model)}")

    async def execute(self, statement: Any) -> _Result:
        self.statements.append(statement)
        descriptions = getattr(statement, "column_descriptions", [])
        entity = descriptions[0].get("entity") if descriptions else None
        if entity is NotificationState:
            return _Result(self._matching_states(statement))
        if entity is NotificationDelivery:
            rows = list(self.deliveries.values())
            if "notification_deliveries.status" in str(statement):
                rows = [row for row in rows if str(row.status) == DeliveryStatus.queued]
            return _Result(rows)
        return _Result(())

    def _matching_states(self, statement: Any) -> list[NotificationState]:
        params = list(statement.compile().params.values())
        return [
            state
            for state in self.states
            if state.instance_id in params and state.channel in params
        ]

    @property
    def rows(self) -> list[NotificationDelivery]:
        """Every delivery row in creation order."""
        return [self.deliveries[key] for key in sorted(self.deliveries)]


class _FakeResponse:
    """The parts of an ``httpx.Response`` the Slack adapter reads."""

    def __init__(self, status_code: int = 200, headers: dict[str, str] | None = None) -> None:
        self.status_code = status_code
        self.headers = dict(headers or {})


class _SlackStub:
    """A scripted stand-in for ``httpx.AsyncClient``: records posts, replays replies."""

    def __init__(self, *responses: Any) -> None:
        self.responses: list[Any] = list(responses) or [_FakeResponse(200)]
        self.calls: list[dict[str, Any]] = []
        self.timeouts: list[Any] = []

    def client_factory(self, **kwargs: Any) -> Any:
        self.timeouts.append(kwargs.get("timeout"))
        stub = self

        class _Client:
            async def __aenter__(self) -> _Client:
                return self

            async def __aexit__(self, *_exc: object) -> None:
                return None

            async def post(self, url: str, json: Any = None) -> _FakeResponse:
                stub.calls.append({"url": url, "json": json})
                reply = stub.responses.pop(0) if stub.responses else _FakeResponse(200)
                if isinstance(reply, BaseException):
                    raise reply
                if isinstance(reply, _FakeResponse):
                    return reply
                raise AssertionError(f"unexpected scripted reply {reply!r}")

        return _Client()


class _SmtpStub:
    """A scripted stand-in for ``aiosmtplib.send``: records messages, replays errors."""

    def __init__(self, *responses: Any) -> None:
        self.responses: list[Any] = list(responses)
        self.messages: list[EmailMessage] = []
        self.kwargs: list[dict[str, Any]] = []

    async def send(self, message: Any, /, **kwargs: Any) -> None:
        self.kwargs.append(dict(kwargs))
        if isinstance(message, EmailMessage):
            self.messages.append(message)
        if self.responses:
            reply = self.responses.pop(0)
            if isinstance(reply, BaseException):
                raise reply


@dataclass
class _Wiring:
    """One test's session, settings and scripted transports."""

    session: _FakeSession
    settings: SimpleNamespace
    smtp: _SmtpStub
    slack: _SlackStub


def _settings(**overrides: Any) -> SimpleNamespace:
    """A configuration with both channels enabled, overridable per test."""
    values: dict[str, Any] = {
        "smtp_host": "mailpit",
        "smtp_port": 1025,
        "smtp_starttls": False,
        "smtp_username": None,
        "smtp_password": SMTP_PASSWORD,
        "smtp_from": "alerts@fleetview.local",
        "slack_webhook_url": WEBHOOK_URL,
        "public_url": PUBLIC_URL,
        "email_channel_enabled": True,
        "slack_channel_enabled": True,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def _instance(**overrides: Any) -> AlertInstanceRead:
    """A firing alert instance for the CPU rule, overridable per test."""
    values: dict[str, Any] = {
        "id": INSTANCE_ID,
        "host_id": HOST_ID,
        "rule_id": RULE_ID,
        "target": "",
        "state": "firing",
        "severity": "critical",
        "started_at": FIRST_SEEN,
        "value": 93.2,
    }
    values.update(overrides)
    return AlertInstanceRead(**values)


def _rule(**overrides: Any) -> AlertRuleRead:
    """The seeded CPU rule (``> 90%``, two breaches, both channels)."""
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
        "channels": [EMAIL, SLACK],
        "channel_config": ChannelConfig(recipients=[RECIPIENT]),
        "repeat_interval_seconds": 3600,
        "enabled": True,
    }
    values.update(overrides)
    return AlertRuleRead(**values)


def _facts(**overrides: Any) -> RuleFacts:
    """The primitives ``_rule()`` above reduces to."""
    values: dict[str, Any] = {
        "name": "High CPU",
        "metric": "cpu.usage_total",
        "comparison": "gt",
        "threshold": 90.0,
        "unit": "%",
        "target": "",
        "severity": "critical",
        "repeat_interval_seconds": 3600,
    }
    values.update(overrides)
    return RuleFacts(**values)


def _job(**overrides: Any) -> DeliveryJob:
    """A firing email job for the CPU rule."""
    values: dict[str, Any] = {
        "delivery_id": 11,
        "instance": _instance(),
        "rule": _facts(),
        "host_name": "web-1",
        "channel": EMAIL,
        "event_type": "firing",
        "recipients": (RECIPIENT,),
        "value": 93.2,
        "first_seen_at": FIRST_SEEN,
        "occurred_at": OCCURRED,
    }
    values.update(overrides)
    return DeliveryJob(**values)


def _state(**overrides: Any) -> NotificationState:
    """A ``notification_state`` row that sent 30 s before ``NOW`` for ``firing``."""
    values: dict[str, Any] = {
        "instance_id": INSTANCE_ID,
        "channel": EMAIL,
        "last_sent_at": NOW - timedelta(seconds=30),
        "last_status": "firing",
        "suppressed_count": 2,
    }
    values.update(overrides)
    return NotificationState(**values)


def _host(name: str = "web-1") -> SimpleNamespace:
    """A host row-like object carrying the one attribute a message needs."""
    return SimpleNamespace(name=name)


class _WatchingQueue(asyncio.Queue):
    """A channel queue that records whether the job's row had been flushed."""

    def __init__(self, session: _FakeSession) -> None:
        super().__init__(maxsize=QUEUE_SIZE)
        self.session = session
        self.row_was_flushed: bool | None = None

    def put_nowait(self, item: DeliveryJob) -> None:
        self.row_was_flushed = item.delivery_id in self.session.flushed_ids
        super().put_nowait(item)


def _popped(channel: str) -> DeliveryJob:
    """Take the one job waiting on a channel's queue, balancing its task count."""
    queue = notifications._queues[channel]
    job = queue.get_nowait()
    queue.task_done()
    return job


# ------------------------------------------------------------------------ fixtures


@pytest.fixture(autouse=True)
def clock(monkeypatch: pytest.MonkeyPatch) -> _Clock:
    """Replace the injectable clock and sleeper so nothing waits for real.

    Local to this module rather than ``tests/conftest.py``'s ``Clock``: what the module
    injects is ``notifications.monotonic`` — the float instant its breaker cooldown,
    Slack gate and latency measure read — beside the recording sleeper, and a datetime
    clock drives neither. The name matches conftest's because the module under test
    calls the pair a clock; nothing in this module reads the datetime one.
    """
    fake = _Clock()
    monkeypatch.setattr(notifications, "monotonic", fake.monotonic)
    monkeypatch.setattr(notifications, "sleeper", fake.sleep)
    return fake


@pytest.fixture(autouse=True)
async def _isolated() -> AsyncIterator[None]:
    """Start and end every test from clean module state with no worker running."""
    notifications.reset_notifications()
    notifications._tasks.clear()
    yield
    tasks = list(notifications._tasks)
    notifications._tasks.clear()
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    notifications.reset_notifications()


@pytest.fixture
def wire(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Build a test's session, settings patch and scripted transports on demand."""

    def _build(
        *,
        states: Sequence[NotificationState] = (),
        instance_exists: bool = True,
        settings: SimpleNamespace | None = None,
        smtp: _SmtpStub | None = None,
        slack: _SlackStub | None = None,
    ) -> _Wiring:
        session = _FakeSession(states=states, instance_exists=instance_exists)

        @asynccontextmanager
        async def scope() -> AsyncIterator[_FakeSession]:
            yield session

        configured = settings if settings is not None else _settings()
        smtp_stub = smtp if smtp is not None else _SmtpStub()
        slack_stub = slack if slack is not None else _SlackStub()
        monkeypatch.setattr(notifications, "session_scope", scope)
        monkeypatch.setattr(notifications, "get_settings", lambda: configured)
        monkeypatch.setattr(aiosmtplib, "send", smtp_stub.send)
        monkeypatch.setattr(httpx, "AsyncClient", slack_stub.client_factory)
        return _Wiring(session, configured, smtp_stub, slack_stub)

    return _build


@pytest.fixture
def configured(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """Patch the module's configuration alone, for the pure content builders."""
    settings = _settings()
    monkeypatch.setattr(notifications, "get_settings", lambda: settings)
    return settings


def _real_settings(monkeypatch: pytest.MonkeyPatch) -> Any:
    """A real ``Settings`` built from environment values, secrets and all.

    Unlike the ``SimpleNamespace`` the other tests use, this one runs
    ``Settings.model_post_init``, which registers the SMTP password and the
    webhook URL as known secrets for :func:`app.settings.redact` — the state the
    production process is in when a redaction is asserted.
    """
    from app.settings import Settings

    values = {
        "FLEETVIEW_JWT_SECRET": "unit-" + "jwt-" + "x" * 32,
        "FLEETVIEW_AGENT_TOKEN_PEPPER": "unit-" + "pepper-" + "x" * 32,
        "FLEETVIEW_DATABASE_URL": (
            "postgresql+asyncpg://fleetview:fleetview@127.0.0.1:20181/fleetview"
        ),
        "FLEETVIEW_INFLUX_URL": "http://127.0.0.1:20182",
        "FLEETVIEW_INFLUX_TOKEN": "unit-influx-token",
        "FLEETVIEW_INFLUX_ORG": "fleetview",
        "FLEETVIEW_SMTP_HOST": "mailpit",
        "FLEETVIEW_SMTP_PORT": "1025",
        "FLEETVIEW_SMTP_PASSWORD": SMTP_PASSWORD,
        "FLEETVIEW_SMTP_FROM": "alerts@fleetview.local",
        "FLEETVIEW_SLACK_WEBHOOK_URL": WEBHOOK_URL,
        "FLEETVIEW_PUBLIC_URL": PUBLIC_URL,
    }
    for key, value in values.items():
        monkeypatch.setenv(key, value)
    return Settings()


async def _queued_job(
    wiring: _Wiring, *, channel: str = EMAIL, instance_id: int = INSTANCE_ID
) -> DeliveryJob:
    """Enqueue one job for ``channel`` and take it back off the queue."""
    await enqueue(
        wiring.session,
        instance=_instance(id=instance_id),
        rule=_rule(),
        host=_host(),
        channels=[channel],
        value=93.2,
        now=NOW,
    )
    return _popped(channel)


# ---------------------------------------------------------------------------- enqueue


def test_policy_constants_are_the_plans_numbers() -> None:
    assert (EMAIL, SLACK) == ("email", "slack")
    assert CHANNELS == ("email", "slack")
    assert QUEUE_SIZE == 100
    assert ATTEMPT_TIMEOUT_SECONDS == 10.0
    assert MAX_ATTEMPTS == 3
    assert BACKOFF_SECONDS == (1.0, 2.0, 4.0)
    assert JITTER_FRACTION == 0.2
    assert BREAKER_THRESHOLD == 5
    assert BREAKER_COOLDOWN_SECONDS == 60.0
    assert SLACK_MIN_INTERVAL_SECONDS == 1.0


def test_public_surface_exposes_the_required_names() -> None:
    required = {
        "EMAIL",
        "SLACK",
        "CHANNELS",
        "QUEUE_SIZE",
        "ATTEMPT_TIMEOUT_SECONDS",
        "MAX_ATTEMPTS",
        "BACKOFF_SECONDS",
        "JITTER_FRACTION",
        "BREAKER_THRESHOLD",
        "BREAKER_COOLDOWN_SECONDS",
        "SLACK_MIN_INTERVAL_SECONDS",
        "DeliveryJob",
        "enqueue",
        "start",
        "stop",
        "deliver_email",
        "deliver_slack",
        "build_subject",
        "build_plain_body",
        "build_html_body",
        "build_slack_payload",
        "display_label",
        "reset_notifications",
        "sleeper",
        "monotonic",
        "alert_link",
        "health",
        "ChannelHealth",
        "NotificationHealth",
    }
    assert required <= set(notifications.__all__)
    for name in required:
        assert hasattr(notifications, name), name


async def test_enqueue_queues_one_job_per_channel_and_returns_the_row_ids(
    wire: Any,
) -> None:
    wiring = wire()
    ids = await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=["email", "slack"],
        value=93.2,
        now=NOW,
    )

    assert ids == [1, 2]
    assert [
        (row.channel, row.status, row.recipient, row.attempts) for row in wiring.session.rows
    ] == [
        (EMAIL, DeliveryStatus.queued, RECIPIENT, 0),
        (SLACK, DeliveryStatus.queued, SLACK, 0),
    ]
    assert wiring.smtp.messages == []
    assert wiring.slack.calls == []

    email_job = _popped(EMAIL)
    assert email_job.delivery_id == 1
    assert email_job.channel == EMAIL
    assert email_job.host_name == "web-1"
    assert email_job.event_type == "firing"
    assert email_job.recipients == (RECIPIENT,)
    assert email_job.value == 93.2
    assert email_job.first_seen_at == FIRST_SEEN
    assert email_job.occurred_at == NOW
    assert email_job.rule == _facts()
    assert email_job.instance.id == INSTANCE_ID

    slack_job = _popped(SLACK)
    assert slack_job.delivery_id == 2
    assert slack_job.recipients == ()
    assert slack_job.channel == SLACK


async def test_enqueue_deduplicates_channels_and_ignores_unknown_names(
    wire: Any, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="app.services.notifications")
    wiring = wire()

    ids = await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=["email", "email", "pagerduty", "SLACK", "slack"],
        now=NOW,
    )

    assert ids == [1, 2]
    assert [row.channel for row in wiring.session.rows] == [EMAIL, SLACK]
    assert "pagerduty" in caplog.text


async def test_enqueue_skips_a_disabled_channel_without_writing_a_row(
    wire: Any, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="app.services.notifications")
    wiring = wire(settings=_settings(slack_channel_enabled=False, slack_webhook_url=None))

    ids = await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=["email", "slack"],
        now=NOW,
    )

    assert len(ids) == 1
    assert [row.channel for row in wiring.session.rows] == [EMAIL]
    assert notifications._queues[SLACK].qsize() == 0
    assert notifications._queues[EMAIL].qsize() == 1
    assert "slack" in caplog.text
    assert str(INSTANCE_ID) in caplog.text


async def test_enqueue_skips_a_disabled_email_channel_while_slack_still_delivers(
    wire: Any, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="app.services.notifications")
    wiring = wire(
        settings=_settings(
            smtp_host=None,
            smtp_from=None,
            email_channel_enabled=False,
            smtp_password=None,
        )
    )

    ids = await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=["email", "slack"],
        now=NOW,
    )

    assert ids == [1]
    assert [row.channel for row in wiring.session.rows] == [SLACK]
    assert notifications._queues[EMAIL].qsize() == 0
    assert "email" in caplog.text

    await notifications._process_job(_popped(SLACK))

    assert wiring.session.rows[0].status == DeliveryStatus.sent
    assert len(wiring.slack.calls) == 1
    assert wiring.smtp.messages == []


async def test_enqueue_with_no_channels_writes_no_row_and_calls_no_transport(wire: Any) -> None:
    wiring = wire()

    ids = await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[],
        now=NOW,
    )

    assert ids == []
    assert wiring.session.rows == []
    assert notifications._queues[EMAIL].qsize() == 0
    assert notifications._queues[SLACK].qsize() == 0
    assert wiring.smtp.messages == []
    assert wiring.slack.calls == []


async def test_enqueue_skips_email_when_the_rule_addresses_nobody(
    wire: Any, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="app.services.notifications")
    wiring = wire()

    ids = await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(channel_config=None),
        host=_host(),
        channels=["email", "slack"],
        now=NOW,
    )

    assert len(ids) == 1
    assert [row.channel for row in wiring.session.rows] == [SLACK]
    assert "recipient" in caplog.text


async def test_enqueue_suppresses_a_repeat_inside_the_repeat_interval(wire: Any) -> None:
    state = _state()
    wiring = wire(states=[state])

    ids = await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )

    assert ids == []
    assert wiring.session.rows == []
    assert wiring.session.flushes == 0
    assert state.suppressed_count == 3
    assert notifications._queues[EMAIL].qsize() == 0


async def test_enqueue_sends_again_when_the_instance_state_changed(wire: Any) -> None:
    state = _state(last_status="firing")
    wiring = wire(states=[state])

    ids = await enqueue(
        wiring.session,
        instance=_instance(state="resolved"),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        event_type="resolved",
        now=NOW,
    )

    assert ids == [1]
    assert wiring.session.rows[0].status == DeliveryStatus.queued
    assert state.suppressed_count == 2
    assert notifications._queues[EMAIL].qsize() == 1
    assert _popped(EMAIL).event_type == "resolved"


async def test_enqueue_honours_the_sixty_second_floor_of_the_repeat_interval(
    wire: Any,
) -> None:
    rule = _rule(repeat_interval_seconds=60)
    state = _state(last_sent_at=NOW - timedelta(seconds=59))
    wiring = wire(states=[state])

    await enqueue(
        wiring.session,
        instance=_instance(),
        rule=rule,
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )
    assert wiring.session.rows == []

    state.last_sent_at = NOW - timedelta(seconds=60)
    await enqueue(
        wiring.session,
        instance=_instance(),
        rule=rule,
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )
    assert len(wiring.session.rows) == 1
    assert wiring.session.rows[0].status == DeliveryStatus.queued


async def test_enqueue_suppresses_a_repeat_at_3599_seconds_and_sends_at_3600(
    wire: Any,
) -> None:
    """The default interval suppresses one second short and sends on the tick that meets it."""
    state = _state(last_sent_at=NOW - timedelta(seconds=3599))
    wiring = wire(states=[state])

    ids = await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )

    assert ids == []
    assert wiring.session.rows == []
    assert state.suppressed_count == 3
    assert notifications._queues[EMAIL].qsize() == 0

    state.last_sent_at = NOW - timedelta(seconds=3600)

    ids = await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )

    assert ids == [1]
    assert [row.channel for row in wiring.session.rows] == [EMAIL]
    assert state.suppressed_count == 3
    assert notifications._queues[EMAIL].qsize() == 1


async def test_dedup_reads_notification_state_and_never_the_delivery_audit(wire: Any) -> None:
    """A recent ``sent`` delivery row alone suppresses nothing: dedup has one home.

    ``notification_deliveries`` is the per-attempt audit (plan 0.4.6), so an audit row
    saying the last attempt succeeded, with no ``notification_state`` row beside it,
    must still send — and the audit table is not even queried to decide it.
    """
    wiring = wire()
    wiring.session.deliveries[99] = NotificationDelivery(
        id=99,
        instance_id=INSTANCE_ID,
        channel=EMAIL,
        recipient=RECIPIENT,
        status=DeliveryStatus.sent,
        attempts=1,
        sent_at=NOW - timedelta(seconds=30),
    )

    ids = await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )

    assert ids == [1]
    assert wiring.session.deliveries[1].status == DeliveryStatus.queued
    entities = [
        statement.column_descriptions[0]["entity"] for statement in wiring.session.statements
    ]
    assert entities == [NotificationState]


async def test_enqueue_sends_when_the_state_row_never_sent(wire: Any) -> None:
    state = _state(last_sent_at=None, last_status=None, suppressed_count=0)
    wiring = wire(states=[state])

    await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )

    assert wiring.session.rows[0].status == DeliveryStatus.queued
    assert state.suppressed_count == 0


async def test_enqueue_queues_one_delivery_while_the_first_is_still_in_flight(
    wire: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """A repeat that lands while the transition's own delivery is running queues nothing.

    ``notification_state`` carries no timestamp until a send has finished, so the
    sweep tick or an arriving report that re-judges a firing instance finds no row to
    suppress against. The dispatcher's in-flight claim on the transition is what keeps
    one firing transition from being delivered twice (plan 0.4.6).
    """
    caplog.set_level(logging.INFO, logger="app.services.notifications")
    wiring = wire()

    first = await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )
    second = await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )

    assert first == [1]
    assert second == []
    assert len(wiring.session.rows) == 1
    assert notifications._queues[EMAIL].qsize() == 1
    assert "already queued or in flight as delivery 1" in caplog.text


async def test_enqueue_sends_the_resolution_while_the_firing_delivery_is_in_flight(
    wire: Any,
) -> None:
    """A state change is never suppressed: only the same transition is in flight."""
    wiring = wire()

    await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )
    ids = await enqueue(
        wiring.session,
        instance=_instance(state="resolved"),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        event_type="resolved",
        now=NOW,
    )

    assert ids == [2]
    assert [row.status for row in wiring.session.rows] == [DeliveryStatus.queued] * 2
    assert notifications._queues[EMAIL].qsize() == 2
    assert [_popped(EMAIL).event_type, _popped(EMAIL).event_type] == ["firing", "resolved"]


async def test_a_failed_delivery_releases_its_claim_so_the_next_evaluation_sends(
    wire: Any,
) -> None:
    """A dead channel leaves no dedup trace: the next evaluation queues again."""
    wiring = wire()
    wiring.smtp.responses[:] = [
        aiosmtplib.SMTPRecipientRefused(550, "5.1.1 recipient refused", RECIPIENT)
    ]

    await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )
    await notifications._process_job(_popped(EMAIL))
    assert wiring.session.rows[0].status == DeliveryStatus.failed
    assert notifications._in_flight == {}

    ids = await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )

    assert ids == [2]
    assert [row.status for row in wiring.session.rows] == [
        DeliveryStatus.failed,
        DeliveryStatus.queued,
    ]
    assert notifications._queues[EMAIL].qsize() == 1


async def test_a_full_queue_releases_the_claim_of_the_job_it_failed(wire: Any) -> None:
    """A job that never reached the queue leaves the transition free to try again."""
    wiring = wire()
    for _ in range(QUEUE_SIZE):
        notifications._queues[EMAIL].put_nowait(_job())

    ids = await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )
    assert ids == [1]
    assert wiring.session.rows[0].error == "queue_full"
    assert notifications._in_flight == {}

    while notifications._queues[EMAIL].qsize():
        _popped(EMAIL)
    again = await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )

    assert again == [2]
    assert notifications._queues[EMAIL].qsize() == 1


async def test_a_dispatch_that_cannot_queue_releases_the_claim_and_does_not_raise(
    wire: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The commit hook is synchronous: a queue that refuses the job is logged, not raised."""
    caplog.set_level(logging.ERROR, logger="app.services.notifications")
    wire()
    job = _job(delivery_id=7)
    notifications._in_flight[notifications._transition_key(42, EMAIL, "firing")] = 7

    class _BrokenQueue(asyncio.Queue):
        def put_nowait(self, item: Any) -> None:
            raise RuntimeError("queue unavailable")

    monkeypatch.setitem(notifications._queues, EMAIL, _BrokenQueue(maxsize=QUEUE_SIZE))

    notifications._dispatch(EMAIL, job)

    assert notifications._in_flight == {}
    assert "could not hand notification delivery 7" in caplog.text


async def test_a_job_whose_hand_off_raised_releases_its_claim(
    wire: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Nothing in flight means nothing suppressed: a failed hand-off frees the claim."""
    wiring = wire()
    original = notifications._hand_off

    async def broken(session: Any, channel: str, job: Any, row: Any) -> None:
        raise RuntimeError("queue unavailable")

    monkeypatch.setattr(notifications, "_hand_off", broken)

    with pytest.raises(RuntimeError):
        await enqueue(
            wiring.session,
            instance=_instance(),
            rule=_rule(),
            host=_host(),
            channels=[EMAIL],
            now=NOW,
        )
    assert notifications._in_flight == {}

    monkeypatch.setattr(notifications, "_hand_off", original)
    ids = await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )

    assert len(ids) == 1
    assert notifications._queues[EMAIL].qsize() == 1


async def test_enqueue_sends_nothing_for_a_silenced_instance(wire: Any) -> None:
    wiring = wire()
    silenced = _instance(
        silenced_until=NOW + timedelta(minutes=5),
        silence_reason="planned maintenance",
    )

    ids = await enqueue(
        wiring.session,
        instance=silenced,
        rule=_rule(),
        host=_host(),
        channels=["email", "slack"],
        now=NOW,
    )

    assert ids == []
    assert wiring.session.rows == []
    assert notifications._queues[EMAIL].qsize() == 0
    assert notifications._queues[SLACK].qsize() == 0


async def test_enqueue_fails_the_row_when_the_channel_queue_is_full(
    wire: Any, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="app.services.notifications")
    wiring = wire()
    for _ in range(QUEUE_SIZE):
        notifications._queues[EMAIL].put_nowait(_job())

    ids = await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )

    assert ids == [1]
    row = wiring.session.rows[0]
    assert row.status == DeliveryStatus.failed
    assert row.error == "queue_full"
    assert notifications._queues[EMAIL].qsize() == QUEUE_SIZE
    assert "queue_full" in caplog.text


async def test_enqueue_flushes_the_row_before_handing_the_job_to_a_worker(
    wire: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    wiring = wire()
    queue = _WatchingQueue(wiring.session)
    monkeypatch.setitem(notifications._queues, EMAIL, queue)

    await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )

    assert queue.row_was_flushed is True
    assert wiring.session.flushes >= 1


async def test_enqueue_accepts_orm_rows_with_a_dict_channel_config(wire: Any) -> None:
    wiring = wire()
    rule = SimpleNamespace(
        name="Disk full",
        metric="disk.used_percent",
        comparison="gt",
        threshold=85.0,
        unit="%",
        target="/var",
        severity="critical",
        repeat_interval_seconds=3600,
        channel_config={"recipients": [RECIPIENT]},
    )
    instance = SimpleNamespace(
        id=INSTANCE_ID,
        host_id=HOST_ID,
        rule_id=RULE_ID,
        target="/var",
        state="firing",
        severity="critical",
        started_at=FIRST_SEEN,
        silenced_until=None,
    )

    ids = await enqueue(
        wiring.session,
        instance=instance,
        rule=rule,
        host=_host(),
        channels=[EMAIL],
        value=88.5,
        now=NOW,
    )

    assert ids == [1]
    job = _popped(EMAIL)
    assert job.rule.target == "/var"
    assert job.value == 88.5
    assert display_label(job.rule) == "Disk above 85% (/var)"
    assert job.instance.id == INSTANCE_ID
    assert job.first_seen_at == FIRST_SEEN


async def test_enqueue_defaults_the_comparison_when_a_rule_omits_it(wire: Any) -> None:
    wiring = wire()
    base = {
        "name": "presence",
        "threshold": None,
        "unit": "",
        "target": "nginx.service",
        "severity": "critical",
        "repeat_interval_seconds": 3600,
        "channel_config": SimpleNamespace(recipients=[RECIPIENT]),
    }

    await enqueue(
        wiring.session,
        instance=_instance(),
        rule=SimpleNamespace(metric="process.present", **base),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )
    assert display_label(_popped(EMAIL).rule) == "Process nginx.service not running"

    await enqueue(
        wiring.session,
        instance=_instance(id=43),
        rule=SimpleNamespace(
            metric="disk.used_percent", **{**base, "threshold": 85.0, "unit": "%", "target": ""}
        ),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )
    assert display_label(_popped(EMAIL).rule) == "Disk above 85%"


async def test_enqueue_ignores_a_recipient_value_that_is_not_a_list(wire: Any) -> None:
    wiring = wire()
    rule = SimpleNamespace(
        name="presence",
        metric="process.present",
        comparison="absent",
        threshold=None,
        unit="",
        target="nginx.service",
        severity="critical",
        repeat_interval_seconds=3600,
        channel_config=SimpleNamespace(recipients=RECIPIENT),
    )

    ids = await enqueue(
        wiring.session,
        instance=_instance(),
        rule=rule,
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )

    assert ids == []
    assert wiring.session.rows == []


# ------------------------------------------------------------------- content builders


@pytest.mark.parametrize(
    ("fact_overrides", "expected"),
    [
        (
            {"metric": "cpu.usage_total", "comparison": "gt", "threshold": 90.0, "unit": "%"},
            "CPU above 90%",
        ),
        (
            {
                "metric": "disk.used_percent",
                "comparison": "gt",
                "threshold": 85.0,
                "unit": "%",
                "target": "/var",
            },
            "Disk above 85% (/var)",
        ),
        (
            {"metric": "mem.used_percent", "comparison": "gt", "threshold": 95.0, "unit": "%"},
            "Memory above 95%",
        ),
        (
            {
                "metric": "process.present",
                "comparison": "absent",
                "threshold": None,
                "unit": "",
                "target": "nginx.service",
            },
            "Process nginx.service not running",
        ),
        (
            {"metric": "mem.used_percent", "comparison": "lt", "threshold": 20.0, "unit": "%"},
            "Memory below 20%",
        ),
        (
            {
                "metric": "process.present",
                "comparison": "absent",
                "threshold": None,
                "unit": "",
                "target": "",
            },
            "Process not running",
        ),
        (
            {"metric": "cpu.usage_total", "comparison": "gt", "threshold": 85.5, "unit": "%"},
            "CPU above 85.5%",
        ),
        (
            {"metric": "cpu.usage_total", "comparison": "gt", "threshold": None, "unit": "%"},
            "CPU above the threshold",
        ),
    ],
)
def test_display_label_renders_the_documented_labels(
    fact_overrides: dict[str, Any], expected: str
) -> None:
    assert display_label(_facts(**fact_overrides)) == expected


def test_build_subject_uses_the_event_prefix_and_an_em_dash() -> None:
    assert build_subject(_job()) == "[FIRING] web-1 \u2014 CPU above 90%"
    assert build_subject(_job(event_type="resolved")) == "[RESOLVED] web-1 \u2014 CPU above 90%"


def test_build_subject_collapses_line_breaks_from_a_host_name() -> None:
    subject = build_subject(_job(host_name="web-1\r\nBcc: attacker@example.com"))
    assert "\r" not in subject
    assert "\n" not in subject
    assert subject == "[FIRING] web-1 Bcc: attacker@example.com \u2014 CPU above 90%"


def test_build_plain_body_lists_every_fact_and_escapes_markup(configured: Any) -> None:
    body = build_plain_body(_job(host_name="<script>alert(1)</script>"))

    assert "<script>" not in body
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in body
    assert "Rule: CPU above 90%" in body
    assert "Status: FIRING" in body
    assert "Observed: 93.2%" in body
    assert "Threshold: 90%" in body
    assert "Duration: 3.0 minutes" in body
    assert "First seen: 2026-05-04T10:12:00+00:00" in body
    assert f"Link: {PUBLIC_URL}/alerts?alert={INSTANCE_ID}" in body
    assert "resolved" not in body.lower()


def test_build_plain_body_closes_a_resolution(configured: Any) -> None:
    body = build_plain_body(_job(event_type="resolved"))

    assert "Status: RESOLVED" in body
    assert body.rstrip().endswith("This alert has been resolved.")


def test_build_plain_body_states_an_absent_rule_without_a_number(configured: Any) -> None:
    job = _job(
        rule=_facts(
            metric="process.present",
            comparison="absent",
            threshold=None,
            unit="",
            target="nginx.service",
        ),
        value=None,
    )
    body = build_plain_body(job)

    assert "Rule: Process nginx.service not running" in body
    assert "Observed: not reported" in body
    assert "Threshold: not applicable" in body


def test_a_host_down_rule_renders_the_host_down_label_and_no_threshold(
    configured: Any,
) -> None:
    """The system-owned host_down rule reads as ``[FIRING] web-1 — Host down`` (plan 0.4.6)."""
    job = _job(
        rule=_facts(
            name="Host down",
            metric="host.alive",
            comparison="absent",
            threshold=None,
            unit="",
        ),
        value=None,
    )

    assert build_subject(job) == "[FIRING] web-1 \u2014 Host down"
    assert build_subject(_job(rule=job.rule, event_type="resolved")) == (
        "[RESOLVED] web-1 \u2014 Host down"
    )
    body = build_plain_body(job)
    assert "Rule: Host down" in body
    assert "Observed: not reported" in body
    assert "Threshold: not applicable" in body


def test_build_html_body_is_an_escaped_table_with_no_remote_assets(configured: Any) -> None:
    page = build_html_body(_job(host_name="<script>alert(1)</script>"))

    assert page.startswith("<!DOCTYPE html>")
    assert "<table" in page
    assert "<script" not in page
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in page
    assert "<img" not in page
    assert "style=" not in page
    assert "<link" not in page
    assert f'href="{PUBLIC_URL}/alerts?alert={INSTANCE_ID}"' in page
    assert "View alert" in page
    assert "This alert has been resolved." not in page
    assert "This alert has been resolved." in build_html_body(_job(event_type="resolved"))


def test_build_html_body_never_emits_an_anchor_for_a_non_http_link(configured: Any) -> None:
    configured.public_url = "javascript:alert(1)"

    page = build_html_body(_job())

    assert "javascript:alert(1)" in page
    assert "<a href" not in page


def test_build_plain_body_treats_a_naive_timestamp_as_utc(configured: Any) -> None:
    job = _job(first_seen_at=datetime(2026, 5, 4, 10, 12), occurred_at=OCCURRED)

    body = build_plain_body(job)

    assert "Duration: 3.0 minutes" in body
    assert "First seen: 2026-05-04T10:12:00+00:00" in body


def test_build_slack_payload_closes_a_resolution(configured: Any) -> None:
    payload = build_slack_payload(_job(event_type="resolved"))

    assert "This alert has been resolved." in payload["blocks"][0]["text"]["text"]
    assert payload["text"].startswith("[RESOLVED] web-1")


def test_build_slack_payload_is_json_under_the_cap_and_holds_no_secret(
    configured: Any,
) -> None:
    payload = build_slack_payload(_job())
    encoded = json.dumps(payload)

    assert len(encoded) <= notifications.SLACK_PAYLOAD_LIMIT
    assert payload["text"] == "[FIRING] web-1 \u2014 CPU above 90%"
    section = payload["blocks"][0]
    assert section["type"] == "section"
    assert "*Host:* web-1" in section["text"]["text"]
    assert "*Rule:* CPU above 90%" in section["text"]["text"]
    assert "*Observed:* 93.2%" in section["text"]["text"]
    assert "*Threshold:* 90%" in section["text"]["text"]
    assert "*First seen:* 2026-05-04T10:12:00+00:00" in section["text"]["text"]
    link_block = payload["blocks"][1]
    assert f"<{PUBLIC_URL}/alerts?alert={INSTANCE_ID}|" in link_block["elements"][0]["text"]
    assert WEBHOOK_URL not in encoded
    assert _WEBHOOK_PATH not in encoded
    assert SMTP_PASSWORD not in encoded


def test_build_slack_payload_truncates_the_text_and_keeps_the_link_whole(
    configured: Any,
) -> None:
    payload = build_slack_payload(_job(host_name="w" * 5000))
    encoded = json.dumps(payload)

    assert len(encoded) <= notifications.SLACK_PAYLOAD_LIMIT
    assert len(payload["blocks"][0]["text"]["text"]) <= notifications.SLACK_TEXT_LIMIT
    assert payload["blocks"][1]["elements"][0]["text"].startswith(
        f"<{PUBLIC_URL}/alerts?alert={INSTANCE_ID}|"
    )


def test_build_slack_payload_caps_a_huge_rule_label(configured: Any) -> None:
    job = _job(
        rule=_facts(
            metric="disk.used_percent",
            comparison="gt",
            threshold=85.0,
            target="/" + "x" * 6000,
        )
    )
    payload = build_slack_payload(job)

    assert len(json.dumps(payload)) <= notifications.SLACK_PAYLOAD_LIMIT
    assert (
        f"<{PUBLIC_URL}/alerts?alert={INSTANCE_ID}|" in payload["blocks"][1]["elements"][0]["text"]
    )


def test_build_slack_payload_escapes_mrkdwn_markup(configured: Any) -> None:
    payload = build_slack_payload(_job(host_name="<b>web-1</b>"))

    section = payload["blocks"][0]["text"]["text"]
    assert "&lt;b&gt;web-1&lt;/b&gt;" in section
    assert "<b>" not in section


def test_alert_link_uses_the_configured_public_url(configured: Any) -> None:
    assert notifications.alert_link(INSTANCE_ID) == f"{PUBLIC_URL}/alerts?alert={INSTANCE_ID}"
    configured.public_url = "https://fleetview.example.com/"
    assert notifications.alert_link(7) == "https://fleetview.example.com/alerts?alert=7"


# ---------------------------------------------------------------------- adapters


async def test_deliver_email_refuses_an_unconfigured_channel(wire: Any) -> None:
    wire(settings=_settings(smtp_host=None, smtp_from=None, email_channel_enabled=False))

    with pytest.raises(notifications._PermanentFailure):
        await deliver_email(_job())


async def test_deliver_email_refuses_a_job_with_no_recipients(wire: Any) -> None:
    wire()

    with pytest.raises(notifications._PermanentFailure):
        await deliver_email(_job(recipients=()))


async def test_deliver_email_refuses_a_recipient_that_could_inject_a_header(wire: Any) -> None:
    wire()

    with pytest.raises(notifications._PermanentFailure):
        await deliver_email(_job(recipients=("ops@example.com\r\nBcc: evil@example.com",)))


async def test_deliver_email_sends_a_multipart_alternative(wire: Any) -> None:
    wiring = wire()

    await deliver_email(_job())

    sent = wiring.smtp.messages[0]
    assert sent.is_multipart()
    subtypes = [part.get_content_subtype() for part in sent.iter_parts()]
    assert "plain" in subtypes
    assert "html" in subtypes
    assert sent["To"] == RECIPIENT
    assert sent["From"] == "alerts@fleetview.local"
    assert sent["Subject"] == "[FIRING] web-1 \u2014 CPU above 90%"
    assert sent["Date"] is not None
    assert sent["Message-ID"] is not None


async def test_deliver_email_raises_permanent_for_a_five_hundred_reply(wire: Any) -> None:
    wire(smtp=_SmtpStub(aiosmtplib.SMTPRecipientRefused(550, "5.1.1 refused", RECIPIENT)))

    with pytest.raises(notifications._PermanentFailure) as raised:
        await deliver_email(_job())

    assert "550" in str(raised.value)


async def test_deliver_email_turns_a_temporary_reply_into_a_retryable_failure(wire: Any) -> None:
    temporary = aiosmtplib.SMTPResponseException(451, "4.3.0 <alice@example.com> try later")
    wire(smtp=_SmtpStub(temporary))

    with pytest.raises(notifications._RetryableFailure) as raised:
        await deliver_email(_job())

    assert str(raised.value) == "smtp temporarily refused the message (451)"
    assert "alice@example.com" not in str(raised.value)


@pytest.mark.parametrize(
    ("error", "failure_type", "expected"),
    [
        (
            aiosmtplib.SMTPRecipientsRefused(
                [aiosmtplib.SMTPRecipientRefused(450, "4.2.1 <alice@example.com> busy", RECIPIENT)]
            ),
            notifications._RetryableFailure,
            "smtp temporarily refused the recipients (450)",
        ),
        (
            aiosmtplib.SMTPRecipientsRefused(
                [aiosmtplib.SMTPRecipientRefused(552, "5.2.2 <alice@example.com> full", RECIPIENT)]
            ),
            notifications._PermanentFailure,
            "smtp refused the message (552)",
        ),
        (
            aiosmtplib.SMTPServerDisconnected(f"connection dropped after RCPT TO {RECIPIENT}"),
            notifications._RetryableFailure,
            "smtp delivery failed (SMTPServerDisconnected)",
        ),
    ],
)
async def test_deliver_email_reports_only_the_smtp_code_class(
    wire: Any,
    error: BaseException,
    failure_type: type[BaseException],
    expected: str,
) -> None:
    wire(smtp=_SmtpStub(error))

    with pytest.raises(failure_type) as raised:
        await deliver_email(_job())

    assert str(raised.value) == expected
    assert RECIPIENT not in str(raised.value)


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (None, "delivery failed"),
        (
            aiosmtplib.SMTPResponseException(451, "4.3.0 <alice@example.com> try later"),
            "smtp temporarily refused the message (451)",
        ),
        (
            aiosmtplib.SMTPResponseException(554, "5.7.1 <alice@example.com> rejected"),
            "smtp refused the message (554)",
        ),
        (
            aiosmtplib.SMTPRecipientsRefused(
                [aiosmtplib.SMTPRecipientRefused(450, "try later", "alice@example.com")]
            ),
            "smtp temporarily refused the recipients (450)",
        ),
        (
            aiosmtplib.SMTPRecipientsRefused(
                [
                    aiosmtplib.SMTPRecipientRefused(452, "busy", "alice@example.com"),
                    aiosmtplib.SMTPRecipientRefused(551, "no such user", "bob@example.com"),
                ]
            ),
            "smtp refused the message (551)",
        ),
        (aiosmtplib.SMTPRecipientsRefused([]), "smtp temporarily refused the recipients"),
        (
            aiosmtplib.SMTPTimeoutError("timed out talking to the relay"),
            "smtp delivery failed (SMTPTimeoutError)",
        ),
        (RuntimeError("   "), "RuntimeError"),
        (RuntimeError(f"relay refused {WEBHOOK_URL}"), "relay refused ***"),
    ],
)
def test_failure_text_never_renders_a_server_reply_or_an_address(
    error: BaseException | None, expected: str
) -> None:
    text = notifications._failure_text(error)

    assert text == expected
    assert "alice@example.com" not in text
    assert "bob@example.com" not in text
    assert _WEBHOOK_PATH not in text


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (
            aiosmtplib.SMTPRecipientsRefused(
                [aiosmtplib.SMTPRecipientRefused(450, "try later", "alice@example.com")]
            ),
            "smtp temporarily refused the recipients (450)",
        ),
        (
            aiosmtplib.SMTPResponseException(451, "4.3.0 <alice@example.com> try later"),
            "smtp temporarily refused the message (451)",
        ),
    ],
)
async def test_a_temporary_smtp_refusal_never_records_the_recipient_address(
    wire: Any,
    clock: _Clock,
    caplog: pytest.LogCaptureFixture,
    error: BaseException,
    expected: str,
) -> None:
    caplog.set_level(logging.ERROR, logger="app.services.notifications")
    wiring = wire(smtp=_SmtpStub(*[error for _ in range(MAX_ATTEMPTS)]))

    await notifications._process_job(await _queued_job(wiring, channel=EMAIL))

    row = wiring.session.rows[0]
    assert row.status == DeliveryStatus.failed
    assert row.attempts == MAX_ATTEMPTS
    assert row.error == expected
    assert len(clock.delays) == MAX_ATTEMPTS - 1
    errors = [record for record in caplog.records if record.levelno == logging.ERROR]
    assert errors, "the undelivered alert must reach the ERROR log"
    assert [record.getMessage() for record in errors] == [
        f"notification delivery 1 on {EMAIL} failed after {MAX_ATTEMPTS} attempt(s): {expected}"
    ]
    assert all("alice@example.com" not in record.getMessage() for record in errors)
    assert "alice@example.com" not in caplog.text


async def test_deliver_slack_refuses_an_unconfigured_channel(wire: Any) -> None:
    wire(settings=_settings(slack_webhook_url=None, slack_channel_enabled=False))

    with pytest.raises(notifications._PermanentFailure):
        await deliver_slack(_job(channel=SLACK, recipients=()))


async def test_deliver_slack_posts_the_payload_to_the_webhook(wire: Any) -> None:
    wiring = wire()

    await deliver_slack(_job(channel=SLACK, recipients=()))

    call = wiring.slack.calls[0]
    assert call["url"] == WEBHOOK_URL
    assert call["json"]["text"] == "[FIRING] web-1 \u2014 CPU above 90%"
    assert wiring.slack.timeouts == [ATTEMPT_TIMEOUT_SECONDS]


async def test_deliver_slack_translates_429_with_a_retry_after(wire: Any) -> None:
    wire(slack=_SlackStub(_FakeResponse(429, {"Retry-After": "2"})))

    with pytest.raises(notifications._RetryableFailure) as raised:
        await deliver_slack(_job(channel=SLACK, recipients=()))

    assert raised.value.retry_after == 2.0


async def test_deliver_slack_caps_an_http_date_retry_after(wire: Any) -> None:
    when = datetime.now(tz=UTC) + timedelta(seconds=600)
    header = format_datetime(when, usegmt=True)
    wire(slack=_SlackStub(_FakeResponse(429, {"Retry-After": header})))

    with pytest.raises(notifications._RetryableFailure) as raised:
        await deliver_slack(_job(channel=SLACK, recipients=()))

    assert raised.value.retry_after == pytest.approx(60.0, abs=1.0)


async def test_deliver_slack_ignores_an_unparsable_retry_after(wire: Any) -> None:
    wire(slack=_SlackStub(_FakeResponse(429, {"Retry-After": "soon"})))

    with pytest.raises(notifications._RetryableFailure) as raised:
        await deliver_slack(_job(channel=SLACK, recipients=()))

    assert raised.value.retry_after is None


async def test_deliver_slack_marks_5xx_retryable_and_other_4xx_permanent(wire: Any) -> None:
    wire(slack=_SlackStub(_FakeResponse(503)))
    with pytest.raises(notifications._RetryableFailure):
        await deliver_slack(_job(channel=SLACK, recipients=()))

    wire(slack=_SlackStub(_FakeResponse(404)))
    with pytest.raises(notifications._PermanentFailure):
        await deliver_slack(_job(channel=SLACK, recipients=()))


async def test_deliver_slack_turns_a_timeout_into_a_retryable_failure(wire: Any) -> None:
    wire(slack=_SlackStub(httpx.ReadTimeout("timed out")))

    with pytest.raises(notifications._RetryableFailure) as raised:
        await deliver_slack(_job(channel=SLACK, recipients=()))

    assert raised.value.retry_after is None


@pytest.mark.parametrize("header", ["", "   ", "not-a-date"])
async def test_deliver_slack_ignores_an_empty_or_unusable_retry_after(
    wire: Any, header: str
) -> None:
    wire(slack=_SlackStub(_FakeResponse(429, {"Retry-After": header})))

    with pytest.raises(notifications._RetryableFailure) as raised:
        await deliver_slack(_job(channel=SLACK, recipients=()))

    assert raised.value.retry_after is None


async def test_deliver_slack_keeps_the_webhook_url_out_of_its_error(wire: Any) -> None:
    refusal = httpx.ConnectError(f"failed to connect to {WEBHOOK_URL}")
    wire(slack=_SlackStub(refusal))

    with pytest.raises(notifications._RetryableFailure) as raised:
        await deliver_slack(_job(channel=SLACK, recipients=()))

    message = str(raised.value)
    assert WEBHOOK_URL not in message
    assert _WEBHOOK_PATH not in message
    assert SMTP_PASSWORD not in message


# ------------------------------------------------------------------- worker behaviour


async def test_worker_delivers_email_and_records_sent(wire: Any) -> None:
    wiring = wire()
    await notifications.start()

    await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        value=93.2,
        now=NOW,
    )
    await asyncio.wait_for(notifications._queues[EMAIL].join(), timeout=5.0)
    await notifications.stop()

    row = wiring.session.rows[0]
    assert row.status == DeliveryStatus.sent
    assert row.attempts == 1
    assert row.sent_at is not None
    assert row.latency_ms is not None
    assert row.latency_ms >= 0
    assert row.error is None

    sent = wiring.smtp.messages[0]
    assert sent["Subject"] == "[FIRING] web-1 \u2014 CPU above 90%"
    plain = sent.get_body(preferencelist=("plain",))
    assert plain is not None
    body = plain.get_content()
    assert "Host: web-1" in body
    assert "Observed: 93.2%" in body
    assert "Threshold: 90%" in body
    assert f"Link: {PUBLIC_URL}/alerts?alert={INSTANCE_ID}" in body

    call = wiring.smtp.kwargs[0]
    assert call["hostname"] == "mailpit"
    assert call["port"] == 1025
    assert call["timeout"] == ATTEMPT_TIMEOUT_SECONDS
    assert call["start_tls"] is False
    assert call["recipients"] == (RECIPIENT,)

    state = wiring.session.states[0]
    assert state.instance_id == INSTANCE_ID
    assert state.channel == EMAIL
    assert state.last_status == "firing"
    assert state.last_sent_at is not None
    assert state.suppressed_count == 0


async def test_worker_delivers_slack_and_records_sent(wire: Any) -> None:
    wiring = wire()
    await notifications.start()

    await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[SLACK],
        value=93.2,
        now=NOW,
    )
    await asyncio.wait_for(notifications._queues[SLACK].join(), timeout=5.0)
    await notifications.stop()

    row = wiring.session.rows[0]
    assert row.status == DeliveryStatus.sent
    assert row.attempts == 1
    assert row.recipient == SLACK

    call = wiring.slack.calls[0]
    assert call["url"] == WEBHOOK_URL
    assert call["json"]["text"] == "[FIRING] web-1 \u2014 CPU above 90%"
    link_text = call["json"]["blocks"][1]["elements"][0]["text"]
    assert f"<{PUBLIC_URL}/alerts?alert={INSTANCE_ID}|" in link_text
    assert wiring.slack.timeouts == [ATTEMPT_TIMEOUT_SECONDS]

    state = wiring.session.states[0]
    assert state.channel == SLACK
    assert state.last_status == "firing"
    assert state.last_sent_at is not None


async def test_slack_429_waits_the_retry_after_delay_and_then_succeeds(
    wire: Any, clock: _Clock
) -> None:
    wiring = wire()
    wiring.slack.responses[:] = [_FakeResponse(429, {"Retry-After": "2"}), _FakeResponse(200)]

    await notifications._process_job(await _queued_job(wiring, channel=SLACK))

    row = wiring.session.rows[0]
    assert row.status == DeliveryStatus.sent
    assert row.attempts == 2
    assert clock.delays == [2.0]
    assert len(wiring.slack.calls) == 2
    assert len(wiring.session.rows) == 1
    assert wiring.session.states[0].last_status == "firing"


async def test_slack_500_fails_its_own_row_while_email_still_delivers(
    wire: Any, clock: _Clock
) -> None:
    wiring = wire()
    wiring.slack.responses[:] = [_FakeResponse(500), _FakeResponse(500), _FakeResponse(500)]

    email_job = await _queued_job(wiring, channel=EMAIL)
    slack_job = await _queued_job(wiring, channel=SLACK)
    await notifications._process_job(slack_job)
    await notifications._process_job(email_job)

    email_row, slack_row = wiring.session.rows
    assert email_row.status == DeliveryStatus.sent
    assert email_row.attempts == 1
    assert slack_row.status == DeliveryStatus.failed
    assert slack_row.attempts == MAX_ATTEMPTS
    assert slack_row.error is not None
    assert "slack webhook answered 500" in slack_row.error

    assert len(clock.delays) == 2
    low_1 = BACKOFF_SECONDS[0] * (1 - JITTER_FRACTION)
    high_1 = BACKOFF_SECONDS[0] * (1 + JITTER_FRACTION)
    low_2 = BACKOFF_SECONDS[1] * (1 - JITTER_FRACTION)
    high_2 = BACKOFF_SECONDS[1] * (1 + JITTER_FRACTION)
    assert low_1 <= clock.delays[0] <= high_1
    assert low_2 <= clock.delays[1] <= high_2

    assert notifications._breakers[SLACK].failures == 1
    assert notifications._breakers[EMAIL].failures == 0
    assert len(wiring.smtp.messages) == 1


@pytest.mark.parametrize("status", [400, 403, 404])
async def test_slack_4xx_is_permanent_and_costs_exactly_one_attempt(
    wire: Any, clock: _Clock, status: int
) -> None:
    wiring = wire()
    wiring.slack.responses[:] = [_FakeResponse(status)]

    await notifications._process_job(await _queued_job(wiring, channel=SLACK))

    row = wiring.session.rows[0]
    assert row.status == DeliveryStatus.failed
    assert row.attempts == 1
    assert row.error == f"slack webhook refused the payload ({status})"
    assert clock.delays == []
    assert len(wiring.slack.calls) == 1


async def test_email_permanent_smtp_rejection_is_not_retried(wire: Any, clock: _Clock) -> None:
    wiring = wire(
        smtp=_SmtpStub(aiosmtplib.SMTPRecipientRefused(550, "5.1.1 recipient refused", RECIPIENT))
    )

    await notifications._process_job(await _queued_job(wiring, channel=EMAIL))

    row = wiring.session.rows[0]
    assert row.status == DeliveryStatus.failed
    assert row.attempts == 1
    assert row.error == "smtp refused the message (550)"
    assert clock.delays == []


async def test_email_temporary_smtp_rejection_is_retried(wire: Any, clock: _Clock) -> None:
    wiring = wire(smtp=_SmtpStub(aiosmtplib.SMTPResponseException(451, "4.3.0 try again")))

    await notifications._process_job(await _queued_job(wiring, channel=EMAIL))

    row = wiring.session.rows[0]
    assert row.status == DeliveryStatus.sent
    assert row.attempts == 2
    assert len(clock.delays) == 1
    low = BACKOFF_SECONDS[0] * (1 - JITTER_FRACTION)
    high = BACKOFF_SECONDS[0] * (1 + JITTER_FRACTION)
    assert low <= clock.delays[0] <= high


async def test_a_refused_recipient_list_is_permanent_and_costs_one_attempt(
    wire: Any, clock: _Clock
) -> None:
    refused = aiosmtplib.SMTPRecipientsRefused(
        [aiosmtplib.SMTPRecipientRefused(550, "5.1.1 no such user", RECIPIENT)]
    )
    wiring = wire(smtp=_SmtpStub(refused))

    await notifications._process_job(await _queued_job(wiring, channel=EMAIL))

    row = wiring.session.rows[0]
    assert row.status == DeliveryStatus.failed
    assert row.attempts == 1
    assert row.error == "smtp refused the message (550)"
    assert clock.delays == []


async def test_a_temporarily_refused_recipient_list_is_retried(wire: Any, clock: _Clock) -> None:
    busy = [
        aiosmtplib.SMTPRecipientsRefused(
            [aiosmtplib.SMTPRecipientRefused(450, "4.2.1 mailbox busy", RECIPIENT)]
        )
        for _ in range(MAX_ATTEMPTS)
    ]
    wiring = wire(smtp=_SmtpStub(*busy))

    await notifications._process_job(await _queued_job(wiring, channel=EMAIL))

    row = wiring.session.rows[0]
    assert row.status == DeliveryStatus.failed
    assert row.attempts == MAX_ATTEMPTS
    assert len(clock.delays) == 2


async def test_email_timeout_is_retried_until_the_attempts_run_out(
    wire: Any, clock: _Clock
) -> None:
    wiring = wire(
        smtp=_SmtpStub(
            TimeoutError("first timeout"),
            TimeoutError("second timeout"),
            TimeoutError("last timeout"),
        )
    )

    await notifications._process_job(await _queued_job(wiring, channel=EMAIL))

    row = wiring.session.rows[0]
    assert row.status == DeliveryStatus.failed
    assert row.attempts == MAX_ATTEMPTS
    assert row.error == "last timeout"
    assert len(clock.delays) == 2
    assert len(wiring.smtp.messages) == MAX_ATTEMPTS


@pytest.mark.parametrize(
    ("path", "expected_error"),
    [
        ("permanent_smtp", "smtp refused the message (550)"),
        ("circuit_open", "circuit_open"),
        ("queue_full_nowait", "queue_full"),
        ("queue_full_committed", "queue_full"),
        ("shutdown", "shutdown"),
    ],
)
async def test_every_failure_path_stamps_the_failed_row_with_sent_at(
    wire: Any, clock: _Clock, path: str, expected_error: str
) -> None:
    """A failed delivery carries a terminal timestamp, whichever path failed it.

    ``notification_deliveries`` has one timestamp column and the 30-day retention
    window deletes on ``sent_at < cutoff`` (plan 0.4.4), so a failure writer that
    left it NULL would keep the row until its alert instance is dropped at 400
    days. Each case drives one of the five failure writers and asserts the row
    ends failed with that error and a ``sent_at`` stamped at the failure.
    """
    if path == "permanent_smtp":
        wiring = wire(
            smtp=_SmtpStub(
                aiosmtplib.SMTPRecipientRefused(550, "5.1.1 recipient refused", RECIPIENT)
            )
        )
        await notifications._process_job(await _queued_job(wiring, channel=EMAIL))
    elif path == "circuit_open":
        wiring = wire()
        notifications._breakers[EMAIL].open_until = clock.now + BREAKER_COOLDOWN_SECONDS
        await notifications._process_job(await _queued_job(wiring, channel=EMAIL))
    elif path == "queue_full_nowait":
        wiring = wire()
        for _ in range(QUEUE_SIZE):
            notifications._queues[EMAIL].put_nowait(_job())
        await enqueue(
            wiring.session,
            instance=_instance(),
            rule=_rule(),
            host=_host(),
            channels=[EMAIL],
            now=NOW,
        )
    elif path == "queue_full_committed":
        wiring = wire()
        job = await _queued_job(wiring, channel=EMAIL)
        await notifications._mark_queue_full(job.delivery_id)
    else:
        wiring = wire()
        await _queued_job(wiring, channel=EMAIL)
        await notifications._fail_queued_deliveries("shutdown")

    row = wiring.session.rows[-1]
    assert row.status == DeliveryStatus.failed
    assert row.error == expected_error
    assert row.sent_at is not None
    assert row.sent_at.tzinfo is not None
    # The module stamps the terminal instant from the process clock rather than from the
    # injectable monotonic one, so this only proves the stamp is the real instant and not
    # a default: a minute either way is well inside any plausible scheduling pause.
    assert abs((datetime.now(tz=UTC) - row.sent_at).total_seconds()) < 60.0


async def test_breaker_opens_on_the_fifth_failure_and_closes_after_the_cooldown(
    wire: Any, clock: _Clock
) -> None:
    wiring = wire()
    wiring.slack.responses[:] = [
        _FakeResponse(500) for _ in range(BREAKER_THRESHOLD * MAX_ATTEMPTS)
    ]

    for _ in range(BREAKER_THRESHOLD):
        await notifications._process_job(await _queued_job(wiring, channel=SLACK))

    breaker = notifications._breakers[SLACK]
    assert breaker.failures == BREAKER_THRESHOLD
    assert breaker.open_until == clock.now + BREAKER_COOLDOWN_SECONDS
    calls_while_closed = len(wiring.slack.calls)
    assert calls_while_closed == BREAKER_THRESHOLD * MAX_ATTEMPTS

    await notifications._process_job(await _queued_job(wiring, channel=SLACK))
    refused = wiring.session.rows[-1]
    assert refused.status == DeliveryStatus.failed
    assert refused.error == "circuit_open"
    assert refused.attempts == 0
    assert len(wiring.slack.calls) == calls_while_closed

    wiring.slack.responses[:] = [_FakeResponse(200)]
    clock.now += BREAKER_COOLDOWN_SECONDS
    await notifications._process_job(await _queued_job(wiring, channel=SLACK))

    assert wiring.session.rows[-1].status == DeliveryStatus.sent
    assert breaker.failures == 0
    assert breaker.open_until is None
    assert len(wiring.slack.calls) == calls_while_closed + 1


async def test_opening_the_breaker_logs_one_warning_naming_channel_failures_and_cooldown(
    wire: Any, clock: _Clock, caplog: pytest.LogCaptureFixture
) -> None:
    """The open transition leaves a record of its own, without waiting for another job.

    Four failed jobs stay quiet, the fifth opens the breaker and logs one WARNING
    naming the channel, the failure count and the cooldown, a failed probe after the
    cooldown logs one more for its reopening, and the successful probe that closes
    the breaker logs none.
    """
    caplog.set_level(logging.WARNING, logger="app.services.notifications")
    wiring = wire()
    wiring.slack.responses[:] = [_FakeResponse(500) for _ in range(40)]

    def breaker_warnings() -> list[logging.LogRecord]:
        return [
            record
            for record in caplog.records
            if record.name == "app.services.notifications" and record.levelno == logging.WARNING
        ]

    cooldown = f"{BREAKER_COOLDOWN_SECONDS:g}s"
    for _ in range(BREAKER_THRESHOLD - 1):
        await notifications._process_job(await _queued_job(wiring, channel=SLACK))
    assert breaker_warnings() == []

    await notifications._process_job(await _queued_job(wiring, channel=SLACK))

    opened = breaker_warnings()
    assert len(opened) == 1
    message = opened[0].getMessage()
    assert SLACK in message
    assert str(BREAKER_THRESHOLD) in message
    assert cooldown in message

    breaker = notifications._breakers[SLACK]
    assert breaker.open_until == clock.now + BREAKER_COOLDOWN_SECONDS

    clock.now += BREAKER_COOLDOWN_SECONDS
    await notifications._process_job(await _queued_job(wiring, channel=SLACK))

    reopened = breaker_warnings()
    assert len(reopened) == 2
    assert str(BREAKER_THRESHOLD + 1) in reopened[1].getMessage()
    assert cooldown in reopened[1].getMessage()

    clock.now += BREAKER_COOLDOWN_SECONDS
    wiring.slack.responses[:] = [_FakeResponse(200)]
    await notifications._process_job(await _queued_job(wiring, channel=SLACK))

    assert breaker.open_until is None
    assert len(breaker_warnings()) == 2


async def test_a_failed_probe_after_the_cooldown_reopens_the_breaker_for_another_minute(
    wire: Any, clock: _Clock
) -> None:
    wiring = wire()
    wiring.slack.responses[:] = [_FakeResponse(500) for _ in range(40)]

    for _ in range(BREAKER_THRESHOLD):
        await notifications._process_job(await _queued_job(wiring, channel=SLACK))

    breaker = notifications._breakers[SLACK]
    first_open_until = breaker.open_until
    assert first_open_until == clock.now + BREAKER_COOLDOWN_SECONDS

    clock.now = first_open_until
    await notifications._process_job(await _queued_job(wiring, channel=SLACK))

    probe = wiring.session.rows[-1]
    assert probe.status == DeliveryStatus.failed
    assert probe.attempts == MAX_ATTEMPTS
    assert probe.error is not None
    assert "slack webhook answered 500" in probe.error
    assert breaker.failures == BREAKER_THRESHOLD + 1
    assert breaker.open_until == clock.now + BREAKER_COOLDOWN_SECONDS
    assert breaker.open_until is not None
    assert breaker.open_until > first_open_until

    calls = len(wiring.slack.calls)
    await notifications._process_job(await _queued_job(wiring, channel=SLACK))

    refused = wiring.session.rows[-1]
    assert refused.status == DeliveryStatus.failed
    assert refused.error == "circuit_open"
    assert refused.attempts == 0
    assert len(wiring.slack.calls) == calls


async def test_an_open_email_breaker_does_not_stop_slack_from_sending(
    wire: Any, clock: _Clock
) -> None:
    wiring = wire()
    notifications._breakers[EMAIL].failures = BREAKER_THRESHOLD
    notifications._breakers[EMAIL].open_until = clock.now + BREAKER_COOLDOWN_SECONDS

    await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL, SLACK],
        now=NOW,
    )
    email_job = _popped(EMAIL)
    slack_job = _popped(SLACK)

    await notifications._process_job(email_job)
    await notifications._process_job(slack_job)

    email_row, slack_row = wiring.session.rows
    assert email_row.channel == EMAIL
    assert email_row.status == DeliveryStatus.failed
    assert email_row.error == "circuit_open"
    assert email_row.attempts == 0
    assert slack_row.channel == SLACK
    assert slack_row.status == DeliveryStatus.sent
    assert slack_row.attempts == 1
    assert len(wiring.slack.calls) == 1
    assert wiring.smtp.messages == []


async def test_two_slack_posts_are_spaced_by_the_minimum_interval(wire: Any, clock: _Clock) -> None:
    wiring = wire()

    await notifications._process_job(await _queued_job(wiring, channel=SLACK, instance_id=42))
    assert clock.delays == []

    await notifications._process_job(await _queued_job(wiring, channel=SLACK, instance_id=43))

    gate_waits = [
        delay for delay in clock.delays if delay == pytest.approx(SLACK_MIN_INTERVAL_SECONDS)
    ]
    assert len(gate_waits) == 1
    assert len(wiring.slack.calls) == 2
    assert [row.status for row in wiring.session.rows] == [DeliveryStatus.sent, DeliveryStatus.sent]


async def test_the_email_worker_never_waits_on_the_slack_gate(wire: Any, clock: _Clock) -> None:
    wiring = wire()
    notifications._slack_last_post = clock.now

    await notifications._process_job(await _queued_job(wiring, channel=EMAIL))

    assert clock.delays == []
    assert wiring.session.rows[0].status == DeliveryStatus.sent


async def test_a_hanging_email_transport_does_not_delay_slack(
    wire: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A relay that never answers is one channel's problem: Slack delivers meanwhile."""
    wiring = wire()
    entered = asyncio.Event()
    release = asyncio.Event()

    async def hanging(message: Any, /, **kwargs: Any) -> None:
        entered.set()
        await release.wait()

    monkeypatch.setattr(aiosmtplib, "send", hanging)
    await notifications.start()

    await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )
    await asyncio.wait_for(entered.wait(), timeout=5.0)

    await enqueue(
        wiring.session,
        instance=_instance(id=43),
        rule=_rule(),
        host=_host(),
        channels=[SLACK],
        now=NOW,
    )
    await asyncio.wait_for(notifications._queues[SLACK].join(), timeout=5.0)

    email_row, slack_row = wiring.session.rows
    assert len(wiring.slack.calls) == 1
    assert slack_row.status == DeliveryStatus.sent
    assert email_row.status == DeliveryStatus.queued
    assert wiring.smtp.messages == []

    release.set()
    await asyncio.wait_for(notifications._queues[EMAIL].join(), timeout=5.0)
    await notifications.stop()

    assert email_row.status == DeliveryStatus.sent
    assert email_row.attempts == 1


async def test_an_unexpected_email_failure_leaves_the_slack_worker_delivering(
    wire: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One worker crashing on a job kills neither its own loop nor the other channel."""
    wiring = wire()
    real = notifications._process_job

    async def explode_on_email(job: DeliveryJob) -> None:
        if job.channel == EMAIL:
            raise RuntimeError("email worker exploded")
        await real(job)

    monkeypatch.setattr(notifications, "_process_job", explode_on_email)
    await notifications.start()

    await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )
    await asyncio.wait_for(notifications._queues[EMAIL].join(), timeout=5.0)

    await enqueue(
        wiring.session,
        instance=_instance(id=43),
        rule=_rule(),
        host=_host(),
        channels=[SLACK],
        now=NOW,
    )
    await asyncio.wait_for(notifications._queues[SLACK].join(), timeout=5.0)

    email_row, slack_row = wiring.session.rows
    assert slack_row.status == DeliveryStatus.sent
    assert len(wiring.slack.calls) == 1
    assert email_row.status == DeliveryStatus.queued
    assert {task.get_name() for task in notifications._tasks} == {
        "fleetview-email-worker",
        "fleetview-slack-worker",
    }
    assert not any(task.done() for task in notifications._tasks)

    await notifications.stop()

    assert email_row.status == DeliveryStatus.failed
    assert email_row.error == "shutdown"


# ------------------------------------------------------------------------ lifecycle


async def test_start_creates_one_worker_per_enabled_channel_and_is_idempotent(
    wire: Any,
) -> None:
    wire()

    await notifications.start()
    names = sorted(task.get_name() for task in notifications._tasks)
    assert names == ["fleetview-email-worker", "fleetview-slack-worker"]

    await notifications.start()
    assert len(notifications._tasks) == 2

    await notifications.stop()
    assert notifications._tasks == []


async def test_start_skips_a_disabled_channel(wire: Any) -> None:
    wire(settings=_settings(slack_channel_enabled=False, slack_webhook_url=None))

    await notifications.start()

    assert [task.get_name() for task in notifications._tasks] == ["fleetview-email-worker"]
    await notifications.stop()


async def test_start_skips_a_disabled_email_channel(wire: Any) -> None:
    wire(settings=_settings(smtp_host=None, smtp_from=None, email_channel_enabled=False))

    await notifications.start()

    assert [task.get_name() for task in notifications._tasks] == ["fleetview-slack-worker"]
    await notifications.stop()


async def test_stop_fails_every_still_queued_row_with_shutdown(wire: Any) -> None:
    wiring = wire()
    # Three different instances: one instance's firing transition is delivered
    # once, so three queued jobs are three transitions.
    for instance_id in (42, 43, 44):
        await enqueue(
            wiring.session,
            instance=_instance(id=instance_id),
            rule=_rule(),
            host=_host(),
            channels=[EMAIL],
            now=NOW,
        )
    assert notifications._queues[EMAIL].qsize() == 3
    assert [row.status for row in wiring.session.rows] == [DeliveryStatus.queued] * 3

    started = asyncio.get_running_loop().time()
    await notifications.stop()
    elapsed = asyncio.get_running_loop().time() - started

    assert elapsed < notifications.SHUTDOWN_BUDGET_SECONDS
    assert [row.status for row in wiring.session.rows] == [DeliveryStatus.failed] * 3
    assert {row.error for row in wiring.session.rows} == {"shutdown"}
    assert notifications._queues[EMAIL].qsize() == 0

    await notifications.stop()
    assert [row.status for row in wiring.session.rows] == [DeliveryStatus.failed] * 3


async def test_a_cancelled_stop_finishes_the_queued_row_write_before_it_propagates(
    wire: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A shutdown step may be cancelled; the queued-row write in flight is not abandoned.

    The lifespan cancels the shutdown step that calls :func:`stop` once its share of the
    deadline is spent, and a commit interrupted there leaves the session's transaction stuck
    in progress. The write therefore runs to completion, and only then does the cancellation
    propagate.
    """
    wiring = wire()
    await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )
    entered = asyncio.Event()
    release = asyncio.Event()
    original_execute = wiring.session.execute

    async def slow_execute(statement: Any) -> Any:
        entered.set()
        await release.wait()
        return await original_execute(statement)

    monkeypatch.setattr(wiring.session, "execute", slow_execute)

    stopping = asyncio.ensure_future(notifications.stop())
    await asyncio.wait_for(entered.wait(), timeout=5.0)
    stopping.cancel()
    await asyncio.sleep(0)
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await stopping

    assert [row.status for row in wiring.session.rows] == [DeliveryStatus.failed]
    assert {row.error for row in wiring.session.rows} == {"shutdown"}


async def test_stop_releases_the_claims_of_the_queued_jobs_it_drains(wire: Any) -> None:
    """Shutdown fails the queued rows, so nothing is in flight for them any more."""
    wiring = wire()
    await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )
    assert notifications._in_flight

    await notifications.stop()

    assert notifications._in_flight == {}
    assert wiring.session.rows[0].error == "shutdown"
    ids = await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )
    assert ids == [2]


async def test_stop_cancels_running_workers_inside_the_budget(wire: Any) -> None:
    wire()
    await notifications.start()

    started = asyncio.get_running_loop().time()
    await notifications.stop()
    elapsed = asyncio.get_running_loop().time() - started

    assert elapsed < notifications.SHUTDOWN_BUDGET_SECONDS
    assert notifications._tasks == []


async def test_stop_cancels_a_worker_stuck_in_a_slow_relay(
    wire: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An attempt that never answers is cancelled inside the budget, and its row is failed."""
    wiring = wire()
    entered = asyncio.Event()
    never = asyncio.Event()

    async def hanging(message: Any, /, **kwargs: Any) -> None:
        entered.set()
        await never.wait()

    monkeypatch.setattr(aiosmtplib, "send", hanging)
    await notifications.start()

    await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )
    await asyncio.wait_for(entered.wait(), timeout=5.0)

    started = asyncio.get_running_loop().time()
    await notifications.stop()
    elapsed = asyncio.get_running_loop().time() - started

    assert elapsed < notifications.SHUTDOWN_BUDGET_SECONDS
    assert notifications._tasks == []
    assert wiring.session.rows[0].status == DeliveryStatus.failed
    assert wiring.session.rows[0].error == "shutdown"


async def test_worker_loop_survives_an_unexpected_exception(
    wire: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    wiring = wire()
    processed: list[int] = []

    async def flaky(job: DeliveryJob) -> None:
        processed.append(job.delivery_id)
        if len(processed) == 1:
            raise RuntimeError("unexpected failure")

    monkeypatch.setattr(notifications, "_process_job", flaky)
    await notifications.start()

    await enqueue(
        wiring.session,
        instance=_instance(id=42),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )
    await enqueue(
        wiring.session,
        instance=_instance(id=43),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )
    await asyncio.wait_for(notifications._queues[EMAIL].join(), timeout=5.0)

    assert processed == [1, 2]
    assert notifications._tasks
    assert not notifications._tasks[0].done()

    await notifications.stop()


async def test_reset_notifications_drains_queues_and_clears_breaker_and_gate(wire: Any) -> None:
    wiring = wire()
    await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )
    notifications._breakers[EMAIL].failures = BREAKER_THRESHOLD
    notifications._breakers[EMAIL].open_until = 123.0
    notifications._slack_last_post = 456.0

    notifications.reset_notifications()

    assert notifications._queues[EMAIL].qsize() == 0
    assert notifications._breakers[EMAIL].failures == 0
    assert notifications._breakers[EMAIL].open_until is None
    assert notifications._slack_last_post is None
    assert notifications._in_flight == {}
    await asyncio.wait_for(notifications._queues[EMAIL].join(), timeout=1.0)


async def test_cancel_workers_drops_every_worker_task_and_writes_no_row(wire: Any) -> None:
    """``cancel_workers`` ends the dispatchers without ``stop``'s database writes."""
    wiring = wire()
    notifications._tasks.extend(asyncio.create_task(asyncio.sleep(3600)) for _ in range(2))
    tasks = list(notifications._tasks)

    assert await notifications.cancel_workers() == 2

    assert notifications._tasks == []
    assert [task.cancelled() for task in tasks] == [True, True]
    assert wiring.session.rows == []
    assert await notifications.cancel_workers() == 0


async def test_recording_a_vanished_row_is_logged_and_does_not_raise(wire: Any) -> None:
    wiring = wire()

    await notifications._mark_delivery(999, status=DeliveryStatus.failed, error="gone")

    assert wiring.session.rows == []


async def test_recording_a_database_failure_is_logged_and_does_not_raise(wire: Any) -> None:
    wiring = wire()
    job = await _queued_job(wiring, channel=EMAIL)

    async def broken_get(model: Any, ident: Any, **kwargs: Any) -> Any:
        raise RuntimeError("connection lost")

    async def broken_execute(statement: Any) -> Any:
        raise RuntimeError("connection lost")

    wiring.session.get = broken_get  # type: ignore[method-assign]
    wiring.session.execute = broken_execute  # type: ignore[method-assign]

    await notifications._mark_delivery(job.delivery_id, status=DeliveryStatus.failed, error="gone")
    await notifications._fail_queued_deliveries("shutdown")
    await notifications._record_sent(job, 1, 5)

    assert wiring.session.deliveries[job.delivery_id].status == DeliveryStatus.queued


async def test_a_successful_send_updates_an_existing_state_row_in_place(wire: Any) -> None:
    state = _state(last_status="pending", suppressed_count=4)
    wiring = wire(states=[state])

    job = await _queued_job(wiring, channel=EMAIL)
    await notifications._process_job(job)

    assert wiring.session.rows[0].status == DeliveryStatus.sent
    assert len(wiring.session.states) == 1
    assert state.last_status == "firing"
    assert state.suppressed_count == 4
    assert state.last_sent_at is not None


async def test_recording_a_sent_delivery_whose_row_vanished_writes_no_state(
    wire: Any, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger="app.services.notifications")
    wiring = wire()
    job = await _queued_job(wiring, channel=EMAIL)
    wiring.session.deliveries.clear()

    await notifications._record_sent(job, 1, 12)

    assert wiring.session.rows == []
    assert wiring.session.states == []
    assert "no longer exists" in caplog.text
    assert [record for record in caplog.records if record.levelno >= logging.ERROR] == []


async def test_recording_a_sent_delivery_for_a_deleted_instance_writes_nothing(
    wire: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """A host delete that took the instance leaves no outcome to record.

    The recording transaction reads the instance row first and locked, so an
    instance that is already gone is seen as gone: nothing is written, the send is
    reported at INFO and no ERROR is logged for a delivery that did reach the
    recipient.
    """
    caplog.set_level(logging.DEBUG, logger="app.services.notifications")
    wiring = wire(instance_exists=False)
    job = await _queued_job(wiring, channel=EMAIL)

    await notifications._record_sent(job, 1, 12)

    assert wiring.session.rows[0].status == DeliveryStatus.queued
    assert wiring.session.states == []
    assert "no longer exists" in caplog.text
    assert [record for record in caplog.records if record.levelno >= logging.ERROR] == []


async def test_the_recording_paths_lock_the_rows_a_host_delete_cascades(wire: Any) -> None:
    """Every recording write locks the row a cascade delete would take.

    ``_record_sent`` locks the parent instance ``FOR KEY SHARE`` as its session's
    first statement — the delete's ``FOR UPDATE`` on that row then waits for the
    commit — ``_mark_delivery`` locks its delivery row the same way, and the
    shutdown batch locks every queued row ``FOR UPDATE`` before updating it.
    """
    wiring = wire()
    job = await _queued_job(wiring, channel=EMAIL)

    await notifications._record_sent(job, 1, 5)
    await notifications._mark_delivery(
        job.delivery_id, status=DeliveryStatus.failed, error="gone", sent_at=datetime.now(tz=UTC)
    )
    await notifications._fail_queued_deliveries("shutdown")

    key_share = {"read": True, "key_share": True}
    assert [(model, kwargs) for model, _ident, kwargs in wiring.session.get_calls] == [
        (AlertInstance, {"with_for_update": key_share}),
        (NotificationDelivery, {}),
        (NotificationDelivery, {"with_for_update": key_share}),
    ]
    batch = [
        str(statement) for statement in wiring.session.statements if "FOR UPDATE" in str(statement)
    ]
    assert len(batch) == 1
    assert "notification_deliveries.status" in batch[0]


async def test_stop_logs_a_worker_that_ended_with_an_error(
    wire: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="app.services.notifications")
    wire()

    async def doomed(channel: str) -> None:
        raise RuntimeError("worker crashed")

    monkeypatch.setattr(notifications, "_worker_loop", doomed)
    await notifications.start()
    # Gathering the started tasks is the yield point: the worker raises on its first
    # step, so nothing here waits on a timer.
    await asyncio.gather(*notifications._tasks, return_exceptions=True)

    await notifications.stop()

    assert notifications._tasks == []
    assert "notification worker stopped with RuntimeError" in caplog.text


async def test_stop_records_rows_even_when_the_session_is_unavailable(wire: Any) -> None:
    wire()
    await enqueue(
        _FakeSession(),
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )

    await notifications.stop()

    assert notifications._queues[EMAIL].qsize() == 0


# -------------------------------------------------------------------------- secrets


async def test_no_secret_reaches_a_log_line_or_the_error_column(
    wire: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger="app.services.notifications")
    settings = _real_settings(monkeypatch)
    assert settings.slack_webhook_url == WEBHOOK_URL
    assert settings.smtp_password == SMTP_PASSWORD
    wiring = wire(settings=settings)

    wiring.slack.responses[:] = [
        httpx.ConnectError(f"failed to connect to {WEBHOOK_URL}") for _ in range(MAX_ATTEMPTS)
    ]
    relay_error = f"relay refused {WEBHOOK_URL} with {SMTP_PASSWORD}"
    wiring.smtp.responses[:] = [RuntimeError(relay_error) for _ in range(MAX_ATTEMPTS)]

    slack_job = await _queued_job(wiring, channel=SLACK)
    email_job = await _queued_job(wiring, channel=EMAIL)
    await notifications._process_job(slack_job)
    await notifications._process_job(email_job)

    assert len(wiring.session.rows) == 2
    for row in wiring.session.rows:
        assert row.status == DeliveryStatus.failed
        assert row.error is not None
        assert WEBHOOK_URL not in row.error
        assert _WEBHOOK_PATH not in row.error
        assert SMTP_PASSWORD not in row.error

    assert WEBHOOK_URL not in caplog.text
    assert _WEBHOOK_PATH not in caplog.text
    assert SMTP_PASSWORD not in caplog.text


def test_module_imports_without_configuration_or_the_transport_layer() -> None:
    env = {key: value for key, value in os.environ.items() if not key.startswith("FLEETVIEW_")}
    code = (
        "import sys\n"
        "import app.services.notifications as notifications\n"
        "assert 'app.api' not in sys.modules\n"
        "assert 'app.services.alerting' not in sys.modules\n"
        "assert callable(notifications.enqueue)\n"
        "assert callable(notifications.start)\n"
        "print('ok')\n"
    )

    result = subprocess.run(  # noqa: S603 - a fixed argv, no shell
        [sys.executable, "-c", code],
        cwd=BACKEND_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "ok"


# --------------------------------------------------------------------------- health


async def test_health_reports_every_channel_down_before_the_workers_start(wire: Any) -> None:
    wire()

    report = notifications.health()

    assert report.ok is False
    assert list(report.channels) == list(CHANNELS)
    for channel in CHANNELS:
        state = report.channels[channel]
        assert state.channel == channel
        assert state.enabled is True
        assert state.worker_running is False
        assert state.queue_depth == 0
        assert state.queue_size == QUEUE_SIZE
        assert state.breaker_failures == 0
        assert state.breaker_open is False
        assert state.breaker_open_seconds == 0.0
        assert state.last_failure_at is None
        assert state.last_error is None
    assert report.detail == "email dispatcher is not running; slack dispatcher is not running"
    assert report.last_failure_at is None
    assert report.last_error is None


async def test_health_reports_running_workers_and_the_queue_depth(wire: Any) -> None:
    wiring = wire()
    await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        value=93.2,
        now=NOW,
    )
    assert notifications.health().channels[EMAIL].queue_depth == 1

    await notifications.start()

    running = notifications.health()
    assert running.ok is True
    assert running.detail == "email and slack notification dispatchers running"
    assert {channel: state.worker_running for channel, state in running.channels.items()} == {
        EMAIL: True,
        SLACK: True,
    }
    assert running.channels[EMAIL].queue_depth == 1
    assert running.channels[EMAIL].queue_size == QUEUE_SIZE
    assert running.channels[SLACK].queue_depth == 0

    await notifications.stop()

    stopped = notifications.health()
    assert stopped.ok is False
    assert {channel: state.worker_running for channel, state in stopped.channels.items()} == {
        EMAIL: False,
        SLACK: False,
    }


async def test_health_reports_an_open_circuit_breaker(wire: Any, clock: _Clock) -> None:
    wiring = wire()
    wiring.slack.responses[:] = [
        _FakeResponse(500) for _ in range(BREAKER_THRESHOLD * MAX_ATTEMPTS)
    ]

    for _ in range(BREAKER_THRESHOLD):
        await notifications._process_job(await _queued_job(wiring, channel=SLACK))

    report = notifications.health()

    slack_state = report.channels[SLACK]
    assert slack_state.breaker_open is True
    assert slack_state.breaker_open_seconds == BREAKER_COOLDOWN_SECONDS
    assert slack_state.breaker_failures == BREAKER_THRESHOLD
    assert report.channels[EMAIL].breaker_open is False
    assert report.channels[EMAIL].breaker_open_seconds == 0.0
    assert report.channels[EMAIL].breaker_failures == 0
    assert report.ok is False
    assert "slack circuit breaker is open" in report.detail


async def test_health_reports_a_channel_failure_and_a_later_success_clears_it(wire: Any) -> None:
    wiring = wire()
    wiring.slack.responses[:] = [_FakeResponse(500) for _ in range(MAX_ATTEMPTS)]
    await notifications._process_job(await _queued_job(wiring, channel=SLACK))

    failed = notifications.health()
    slack_state = failed.channels[SLACK]
    assert failed.ok is False
    assert slack_state.last_error == "slack webhook answered 500"
    assert slack_state.last_failure_at is not None
    assert failed.last_error == slack_state.last_error
    assert failed.last_failure_at == slack_state.last_failure_at
    assert failed.channels[EMAIL].last_error is None
    assert failed.channels[EMAIL].last_failure_at is None
    assert failed.detail == (
        "email dispatcher is not running; "
        "slack dispatcher is not running; "
        "slack delivery failed: slack webhook answered 500"
    )

    await notifications.start()
    assert notifications.health().detail == "slack delivery failed: slack webhook answered 500"
    await notifications.stop()

    wiring.slack.responses[:] = [_FakeResponse(200)]
    await notifications._process_job(await _queued_job(wiring, channel=SLACK))
    await notifications.start()

    cleared = notifications.health()
    assert cleared.channels[SLACK].last_error is None
    assert cleared.channels[SLACK].last_failure_at is None
    assert cleared.last_error is None
    assert cleared.last_failure_at is None
    assert cleared.ok is True
    assert cleared.detail == "email and slack notification dispatchers running"
    await notifications.stop()


async def test_health_reports_a_delivery_whose_channel_queue_was_full(
    wire: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    wiring = wire()
    monkeypatch.setitem(notifications._queues, EMAIL, asyncio.Queue(maxsize=1))
    notifications._queues[EMAIL].put_nowait(_job())

    await enqueue(
        wiring.session,
        instance=_instance(),
        rule=_rule(),
        host=_host(),
        channels=[EMAIL],
        now=NOW,
    )

    report = notifications.health()
    state = report.channels[EMAIL]
    assert state.last_error == "queue_full"
    assert state.last_failure_at is not None
    assert state.queue_depth == 1
    assert state.queue_size == QUEUE_SIZE
    assert report.ok is False
    assert report.last_error == "queue_full"
    assert "email delivery failed: queue_full" in report.detail


async def test_health_treats_a_disabled_channel_as_configured_off(wire: Any) -> None:
    wire(settings=_settings(slack_channel_enabled=False, slack_webhook_url=None))
    await notifications.start()

    report = notifications.health()

    assert report.channels[SLACK].enabled is False
    assert report.channels[SLACK].worker_running is False
    assert report.channels[EMAIL].enabled is True
    assert report.channels[EMAIL].worker_running is True
    assert report.ok is True
    assert report.detail == "email notification dispatcher running"
    await notifications.stop()


async def test_health_with_no_channel_configured_is_ok_and_says_so(wire: Any) -> None:
    wire(
        settings=_settings(
            smtp_host=None,
            smtp_from=None,
            email_channel_enabled=False,
            slack_webhook_url=None,
            slack_channel_enabled=False,
        )
    )

    report = notifications.health()

    assert report.ok is True
    assert report.detail == "no notification channel is configured"
    assert {channel: state.enabled for channel, state in report.channels.items()} == {
        EMAIL: False,
        SLACK: False,
    }


async def test_health_never_carries_a_secret(wire: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    settings = _real_settings(monkeypatch)
    wiring = wire(settings=settings)
    wiring.slack.responses[:] = [
        httpx.ConnectError(f"failed to connect to {WEBHOOK_URL}") for _ in range(MAX_ATTEMPTS)
    ]
    wiring.smtp.responses[:] = [
        RuntimeError(f"relay refused {WEBHOOK_URL} with {SMTP_PASSWORD}")
        for _ in range(MAX_ATTEMPTS)
    ]

    slack_job = await _queued_job(wiring, channel=SLACK)
    email_job = await _queued_job(wiring, channel=EMAIL)
    await notifications._process_job(slack_job)
    await notifications._process_job(email_job)

    report = notifications.health()
    rendered = repr(report)

    assert report.channels[SLACK].last_error == "slack webhook request failed (ConnectError)"
    assert report.channels[EMAIL].last_error == "relay refused *** with ***"
    assert WEBHOOK_URL not in rendered
    assert _WEBHOOK_PATH not in rendered
    assert SMTP_PASSWORD not in rendered


async def test_a_send_whose_delivery_row_vanished_is_recorded_quietly(
    wire: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """A delivery deleted under the worker is a no-op, not a bookkeeping failure.

    The alert instance was deleted while the send was in flight, and its
    ``notification_deliveries`` and ``notification_state`` rows cascade with it,
    so the row's absence means there is nothing left to record. The send itself
    succeeded: no ERROR is logged, no state row is created for the instance that
    no longer exists, and the channel stays healthy.
    """
    caplog.set_level(logging.DEBUG, logger="app.services.notifications")
    wiring = wire()
    job = await _queued_job(wiring, channel=EMAIL)
    wiring.session.deliveries.clear()

    await notifications._process_job(job)

    assert len(wiring.smtp.messages) == 1
    assert wiring.session.rows == []
    assert wiring.session.states == []
    assert "no longer exists" in caplog.text
    assert [
        record
        for record in caplog.records
        if record.levelno >= logging.ERROR and record.name == "app.services.notifications"
    ] == []
    assert notifications.health().channels[EMAIL].last_error is None
