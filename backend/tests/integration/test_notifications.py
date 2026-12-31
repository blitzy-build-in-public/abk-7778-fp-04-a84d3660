"""Integration tests for ``app.services.notifications`` against a real PostgreSQL.

What is asserted here the unit suite's fake session cannot show: the rows the
dispatch actually writes. A ``queued`` delivery is flushed before the job is
handed to a worker, and the hand-off waits for the transaction that wrote it to
commit — a rollback delivers nothing, a savepoint rollback drops only the jobs
recorded inside it, and a full queue is recorded as ``queue_full`` after the
commit — a delivered job lands ``sent`` with its attempt count, ``sent_at`` and
``latency_ms``, the ``notification_state`` row is created by the first send and
updated in place — keeping its ``suppressed_count`` — by the next, a repeat
inside ``repeat_interval_seconds`` increments that counter and writes no
delivery row, a state change sends again immediately, and ``stop`` marks every
still-queued row ``failed`` with ``error="shutdown"``.

A failed row carries its terminal timestamp too and is pruned by the 30-day
retention window of ``app.workers.retention`` once it is past it, and the
recording transaction holds the parent instance row lock a host delete's cascade
waits for, which a second connection asking for that row ``FOR UPDATE NOWAIT``
shows while the transaction is open.

The transports are a loopback SMTP sink and a loopback HTTP sink rather than
Mailpit and the Slack stub, so the adapters also travel their real protocol
paths for one round trip: aiosmtplib raises an SMTP 5xx for a refused recipient
and httpx reads a 429's ``Retry-After``. The composed-stack e2e suite asserts
the same delivery through Mailpit's API and the stub's ``/_recorded`` endpoint
(plan 0.10.2 #4).

The harness is the shared one in ``tests/conftest.py``: the schema is the one the Alembic
migrations build and it is truncated around every test, the host comes from ``make_host``,
and the configuration the workers read is a real :class:`app.settings.Settings` built by
``settings_factory`` from the loopback sinks' ports. This module's own transactions come
from a sessionmaker on the shared test engine, so a rollback, a savepoint and the row lock
of a recording transaction are the real thing.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email import message_from_string, policy
from typing import Any

import pytest
from sqlalchemy import delete, select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.db.models import (
    AlertInstance,
    AlertRule,
    DeliveryStatus,
    Host,
    NotificationDelivery,
    NotificationState,
)
from app.services import notifications
from app.services.notifications import EMAIL, SLACK
from app.settings import Settings
from app.workers import retention

pytestmark = pytest.mark.integration

RECIPIENT = "ops@example.com"
PUBLIC_URL = "http://127.0.0.1:20180"
NOW = datetime(2026, 5, 4, 10, 15, 0, tzinfo=UTC)


# ----------------------------------------------------------------------------- sinks


class _SmtpSink:
    """A minimal SMTP server that records each message and can refuse a recipient."""

    def __init__(self, *, rcpt_reply: str | None = None) -> None:
        self.rcpt_reply = rcpt_reply
        self.messages: list[str] = []
        self._server: asyncio.AbstractServer | None = None
        self.port = 0

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        assert self._server.sockets is not None
        self.port = int(self._server.sockets[0].getsockname()[1])

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await self._reply(writer, "220 localhost ESMTP")
        data: list[bytes] = []
        in_data = False
        try:
            while True:
                line = await reader.readline()
                if not line:
                    return
                if in_data:
                    if line in (b".\r\n", b".\n"):
                        in_data = False
                        self.messages.append(b"".join(data).decode("utf-8", "replace"))
                        data = []
                        await self._reply(writer, "250 OK")
                        continue
                    data.append(line[1:] if line.startswith(b"..") else line)
                    continue
                verb = line.strip().upper()
                if verb.startswith((b"EHLO", b"HELO")):
                    await self._reply(writer, "250 localhost")
                elif verb.startswith(b"MAIL FROM"):
                    await self._reply(writer, "250 OK")
                elif verb.startswith(b"RCPT TO"):
                    await self._reply(writer, self.rcpt_reply or "250 OK")
                elif verb.startswith(b"DATA"):
                    in_data = True
                    await self._reply(writer, "354 End data with <CR><LF>.<CR><LF>")
                elif verb.startswith(b"QUIT"):
                    await self._reply(writer, "221 Bye")
                    return
                else:
                    await self._reply(writer, "250 OK")
        finally:
            writer.close()
            with suppress(ConnectionError, OSError):
                await writer.wait_closed()

    async def _reply(self, writer: asyncio.StreamWriter, text: str) -> None:
        writer.write(f"{text}\r\n".encode("latin-1"))
        await writer.drain()


class _HttpSink:
    """A minimal HTTP/1.1 server recording each POST and replaying scripted replies."""

    def __init__(self, *replies: Any) -> None:
        self.replies: list[Any] = list(replies) or [200]
        self.requests: list[dict[str, Any]] = []
        self._server: asyncio.AbstractServer | None = None
        self.port = 0

    def payloads(self) -> list[dict[str, Any]]:
        """The JSON bodies received, in order."""
        return [json.loads(request["body"].decode("utf-8")) for request in self.requests]

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        assert self._server.sockets is not None
        self.port = int(self._server.sockets[0].getsockname()[1])

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            request_line = await reader.readline()
            if not request_line:
                return
            method, path, _ = request_line.decode("latin-1").split(" ", 2)
            headers: dict[str, str] = {}
            while True:
                line = await reader.readline()
                if line in (b"\r\n", b"\n", b""):
                    break
                name, _, value = line.decode("latin-1").partition(":")
                headers[name.strip().lower()] = value.strip()
            length = int(headers.get("content-length", "0"))
            body = await reader.readexactly(length) if length else b""
            self.requests.append({"method": method, "path": path, "headers": headers, "body": body})
            reply = self.replies.pop(0) if self.replies else 200
            status, extra = reply if isinstance(reply, tuple) else (reply, {})
            payload = b'{"ok":true}'
            extra_lines = "".join(f"{name}: {value}\r\n" for name, value in extra.items())
            head = (
                f"HTTP/1.1 {status} reply\r\n"
                "Content-Type: application/json\r\n"
                f"Content-Length: {len(payload)}\r\n"
                f"{extra_lines}"
                "Connection: close\r\n\r\n"
            ).encode("latin-1")
            writer.write(head + payload)
            await writer.drain()
        finally:
            writer.close()
            with suppress(ConnectionError, OSError):
                await writer.wait_closed()


# ---------------------------------------------------------------------------- fixture


@dataclass
class _Stack:
    """One test's sessionmaker, sinks and seeded identifiers."""

    sessionmaker: async_sessionmaker[AsyncSession]
    smtp: _SmtpSink
    http: _HttpSink
    settings: Settings
    host_id: str
    rule_id: int
    instance_id: int


@pytest.fixture(autouse=True)
def _quiet_notifications(monkeypatch: pytest.MonkeyPatch) -> None:
    """Never sleep for real: the retry backoff and the Slack gate are no-ops."""

    async def _no_sleep(_delay: float) -> None:
        return None

    monkeypatch.setattr(notifications, "sleeper", _no_sleep)
    notifications.reset_notifications()


@pytest.fixture(autouse=True)
async def _isolated() -> AsyncIterator[None]:
    """Leave no worker task running between tests."""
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
async def stack(
    db_session: AsyncSession,
    db_engine: AsyncEngine,
    make_host: Callable[..., Any],
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[_Stack]:
    """The shared schema with one host, rule, instance and the two loopback sinks.

    ``notifications.session_scope`` opens its own session on the shared test engine — the
    commit, rollback and row lock a recording transaction takes are therefore real — and
    the worker's configuration is a real ``Settings`` whose SMTP host and Slack webhook are
    the sinks' own ports.
    """
    smtp = _SmtpSink()
    http = _HttpSink()
    await smtp.start()
    await http.start()
    factory = async_sessionmaker(bind=db_engine, expire_on_commit=False)

    @asynccontextmanager
    async def _scope() -> AsyncIterator[AsyncSession]:
        async with factory() as session:
            try:
                yield session
                await session.commit()
            except BaseException:
                await session.rollback()
                raise

    settings = settings_factory(
        smtp_host="127.0.0.1",
        smtp_port=smtp.port,
        smtp_starttls=False,
        smtp_username=None,
        smtp_password=None,
        smtp_from="alerts@fleetview.local",
        slack_webhook_url=f"http://127.0.0.1:{http.port}/webhook",
        public_url=PUBLIC_URL,
    )
    monkeypatch.setattr(notifications, "session_scope", _scope)
    monkeypatch.setattr(notifications, "get_settings", lambda: settings)

    try:
        host, _token = await make_host(name="web-1")
        rule = AlertRule(
            name="High CPU",
            metric="cpu.usage_total",
            comparison="gt",
            threshold=90.0,
            unit="%",
            target="",
            consecutive_breaches=2,
            severity="critical",
            channels=[EMAIL, SLACK],
            channel_config={"recipients": [RECIPIENT]},
            repeat_interval_seconds=3600,
            enabled=True,
        )
        db_session.add(rule)
        await db_session.flush()
        instance = AlertInstance(
            host_id=host.id,
            rule_id=rule.id,
            target="",
            state="firing",
            severity="critical",
        )
        db_session.add(instance)
        await db_session.commit()
        yield _Stack(
            sessionmaker=factory,
            smtp=smtp,
            http=http,
            settings=settings,
            host_id=str(host.id),
            rule_id=int(rule.id),
            instance_id=int(instance.id),
        )
    finally:
        await smtp.stop()
        await http.stop()


# ---------------------------------------------------------------------------- helpers


async def _enqueue(
    stack: _Stack,
    *,
    channels: list[str] | None = None,
    event_type: str = "firing",
    state: str = "firing",
    now: datetime = NOW,
) -> list[int]:
    """Enqueue through the real ORM rows and commit, as ``alerting`` would."""
    async with stack.sessionmaker() as session:
        instance = await session.get(AlertInstance, stack.instance_id)
        rule = await session.get(AlertRule, stack.rule_id)
        host = await session.get(Host, stack.host_id)
        assert instance is not None and rule is not None and host is not None
        instance.state = state
        ids = await notifications.enqueue(
            session,
            instance=instance,
            rule=rule,
            host=host,
            channels=channels if channels is not None else [EMAIL, SLACK],
            event_type=event_type,
            value=93.2,
            now=now,
        )
        await session.commit()
        return ids


async def _enqueue_in(
    stack: _Stack,
    session: AsyncSession,
    *,
    channels: list[str] | None = None,
    event_type: str = "firing",
    state: str = "firing",
) -> list[int]:
    """Enqueue inside ``session`` and leave the transaction open for the caller."""
    instance = await session.get(AlertInstance, stack.instance_id)
    rule = await session.get(AlertRule, stack.rule_id)
    host = await session.get(Host, stack.host_id)
    assert instance is not None and rule is not None and host is not None
    instance.state = state
    return await notifications.enqueue(
        session,
        instance=instance,
        rule=rule,
        host=host,
        channels=channels if channels is not None else [EMAIL, SLACK],
        event_type=event_type,
        value=93.2,
        now=NOW,
    )


async def _deliveries(stack: _Stack) -> list[NotificationDelivery]:
    """Every delivery row, in creation order, read in a fresh session."""
    async with stack.sessionmaker() as session:
        result = await session.execute(
            select(NotificationDelivery).order_by(NotificationDelivery.id)
        )
        return list(result.scalars().all())


async def _states(stack: _Stack) -> list[NotificationState]:
    """Every ``notification_state`` row, ordered by channel."""
    async with stack.sessionmaker() as session:
        result = await session.execute(
            select(NotificationState).order_by(NotificationState.channel)
        )
        return list(result.scalars().all())


async def _drain() -> None:
    """Wait for both channel queues to be empty and every job recorded."""
    for queue in notifications._queues.values():
        await asyncio.wait_for(queue.join(), timeout=10.0)


# ------------------------------------------------------------------------------ tests


async def test_enqueue_writes_a_queued_row_per_channel_and_hands_over_the_job(
    stack: _Stack,
) -> None:
    ids = await _enqueue(stack)

    assert ids == [1, 2]
    rows = await _deliveries(stack)
    assert [(row.channel, row.status, row.recipient, row.attempts) for row in rows] == [
        (EMAIL, DeliveryStatus.queued, RECIPIENT, 0),
        (SLACK, DeliveryStatus.queued, SLACK, 0),
    ]
    assert notifications._queues[EMAIL].qsize() == 1
    assert notifications._queues[SLACK].qsize() == 1


async def test_a_rolled_back_transaction_delivers_nothing(stack: _Stack) -> None:
    async with stack.sessionmaker() as session:
        ids = await _enqueue_in(stack, session, channels=[EMAIL])

        assert len(ids) == 1
        assert notifications._queues[EMAIL].qsize() == 0
        assert await _deliveries(stack) == []

        await session.rollback()

        assert notifications._PENDING_KEY not in session.info

    assert notifications._queues[EMAIL].qsize() == 0
    assert await _deliveries(stack) == []
    # The job the rollback discarded is nothing in flight, so the transition is
    # free to be delivered by the next evaluation.
    assert notifications._in_flight == {}
    again = await _enqueue(stack, channels=[EMAIL])
    assert len(again) == 1
    rows = await _deliveries(stack)
    assert [(row.id, row.channel, row.status) for row in rows] == [
        (again[0], EMAIL, DeliveryStatus.queued)
    ]


async def test_two_enqueues_of_one_transition_queue_one_delivery(stack: _Stack) -> None:
    """The second evaluation finds no ``notification_state`` row and still queues nothing.

    Nothing has been sent yet, so the row that suppresses a repeat carries no
    timestamp: the in-flight claim on the transition is what stops the sweep tick or
    an arriving report from queueing a second delivery of the same firing (plan 0.4.6).
    """
    first = await _enqueue(stack, channels=[EMAIL])
    second = await _enqueue(stack, channels=[EMAIL])

    assert first == [1]
    assert second == []
    rows = await _deliveries(stack)
    assert [(row.id, row.channel, row.status) for row in rows] == [
        (1, EMAIL, DeliveryStatus.queued)
    ]
    assert notifications._queues[EMAIL].qsize() == 1
    assert await _states(stack) == []


async def test_the_claim_of_a_delivered_transition_is_released(stack: _Stack) -> None:
    await notifications.start()
    await _enqueue(stack, channels=[EMAIL])
    await _drain()
    await notifications.stop()

    assert notifications._in_flight == {}
    states = await _states(stack)
    assert [(state.channel, state.last_status) for state in states] == [(EMAIL, "firing")]
    assert states[0].last_sent_at is not None


async def test_the_job_is_handed_over_only_after_the_commit(stack: _Stack) -> None:
    async with stack.sessionmaker() as session:
        ids = await _enqueue_in(stack, session, channels=[EMAIL])

        assert len(ids) == 1
        assert notifications._queues[EMAIL].qsize() == 0
        assert await _deliveries(stack) == []

        await session.commit()

        assert notifications._PENDING_KEY not in session.info

    assert notifications._queues[EMAIL].qsize() == 1
    rows = await _deliveries(stack)
    assert [(row.id, row.channel, row.status) for row in rows] == [
        (ids[0], EMAIL, DeliveryStatus.queued)
    ]
    job = notifications._queues[EMAIL].get_nowait()
    notifications._queues[EMAIL].task_done()
    assert job.delivery_id == ids[0]


async def test_a_savepoint_rollback_drops_only_the_job_recorded_inside_it(
    stack: _Stack,
) -> None:
    async with stack.sessionmaker() as session:
        outer = await _enqueue_in(stack, session, channels=[EMAIL])
        savepoint = await session.begin_nested()
        # A second transition of the same instance — the resolution — so the two
        # enqueues are two deliveries rather than one delivered twice.
        inner = await _enqueue_in(
            stack, session, channels=[EMAIL], event_type="resolved", state="resolved"
        )

        await savepoint.rollback()

        assert len(outer) == 1 and len(inner) == 1
        assert notifications._queues[EMAIL].qsize() == 0
        pending = session.info[notifications._PENDING_KEY]
        assert [entry.job.delivery_id for entry in pending] == outer
        await session.commit()

    assert notifications._queues[EMAIL].qsize() == 1
    job = notifications._queues[EMAIL].get_nowait()
    notifications._queues[EMAIL].task_done()
    assert job.delivery_id == outer[0]
    rows = await _deliveries(stack)
    assert [row.id for row in rows] == [outer[0]]


async def test_a_released_savepoint_hands_over_its_job_only_at_the_root_commit(
    stack: _Stack,
) -> None:
    async with stack.sessionmaker() as session:
        outer = await _enqueue_in(stack, session, channels=[EMAIL])
        async with session.begin_nested():
            # The instance's resolution, which is a delivery of its own.
            inner = await _enqueue_in(
                stack, session, channels=[EMAIL], event_type="resolved", state="resolved"
            )

        assert len(outer) == 1 and len(inner) == 1
        assert notifications._queues[EMAIL].qsize() == 0
        await session.commit()

    assert notifications._queues[EMAIL].qsize() == 2
    jobs = [notifications._queues[EMAIL].get_nowait() for _ in range(2)]
    for _ in jobs:
        notifications._queues[EMAIL].task_done()
    assert [job.delivery_id for job in jobs] == outer + inner


async def test_a_full_queue_is_recorded_after_the_commit(
    stack: _Stack, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="app.services.notifications")
    queue: asyncio.Queue[notifications.DeliveryJob] = asyncio.Queue(maxsize=1)
    monkeypatch.setitem(notifications._queues, EMAIL, queue)
    first = await _enqueue(stack, channels=[EMAIL])
    assert queue.qsize() == 1
    assert notifications._background == set()

    # The instance's resolution: a second transition, so it is a second delivery
    # that can find the queue full.
    second = await _enqueue(stack, channels=[EMAIL], event_type="resolved", state="resolved")

    assert queue.qsize() == 1
    assert len(notifications._background) == 1
    assert "queue_full" in caplog.text
    await asyncio.wait(set(notifications._background), timeout=5.0)
    await asyncio.sleep(0)
    assert notifications._background == set()

    rows = await _deliveries(stack)
    assert [(row.id, row.status, row.error) for row in rows] == [
        (first[0], DeliveryStatus.queued, None),
        (second[0], DeliveryStatus.failed, "queue_full"),
    ]
    failed = notifications.health()
    assert failed.channels[EMAIL].last_error == "queue_full"
    assert failed.channels[EMAIL].last_failure_at is not None
    assert "email delivery failed: queue_full" in failed.detail


async def test_one_enqueue_produces_one_sent_email_and_one_sent_slack(stack: _Stack) -> None:
    await notifications.start()
    await _enqueue(stack)
    await _drain()
    await notifications.stop()

    rows = await _deliveries(stack)
    assert [(row.channel, row.status, row.attempts) for row in rows] == [
        (EMAIL, DeliveryStatus.sent, 1),
        (SLACK, DeliveryStatus.sent, 1),
    ]
    for row in rows:
        assert row.sent_at is not None
        assert row.latency_ms is not None
        assert row.error is None

    assert len(stack.smtp.messages) == 1
    message = message_from_string(stack.smtp.messages[0], policy=policy.default)
    assert message["Subject"] == "[FIRING] web-1 \u2014 CPU above 90%"
    assert message["To"] == "ops@example.com"
    assert message["From"] == "alerts@fleetview.local"
    plain = message.get_body(preferencelist=("plain",))
    assert plain is not None
    body = plain.get_content()
    assert "Host: web-1" in body
    assert "Observed: 93.2%" in body
    assert "Threshold: 90%" in body
    assert f"Link: {PUBLIC_URL}/alerts?alert={stack.instance_id}" in body
    html = message.get_body(preferencelist=("html",))
    assert html is not None
    assert "<table" in html.get_content()

    assert len(stack.http.requests) == 1
    request = stack.http.requests[0]
    assert request["method"] == "POST"
    assert request["path"] == "/webhook"
    payload = stack.http.payloads()[0]
    assert payload["text"] == "[FIRING] web-1 \u2014 CPU above 90%"
    assert "*Host:* web-1" in payload["blocks"][0]["text"]["text"]
    assert (
        f"<{PUBLIC_URL}/alerts?alert={stack.instance_id}|"
        in (payload["blocks"][1]["elements"][0]["text"])
    )

    states = await _states(stack)
    assert [(state.channel, state.last_status) for state in states] == [
        (EMAIL, "firing"),
        (SLACK, "firing"),
    ]
    assert all(state.last_sent_at is not None for state in states)
    assert all(state.suppressed_count == 0 for state in states)


async def test_a_repeat_is_suppressed_and_a_state_change_sends_again(stack: _Stack) -> None:
    assert await _enqueue(stack, channels=[EMAIL]) == [1]
    first_job = notifications._queues[EMAIL].get_nowait()
    notifications._queues[EMAIL].task_done()
    await notifications._process_job(first_job)
    assert (await _deliveries(stack))[0].status == DeliveryStatus.sent

    later = datetime.now(tz=UTC) + timedelta(seconds=30)
    suppressed_ids = await _enqueue(stack, channels=[EMAIL], now=later)
    rows = await _deliveries(stack)
    assert suppressed_ids == []
    assert [row.status for row in rows] == [DeliveryStatus.sent]
    assert notifications._queues[EMAIL].qsize() == 0
    state = (await _states(stack))[0]
    assert state.suppressed_count == 1

    resolved_ids = await _enqueue(
        stack, channels=[EMAIL], event_type="resolved", state="resolved", now=later
    )
    resolved_job = notifications._queues[EMAIL].get_nowait()
    notifications._queues[EMAIL].task_done()
    await notifications._process_job(resolved_job)

    rows = await _deliveries(stack)
    assert resolved_ids == [2]
    assert [row.status for row in rows] == [DeliveryStatus.sent, DeliveryStatus.sent]
    state = (await _states(stack))[0]
    assert state.last_status == "resolved"
    assert state.suppressed_count == 1
    resolved = message_from_string(stack.smtp.messages[1], policy=policy.default)
    assert resolved["Subject"] == "[RESOLVED] web-1 \u2014 CPU above 90%"
    assert (
        "This alert has been resolved."
        in resolved.get_body(preferencelist=("plain",)).get_content()
    )


async def test_a_five_hundred_from_the_webhook_fails_slack_while_email_is_sent(
    stack: _Stack,
) -> None:
    stack.http.replies[:] = [500, 500, 500]
    await notifications.start()
    await _enqueue(stack)
    await _drain()
    await notifications.stop()

    rows = await _deliveries(stack)
    email_row, slack_row = rows
    assert email_row.status == DeliveryStatus.sent
    assert email_row.attempts == 1
    assert slack_row.status == DeliveryStatus.failed
    assert slack_row.attempts == 3
    assert slack_row.error is not None
    assert "slack webhook answered 500" in slack_row.error
    assert len(stack.http.requests) == 3
    assert len(stack.smtp.messages) == 1
    assert (await _states(stack))[0].channel == EMAIL


async def test_a_rate_limited_webhook_retries_after_its_retry_after(stack: _Stack) -> None:
    stack.http.replies[:] = [(429, {"Retry-After": "0"}), 200]
    await notifications.start()
    await _enqueue(stack, channels=[SLACK])
    await _drain()
    await notifications.stop()

    rows = await _deliveries(stack)
    assert len(rows) == 1
    assert rows[0].status == DeliveryStatus.sent
    assert rows[0].attempts == 2
    assert len(stack.http.requests) == 2


async def test_an_smtp_five_hundred_fails_the_row_once_and_is_redacted(stack: _Stack) -> None:
    stack.smtp.rcpt_reply = "550 5.1.1 recipient refused"
    await notifications.start()
    await _enqueue(stack, channels=[EMAIL])
    await _drain()
    await notifications.stop()

    rows = await _deliveries(stack)
    assert len(rows) == 1
    assert rows[0].status == DeliveryStatus.failed
    assert rows[0].attempts == 1
    assert rows[0].error == "smtp refused the message (550)"
    assert stack.smtp.messages == []


async def test_a_failed_delivery_carries_sent_at_and_ages_out_of_its_window(
    stack: _Stack,
) -> None:
    """A failed row is stamped and pruned by the 30-day window as a sent one is.

    ``sent_at`` is the delivery's terminal timestamp (plan 0.4.4): a permanent
    SMTP refusal ends the attempt series, so the row carries the instant it was
    recorded failed, and the hourly retention worker deletes it once it is past 30
    days. Without the stamp the row would never satisfy ``sent_at < cutoff`` and
    would survive until its alert instance is dropped at 400 days.
    """
    stack.smtp.rcpt_reply = "550 5.1.1 recipient refused"
    await notifications.start()
    await _enqueue(stack, channels=[EMAIL])
    await _drain()
    await notifications.stop()

    failed = (await _deliveries(stack))[0]
    assert failed.status == DeliveryStatus.failed
    assert failed.sent_at is not None

    # A second row two days younger, so one run of the window has a row to remove
    # and a row to keep: the retained one is inside the 30 days measured backwards
    # from the run's injected clock.
    async with stack.sessionmaker() as session:
        session.add(
            NotificationDelivery(
                instance_id=stack.instance_id,
                channel=EMAIL,
                recipient=RECIPIENT,
                status=DeliveryStatus.failed,
                attempts=1,
                error="inside the window",
                sent_at=failed.sent_at + timedelta(days=2),
            )
        )
        await session.commit()

    window = next(
        entry for entry in retention.RETENTION_WINDOWS if entry.table == "notification_deliveries"
    )
    async with stack.sessionmaker() as session:
        results = await retention.enforce(
            session, now=failed.sent_at + timedelta(days=31), windows=(window,)
        )

    assert [(result.table, result.status, result.deleted) for result in results] == [
        ("notification_deliveries", "ok", 1)
    ]
    assert [row.error for row in await _deliveries(stack)] == ["inside the window"]


async def test_stop_marks_queued_rows_failed_in_the_database(stack: _Stack) -> None:
    # Three deliveries of three distinct transitions: the firing on both channels
    # and the resolution on email.
    await _enqueue(stack, channels=[EMAIL, SLACK])
    await _enqueue(stack, channels=[EMAIL], event_type="resolved", state="resolved")
    assert [row.status for row in await _deliveries(stack)] == [DeliveryStatus.queued] * 3

    await notifications.stop()

    rows = await _deliveries(stack)
    assert [row.status for row in rows] == [DeliveryStatus.failed] * 3
    assert {row.error for row in rows} == {"shutdown"}
    assert notifications._queues[EMAIL].qsize() == 0


async def test_a_disabled_channel_writes_no_row_and_the_other_still_delivers(
    stack: _Stack,
) -> None:
    # A channel is enabled by its configuration alone: clearing the webhook disables Slack,
    # which ``Settings.slack_channel_enabled`` reports from the field's own value.
    stack.settings.slack_webhook_url = None
    await notifications.start()
    ids = await _enqueue(stack)
    await _drain()
    await notifications.stop()

    assert ids == [1]
    rows = await _deliveries(stack)
    assert [(row.channel, row.status) for row in rows] == [(EMAIL, DeliveryStatus.sent)]
    assert stack.http.requests == []


async def test_a_temporary_rcpt_refusal_hides_the_address_and_health_clears_on_success(
    stack: _Stack, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.ERROR, logger="app.services.notifications")
    stack.smtp.rcpt_reply = f"450 4.2.1 <{RECIPIENT}> mailbox busy"
    await notifications.start()

    await _enqueue(stack, channels=[EMAIL])
    await _drain()

    rows = await _deliveries(stack)
    assert len(rows) == 1
    assert rows[0].status == DeliveryStatus.failed
    assert rows[0].attempts == notifications.MAX_ATTEMPTS
    assert rows[0].error == "smtp temporarily refused the recipients (450)"
    assert RECIPIENT not in rows[0].error
    errors = [
        record
        for record in caplog.records
        if record.levelno == logging.ERROR and record.name == "app.services.notifications"
    ]
    assert errors, "the undelivered alert must reach the ERROR log"
    assert RECIPIENT not in caplog.text
    assert stack.smtp.messages == []

    failed = notifications.health()
    assert failed.ok is False
    assert failed.detail == "email delivery failed: smtp temporarily refused the recipients (450)"
    assert failed.channels[EMAIL].worker_running is True
    assert failed.channels[EMAIL].last_error == "smtp temporarily refused the recipients (450)"
    assert failed.channels[EMAIL].last_failure_at is not None
    assert failed.channels[EMAIL].breaker_failures == 1
    assert failed.channels[EMAIL].breaker_open is False
    assert failed.last_error == failed.channels[EMAIL].last_error
    assert failed.last_failure_at == failed.channels[EMAIL].last_failure_at

    stack.smtp.rcpt_reply = None
    await _enqueue(stack, channels=[EMAIL])
    await _drain()

    rows = await _deliveries(stack)
    assert [row.status for row in rows] == [DeliveryStatus.failed, DeliveryStatus.sent]
    assert len(stack.smtp.messages) == 1
    recovered = notifications.health()
    assert recovered.ok is True
    assert recovered.channels[EMAIL].last_error is None
    assert recovered.channels[EMAIL].last_failure_at is None
    assert recovered.last_error is None
    assert recovered.last_failure_at is None
    assert recovered.detail == "email and slack notification dispatchers running"

    await notifications.stop()


async def test_a_delivery_whose_alert_instance_was_deleted_is_recorded_quietly(
    stack: _Stack, caplog: pytest.LogCaptureFixture
) -> None:
    """A send that lands after its instance was deleted must not trip the bookkeeping.

    Deleting the alert instance cascades to its ``notification_deliveries`` and
    ``notification_state`` rows, so a job that delivers afterwards finds its
    delivery row gone. Recording the outcome must not insert a
    ``notification_state`` row for the vanished instance (the instance foreign key
    would reject it at commit), and must not log an ERROR for a delivery that did
    reach the recipient.
    """
    caplog.set_level(logging.DEBUG, logger="app.services.notifications")
    ids = await _enqueue(stack, channels=[EMAIL])
    assert len(ids) == 1
    job = notifications._queues[EMAIL].get_nowait()
    notifications._queues[EMAIL].task_done()

    async with stack.sessionmaker() as session:
        await session.execute(delete(AlertInstance).where(AlertInstance.id == stack.instance_id))
        await session.commit()
    assert await _deliveries(stack) == []

    await notifications._process_job(job)

    assert len(stack.smtp.messages) == 1
    assert await _deliveries(stack) == []
    assert await _states(stack) == []
    assert "no longer exists" in caplog.text
    assert [
        record
        for record in caplog.records
        if record.levelno >= logging.ERROR and record.name == "app.services.notifications"
    ] == []


async def test_record_sent_holds_the_instance_row_lock_until_it_commits(
    stack: _Stack, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The recording transaction locks the parent instance before it writes anything.

    A host delete cascades ``hosts`` to ``alert_instances`` to
    ``notification_deliveries`` and ``notification_state`` (plan 0.4.4), and the
    delete takes ``FOR UPDATE`` on the instance row while the recording
    transaction holds it ``FOR KEY SHARE``. PostgreSQL refuses that ``FOR UPDATE``
    without waiting for as long as the recording transaction is open, which a
    second connection asks for here from inside the recording transaction; with
    the lock held, the delivery and its state row commit and no ERROR is logged.
    """
    caplog.set_level(logging.DEBUG, logger="app.services.notifications")
    ids = await _enqueue(stack, channels=[EMAIL])
    job = notifications._queues[EMAIL].get_nowait()
    notifications._queues[EMAIL].task_done()

    refused: list[BaseException] = []
    read_state = notifications._find_state

    async def probing_find_state(
        session: AsyncSession, instance_id: int, channel: str
    ) -> NotificationState | None:
        async with stack.sessionmaker() as other:
            try:
                await other.execute(
                    select(AlertInstance.id)
                    .where(AlertInstance.id == instance_id)
                    .with_for_update(nowait=True)
                )
            except DBAPIError as error:
                refused.append(error)
                await other.rollback()
        return await read_state(session, instance_id, channel)

    monkeypatch.setattr(notifications, "_find_state", probing_find_state)

    await notifications._record_sent(job, 1, 12)

    assert len(refused) == 1
    assert "lock" in str(refused[0]).lower()
    rows = await _deliveries(stack)
    assert [(row.id, row.status) for row in rows] == [(ids[0], DeliveryStatus.sent)]
    assert rows[0].sent_at is not None
    assert [(state.channel, state.last_status) for state in await _states(stack)] == [
        (EMAIL, "firing")
    ]
    assert [
        record
        for record in caplog.records
        if record.levelno >= logging.ERROR and record.name == "app.services.notifications"
    ] == []
