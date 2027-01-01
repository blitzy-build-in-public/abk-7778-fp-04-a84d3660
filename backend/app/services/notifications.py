"""Alert notification delivery: one bounded queue, worker and breaker per channel.

Plan 0.4.6 fixes the whole policy this module implements, and its shape is a
bulkhead: email and Slack each own a bounded queue, one worker task and one
circuit breaker, so a dead SMTP relay can neither delay nor fail a Slack post,
and a slow channel can never slow alert evaluation down.

* **Evaluation never awaits delivery, and delivery never precedes durability.**
  :func:`enqueue` writes the delivery rows and hands a job to the channel's
  queue only once the transaction that wrote them commits: it registers the job
  on the session and puts it on the queue from the session's ``after_commit``
  hook, so a rollback discards it and nothing is ever sent for an alert that was
  never stored. The hand-off is still a non-blocking ``put_nowait`` on the commit
  path — it never calls an adapter and never sleeps — and a full queue fails
  that delivery row with ``queue_full`` after the commit instead of blocking the
  caller. ``app.services.alerting`` must therefore call :func:`enqueue` inside
  the transaction that writes the alert instance and its delivery rows, and
  commit that session.
* **The worker owns the retry policy.** The adapters raise; the channel worker
  classifies what they raised into retryable (a timeout, a 429, a 5xx) or
  permanent (any other 4xx), sleeps the backoff and records the outcome. Nothing
  in an adapter decides whether to try again.
* **Deduplication has exactly one home.** A repeat is suppressed while
  ``notification_state`` for ``(instance, channel)`` shows the instance still in
  the state the previous send reported and the rule's ``repeat_interval_seconds``
  has not elapsed since that send. ``notification_deliveries`` is the audit log
  of attempts and carries no dedup decision: a suppressed repeat increments the
  state row's ``suppressed_count`` and writes no delivery row, because the
  30-day retention window keys that table on ``sent_at`` and a row written with
  no timestamp could never age out (plan 0.4.4). ``sent_at`` is therefore the
  delivery's terminal timestamp — the instant its attempt series reached its
  outcome: the send for ``status=sent``, the recording of the failure for
  ``status=failed`` — so a row that reached either outcome ages out on that one
  window, and only a row a crash left ``queued`` carries a NULL.
* **One delivery per transition is in flight at a time.** The repeat decision
  above can only suppress a send that has finished, because ``notification_state``
  records the outcome after it: a transition whose delivery is still queued or on
  the wire has no timestamp to compare against yet. :func:`enqueue` therefore
  claims the ``(instance, channel, state)`` transition from the moment its job is
  queued until its outcome is recorded, and a second evaluation of the same
  transition while that claim is held queues nothing. The 15 s sweep re-judges
  every firing instance on each tick and an arriving report re-enqueues its firing
  instance beside it (plan 0.4.6), while Slack's one-post-per-second gate keeps a
  post in flight for about a second, so without the claim one firing transition
  was delivered twice. The claim carries no timestamp and writes no row: it is
  released on every path that ends the job — the recorded outcome, a discarded
  rollback, a full queue, a queue drained at shutdown — so a failed or discarded
  delivery still lets the next evaluation send.
* **Secrets never leave the process.** The SMTP password and the Slack webhook
  URL come from :mod:`app.settings` and appear in no log line, no exception
  message and no stored error: the Slack adapter reports a status code or a
  transport class and never the URL, and any other error text passes through
  :func:`app.settings.redact` before it reaches ``notification_deliveries.error``.
  A failure text is built from the SMTP code class and never from the server's
  reply or a refused address (:func:`_failure_text`), because a reply quotes the
  recipient it refused.

Process-wide state (queues, worker tasks, breakers, the Slack serialisation
gate) lives in this module because the control plane is one process by design
(plan 0.3.2, 0.9.2). :func:`start` and :func:`stop` are driven from the
application lifespan, and :func:`reset_notifications` clears that state between
tests. Nothing here imports :mod:`app.services.alerting` — alerting imports this
module — and nothing here imports :mod:`app.api`, so the service layer stays
below the transport layer.
"""

from __future__ import annotations

import asyncio
import html
import json
import logging
import random
import time
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from email.message import EmailMessage
from email.utils import formatdate, make_msgid, parsedate_to_datetime
from typing import Any, Final, Protocol

import aiosmtplib
import httpx
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session

from app.db.models import (
    AlertInstance,
    DeliveryStatus,
    NotificationChannel,
    NotificationDelivery,
    NotificationState,
)
from app.db.session import session_scope
from app.schemas.alerts import AlertInstanceRead, ChannelConfig
from app.settings import Settings, get_settings, redact

__all__ = [
    "ATTEMPT_TIMEOUT_SECONDS",
    "BACKOFF_SECONDS",
    "BREAKER_COOLDOWN_SECONDS",
    "BREAKER_THRESHOLD",
    "CHANNELS",
    "EMAIL",
    "JITTER_FRACTION",
    "MAX_ATTEMPTS",
    "QUEUE_SIZE",
    "SLACK",
    "SLACK_MIN_INTERVAL_SECONDS",
    "SLACK_PAYLOAD_LIMIT",
    "ChannelHealth",
    "DeliveryJob",
    "NotificationHealth",
    "RuleFacts",
    "alert_link",
    "build_html_body",
    "build_plain_body",
    "build_slack_payload",
    "build_subject",
    "cancel_workers",
    "deliver_email",
    "deliver_slack",
    "display_label",
    "enqueue",
    "health",
    "monotonic",
    "reset_notifications",
    "sleeper",
    "start",
    "stop",
]

logger = logging.getLogger(__name__)

# --- The delivery policy: queues, timeout, backoff, breaker, Slack pacing -----

# The names come from the enum, the one declaration of the vocabulary the
# ``channel_allowed`` CHECK constraints on ``notification_state`` and
# ``notification_deliveries`` enforce, so the service cannot accept a channel the
# schema would reject. ``CHANNELS`` keeps the enum's declaration order — email
# then slack — because queue, breaker and health iteration follow it.
EMAIL: Final[str] = NotificationChannel.email.value
SLACK: Final[str] = NotificationChannel.slack.value
CHANNELS: Final[tuple[str, ...]] = tuple(member.value for member in NotificationChannel)

# Per channel: at most a hundred jobs wait in the queue. The bound is what keeps
# a dead relay from growing the process's memory while evaluation keeps firing;
# the row of a job that cannot be queued is failed with ``queue_full`` so the
# loss is visible rather than silent.
QUEUE_SIZE: Final[int] = 100
# One attempt may take ten seconds: a relay that has not answered by then is
# treated as a timeout, which is retryable, rather than left to hold the worker.
ATTEMPT_TIMEOUT_SECONDS: Final[float] = 10.0
MAX_ATTEMPTS: Final[int] = 3
# Waits between attempts: three attempts mean two waits, and the third entry is
# the wait a fourth attempt would use if MAX_ATTEMPTS were ever raised.
BACKOFF_SECONDS: Final[tuple[float, ...]] = (1.0, 2.0, 4.0)
JITTER_FRACTION: Final[float] = 0.2
BREAKER_THRESHOLD: Final[int] = 5
BREAKER_COOLDOWN_SECONDS: Final[float] = 60.0
# Incoming webhooks accept roughly one message per second, so two Slack posts are
# never closer together than this.
SLACK_MIN_INTERVAL_SECONDS: Final[float] = 1.0

# A ``Retry-After`` longer than a minute is not worth holding a worker for: the
# row is failed and the next transition will notify again.
MAX_RETRY_AFTER_SECONDS: Final[float] = 60.0
# How long shutdown waits for cancelled workers before recording what was left.
SHUTDOWN_BUDGET_SECONDS: Final[float] = 5.0

# Column and payload bounds. ``notification_deliveries.recipient`` is VARCHAR(320)
# and Slack's mrkdwn text object holds 3000 characters; the payload ceiling keeps
# a message inside the webhook request limit with room for the JSON envelope.
RECIPIENT_COLUMN_LIMIT: Final[int] = 320
ERROR_COLUMN_LIMIT: Final[int] = 1000
SLACK_TEXT_LIMIT: Final[int] = 2900
SLACK_LINK_TEXT_LIMIT: Final[int] = 75
SLACK_PAYLOAD_LIMIT: Final[int] = 39000

# The event prefixes of plan 0.4.6, and the em dash between host and rule in the
# subject line: ``[FIRING] web-1 — CPU above 90%``.
EVENT_PREFIXES: Final[dict[str, str]] = {"firing": "FIRING", "resolved": "RESOLVED"}
SUBJECT_DASH: Final[str] = "\u2014"

# Rule metrics as the message reads them. The four spellings are the closed
# vocabulary of plan 0.4.6; a metric outside it is rendered by its own name
# rather than hidden, so a message never claims a rule is something it is not.
_METRIC_LABELS: Final[dict[str, str]] = {
    "cpu.usage_total": "CPU",
    "mem.used_percent": "Memory",
    "disk.used_percent": "Disk",
    "process.present": "Process",
}

# The system-owned host_down rule's metric (plan 0.4.6): the liveness worker opens
# this alert for a host silent for three report intervals. It is spelled here rather
# than imported from ``app.services.alerting``, which imports this module.
_HOST_ALIVE_METRIC: Final[str] = "host.alive"


# --- Injectable clock and sleeper ---------------------------------------------


async def _asyncio_sleep(delay: float) -> None:
    """Default sleeper: yield the event loop for ``delay`` seconds."""
    await asyncio.sleep(delay)


# Both hooks are module attributes so a test drives backoff, the Slack gate and
# the breaker cooldown without waiting: replace ``sleeper`` with an async function
# that records the delay and advances the fake clock behind ``monotonic``.
sleeper: Callable[[float], Awaitable[None]] = _asyncio_sleep
monotonic: Callable[[], float] = time.monotonic


# --- What the dispatcher is handed --------------------------------------------


class InstanceLike(Protocol):
    """What the dispatcher reads from an alert instance: a read model or a row.

    Both :class:`app.schemas.alerts.AlertInstanceRead` and an
    ``alert_instances`` row satisfy it, so alerting may hand over either. The
    values the message needs — the silenced overlay and the observed value — are
    read with ``getattr`` because a row carries the first and not the second.
    """

    @property
    def id(self) -> int: ...
    @property
    def host_id(self) -> str: ...
    @property
    def rule_id(self) -> int: ...
    @property
    def target(self) -> str: ...
    @property
    def state(self) -> str: ...
    @property
    def severity(self) -> str: ...
    @property
    def started_at(self) -> datetime: ...


class RuleLike(Protocol):
    """What the dispatcher reads from an alert rule: a read model or a row."""

    @property
    def name(self) -> str: ...
    @property
    def metric(self) -> str: ...
    @property
    def threshold(self) -> float | None: ...
    @property
    def unit(self) -> str: ...
    @property
    def target(self) -> str: ...
    @property
    def severity(self) -> str: ...
    @property
    def repeat_interval_seconds(self) -> int: ...


class HostLike(Protocol):
    """What the dispatcher reads from a host: its name, for the message."""

    @property
    def name(self) -> str: ...


@dataclass(frozen=True, slots=True)
class RuleFacts:
    """The rule values a message needs, copied off the row at enqueue time.

    ``comparison`` is carried beside the list plan 0.7.1 names so a rule that
    compares ``lt`` reads "Memory below 20%" instead of being rendered as if it
    were above its threshold; a rule-like object without the attribute is read
    as ``absent`` for the presence metric and ``gt`` for the rest.
    """

    name: str
    metric: str
    comparison: str
    threshold: float | None
    unit: str
    target: str
    severity: str
    repeat_interval_seconds: int


@dataclass(frozen=True, slots=True)
class DeliveryJob:
    """One queued notification, made of primitives only.

    The worker may run long after the request that queued the job has closed its
    session, so nothing here is an ORM row or a promise to load one: every value
    an adapter or a content builder needs was copied off the transition at
    enqueue time (plan 0.4.6).
    """

    delivery_id: int
    instance: AlertInstanceRead
    rule: RuleFacts
    host_name: str
    channel: str
    event_type: str
    recipients: tuple[str, ...]
    value: float | None
    first_seen_at: datetime
    occurred_at: datetime


class _PermanentFailure(Exception):
    """A refusal retrying cannot fix: an SMTP 5xx, an HTTP 4xx other than 429."""


class _RetryableFailure(Exception):
    """A delivery failure worth another attempt, optionally after a delay."""

    def __init__(self, message: str, *, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


# --- Process-wide channel state -----------------------------------------------


@dataclass(slots=True)
class _Breaker:
    """One channel's circuit breaker (plan 0.4.6).

    Five consecutive failed jobs open it for ``BREAKER_COOLDOWN_SECONDS``; after
    the cooldown one job is let through, and its outcome either closes the
    breaker (success) or opens it again for another cooldown (failure). Times are
    ``monotonic()`` seconds, never wall-clock time, so a clock step cannot close
    a breaker early.
    """

    channel: str
    failures: int = 0
    open_until: float | None = None

    def allows(self, now: float) -> bool:
        """Whether a job may be attempted at ``now``."""
        return self.open_until is None or now >= self.open_until

    def record_success(self) -> None:
        """Close the breaker and clear its failure count."""
        self.failures = 0
        self.open_until = None

    def record_failure(self, now: float) -> None:
        """Count one failed job, opening the breaker at the threshold."""
        self.failures += 1
        if self.failures >= BREAKER_THRESHOLD:
            self.open_until = now + BREAKER_COOLDOWN_SECONDS
            # Logged at the transition, not per job: the opening is the signal an
            # operator needs, and a failed probe after the cooldown re-enters this
            # branch for one record of its own (plan 0.4.6).
            logger.warning(
                "notification circuit breaker for %s opened after %d consecutive failed "
                "deliveries; deliveries pause for %gs",
                self.channel,
                self.failures,
                BREAKER_COOLDOWN_SECONDS,
            )


@dataclass(frozen=True, slots=True)
class _LastFailure:
    """The most recent failed delivery on one channel: when, and the text it stored.

    ``error`` is the sanitized text :func:`_record_failed` wrote to
    ``notification_deliveries.error``, so it carries no secret, no recipient
    address and no server reply (plan 0.4.7). :func:`_record_sent` clears the
    channel's entry: a delivery that went out means the channel works again.
    """

    at: datetime
    error: str


def _new_queue() -> asyncio.Queue[DeliveryJob]:
    """A fresh bounded queue for one channel."""
    return asyncio.Queue(maxsize=QUEUE_SIZE)


@dataclass(slots=True)
class _PendingJob:
    """One job waiting for the transaction that wrote its delivery row to commit.

    ``transaction`` is the ``SessionTransaction`` the row was flushed in — the
    open savepoint when there is one, the root transaction otherwise — so a
    rollback can discard exactly the jobs it undoes and leave the rest queued.
    """

    transaction: Any
    channel: str
    job: DeliveryJob


# The keys this module keeps in ``Session.info``: the jobs awaiting their
# transaction's commit, and the flag that this session's two listeners are
# already installed. Namespaced so nothing else sharing a session can collide.
_PENDING_KEY: Final[str] = "fleetview_notifications_pending"
_HOOKS_KEY: Final[str] = "fleetview_notifications_hooks"

_queues: dict[str, asyncio.Queue[DeliveryJob]] = {channel: _new_queue() for channel in CHANNELS}
_breakers: dict[str, _Breaker] = {channel: _Breaker(channel=channel) for channel in CHANNELS}
_tasks: list[asyncio.Task[None]] = []
# Row writes scheduled from a commit hook: the hook is synchronous, so the
# ``queue_full`` record of a full queue runs as a task of its own.
_background: set[asyncio.Task[None]] = set()
# Monotonic instant of the last Slack slot taken; None until the first post.
_slack_last_post: float | None = None
# The most recent failed delivery per channel, cleared by the next success on
# that channel: what :func:`health` reports as the dispatcher's last failure.
_last_failures: dict[str, _LastFailure] = {}
# The transitions whose delivery has been queued and whose outcome has not been
# recorded yet: ``(instance id, channel, instance state)`` mapped to the delivery
# id holding the claim. ``notification_state`` only carries a timestamp once a
# send has finished, so this claim is what keeps a second evaluation of the same
# transition — the 15 s sweep tick, or a report arriving while a Slack post is
# still on the wire — from queueing a second delivery.
_in_flight: dict[tuple[int, str, str], int] = {}


def _note_failure(channel: str, text: str) -> None:
    """Record one channel's latest failure for :func:`health` (plan 0.7.4).

    Every path that fails a delivery calls this — a refused SMTP or Slack send
    and a job that found its channel's queue full — so the dispatcher's report
    names the failure an operator would otherwise have to find in the log.
    """
    _last_failures[channel] = _LastFailure(at=datetime.now(tz=UTC), error=text)


# --- Small value helpers ------------------------------------------------------


def _as_utc(moment: datetime) -> datetime:
    """Return ``moment`` as an aware UTC datetime, reading a naive one as UTC."""
    if moment.tzinfo is None or moment.utcoffset() is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def _single_line(text: str) -> str:
    """Collapse runs of whitespace, so nothing can inject a header line break."""
    return " ".join(text.split())


def _truncate(text: str, limit: int) -> str:
    """Return ``text`` capped at ``limit`` characters, counting the ellipsis."""
    if limit <= 0:
        return ""
    if len(text) <= limit:
        return text
    if limit == 1:
        return "\u2026"
    return text[: limit - 1] + "\u2026"


def _format_number(value: float) -> str:
    """Render a reading or a threshold without a trailing ``.0``."""
    number = float(value)
    if number.is_integer():
        return str(int(number))
    return f"{number:g}"


def _iso(moment: datetime) -> str:
    """Render a timestamp as ISO 8601 in UTC, as every message line states it."""
    return _as_utc(moment).isoformat()


# --- Message content ----------------------------------------------------------


def display_label(rule: RuleFacts) -> str:
    """Return the human label a subject and a body name a rule by.

    The four forms plan 0.4.6 documents: ``CPU above 90%``,
    ``Disk above 85% (/var)``, ``Memory above 95%`` and
    ``Process nginx.service not running``, plus ``Host down`` for the
    system-owned liveness rule behind the synthetic host_down alert. A metric
    outside those is rendered by its own spelling rather than hidden behind a
    guess.
    """
    # The system-owned host_down rule's metric (plan 0.4.6): the alert is a host
    # going silent, not a watched process disappearing, so it reads as the condition.
    if rule.metric == _HOST_ALIVE_METRIC:
        return "Host down"
    if rule.metric == "process.present" or rule.comparison == "absent":
        target = rule.target.strip()
        return f"Process {target} not running" if target else "Process not running"
    metric_label = _METRIC_LABELS.get(rule.metric, rule.metric)
    direction = "below" if rule.comparison == "lt" else "above"
    if rule.threshold is None:
        label = f"{metric_label} {direction} the threshold"
    else:
        label = f"{metric_label} {direction} {_format_number(rule.threshold)}{rule.unit}"
    target = rule.target.strip()
    if target:
        label = f"{label} ({target})"
    return label


def alert_link(instance_id: int) -> str:
    """The dashboard deep link for an alert instance (plan 0.4.6).

    The instance is addressed through the Alerts screen's ``alert`` query
    parameter, not through an ``/alerts/<id>`` path: the SPA's route table
    declares ``/alerts`` plus a catch-all not-found route and no parameterised
    alerts route, so a path segment would land the operator on the not-found
    screen. ``AlertsPage`` is the reader of ``?alert=<id>`` and the incident
    timeline links with the same form.

    ``FLEETVIEW_PUBLIC_URL`` is validated as an absolute http(s) URL with no
    trailing slash when the settings load, so appending the path and the
    ``alert`` query is enough.
    """
    base = get_settings().public_url.rstrip("/")
    return f"{base}/alerts?alert={instance_id}"


def build_subject(job: DeliveryJob) -> str:
    """Return the subject line, ``[FIRING] web-1 — CPU above 90%`` (plan 0.4.6).

    Whitespace is collapsed: the host name and the rule's label are
    operator-supplied text, and a carriage return in a ``Subject`` is both a
    header injection and refused by ``email.message`` when the header is set.
    """
    prefix = _event_prefix(job.event_type)
    host = _single_line(job.host_name)
    label = _single_line(display_label(job.rule))
    return f"[{prefix}] {host} {SUBJECT_DASH} {label}"


def build_plain_body(job: DeliveryJob) -> str:
    """Return the text/plain part: one labelled line per fact plus the link.

    Values are HTML-escaped even in the plain part. A client that sniffs or
    re-renders it as markup is not one this module can inspect, and escaping a
    label costs nothing while it removes the only way a rule name could arrive as
    markup in any reader.
    """
    lines = [
        f"Host: {html.escape(job.host_name)}",
        f"Rule: {html.escape(display_label(job.rule))}",
        f"Status: {_event_prefix(job.event_type)}",
        f"Observed: {_observed_text(job)}",
        f"Threshold: {_threshold_text(job.rule)}",
        f"Duration: {_duration_text(job)}",
        f"First seen: {_iso(job.first_seen_at)}",
        f"Link: {alert_link(job.instance.id)}",
    ]
    if job.event_type == "resolved":
        lines.append("")
        lines.append("This alert has been resolved.")
    return "\n".join(lines) + "\n"


def build_html_body(job: DeliveryJob) -> str:
    """Return the text/html alternative: the same facts in one minimal table.

    No stylesheet, no script, no tracking pixel and no remote asset: an alert
    email is read in clients this product cannot test, so it carries markup that
    renders everywhere and leaks nothing back. Every value is escaped with
    ``html.escape``, and the link is emitted as an anchor only when it is an
    http(s) URL — escaping alone would let a ``javascript:`` target through.
    """
    rows: tuple[tuple[str, str], ...] = (
        ("Host", job.host_name),
        ("Rule", display_label(job.rule)),
        ("Status", _event_prefix(job.event_type)),
        ("Observed", _observed_text(job)),
        ("Threshold", _threshold_text(job.rule)),
        ("Duration", _duration_text(job)),
        ("First seen", _iso(job.first_seen_at)),
    )
    cells = "".join(
        f'<tr><th align="left">{html.escape(name)}</th><td>{html.escape(value)}</td></tr>'
        for name, value in rows
    )
    link = alert_link(job.instance.id)
    if link.startswith(("http://", "https://")):
        href = html.escape(link, quote=True)
        cells += f'<tr><th align="left">Link</th><td><a href="{href}">View alert</a></td></tr>'
    else:
        cells += f'<tr><th align="left">Link</th><td>{html.escape(link)}</td></tr>'
    closing = "<p>This alert has been resolved.</p>" if job.event_type == "resolved" else ""
    return (
        "<!DOCTYPE html>"
        '<html lang="en"><body>'
        '<table border="0" cellpadding="6" cellspacing="0" role="presentation">'
        f"{cells}"
        "</table>"
        f"{closing}"
        "</body></html>"
    )


def build_slack_payload(job: DeliveryJob) -> dict[str, Any]:
    """Return the ``{text, blocks}`` body of a Slack incoming webhook post.

    The blocks repeat the email's facts and carry the deep link as a mrkdwn
    anchor. Only the anchor's display text is ever shortened: a truncated URL is
    a broken link. Nothing secret can reach the payload — the webhook URL is the
    transport, not part of the message, and no SMTP value appears anywhere.
    """
    subject = build_subject(job)
    link = alert_link(job.instance.id)
    observed = _slack_escape(_observed_text(job))
    threshold = _slack_escape(_threshold_text(job.rule))
    facts = "\n".join(
        (
            f"*Host:* {_slack_escape(job.host_name)}",
            f"*Rule:* {_slack_escape(display_label(job.rule))}",
            f"*Observed:* {observed}",
            f"*Threshold:* {threshold}",
            f"*Duration:* {_duration_text(job)}",
            f"*First seen:* {_iso(job.first_seen_at)}",
        )
    )
    if job.event_type == "resolved":
        facts = f"{facts}\n\nThis alert has been resolved."
    section = _truncate(f"*{_slack_escape(subject)}*\n{facts}", SLACK_TEXT_LIMIT)

    def _payload(text: str) -> dict[str, Any]:
        return {
            "text": subject,
            "blocks": [
                {"type": "section", "text": {"type": "mrkdwn", "text": text}},
                {
                    "type": "context",
                    "elements": [{"type": "mrkdwn", "text": _slack_link(link)}],
                },
            ],
        }

    payload = _payload(section)
    # Slack rejects an oversized request outright, so the section shrinks until
    # the serialised payload fits (plan 0.4.6). In practice the 2900-character
    # section already fits; the loop is the guarantee, not the mechanism.
    while len(json.dumps(payload)) > SLACK_PAYLOAD_LIMIT and len(section) > 64:
        section = _truncate(section, len(section) - 256)
        payload = _payload(section)
    return payload


def _event_prefix(event_type: str) -> str:
    """The bracketed word a subject opens with: FIRING, RESOLVED, or the type."""
    event = str(event_type).strip().lower()
    return EVENT_PREFIXES.get(event, event.upper() or "ALERT")


def _observed_text(job: DeliveryJob) -> str:
    """The breaching reading, or a plain statement that none was reported."""
    if job.value is None:
        return "not reported"
    return f"{_format_number(job.value)}{job.rule.unit}"


def _threshold_text(rule: RuleFacts) -> str:
    """The rule's threshold with its unit, or "not applicable" for a presence rule."""
    if rule.comparison == "absent" or rule.threshold is None:
        return "not applicable"
    return f"{_format_number(rule.threshold)}{rule.unit}"


def _duration_text(job: DeliveryJob) -> str:
    """How long the instance has been open, in minutes, never negative."""
    seconds = (_as_utc(job.occurred_at) - _as_utc(job.first_seen_at)).total_seconds()
    return f"{max(0.0, seconds) / 60.0:.1f} minutes"


def _slack_escape(text: str) -> str:
    """Escape the three characters Slack's mrkdwn parser reads as markup."""
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _slack_link(url: str) -> str:
    """Return a mrkdwn anchor whose display text is short and whose URL is intact."""
    label = _slack_escape(_truncate(f"View alert: {url}", SLACK_LINK_TEXT_LIMIT))
    # A '|' or '>' inside the anchor would end the link early, so the URL is
    # only ever emitted where those cannot appear (settings validates an http(s)
    # URL with a host and no whitespace).
    return f"<{url}|{label}>"


# --- Channel adapters ---------------------------------------------------------


async def deliver_email(job: DeliveryJob) -> None:
    """Send one notification as a multipart/alternative email.

    Every SMTP answer becomes a module failure, so a raw aiosmtplib exception
    never leaves this adapter and nothing downstream renders its text:
    :class:`_PermanentFailure` for a 5xx reply — SMTP's permanent class, which is
    what a refused recipient or refused content answers with — and
    :class:`_RetryableFailure` for a 4xx reply, a recipient list temporarily
    refused, a timeout or a dropped connection. The permanent message carries the
    5xx code and the retryable one the code class or the exception's own type
    name, never the server's reply, which quotes the refused address. The worker,
    not this function, decides whether another attempt follows (plan 0.4.6).
    """
    settings = get_settings()
    sender = settings.smtp_from
    host = settings.smtp_host
    if not settings.email_channel_enabled or sender is None or host is None:
        raise _PermanentFailure("email channel is not configured")
    recipients = _sendable_recipients(job.recipients)
    message = EmailMessage()
    message["From"] = sender
    message["To"] = ", ".join(recipients)
    message["Subject"] = build_subject(job)
    message["Date"] = formatdate(usegmt=True)
    message["Message-ID"] = make_msgid()
    message.set_content(build_plain_body(job))
    message.add_alternative(build_html_body(job), subtype="html")
    try:
        await aiosmtplib.send(
            message,
            recipients=recipients,
            hostname=host,
            port=settings.smtp_port,
            username=settings.smtp_username,
            password=settings.smtp_password,
            start_tls=settings.smtp_starttls,
            timeout=ATTEMPT_TIMEOUT_SECONDS,
        )
    except aiosmtplib.SMTPRecipientsRefused as error:
        refusal = _permanent_refusal_code(error)
        if refusal is not None:
            raise _PermanentFailure(f"smtp refused the message ({refusal})") from None
        raise _RetryableFailure(_recipient_refusal_text(error)) from None
    except aiosmtplib.SMTPResponseException as error:
        if error.code >= 500:
            raise _PermanentFailure(f"smtp refused the message ({error.code})") from None
        raise _RetryableFailure(f"smtp temporarily refused the message ({error.code})") from None
    except aiosmtplib.SMTPException as error:
        raise _RetryableFailure(f"smtp delivery failed ({type(error).__name__})") from None


async def deliver_slack(job: DeliveryJob) -> None:
    """POST one notification to the configured Slack incoming webhook.

    A 429 raises :class:`_RetryableFailure` carrying the ``Retry-After`` delay, a
    5xx a retryable failure without one, any other 4xx
    :class:`_PermanentFailure`, and a transport failure a retryable one. The
    webhook URL is the credential, so no exception raised here carries it: the
    status handling is written out rather than calling ``raise_for_status``,
    whose message quotes the request URL.
    """
    settings = get_settings()
    webhook = settings.slack_webhook_url
    if not settings.slack_channel_enabled or not webhook:
        raise _PermanentFailure("slack channel is not configured")
    payload = build_slack_payload(job)
    try:
        async with httpx.AsyncClient(timeout=ATTEMPT_TIMEOUT_SECONDS) as client:
            response = await client.post(webhook, json=payload)
    except httpx.TimeoutException:
        raise _RetryableFailure("slack webhook timed out") from None
    except httpx.HTTPError as error:
        raise _RetryableFailure(f"slack webhook request failed ({type(error).__name__})") from None
    status = response.status_code
    if 200 <= status < 300:
        return
    if status == 429:
        raise _RetryableFailure(
            "slack webhook rate limited (429)",
            retry_after=_capped_retry_after(response.headers.get("Retry-After")),
        )
    if status >= 500:
        raise _RetryableFailure(f"slack webhook answered {status}")
    raise _PermanentFailure(f"slack webhook refused the payload ({status})")


def _sendable_recipients(recipients: Sequence[str]) -> tuple[str, ...]:
    """Return the addresses to hand to SMTP, refusing ones that could inject.

    The rule's recipients are validated when the rule is saved, so anything
    refused here was stored by something other than this API; it is a permanent
    failure rather than a retry, because the same list will be refused again.
    """
    cleaned = tuple(recipient.strip() for recipient in recipients if recipient.strip())
    if not cleaned:
        raise _PermanentFailure("email delivery has no recipients")
    for recipient in cleaned:
        if any(char in recipient for char in "\r\n") or " " in recipient:
            raise _PermanentFailure("email recipient is not a usable address")
    return cleaned


def _permanent_refusal_code(error: aiosmtplib.SMTPRecipientsRefused) -> int | None:
    """The first 5xx code among a multi-recipient refusal, or None if all are 4xx.

    aiosmtplib raises :class:`aiosmtplib.SMTPRecipientsRefused` — which is not an
    :class:`aiosmtplib.SMTPResponseException` — when the server refuses one or
    more ``RCPT TO`` commands, holding one ``SMTPRecipientRefused`` per address.
    A 5xx answer means that address will never accept the message, so the
    delivery is permanent; a 4xx answer is SMTP's temporary class and stays
    retryable.
    """
    for refusal in error.recipients:
        if int(refusal.code) >= 500:
            return int(refusal.code)
    return None


def _retryable_refusal_code(error: aiosmtplib.SMTPRecipientsRefused) -> int | None:
    """The lowest code among a refusal list with no 5xx, or None when it is empty.

    SMTP's 4xx class is temporary, so the lowest code is the one that tells an
    operator how long the server expects the recipient to stay refused. The
    refusals hold the addresses, so only the codes are read here.
    """
    codes = [int(refusal.code) for refusal in error.recipients]
    return min(codes) if codes else None


def _recipient_refusal_text(error: aiosmtplib.SMTPRecipientsRefused) -> str:
    """The failure text of a refused recipient list, built from its codes alone.

    A 5xx among the refusals means the delivery will never be accepted and is
    reported with that code; an all-4xx list is SMTP's temporary class and
    reports the lowest code, or no code at all when the error holds no refusal
    to read. Neither the server's reply text nor a refused address is ever
    interpolated: ``str()`` on this exception renders both.
    """
    permanent = _permanent_refusal_code(error)
    if permanent is not None:
        return f"smtp refused the message ({permanent})"
    temporary = _retryable_refusal_code(error)
    if temporary is None:
        return "smtp temporarily refused the recipients"
    return f"smtp temporarily refused the recipients ({temporary})"


def _failure_text(error: BaseException | None) -> str:
    """The sanitized text one failed delivery logs and stores.

    The email adapter converts what the relay answered into a module failure
    whose message names the reply's code class and nothing else, so the usual
    path here reads no server text at all; the aiosmtplib branches cover an
    exception raised by another path and still interpolate only a code or a type
    name. That matters because ``str()`` of a refusal quotes the address the
    server refused, and a recipient address is a named sensitive class that must
    reach neither the WARNING line nor ``notification_deliveries.error``. Any
    other error is redacted through :func:`app.settings.redact` and falls back to
    its class name when it renders nothing.
    """
    if error is None:
        return "delivery failed"
    if isinstance(error, aiosmtplib.SMTPRecipientsRefused):
        return _recipient_refusal_text(error)
    if isinstance(error, aiosmtplib.SMTPResponseException):
        if error.code >= 500:
            return f"smtp refused the message ({error.code})"
        return f"smtp temporarily refused the message ({error.code})"
    if isinstance(error, aiosmtplib.SMTPException):
        return f"smtp delivery failed ({type(error).__name__})"
    text = redact(str(error)).strip()
    return text or type(error).__name__


def _capped_retry_after(header: str | None) -> float | None:
    """Parse a ``Retry-After`` (seconds or an HTTP date) into a capped delay."""
    if header is None:
        return None
    raw = header.strip()
    if not raw:
        return None
    try:
        seconds = float(raw)
    except ValueError:
        try:
            moment = parsedate_to_datetime(raw)
        except (TypeError, ValueError):
            return None
        if moment.tzinfo is None or moment.utcoffset() is None:
            moment = moment.replace(tzinfo=UTC)
        seconds = (moment - datetime.now(tz=UTC)).total_seconds()
    return max(0.0, min(seconds, MAX_RETRY_AFTER_SECONDS))


# --- Dispatch -----------------------------------------------------------------


async def enqueue(
    session: AsyncSession,
    *,
    instance: InstanceLike,
    rule: RuleLike,
    host: HostLike | str,
    channels: Iterable[str],
    event_type: str = "firing",
    value: float | None = None,
    now: datetime | None = None,
) -> list[int]:
    """Queue one delivery per requested channel and return the delivery ids.

    Called by ``app.services.alerting`` inside the transaction that writes the
    transition, after that transaction has been flushed; alerting commits the
    same session. Each requested channel is decided on its own:

    1. A channel the process configuration cannot send on is skipped with a
       warning and no row: the operator learns a channel is disabled from
       ``GET /settings/channels``, not from one failed row per alert.
    2. A repeat inside the rule's ``repeat_interval_seconds`` while the instance
       is still in the state the last send reported is suppressed here — the
       ``notification_state`` row's ``suppressed_count`` is incremented and no
       delivery row is written, because ``notification_deliveries`` is the audit
       log of attempts and a row with no ``sent_at`` could never age out of its
       30-day retention window while the instance stays open for 400 days
       (plan 0.4.4, 0.4.6).
    3. A transition whose delivery is still queued or on the wire is not queued
       again. The repeat decision above reads a timestamp a *finished* send wrote,
       so nothing suppresses a second evaluation of the same transition while the
       first delivery is still running; the module's in-process claim on
       ``(instance, channel, state)`` does, and a repeat it suppresses writes no
       row and counts nothing, because there is no state row to count it on until
       the first delivery records its outcome.
    4. A silenced instance sends nothing: the overlay keeps the alert visible
       without notifying it (plan 0.4.6).
    5. Otherwise a ``queued`` row is flushed now and the job reaches the channel's
       queue only when that row's transaction commits, from the session's
       ``after_commit`` hook. The worker opens its own session, so a job handed
       over before the commit could send before the row is durable, record its
       outcome against a row it cannot see — and be delivered for an alert a
       later rollback undoes. A rollback therefore discards the job, and a
       savepoint rollback discards only the jobs recorded inside it. The hand-off
       is still a non-blocking ``put_nowait`` on the commit path, so evaluation
       never waits for delivery; a full queue fails that row with ``queue_full``
       after the commit rather than blocking the caller.

    The returned ids are the rows this call created, in the order the channels
    were given; a suppressed repeat creates no row and so contributes no id, and
    neither does a transition whose delivery is already in flight.
    """
    settings = get_settings()
    moment = _as_utc(now) if now is not None else datetime.now(tz=UTC)
    read = _instance_read(instance, value)
    facts = _rule_facts(rule)
    recipients = _recipients(rule)
    host_name = _host_name(host)
    event = str(event_type).strip().lower() or "firing"
    delivery_ids: list[int] = []

    if _is_silenced(read, moment):
        logger.info(
            "alert instance %d is silenced until %s; no notification queued",
            read.id,
            _iso(read.silenced_until) if read.silenced_until is not None else "",
        )
        return delivery_ids

    for channel in _channel_order(channels):
        if not _channel_enabled(settings, channel):
            logger.warning(
                "notification channel %s is disabled by configuration; instance %d not queued",
                channel,
                read.id,
            )
            continue
        if channel == EMAIL and not recipients:
            logger.warning(
                "no email recipients configured for the rule of instance %d; email not queued",
                read.id,
            )
            continue

        recipient_label = _recipient_label(channel, recipients)
        state = await _find_state(session, read.id, channel)
        if state is not None and _suppresses(state, read, facts, moment):
            # No delivery row is written: ``notification_deliveries`` is the
            # per-attempt audit log (plan 0.4.6) and the 30-day retention window
            # keys it on ``sent_at`` (plan 0.4.4), so a suppressed row written
            # with ``sent_at`` NULL would never age and one never-resolving alert
            # would accumulate a row per channel per evaluation until the
            # instance is deleted at 400 days. The state row's counter records
            # the suppression instead.
            state.suppressed_count = int(state.suppressed_count or 0) + 1
            logger.info(
                "repeat notification for instance %d on %s suppressed (count %d)",
                read.id,
                channel,
                state.suppressed_count,
            )
            continue

        key = _transition_key(read.id, channel, str(read.state))
        claimed = _in_flight.get(key)
        if claimed is not None:
            # The transition's delivery is queued or on the wire, so its
            # ``notification_state`` row has no timestamp to suppress against yet.
            # Queueing a second delivery here is what delivered one firing
            # transition twice: the sweep and an arriving report both re-enqueue
            # it, and Slack's one-post-per-second gate keeps a post in flight.
            logger.info(
                "notification for instance %d on %s is already queued or in flight as "
                "delivery %d; no second delivery queued",
                read.id,
                channel,
                claimed,
            )
            continue

        row = NotificationDelivery(
            instance_id=read.id,
            channel=channel,
            recipient=recipient_label,
            status=DeliveryStatus.queued,
            attempts=0,
        )
        session.add(row)
        await session.flush()
        job = DeliveryJob(
            delivery_id=row.id,
            instance=read,
            rule=facts,
            host_name=host_name,
            channel=channel,
            event_type=event,
            recipients=recipients if channel == EMAIL else (),
            value=read.value,
            first_seen_at=_as_utc(read.started_at),
            occurred_at=moment,
        )
        # The claim is taken with the row that carries the job, before the job can
        # reach its queue: another evaluation of this transition may run before the
        # worker takes it. The claim check above and this line straddle the row's
        # flush, so a concurrent enqueue for one transition could pass the check in
        # between; nothing can interleave there today because ``app.services.alerting``
        # serialises evaluation per host and one instance belongs to one host. A
        # caller that enqueues for one instance from two tasks would need the claim
        # taken before this call's first await instead.
        _in_flight[key] = row.id
        try:
            await _hand_off(session, channel, job, row)
        except BaseException:
            # The job never reached a queue, so nothing is in flight for it: the
            # next evaluation of the transition may try again rather than being
            # suppressed until the process ends.
            _release_claim(job)
            raise
        delivery_ids.append(row.id)
    return delivery_ids


async def _hand_off(
    session: AsyncSession, channel: str, job: DeliveryJob, row: NotificationDelivery
) -> None:
    """Hand ``job`` to its channel's queue once the row's transaction commits.

    On a SQLAlchemy session the job is recorded in ``session.info`` against the
    transaction it was flushed in and put on the queue from the session's
    ``after_commit`` listener (plan 0.4.6): the worker opens its own session, so
    a row that has not committed yet is invisible to it, and a rollback must
    leave nothing delivered. A session double without SQLAlchemy's transaction
    machinery has no commit to wait for, so the job is put on the queue straight
    after the flush — the ordering its row still needs.
    """
    sync: Session | None = getattr(session, "sync_session", None)
    if sync is None:
        await _put_nowait_now(session, channel, job, row)
        return
    pending: list[_PendingJob] = sync.info.setdefault(_PENDING_KEY, [])
    pending.append(
        _PendingJob(
            transaction=sync.get_nested_transaction() or sync.get_transaction(),
            channel=channel,
            job=job,
        )
    )
    if not sync.info.get(_HOOKS_KEY):
        event.listen(sync, "after_commit", _on_commit)
        event.listen(sync, "after_soft_rollback", _on_soft_rollback)
        sync.info[_HOOKS_KEY] = True


async def _put_nowait_now(
    session: AsyncSession, channel: str, job: DeliveryJob, row: NotificationDelivery
) -> None:
    """Put ``job`` on its queue at once, failing the row if the queue is full.

    A full queue ends the attempt series before its first attempt, so the row is
    stamped with the instant it failed: ``sent_at`` is the terminal timestamp the
    30-day retention window ages the row out by, whatever the outcome (plan 0.4.4).
    The job never reaches the worker, so its in-flight claim is released here: the
    next evaluation of the transition may try again.
    """
    try:
        _queues[channel].put_nowait(job)
    except asyncio.QueueFull:
        row.status = DeliveryStatus.failed
        row.error = "queue_full"
        row.sent_at = datetime.now(tz=UTC)
        _note_failure(channel, "queue_full")
        _release_claim(job)
        await session.flush()
        logger.warning(
            "notification queue for %s is full; delivery %d recorded as queue_full",
            channel,
            row.id,
        )


def _on_commit(session: Session) -> None:
    """Put a committing transaction's jobs on their channel queues.

    SQLAlchemy dispatches ``after_commit`` when a savepoint is released as well
    as when the transaction commits for real; only the latter makes the delivery
    rows durable, and inside this handler ``get_nested_transaction()`` is
    ``None`` exactly then. Nothing here raises: an exception would fail the
    caller's commit.
    """
    if session.get_nested_transaction() is not None:
        return
    pending: list[_PendingJob] = session.info.pop(_PENDING_KEY, [])
    for entry in pending:
        _dispatch(entry.channel, entry.job)


def _on_soft_rollback(session: Session, previous_transaction: Any) -> None:
    """Discard the jobs that the rolled-back transaction wrote.

    SQLAlchemy dispatches ``after_soft_rollback`` for a savepoint rollback and
    for a root rollback. Each pending job is kept unless the transaction it was
    recorded in is ``previous_transaction`` or nested inside it, so a savepoint
    rollback drops only the jobs recorded in that savepoint. A dropped job will
    never be delivered, so its in-flight claim goes with it.
    """
    pending: list[_PendingJob] | None = session.info.get(_PENDING_KEY)
    if not pending:
        return
    kept: list[_PendingJob] = []
    for entry in pending:
        if _within(entry.transaction, previous_transaction):
            _release_claim(entry.job)
        else:
            kept.append(entry)
    if kept:
        session.info[_PENDING_KEY] = kept
    else:
        session.info.pop(_PENDING_KEY, None)


def _within(transaction: Any, ancestor: Any) -> bool:
    """Whether ``ancestor`` is ``transaction`` or one of its parent transactions."""
    current = transaction
    while current is not None:
        if current is ancestor:
            return True
        current = current.parent
    return False


def _dispatch(channel: str, job: DeliveryJob) -> None:
    """Put one committed job on its channel queue without blocking the commit.

    A full queue is a recorded failure, not a wait: the ``queue_full`` row write
    is scheduled as a task of its own because this runs synchronously inside the
    commit hook. Nothing raises out of here for the same reason. Either way the
    job never reaches the worker, so its in-flight claim is released and the next
    evaluation of the transition may try again.
    """
    try:
        _queues[channel].put_nowait(job)
    except asyncio.QueueFull:
        _note_failure(channel, "queue_full")
        logger.warning(
            "notification queue for %s is full; delivery %d recorded as queue_full",
            channel,
            job.delivery_id,
        )
        _release_claim(job)
        _schedule_queue_full(job.delivery_id)
    except Exception as error:
        _release_claim(job)
        logger.error(
            "could not hand notification delivery %d to the %s queue: %s",
            job.delivery_id,
            channel,
            type(error).__name__,
        )


def _schedule_queue_full(delivery_id: int) -> None:
    """Record a committed job's ``queue_full`` failure as its own task.

    The commit hook is synchronous, so the row write cannot be awaited there. If
    no loop is running there is nowhere to schedule it: the coroutine is closed
    and the loss logged rather than raised out of the hook.
    """
    coroutine = _mark_queue_full(delivery_id)
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        coroutine.close()
        logger.error(
            "notification queue_full for delivery %d could not be recorded: no running event loop",
            delivery_id,
        )
        return
    task = loop.create_task(coroutine, name=f"fleetview-notification-queue-full-{delivery_id}")
    _background.add(task)
    task.add_done_callback(_background.discard)


async def _mark_queue_full(delivery_id: int) -> None:
    """Mark one committed delivery failed with ``queue_full`` at the current instant.

    This is the commit-hook path of a full queue, the counterpart of
    :func:`_put_nowait_now`; the row is stamped with ``sent_at`` here too, so the
    delivery ages out of its 30-day retention window whichever path failed it.
    """
    await _mark_delivery(
        delivery_id,
        status=DeliveryStatus.failed,
        error="queue_full",
        sent_at=datetime.now(tz=UTC),
    )


def _host_name(host: HostLike | str) -> str:
    """The host's name for a message, accepting a host row, a read model or text."""
    return host if isinstance(host, str) else str(host.name)


def _channel_order(channels: Iterable[str]) -> tuple[str, ...]:
    """Deduplicate the requested channels and drop names outside ``CHANNELS``."""
    ordered: list[str] = []
    seen: set[str] = set()
    for raw in channels:
        channel = str(raw).strip().lower()
        if channel in seen:
            continue
        seen.add(channel)
        if channel not in CHANNELS:
            logger.warning("unknown notification channel %s ignored", channel)
            continue
        ordered.append(channel)
    return tuple(ordered)


def _channel_enabled(settings: Settings, channel: str) -> bool:
    """Whether the process configuration can send on ``channel`` (plan 0.4.7)."""
    if channel == EMAIL:
        return settings.email_channel_enabled
    return settings.slack_channel_enabled


def _is_silenced(instance: AlertInstanceRead, moment: datetime) -> bool:
    """Whether the instance's silence overlay is still in force at ``moment``."""
    until = instance.silenced_until
    return until is not None and _as_utc(until) > moment


async def _find_state(
    session: AsyncSession, instance_id: int, channel: str
) -> NotificationState | None:
    """Read the ``notification_state`` row for ``(instance, channel)``, if any."""
    result = await session.execute(
        select(NotificationState).where(
            NotificationState.instance_id == instance_id,
            NotificationState.channel == channel,
        )
    )
    return result.scalar_one_or_none()


def _suppresses(
    state: NotificationState,
    instance: AlertInstanceRead,
    facts: RuleFacts,
    moment: datetime,
) -> bool:
    """Whether ``state`` says this repeat must not send (plan 0.4.6).

    A repeat is suppressed while the instance is still in the state the previous
    send reported — ``last_status`` equals the instance's state, so a firing to
    resolved transition is never suppressed — and the rule's
    ``repeat_interval_seconds`` has not elapsed since ``last_sent_at``.
    """
    if state.last_sent_at is None:
        return False
    if str(state.last_status or "") != str(instance.state):
        return False
    elapsed = (moment - _as_utc(state.last_sent_at)).total_seconds()
    return elapsed < float(facts.repeat_interval_seconds)


def _transition_key(instance_id: int, channel: str, state: str) -> tuple[int, str, str]:
    """The transition one delivery carries: its instance, its channel and its state.

    Three deliveries are distinct even though one instance produced them — the
    firing and the resolution, and the two channels — so the key that keeps one
    transition from being delivered twice is exactly this triple.
    """
    return (int(instance_id), channel, state)


def _release_claim(job: DeliveryJob) -> None:
    """Drop ``job``'s in-flight claim, leaving a newer delivery's claim alone.

    Called on every path that ends a job: its outcome is recorded by
    :func:`_record_sent` or :func:`_record_failed`, its queue was full, the
    transaction that queued it rolled back, or shutdown drained its queue. The
    delivery id is the guard, so a path that runs after the next delivery of the
    same transition has already claimed it cannot release that newer claim.
    """
    key = _transition_key(job.instance.id, job.channel, str(job.instance.state))
    if _in_flight.get(key) == job.delivery_id:
        del _in_flight[key]


def _instance_read(instance: InstanceLike, value: float | None) -> AlertInstanceRead:
    """Copy an instance — a read model or an ``alert_instances`` row — into one."""
    read = AlertInstanceRead.model_validate(instance)
    if value is not None and read.value != value:
        read = read.model_copy(update={"value": value})
    return read


def _rule_facts(rule: RuleLike) -> RuleFacts:
    """Copy the rule values a message needs into primitives."""
    metric = str(rule.metric)
    comparison = str(getattr(rule, "comparison", "") or "").strip().lower()
    if comparison not in {"gt", "lt", "absent"}:
        comparison = "absent" if metric == "process.present" else "gt"
    return RuleFacts(
        name=str(rule.name),
        metric=metric,
        comparison=comparison,
        threshold=None if rule.threshold is None else float(rule.threshold),
        unit=str(rule.unit),
        target=str(rule.target),
        severity=str(rule.severity),
        repeat_interval_seconds=int(rule.repeat_interval_seconds),
    )


def _recipients(rule: RuleLike) -> tuple[str, ...]:
    """The rule's email recipients, whether it is a read model or a row."""
    config = getattr(rule, "channel_config", None)
    if config is None:
        return ()
    raw: object
    if isinstance(config, ChannelConfig):
        raw = config.recipients
    elif isinstance(config, dict):
        raw = config.get("recipients") or ()
    else:
        raw = getattr(config, "recipients", ()) or ()
    if isinstance(raw, (str, bytes)) or not isinstance(raw, Sequence):
        return ()
    return tuple(str(entry).strip() for entry in raw if str(entry).strip())


def _recipient_label(channel: str, recipients: tuple[str, ...]) -> str:
    """What ``notification_deliveries.recipient`` records for a channel."""
    if channel == EMAIL:
        return _truncate(", ".join(recipients), RECIPIENT_COLUMN_LIMIT)
    return channel


# --- Worker lifecycle ---------------------------------------------------------

# The asyncio task name of each channel's dispatcher. The name is what
# :func:`_worker_running` matches to tell an operator whether a channel has a
# live consumer, so :func:`start` names its tasks from this one mapping and
# :func:`health` reads it.
_WORKER_NAMES: Final[dict[str, str]] = {
    EMAIL: "fleetview-email-worker",
    SLACK: "fleetview-slack-worker",
}


async def start() -> None:
    """Start one worker task per enabled channel; a second call is a no-op.

    The application lifespan is the only caller (plan 0.7.1, 0.4.1). A channel
    whose endpoint is unset gets no worker, because :func:`enqueue` never queues
    for it; the disabled state is reported by ``GET /settings/channels``.
    """
    if _tasks:
        return
    settings = get_settings()
    if settings.email_channel_enabled:
        _tasks.append(asyncio.create_task(_email_worker(), name=_WORKER_NAMES[EMAIL]))
    if settings.slack_channel_enabled:
        _tasks.append(asyncio.create_task(_slack_worker(), name=_WORKER_NAMES[SLACK]))


async def stop() -> None:
    """Cancel the workers within a bounded budget and record what was queued.

    Plan 0.4.6: on shutdown the queue contents are marked ``failed`` so an
    operator sees what was not delivered. Cancellation is bounded by
    ``SHUTDOWN_BUDGET_SECONDS`` and the queued rows are marked in a session of
    their own, so a worker stuck in a slow relay cannot hold the process open.
    Any ``queue_full`` row write a commit hook scheduled is awaited first, so a
    job that never reached its queue is recorded as a full queue rather than as
    a shutdown. Idempotent: a second call finds no tasks and no queued rows.

    The write that fails the queued rows finishes before a cancellation of this
    call propagates (see :func:`_finish_queued_deliveries`): the lifespan cancels
    the shutdown step that calls this function once its share of the deadline is
    spent, and a commit interrupted there would leave the session behind it stuck
    in progress and the rows recorded as neither delivered nor failed.
    """
    tasks = list(_tasks)
    _tasks.clear()
    for task in tasks:
        task.cancel()
    if tasks:
        done, pending = await asyncio.wait(tasks, timeout=SHUTDOWN_BUDGET_SECONDS)
        for task in pending:
            task.cancel()
        for task in done:
            if task.cancelled():
                continue
            error = task.exception()
            if error is not None:
                logger.warning("notification worker stopped with %s", type(error).__name__)
    if _background:
        await asyncio.wait(set(_background), timeout=SHUTDOWN_BUDGET_SECONDS)
    _drain_queues()
    await _finish_queued_deliveries("shutdown")


async def cancel_workers() -> int:
    """Cancel the channel worker tasks and return how many there were. For tests only.

    :func:`stop` is the process shutdown: it also drains both queues and marks the
    queued rows ``failed`` so an operator sees what was not delivered (plan 0.7.4).
    This is the test-only sibling that drops the tasks themselves, touching neither
    the database nor ``sleeper``/``monotonic``, so no worker task is left pending
    when the test's event loop closes; :func:`reset_notifications` then replaces
    the queues those tasks were reading. Idempotent: a second call finds no tasks
    and returns ``0``.
    """
    tasks = list(_tasks)
    _tasks.clear()
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    return len(tasks)


def reset_notifications() -> None:
    """Clear the process-wide state between tests; never touches the database.

    Both channel queues are replaced rather than merely drained: an
    ``asyncio.Queue`` binds its waiter objects to the event loop that first waits
    on it, so one left over from an earlier test's loop would raise on the next
    one. ``sleeper`` and ``monotonic`` are left as they are — a test replaces
    them with its own and expects them to stay until it is done. The in-flight
    claims go with the queues they were taken for.
    """
    global _slack_last_post
    _background.clear()
    for channel in CHANNELS:
        _queues[channel] = _new_queue()
    for breaker in _breakers.values():
        breaker.failures = 0
        breaker.open_until = None
    _slack_last_post = None
    _last_failures.clear()
    _in_flight.clear()


async def _email_worker() -> None:
    """Deliver email jobs until cancelled: one task per process (plan 0.4.6)."""
    await _worker_loop(EMAIL)


async def _slack_worker() -> None:
    """Deliver Slack jobs until cancelled, serialised to about one per second."""
    await _worker_loop(SLACK)


async def _worker_loop(channel: str) -> None:
    """Take jobs from one channel's queue for as long as the task runs.

    The loop never lets a job's failure end it: anything a job raises is logged
    and the next job is taken. ``asyncio.CancelledError`` propagates, so
    :func:`stop` ends this channel and only this channel. A job that leaves this
    loop without a recorded outcome — one the worker was cancelled before it could
    attempt, or one whose attempt raised past :func:`_process_job` — gives up its
    in-flight claim here, so the next evaluation of its transition can send.
    """
    queue = _queues[channel]
    while True:
        job = await queue.get()
        try:
            await _process_job(job)
        except asyncio.CancelledError:
            _release_claim(job)
            raise
        except Exception as error:
            _release_claim(job)
            logger.error(
                "notification worker %s failed on delivery %d: %s",
                channel,
                job.delivery_id,
                type(error).__name__,
            )
        finally:
            queue.task_done()


# --- Health reporting ---------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ChannelHealth:
    """One notification channel's dispatcher state, as ``GET /system/health`` reads it.

    Every field is process state an operator can act on: whether the channel is
    configured (:attr:`enabled`), whether its worker task is alive
    (:attr:`worker_running`), how much work is waiting (:attr:`queue_depth` of
    :attr:`queue_size`), where the channel's circuit breaker stands
    (:attr:`breaker_failures`, :attr:`breaker_open`, :attr:`breaker_open_seconds`)
    and the last failure it recorded (:attr:`last_failure_at`, :attr:`last_error`).
    The two failure fields are cleared by the next successful delivery on the
    same channel (plan 0.4.6, plan 0.7.4).
    """

    channel: str
    enabled: bool
    worker_running: bool
    queue_depth: int
    queue_size: int
    breaker_failures: int
    breaker_open: bool
    breaker_open_seconds: float
    last_failure_at: datetime | None
    last_error: str | None


@dataclass(frozen=True, slots=True)
class NotificationHealth:
    """The notification dispatcher's health: the producer for ``GET /system/health``.

    ``channels`` is keyed by channel name in :data:`CHANNELS` order and holds a
    disabled channel too, with ``enabled=False``, so a reader never has to tell a
    missing channel from an unconfigured one. ``ok`` is ``False`` whenever an
    enabled channel has no running worker, any channel's circuit breaker is open,
    or a channel records a last failure; ``detail`` says which of those, in one
    deterministic sentence. ``last_failure_at`` and ``last_error`` are the most
    recent failure across both channels, ``None`` when neither has failed since
    the process started.
    """

    ok: bool
    detail: str
    last_failure_at: datetime | None
    last_error: str | None
    channels: dict[str, ChannelHealth]


def _worker_running(channel: str) -> bool:
    """Whether the dispatcher task of ``channel`` is alive in this process.

    A worker's task sits in ``_tasks`` from :func:`start` until :func:`stop`
    clears the list; a task that ended on its own — the one thing the worker
    loop is written not to do — is ``done()`` and reads as not running here.
    """
    name = _WORKER_NAMES.get(channel)
    if name is None:
        return False
    return any(task.get_name() == name and not task.done() for task in _tasks)


def _join_channels(channels: Sequence[str]) -> str:
    """Join channel names as a sentence: ``email``, ``slack`` or ``email and slack``."""
    names = list(channels)
    if not names:
        return ""
    if len(names) == 1:
        return names[0]
    return f"{', '.join(names[:-1])} and {names[-1]}"


def health() -> NotificationHealth:
    """Report the notification dispatcher's process state for the health endpoints.

    This is the producer for the ``notifications`` dispatcher job (plan 0.7.4,
    plan 0.7.3): ``app.workers.scheduler`` composes this report into the
    ``notifications`` ``WorkerStatus`` that its module-level ``status()`` feeds to
    ``GET /healthz`` and ``GET /api/v1/system/health``. That mapping takes
    ``last_run_at`` from :attr:`NotificationHealth.last_failure_at` (``None`` while
    nothing has failed, because the dispatcher is a queue consumer with no tick to
    stamp) and ``last_error`` from :attr:`NotificationHealth.detail` when ``ok`` is
    ``False``, so the job's error text is the one sentence naming what is wrong.

    The call is synchronous, side-effect free and touches no store: it reads the
    process-wide state this module already holds — worker tasks, queues, circuit
    breakers and the last failure of each channel. Configuration comes from
    :func:`app.settings.get_settings`; the settings-unavailable case cannot reach
    this function because :mod:`app.settings` refuses to start the process
    without a valid configuration.

    ``ok`` is ``False`` and ``detail`` names the reason whenever an enabled
    channel has no running worker, any channel's circuit breaker is open, or a
    channel's last delivery failed. When the dispatcher is healthy, ``detail``
    names the running dispatchers.
    """
    settings = get_settings()
    now = monotonic()
    channels: dict[str, ChannelHealth] = {}
    problems: list[str] = []
    running: list[str] = []
    latest: _LastFailure | None = None
    for channel in CHANNELS:
        enabled = _channel_enabled(settings, channel)
        queue = _queues[channel]
        breaker = _breakers[channel]
        remaining = max(0.0, breaker.open_until - now) if breaker.open_until is not None else 0.0
        breaker_open = remaining > 0.0
        failure = _last_failures.get(channel)
        worker_running = _worker_running(channel)
        channels[channel] = ChannelHealth(
            channel=channel,
            enabled=enabled,
            worker_running=worker_running,
            queue_depth=queue.qsize(),
            queue_size=QUEUE_SIZE,
            breaker_failures=breaker.failures,
            breaker_open=breaker_open,
            breaker_open_seconds=round(remaining, 3),
            last_failure_at=None if failure is None else failure.at,
            last_error=None if failure is None else failure.error,
        )
        if enabled and worker_running:
            running.append(channel)
        if enabled and not worker_running:
            problems.append(f"{channel} dispatcher is not running")
        if breaker_open:
            problems.append(f"{channel} circuit breaker is open")
        if failure is not None:
            problems.append(f"{channel} delivery failed: {failure.error}")
            if latest is None or failure.at > latest.at:
                latest = failure
    if problems:
        detail = "; ".join(problems)
    elif running:
        plural = "s" if len(running) > 1 else ""
        detail = f"{_join_channels(running)} notification dispatcher{plural} running"
    else:
        detail = "no notification channel is configured"
    return NotificationHealth(
        ok=not problems,
        detail=detail,
        last_failure_at=None if latest is None else latest.at,
        last_error=None if latest is None else latest.error,
        channels=channels,
    )


async def _process_job(job: DeliveryJob) -> None:
    """Attempt one job and release its in-flight claim once its outcome is recorded.

    The claim lasts exactly as long as the job is queued or being delivered, so it
    is dropped here whatever the outcome — sent, failed, refused by an open
    breaker or cancelled with the worker — and only after the outcome has been
    recorded, so a repeat is suppressed by ``notification_state`` from then on.
    """
    try:
        await _attempt_job(job)
    finally:
        _release_claim(job)


async def _attempt_job(job: DeliveryJob) -> None:
    """Attempt one queued job, record its outcome and keep the breaker honest."""
    breaker = _breakers[job.channel]
    if not breaker.allows(monotonic()):
        logger.warning(
            "notification circuit is open for %s; delivery %d recorded as circuit_open",
            job.channel,
            job.delivery_id,
        )
        await _mark_delivery(
            job.delivery_id,
            status=DeliveryStatus.failed,
            error="circuit_open",
            sent_at=datetime.now(tz=UTC),
        )
        return

    if job.channel == SLACK:
        await _acquire_slack_slot()

    started = monotonic()
    attempts = 0
    last_error: BaseException | None = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        attempts = attempt
        try:
            await _deliver(job)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            last_error = error
            if _is_permanent(error) or attempt == MAX_ATTEMPTS:
                break
            await sleeper(_retry_delay(error, attempt))
        else:
            latency_ms = max(0, int((monotonic() - started) * 1000))
            await _record_sent(job, attempts, latency_ms)
            breaker.record_success()
            return

    breaker.record_failure(monotonic())
    await _record_failed(job, attempts, last_error)


async def _deliver(job: DeliveryJob) -> None:
    """Hand one job to the adapter of its channel."""
    if job.channel == SLACK:
        await deliver_slack(job)
        return
    await deliver_email(job)


def _is_permanent(error: BaseException) -> bool:
    """Whether ``error`` ends the attempt loop immediately (plan 0.4.6).

    A 4xx other than 429 is permanent: the recipient or the payload was refused
    and a retry would be refused again. A timeout, a 429 and a 5xx are retryable;
    any other fault — a refused connection, an unexpected error — is treated as
    transient, because the row still records the failure once the attempts run
    out.
    """
    if isinstance(error, _PermanentFailure):
        return True
    if isinstance(error, aiosmtplib.SMTPResponseException):
        # SMTP's 4xx answers are temporary by definition; its 5xx answers are its
        # permanent class (deliver_email converts those to _PermanentFailure already).
        return error.code >= 500
    if isinstance(error, aiosmtplib.SMTPRecipientsRefused):
        return _permanent_refusal_code(error) is not None
    return False


def _retry_delay(error: BaseException, attempt: int) -> float:
    """The wait before the next attempt: ``Retry-After`` when the server gave one.

    A 429's delay replaces the backoff value, honoured up to
    ``MAX_RETRY_AFTER_SECONDS``; everything else waits the attempt's backoff step
    with ±20 % jitter, so retries from many hosts never align on one second.
    """
    if isinstance(error, _RetryableFailure) and error.retry_after is not None:
        return min(max(error.retry_after, 0.0), MAX_RETRY_AFTER_SECONDS)
    base = BACKOFF_SECONDS[min(attempt - 1, len(BACKOFF_SECONDS) - 1)]
    # Jitter only spreads retries apart; it is not a secret or a token, so the
    # non-cryptographic generator is the right tool (and S311 says otherwise).
    return base * (1.0 + random.uniform(-JITTER_FRACTION, JITTER_FRACTION))  # noqa: S311


async def _acquire_slack_slot() -> None:
    """Hold the module-level Slack gate so two posts are at least a second apart.

    Incoming webhooks allow roughly one message per second and answer 429 when
    pushed harder (plan 0.4.6), so the series is serialised here rather than
    discovered through a rate-limit reply. The email worker never touches it.
    """
    global _slack_last_post
    now = monotonic()
    if _slack_last_post is not None:
        gap = now - _slack_last_post
        if gap < SLACK_MIN_INTERVAL_SECONDS:
            await sleeper(SLACK_MIN_INTERVAL_SECONDS - gap)
    _slack_last_post = monotonic()


async def _record_sent(job: DeliveryJob, attempts: int, latency_ms: int) -> None:
    """Mark one delivery sent and advance ``notification_state`` for its channel.

    The state row keeps its ``suppressed_count``: only :func:`enqueue` increments
    it. ``last_status`` records the instance state this send covered, which is
    what makes a later state change send immediately. The channel's recorded
    failure is cleared here: a delivery that went out means the channel works
    again (plan 0.7.4).

    A delivery row that has already vanished has no outcome left to record: the
    alert instance was deleted while the send was in flight, and
    ``notification_deliveries`` and ``notification_state`` both cascade from
    ``alert_instances``, so the state row went with it and there is nothing to
    create either. Carrying on would insert a ``notification_state`` row for an
    instance that no longer exists, which the instance foreign key rejects at
    commit; the send itself did succeed, so it is logged and nothing else.

    The instance row is locked ``FOR KEY SHARE`` as this session's first statement
    and that lock is what keeps that case quiet: a host delete's cascade takes
    ``FOR UPDATE`` on the instance, which conflicts with ``FOR KEY SHARE``, so the
    delete waits for this commit while an ordinary update of the instance does not
    block. Every row read here therefore still exists when the transaction commits;
    an instance that is already gone leaves nothing to record and takes the
    "no longer exists" path without writing or logging an error.
    """
    sent_at = datetime.now(tz=UTC)
    _last_failures.pop(job.channel, None)
    try:
        async with session_scope() as session:
            instance = await session.get(
                AlertInstance,
                job.instance.id,
                with_for_update={"read": True, "key_share": True},
            )
            # A deleted instance took its delivery rows with it, so there is nothing
            # to read in that case and the vanished-row path below covers both ways
            # the row can be gone.
            row = (
                None
                if instance is None
                else await session.get(NotificationDelivery, job.delivery_id)
            )
            if row is None:
                logger.info(
                    "notification delivery %d no longer exists (its alert instance was "
                    "deleted); the sent outcome and notification state were not recorded",
                    job.delivery_id,
                )
                return
            row.status = DeliveryStatus.sent
            row.attempts = attempts
            row.sent_at = sent_at
            row.latency_ms = latency_ms
            row.error = None
            state = await _find_state(session, job.instance.id, job.channel)
            if state is None:
                session.add(
                    NotificationState(
                        instance_id=job.instance.id,
                        channel=job.channel,
                        last_sent_at=sent_at,
                        last_status=str(job.instance.state),
                        suppressed_count=0,
                    )
                )
            else:
                state.last_sent_at = sent_at
                state.last_status = str(job.instance.state)
    except Exception as error:
        logger.error(
            "could not record a sent notification for delivery %d: %s",
            job.delivery_id,
            type(error).__name__,
        )


async def _record_failed(job: DeliveryJob, attempts: int, error: BaseException | None) -> None:
    """Mark one delivery failed with the sanitized error text — never a secret or an address."""
    text = _truncate(_failure_text(error), ERROR_COLUMN_LIMIT)
    _note_failure(job.channel, text)
    # Every path into here ends the attempt series — a permanent refusal or the last
    # of MAX_ATTEMPTS — so the alert was never delivered and an operator filtering at
    # ERROR has to see it (plan 0.14.1).
    logger.error(
        "notification delivery %d on %s failed after %d attempt(s): %s",
        job.delivery_id,
        job.channel,
        attempts,
        text,
    )
    await _mark_delivery(
        job.delivery_id,
        status=DeliveryStatus.failed,
        attempts=attempts,
        error=text,
        sent_at=datetime.now(tz=UTC),
    )


async def _mark_delivery(delivery_id: int, **fields: Any) -> None:
    """Write the given columns onto one delivery row in a session of its own.

    A failing caller passes ``sent_at`` with the failure: ``sent_at`` is the
    delivery's terminal timestamp, the instant the attempt series reached its
    outcome, and the 30-day retention window deletes a ``notification_deliveries``
    row on it (plan 0.4.4). A failed row left with a NULL would never satisfy that
    window and would survive until its alert instance is dropped at 400 days.

    The row is read ``FOR KEY SHARE`` so a host delete's cascade — hosts to
    ``alert_instances`` to this row — waits for this commit instead of taking the
    row between the read and the write, which would otherwise surface as an error
    on the update of a row that no longer exists.
    """
    try:
        async with session_scope() as session:
            row = await session.get(
                NotificationDelivery,
                delivery_id,
                with_for_update={"read": True, "key_share": True},
            )
            if row is None:
                logger.warning("notification delivery %d no longer exists", delivery_id)
                return
            for name, value in fields.items():
                setattr(row, name, value)
    except Exception as error:
        logger.error(
            "could not record the outcome of notification delivery %d: %s",
            delivery_id,
            type(error).__name__,
        )


async def _finish_queued_deliveries(error_text: str) -> int:
    """Mark the queued rows failed, finishing the write even when the caller is cancelled.

    :func:`stop` is one step of the application shutdown, which cancels a step whose share
    of the deadline runs out (``app.main._run_shutdown_step``). Cancelling a coroutine inside
    an awaited commit leaves the session's transaction stuck in progress — it can then be
    neither committed nor rolled back — and leaves the rows in the state they were in. The
    write therefore runs in a task of its own: a cancellation waits for that task to finish
    and only then propagates, so the rows are recorded as ``failed`` and the session behind
    them stays usable either way.
    """
    write = asyncio.ensure_future(_fail_queued_deliveries(error_text))
    try:
        return await asyncio.shield(write)
    except asyncio.CancelledError:
        # Honour the cancellation once the write has finished: an interrupted commit is not
        # something the session can recover from afterwards.
        await asyncio.wait({write})
        raise


async def _fail_queued_deliveries(error_text: str) -> int:
    """Mark every delivery still ``queued`` as failed with ``error_text``.

    Every row the batch fails carries the one instant the batch ran as its
    ``sent_at``: a queue drained by shutdown is the end of those attempt series,
    and that timestamp is what ages the rows out of the 30-day retention window
    (plan 0.4.4).

    The queued rows are locked ``FOR UPDATE`` by the select so a host delete's
    cascade waits for this commit: one row taken mid-batch would raise on the
    update and roll the whole batch back, leaving every other queued row unfailed.
    """
    updated = 0
    moment = datetime.now(tz=UTC)
    try:
        async with session_scope() as session:
            result = await session.execute(
                select(NotificationDelivery)
                .where(NotificationDelivery.status == DeliveryStatus.queued)
                .with_for_update()
            )
            for row in result.scalars().all():
                row.status = DeliveryStatus.failed
                row.error = error_text
                row.sent_at = moment
                updated += 1
    except Exception as error:
        logger.error(
            "could not mark queued notifications failed after %s: %s",
            error_text,
            type(error).__name__,
        )
    if updated:
        logger.info("marked %d queued notification(s) failed: %s", updated, error_text)
    return updated


def _drain_queues() -> None:
    """Empty both channel queues, keeping each queue's unfinished-task count honest.

    Every job dropped here is marked failed by the shutdown that follows, so its
    in-flight claim is released with it: nothing is in flight for a delivery the
    worker will never attempt.
    """
    for queue in _queues.values():
        while True:
            try:
                job = queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            else:
                _release_claim(job)
                queue.task_done()
