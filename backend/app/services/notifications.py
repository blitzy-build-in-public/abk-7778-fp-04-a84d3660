"""Alert notification delivery: one bounded queue, worker and breaker per channel.

Plan 0.4.6 fixes the whole policy this module implements, and its shape is a
bulkhead: email and Slack each own a bounded queue, one worker task and one
circuit breaker, so a dead SMTP relay can neither delay nor fail a Slack post,
and a slow channel can never slow alert evaluation down.

* **Evaluation never awaits delivery.** :func:`enqueue` writes the delivery rows
  and hands a job to the channel's queue; it never calls an adapter and never
  sleeps. A full queue fails that delivery row instead of blocking the caller.
* **The worker owns the retry policy.** The adapters raise; the channel worker
  classifies what they raised into retryable (a timeout, a 429, a 5xx) or
  permanent (any other 4xx), sleeps the backoff and records the outcome. Nothing
  in an adapter decides whether to try again.
* **Deduplication has exactly one home.** A repeat is suppressed while
  ``notification_state`` for ``(instance, channel)`` shows the instance still in
  the state the previous send reported and the rule's ``repeat_interval_seconds``
  has not elapsed since that send. ``notification_deliveries`` is the audit log
  of attempts and carries no dedup decision.
* **Secrets never leave the process.** The SMTP password and the Slack webhook
  URL come from :mod:`app.settings` and appear in no log line, no exception
  message and no stored error: the Slack adapter reports a status code or a
  transport class and never the URL, and every error text passes through
  :func:`app.settings.redact` before it reaches ``notification_deliveries.error``.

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
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import DeliveryStatus, NotificationDelivery, NotificationState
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
    "DeliveryJob",
    "RuleFacts",
    "alert_link",
    "build_html_body",
    "build_plain_body",
    "build_slack_payload",
    "build_subject",
    "deliver_email",
    "deliver_slack",
    "display_label",
    "enqueue",
    "monotonic",
    "reset_notifications",
    "sleeper",
    "start",
    "stop",
]

logger = logging.getLogger(__name__)

# --- The policy of plan 0.4.6 ------------------------------------------------

EMAIL: Final[str] = "email"
SLACK: Final[str] = "slack"
CHANNELS: Final[tuple[str, ...]] = (EMAIL, SLACK)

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


def _new_queue() -> asyncio.Queue[DeliveryJob]:
    """A fresh bounded queue for one channel."""
    return asyncio.Queue(maxsize=QUEUE_SIZE)


_queues: dict[str, asyncio.Queue[DeliveryJob]] = {channel: _new_queue() for channel in CHANNELS}
_breakers: dict[str, _Breaker] = {channel: _Breaker() for channel in CHANNELS}
_tasks: list[asyncio.Task[None]] = []
# Monotonic instant of the last Slack slot taken; None until the first post.
_slack_last_post: float | None = None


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
    ``Process nginx.service not running``. A metric outside the four is rendered
    by its own spelling rather than hidden behind a guess.
    """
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

    ``FLEETVIEW_PUBLIC_URL`` is validated as an absolute http(s) URL with no
    trailing slash when the settings load, so appending the path is enough.
    """
    base = get_settings().public_url.rstrip("/")
    return f"{base}/alerts/{instance_id}"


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

    Raises whatever SMTP answered: :class:`_PermanentFailure` for a 5xx reply —
    SMTP's permanent class, which is what a refused recipient or refused content
    answers with — and the underlying error for a 4xx reply, a timeout or a
    dropped connection. The worker, not this function, decides whether another
    attempt follows (plan 0.4.6).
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
    except aiosmtplib.SMTPResponseException as error:
        if error.code >= 500:
            raise _PermanentFailure(f"smtp refused the message ({error.code})") from None
        raise
    except aiosmtplib.SMTPRecipientsRefused as error:
        refusal = _permanent_refusal_code(error)
        if refusal is None:
            raise
        raise _PermanentFailure(f"smtp refused the message ({refusal})") from None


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

    Called by ``app.services.alerting`` after the transition has been flushed.
    Each requested channel is decided on its own:

    1. A channel the process configuration cannot send on is skipped with a
       warning and no row: the operator learns a channel is disabled from
       ``GET /settings/channels``, not from one failed row per alert.
    2. A repeat inside the rule's ``repeat_interval_seconds`` while the instance
       is still in the state the last send reported is suppressed here — a
       ``suppressed`` row, an incremented ``suppressed_count``, nothing queued.
    3. A silenced instance sends nothing: the overlay keeps the alert visible
       without notifying it (plan 0.4.6).
    4. Otherwise a ``queued`` row is flushed before the job reaches the channel's
       queue, so a worker can never write to a row that is not there yet. A full
       queue fails that row with ``queue_full`` rather than blocking the caller:
       evaluation must never wait for delivery.

    The returned ids are the rows this call created, in the order the channels
    were given.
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
            state.suppressed_count = int(state.suppressed_count or 0) + 1
            suppressed = NotificationDelivery(
                instance_id=read.id,
                channel=channel,
                recipient=recipient_label,
                status=DeliveryStatus.suppressed,
                attempts=0,
            )
            session.add(suppressed)
            await session.flush()
            delivery_ids.append(suppressed.id)
            logger.info(
                "repeat notification for instance %d on %s suppressed (count %d)",
                read.id,
                channel,
                state.suppressed_count,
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
        try:
            _queues[channel].put_nowait(job)
        except asyncio.QueueFull:
            row.status = DeliveryStatus.failed
            row.error = "queue_full"
            await session.flush()
            logger.warning(
                "notification queue for %s is full; delivery %d recorded as queue_full",
                channel,
                row.id,
            )
        delivery_ids.append(row.id)
    return delivery_ids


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
        _tasks.append(asyncio.create_task(_email_worker(), name="fleetview-email-worker"))
    if settings.slack_channel_enabled:
        _tasks.append(asyncio.create_task(_slack_worker(), name="fleetview-slack-worker"))


async def stop() -> None:
    """Cancel the workers within a bounded budget and record what was queued.

    Plan 0.4.6: on shutdown the queue contents are marked ``failed`` so an
    operator sees what was not delivered. Cancellation is bounded by
    ``SHUTDOWN_BUDGET_SECONDS`` and the queued rows are marked in a session of
    their own, so a worker stuck in a slow relay cannot hold the process open.
    Idempotent: a second call finds no tasks and no queued rows.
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
    _drain_queues()
    await _fail_queued_deliveries("shutdown")


def reset_notifications() -> None:
    """Clear the process-wide state between tests; never touches the database.

    Both channel queues are replaced rather than merely drained: an
    ``asyncio.Queue`` binds its waiter objects to the event loop that first waits
    on it, so one left over from an earlier test's loop would raise on the next
    one. ``sleeper`` and ``monotonic`` are left as they are — a test replaces
    them with its own and expects them to stay until it is done.
    """
    global _slack_last_post
    for channel in CHANNELS:
        _queues[channel] = _new_queue()
    for breaker in _breakers.values():
        breaker.failures = 0
        breaker.open_until = None
    _slack_last_post = None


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
    :func:`stop` ends this channel and only this channel.
    """
    queue = _queues[channel]
    while True:
        job = await queue.get()
        try:
            await _process_job(job)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            logger.error(
                "notification worker %s failed on delivery %d: %s",
                channel,
                job.delivery_id,
                type(error).__name__,
            )
        finally:
            queue.task_done()


async def _process_job(job: DeliveryJob) -> None:
    """Attempt one queued job, record its outcome and keep the breaker honest."""
    breaker = _breakers[job.channel]
    if not breaker.allows(monotonic()):
        logger.warning(
            "notification circuit is open for %s; delivery %d recorded as circuit_open",
            job.channel,
            job.delivery_id,
        )
        await _mark_delivery(job.delivery_id, status=DeliveryStatus.failed, error="circuit_open")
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
    what makes a later state change send immediately.
    """
    sent_at = datetime.now(tz=UTC)
    try:
        async with session_scope() as session:
            row = await session.get(NotificationDelivery, job.delivery_id)
            if row is not None:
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
    """Mark one delivery failed with the redacted error text — never a secret."""
    text = redact(str(error)) if error is not None else "delivery failed"
    text = _truncate(text, ERROR_COLUMN_LIMIT)
    logger.warning(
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
    )


async def _mark_delivery(delivery_id: int, **fields: Any) -> None:
    """Write the given columns onto one delivery row in a session of its own."""
    try:
        async with session_scope() as session:
            row = await session.get(NotificationDelivery, delivery_id)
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


async def _fail_queued_deliveries(error_text: str) -> int:
    """Mark every delivery still ``queued`` as failed with ``error_text``."""
    updated = 0
    try:
        async with session_scope() as session:
            result = await session.execute(
                select(NotificationDelivery).where(
                    NotificationDelivery.status == DeliveryStatus.queued
                )
            )
            for row in result.scalars().all():
                row.status = DeliveryStatus.failed
                row.error = error_text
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
    """Empty both channel queues, keeping each queue's unfinished-task count honest."""
    for queue in _queues.values():
        while True:
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            else:
                queue.task_done()
