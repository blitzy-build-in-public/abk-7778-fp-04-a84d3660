"""The audit trail: one ``host_actions`` row for every privileged action on a host.

Plan 0.4.3 fixes what an audited operation records — the actor, the host, the
verb, a digest of the arguments, the outcome and the duration — and forbids
keeping the request payload that produced it. This module is the single writer
of those rows and the reader behind ``GET /host-actions`` (plan 0.7.3), so the
rule lives in one place: an argument is retained as its SHA-256 digest plus a
bounded, credential-masked rendering, and never as itself.

Three properties make the trail trustworthy rather than decorative:

* **No raw payload.** :func:`args_digest` is the canonical-JSON SHA-256 of the
  arguments, stable across processes so two executions of the same action
  correlate (plan 0.7.2); :func:`args_summary` is a ``key=value`` rendering
  whose values are length-capped and whose credential-shaped keys are masked.
  An interactive session is audited by its actor, host, duration and outcome,
  never by what was typed.
* **The caller owns the transaction.** :func:`record` adds the row and flushes
  it inside the caller's unit of work — nothing more. It never commits and
  never opens a session, so an audit row cannot become durable when the action
  it describes was rolled back, and a caller performing several writes commits
  once. Workers wrap the call in ``app.db.session.session_scope()``; routers
  rely on their request transaction.
* **Error text is redacted before it is stored.** Exception messages carry
  connection strings, webhook URLs and bearer headers, and
  :func:`app.settings.redact` is the single filter applied, so the table never
  becomes a secret store.

Nothing here touches a host: no subprocess, no shell, no socket, no
``asyncio.sleep``. The only I/O is ``session.flush()`` on the session the
caller passed in. :func:`record` raises :class:`AppError` for a programmer
error only — an unknown verb, an outcome outside the vocabulary, a naive
timestamp, an unusable actor or host — and never because of the content it is
recording.
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, Final, NoReturn

from sqlalchemy import select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import ActionResult, Host, HostAction, User
from app.schemas.audit import HostActionRead
from app.schemas.common import AppError, ErrorCode
from app.security.allowlist import encode_cursor, validate_cursor
from app.settings import redact

__all__ = [
    "KNOWN_ACTIONS",
    "args_digest",
    "args_summary",
    "list_actions",
    "record",
    "record_denied",
]

logger = logging.getLogger(__name__)

# The verbs the agent's allowlist exposes (plan 0.4.3), and therefore the only
# verbs an audit row can name. The set is closed on purpose: without it a typo
# in a calling module would quietly mint a new verb namespace that no filter and
# no runbook covers.
KNOWN_ACTIONS: Final[frozenset[str]] = frozenset(
    {
        "container.logs",
        "container.restart",
        "container.start",
        "container.stop",
        "deploy.rollback",
        "deploy.run",
        "image.pull",
        "logs.read",
        "terminal.session",
    }
)

# The outcome vocabulary of ``host_actions.result``, read from the models' enum
# — the same three values the ``ck_host_actions_result_allowed`` CHECK
# constraint and the ``app.schemas.audit.ActionResult`` literal carry, so a
# value accepted here is always one the column can hold.
_RESULT_VOCABULARY: Final[frozenset[str]] = frozenset(member.value for member in ActionResult)

# Bounds of the argument rendering. The per-value cap keeps one pathological
# argument from crowding out every other key. The summary cap sits far below the
# column's 500-character CHECK constraint, so a row written through this module
# always fits.
_MAX_VALUE_LENGTH: Final[int] = 64
_DEFAULT_SUMMARY_MAX_LENGTH: Final[int] = 200

# Key substrings that mark an argument as a credential. Matching the key rather
# than the value is deliberate: a value has any shape at all, while the key is
# what the calling service chose when it named the argument.
_CREDENTIAL_KEY_MARKERS: Final[tuple[str, ...]] = (
    "authorization",
    "cookie",
    "password",
    "secret",
    "token",
    "webhook",
)
_MASKED_VALUE: Final[str] = "***"
_ELLIPSIS: Final[str] = "…"

# Page bounds of :func:`list_actions`. An unbounded page would let one request
# pull the whole 180-day trail, and a zero or negative limit has no meaning. A
# page size outside this window is refused rather than resized to the nearest
# bound, the rule ``GET /api/v1/logs`` applies at its ``limit`` query parameter:
# a caller that asked for 1,000 rows must not be handed 500 as if it had asked
# for them.
_MIN_LIMIT: Final[int] = 1
_MAX_LIMIT: Final[int] = 500

# Rule statements rather than formatted values: an action name, an argument or
# an identifier can itself carry a secret-shaped string, and these messages
# travel into both the response and the log.
_ACTION_RULE: Final[str] = "action must be one of the audited verbs in KNOWN_ACTIONS"
_RESULT_RULE: Final[str] = "result must be one of 'ok', 'error' or 'denied'"
_ACTOR_RULE: Final[str] = "actor must be a user id, a flushed User row or None"
_HOST_RULE: Final[str] = "host must be a host id or a Host row with an identifier"
_MAX_LENGTH_RULE: Final[str] = "max_length must be at least 1"
_LIMIT_RULE: Final[str] = "limit must be an integer"
_LIMIT_RANGE_RULE: Final[str] = "limit must be between 1 and 500"


def _fail(code: ErrorCode, message: str, details: dict[str, Any] | None = None) -> NoReturn:
    """Raise the single error shape this module produces and stop."""
    raise AppError(code=code, message=message, details=details)


def _storable_text(text: str) -> str:
    """Return ``text`` in a form PostgreSQL can store.

    A lone surrogate — from a decoded filename, a truncated external payload or
    an exception message built from raw bytes — cannot be encoded as UTF-8, and
    the driver would raise on the flush that stores it. Replacing the
    unencodable code points keeps a bad string from failing the audit write the
    record exists to guarantee; every valid string passes through unchanged.
    """
    return text.encode("utf-8", errors="replace").decode("utf-8")


def _is_credential_key(name: str) -> bool:
    """True when an argument key names a credential and its value must be masked."""
    lowered = name.lower()
    return any(marker in lowered for marker in _CREDENTIAL_KEY_MARKERS)


def _render_value(value: Any) -> str:
    """Render one argument value as a bounded, redacted string.

    The redaction filter runs over the stringified value as well: an argument
    whose key names nothing secret can still be a webhook URL or a ``Bearer``
    header, and those shapes are masked wherever they appear.
    """
    text = _storable_text(redact(str(value)))
    if len(text) <= _MAX_VALUE_LENGTH:
        return text
    return text[: _MAX_VALUE_LENGTH - 1] + _ELLIPSIS


def _truncate(text: str, max_length: int) -> str:
    """Cut ``text`` to ``max_length`` characters, counting the ellipsis inside the bound."""
    if len(text) <= max_length:
        return text
    return text[: max_length - 1] + _ELLIPSIS


def _aware(moment: datetime, field: str) -> datetime:
    """Return ``moment`` as UTC, refusing a naive value.

    The column is ``TIMESTAMP WITH TIME ZONE``: a naive value would be read as
    the server's local time and land hours away from the instant the caller
    meant, which silently breaks both the timeline and cursor paging.
    """
    if moment.tzinfo is None or moment.utcoffset() is None:
        _fail(ErrorCode.validation_error, f"{field} must be a timezone-aware datetime")
    return moment.astimezone(UTC)


def _validated_action(action: str) -> str:
    """Return ``action`` when it is one of :data:`KNOWN_ACTIONS`, else raise."""
    if action not in KNOWN_ACTIONS:
        _fail(ErrorCode.validation_error, _ACTION_RULE, {"allowed": sorted(KNOWN_ACTIONS)})
    return action


def _validated_result(result: str) -> str:
    """Return ``result`` when it is the outcome vocabulary's ``ok``/``error``/``denied``."""
    if result not in _RESULT_VOCABULARY:
        _fail(ErrorCode.validation_error, _RESULT_RULE, {"allowed": sorted(_RESULT_VOCABULARY)})
    return result


def _host_identifier(host: Host | str) -> str:
    """Return the host id of a ``Host`` row or a host id string, else raise."""
    candidate: object = host.id if isinstance(host, Host) else host
    if not isinstance(candidate, str) or not candidate.strip():
        _fail(ErrorCode.validation_error, _HOST_RULE)
    return candidate


def _actor_identifier(actor: User | int | None) -> int | None:
    """Return the actor's user id, ``None`` for a platform-originated action.

    ``actor`` may be an ORM ``User``, a user id or ``None``. ``None`` is the
    documented value for an action the platform took on its own — the synthetic
    ``host_down`` alert path, a scheduled worker — and is stored as a NULL
    ``user_id``. A ``User`` row that has never been flushed has no id yet, so
    recording it would silently drop the actor: that is a programmer error and
    raises rather than producing an unattributed row.
    """
    if actor is None:
        return None
    candidate: object = actor.id if isinstance(actor, User) else actor
    # ``bool`` is an ``int`` in Python and would otherwise arrive as user 1.
    if isinstance(candidate, bool) or not isinstance(candidate, int) or candidate <= 0:
        _fail(ErrorCode.validation_error, _ACTOR_RULE)
    return candidate


def _duration(duration_ms: int | None) -> int | None:
    """Return the recorded duration in whole milliseconds, floored at zero.

    ``None`` means the action has not finished, which the column allows: a
    terminal session row is opened when the shell starts and closed with its
    duration.
    """
    if duration_ms is None:
        return None
    return max(0, int(duration_ms))


def args_digest(args: Mapping[str, Any]) -> str:
    """Return the SHA-256 hex digest that stands in for ``args`` in the trail.

    The digest covers the canonical JSON of the arguments — keys sorted, no
    incidental whitespace, non-JSON values rendered through ``str`` — so equal
    arguments produce the same 64 lower-case hex characters in another process
    or after a restart. That stability is what lets an operator correlate two
    executions of the same action (plan 0.7.2). The arguments are never
    returned: the digest is one-way and the payload it covers is stored nowhere
    else.

    ``args`` is the arguments *without* secret material; a caller that passes a
    credential here only makes the digest depend on that credential, which is
    pointless but not a leak.
    """
    canonical = json.dumps(dict(args), sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def args_summary(args: Mapping[str, Any], *, max_length: int = _DEFAULT_SUMMARY_MAX_LENGTH) -> str:
    """Return a bounded, credential-free ``key=value`` rendering of ``args``.

    The rendering is what an operator reads in the audit table, so it names the
    arguments and never quotes them: keys are sorted for a deterministic
    result, each value is stringified, redacted and capped at
    :data:`_MAX_VALUE_LENGTH` characters, and the whole string is capped at
    ``max_length`` with a trailing ellipsis that counts inside the bound. A
    key containing ``token``, ``password``, ``secret``, ``webhook``,
    ``authorization`` or ``cookie`` (case-insensitive) has its value replaced
    by ``***`` without inspecting it.

    ``max_length`` below 1 is a programmer error and raises
    :class:`AppError`; the default sits well under the 500-character CHECK
    constraint on ``host_actions.args_summary``.
    """
    if max_length < 1:
        _fail(ErrorCode.validation_error, _MAX_LENGTH_RULE)
    parts: list[str] = []
    for key in sorted(args, key=str):
        name = str(key)
        value = _MASKED_VALUE if _is_credential_key(name) else _render_value(args[key])
        parts.append(f"{name}={value}")
    return _truncate(_storable_text(", ".join(parts)), max_length)


async def record(
    session: AsyncSession,
    *,
    actor: User | int | None,
    host: Host | str,
    action: str,
    args: Mapping[str, Any],
    result: str,
    error: str | None = None,
    started_at: datetime | None = None,
    duration_ms: int | None = 0,
    now: datetime | None = None,
) -> int:
    """Add one ``host_actions`` row to the caller's transaction and flush it.

    ``actor`` is the acting ``User``, its id, or ``None`` for an action the
    platform originated; ``host`` is a ``Host`` row or a host id. ``action``
    must be one of :data:`KNOWN_ACTIONS` and ``result`` one of ``ok``,
    ``error`` or ``denied`` — ``denied`` is what a host-side allowlist or
    capability refusal records, so a refusal is audited as the proof the
    control held rather than as a failure — and anything else raises
    :class:`AppError` as a programmer error instead of writing a verb or an
    outcome no query covers.

    ``args`` is the arguments *without* secret material: only
    :func:`args_digest` and :func:`args_summary` are stored. ``error`` is free
    text from an exception and is passed through :func:`app.settings.redact`
    before it is stored, because an exception message can carry the DSN, a
    webhook URL or a bearer header. ``started_at`` defaults to ``now`` (or the
    current UTC time) and must be timezone-aware; ``duration_ms`` is floored at
    zero, and ``None`` records an action that has not finished yet.

    **No commit and no session of its own.** The caller owns the unit of work —
    the request transaction in a router, ``app.db.session.session_scope()`` in
    a worker or the CLI — so the audit row and the state change it describes
    commit or roll back together and the trail can never record an action that
    did not happen. Returns the new ``host_actions.id``.
    """
    verb = _validated_action(action)
    outcome = _validated_result(result)
    moment = datetime.now(UTC) if now is None else _aware(now, "now")
    started = moment if started_at is None else _aware(started_at, "started_at")
    row = HostAction(
        host_id=_host_identifier(host),
        user_id=_actor_identifier(actor),
        action=verb,
        args_digest=args_digest(args),
        args_summary=args_summary(args),
        result=outcome,
        error=None if error is None else _storable_text(redact(error)),
        started_at=started,
        duration_ms=_duration(duration_ms),
    )
    session.add(row)
    await session.flush()
    # Identifiers and the verb only: the arguments are represented by their
    # digest, and the error text is never logged because the table already
    # holds its redacted form for an operator to read.
    logger.debug(
        "audited host action id=%s action=%s host_id=%s user_id=%s result=%s duration_ms=%s",
        row.id,
        verb,
        row.host_id,
        row.user_id,
        outcome,
        row.duration_ms,
        extra={
            "action_id": row.id,
            "action": verb,
            "host_id": row.host_id,
            "user_id": row.user_id,
            "result": outcome,
            "duration_ms": row.duration_ms,
        },
    )
    return int(row.id)


async def record_denied(
    session: AsyncSession,
    *,
    actor: User | int | None,
    host: Host | str,
    action: str,
    args: Mapping[str, Any],
    reason: str,
    now: datetime | None = None,
) -> int:
    """Record a refusal by an allowlist or a capability gate as ``denied``.

    The convenience wrapper the rejection paths in ``actions.py``,
    ``deployments.py`` and ``logs.py`` call, so every refusal travels the same
    code path and carries the rule's own wording as its redacted ``error``.
    ``duration_ms`` is zero because nothing ran: the whole point of a refusal
    is that no host-side work started. The caller's transaction is still the
    one that commits.
    """
    return await record(
        session,
        actor=actor,
        host=host,
        action=action,
        args=args,
        result=ActionResult.denied.value,
        error=reason,
        duration_ms=0,
        now=now,
    )


def _bounded_limit(limit: int) -> int:
    """Return ``limit`` when it is a page size inside the accepted bounds, else refuse it.

    :data:`_MIN_LIMIT`-:data:`_MAX_LIMIT` is the page window :func:`list_actions` accepts,
    and a value outside it is refused with ``validation_error`` rather than resized to the
    nearest bound: a caller that asked for 1,000 rows must not be handed 500 as though it
    had asked for them. ``bool`` is an ``int`` in Python, so ``True`` is refused as the type
    error it is. This is the rule ``GET /api/v1/logs`` applies at its declared ``limit``
    query parameter; ``GET /api/v1/host-actions`` publishes no limit, so this is the check
    a direct caller meets.
    """
    if isinstance(limit, bool) or not isinstance(limit, int):
        _fail(ErrorCode.validation_error, _LIMIT_RULE)
    if not _MIN_LIMIT <= limit <= _MAX_LIMIT:
        _fail(ErrorCode.validation_error, _LIMIT_RANGE_RULE)
    return limit


async def list_actions(
    session: AsyncSession,
    *,
    host_id: str | None = None,
    user_id: int | None = None,
    action: str | None = None,
    start: datetime | None = None,
    stop: datetime | None = None,
    limit: int = 200,
    cursor: str | None = None,
) -> tuple[list[HostActionRead], str | None]:
    """Return one page of the audit trail and the cursor that continues it.

    One statement joins ``hosts`` for ``host_name`` and ``users`` for
    ``user_email`` beside the identifiers the row already holds, ordered
    ``started_at DESC, id DESC``. The id breaks ties inside the same
    millisecond, which makes the order total: a page boundary therefore falls
    between two rows and never inside a group of equal timestamps.

    ``start`` and ``stop`` bound ``started_at`` as the half-open window
    ``[start, stop)``, and both must be timezone-aware. A window that cannot
    match simply returns an empty page — ``([]``, ``None)`` is a valid answer,
    never an error — and the router rejects an inverted window with
    ``invalid_range`` before it gets here.

    ``limit`` must be an integer in the range 1-500 (:data:`_MIN_LIMIT`-:data:`_MAX_LIMIT`):
    a non-integer or out-of-range page size is refused with ``validation_error`` rather
    than silently resized to the nearest bound, the rule ``GET /api/v1/logs`` applies at
    its declared ``limit`` query parameter. ``cursor`` is the opaque value the previous
    page returned; :func:`app.security.allowlist.validate_cursor` decodes it
    (raising ``invalid_cursor`` for anything this API did not issue) and the
    page predicate is the row comparison ``(started_at, id) < (ts, id)``, which
    is exactly "everything after the row the cursor names" under the ordering
    above. ``next_cursor`` is returned only when a full page came back, so the
    last page carries ``None``.

    Each row is projected through :class:`app.schemas.audit.HostActionRead`,
    the only read contract: it exposes ``args_summary`` and ``args_digest`` and
    has no field that could carry the raw arguments.
    """
    page_size = _bounded_limit(limit)
    # Outer joins: ``hosts`` and ``users`` are both reachable from every row
    # (the host by cascade, the user by SET NULL), and a row whose join found
    # nothing should still render rather than vanish from the trail.
    statement = (
        select(
            HostAction.id,
            HostAction.host_id,
            Host.name.label("host_name"),
            HostAction.user_id,
            User.email.label("user_email"),
            HostAction.action,
            HostAction.args_summary,
            HostAction.args_digest,
            HostAction.result,
            HostAction.error,
            HostAction.started_at,
            HostAction.duration_ms,
        )
        .select_from(HostAction)
        .outerjoin(Host, Host.id == HostAction.host_id)
        .outerjoin(User, User.id == HostAction.user_id)
    )
    if host_id is not None:
        statement = statement.where(HostAction.host_id == host_id)
    if user_id is not None:
        statement = statement.where(HostAction.user_id == user_id)
    if action is not None:
        statement = statement.where(HostAction.action == action)
    if start is not None:
        statement = statement.where(HostAction.started_at >= _aware(start, "start"))
    if stop is not None:
        statement = statement.where(HostAction.started_at < _aware(stop, "stop"))
    if cursor is not None:
        cursor_started_at, cursor_id = validate_cursor(cursor)
        statement = statement.where(
            tuple_(HostAction.started_at, HostAction.id) < (cursor_started_at, cursor_id)
        )
    statement = statement.order_by(HostAction.started_at.desc(), HostAction.id.desc()).limit(
        page_size
    )

    rows = (await session.execute(statement)).all()
    items = [HostActionRead.model_validate(row, from_attributes=True) for row in rows]
    next_cursor: str | None = None
    if len(rows) == page_size:
        last = rows[-1]
        next_cursor = encode_cursor(last.started_at, last.id)
    return items, next_cursor
