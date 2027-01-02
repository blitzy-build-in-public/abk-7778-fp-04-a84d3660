"""Shared schema primitives and the application's single error contract.

This module sits at the bottom of the import graph: it imports no other
``app`` module, so ``app.main``, ``app.security.allowlist`` and every service
and router can import :class:`AppError` and the identifier, timestamp and
paging types from here without closing a cycle.
"""

from __future__ import annotations

import re
import secrets
import threading
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Annotated, Any, Final

from email_validator import EmailNotValidError, validate_email
from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    TypeAdapter,
    ValidationError,
)

__all__ = [
    "ULID",
    "AppError",
    "AppErrorResponse",
    "ErrorCode",
    "ErrorDetail",
    "ErrorEnvelope",
    "HealthComponent",
    "PageMeta",
    "Paginated",
    "UtcDatetime",
    "new_ulid",
    "validate_email_address",
    "validated_host_id",
    "validated_stored_text",
    "validated_text",
]


class ErrorCode(StrEnum):
    """The closed set of machine-readable codes for API failures.

    No other module defines its own error codes: routers and services raise or
    return these members, and clients switch on their string spellings. The
    members fall into four groups.

    Authentication and authorisation: ``unauthorized`` (no valid credentials,
    ticket or session) and ``forbidden`` (authenticated, but the role does not
    allow this action).

    Request validity: ``not_found``, ``validation_error``, ``rate_limited``,
    ``conflict`` (collides with existing state), ``invalid_range`` (a window
    that is inverted, empty or outside what the store can answer),
    ``invalid_host_id`` and ``invalid_cursor`` (paging input that cannot be
    decoded).

    Availability of a store or a host-side surface: ``storage_unavailable``
    (PostgreSQL or InfluxDB unreachable), ``agent_offline`` (no control
    channel to the host), ``agent_error`` (the agent refused or failed the
    operation), ``runtime_unavailable`` (the container runtime is unusable)
    and ``systemd_unavailable`` (the host has no systemd for this action).

    Invariant failure: ``internal_error``, a fault that is neither the
    caller's mistake nor a known condition.
    """

    # Authentication and authorisation.
    unauthorized = "unauthorized"
    forbidden = "forbidden"

    # Request validity.
    not_found = "not_found"
    validation_error = "validation_error"
    rate_limited = "rate_limited"
    conflict = "conflict"
    invalid_range = "invalid_range"
    invalid_host_id = "invalid_host_id"
    invalid_cursor = "invalid_cursor"

    # Availability of a store or a host-side surface.
    storage_unavailable = "storage_unavailable"
    agent_offline = "agent_offline"
    agent_error = "agent_error"
    runtime_unavailable = "runtime_unavailable"
    systemd_unavailable = "systemd_unavailable"

    # Invariant failure.
    internal_error = "internal_error"


class ErrorDetail(BaseModel):
    """One error, as carried inside :class:`ErrorEnvelope`.

    ``message`` is written for a human operator and must never contain a
    credential, a URL with embedded credentials or an access token; the
    redaction filter is the backstop, not the licence to try.
    """

    model_config = ConfigDict(extra="forbid")

    code: ErrorCode
    message: str
    details: dict[str, Any] = Field(default_factory=dict)


class ErrorEnvelope(BaseModel):
    """The uniform error body: ``{"error": {"code", "message", "details"}}``.

    Every failing response carries exactly this shape, with ``details`` always
    present as an object so a client can read it without a null check.
    """

    model_config = ConfigDict(extra="forbid")

    error: ErrorDetail

    @classmethod
    def from_app_error(cls, exc: AppError) -> ErrorEnvelope:
        """Render an :class:`AppError` as the wire envelope.

        ``app.main`` has a single exception handler that calls this, so the
        wire shape of every error response is decided in one place.
        """
        return cls(
            error=ErrorDetail(
                code=exc.code,
                message=exc.message,
                details=dict(exc.details),
            )
        )


@dataclass(frozen=True, slots=True)
class AppErrorResponse:
    """One rendered HTTP error response: its status, its JSON body and its headers.

    The carrier :meth:`AppError.http_response` returns and the single ``AppError``
    exception handler in ``app.main`` turns into a ``JSONResponse``. It exists
    because a failing response has two halves a pydantic body model cannot hold
    together: the JSON body is exactly :class:`ErrorEnvelope` —
    ``{"error": {"code", "message", "details"}}`` — so the body must never grow a
    member for a header, while a header such as ``Retry-After`` is not part of the
    body at all. ``fastapi`` and ``starlette`` set headers on the response, and this
    module sits below them in the import graph, so the response is described here as
    plain data and the handler converts it.
    """

    status_code: int
    body: dict[str, Any]
    headers: dict[str, str]


class AppError(Exception):
    """The single exception type services and routers raise for a failure.

    Every service raises this rather than ``fastapi.HTTPException``: the
    message, the machine-readable :class:`ErrorCode` and the details are set
    where the failure is understood, and ``app.main``'s one handler turns the
    exception into :meth:`envelope` at :attr:`status_code`. Raising
    ``HTTPException`` anywhere else would bypass both the uniform error shape
    and the audit and logging the handler performs.

    ``status_code`` is a plain ``int`` rather than an ``http.HTTPStatus``
    because WebSocket handshakes read it to choose a close code — ``4401`` for
    an unauthorised ticket, ``4403`` for a ticket minted for another user or
    resource — and those codes lie outside the HTTP range.

    ``details`` is always a fresh dict, so a caller's mapping cannot be
    mutated by, or leak between, raised errors.
    """

    code: ErrorCode
    message: str
    status_code: int
    details: dict[str, Any]

    def __init__(
        self,
        code: ErrorCode,
        message: str,
        status_code: int = 400,
        details: dict[str, Any] | None = None,
    ) -> None:
        if not message.strip():
            raise ValueError("AppError requires a non-empty human-readable message")
        self.code = code
        self.message = message
        self.status_code = status_code
        self.details = dict(details) if details is not None else {}
        super().__init__(message)

    def envelope(self) -> ErrorEnvelope:
        """Render this failure as the uniform JSON error envelope."""
        return ErrorEnvelope.from_app_error(self)

    def http_response(self) -> AppErrorResponse:
        """Render this failure as the HTTP response ``app.main``'s handler sends.

        The body is :meth:`envelope` serialised in JSON mode, so the wire body is
        always exactly ``{"error": {"code", "message", "details"}}`` and nothing has
        to be added to the envelope to carry a header.

        ``Retry-After`` is set from ``details["retry_after"]`` when that detail is a
        whole number of seconds: :mod:`app.security.ratelimit` puts the wait in whole
        seconds there and raises ``rate_limited`` at 429, and plan 0.7.3 (``docs/api.md``,
        ``app.api.deps``, ``app.api.routes_auth``) promises that wait on the wire as the
        ``Retry-After`` header. A header is not part of the JSON body, so the detail
        stays in the body for a client that reads it there.

        Only a non-negative ``int`` that is not a ``bool`` becomes a header. Any other
        value — a string, a float, ``True``, a negative number — is left out of the
        headers rather than rendered into a malformed ``Retry-After``, and the detail
        still rides in the body as given.
        """
        headers: dict[str, str] = {}
        retry_after = self.details.get("retry_after")
        if isinstance(retry_after, int) and not isinstance(retry_after, bool) and retry_after >= 0:
            headers["Retry-After"] = str(retry_after)
        return AppErrorResponse(
            status_code=self.status_code,
            body=self.envelope().model_dump(mode="json"),
            headers=headers,
        )


_CROCKFORD_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
_BITS_PER_CHAR = 5
_CHAR_MASK = 0x1F
_TIMESTAMP_CHARS = 10
_RANDOM_CHARS = 16
_RANDOM_BITS = 80
_RANDOM_BYTES = _RANDOM_BITS // 8
_MAX_RANDOM = (1 << _RANDOM_BITS) - 1
_MAX_TIMESTAMP_MS = (1 << 48) - 1
_ULID_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

# Monotonicity state. A ULID is only a creation-order key if two identifiers
# minted in the same millisecond still differ and still sort, and a coin-flip
# on the random half guarantees neither, so the random component is
# incremented instead of re-rolled. The lock makes that hold for callers on
# other threads, such as the seed CLI driving the service layer synchronously.
_lock = threading.Lock()
_last_ms = 0
_last_random = 0


def _milliseconds_since_epoch(moment: datetime) -> int:
    """Return whole milliseconds between the Unix epoch and an aware datetime.

    Integer arithmetic only: a float total_seconds would round the low bits
    on large timestamps and could break the strict ordering of the output.
    """
    delta = moment.astimezone(UTC) - _ULID_EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1000 + delta.microseconds // 1000


def _encode_base32(value: int, length: int) -> str:
    """Encode the low ``length * 5`` bits of ``value``, most significant first."""
    return "".join(
        _CROCKFORD_ALPHABET[(value >> shift) & _CHAR_MASK]
        for shift in range(_BITS_PER_CHAR * (length - 1), -1, -_BITS_PER_CHAR)
    )


def _seed_random() -> int:
    """Draw a fresh 80-bit random component from the OS entropy pool."""
    return int.from_bytes(secrets.token_bytes(_RANDOM_BYTES), "big")


def new_ulid(*, now: datetime | None = None) -> str:
    """Return a new ULID: 26 uppercase Crockford base32 characters.

    The value is two fixed-width fields laid end to end: the 48-bit
    millisecond timestamp of ``now`` in 10 characters, then 80 random bits in
    16 characters. Because both halves are fixed-width, the lexicographic order
    of the text is the creation order of the identifiers — the property
    ``hosts.id`` depends on when ids are sorted or range-scanned (plan 0.7.2),
    and the reason a ULID is used instead of a random UUID. The Crockford
    alphabet omits ``I``, ``L``, ``O`` and ``U`` so an identifier copied out of
    a log or read aloud is unambiguous, and its characters need no quoting in
    JSON or in any SQL dialect. The encoding is uppercase with no padding.

    Strictly increasing within the process: a call in the same millisecond as
    the previous one increments that call's random component instead of
    drawing a new one, and an exhausted 80-bit space advances the timestamp by
    one millisecond. Calls inside the same millisecond therefore always sort in
    creation order, including after a backwards clock step, which the random
    half alone would not guarantee.

    ``now`` is keyword-only for tests and deterministic fixtures and must be
    timezone-aware; a naive value raises :class:`ValueError` rather than being
    read as local time.
    """
    moment = datetime.now(tz=UTC) if now is None else now
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ValueError("datetime must be timezone-aware (UTC)")
    ms = _milliseconds_since_epoch(moment)
    if ms < 0 or ms > _MAX_TIMESTAMP_MS:
        raise ValueError("ULID timestamp outside the 48-bit millisecond range")

    global _last_ms, _last_random
    with _lock:
        if ms <= _last_ms:
            ms = _last_ms
            random_part = _last_random + 1
            if random_part > _MAX_RANDOM:
                # The random space for this millisecond is spent; move the
                # clock on rather than repeat an identifier already handed out.
                ms += 1
                if ms > _MAX_TIMESTAMP_MS:
                    raise ValueError("ULID timestamp space exhausted")
                random_part = _seed_random()
        else:
            random_part = _seed_random()
        _last_ms = ms
        _last_random = random_part

    timestamp_text = _encode_base32(ms, _TIMESTAMP_CHARS)
    random_text = _encode_base32(random_part, _RANDOM_CHARS)
    return timestamp_text + random_text


# The canonical ULID spelling: 26 characters of the Crockford alphabet, which
# excludes I, L, O and U. Used for hosts.id and every host_id in a payload.
ULID = Annotated[str, StringConstraints(pattern=r"^[0-9A-HJKMNP-TV-Z]{26}$")]

# One adapter for the ULID pattern, shared by every caller: building it per
# request would recompile the pattern on every host-id path parameter and every
# entry of a host_ids query selection.
_ULID_ADAPTER: TypeAdapter[str] = TypeAdapter(ULID)

# The fixed message a malformed host id is refused with, whichever parameter
# carried it. It names the rule and never the rejected text.
_HOST_ID_RULE: Final[str] = "host_id must be a 26-character uppercase ULID"


def validated_host_id(value: str) -> str:
    """Return ``value`` when it can name a host, or refuse it ``422 invalid_host_id``.

    Plan 0.7.2 fixes ``hosts.id`` as a 26-character uppercase ULID, so a value
    of any other shape cannot name a host: it is refused with ``422`` and the
    ``invalid_host_id`` code rather than looked up and answered as
    ``not_found``. One malformed identifier therefore has one validation
    semantic wherever it arrives — a host-id path parameter and an entry of the
    ``host_ids`` query selection both call this gate — while a well-formed ULID
    that names no row stays ``404 not_found``, because shape and existence are
    different claims.

    The message is fixed text and the rejected value is never echoed in
    ``details``: the refused string is caller-supplied, and a refusal is not a
    place to reflect it back. This is the one gate every host-id path parameter
    calls before any lookup, so no router can compare a column against a value
    the database would reject.
    """
    try:
        return _ULID_ADAPTER.validate_python(value)
    except ValidationError as error:
        raise AppError(
            code=ErrorCode.invalid_host_id,
            message=_HOST_ID_RULE,
            status_code=422,
        ) from error


# The characters a stored ``text`` value may not carry: NUL (``\x00``), which PostgreSQL
# refuses outright — the driver fails the statement with ``invalid byte sequence for
# encoding "UTF8": 0x00``; the surrogate code points (``\ud800``-``\udfff``), which are
# not Unicode scalar values at all, so no UTF-8 encoding can carry them either; and DEL
# (``\x7f``), which the stored-log contract excludes beside them — the agent's tailer
# replaces it with U+FFFD before shipping. A NUL or a lone surrogate that reaches the
# driver comes back as an unhandled ``500`` instead of being refused at the boundary as
# the caller's own ``422``. This is the byte set a shipped log line is held to
# (:class:`app.schemas.agent.AgentLogLine`), and the one the agent's tailer matches when
# it replaces a refused byte with U+FFFD (``agent/internal/tailer/tailer.go``): NUL, DEL
# and invalid UTF-8 are replaced or refused, while a tab and an ANSI escape pass
# verbatim. A plain space (``0x20``), ordinary unicode and astral characters such as
# emoji pass.
_STORED_TEXT_FORBIDDEN_RE: Final[re.Pattern[str]] = re.compile(r"[\x00\x7f\ud800-\udfff]")

# The characters a single-line stored value may not carry: the three no ``text``
# column can hold, plus the rest of the C0 controls other than TAB (``\x09``) and ESC
# (``\x1b``). Such a value is stored verbatim and rendered back to the dashboard as one
# line, where a newline or a carriage return rewrites what whoever reads it next sees,
# and the remaining C0 controls are not text any of the single-line fields that gate on
# this rule carry. TAB and ESC pass here as they do for a stored log line: one byte set
# decides what a ``text`` column can hold, and a log line is the looser of the two.
_FORBIDDEN_TEXT_RE: Final[re.Pattern[str]] = re.compile(
    r"[\x00-\x08\x0a-\x1a\x1c-\x1f\x7f\ud800-\udfff]"
)


def validated_stored_text(value: str, rule: str) -> str:
    """Return ``value`` when a ``text`` column can hold it verbatim, else raise ``ValueError``.

    The definition of the text a UTF-8 ``text`` column can hold: a value carrying NUL,
    DEL or a lone surrogate is refused — PostgreSQL refuses a NUL byte outright, no
    UTF-8 encoding can carry a lone surrogate, and DEL is excluded by the stored-log
    contract the agent's tailer applies — so a value the store cannot take answers the
    caller's ``422`` instead of failing the statement as a ``500``. Every other
    character is stored verbatim, so a tab, an ANSI escape, a newline or a BEL pass:
    this is the byte set a shipped log line is held to, matching what the agent's
    tailer replaces or passes.
    ``rule`` is the caller's own rule text — a module constant that names the field and
    never interpolates the rejected value, which can itself carry a secret-shaped
    string and reaches both the response body and the log. Raising :class:`ValueError`
    from a pydantic field validator is what turns the refusal into this API's ``422
    validation_error`` envelope naming that field instead of a ``500 internal_error``.
    """
    if _STORED_TEXT_FORBIDDEN_RE.search(value):
        raise ValueError(rule)
    return value


def validated_text(value: str, rule: str) -> str:
    """Return ``value`` when it is single-line text a column can hold, else raise ``ValueError``.

    The rule for a name, label, path or version stored verbatim and rendered back to the
    dashboard as one line: :func:`validated_stored_text`'s refusals (NUL, DEL and the
    surrogates) plus the C0 controls a single-line value must not carry — a newline, a
    carriage return or a BEL rewrites what whoever reads it next sees. TAB and ESC pass,
    as they do for a stored log line. ``rule`` is the caller's own rule text — a module
    constant that names the field and never interpolates the rejected value, which can
    itself carry a secret-shaped string and reaches both the response body and the log.
    Raising :class:`ValueError` from a pydantic field validator is what turns the refusal
    into this API's ``422 validation_error`` envelope naming that field instead of a
    ``500 internal_error``.
    """
    if _FORBIDDEN_TEXT_RE.search(value):
        raise ValueError(rule)
    return value


def _require_aware(value: datetime) -> datetime:
    """Reject naive datetimes and normalise aware ones to UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("datetime must be timezone-aware (UTC)")
    return value.astimezone(UTC)


# Every timestamp field in this package uses this type: a naive value from a
# client, a fixture or a future migration is rejected instead of being read as
# local time, and any offset a client sends is normalised to UTC on the way in,
# which is how values are stored and emitted (plan 0.7.2).
UtcDatetime = Annotated[datetime, AfterValidator(_require_aware)]


class PageMeta(BaseModel):
    """Cursor metadata of a paged listing.

    Like every other response model in this package the model is closed: an
    unknown key is rejected rather than dropped, so cursor metadata carrying a
    field this contract does not declare fails loudly instead of silently
    losing it.
    """

    model_config = ConfigDict(extra="forbid")

    next_cursor: str | None = None


class Paginated[T](BaseModel):
    """One shape for every paged list endpoint: a page of items and its cursor.

    ``next_cursor`` is opaque to the client and is absent when the page was
    the last one. Instantiate it parametrised, as ``Paginated[LogEntryRead]``.
    Like every other response model in this package the model is closed: an
    unknown key is rejected rather than dropped, so a page is exactly the
    ``{"items", "next_cursor"}`` body the paged listings return (plan 0.7.3)
    and a field this contract does not declare fails loudly instead of
    silently losing it.
    """

    model_config = ConfigDict(extra="forbid")

    items: list[T]
    next_cursor: str | None = None


class HealthComponent(BaseModel):
    """Reachability of one dependency, reported separately by ``/system/health``.

    ``detail`` is for an operator to act on (``"connection refused"``) and
    must never carry a DSN, a credential or a token. Like every other response
    model in this package the model is closed: an unknown key is rejected rather
    than dropped, so a component built with a field this contract does not
    declare (a DSN, a URL) fails loudly instead of silently losing it.
    """

    model_config = ConfigDict(extra="forbid")

    ok: bool
    detail: str | None = None


# ``email-validator`` refuses addresses on the names a self-hosted control plane
# uses (``.local``, ``.internal``, ``.test``, ``.arpa``) and dotless hosts such as
# ``localhost``, because nothing on the public internet can be delivered to them.
# The local stack sends mail as ``alerts@fleetview.local`` and bootstraps the
# administrator as ``admin@fleetview.local``, so an address whose only fault is
# that rule is re-checked with a synthetic label appended to the domain. Every
# syntax rule still runs; only the two deliverability rules named here are waived.
# The fragments are the pinned email-validator 2.4.0's own wording, so a future pin
# that rewords them fails loudly with the library's message instead of silently
# accepting or refusing an address.
_WAIVABLE_DOMAIN_ERRORS = ("special-use or reserved name", "should have a period")
_PROBE_DOMAIN_LABEL = "fleetview-probe"


def _email_error(detail: str, env_key: str | None) -> ValueError:
    """Build the ``ValueError`` for a rejected address in the caller's wording."""
    if env_key is None:
        return ValueError(f"not a valid email address: {detail}")
    return ValueError(f"{env_key} must be a valid email address: {detail}")


def validate_email_address(value: str, *, env_key: str | None = None) -> str:
    """Validate an email address, waiving only the reserved-domain rule.

    This is the one definition of the waiver, so the four callers can never
    drift apart: ``app.settings`` validates ``FLEETVIEW_SMTP_FROM`` and
    ``FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL`` with it at process start, and
    ``app.schemas.users`` and ``app.schemas.system`` validate the bodies that
    echo an address with it. It lives here because this module imports no other
    ``app`` module: the schemas sit below ``app.settings`` in the import graph
    and may not import it, while settings may import the schemas.

    Surrounding whitespace is trimmed before validation, as pydantic's own
    ``EmailStr`` accepts ``' admin@example.com'``; the trimmed value is returned
    verbatim, never case-normalised, so an address round-trips byte for byte.
    Validation runs with ``check_deliverability=False``, so a request body or a
    process start never blocks on a DNS lookup.

    ``env_key`` names the environment variable a settings validator is checking:
    when it is given, the raised :class:`ValueError` names that variable, which is
    what makes a malformed value fail at process start with the variable in the
    text rather than with a message an operator cannot place.
    """
    stripped = value.strip()
    try:
        validate_email(stripped, check_deliverability=False)
    except EmailNotValidError as error:
        message = str(error)
        if not any(fragment in message for fragment in _WAIVABLE_DOMAIN_ERRORS):
            raise _email_error(message, env_key) from error
    else:
        return stripped

    local_part, at_sign, domain = stripped.rpartition("@")
    if not at_sign:
        raise _email_error(repr(stripped), env_key)
    try:
        validate_email(
            f"{local_part}@{domain}.{_PROBE_DOMAIN_LABEL}",
            check_deliverability=False,
        )
    except EmailNotValidError as error:
        raise _email_error(str(error), env_key) from error
    return stripped
