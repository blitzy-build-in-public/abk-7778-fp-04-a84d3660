"""Control-plane configuration: the one place Fleetview reads its environment.

Every value the backend, the CLI and the workers use arrives through
``Settings`` below; nothing else in ``app`` reads ``os.environ``. Declaring the
whole environment contract in one typed model is what makes a missing or
malformed variable fail at process start, naming the variable, instead of
failing later in the middle of a request.

Importing this module builds nothing: no configuration is read, no store is
contacted and nothing is written until ``Settings()`` or ``get_settings()`` is
called. That keeps ``import app.main`` valid inside the image build and lets the
test suite construct a configuration without running services.
"""

from __future__ import annotations

import functools
import ipaddress
import logging
import os
import re
import threading
import traceback
from collections.abc import Callable, Iterable, Mapping
from typing import Annotated, Any, Self
from urllib.parse import urlsplit

from pydantic import (
    BeforeValidator,
    Field,
    StringConstraints,
    field_validator,
    model_validator,
)
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.schemas.common import validate_email_address

__all__ = [
    "RedactionFilter",
    "Settings",
    "database_url_from_env",
    "get_settings",
    "install_log_redaction",
    "redact",
    "reset_settings_cache",
    "validate_influx_bucket_name",
    "validate_influx_org_name",
]

# A signing key and a token pepper are the two values the whole authentication
# boundary rests on, so both carry a hard 32-character floor: shorter secrets
# are guessable, and a brute-forced JWT secret forges every role.
_MIN_SECRET_LENGTH = 32
# The bootstrap administrator is created once by the seed CLI; 12 characters is
# the floor a password typed by a human can meet without a password manager.
_BOOTSTRAP_PASSWORD_MIN_LENGTH = 12
# The async DSN scheme `app/db/session.py` creates its engine from; a sync DSN
# here would fail on the first query instead of at startup.
_ASYNC_POSTGRES_SCHEME = "postgresql+asyncpg://"
# Literal secrets shorter than this are not substituted into log text: a
# three-character value would rewrite unrelated words while protecting nothing.
_MIN_REDACTABLE_SECRET_LENGTH = 4
_REDACTED = "***"

# Applied in this order: the specific shapes first, the generic headers last.
# Any http(s) URL shaped like a webhook endpoint, whatever the host: the local
# stub (`http://slackstub:8099/webhook`), Slack itself and any relay in front of
# it. Ordinary application URLs (the public URL, the API base) carry none of
# these markers and stay readable.
#
# One expression cannot find those URLs in linear time: a pattern whose URL body
# scans forward for a marker retries the whole tail from every ``http(s)://``
# start it finds no marker after, so a caller-supplied string of repeated
# schemes costs the square of its length — measured at 381 ms for 14 KB and 24 s
# for 112 KB inside ``redact()``, which runs on every log record with the logging
# lock and the event loop thread held. The three expressions below are each
# linear on their own, and each token is examined once: the tokeniser
# isolates one maximal run of the characters a URL may hold, the scheme search
# finds the leftmost ``http(s)://`` in it, and the marker search asks once
# whether the rest of the token holds a marker. A token whose leftmost candidate
# has no marker behind it can hold none behind a later candidate either, because
# that suffix is shorter, so one failed marker search settles the whole token.
_URL_TOKEN_PATTERN = re.compile(r"[^\s\"'<>]+")
_WEBHOOK_URL_SCHEME_PATTERN = re.compile(r"(?i)\bhttps?://")
_WEBHOOK_URL_MARKER_PATTERN = re.compile(r"(?i)(?:webhook|hooks?(?:[./]|:)|slack)")
_BEARER_PATTERN = re.compile(r"(?i)bearer\s+[A-Za-z0-9._\-]+")
# The scheme run is guarded by a fixed-width lookbehind so matching stays linear.
# Without it the engine tries a match at every start position, and inside a long
# run of letters that contains no ``://`` each position makes ``[a-z+]+`` scan the
# rest of the run and backtrack looking for the literal — quadratic work on a
# string a caller can influence, which would hold the logging lock and the event
# loop thread for minutes. Only the first character of a maximal run can start a
# match that ``://`` follows, and that is where the leftmost match already
# started, so the guard changes no match and each run is scanned once.
#
# The guard alone still leaves the password search quadratic once repeated
# schemes are involved: in a token of ``http://http://...`` holding no ``@``, the
# engine retries the unbounded password class from every start position it
# passes, which measured about 10 s at 175 KB. The DSN is therefore masked by
# walking the scheme candidates left to right inside one whitespace token
# (``_mask_dsn_credential``), with the token's last ``@`` computed once so a
# candidate that no ``@`` follows is dismissed in constant time. The tokeniser is
# anchored at whitespace so each token is scanned once, however many ``://`` it
# holds.
_DSN_TOKEN_PATTERN = re.compile(r"(?<![^\s])\S*://\S*")
_DSN_SCHEME_PATTERN = re.compile(r"(?i)(?<![a-z+])[a-z+]+://")
_DSN_USERNAME_STOP_PATTERN = re.compile(r"[:/]")
# A browser socket cannot set a request header, so it presents its single-use
# ticket as ``?ticket=<value>`` in the handshake target, and uvicorn's own
# handshake log prints that target with its query string on both the accepted
# and the refused line. The ticket is a bearer credential for the sixty seconds
# it lives, so the value is masked wherever a query string reaches a log record
# while the ``ticket=`` key stays readable. The value stops at the next
# parameter, quote or whitespace, which leaves every other parameter
# (``host_id``, ``source_id``, ``tail``, ``follow``) intact.
_TICKET_PARAM_PATTERN = re.compile(r"(?i)(\bticket=)[^&\s\"'<>#]*")
# One ``Authorization`` credential parameter, quoted or bare. A Digest
# credential is a comma-separated list of these, so stopping at the first token
# would leave every parameter after it in the log line. The ``=`` stays adjacent
# because a Basic credential's base64 padding is an ``=`` too: allowing space
# around the sign would read ``"<base64>= next=field"`` as one parameter and
# swallow the field that follows the header.
_AUTHORIZATION_PARAM = r"[A-Za-z][A-Za-z0-9_-]*=(?:\\?\"[^\"]*\\?\"|'[^']*'|[^\s,;\"']+)"
# After the ``Authorization`` key comes an optional scheme token and then the
# credential. The scheme token is optional because a header may carry a bare
# credential; when a scheme is present it is consumed together with the
# credential, because replacing only the scheme word ("Basic", "Token",
# "Digest") would leave the credential itself in the log. Both a single-token
# credential (Basic, Bearer, Token) and a Digest parameter list are replaced
# whole.
_AUTHORIZATION_HEADER_PATTERN = re.compile(
    r"(?i)(\bauthorization\b[\"']?\s*[:=]\s*[\"']?)"
    r"(?:[A-Za-z][A-Za-z0-9_-]*\s+)?"
    r"(?:"
    rf"{_AUTHORIZATION_PARAM}(?:\s*,\s*{_AUTHORIZATION_PARAM})*"
    r"|[^\s,;\"']+"
    r")"
)
# A ``Cookie`` header carries the refresh token — a runtime-issued seven-day
# credential that is in no configuration, so no registered secret can match it —
# and every other cookie travels in the same header. The header name is matched
# rather than the value's shape, so the name stays readable while the value is
# replaced: a bare header value runs to the end of its line (the ``; Path=/;
# HttpOnly`` attributes included, since none of them may survive either), and a
# quoted value — the mapping member ``'cookie': 'a=b'`` a structured record
# renders — stops at its own closing quote so the fields after it stay intact.
# The quoted alternative comes first so a closed quote wins over the end-of-line
# mask, and an unclosed quote falls back to it instead of leaving the value in
# the line. ``\bcookie\b`` also matches the ``cookie`` in ``Set-Cookie`` and
# leaves the ``Set-`` prefix readable.
_COOKIE_HEADER_PATTERN = re.compile(
    r"(?i)(\bcookie\b[\"']?\s*[:=]\s*)(?:([\"'])(?:\\.|(?!\2)[^\\\r\n])*\2|[^\r\n]*)"
)

# Loggers whose records reach an operator, a container log or a bug report.
# The root logger name is ""; uvicorn and the client libraries install their own
# handlers, so the filter is attached to their loggers and handlers as well.
_REDACTED_LOGGER_NAMES = (
    "",
    "uvicorn",
    "uvicorn.error",
    "uvicorn.access",
    "uvicorn.asgi",
    "sqlalchemy.engine",
    "influxdb_client",
    "httpx",
    "aiosmtplib",
)

# Uvicorn's own loggers: the server diagnostics, the access line and the ASGI
# messages. Under ``--log-level debug`` uvicorn sets them to DEBUG, and the
# websockets protocol it drives then logs every handshake header — the ``cookie``
# header carrying the live refresh token among them — and every raw WebSocket
# frame payload, which is terminal keystrokes or stream content (plan 0.4.3,
# 0.4.5). No pattern can mask those: a frame payload has no credential shape,
# and a refresh token is a runtime-issued value rather than a configured secret.
# :func:`install_log_redaction` therefore holds these loggers at INFO or above
# whatever level the server was started with, while the application's own records
# are emitted on ``app.*`` loggers and keep the operator's chosen verbosity.
_SERVER_LOGGER_NAMES = (
    "uvicorn",
    "uvicorn.error",
    "uvicorn.access",
    "uvicorn.asgi",
)
_SERVER_LOG_LEVEL_FLOOR = logging.INFO

# Every attribute a bare ``logging.LogRecord`` carries, read off an instance
# rather than listed by hand so it cannot drift from the interpreter it runs on
# (3.12 added ``taskName``) or from the set ``app.main.JsonLogFormatter``
# treats as standard. A record member outside this set is a caller's ``extra=``
# value — or a filter's addition — which a formatter that emits each member
# under its own key prints verbatim, so it is what the redaction filter has to
# scrub. ``message`` and ``asctime`` are in the set because
# ``logging.Formatter`` sets them on the record as it renders it.
_STANDARD_RECORD_ATTRIBUTES: frozenset[str] = frozenset(
    logging.LogRecord(
        name="",
        level=logging.INFO,
        pathname="",
        lineno=0,
        msg="",
        args=(),
        exc_info=None,
    ).__dict__
) | frozenset({"message", "asctime"})


def _blank_to_none(value: object) -> object:
    """Treat an empty optional variable (``KEY=`` in an env file) as unset."""
    if isinstance(value, str):
        return value.strip() or None
    return value


def _blank_to_false(value: object) -> object:
    """Treat an empty boolean variable as its default rather than a parse error."""
    if isinstance(value, str) and not value.strip():
        return False
    return value


def _require_async_dsn(value: str) -> str:
    """Return ``value`` when it is the asyncpg DSN the engine is built from.

    Both the runtime :class:`Settings` validator and :func:`database_url_from_env`
    apply this one rule, so the application and a schema migration refuse a plain
    ``postgres://`` value with the same text. The DSN is never echoed: its userinfo
    holds the database password (plan 0.4.7).
    """
    if not value.startswith(_ASYNC_POSTGRES_SCHEME):
        raise ValueError(
            "FLEETVIEW_DATABASE_URL must start with "
            f"{_ASYNC_POSTGRES_SCHEME!r}; the async engine is created from it"
        )
    return value


def _require_http_url(value: str, env_key: str) -> str:
    parts = urlsplit(value)
    if parts.scheme not in {"http", "https"} or not parts.hostname:
        # The value is redacted because a URL may carry credentials in its
        # userinfo even when the product never puts them there.
        raise ValueError(
            f"{env_key} must be an absolute http:// or https:// URL, got {redact(value)!r}"
        )
    return value


# Never interpolated with the rejected entry: the whole point of the check is
# to stop a value the operator mistyped (possibly with credentials in it) from
# reaching a log or an error report.
_CORS_ORIGIN_ERROR = (
    "FLEETVIEW_CORS_ORIGINS must be a comma-separated list of absolute http or "
    "https origins, each naming a host and optional port and nothing else "
    "(no credentials, path, query or fragment)"
)


def _canonical_cors_origin(entry: str) -> str:
    """Return one CORS origin in the exact form a browser sends in ``Origin``.

    A browser's ``Origin`` header carries neither a trailing slash nor an
    upper-case scheme or host, and brackets an IPv6 literal, so the stored
    list is canonicalised to match it byte for byte.
    """
    parts = urlsplit(entry)
    if parts.scheme not in {"http", "https"} or not parts.hostname:
        raise ValueError(_CORS_ORIGIN_ERROR)
    if "@" in parts.netloc:
        # A browser never sends userinfo in an Origin header.
        raise ValueError(_CORS_ORIGIN_ERROR)
    if parts.path not in {"", "/"} or "?" in entry or "#" in entry:
        raise ValueError(_CORS_ORIGIN_ERROR)
    if any(char.isspace() for char in entry):
        raise ValueError(_CORS_ORIGIN_ERROR)
    try:
        port = parts.port
    except ValueError as error:
        # A non-numeric or out-of-range port never reaches a browser origin.
        raise ValueError(_CORS_ORIGIN_ERROR) from error
    host = parts.hostname
    host = f"[{host}]" if ":" in host else host
    netloc = host if port is None else f"{host}:{port}"
    return f"{parts.scheme}://{netloc}"


def _is_private_host(host: str) -> bool:
    """True when ``host`` can only name a machine inside the operator's network."""
    if not host:
        return False
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        if host == "localhost":
            return True
        # A dotless name cannot be a public FQDN: it resolves through the local
        # resolver alone, which is how a compose service name reaches its peer.
        return "." not in host
    return address.is_loopback or address.is_private


# The shape of a configured InfluxDB name — a bucket name or the organisation.
# Flux has no bind parameters, so both become text inside a double-quoted
# string literal: a bucket name in every chart query
# (``app/influx/queries.py``) and in both rollup task bodies
# (``app/influx/tasks.py``), the organisation in the ``to(org: ...)`` of both
# rollup task bodies. A quote, a backslash or whitespace in either would render
# a malformed query whose only symptom is an opaque ``storage_unavailable`` at
# chart time. The character class is the subset Flux carries unescaped and
# InfluxDB accepts (it rejects a quote in a name); it is deliberately tighter
# than InfluxDB's own acceptance, which tolerates a space, a backslash and
# names longer than 64 characters.
_INFLUX_NAME_PATTERN = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")

# The requirement both kinds of name share; each error adds the sentence saying
# where the value is interpolated. The rejected name is never interpolated into
# the message: it is operator input on its way to a log line or an error
# report, exactly as the CORS origin and URL rules are.
_INFLUX_NAME_REQUIREMENT = "must be 1 to 64 characters of letters, digits, '_', '-' or '.'"
_INFLUX_BUCKET_NAME_ERROR = (
    f"{_INFLUX_NAME_REQUIREMENT}: the bucket name is rendered into Flux queries "
    "and rollup task bodies, which have no bind parameters, so a quote, a "
    "backslash or whitespace would produce a malformed query"
)
_INFLUX_ORG_NAME_ERROR = (
    f"{_INFLUX_NAME_REQUIREMENT}: the organisation is rendered into rollup task "
    "bodies, which have no bind parameters, so a quote, a backslash or "
    "whitespace would produce a malformed task body"
)


def validate_influx_bucket_name(value: str, env_key: str) -> str:
    """Return ``value`` when Flux can carry it as a bucket name, or refuse it.

    This is the one definition of the rule, so ``app.settings`` refuses a
    malformed ``FLEETVIEW_INFLUX_BUCKET_*`` variable at process start and
    ``app.influx.queries.bucket_for`` cannot render a name read outside the
    settings object. Escaping the name in the renderers instead would only move
    a name InfluxDB cannot hold downstream, to the rollup tasks that render the
    same names into their ``from(bucket: ...)`` and ``to(bucket: ...)`` bodies.

    ``env_key`` names the variable being checked, so the raised
    :class:`ValueError` says which one an operator must correct — the shape of
    ``app.schemas.common.validate_email_address``. The rejected value is never
    echoed.
    """
    if _INFLUX_NAME_PATTERN.fullmatch(value) is None:
        raise ValueError(f"{env_key} {_INFLUX_BUCKET_NAME_ERROR}")
    return value


def validate_influx_org_name(value: str, env_key: str) -> str:
    """Return ``value`` when Flux can carry it as an organisation name, or refuse it.

    The organisation is interpolated into the same unescaped double-quoted Flux
    string literals as a bucket name — ``to(bucket: ..., org: ...)`` in both
    rollup task bodies (``app/influx/tasks.py``) — under the same character
    class, so ``app.settings`` refuses a malformed ``FLEETVIEW_INFLUX_ORG`` at
    process start and ``app.influx.tasks.TaskDefinition.render`` re-checks a
    value that never met that validator. A quote or a backslash there would
    render a malformed task body whose only symptom is a rollup bucket that
    stays empty.

    ``env_key`` names the variable being checked, so the raised
    :class:`ValueError` says which one an operator must correct — the shape of
    ``app.schemas.common.validate_email_address``. The rejected value is never
    echoed.
    """
    if _INFLUX_NAME_PATTERN.fullmatch(value) is None:
        raise ValueError(f"{env_key} {_INFLUX_ORG_NAME_ERROR}")
    return value


_RequiredStr = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
_SecretStr = Annotated[str, StringConstraints(strip_whitespace=True, min_length=_MIN_SECRET_LENGTH)]
_OptionalStr = Annotated[str | None, BeforeValidator(_blank_to_none)]
_OptionalFlag = Annotated[bool, BeforeValidator(_blank_to_false)]


class Settings(BaseSettings):
    """The process configuration, validated as a whole.

    A missing or malformed value raises a pydantic ``ValidationError`` whose
    location and message name the environment variable, so a misconfigured
    deployment fails at start with the variable's name in the text.
    """

    model_config = SettingsConfigDict(
        case_sensitive=True,
        extra="ignore",
        # Keyword construction by field name and by environment key both work;
        # tests build a configuration from fixed values, the process from env.
        validate_by_name=True,
        # No env_file on purpose: compose and ``--env-file`` put values in the
        # process environment. A library that silently read a stray .env file
        # from the working directory could change production behaviour.
        env_file=None,
        # A validation error quotes the rejected input, and the inputs here are
        # the database password, the webhook URL and the signing key: the error
        # names the variable and the rule, never the value.
        hide_input_in_errors=True,
    )

    # --- Identity and secrets ------------------------------------------------
    jwt_secret: _SecretStr = Field(validation_alias="FLEETVIEW_JWT_SECRET", repr=False)
    agent_token_pepper: _SecretStr = Field(
        validation_alias="FLEETVIEW_AGENT_TOKEN_PEPPER", repr=False
    )

    # --- Stores --------------------------------------------------------------
    # Excluded from repr as well: the DSN holds the database password, and
    # ``database_url_safe`` is the form a log line or an error message may carry.
    database_url: _RequiredStr = Field(validation_alias="FLEETVIEW_DATABASE_URL", repr=False)
    influx_url: _RequiredStr = Field(validation_alias="FLEETVIEW_INFLUX_URL")
    influx_token: _RequiredStr = Field(validation_alias="FLEETVIEW_INFLUX_TOKEN", repr=False)
    influx_org: _RequiredStr = Field(validation_alias="FLEETVIEW_INFLUX_ORG")
    influx_bucket_raw: _RequiredStr = Field(
        default="fleetview_raw", validation_alias="FLEETVIEW_INFLUX_BUCKET_RAW"
    )
    influx_bucket_5m: _RequiredStr = Field(
        default="fleetview_5m", validation_alias="FLEETVIEW_INFLUX_BUCKET_5M"
    )
    influx_bucket_1h: _RequiredStr = Field(
        default="fleetview_1h", validation_alias="FLEETVIEW_INFLUX_BUCKET_1H"
    )

    # --- Notification channels -----------------------------------------------
    smtp_host: _OptionalStr = Field(default=None, validation_alias="FLEETVIEW_SMTP_HOST")
    smtp_port: int = Field(default=1025, ge=1, le=65535, validation_alias="FLEETVIEW_SMTP_PORT")
    smtp_starttls: _OptionalFlag = Field(default=False, validation_alias="FLEETVIEW_SMTP_STARTTLS")
    smtp_username: _OptionalStr = Field(default=None, validation_alias="FLEETVIEW_SMTP_USERNAME")
    smtp_password: _OptionalStr = Field(
        default=None, validation_alias="FLEETVIEW_SMTP_PASSWORD", repr=False
    )
    smtp_from: _OptionalStr = Field(default=None, validation_alias="FLEETVIEW_SMTP_FROM")
    slack_webhook_url: _OptionalStr = Field(
        default=None, validation_alias="FLEETVIEW_SLACK_WEBHOOK_URL", repr=False
    )

    # --- Runtime -------------------------------------------------------------
    # Default 14 days of stored log lines; the ceiling keeps a mistyped value
    # from turning retention off for good.
    log_retention_days: int = Field(
        default=14, ge=1, le=3650, validation_alias="FLEETVIEW_LOG_RETENTION_DAYS"
    )
    # Default 8 hours: the hard ceiling on a terminal session's life whatever the
    # operator is doing in it (plan 0.4.3's configurable hard maximum). The bounds
    # keep a mistyped value from switching the ceiling off — a session may not
    # outlive a week — or from ending a session before an operator can type in it.
    pty_max_session_seconds: int = Field(
        default=28_800,
        ge=60,
        le=604_800,
        validation_alias="FLEETVIEW_PTY_MAX_SESSION_SECONDS",
    )
    public_url: _RequiredStr = Field(
        default="http://localhost:8000", validation_alias="FLEETVIEW_PUBLIC_URL"
    )
    cors_origins: str = Field(default="", validation_alias="FLEETVIEW_CORS_ORIGINS")

    # --- Bootstrap administrator (read by the seed CLI only) -----------------
    # The server process must not require these: they exist so `app.cli seed`
    # can create the first login, and are absent in production afterwards.
    bootstrap_admin_email: _OptionalStr = Field(
        default=None, validation_alias="FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL"
    )
    bootstrap_admin_password: _OptionalStr = Field(
        default=None,
        validation_alias="FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD",
        repr=False,
    )

    @field_validator("database_url")
    @classmethod
    def _check_database_url(cls, value: str) -> str:
        return _require_async_dsn(value)

    @field_validator("influx_url")
    @classmethod
    def _check_influx_url(cls, value: str) -> str:
        return _require_http_url(value, "FLEETVIEW_INFLUX_URL")

    # The organisation is rendered into the same unescaped Flux string literals
    # as a bucket name — ``to(bucket: ..., org: ...)`` in both rollup task
    # bodies — so it is checked here, once, and TaskDefinition.render re-checks a
    # value that never met this validator.
    @field_validator("influx_org")
    @classmethod
    def _check_influx_org(cls, value: str) -> str:
        return validate_influx_org_name(value, "FLEETVIEW_INFLUX_ORG")

    # A bucket name is not interpolated escaped anywhere: it is checked here,
    # once, so every renderer — chart queries and rollup task bodies alike —
    # receives a name Flux can carry.
    @field_validator("influx_bucket_raw")
    @classmethod
    def _check_influx_bucket_raw(cls, value: str) -> str:
        return validate_influx_bucket_name(value, "FLEETVIEW_INFLUX_BUCKET_RAW")

    @field_validator("influx_bucket_5m")
    @classmethod
    def _check_influx_bucket_5m(cls, value: str) -> str:
        return validate_influx_bucket_name(value, "FLEETVIEW_INFLUX_BUCKET_5M")

    @field_validator("influx_bucket_1h")
    @classmethod
    def _check_influx_bucket_1h(cls, value: str) -> str:
        return validate_influx_bucket_name(value, "FLEETVIEW_INFLUX_BUCKET_1H")

    @field_validator("public_url")
    @classmethod
    def _check_public_url(cls, value: str) -> str:
        _require_http_url(value, "FLEETVIEW_PUBLIC_URL")
        # Deep links are built by appending a path, so a trailing slash here
        # would produce "//alerts?alert=..." in every notification.
        return value.rstrip("/")

    @field_validator("cors_origins")
    @classmethod
    def _check_cors_origins(cls, value: str) -> str:
        # Each entry is canonicalised as it is checked, so the stored list can
        # be compared with a browser's ``Origin`` header as-is. Blank entries
        # (from "", "  " or a trailing comma) are dropped, not rejected.
        entries = [entry.strip() for entry in value.split(",") if entry.strip()]
        return ",".join(_canonical_cors_origin(entry) for entry in entries)

    @field_validator("smtp_from")
    @classmethod
    def _check_smtp_from(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return validate_email_address(value, env_key="FLEETVIEW_SMTP_FROM")

    @field_validator("bootstrap_admin_email")
    @classmethod
    def _check_bootstrap_admin_email(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return validate_email_address(value, env_key="FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL")

    @field_validator("bootstrap_admin_password")
    @classmethod
    def _check_bootstrap_admin_password(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if len(value) < _BOOTSTRAP_PASSWORD_MIN_LENGTH:
            raise ValueError(
                "FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD must be at least "
                f"{_BOOTSTRAP_PASSWORD_MIN_LENGTH} characters"
            )
        return value

    @field_validator("slack_webhook_url")
    @classmethod
    def _check_slack_webhook_url(cls, value: str | None) -> str | None:
        if value is None:
            return None
        parts = urlsplit(value)
        if parts.scheme == "https" and parts.hostname:
            return value
        # Plain http is accepted only for a loopback or private-network host —
        # the local stub listens on loopback — because the webhook URL is itself
        # the credential and must not cross the public internet in clear text.
        # The value is never echoed in the error for the same reason.
        if parts.scheme == "http" and _is_private_host(parts.hostname or ""):
            return value
        raise ValueError(
            "FLEETVIEW_SLACK_WEBHOOK_URL must be an https:// URL; plain http is "
            "accepted only for a loopback or private-network host"
        )

    @model_validator(mode="after")
    def _check_dependent_settings(self) -> Self:
        # A field_validator does not run for a field left at its default None,
        # so the rules that span two variables live here.
        if self.smtp_host is not None and self.smtp_from is None:
            raise ValueError(
                "FLEETVIEW_SMTP_FROM must be set when FLEETVIEW_SMTP_HOST is set: "
                "the email channel has no envelope sender without it"
            )
        if (self.bootstrap_admin_email is None) != (self.bootstrap_admin_password is None):
            missing = (
                "FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD"
                if self.bootstrap_admin_password is None
                else "FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL"
            )
            raise ValueError(
                f"{missing} must be set together with its pair: the seed CLI "
                "creates the bootstrap administrator from both"
            )
        return self

    def model_post_init(self, _context: object) -> None:
        """Register this configuration's secrets with the log redaction filter."""
        _register_known_secrets(self._secret_values())

    @property
    def email_channel_enabled(self) -> bool:
        """Whether the email channel can send.

        ``smtp_from`` is guaranteed by the cross-field check whenever the host is
        set, so the host alone decides — and the disabled state is reported by
        ``GET /settings/channels`` instead of being inferred by each caller.
        """
        return self.smtp_host is not None

    @property
    def slack_channel_enabled(self) -> bool:
        """Whether a Slack incoming webhook is configured."""
        return self.slack_webhook_url is not None

    @property
    def cors_origin_list(self) -> list[str]:
        """The allowed browser origins, in the canonical form the validator stored."""
        return [origin.strip() for origin in self.cors_origins.split(",") if origin.strip()]

    @property
    def database_url_safe(self) -> str:
        """The DSN with its password replaced by ``***``.

        This is the only form allowed in a log line, a health message or a
        startup error: the real DSN carries the database password.
        """
        return _redact_dsn_passwords(self.database_url)

    @property
    def influx_buckets(self) -> dict[str, str]:
        """The three bucket names by resolution, so no caller spells one out."""
        return {
            "raw": self.influx_bucket_raw,
            "5m": self.influx_bucket_5m,
            "1h": self.influx_bucket_1h,
        }

    def _secret_values(self) -> tuple[str, ...]:
        candidates: tuple[str | None, ...] = (
            self.jwt_secret,
            self.agent_token_pepper,
            self.influx_token,
            self.smtp_username,
            self.smtp_password,
            self.slack_webhook_url,
            self.bootstrap_admin_password,
        )
        return tuple(value for value in candidates if value)


# --- Log redaction -----------------------------------------------------------
# Secrets reach logs through library debug output and exception text, so the
# scrubbing happens on the record itself. Reviewer discipline is not a control:
# a driver error message or an HTTP client debug line carries the DSN or the
# bearer header verbatim. Two server-side leaks no pattern can reach are closed
# beside the patterns: uvicorn's protocol DEBUG output — handshake headers
# including the refresh-token cookie, and raw WebSocket frames — is held above
# that level by the INFO floor on uvicorn's own loggers, and the query string on
# uvicorn's access line is dropped from the record's request target because a
# percent-encoded credential in it matches no pattern.
#
# The known secret literals live in a frozen set that is replaced wholesale
# under a lock, so a filter running on another thread iterates a stable snapshot
# instead of a set being mutated beneath it.
_known_secrets: frozenset[str] = frozenset()
_known_secrets_lock = threading.Lock()


def _register_known_secrets(values: Iterable[str]) -> None:
    global _known_secrets
    usable = frozenset(value for value in values if len(value) >= _MIN_REDACTABLE_SECRET_LENGTH)
    with _known_secrets_lock:
        if not usable <= _known_secrets:
            _known_secrets = _known_secrets | usable


def _mask_webhook_url(match: re.Match[str]) -> str:
    """Return one URL-shaped token with a webhook URL in it replaced by ``***``.

    The token is one maximal run of the characters a URL may hold, and the mask
    starts at its leftmost ``http(s)://`` when the rest of the token holds a
    webhook marker — the host does not have to be a known one. Any characters
    before the scheme stay readable, so ``(https://hooks.slack.com/x`` keeps its
    opening parenthesis.
    """
    token = match.group(0)
    scheme = _WEBHOOK_URL_SCHEME_PATTERN.search(token)
    if scheme is None or _WEBHOOK_URL_MARKER_PATTERN.search(token, scheme.end()) is None:
        return token
    return f"{token[: scheme.start()]}{_REDACTED}"


def _redact_webhook_urls(value: str) -> str:
    """Return ``value`` with every webhook URL in it replaced by ``***``."""
    return _URL_TOKEN_PATTERN.sub(_mask_webhook_url, value)


def _mask_dsn_credential(match: re.Match[str]) -> str:
    """Return one whitespace token with every DSN password in it replaced by ``***``.

    A candidate credential starts at a maximal ``[A-Za-z+]`` run that ``://``
    follows; its username runs to the first ``:`` or ``/`` behind the scheme,
    which has to be a colon with at least one character before it, and its
    password runs to the first ``@`` behind that colon. Candidates are walked
    left to right, and the token's last ``@`` is taken once, so a candidate with
    no ``@`` behind its colon is dismissed without a scan.
    """
    token = match.group(0)
    last_at = token.rfind("@")
    if last_at == -1:
        return token
    parts: list[str] = []
    consumed = 0
    search_from = 0
    while True:
        scheme = _DSN_SCHEME_PATTERN.search(token, search_from)
        if scheme is None:
            break
        start, after_scheme = scheme.start(), scheme.end()
        stop = _DSN_USERNAME_STOP_PATTERN.search(token, after_scheme)
        if stop is None or stop.group(0) != ":" or stop.start() == after_scheme:
            search_from = start + 1
            continue
        colon = stop.start()
        if last_at <= colon + 1 or token[colon + 1] == "@":
            search_from = start + 1
            continue
        at = token.find("@", colon + 1)
        parts.append(token[consumed : colon + 1])
        parts.append(f"{_REDACTED}@")
        consumed = at + 1
        search_from = at + 1
    if not parts:
        return token
    parts.append(token[consumed:])
    return "".join(parts)


def _redact_dsn_passwords(value: str) -> str:
    """Return ``value`` with every DSN password in it replaced by ``***``."""
    if "://" not in value or "@" not in value:
        return value
    return _DSN_TOKEN_PATTERN.sub(_mask_dsn_credential, value)


def _mask_cookie_header(match: re.Match[str]) -> str:
    """Return one ``Cookie`` header match with its value replaced by ``***``.

    A quoted value — the mapping member ``'cookie': 'a=b'`` a structured record
    renders — keeps its quotes so the surrounding text stays readable and the
    fields after it survive; a bare header value runs to the end of its line and
    is replaced whole.
    """
    prefix = match.group(1)
    quote = match.group(2)
    if quote:
        return f"{prefix}{quote}{_REDACTED}{quote}"
    return f"{prefix}{_REDACTED}"


def redact(value: str) -> str:
    """Return ``value`` with credentials replaced by ``***``.

    Covers the shapes this product emits — bearer tokens, webhook URLs on any
    host, passwords inside a DSN, a browser socket's ``ticket`` query parameter,
    ``Authorization`` header values of any scheme, ``Cookie`` and ``Set-Cookie``
    header values — and, once a configuration has been loaded, the literal secret
    values it holds.
    """
    redacted = _redact_webhook_urls(value)
    redacted = _BEARER_PATTERN.sub(_REDACTED, redacted)
    redacted = _redact_dsn_passwords(redacted)
    redacted = _TICKET_PARAM_PATTERN.sub(rf"\1{_REDACTED}", redacted)
    redacted = _AUTHORIZATION_HEADER_PATTERN.sub(rf"\1{_REDACTED}", redacted)
    redacted = _COOKIE_HEADER_PATTERN.sub(_mask_cookie_header, redacted)
    for secret in _known_secrets:
        if secret in redacted:
            redacted = redacted.replace(secret, _REDACTED)
    return redacted


def _redact_arguments(
    args: tuple[object, ...] | Mapping[str, object] | None,
) -> tuple[object, ...] | Mapping[str, object] | None:
    """Redact the string entries of a log record's arguments, keeping their types."""
    if isinstance(args, Mapping):
        return {
            key: redact(argument) if isinstance(argument, str) else argument
            for key, argument in args.items()
        }
    if isinstance(args, tuple):
        return tuple(
            redact(argument) if isinstance(argument, str) else argument for argument in args
        )
    return args


def _redact_structured_value(value: object, ancestors: frozenset[int] = frozenset()) -> object:
    """Redact every string inside one structured record member, keeping its shape.

    A record's ``extra=`` members reach a formatter as whatever objects the
    caller passed, and a formatter that prints them under their own keys — as
    :class:`app.main.JsonLogFormatter` does — emits them beside the message. Text
    is redacted; a container is rebuilt member by member so a mapping stays a
    mapping and a sequence a sequence; and a value that is not text (an id, a
    count, a latency, ``None``) is returned untouched so its type survives.
    ``ancestors`` holds the ids of the containers enclosing ``value``, so a
    structure that contains itself stops recursing instead of overflowing the
    stack, while a container referenced from two keys is still redacted under
    each of them.
    """
    if isinstance(value, str):
        # The same object when nothing changed, so a str subclass keeps its type.
        redacted = redact(value)
        return value if redacted == value else redacted
    if isinstance(value, (Mapping, list, tuple, set, frozenset)):
        if id(value) in ancestors:
            return value
        nested = ancestors | {id(value)}
        if isinstance(value, Mapping):
            return {key: _redact_structured_value(item, nested) for key, item in value.items()}
        if isinstance(value, list):
            return [_redact_structured_value(item, nested) for item in value]
        if isinstance(value, tuple):
            return tuple(_redact_structured_value(item, nested) for item in value)
        if isinstance(value, frozenset):
            return frozenset(_redact_structured_value(item, nested) for item in value)
        return {_redact_structured_value(item, nested) for item in value}
    return value


def _render_exception(exception: BaseException | type[BaseException] | None) -> str:
    """Render a traceback for redaction; a record may carry any exc_info shape."""
    try:
        return "".join(traceback.format_exception(exception))
    except (TypeError, ValueError):
        return str(exception)


def _format_matches(template: str, args: object, expected: str) -> bool:
    """True when ``template`` formats with ``args`` to exactly ``expected``."""
    try:
        rendered = template % args if args else template
    except (TypeError, ValueError, KeyError):
        return False
    return rendered == expected


def _scrub_record(record: logging.LogRecord) -> logging.LogRecord:
    """Redact a record in place and return it.

    The message, its arguments, the rendered traceback, the stack text and the
    record's structured members — the ``extra=`` attributes a formatter such as
    :class:`app.main.JsonLogFormatter` prints under their own keys — are every
    field a formatter prints, so scrubbing them covers this application's
    formatter and any library's. One implementation serves the record factory,
    the member mapping the factory leaves on the record and
    :class:`RedactionFilter`: the factory scrubs what the record already carries
    when it is built, the mapping scrubs each ``extra=`` member
    ``logging.Logger.makeRecord`` attaches only after the factory has returned,
    and the filter scrubs a record that reached a covered handler without passing
    through the factory at all.
    """
    # Compose the message before scrubbing it: scrubbing the template alone
    # would rewrite a placeholder sitting right after a key word (``"%s"`` after
    # ``"Authorization: "``), and a credential split across the template and its
    # arguments is only recognisable once they are joined. Composing first lets
    # the patterns see the credential where the caller assembled it.
    try:
        composed = record.getMessage()
    except Exception:
        # A record that cannot be formatted still has its template and arguments
        # scrubbed, so neither a formatter nor logging's own error report prints
        # a secret verbatim.
        record.msg = redact(str(record.msg))
        record.args = _redact_arguments(record.args)
    else:
        scrubbed = redact(composed)
        template = redact(str(record.msg))
        args = _redact_arguments(record.args)
        if _format_matches(template, args, scrubbed):
            # The scrubbed template still formats to the scrubbed text, so the
            # record keeps its arguments and every formatter keeps working: one
            # that reads ``record.args`` — uvicorn's ``AccessFormatter`` unpacks
            # the five access fields out of it — formats the record, and one
            # that formats the message prints the scrubbed text.
            record.msg = template
            record.args = args
        else:
            # The template itself carried a credential, so the arguments can no
            # longer be formatted into it. The scrubbed text becomes the whole
            # message and the argument tuple is emptied, which leaves
            # ``getMessage()`` returning that text unchanged.
            record.msg = scrubbed
            record.args = ()
    exc_info = record.exc_info
    if exc_info is not None and exc_info is not False and not record.exc_text:
        # Setting exc_text here means the formatter prints this redacted
        # rendering instead of calling formatException itself.
        exception = exc_info[1] if isinstance(exc_info, tuple) else exc_info
        record.exc_text = redact(_render_exception(exception))
    elif record.exc_text:
        record.exc_text = redact(record.exc_text)
    if record.stack_info:
        record.stack_info = redact(record.stack_info)
    # A member that is not one of the record's standard attributes came from the
    # caller's ``extra=`` (or a filter), and a formatter such as
    # ``app.main.JsonLogFormatter`` prints each one under its own key rather than
    # inside the message. Scrubbing them here, once, for every formatter —
    # instead of at each call site — is what keeps a credential out of the whole
    # log line and not just its message, without relying on reviewer discipline.
    for key, value in list(record.__dict__.items()):
        if key not in _STANDARD_RECORD_ATTRIBUTES:
            record.__dict__[key] = _redact_structured_value(value)
    return record


class _ScrubbingRecordMembers(dict[str, Any]):
    """A record's member mapping that scrubs each member assigned to it.

    ``logging.Logger.makeRecord`` attaches a caller's ``extra=`` members to the
    record only after the record factory has returned, through
    ``record.__dict__[key] = value``, so a factory that only scrubbed the record
    it built would leave them to whichever handler happened to carry a
    :class:`RedactionFilter`. The factory therefore hands the record back with
    its members held in this mapping: every non-standard member written into the
    mapping afterwards — one at a time or in bulk — is redacted by
    :func:`_redact_structured_value` on the way in, so a handler attached later
    to any logger — including one outside ``_REDACTED_LOGGER_NAMES`` with
    ``propagate=False`` — receives an already-redacted record and needs no filter
    of its own.

    ``logging.makeLogRecord`` fills a record's members in bulk through
    ``record.__dict__.update``, which in CPython does not go through
    :meth:`__setitem__`, so :meth:`update` is overridden to route each member
    through it as well. A record's standard attributes pass through untouched:
    :func:`_scrub_record` has already scrubbed them in the shape each of them
    needs — ``msg`` and ``args`` separately, ``exc_text`` and ``stack_info`` as
    rendered text — and ``message`` and ``asctime`` are what
    :class:`logging.Formatter` writes as it renders. Scrubbing is idempotent, so
    :class:`RedactionFilter` running :func:`_scrub_record` over such a record
    again leaves it as it was.
    """

    def __setitem__(self, key: str, value: Any) -> None:
        if key not in _STANDARD_RECORD_ATTRIBUTES:
            value = _redact_structured_value(value)
        super().__setitem__(key, value)

    def update(self, *args: Any, **kwargs: Any) -> None:
        if len(args) > 1:
            raise TypeError(f"update expected at most 1 argument, got {len(args)}")
        for entries in args:
            for key, value in dict(entries).items():
                self[key] = value
        for key, value in kwargs.items():
            self[key] = value


class RedactionFilter(logging.Filter):
    """Scrub credentials from a record before any handler formats it.

    Redacts the message, its arguments, the rendered traceback, the stack text
    and the record's structured members — the ``extra=`` values a JSON formatter
    prints under their own keys — so neither this application's formatter nor a
    library's can print a secret that an exception message, a debug line or a
    structured field happened to carry.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        _scrub_record(record)
        return True


_REDACTION_FILTER = RedactionFilter()

# The redacting factory chains to whichever factory it replaced, so a record
# keeps any shape an earlier installer gave it. Each install builds its own
# factory around the one it found, and that factory holds the delegate in its
# closure instead of reading a shared variable: a factory created now can only
# call a factory that already existed, so the chain always ends at the
# interpreter's own factory. A shared delegate would instead let a call made
# after another caller wrapped the installed redacting factory point the
# delegate at that wrapper, which calls the redacting factory again — a ring
# that raises RecursionError on the next record. The lock serialises concurrent
# installs.
_record_factory_lock = threading.Lock()
_installed_record_factory: Callable[..., logging.LogRecord] | None = None
# The factory the installed redacting factory delegates to, recorded for
# introspection: the test suite snapshots and restores it beside the installed
# factory because the two describe one piece of installed state.
_record_factory_delegate: Callable[..., logging.LogRecord] = logging.LogRecord


def _build_redacting_record_factory(
    delegate: Callable[..., logging.LogRecord],
) -> Callable[..., logging.LogRecord]:
    """Return a factory that creates the record ``delegate`` would, scrubbed as it is built.

    The record is scrubbed once here and then handed back holding its members in
    :class:`_ScrubbingRecordMembers`, which scrubs the ``extra=`` members
    ``logging.Logger.makeRecord`` assigns after this factory has returned. That
    is what makes the redaction hold for a handler attached later to a logger
    the install's filters never reached.
    """

    def _redacting_record_factory(*args: Any, **kwargs: Any) -> logging.LogRecord:
        record = _scrub_record(delegate(*args, **kwargs))
        record.__dict__ = _ScrubbingRecordMembers(record.__dict__)
        return record

    return _redacting_record_factory


class _AccessQueryStripFilter(logging.Filter):
    """Drop the query string from a uvicorn access record's request target.

    uvicorn's access record carries its five fields in ``record.args`` — client,
    method, request target, HTTP version, status code — and
    ``uvicorn.logging.AccessFormatter`` unpacks them to build the request line.
    The target arrives as the path with the full query string appended, where a
    percent-encoded credential shape (``Bearer+...``, ``https%3A%2F%2F...``)
    defeats every pattern :func:`redact` applies; the application's own JSON
    access record already logs the route without a query string, so this filter
    gives the server's plain-text line the same content. A record whose arguments
    are not that five-tuple — a handshake line, an application record — passes
    through unchanged.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        args = record.args
        if isinstance(args, tuple) and len(args) == 5:
            target = args[2]
            if isinstance(target, str) and "?" in target:
                path = target.partition("?")[0]
                record.args = (*args[:2], path, *args[3:])
        return True


_ACCESS_QUERY_STRIP_FILTER = _AccessQueryStripFilter()


def _attach_redaction(target: logging.Logger | logging.Handler) -> None:
    if not any(isinstance(existing, RedactionFilter) for existing in target.filters):
        target.addFilter(_REDACTION_FILTER)


def _attach_access_query_strip(target: logging.Logger | logging.Handler) -> None:
    """Attach the access-query strip filter once, beside the pattern filters."""
    if not any(isinstance(existing, _AccessQueryStripFilter) for existing in target.filters):
        target.addFilter(_ACCESS_QUERY_STRIP_FILTER)


def install_log_redaction() -> None:
    """Make every log record this process creates from now on carry no credential.

    The primary control is a log-record factory registered with
    ``logging.setLogRecordFactory``: each record is scrubbed as it is built and
    is handed back holding its members in a mapping that scrubs every
    non-standard member assigned to it afterwards.
    ``logging.Logger.makeRecord`` attaches a caller's ``extra=`` members to the
    record only after the factory has returned, so that mapping is what covers
    them. Coverage therefore does not depend on the caller's logging
    configuration — an application logger such as ``app.services.ingest`` is
    covered whether or not a root handler exists (uvicorn installs none), and a
    handler attached later to any logger, including one outside
    ``_REDACTED_LOGGER_NAMES`` with ``propagate=False``, receives an
    already-redacted record whose ``extra=`` members carry no credential.
    :class:`RedactionFilter` is also attached to the root logger, the loggers in
    ``_REDACTED_LOGGER_NAMES`` and the handlers they hold at call time, which
    covers records built directly with ``logging.LogRecord`` (bypassing the
    factory) or created before this call. No root handler is added, so a later
    ``logging.basicConfig()`` still configures one.

    Two leaks no pattern can mask are closed beside the patterns. The loggers in
    ``_SERVER_LOGGER_NAMES`` — uvicorn's own — are held at an INFO floor: under
    ``--log-level debug`` uvicorn sets them to DEBUG, and the websockets protocol
    it drives then logs every handshake header (the ``cookie`` header carrying the
    live refresh token among them) and every raw WebSocket frame payload, which
    is terminal keystrokes or stream content (plan 0.4.3, 0.4.5). A logger
    already at or above INFO is left exactly as the server or an operator set
    it, the root logger and every ``app.*`` logger keep the verbosity the
    operator chose, and a second call changes no level. And the query string on
    uvicorn's access line is removed rather than masked:
    :class:`_AccessQueryStripFilter` is attached to the ``uvicorn.access`` logger
    and the handlers it holds at call time, so the access record's request target
    reaches the formatter as its path alone and a percent-encoded credential in
    an operator query can never be logged. The access log itself stays enabled.

    Call it from the application lifespan and from the CLI, never at import time,
    so importing the configuration cannot reconfigure logging as a side effect.
    Idempotent: while the factory this call installed is still the installed one,
    a second call neither wraps it again nor stacks a filter, and a level already
    at the floor is left alone. When another caller replaced or wrapped the
    factory in between, one redacting factory is built around the replacement;
    because each factory calls the delegate it was built with, the chain ends at
    the interpreter's factory and a wrapper around an earlier redacting factory
    cannot make the chain call itself.
    """
    global _installed_record_factory, _record_factory_delegate
    with _record_factory_lock:
        installed = logging.getLogRecordFactory()
        if installed is not _installed_record_factory:
            _record_factory_delegate = installed
            _installed_record_factory = _build_redacting_record_factory(installed)
            logging.setLogRecordFactory(_installed_record_factory)
    for name in _SERVER_LOGGER_NAMES:
        logger = logging.getLogger(name)
        # ``logger.level`` is what this logger alone is set to, NOTSET (0) included:
        # a level below INFO — DEBUG or unset — is raised to the floor, and a level
        # an operator raised above it is left untouched.
        if logger.level < _SERVER_LOG_LEVEL_FLOOR:
            logger.setLevel(_SERVER_LOG_LEVEL_FLOOR)
    access_logger = logging.getLogger("uvicorn.access")
    _attach_access_query_strip(access_logger)
    for handler in access_logger.handlers:
        _attach_access_query_strip(handler)
    for name in _REDACTED_LOGGER_NAMES:
        logger = logging.getLogger(name)
        _attach_redaction(logger)
        for handler in logger.handlers:
            _attach_redaction(handler)


# BaseSettings fills every field from the environment, which no type checker can
# see: calling the class directly is reported as missing the required keyword
# arguments unless the checker has a plugin that understands BaseSettings. This
# reference keeps the call site independent of that.
_build_settings: Callable[..., Settings] = Settings


@functools.lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the process configuration, built from the environment once."""
    return _build_settings()


def reset_settings_cache() -> None:
    """Forget the cached configuration so the next call re-reads the environment."""
    get_settings.cache_clear()


def database_url_from_env() -> str:
    """Return the PostgreSQL DSN a schema migration needs, from the environment alone.

    ``alembic/env.py`` runs here instead of building the whole :class:`Settings`,
    because a migration reads nothing but the database URL: a whole-object load
    would demand the JWT secret, the agent-token pepper and the InfluxDB
    coordinates a migration never opens, so a one-off ``alembic upgrade head``
    against a restored database could not run with only the DSN in its
    environment. The rule is the same one :class:`Settings` applies
    (:func:`_require_async_dsn`), and both messages name the variable in one
    line without echoing the value, whose userinfo holds the database password
    (plan 0.4.7).
    """
    value = os.environ.get("FLEETVIEW_DATABASE_URL", "").strip()
    if not value:
        raise ValueError("FLEETVIEW_DATABASE_URL is not set")
    return _require_async_dsn(value)
