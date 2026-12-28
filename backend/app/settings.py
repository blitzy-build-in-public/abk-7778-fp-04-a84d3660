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
import re
import threading
import traceback
from collections.abc import Callable, Iterable, Mapping
from typing import Annotated, Self
from urllib.parse import urlsplit

from email_validator import EmailNotValidError, validate_email
from pydantic import (
    BeforeValidator,
    Field,
    StringConstraints,
    field_validator,
    model_validator,
)
from pydantic_settings import BaseSettings, SettingsConfigDict

__all__ = [
    "RedactionFilter",
    "Settings",
    "get_settings",
    "install_log_redaction",
    "redact",
    "reset_settings_cache",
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

# email-validator refuses addresses on reserved names (``.local``, ``.internal``,
# ``.arpa``) and dotless hosts because neither can be delivered to from the
# public internet. A self-hosted control plane uses exactly those names — the
# local stack sends mail as ``alerts@fleetview.local`` — so an address whose only
# fault is that rule is re-checked with a synthetic label appended to the
# domain. Every syntax rule still runs; only the two deliverability rules named
# here are waived. They are the pinned email-validator's own wording: a future
# pin that rewords them makes such an address fail at startup with the library's
# message rather than be silently accepted.
_WAIVABLE_DOMAIN_ERRORS = (
    "special-use or reserved name",
    "should have a period",
)
_PROBE_DOMAIN_LABEL = "fleetview-probe"

# Applied in this order: the specific shapes first, the generic header last.
_SLACK_WEBHOOK_PATTERN = re.compile(r"https://hooks\.slack\.com/\S+")
_BEARER_PATTERN = re.compile(r"(?i)bearer\s+[A-Za-z0-9._\-]+")
_DSN_CREDENTIAL_PATTERN = re.compile(r"(?i)([a-z+]+://[^:/\s]+:)[^@\s]+@")
_AUTHORIZATION_HEADER_PATTERN = re.compile(
    r"(?i)(\bauthorization\b[\"']?\s*[:=]\s*[\"']?)(?:bearer\s+)?[^\s,;\"']+"
)

# Loggers whose records reach an operator, a container log or a bug report.
# The root logger name is ""; uvicorn and the client libraries install their own
# handlers, so the filter is attached to their loggers and handlers as well.
_REDACTED_LOGGER_NAMES = (
    "",
    "uvicorn",
    "uvicorn.error",
    "uvicorn.access",
    "sqlalchemy.engine",
    "influxdb_client",
    "httpx",
    "aiosmtplib",
)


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


def _require_http_url(value: str, env_key: str) -> str:
    parts = urlsplit(value)
    if parts.scheme not in {"http", "https"} or not parts.hostname:
        # The value is redacted because a URL may carry credentials in its
        # userinfo even when the product never puts them there.
        raise ValueError(
            f"{env_key} must be an absolute http:// or https:// URL, got {redact(value)!r}"
        )
    return value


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


def _validate_email_address(value: str, env_key: str) -> str:
    """Validate an address, allowing the reserved names a self-hosted relay uses."""
    try:
        # check_deliverability=False keeps validation offline: it can never
        # block process start on a DNS timeout.
        validate_email(value, check_deliverability=False)
        return value
    except EmailNotValidError as error:
        message = str(error)
        if not any(fragment in message for fragment in _WAIVABLE_DOMAIN_ERRORS):
            raise ValueError(f"{env_key} must be a valid email address: {message}") from error

    local_part, at_sign, domain = value.rpartition("@")
    if not at_sign:
        raise ValueError(f"{env_key} must be a valid email address: {value!r}")
    try:
        validate_email(
            f"{local_part}@{domain}.{_PROBE_DOMAIN_LABEL}",
            check_deliverability=False,
        )
    except EmailNotValidError as error:
        raise ValueError(f"{env_key} must be a valid email address: {error}") from error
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
        if not value.startswith(_ASYNC_POSTGRES_SCHEME):
            # The DSN is never echoed: its userinfo holds the database password.
            raise ValueError(
                "FLEETVIEW_DATABASE_URL must start with "
                f"{_ASYNC_POSTGRES_SCHEME!r}; the async engine is created from it"
            )
        return value

    @field_validator("influx_url")
    @classmethod
    def _check_influx_url(cls, value: str) -> str:
        return _require_http_url(value, "FLEETVIEW_INFLUX_URL")

    @field_validator("public_url")
    @classmethod
    def _check_public_url(cls, value: str) -> str:
        _require_http_url(value, "FLEETVIEW_PUBLIC_URL")
        # Deep links are built by appending a path, so a trailing slash here
        # would produce "//alerts/..." in every notification.
        return value.rstrip("/")

    @field_validator("smtp_from")
    @classmethod
    def _check_smtp_from(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _validate_email_address(value, "FLEETVIEW_SMTP_FROM")

    @field_validator("bootstrap_admin_email")
    @classmethod
    def _check_bootstrap_admin_email(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _validate_email_address(value, "FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL")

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
        """The allowed browser origins, with blanks and stray spaces removed."""
        return [origin.strip() for origin in self.cors_origins.split(",") if origin.strip()]

    @property
    def database_url_safe(self) -> str:
        """The DSN with its password replaced by ``***``.

        This is the only form allowed in a log line, a health message or a
        startup error: the real DSN carries the database password.
        """
        return _DSN_CREDENTIAL_PATTERN.sub(rf"\1{_REDACTED}@", self.database_url)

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
            self.smtp_password,
            self.slack_webhook_url,
        )
        return tuple(value for value in candidates if value)


# --- Log redaction -----------------------------------------------------------
# Secrets reach logs through library debug output and exception text, so the
# scrubbing happens on the record itself. Reviewer discipline is not a control:
# a driver error message or an HTTP client debug line carries the DSN or the
# bearer header verbatim.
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


def redact(value: str) -> str:
    """Return ``value`` with credentials replaced by ``***``.

    Covers the shapes this product emits — bearer tokens, Slack incoming webhook
    URLs, passwords inside a DSN, ``Authorization`` header values — and, once a
    configuration has been loaded, the literal secret values it holds.
    """
    redacted = _SLACK_WEBHOOK_PATTERN.sub(_REDACTED, value)
    redacted = _BEARER_PATTERN.sub(_REDACTED, redacted)
    redacted = _DSN_CREDENTIAL_PATTERN.sub(rf"\1{_REDACTED}@", redacted)
    redacted = _AUTHORIZATION_HEADER_PATTERN.sub(rf"\1{_REDACTED}", redacted)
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


def _render_exception(exception: BaseException | type[BaseException] | None) -> str:
    """Render a traceback for redaction; a record may carry any exc_info shape."""
    try:
        return "".join(traceback.format_exception(exception))
    except (TypeError, ValueError):
        return str(exception)


class RedactionFilter(logging.Filter):
    """Scrub credentials from a record before any handler formats it.

    Redacts the message, its arguments and the rendered traceback, so neither
    this application's formatter nor a library's can print a secret that an
    exception message or a debug line happened to carry.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        message = record.msg if isinstance(record.msg, str) else str(record.msg)
        record.msg = redact(message)
        record.args = _redact_arguments(record.args)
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
        return True


_REDACTION_FILTER = RedactionFilter()


def _attach_redaction(target: logging.Logger | logging.Handler) -> None:
    if not any(isinstance(existing, RedactionFilter) for existing in target.filters):
        target.addFilter(_REDACTION_FILTER)


def install_log_redaction() -> None:
    """Attach the redaction filter to every logger and handler this process uses.

    Called from the application lifespan and from the CLI, never at import time,
    so importing the configuration cannot reconfigure logging as a side effect.
    Idempotent: an existing filter is left alone, so calling it twice cannot
    stack filters. A filter on a logger does not see records propagated from a
    child logger, which is why the handlers carry it too.
    """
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
