"""Unit tests for the control-plane configuration contract in ``app.settings``.

Plan 0.4.7 makes ``Settings`` the single source of every runtime key: the place that names
a missing or malformed variable at process start instead of failing at first use, the
source of the two channel-enabled flags ``GET /settings/channels`` publishes, the owner of
``database_url_safe`` and of the redaction helpers that keep credentials out of log text.

These cases are that table's executable form: a complete environment yields every declared
value, each malformed variable is refused with its ``FLEETVIEW_*`` name in the message,
the channel flags report exactly one sendable condition each, the DSN password is masked
without losing the rest of the DSN, and ``redact``/``RedactionFilter`` strip a bearer token
and a webhook URL while leaving the surrounding text readable.

No store and no socket is opened: plan 0.10.1 puts the unit folder's run on a host with no
PostgreSQL, InfluxDB, SMTP relay, Slack receiver or Docker daemon.
"""

from __future__ import annotations

import io
import logging
from collections.abc import Callable

import pytest
from pydantic import ValidationError

from app.settings import (
    RedactionFilter,
    Settings,
    get_settings,
    install_log_redaction,
    redact,
    reset_settings_cache,
)

# The shape ``tests/conftest.py``'s ``settings_factory`` fixture has: named overrides in,
# a built configuration out, an invalid one raising.
_SettingsFactory = Callable[..., Settings]

# Every credential-shaped value below is assembled from parts at run time and reads as a
# test value ("test-…not-a-real"), so no literal in this file could be mistaken for a
# working credential, a live webhook or a signed token.
_JWT_SECRET = "test-config" + "-jwt-secret" + "-not-a-real-key"
_AGENT_TOKEN_PEPPER = "test-config" + "-pepper" + "-not-a-real-key"
_INFLUX_TOKEN = "test-config" + "-influx-token" + "-not-a-real"
_SMTP_USERNAME = "test-config" + "-smtp-user" + "-not-a-real"
_SMTP_PASSWORD = "test-config" + "-smtp-pass" + "-not-a-real"
_BOOTSTRAP_PASSWORD = "test-config" + "-bootstrap" + "-not-a-real"
_BEARER_TOKEN = "test-config" + "-bearer-token" + "-not-a-real"
_SLACK_WEBHOOK = "https://hooks.example.test/services/" + "TEST-NOT-A-REAL-WEBHOOK"
_BEARER_HEADER = "Authorization: Bearer " + _BEARER_TOKEN

# A webhook on a public host over plain http: the URL is itself the credential, so plan
# 0.4.7 refuses it. The local stub reaches only a loopback or private host, which is a
# separate case handled in test_settings_redaction.py.
_PLAIN_HTTP_WEBHOOK = "http://hooks.example.test/services/" + "TEST-NOT-A-REAL-WEBHOOK"

# A DSN password carrying a colon, and the percent-encoded form carrying '@' and ':' — the
# two characters a DSN cannot hold literally. A masking rule written as a naive split on
# either character mangles one of the two.
_DB_HOST = "db.example.test:5432"
_DB_PASSWORD = "test-config-db:pass-not-a-real"
_ENCODED_DB_PASSWORD = "test-config%3Adb%40pass-not-a-real"
_TEST_DSN = f"postgresql+asyncpg://fleetview:{_DB_PASSWORD}@{_DB_HOST}/fleetview"

# Short enough for the 32-character floor to refuse it, long enough to be unmistakably a
# test value rather than a guessed secret.
_SHORT_SECRET = "test-short-not-a-real"

# Each row is the variable override that must be refused and the FLEETVIEW_* key the error
# must name, so a misconfigured deployment fails at start pointing at one variable.
_MALFORMED_SETTINGS = [
    pytest.param(
        {"FLEETVIEW_JWT_SECRET": _SHORT_SECRET}, "FLEETVIEW_JWT_SECRET", id="jwt-secret-short"
    ),
    pytest.param({"FLEETVIEW_JWT_SECRET": None}, "FLEETVIEW_JWT_SECRET", id="jwt-secret-absent"),
    pytest.param(
        {"FLEETVIEW_AGENT_TOKEN_PEPPER": _SHORT_SECRET},
        "FLEETVIEW_AGENT_TOKEN_PEPPER",
        id="agent-pepper-short",
    ),
    pytest.param(
        {"FLEETVIEW_AGENT_TOKEN_PEPPER": None},
        "FLEETVIEW_AGENT_TOKEN_PEPPER",
        id="agent-pepper-absent",
    ),
    pytest.param(
        {"FLEETVIEW_DATABASE_URL": "sqlite:///tmp/fleetview-unit.db"},
        "FLEETVIEW_DATABASE_URL",
        id="dsn-not-a-postgres-url",
    ),
    pytest.param(
        {"FLEETVIEW_DATABASE_URL": "postgresql://fleetview@db.example.test:5432/fleetview"},
        "FLEETVIEW_DATABASE_URL",
        id="dsn-without-the-async-driver",
    ),
    pytest.param(
        {"FLEETVIEW_INFLUX_URL": "not a url"}, "FLEETVIEW_INFLUX_URL", id="influx-url-unparseable"
    ),
    pytest.param(
        {"FLEETVIEW_INFLUX_BUCKET_RAW": ""}, "FLEETVIEW_INFLUX_BUCKET_RAW", id="bucket-raw-empty"
    ),
    pytest.param(
        {"FLEETVIEW_INFLUX_BUCKET_5M": ""}, "FLEETVIEW_INFLUX_BUCKET_5M", id="bucket-5m-empty"
    ),
    pytest.param(
        {"FLEETVIEW_INFLUX_BUCKET_1H": ""}, "FLEETVIEW_INFLUX_BUCKET_1H", id="bucket-1h-empty"
    ),
    pytest.param(
        {"FLEETVIEW_SMTP_HOST": "smtp.example.test", "FLEETVIEW_SMTP_FROM": None},
        "FLEETVIEW_SMTP_FROM",
        id="smtp-host-without-a-sender",
    ),
    pytest.param(
        {"FLEETVIEW_SMTP_FROM": "not-an-email"}, "FLEETVIEW_SMTP_FROM", id="smtp-sender-malformed"
    ),
    pytest.param({"FLEETVIEW_SMTP_PORT": "0"}, "FLEETVIEW_SMTP_PORT", id="smtp-port-below-range"),
    pytest.param(
        {"FLEETVIEW_SLACK_WEBHOOK_URL": _PLAIN_HTTP_WEBHOOK},
        "FLEETVIEW_SLACK_WEBHOOK_URL",
        id="slack-webhook-plain-http",
    ),
    pytest.param(
        {"FLEETVIEW_LOG_RETENTION_DAYS": "0"},
        "FLEETVIEW_LOG_RETENTION_DAYS",
        id="retention-days-below-range",
    ),
    pytest.param(
        {"FLEETVIEW_LOG_RETENTION_DAYS": "3651"},
        "FLEETVIEW_LOG_RETENTION_DAYS",
        id="retention-days-above-range",
    ),
    pytest.param(
        {"FLEETVIEW_PTY_MAX_SESSION_SECONDS": "59"},
        "FLEETVIEW_PTY_MAX_SESSION_SECONDS",
        id="pty-max-session-below-range",
    ),
    pytest.param(
        {"FLEETVIEW_PTY_MAX_SESSION_SECONDS": "604801"},
        "FLEETVIEW_PTY_MAX_SESSION_SECONDS",
        id="pty-max-session-above-range",
    ),
    pytest.param(
        {"FLEETVIEW_PUBLIC_URL": "not-a-url"}, "FLEETVIEW_PUBLIC_URL", id="public-url-unparseable"
    ),
    pytest.param(
        {"FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL": "not-an-email"},
        "FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL",
        id="bootstrap-email-malformed",
    ),
    pytest.param(
        {"FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD": "test-short"},
        "FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD",
        id="bootstrap-password-short",
    ),
    pytest.param(
        {"FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD": None},
        "FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD",
        id="bootstrap-password-absent-with-email",
    ),
    pytest.param(
        {"FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL": None},
        "FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL",
        id="bootstrap-email-absent-with-password",
    ),
]


def test_a_complete_environment_yields_every_declared_value(
    settings_factory: _SettingsFactory,
) -> None:
    """Every declared key, plan 0.4.7's and the terminal ceiling, is read and stored."""
    settings = settings_factory(
        FLEETVIEW_JWT_SECRET=_JWT_SECRET,
        FLEETVIEW_AGENT_TOKEN_PEPPER=_AGENT_TOKEN_PEPPER,
        FLEETVIEW_DATABASE_URL=_TEST_DSN,
        FLEETVIEW_INFLUX_URL="http://influx.example.test:8086",
        FLEETVIEW_INFLUX_TOKEN=_INFLUX_TOKEN,
        FLEETVIEW_INFLUX_ORG="fleetview-unit-org",
        FLEETVIEW_INFLUX_BUCKET_RAW="unit_raw",
        FLEETVIEW_INFLUX_BUCKET_5M="unit_5m",
        FLEETVIEW_INFLUX_BUCKET_1H="unit_1h",
        FLEETVIEW_SMTP_HOST="smtp.example.test",
        FLEETVIEW_SMTP_PORT="2525",
        FLEETVIEW_SMTP_STARTTLS="true",
        FLEETVIEW_SMTP_USERNAME=_SMTP_USERNAME,
        FLEETVIEW_SMTP_PASSWORD=_SMTP_PASSWORD,
        FLEETVIEW_SMTP_FROM="fleetview@example.test",
        FLEETVIEW_SLACK_WEBHOOK_URL=_SLACK_WEBHOOK,
        FLEETVIEW_LOG_RETENTION_DAYS="30",
        FLEETVIEW_PTY_MAX_SESSION_SECONDS="7200",
        FLEETVIEW_PUBLIC_URL="http://console.example.test:9000",
        FLEETVIEW_CORS_ORIGINS="http://console.example.test:9000,https://console.example.test",
        FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL="admin@example.test",
        FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD=_BOOTSTRAP_PASSWORD,
    )

    assert settings.jwt_secret == _JWT_SECRET
    assert settings.agent_token_pepper == _AGENT_TOKEN_PEPPER
    assert settings.database_url == _TEST_DSN
    assert settings.influx_url == "http://influx.example.test:8086"
    assert settings.influx_token == _INFLUX_TOKEN
    assert settings.influx_org == "fleetview-unit-org"
    assert settings.influx_buckets == {"raw": "unit_raw", "5m": "unit_5m", "1h": "unit_1h"}
    assert settings.smtp_host == "smtp.example.test"
    assert settings.smtp_port == 2525
    assert settings.smtp_starttls is True
    assert settings.smtp_username == _SMTP_USERNAME
    assert settings.smtp_password == _SMTP_PASSWORD
    assert settings.smtp_from == "fleetview@example.test"
    assert settings.slack_webhook_url == _SLACK_WEBHOOK
    assert settings.log_retention_days == 30
    assert settings.pty_max_session_seconds == 7200
    assert settings.public_url == "http://console.example.test:9000"
    assert settings.cors_origin_list == [
        "http://console.example.test:9000",
        "https://console.example.test",
    ]
    assert settings.bootstrap_admin_email == "admin@example.test"
    assert settings.bootstrap_admin_password == _BOOTSTRAP_PASSWORD


def test_log_retention_days_defaults_to_fourteen_days(
    settings_factory: _SettingsFactory,
) -> None:
    """An unset FLEETVIEW_LOG_RETENTION_DAYS is plan 0.4.7's 14-day default."""
    settings = settings_factory(FLEETVIEW_LOG_RETENTION_DAYS=None)

    assert settings.log_retention_days == 14


def test_pty_max_session_seconds_defaults_to_eight_hours(
    settings_factory: _SettingsFactory,
) -> None:
    """An unset FLEETVIEW_PTY_MAX_SESSION_SECONDS is plan 0.4.3's 8-hour ceiling."""
    settings = settings_factory(FLEETVIEW_PTY_MAX_SESSION_SECONDS=None)

    assert settings.pty_max_session_seconds == 28_800


@pytest.mark.parametrize(("overrides", "variable"), _MALFORMED_SETTINGS)
def test_a_malformed_variable_is_refused_naming_its_environment_key(
    settings_factory: _SettingsFactory,
    overrides: dict[str, str | None],
    variable: str,
) -> None:
    """Plan 0.4.7: the refusal happens at start and names the variable to correct."""
    with pytest.raises(ValidationError) as excinfo:
        settings_factory(**overrides)

    assert variable in str(excinfo.value)


@pytest.mark.parametrize(
    ("overrides", "variable", "value"),
    [
        pytest.param(
            {"FLEETVIEW_JWT_SECRET": _SHORT_SECRET},
            "FLEETVIEW_JWT_SECRET",
            _SHORT_SECRET,
            id="jwt-secret",
        ),
        pytest.param(
            {"FLEETVIEW_DATABASE_URL": f"sqlite:///tmp/{_DB_PASSWORD}.db"},
            "FLEETVIEW_DATABASE_URL",
            _DB_PASSWORD,
            id="database-url-password",
        ),
        pytest.param(
            {"FLEETVIEW_SLACK_WEBHOOK_URL": _PLAIN_HTTP_WEBHOOK},
            "FLEETVIEW_SLACK_WEBHOOK_URL",
            _PLAIN_HTTP_WEBHOOK,
            id="slack-webhook",
        ),
        pytest.param(
            {"FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD": "test-short"},
            "FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD",
            "test-short",
            id="bootstrap-password",
        ),
    ],
)
def test_a_refused_credential_is_named_and_never_echoed(
    settings_factory: _SettingsFactory,
    overrides: dict[str, str],
    variable: str,
    value: str,
) -> None:
    """Plan 0.4.7: the error names the variable and never repeats the value it rejected."""
    with pytest.raises(ValidationError) as excinfo:
        settings_factory(**overrides)

    message = str(excinfo.value)
    assert variable in message
    assert value not in message


def test_email_channel_is_disabled_when_the_smtp_keys_are_unset(
    settings_factory: _SettingsFactory,
) -> None:
    settings = settings_factory(FLEETVIEW_SMTP_HOST=None, FLEETVIEW_SMTP_FROM=None)

    assert settings.smtp_host is None
    assert settings.email_channel_enabled is False


def test_email_channel_is_enabled_by_a_host_and_a_sender(
    settings_factory: _SettingsFactory,
) -> None:
    settings = settings_factory(
        FLEETVIEW_SMTP_HOST="smtp.example.test", FLEETVIEW_SMTP_FROM="fleetview@example.test"
    )

    assert settings.email_channel_enabled is True


def test_a_sender_without_a_host_does_not_enable_the_email_channel(
    settings_factory: _SettingsFactory,
) -> None:
    """A half-configured channel is never reported enabled: only host plus sender sends."""
    settings = settings_factory(
        FLEETVIEW_SMTP_HOST=None, FLEETVIEW_SMTP_FROM="fleetview@example.test"
    )

    assert settings.smtp_from == "fleetview@example.test"
    assert settings.email_channel_enabled is False


def test_slack_channel_is_disabled_when_no_webhook_is_configured(
    settings_factory: _SettingsFactory,
) -> None:
    settings = settings_factory(FLEETVIEW_SLACK_WEBHOOK_URL=None)

    assert settings.slack_webhook_url is None
    assert settings.slack_channel_enabled is False


def test_slack_channel_is_enabled_by_an_https_webhook(settings_factory: _SettingsFactory) -> None:
    settings = settings_factory(FLEETVIEW_SLACK_WEBHOOK_URL=_SLACK_WEBHOOK)

    assert settings.slack_webhook_url == _SLACK_WEBHOOK
    assert settings.slack_channel_enabled is True


@pytest.mark.parametrize(
    ("overrides", "flag"),
    [
        pytest.param(
            {"FLEETVIEW_SMTP_HOST": "", "FLEETVIEW_SMTP_FROM": ""},
            "email_channel_enabled",
            id="smtp-keys-blank",
        ),
        pytest.param(
            {"FLEETVIEW_SLACK_WEBHOOK_URL": ""}, "slack_channel_enabled", id="slack-key-blank"
        ),
    ],
)
def test_a_blank_channel_variable_is_unset_rather_than_enabled(
    settings_factory: _SettingsFactory,
    overrides: dict[str, str],
    flag: str,
) -> None:
    """``KEY=`` in an env file means unset, so a blank value cannot enable a channel."""
    settings = settings_factory(**overrides)

    assert getattr(settings, flag) is False


@pytest.mark.parametrize(
    ("dsn", "password"),
    [
        pytest.param(_TEST_DSN, _DB_PASSWORD, id="colon-in-password"),
        pytest.param(
            f"postgresql+asyncpg://fleetview:{_ENCODED_DB_PASSWORD}@{_DB_HOST}/fleetview",
            _ENCODED_DB_PASSWORD,
            id="percent-encoded-at-and-colon",
        ),
    ],
)
def test_database_url_safe_masks_the_password_and_keeps_the_rest_of_the_dsn(
    settings_factory: _SettingsFactory,
    dsn: str,
    password: str,
) -> None:
    """Plan 0.4.7: a logged DSN carries no password, and still says which database it is."""
    settings = settings_factory(FLEETVIEW_DATABASE_URL=dsn)

    safe = settings.database_url_safe

    assert password not in safe
    assert safe != settings.database_url
    assert safe.startswith("postgresql+asyncpg://fleetview:")
    assert "***" in safe
    assert _DB_HOST in safe
    assert safe.endswith("/fleetview")


def test_database_url_safe_leaves_a_passwordless_dsn_readable(
    settings_factory: _SettingsFactory,
) -> None:
    dsn = f"postgresql+asyncpg://fleetview@{_DB_HOST}/fleetview"

    assert settings_factory(FLEETVIEW_DATABASE_URL=dsn).database_url_safe == dsn


def test_redact_strips_a_bearer_token_and_a_webhook_url_and_keeps_the_surrounding_text() -> None:
    text = f"POST failed for host web-1: {_BEARER_HEADER} -> {_SLACK_WEBHOOK} after 3 retries"

    redacted = redact(text)

    assert _BEARER_TOKEN not in redacted
    assert _SLACK_WEBHOOK not in redacted
    assert redacted.startswith("POST failed for host web-1: Authorization: ")
    assert redacted.endswith(" after 3 retries")


def test_redact_leaves_text_without_a_credential_alone() -> None:
    text = "host web-1 reported 6 samples for 3 filesystems"

    assert redact(text) == text


def test_redaction_filter_scrubs_a_record_carrying_both_secrets() -> None:
    record = logging.LogRecord(
        name="app.unit.settings",
        level=logging.WARNING,
        pathname=__file__,
        lineno=1,
        msg="delivery failed for host web-1: %s -> %s",
        args=(_BEARER_HEADER, _SLACK_WEBHOOK),
        exc_info=None,
    )

    assert RedactionFilter().filter(record) is True

    message = record.getMessage()
    assert _BEARER_TOKEN not in message
    assert _SLACK_WEBHOOK not in message
    assert "delivery failed for host web-1" in message


def test_redaction_filter_leaves_an_unrelated_record_untouched() -> None:
    record = logging.LogRecord(
        name="app.unit.settings",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="host web-1 reported 6 samples for 3 filesystems",
        args=(),
        exc_info=None,
    )
    before = record.getMessage()

    RedactionFilter().filter(record)

    assert record.getMessage() == before
    assert record.args == ()


def test_install_log_redaction_is_idempotent() -> None:
    """A second install neither wraps the record factory again nor stacks a filter."""
    logger = logging.getLogger("uvicorn.error")
    handler = logging.StreamHandler(io.StringIO())
    previous_factory = logging.getLogRecordFactory()
    previous_logger_filters = list(logger.filters)
    # The install holds every uvicorn logger at its INFO floor, so the levels it may
    # raise are put back as the filters and the factory are.
    server_loggers = [
        logging.getLogger(name)
        for name in ("uvicorn", "uvicorn.error", "uvicorn.access", "uvicorn.asgi")
    ]
    previous_levels = [entry.level for entry in server_loggers]
    logger.addHandler(handler)
    try:
        install_log_redaction()
        factory_after_first = logging.getLogRecordFactory()
        logger_filters_after_first = list(logger.filters)
        handler_filters_after_first = list(handler.filters)

        install_log_redaction()

        assert logging.getLogRecordFactory() is factory_after_first
        assert list(logger.filters) == logger_filters_after_first
        assert list(handler.filters) == handler_filters_after_first
        for filters in (logger_filters_after_first, handler_filters_after_first):
            assert sum(isinstance(item, RedactionFilter) for item in filters) == 1
    finally:
        logger.removeHandler(handler)
        logger.filters = previous_logger_filters
        for entry, previous in zip(server_loggers, previous_levels, strict=True):
            entry.setLevel(previous)
        logging.setLogRecordFactory(previous_factory)


def test_get_settings_reads_the_environment_once_until_the_cache_is_reset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Plan 0.4.7: the process reads its configuration once; the cache can be cleared."""
    monkeypatch.setenv("FLEETVIEW_DATABASE_URL", _TEST_DSN)
    monkeypatch.setenv("FLEETVIEW_LOG_RETENTION_DAYS", "21")
    reset_settings_cache()
    try:
        first = get_settings()
        assert first.log_retention_days == 21

        monkeypatch.setenv("FLEETVIEW_LOG_RETENTION_DAYS", "28")
        assert get_settings() is first
        assert get_settings().log_retention_days == 21

        reset_settings_cache()
        assert get_settings().log_retention_days == 28
    finally:
        reset_settings_cache()
