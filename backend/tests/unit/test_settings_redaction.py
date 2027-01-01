"""Unit tests for log redaction in ``app.settings``.

Plan 0.4.7 requires a redaction filter that strips authorization headers and
webhook URLs from logs, and 0.14.1 requires secrets to be redacted by a filter
rather than by reviewer discipline. That means the filter must scrub
``Authorization`` headers whatever their scheme, webhook URLs on any host, the
single-use ``ticket`` query parameter a browser socket presents, ``Cookie`` and
``Set-Cookie`` header values, and every record the process logs — including a
record propagated from an application logger when no root handler exists, which
is how uvicorn's logging configuration leaves the process. Two server-side leaks
no pattern reaches are closed beside the filter: uvicorn's own loggers are held
at an INFO floor, so its protocol output never prints the handshake cookie header
or a raw WebSocket frame payload, and the query string is dropped from uvicorn's
access line, where a percent-encoded credential defeats every pattern.
"""

from __future__ import annotations

import base64
import io
import json
import logging
import sys
import time
from collections.abc import Iterator

import pytest

from app import settings as settings_module
from app.settings import RedactionFilter, Settings, install_log_redaction, redact

# Credential-shaped values are assembled at run time so no literal secret sits
# in the file. None of them is a real credential.
_DSN_PASSWORD = "unit-" + "db-" + "password"
_DSN = "postgresql+asyncpg://fleetview:" + _DSN_PASSWORD + "@postgres:5432/fleetview"
_INFLUX_TOKEN = "influx-unit" + "-token" * 3
_BASIC_CREDENTIAL = base64.b64encode(b"operator:unit-password").decode("ascii")
_BEARER_TOKEN = "unit" + "-bearer-" + "value" * 4
_STUB_WEBHOOK = "http://slackstub:8099/webhook"
# The Slack-hosted webhook is assembled at run time as the credentials above
# are, so no literal webhook URL sits in the file.
_SLACK_WEBHOOK = "https://hooks.slack" + ".com/services/" + "T00000000" + "/B00000000/" + "X" * 24
# The browser socket ticket is a single-use bearer credential for 60 seconds; it
# is assembled at run time like the credentials above.
_TICKET_VALUE = "ticket-unit" + "-value" * 3
# The SMTP username and the bootstrap administrator password match none of the
# credential shapes, so only registration as a known secret scrubs them. They
# are assembled at run time like the credentials above.
_SMTP_USERNAME = "verify-user-" + "unit"
_BOOTSTRAP_PASSWORD = "verify-seed" + "-pass" + "-unit"
# The refresh token the dashboard's ``fleetview_refresh`` cookie carries is issued
# at run time, so no configured secret can match it; it is assembled at run time
# like the credentials above.
_REFRESH_COOKIE = "refresh-unit" + "-value" * 4
# The percent-encoded operator query the QA run sent: an ``Authorization: Bearer``
# credential, a Slack webhook URL and a DSN in one search, encoded as a client
# sends them. Percent-encoding leaves ``+`` and ``%3A`` where every redaction
# pattern expects whitespace, ``://`` or ``@``, which is why uvicorn's access line
# drops the query string instead of masking it. Assembled from parts as above.
_ENCODED_CREDENTIAL_QUERY = (
    "q=Authorization%3A+Bearer+"
    + _BEARER_TOKEN
    + "+webhook+"
    + _SLACK_WEBHOOK.replace(":", "%3A").replace("/", "%2F")
    + "+postgresql%3A%2F%2Ffleetview%3A"
    + _DSN_PASSWORD
    + "%40postgres%3A5432%2Ffleetview"
    + "&limit=5"
)

# Runs of the characters the DSN scheme class matches — letters and ``+`` — long
# enough that a scheme scanned quadratically costs minutes while one scanned
# linearly costs milliseconds: 200 KB of it took about 150 s inside `redact()`
# before the lookbehind guard on the DSN scheme search and takes about 10 ms
# after. Each is one run holding no ``://``, so no DSN match can start in it.
_LONG_LETTER_RUN = "a" * 200_000
_LONG_MIXED_CASE_RUN = "aB" * 100_000
_LONG_PLUS_LETTER_RUN = "a+" * 100_000
# Whitespace-free tokens of repeated scheme starts — the shape that made the
# webhook pattern quadratic, because at every ``http(s)://`` start it rescanned
# the rest of the token for a marker: 14 KB of it took 381 ms inside `redact()`
# and 112 KB took 24 s, which holds the logging lock and the event loop thread.
# The one with an ``@`` ahead of the schemes also drives the DSN password scan
# through every start position, and the last carries its only marker at the very
# end of the token.
_REPEATED_HTTP_SCHEMES = "http://" * 25_000
_REPEATED_HTTPS_SCHEMES = "https://h/" * 20_000
_AT_THEN_REPEATED_HTTP_SCHEMES = "@" + "http://" * 25_000
_REPEATED_HTTP_SCHEMES_THEN_WEBHOOK = "http://" * 25_000 + "webhook"
# The wall-clock ceiling the linearity regressions allow a 200 KB run: two orders
# of magnitude above the ~10 ms a linear scan costs, so it cannot flake on a
# loaded host, and four orders below the quadratic pattern's ~150 s.
_LINEAR_REDACTION_BUDGET_SECONDS = 5.0

# Loggers whose configuration install_log_redaction touches or the tests set up.
_TOUCHED_LOGGER_NAMES = (
    "",
    "uvicorn",
    "uvicorn.error",
    "uvicorn.access",
    "uvicorn.asgi",
    "sqlalchemy.engine",
    "influxdb_client",
    "httpx",
    "aiosmtplib",
    "app",
    "app.services",
    "app.services.ingest",
)


@pytest.fixture(autouse=True)
def _restore_logging_state() -> Iterator[None]:
    """Put back the process-global logging state each test may change.

    ``install_log_redaction`` replaces the log-record factory and adds filters
    to the root logger, the named loggers and their handlers. Every test here
    snapshots those objects and restores them, so no handler, filter or factory
    leaks into the rest of the suite.

    The redacting factory's delegate is snapshotted with them because the two
    record one piece of state: ``install_log_redaction`` installs the factory it
    built and records the delegate it was built around, so putting back the
    factory this module found before the test puts back both.
    """
    factory = logging.getLogRecordFactory()
    delegate = settings_module._record_factory_delegate
    loggers = {name: logging.getLogger(name) for name in _TOUCHED_LOGGER_NAMES}
    snapshot = {
        name: (list(logger.handlers), list(logger.filters), logger.level, logger.propagate)
        for name, logger in loggers.items()
    }
    handler_filters = [
        (handler, list(handler.filters))
        for handlers, _, _, _ in snapshot.values()
        for handler in handlers
    ]
    yield
    logging.setLogRecordFactory(factory)
    settings_module._record_factory_delegate = delegate
    for handler, filters in handler_filters:
        handler.filters = filters
    for name, (handlers, filters, level, propagate) in snapshot.items():
        logger = logging.getLogger(name)
        logger.handlers = handlers
        logger.filters = filters
        logger.setLevel(level)
        logger.propagate = propagate


def _settings_registering_influx_token() -> Settings:
    """Build a ``Settings`` so its InfluxDB token becomes a known secret.

    A configured process learns its literal secrets when ``Settings`` is
    constructed; that registration is what removes an opaque token from log
    text carrying no shape a pattern could match.
    """
    settings = Settings(
        jwt_secret="redact-unit" + "-secret" * 4,
        agent_token_pepper="redact-unit" + "-pepper" * 4,
        database_url="postgresql+asyncpg://fleetview@127.0.0.1:20001/fleetview",
        influx_url="http://127.0.0.1:20002",
        influx_token=_INFLUX_TOKEN,
        influx_org="fleetview",
    )
    assert settings.influx_token == _INFLUX_TOKEN
    return settings


@pytest.mark.parametrize(
    ("header", "credentials"),
    [
        (
            "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJvcGVyYXRvciJ9.c2lnbmF0dXJl",
            ("eyJhbGciOiJIUzI1NiJ9", "c2lnbmF0dXJl"),
        ),
        ("Authorization: Basic dXNlcjpwYXNz", ("dXNlcjpwYXNz",)),
        ("Authorization: Token abc123def456", ("abc123def456",)),
        (
            'Authorization: Digest username="operator", realm="fleetview", '
            'nonce="abc123", uri="/api/v1/hosts", response="6629fae49393"',
            ("operator", "realm", "abc123", "6629fae49393"),
        ),
        ("authorization: basic dXNlcjpwYXNz", ("dXNlcjpwYXNz",)),
        ("Authorization: abc123def456", ("abc123def456",)),
    ],
)
def test_authorization_header_redacted_whatever_the_scheme(
    header: str, credentials: tuple[str, ...]
) -> None:
    redacted = redact(header)
    assert redacted == f"{header.split(':')[0]}: ***"
    for credential in credentials:
        assert credential not in redacted


@pytest.mark.parametrize(
    "url",
    [
        _STUB_WEBHOOK,
        _SLACK_WEBHOOK,
        "https://hooks.example.com/services/T000/B000/XXXX",
        "https://relay.example.com/slack/T0/B0/x",
    ],
)
def test_webhook_url_redacted_on_any_host(url: str) -> None:
    assert redact(f"posting to {url} now") == "posting to *** now"


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        pytest.param(
            "http://ahttps://hooks.example.com/x",
            "***",
            id="marker-behind-a-later-scheme-in-the-same-token",
        ),
        pytest.param(
            "http://a.com/x(https://hooks.slack.com/y",
            "***",
            id="second-scheme-in-one-url-token",
        ),
        pytest.param(
            "(https://hooks.slack.com/y",
            "(***",
            id="prefix-before-the-scheme-stays-readable",
        ),
        pytest.param(
            "slack-https://example.com/x",
            "slack-https://example.com/x",
            id="marker-before-the-scheme-is-not-a-webhook-url",
        ),
        pytest.param(
            "webhook=http://example.com/cb",
            "webhook=http://example.com/cb",
            id="marker-outside-the-url-token-is-not-redacted",
        ),
        pytest.param(
            "xhttp://a/webhook",
            "xhttp://a/webhook",
            id="scheme-inside-a-longer-word-has-no-word-boundary",
        ),
    ],
)
def test_webhook_url_masking_keeps_the_whole_match_set(text: str, expected: str) -> None:
    """The linear tokenising pass masks exactly the URLs the old pattern masked.

    A marker outside the URL token or a scheme with word characters in front of
    it is not a webhook URL; a token holding two schemes whose suffix carries a
    marker is masked whole from the leftmost scheme, leaving only the characters
    before that scheme readable.
    """
    assert redact(text) == expected


def test_padded_basic_credential_does_not_swallow_the_next_field() -> None:
    """The padding of a base64 credential is an ``=`` too."""
    header = f"Authorization: Basic {_BASIC_CREDENTIAL} status=401"
    assert redact(header) == "Authorization: *** status=401"


@pytest.mark.parametrize(
    "url",
    [
        "http://localhost:8000/alerts",
        "http://127.0.0.1:20000/api/v1/hosts",
        "https://fleetview.example.com/alerts/01JABCDEF",
    ],
)
def test_ordinary_url_is_left_alone(url: str) -> None:
    text = f"GET {url} 200"
    assert redact(text) == text


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        pytest.param(
            f"connect {_DSN}",
            "connect postgresql+asyncpg://fleetview:***@postgres:5432/fleetview",
            id="lowercase-scheme-with-plus",
        ),
        pytest.param(
            "POSTGRESQL://fleetview:" + _DSN_PASSWORD + "@postgres:5432/fleetview",
            "POSTGRESQL://fleetview:***@postgres:5432/fleetview",
            id="uppercase-scheme",
        ),
        pytest.param(
            "AA+B://User:" + _DSN_PASSWORD + "@Host",
            "AA+B://User:***@Host",
            id="plus-in-scheme",
        ),
        pytest.param(
            "xpostgresql://u:" + _DSN_PASSWORD + "@h",
            "xpostgresql://u:***@h",
            id="scheme-preceded-by-letters",
        ),
        pytest.param(
            "postgresql://user@host/db",
            "postgresql://user@host/db",
            id="passwordless-dsn-left-alone",
        ),
    ],
)
def test_dsn_password_is_redacted_whatever_the_scheme_looks_like(text: str, expected: str) -> None:
    """A DSN password is masked, and a DSN carrying none is left readable.

    The scheme class covers every letter plus ``+``, and the fixed-width
    lookbehind that keeps the pattern linear must not narrow where a match may
    start: an uppercase scheme, a ``+`` in the scheme and a scheme preceded by
    other letters all redact, while a passwordless DSN stays as it was.
    """
    assert redact(text) == expected


def test_a_dsn_password_may_carry_a_scheme_of_its_own() -> None:
    """The linear DSN walk takes the password up to the next ``@``, ``://`` included.

    The password class never excluded a colon or a slash, so a password holding
    ``://`` is masked whole; stopping the walk at the second scheme would leave
    part of the credential in the log line.
    """
    password = "unit" + "://" + "pw"
    text = "postgresql://u:" + password + "@h"

    redacted = redact(text)

    assert redacted == "postgresql://u:***@h"
    assert password not in redacted


def test_a_scheme_token_with_no_at_sign_is_left_alone_beside_a_dsn() -> None:
    """A token carrying ``://`` but no ``@`` cannot hold a DSN credential.

    The walk dismisses such a token in constant time while it redacts the DSN
    beside it, so a value carrying both keeps the credential-free token readable.
    """
    text = f"connect {_DSN} then a://b/c"

    redacted = redact(text)

    assert redacted == (
        "connect postgresql+asyncpg://fleetview:***@postgres:5432/fleetview then a://b/c"
    )
    assert _DSN_PASSWORD not in redacted


@pytest.mark.parametrize(
    "run",
    [
        pytest.param(_LONG_LETTER_RUN, id="lowercase-letters"),
        pytest.param(_LONG_MIXED_CASE_RUN, id="mixed-case-letters"),
        pytest.param(_LONG_PLUS_LETTER_RUN, id="letters-and-plus"),
    ],
)
def test_redacting_a_long_run_of_scheme_characters_stays_linear(run: str) -> None:
    """A long letter run costs one scan, not one scan from every start position.

    ``redact()`` runs the DSN pattern on every log record message and argument
    while the logging lock is held, so a scheme that backtracks quadratically
    inside a run of letters would hold that lock — and the event loop thread —
    for minutes on a string a caller can influence. The pattern is linear now, so
    the ceiling sits two orders of magnitude above the real cost. The run holds
    no ``://`` and therefore no credential, so the text comes back unchanged.
    """
    started = time.perf_counter()
    redacted = redact(run)
    elapsed = time.perf_counter() - started

    assert redacted == run
    assert elapsed < _LINEAR_REDACTION_BUDGET_SECONDS


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        pytest.param(_REPEATED_HTTP_SCHEMES, _REPEATED_HTTP_SCHEMES, id="repeated-http-schemes"),
        pytest.param(_REPEATED_HTTPS_SCHEMES, _REPEATED_HTTPS_SCHEMES, id="repeated-https-schemes"),
        pytest.param(
            _AT_THEN_REPEATED_HTTP_SCHEMES,
            _AT_THEN_REPEATED_HTTP_SCHEMES,
            id="at-before-repeated-http-schemes",
        ),
        pytest.param(
            _REPEATED_HTTP_SCHEMES_THEN_WEBHOOK, "***", id="marker-at-the-end-still-redacts"
        ),
    ],
)
def test_redacting_a_long_run_of_repeated_scheme_starts_stays_linear(
    text: str, expected: str
) -> None:
    """Repeated scheme starts cost one scan, not one scan from every start position.

    ``redact()`` runs the webhook and DSN patterns on every log record message
    and argument while the logging lock is held, so a pattern that rescans the
    tail from every ``http(s)://`` start would hold that lock — and the event
    loop thread — for tens of seconds on a 200 KB string a caller can influence:
    the old webhook pattern measured 381 ms at 14 KB and 24 s at 112 KB, and the
    old DSN password scan about 10 s at 175 KB. Both are linear now, so the
    ceiling sits two orders of magnitude above the real cost. The first three
    tokens hold no webhook marker and come back unchanged; the fourth carries a
    marker at its very end, which still redacts the whole token.
    """
    started = time.perf_counter()
    redacted = redact(text)
    elapsed = time.perf_counter() - started

    assert redacted == expected
    assert elapsed < _LINEAR_REDACTION_BUDGET_SECONDS


def test_a_dsn_credential_inside_a_long_letter_run_is_still_redacted() -> None:
    """The lookbehind guard stops the rescan without stopping the match beside it.

    A credential following a 200 KB run of letters is still masked and the run
    itself survives intact, so making the pattern linear weakened nothing that
    the DSN pattern redacted.
    """
    text = f"{_LONG_LETTER_RUN} {_DSN}"

    redacted = redact(text)

    assert redacted == (
        f"{_LONG_LETTER_RUN} postgresql+asyncpg://fleetview:***@postgres:5432/fleetview"
    )
    assert _DSN_PASSWORD not in redacted


# Every position a browser socket's ``?ticket=`` value reaches a log line in:
# the only parameter, the first, a later one, mid-line before another
# parameter, bare, followed by a closing quote and at end of line. The key stays
# readable so the line still shows a ticket was presented.
@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (f"/api/v1/stream?ticket={_TICKET_VALUE}", "/api/v1/stream?ticket=***"),
        (f"ticket={_TICKET_VALUE}", "ticket=***"),
        (
            f"/api/v1/logs/tail?host_id=01JHOST&source_id=3&ticket={_TICKET_VALUE}",
            "/api/v1/logs/tail?host_id=01JHOST&source_id=3&ticket=***",
        ),
        (
            "/api/v1/hosts/01JHOST/containers/abc/logs"
            f"?tail=200&follow=true&ticket={_TICKET_VALUE}",
            "/api/v1/hosts/01JHOST/containers/abc/logs?tail=200&follow=true&ticket=***",
        ),
        (
            f"/api/v1/stream?ticket={_TICKET_VALUE}&tail=200&follow=true",
            "/api/v1/stream?ticket=***&tail=200&follow=true",
        ),
        (
            f'path="/api/v1/stream?ticket={_TICKET_VALUE}" 403',
            'path="/api/v1/stream?ticket=***" 403',
        ),
        (f"TICKET={_TICKET_VALUE}", "TICKET=***"),
    ],
)
def test_ticket_query_parameter_value_is_redacted(text: str, expected: str) -> None:
    redacted = redact(text)
    assert redacted == expected
    assert _TICKET_VALUE not in redacted


@pytest.mark.parametrize(
    "text",
    [
        "/api/v1/logs/tail?host_id=01JHOST&source_id=3&tail=200&follow=true",
        "GET /api/v1/hosts?status=up&limit=50 200",
        # Only the ``ticket`` parameter carries the credential; a neighbour that
        # merely ends in those letters is left readable.
        "/api/v1/stream?sub_ticket=1&ticket_id=abc",
    ],
)
def test_query_strings_without_a_ticket_parameter_are_left_alone(text: str) -> None:
    assert redact(text) == text


# A ``Cookie`` header is where a live refresh token reaches a log line: uvicorn's
# protocol output prints the handshake headers verbatim and the token is issued at
# run time, so no registered secret can match it. The header name is what is
# masked around, so the name stays readable — ``cookie: ***`` — and the value never
# survives: a bare header value masks to the end of its line (its attributes
# included), a quoted mapping member to its closing quote so the fields after it
# stay readable.
@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (f"< cookie: fleetview_refresh={_REFRESH_COOKIE}; other=1", "< cookie: ***"),
        (
            f"set-cookie: fleetview_refresh={_REFRESH_COOKIE}; Path=/; HttpOnly",
            "set-cookie: ***",
        ),
        (f"Cookie: fleetview_refresh={_REFRESH_COOKIE}", "Cookie: ***"),
        (
            f"'cookie': 'fleetview_refresh={_REFRESH_COOKIE}'",
            "'cookie': '***'",
        ),
        (
            f"{{'cookie': 'fleetview_refresh={_REFRESH_COOKIE}', 'status': 200}}",
            "{'cookie': '***', 'status': 200}",
        ),
    ],
)
def test_cookie_header_value_is_redacted_and_the_header_name_stays_readable(
    text: str, expected: str
) -> None:
    redacted = redact(text)
    assert redacted == expected
    assert "cookie" in redacted.lower()
    assert _REFRESH_COOKIE not in redacted


def test_install_log_redaction_covers_propagated_application_records(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Application loggers are redacted with no root handler and later handlers.

    Uvicorn's logging configuration puts a handler on ``uvicorn.error`` with
    ``propagate=False`` and installs no root handler, so a record from
    ``app.services.ingest`` reaches ``logging.lastResort``. It must be scrubbed
    before it gets there, and before a handler attached after the install call
    sees it.
    """
    _settings_registering_influx_token()

    uvicorn_error = logging.getLogger("uvicorn.error")
    uvicorn_buffer = io.StringIO()
    uvicorn_error.addHandler(logging.StreamHandler(uvicorn_buffer))
    uvicorn_error.propagate = False

    # Uvicorn installs no root handler; drop the test harness's for this test.
    logging.getLogger().handlers = []
    app_logger = logging.getLogger("app.services.ingest")
    app_logger.handlers = []
    app_logger.propagate = True

    stderr = io.StringIO()
    monkeypatch.setattr(sys, "stderr", stderr)

    install_log_redaction()

    message = (
        f"connect {_DSN} token={_INFLUX_TOKEN} "
        f"Authorization: Basic {_BASIC_CREDENTIAL} url={_STUB_WEBHOOK}"
    )
    app_logger.warning(message)

    secrets = (_DSN_PASSWORD, _INFLUX_TOKEN, _BASIC_CREDENTIAL, _STUB_WEBHOOK)
    last_resort_text = stderr.getvalue()
    assert last_resort_text.strip() != ""
    assert "***" in last_resort_text
    assert "token=***" in last_resort_text
    assert "url=***" in last_resort_text
    for secret in secrets:
        assert secret not in last_resort_text
    assert uvicorn_buffer.getvalue() == ""

    late_buffer = io.StringIO()
    app_logger.addHandler(logging.StreamHandler(late_buffer))
    app_logger.warning(message)

    late_text = late_buffer.getvalue()
    assert late_text.strip() != ""
    assert "***" in late_text
    for secret in secrets:
        assert secret not in late_text


def test_late_handler_on_an_unlisted_logger_scrubs_extra_members() -> None:
    """A handler attached after the install scrubs the ``extra=`` members it prints.

    ``logging.Logger.makeRecord`` attaches a caller's ``extra=`` members after
    the record factory has returned, so a handler attached after the install to a
    logger outside ``_REDACTED_LOGGER_NAMES`` with ``propagate=False`` carries no
    :class:`RedactionFilter` of its own and would print those members raw: the
    factory's pass ran before they landed. The record's member mapping scrubs
    each one as it is assigned, so this handler's JSON line carries no credential
    while the values that carry none keep their type and shape.
    """
    from app.main import JsonLogFormatter

    _settings_registering_influx_token()

    app_logger = logging.getLogger("app.services.ingest")
    app_logger.handlers = []
    app_logger.propagate = False

    install_log_redaction()

    buffer = io.StringIO()
    handler = logging.StreamHandler(buffer)
    handler.setFormatter(JsonLogFormatter())
    app_logger.addHandler(handler)

    app_logger.warning(
        "GET %s -> 502",
        _STUB_WEBHOOK,
        extra={
            "path": f"/api/v1/{_STUB_WEBHOOK}",
            "authorization": f"Authorization: Bearer {_BEARER_TOKEN}",
            "token": _INFLUX_TOKEN,
            "host_id": "01MB33R36B2TKE1ECYWVCQPAJR",
            "attempt": 3,
            "detail": {"webhook": _STUB_WEBHOOK, "status": 502},
        },
    )

    line = buffer.getvalue()
    payload = json.loads(line)
    assert payload["message"] == "GET *** -> 502"
    assert payload["path"] == "/api/v1/***"
    assert payload["authorization"] == "Authorization: ***"
    assert payload["token"] == "***"
    assert payload["host_id"] == "01MB33R36B2TKE1ECYWVCQPAJR"
    assert payload["attempt"] == 3
    assert '"attempt": 3' in line
    assert payload["detail"] == {"webhook": "***", "status": 502}
    for secret in (_STUB_WEBHOOK, _BEARER_TOKEN, _INFLUX_TOKEN, "slackstub", _DSN_PASSWORD):
        assert secret not in line

    # logging.makeLogRecord fills a record's members through the mapping's bulk
    # update rather than item assignment; those members are scrubbed as well.
    bulk_record = logging.makeLogRecord({"path": f"/api/v1/{_STUB_WEBHOOK}"})
    assert bulk_record.path == "/api/v1/***"


@pytest.mark.parametrize(
    ("field_name", "literal", "secret_kwargs"),
    [
        pytest.param(
            "smtp_username",
            _SMTP_USERNAME,
            {"smtp_username": _SMTP_USERNAME},
            id="smtp_username",
        ),
        pytest.param(
            "bootstrap_admin_password",
            _BOOTSTRAP_PASSWORD,
            {
                "bootstrap_admin_email": "verify-seed" + "-admin@example.com",
                "bootstrap_admin_password": _BOOTSTRAP_PASSWORD,
            },
            id="bootstrap_admin_password",
        ),
    ],
)
def test_known_secret_settings_are_scrubbed_from_redact_and_log_records(
    field_name: str, literal: str, secret_kwargs: dict[str, str]
) -> None:
    """``smtp_username`` and ``bootstrap_admin_password`` are known secrets.

    Neither literal matches a credential shape, so no pattern removes it; the
    registration ``Settings`` performs is what masks it in redacted text and in
    a record built by the installed factory.
    """
    settings = Settings(
        jwt_secret="redact-unit" + "-secret" * 4,
        agent_token_pepper="redact-unit" + "-pepper" * 4,
        database_url="postgresql+asyncpg://fleetview@127.0.0.1:20001/fleetview",
        influx_url="http://127.0.0.1:20002",
        influx_token=_INFLUX_TOKEN,
        influx_org="fleetview",
        **secret_kwargs,
    )
    assert getattr(settings, field_name) == literal

    sentence = f"sending with {literal} configured"
    assert redact(sentence) == "sending with *** configured"

    app_logger = logging.getLogger("app.services.ingest")
    app_logger.handlers = []
    app_logger.propagate = False
    buffer = io.StringIO()
    app_logger.addHandler(logging.StreamHandler(buffer))

    install_log_redaction()
    app_logger.warning("sending with %s configured", literal)

    assert buffer.getvalue() == "sending with *** configured\n"


def test_exception_text_carrying_a_dsn_is_redacted() -> None:
    app_logger = logging.getLogger("app.services.ingest")
    app_logger.handlers = []
    app_logger.propagate = False
    buffer = io.StringIO()
    app_logger.addHandler(logging.StreamHandler(buffer))
    install_log_redaction()

    try:
        raise RuntimeError(f"could not connect to {_DSN}")
    except RuntimeError:
        app_logger.error("ingest failed", exc_info=True)

    output = buffer.getvalue()
    assert _DSN_PASSWORD not in output
    assert "postgresql+asyncpg://fleetview:***@postgres:5432/fleetview" in output


def test_stack_info_and_direct_record_are_redacted() -> None:
    """A record built with ``logging.LogRecord`` bypasses the factory."""
    record = logging.LogRecord(
        name="app.services.ingest",
        level=logging.WARNING,
        pathname=__file__,
        lineno=1,
        msg=f"connect {_DSN}",
        args=(),
        exc_info=None,
        func="test_stack_info_and_direct_record_are_redacted",
        sinfo=f"Stack (most recent call last):\n  connect {_DSN}",
    )
    assert RedactionFilter().filter(record) is True

    formatted = logging.Formatter("%(message)s").format(record)
    assert _DSN_PASSWORD not in formatted
    assert "***" in formatted
    assert record.stack_info is not None
    assert _DSN_PASSWORD not in record.stack_info


class _RecordCapturingHandler(logging.Handler):
    """Keep every record it handles so its scrubbed structured members can be read."""

    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@pytest.mark.parametrize(
    ("message", "extra", "expected_message", "expected_extra", "absent"),
    [
        pytest.param(
            f"GET /api/v1/hosts/{_INFLUX_TOKEN} -> 401",
            {"path": f"/api/v1/hosts/{_INFLUX_TOKEN}"},
            "GET /api/v1/hosts/*** -> 401",
            {"path": "/api/v1/hosts/***"},
            (_INFLUX_TOKEN,),
            id="known_secret_in_path",
        ),
        pytest.param(
            f"GET {_STUB_WEBHOOK} -> 404",
            {"path": f"/api/v1/hooks/{_STUB_WEBHOOK}"},
            "GET *** -> 404",
            {"path": "/api/v1/hooks/***"},
            (_STUB_WEBHOOK, "slackstub"),
            id="webhook_url_in_path",
        ),
        pytest.param(
            f"refused Authorization: Basic {_BASIC_CREDENTIAL}",
            {"detail": f"Authorization: Basic {_BASIC_CREDENTIAL}"},
            "refused Authorization: ***",
            {"detail": "Authorization: ***"},
            (_BASIC_CREDENTIAL,),
            id="authorization_header_in_detail",
        ),
        pytest.param(
            f"GET /api/v1/stream?ticket={_TICKET_VALUE} -> 403",
            {"path": f"/api/v1/stream?ticket={_TICKET_VALUE}"},
            "GET /api/v1/stream?ticket=*** -> 403",
            {"path": "/api/v1/stream?ticket=***"},
            (_TICKET_VALUE,),
            id="ticket_parameter_in_path",
        ),
        pytest.param(
            "probe collected",
            {
                "headers": {"authorization": f"Authorization: Bearer {_BEARER_TOKEN}"},
                "hop": ["ok", _STUB_WEBHOOK],
                "status": 200,
                "latency_ms": 1.5,
                "principal_id": None,
            },
            "probe collected",
            {
                "headers": {"authorization": "Authorization: ***"},
                "hop": ["ok", "***"],
                "status": 200,
                "latency_ms": 1.5,
                "principal_id": None,
            },
            (_BEARER_TOKEN, _STUB_WEBHOOK, "slackstub"),
            id="nested_containers_keep_their_shape_and_scalars",
        ),
    ],
)
def test_structured_extra_members_are_scrubbed_without_changing_their_shape(
    message: str,
    extra: dict[str, object],
    expected_message: str,
    expected_extra: dict[str, object],
    absent: tuple[str, ...],
) -> None:
    """A record's ``extra=`` members are scrubbed, not just its message.

    ``logging.Logger.makeRecord`` attaches the ``extra=`` members to the record
    after the record factory has returned, so the factory never sees them; the
    handler-level filter the install adds does, and a formatter that prints each
    member under its own key — ``app.main.JsonLogFormatter`` — then emits no
    credential the message would have had scrubbed.
    """
    from app.main import JsonLogFormatter

    _settings_registering_influx_token()

    app_logger = logging.getLogger("app.services.ingest")
    app_logger.handlers = []
    app_logger.propagate = True
    root = logging.getLogger()
    root.handlers = []
    root.setLevel(logging.WARNING)
    handler = _RecordCapturingHandler()
    root.addHandler(handler)

    install_log_redaction()
    app_logger.warning("%s", message, extra=dict(extra))

    assert len(handler.records) == 1
    record = handler.records[0]
    assert record.getMessage() == expected_message
    for key, expected in expected_extra.items():
        assert key in record.__dict__
        assert record.__dict__[key] == expected
        assert type(record.__dict__[key]) is type(expected)

    line = JsonLogFormatter().format(record)
    payload = json.loads(line)
    assert set(payload) == {"ts", "level", "logger", "message"} | set(expected_extra)
    assert payload["message"] == expected_message
    for key, expected in expected_extra.items():
        assert payload[key] == expected
    for text in absent:
        assert text not in line


def test_structured_extra_sets_and_a_self_referential_mapping_are_scrubbed() -> None:
    """A set, a frozenset and a mapping that contains itself are all scrubbed.

    ``json.dumps`` refuses a cyclic value outright, so no JSON formatter can
    print one; the guard in ``_redact_structured_value`` exists so the scrub
    itself terminates instead of exhausting the stack on the record carrying it.
    """
    cyclic: dict[str, object] = {"detail": f"Authorization: Bearer {_BEARER_TOKEN}"}
    cyclic["self"] = cyclic
    record = logging.LogRecord(
        "app.services.ingest", logging.WARNING, __file__, 1, "collector", (), None
    )
    record.__dict__.update(
        {
            "path": f"/hooks/{_STUB_WEBHOOK}",
            "tags": {_STUB_WEBHOOK, "ok"},
            "frozen": frozenset({_STUB_WEBHOOK}),
            "cyclic": cyclic,
        }
    )

    assert RedactionFilter().filter(record) is True

    assert record.__dict__["path"] == "/hooks/***"
    assert record.__dict__["tags"] == {"***", "ok"}
    assert record.__dict__["frozen"] == frozenset({"***"})
    scrubbed_cyclic = record.__dict__["cyclic"]
    assert isinstance(scrubbed_cyclic, dict)
    assert scrubbed_cyclic["detail"] == "Authorization: ***"
    assert scrubbed_cyclic["self"] is cyclic
    assert _BEARER_TOKEN not in repr(scrubbed_cyclic["detail"])


def test_redacting_factory_keeps_the_previous_factory_and_scrubs_arguments() -> None:
    """Redaction chains to the factory it replaces, and the record still comes out scrubbed.

    The case starts from the plain factory so the delegate the redacting factory is built
    around is the interpreter's own factory and the tag list holds only this record.
    ``_restore_logging_state`` puts the factory and its delegate back afterwards.
    """
    logging.setLogRecordFactory(logging.LogRecord)
    original_factory = logging.getLogRecordFactory()
    tagged: list[str] = []

    def earlier_factory(*args: object, **kwargs: object) -> logging.LogRecord:
        record = original_factory(*args, **kwargs)
        tagged.append(record.name)
        return record

    logging.setLogRecordFactory(earlier_factory)
    install_log_redaction()

    app_logger = logging.getLogger("app.services.ingest")
    app_logger.handlers = []
    app_logger.propagate = False
    buffer = io.StringIO()
    app_logger.addHandler(logging.StreamHandler(buffer))
    app_logger.warning("Authorization: Basic %s", _BASIC_CREDENTIAL)

    assert tagged == ["app.services.ingest"]
    assert _BASIC_CREDENTIAL not in buffer.getvalue()
    assert "Authorization: ***" in buffer.getvalue()


def test_reinstall_after_a_wrapper_wraps_redaction_does_not_recurse() -> None:
    """Reinstalling over a wrapper of the redacting factory must not build a cycle.

    The redacting factory chains to the factory it replaced. When another caller has
    wrapped the installed redacting factory and ``install_log_redaction`` then runs again,
    the factory being replaced is the wrapper — which itself calls the redacting factory
    installed before it. Each redacting factory holds the delegate it was built with in
    its own closure, so the chain stays acyclic: the next record is scrubbed, the wrapper
    runs once, and a further install is a no-op. A delegate re-read from shared state
    would point the redacting factory at the wrapper instead and every record would
    recurse until ``RecursionError``.
    """
    logging.setLogRecordFactory(logging.LogRecord)
    install_log_redaction()
    redacting = logging.getLogRecordFactory()
    wrapper_calls: list[str] = []

    def wrapper(*args: object, **kwargs: object) -> logging.LogRecord:
        wrapper_calls.append(str(args[0]))
        return redacting(*args, **kwargs)

    logging.setLogRecordFactory(wrapper)
    install_log_redaction()
    factory_after_wrapped_install = logging.getLogRecordFactory()
    install_log_redaction()

    assert logging.getLogRecordFactory() is factory_after_wrapped_install

    app_logger = logging.getLogger("app.services.ingest")
    app_logger.handlers = []
    app_logger.propagate = False
    buffer = io.StringIO()
    app_logger.addHandler(logging.StreamHandler(buffer))
    app_logger.warning("Authorization: Basic %s", _BASIC_CREDENTIAL)

    assert wrapper_calls == ["app.services.ingest"]
    assert _BASIC_CREDENTIAL not in buffer.getvalue()
    assert "Authorization: ***" in buffer.getvalue()


def test_install_log_redaction_is_idempotent() -> None:
    uvicorn_error = logging.getLogger("uvicorn.error")
    handler = logging.StreamHandler(io.StringIO())
    uvicorn_error.addHandler(handler)

    install_log_redaction()
    factory_after_first = logging.getLogRecordFactory()
    logger_filters = list(uvicorn_error.filters)
    handler_filters = list(handler.filters)

    install_log_redaction()

    assert logging.getLogRecordFactory() is factory_after_first
    assert uvicorn_error.filters == logger_filters
    assert handler.filters == handler_filters
    for filters in (logger_filters, handler_filters):
        assert sum(isinstance(item, RedactionFilter) for item in filters) == 1


@pytest.mark.parametrize(
    ("level", "expected"),
    [
        pytest.param(logging.DEBUG, logging.INFO, id="debug-raised-to-info"),
        pytest.param(logging.NOTSET, logging.INFO, id="unset-raised-to-info"),
        pytest.param(logging.INFO, logging.INFO, id="info-kept"),
        pytest.param(logging.WARNING, logging.WARNING, id="operator-warning-kept"),
        pytest.param(logging.ERROR, logging.ERROR, id="operator-error-kept"),
    ],
)
def test_install_log_redaction_holds_a_uvicorn_logger_at_the_info_floor(
    level: int, expected: int
) -> None:
    """Uvicorn's own loggers never emit below INFO; the root logger is untouched.

    ``--log-level debug`` sets ``uvicorn.error``, ``uvicorn.access`` and
    ``uvicorn.asgi`` to DEBUG, and the websockets protocol uvicorn drives then
    logs every handshake header — the refresh-token cookie among them — and every
    raw frame payload. The install raises a level below INFO, DEBUG or unset, to
    the floor, keeps a level an operator raised, and leaves the root logger —
    where the application's own records keep the verbosity the operator chose —
    exactly as it was.
    """
    root = logging.getLogger()
    root.setLevel(logging.DEBUG)
    logger = logging.getLogger("uvicorn.error")
    logger.setLevel(level)

    install_log_redaction()

    assert logger.level == expected
    install_log_redaction()
    assert logger.level == expected
    assert root.level == logging.DEBUG
    for name in ("uvicorn", "uvicorn.access", "uvicorn.asgi"):
        assert logging.getLogger(name).level >= logging.INFO


def test_uvicorn_protocol_debug_records_are_dropped_while_info_still_reaches_the_handler() -> None:
    """A handshake header or frame payload logged at DEBUG never reaches the handler.

    uvicorn's websockets protocol logs every handshake header (``< cookie:
    fleetview_refresh=...``, ``< user-agent: ...``) and every frame payload on the
    ``uvicorn.error`` logger at DEBUG. No pattern can mask a frame payload — it is
    terminal keystrokes or stream content (plan 0.4.3, 0.4.5) — so the install
    holds that logger at INFO: the debug records below are dropped at the logger's
    level and the INFO line still reaches the handler.
    """
    uvicorn_error = logging.getLogger("uvicorn.error")
    uvicorn_error.handlers = []
    uvicorn_error.propagate = False
    uvicorn_error.setLevel(logging.DEBUG)
    buffer = io.StringIO()
    handler = logging.StreamHandler(buffer)
    handler.setFormatter(logging.Formatter("%(levelname)s: %(message)s"))
    uvicorn_error.addHandler(handler)

    install_log_redaction()

    uvicorn_error.debug("< %s: %s", "cookie", f"fleetview_refresh={_REFRESH_COOKIE}")
    uvicorn_error.debug("< %s '%s' [%d bytes]", "TEXT", '{"action": "subscribe"}', 22)
    assert buffer.getvalue() == ""

    uvicorn_error.info("WebSocket %s [accepted]", "/api/v1/stream")

    output = buffer.getvalue()
    assert _REFRESH_COOKIE not in output
    assert "TEXT" not in output
    assert output == "INFO: WebSocket /api/v1/stream [accepted]\n"


class _ArgsReadingFormatter(logging.Formatter):
    """A ``%(message)s`` formatter that also reads ``record.args``.

    uvicorn's ``AccessFormatter`` does exactly this: it unpacks the five access
    fields out of ``record.args`` before formatting, so a scrub that empties
    ``args`` breaks it.
    """

    def formatMessage(self, record: logging.LogRecord) -> str:
        args = record.args or ()
        fields = " ".join(str(part) for part in args)
        return f"{fields} | {record.getMessage()}"


def test_record_arguments_stay_usable_by_a_formatter_that_reads_them() -> None:
    app_logger = logging.getLogger("app.services.ingest")
    app_logger.handlers = []
    app_logger.propagate = False
    buffer = io.StringIO()
    handler = logging.StreamHandler(buffer)
    handler.setFormatter(_ArgsReadingFormatter("%(message)s"))
    app_logger.addHandler(handler)

    install_log_redaction()
    app_logger.warning("host %s status %s", "sim-host-a", "up")

    assert buffer.getvalue() == "sim-host-a up | host sim-host-a status up\n"


def test_uvicorn_access_formatter_formats_a_scrubbed_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The regression uvicorn's own access log would hit: ``args`` unpacked."""
    from uvicorn.logging import AccessFormatter

    access = logging.getLogger("uvicorn.access")
    access.handlers = []
    access.propagate = False
    access.setLevel(logging.INFO)
    buffer = io.StringIO()
    handler = logging.StreamHandler(buffer)
    handler.setFormatter(AccessFormatter('%(client_addr)s - "%(request_line)s" %(status_code)s'))
    access.addHandler(handler)

    stderr = io.StringIO()
    monkeypatch.setattr(sys, "stderr", stderr)
    install_log_redaction()

    access.info('%s - "%s %s HTTP/%s" %s', "127.0.0.1:5555", "GET", "/api/v1/hosts", "1.1", 200)

    assert "--- Logging error ---" not in stderr.getvalue()
    assert buffer.getvalue() == '127.0.0.1:5555 - "GET /api/v1/hosts HTTP/1.1" 200 OK\n'


def test_uvicorn_access_formatter_drops_a_credential_query_from_the_request_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No credential-shaped query text survives in the access line's request line.

    uvicorn's access record carries the request target with its query string in
    ``record.args[2]``, where percent-encoding defeats every redaction pattern.
    The install therefore strips the query string from the record rather than
    masking it: the formatter's request line is the path alone, and the webhook
    URL, its host and the ``?url=`` parameter are absent from the line.
    """
    from uvicorn.logging import AccessFormatter

    access = logging.getLogger("uvicorn.access")
    access.handlers = []
    access.propagate = False
    access.setLevel(logging.INFO)
    buffer = io.StringIO()
    handler = logging.StreamHandler(buffer)
    handler.setFormatter(AccessFormatter('%(client_addr)s - "%(request_line)s" %(status_code)s'))
    access.addHandler(handler)

    stderr = io.StringIO()
    monkeypatch.setattr(sys, "stderr", stderr)
    install_log_redaction()

    access.info(
        '%s - "%s %s HTTP/%s" %s',
        "127.0.0.1:5555",
        "GET",
        f"/hook?url={_STUB_WEBHOOK}",
        "1.1",
        200,
    )

    output = buffer.getvalue()
    assert "--- Logging error ---" not in stderr.getvalue()
    assert output == '127.0.0.1:5555 - "GET /hook HTTP/1.1" 200 OK\n'
    assert "slackstub" not in output
    assert "?url=" not in output


@pytest.mark.parametrize(
    ("template", "suffix"),
    [
        ('%s - "WebSocket %s" [accepted]', " [accepted]"),
        ('%s - "WebSocket %s" 403', " 403"),
    ],
)
def test_uvicorn_handshake_log_line_redacts_the_ticket_value(
    monkeypatch: pytest.MonkeyPatch, template: str, suffix: str
) -> None:
    """uvicorn's own handshake log prints the request target with its query string.

    uvicorn 0.58.0 logs ``get_path_with_query_string(self.scope)`` on the
    ``uvicorn.error`` logger for both the accepted line and the 403 line, so the
    ticket value the browser socket presented reaches a log record unless the
    install-time redaction masks it.
    """
    uvicorn_error = logging.getLogger("uvicorn.error")
    uvicorn_error.handlers = []
    uvicorn_error.propagate = False
    uvicorn_error.setLevel(logging.INFO)
    buffer = io.StringIO()
    handler = logging.StreamHandler(buffer)
    handler.setFormatter(logging.Formatter("%(levelname)s: %(message)s"))
    uvicorn_error.addHandler(handler)

    stderr = io.StringIO()
    monkeypatch.setattr(sys, "stderr", stderr)
    install_log_redaction()

    uvicorn_error.info(template, "127.0.0.1:42372", f"/api/v1/stream?ticket={_TICKET_VALUE}")

    output = buffer.getvalue()
    assert "--- Logging error ---" not in stderr.getvalue()
    assert _TICKET_VALUE not in output
    assert f'INFO: 127.0.0.1:42372 - "WebSocket /api/v1/stream?ticket=***"{suffix}' in output


def test_uvicorn_access_formatter_drops_a_ticket_query_from_the_request_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ``?ticket=`` value in an access-logged target is dropped with its query string.

    The browser socket's single-use ticket is the credential uvicorn's access
    line carried in ``record.args[2]``; with the query string removed the line
    names the path alone, so neither the ticket nor the ``?ticket=`` parameter is
    logged while the other four access fields stay intact.
    """
    from uvicorn.logging import AccessFormatter

    access = logging.getLogger("uvicorn.access")
    access.handlers = []
    access.propagate = False
    access.setLevel(logging.INFO)
    buffer = io.StringIO()
    handler = logging.StreamHandler(buffer)
    handler.setFormatter(AccessFormatter('%(client_addr)s - "%(request_line)s" %(status_code)s'))
    access.addHandler(handler)

    stderr = io.StringIO()
    monkeypatch.setattr(sys, "stderr", stderr)
    install_log_redaction()

    access.info(
        '%s - "%s %s HTTP/%s" %s',
        "127.0.0.1:5555",
        "GET",
        f"/api/v1/stream?ticket={_TICKET_VALUE}",
        "1.1",
        403,
    )

    output = buffer.getvalue()
    assert "--- Logging error ---" not in stderr.getvalue()
    assert output == '127.0.0.1:5555 - "GET /api/v1/stream HTTP/1.1" 403 Forbidden\n'
    assert _TICKET_VALUE not in output
    assert "?ticket=" not in output


@pytest.mark.parametrize(
    ("target", "absent"),
    [
        pytest.param(
            f"/api/v1/logs?{_ENCODED_CREDENTIAL_QUERY}",
            (_BEARER_TOKEN, _DSN_PASSWORD, "Authorization", "postgresql", "limit=5"),
            id="percent-encoded-credentials",
        ),
        pytest.param("/api/v1/logs?limit=5", ("limit=5",), id="ordinary-query"),
    ],
)
def test_uvicorn_access_formatter_drops_the_query_string_of_any_request_target(
    monkeypatch: pytest.MonkeyPatch, target: str, absent: tuple[str, ...]
) -> None:
    """The access line's request target is the path alone, whatever the query holds.

    The five access fields stay in ``record.args`` so uvicorn's formatter still
    unpacks them; only the query string — the one part a percent-encoded
    credential can hide in — is removed from the target. The formatted line
    carries no ``?`` and no ``%`` at all, and formatting raises no logging error.
    """
    from uvicorn.logging import AccessFormatter

    access = logging.getLogger("uvicorn.access")
    access.handlers = []
    access.propagate = False
    access.setLevel(logging.INFO)
    buffer = io.StringIO()
    handler = logging.StreamHandler(buffer)
    handler.setFormatter(AccessFormatter('%(client_addr)s - "%(request_line)s" %(status_code)s'))
    access.addHandler(handler)

    stderr = io.StringIO()
    monkeypatch.setattr(sys, "stderr", stderr)
    install_log_redaction()

    access.info('%s - "%s %s HTTP/%s" %s', "127.0.0.1:5555", "GET", target, "1.1", 200)

    output = buffer.getvalue()
    assert "--- Logging error ---" not in stderr.getvalue()
    assert output == '127.0.0.1:5555 - "GET /api/v1/logs HTTP/1.1" 200 OK\n'
    assert "?" not in output
    assert "%" not in output
    for text in absent:
        assert text not in output
