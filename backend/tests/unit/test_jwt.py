"""Unit tests for ``app.security.jwt``: the access JWT and the refresh cookie value.

Two credentials leave this module and the suite pins both, at the values the AAP fixes rather
than at whatever the implementation happens to do today.

The access token is an HS256 web token for a 15-minute lifetime (AAP 0.3.2) carrying ``sub``
(the user id as a string), ``role``, ``iat``, ``exp`` and ``jti``; ``create_access_token``
returns it beside ``expires_in == 900`` and refuses the inputs that would put an unusable claim
in the wild, including a ``user_id`` below 1 or above the bigint ceiling ``users.id`` holds.
Verification is PyJWT's with the algorithm pinned to ``HS256`` and ``exp``,
``sub`` and ``role`` required, so the rejections here cover an expired token, a token signed
with another key, another algorithm (including ``none`` and an RS/ES header), malformed
strings, a missing required claim, a ``sub`` that is not the canonical decimal spelling of a
positive integer (including a zero-padded one such as ``"07"``, one above the bigint ceiling
and one longer than CPython's integer-string conversion limit), a ``role`` outside
``ROLES`` and a NumericDate that cannot be represented. Every refusal is an ``AppError`` with
``ErrorCode.unauthorized``, status 401 and one of two fixed messages that repeat nothing from
the token — a test asserts the token text never appears in the message.

The refresh credential is not a token: ``<session_id>.<secret>`` where the secret is 32 bytes
of URL-safe randomness for a 7-day session (AAP 0.3.2), the two halves composed and split only
by ``format_refresh_cookie``/``parse_refresh_cookie``. ``sessions.id`` is a PostgreSQL bigint
too, so the cookie codec holds the session id to the same ``1..2**63 - 1`` domain the access
token's ``sub`` is held to: ``create_refresh_token`` and ``format_refresh_cookie`` refuse an
id outside it as ``ValueError``, and ``parse_refresh_cookie`` refuses an id above the ceiling
or a digit run longer than CPython's integer-string conversion limit as ``AppError`` 401,
never as an unhandled ``ValueError``.

The signing key is substituted through a ``get_settings`` stub monkeypatched onto the module,
never through the environment: ``_secret`` reads it per call, and a test proves that by
repointing the stub at a second key and watching a live token stop verifying. ``create_*``
tests inject ``now``; the one call that exercises the default path only asserts the lifetimes,
never a wall-clock value. Nothing here touches a database, a network or a sleep.

The scheme boundary of AAP 0.3.2 is asserted here too: this module carries no host-token
helper and :func:`decode_token` is not ``app.security.tokens.verify_agent_token``, so a
dashboard session and an agent token are never checked by the same code.
"""

from __future__ import annotations

import base64
import json
import string
from dataclasses import FrozenInstanceError
from datetime import UTC, datetime, timedelta, timezone, tzinfo
from types import SimpleNamespace
from typing import Any

import jwt as pyjwt
import pytest

from app.schemas.common import AppError, ErrorCode
from app.schemas.users import ROLES as ROLE_VOCABULARY
from app.security import jwt as jwt_module
from app.security import tokens
from app.security.jwt import (
    ACCESS_TTL,
    ALGORITHM,
    REFRESH_COOKIE_NAME,
    REFRESH_TTL,
    ROLES,
    TokenClaims,
    create_access_token,
    create_refresh_token,
    decode_token,
    format_refresh_cookie,
    parse_refresh_cookie,
)

# Assembled at run time so no credential-shaped literal sits in this file; neither key is a real
# signing secret. 64 characters clears PyJWT's minimum key length for HS512, which one of the
# "another algorithm" cases signs with.
SECRET = "unit-jwt" + "-secret" * 8
OTHER_SECRET = "other-jwt" + "-secret" * 8

# Whole-second epochs: 2020-01-01 (always in the past) and 2100-01-01 (always in the future), so
# the "live token" cases carry claims PyJWT accepts whatever the host clock says.
ISSUED_EPOCH = int(datetime(2020, 1, 1, tzinfo=UTC).timestamp())
EXPIRY_EPOCH = int(datetime(2100, 1, 1, tzinfo=UTC).timestamp())
LIVE_EXPIRY = datetime(2100, 1, 1, tzinfo=UTC)
HISTORIC_EXPIRY = datetime(2020, 1, 1, tzinfo=UTC)

# ``users.id`` is a PostgreSQL bigint (``app.db.models.User``), so 2**63 - 1 is the largest id
# an access token can name. CPython caps integer-string conversion at 4300 digits, so the
# oversized-``sub`` cases below sit either side of that limit as well as of this ceiling.
MAX_BIGINT = 2**63 - 1

EXPIRED_MESSAGE = "access token has expired"
INVALID_MESSAGE = "access token is not valid"
COOKIE_MESSAGE = "refresh cookie is not valid"

# ``secrets.token_urlsafe(32)`` renders 32 bytes as 43 unpadded base64url characters, none of
# which is the separator the cookie format uses.
REFRESH_SECRET_LENGTH = 43
URLSAFE_ALPHABET = frozenset(string.ascii_letters + string.digits + "-_")


class _NoOffset(tzinfo):
    """A ``tzinfo`` that reports no UTC offset, which the module treats as naive."""

    def utcoffset(self, dt: datetime | None) -> None:
        return None

    def dst(self, dt: datetime | None) -> None:
        return None

    def tzname(self, dt: datetime | None) -> str:
        return "NOOFFSET"


def _payload(**overrides: Any) -> dict[str, Any]:
    """Return a claim set that decodes cleanly, with ``overrides`` applied."""
    payload: dict[str, Any] = {
        "sub": "7",
        "role": "admin",
        "iat": ISSUED_EPOCH,
        "exp": EXPIRY_EPOCH,
        "jti": "jti-0123456789abcdef",
    }
    payload.update(overrides)
    return payload


def _without(claim: str) -> dict[str, Any]:
    """Return a claim set with ``claim`` absent entirely."""
    payload = _payload()
    del payload[claim]
    return payload


def _signed(payload: dict[str, Any], *, secret: str = SECRET, algorithm: str = ALGORITHM) -> str:
    """Sign ``payload`` directly with PyJWT, bypassing ``create_access_token``'s guards."""
    key = None if algorithm == "none" else secret
    return pyjwt.encode(payload, key, algorithm=algorithm)


def _with_header_algorithm(algorithm: str, payload: dict[str, Any]) -> str:
    """Return a token whose header names ``algorithm`` and whose body is a genuine claim set."""

    def _segment(raw: bytes) -> str:
        return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")

    header = _segment(
        json.dumps({"alg": algorithm, "typ": "JWT"}, separators=(",", ":")).encode("utf-8")
    )
    body = _segment(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
    return f"{header}.{body}.{_segment(b'not-a-real-signature')}"


def _refusal(token: str) -> AppError:
    """Call ``decode_token`` and return the :class:`AppError` it is expected to raise."""
    with pytest.raises(AppError) as excinfo:
        decode_token(token)
    error: AppError = excinfo.value
    return error


def _assert_refused(token: str, message: str) -> None:
    """Assert ``decode_token`` refuses ``token`` with ``message`` and echoes nothing of it."""
    error = _refusal(token)
    assert error.code is ErrorCode.unauthorized
    assert error.status_code == 401
    assert error.message == message
    if token:
        assert token not in error.message


@pytest.fixture(autouse=True)
def _signing_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind ``jwt.get_settings`` to a stub carrying ``SECRET``, never the environment."""
    monkeypatch.setattr(jwt_module, "get_settings", lambda: SimpleNamespace(jwt_secret=SECRET))


@pytest.fixture
def now() -> datetime:
    """The current UTC time at whole-second precision, so the claims round-trip exactly."""
    return datetime.now(tz=UTC).replace(microsecond=0)


#: Claim sets that carry a valid signature and a live ``exp`` but must still be refused.
REJECTED_PAYLOADS = [
    pytest.param(_payload(sub=7), id="sub-not-a-string"),
    pytest.param(_payload(sub="0"), id="sub-zero"),
    pytest.param(_payload(sub="-1"), id="sub-negative"),
    pytest.param(_payload(sub=""), id="sub-empty"),
    pytest.param(_payload(sub=" 7 "), id="sub-padded-with-spaces"),
    pytest.param(_payload(sub="07"), id="sub-zero-padded"),
    pytest.param(_payload(sub="007"), id="sub-multiple-leading-zeros"),
    pytest.param(_payload(sub="7.0"), id="sub-decimal"),
    pytest.param(_payload(sub="not-an-int"), id="sub-not-a-number"),
    pytest.param(_payload(sub="\u0661\u0662"), id="sub-non-ascii-digits"),
    pytest.param(_payload(sub="\uff17"), id="sub-fullwidth-digit"),
    pytest.param(_payload(sub=str(MAX_BIGINT + 1)), id="sub-one-past-bigint"),
    pytest.param(_payload(sub="9" * 4300), id="sub-at-int-string-limit-past-bigint"),
    pytest.param(_payload(sub="9" * 4301), id="sub-past-int-string-limit"),
    pytest.param(_payload(role="root"), id="role-outside-roles"),
    pytest.param(_payload(role="ADMIN"), id="role-wrong-case"),
    pytest.param(_payload(role=""), id="role-empty"),
    pytest.param(_payload(role=3), id="role-not-a-string"),
    pytest.param(_payload(role=["admin"]), id="role-list"),
    pytest.param(_without("sub"), id="sub-missing"),
    pytest.param(_without("role"), id="role-missing"),
    pytest.param(_without("exp"), id="exp-missing"),
    pytest.param(_payload(exp=None), id="exp-null"),
    pytest.param(_payload(exp="not-a-number"), id="exp-not-a-number"),
    pytest.param(_payload(exp=str(EXPIRY_EPOCH)), id="exp-numeric-string"),
    pytest.param(_payload(exp=10**20), id="exp-overflows-fromtimestamp"),
    pytest.param(_payload(exp=253_402_300_800), id="exp-year-10000"),
    pytest.param(_payload(exp=float("inf")), id="exp-infinite"),
    pytest.param(_payload(iat="not-a-number"), id="iat-not-a-number"),
    pytest.param(_payload(iat=EXPIRY_EPOCH), id="iat-in-the-future"),
    pytest.param(_payload(iat=10**20), id="iat-beyond-any-clock"),
    pytest.param(_payload(jti=5), id="jti-not-a-string"),
]

#: Claim sets whose ``iat`` is absent or not a number: still valid, bounded by ``exp`` alone.
UNUSABLE_IAT_PAYLOADS = [
    pytest.param(_without("iat"), id="iat-missing"),
    pytest.param(_payload(iat=True), id="iat-boolean"),
    pytest.param(_payload(iat="1234567890"), id="iat-numeric-string"),
]

#: Strings that are not a token at all.
MALFORMED_TOKENS = [
    pytest.param("", id="empty"),
    pytest.param("not.a.jwt", id="three-non-jwt-parts"),
    pytest.param("a.b", id="two-parts"),
    pytest.param("a.b.c.d", id="four-parts"),
    pytest.param("eyJhbGciOiJIUzI1NiJ9.e30.", id="empty-signature"),
    pytest.param("x" * 32, id="opaque-noise"),
]


# ------------------------------------------------------------------ module surface


def test_module_exports_exactly_the_documented_surface() -> None:
    assert sorted(jwt_module.__all__) == [
        "ACCESS_TTL",
        "ALGORITHM",
        "REFRESH_COOKIE_NAME",
        "REFRESH_TTL",
        "ROLES",
        "TokenClaims",
        "create_access_token",
        "create_refresh_token",
        "decode_token",
        "format_refresh_cookie",
        "parse_refresh_cookie",
    ]
    for name in jwt_module.__all__:
        assert hasattr(jwt_module, name), name


def test_the_lifetimes_and_algorithm_are_the_published_contract() -> None:
    assert timedelta(minutes=15) == ACCESS_TTL
    assert timedelta(days=7) == REFRESH_TTL
    assert ALGORITHM == "HS256"
    assert frozenset({"admin", "operator", "viewer"}) == ROLES
    assert frozenset(ROLE_VOCABULARY) == ROLES
    assert REFRESH_COOKIE_NAME == "fleetview_refresh"
    assert set(REFRESH_COOKIE_NAME) <= frozenset(string.ascii_letters + string.digits + "_-")


# -------------------------------------------------------------------- scheme separation


def test_the_session_and_agent_schemes_share_no_verifier_or_helper() -> None:
    """AAP 0.3.2: agent tokens and dashboard sessions are separate authentication schemes.

    The agent side — that ``app.security.tokens`` can mint and verify nothing a session can
    present — is owned by ``test_tokens.py``. This asserts the other direction: the dashboard
    module carries no host-token helper, and the two verifiers are distinct callables, so a
    credential minted by one scheme is never checked by the other's code.
    """
    for name in (
        "AGENT_TOKEN_BYTES",
        "AgentAuthFailureTracker",
        "auth_failures",
        "mint_agent_token",
        "verify_agent_token",
    ):
        assert not hasattr(jwt_module, name), name
        assert name not in jwt_module.__all__, name
    assert decode_token is not tokens.verify_agent_token


# ------------------------------------------------------------------ create_access_token


@pytest.mark.parametrize("role", sorted(ROLES))
def test_create_access_token_round_trips_every_role(role: str, now: datetime) -> None:
    token, expires_in = create_access_token(42, role, now=now)

    claims = decode_token(token)

    assert isinstance(claims, TokenClaims)
    assert claims.user_id == 42
    assert claims.role == role
    assert claims.jti
    assert claims.jti.isascii()
    assert claims.issued_at == now
    assert claims.expires_at == now + ACCESS_TTL
    assert expires_in == 900
    assert expires_in == int(ACCESS_TTL.total_seconds())


def test_two_tokens_minted_at_the_same_moment_differ_only_in_their_jti(
    now: datetime,
) -> None:
    first, _ = create_access_token(7, "viewer", now=now)
    second, _ = create_access_token(7, "viewer", now=now)

    first_claims = decode_token(first)
    second_claims = decode_token(second)

    assert first != second
    assert first_claims.jti != second_claims.jti
    assert first_claims.issued_at == second_claims.issued_at
    assert first_claims.expires_at == second_claims.expires_at


def test_create_access_token_defaults_to_the_current_utc_time() -> None:
    token, expires_in = create_access_token(7, "viewer")

    claims = decode_token(token)

    assert expires_in == 900
    assert claims.expires_at - claims.issued_at == ACCESS_TTL


def test_create_access_token_converts_an_aware_non_utc_time(now: datetime) -> None:
    shifted = now.astimezone(timezone(timedelta(hours=2)))

    token, _ = create_access_token(7, "operator", now=shifted)

    claims = decode_token(token)
    assert claims.issued_at == now.astimezone(UTC)
    assert claims.expires_at == now.astimezone(UTC) + ACCESS_TTL


@pytest.mark.parametrize("user_id", [0, -1, -100])
def test_create_access_token_refuses_a_non_positive_user_id(user_id: int) -> None:
    with pytest.raises(ValueError) as excinfo:
        create_access_token(user_id, "admin")

    assert str(excinfo.value) == "user_id must be a positive integer"


@pytest.mark.parametrize("user_id", [MAX_BIGINT + 1, 2**63, 2**64])
def test_create_access_token_refuses_a_user_id_above_the_bigint_ceiling(user_id: int) -> None:
    with pytest.raises(ValueError) as excinfo:
        create_access_token(user_id, "admin")

    assert str(excinfo.value) == f"user_id must be at most {MAX_BIGINT}"


def test_create_access_token_round_trips_the_largest_bigint_user_id(now: datetime) -> None:
    token, _ = create_access_token(MAX_BIGINT, "admin", now=now)

    claims = decode_token(token)
    assert claims.user_id == MAX_BIGINT


@pytest.mark.parametrize("role", ["root", "", "ADMIN", " admin", "administrator"])
def test_create_access_token_refuses_a_role_outside_roles(role: str) -> None:
    with pytest.raises(ValueError) as excinfo:
        create_access_token(7, role)

    assert str(excinfo.value) == f"role must be one of {sorted(ROLES)}"


def test_create_access_token_refuses_a_naive_time() -> None:
    naive = datetime(2026, 5, 4, 10, 15, 30)

    with pytest.raises(ValueError) as excinfo:
        create_access_token(7, "admin", now=naive)

    assert str(excinfo.value) == "datetime must be timezone-aware (UTC)"


def test_create_access_token_refuses_a_time_with_no_utc_offset() -> None:
    offsetless = datetime(2026, 5, 4, 10, 15, 30, tzinfo=_NoOffset())

    with pytest.raises(ValueError) as excinfo:
        create_access_token(7, "admin", now=offsetless)

    assert str(excinfo.value) == "datetime must be timezone-aware (UTC)"


# ------------------------------------------------------------------------ decode_token


def test_decode_token_returns_the_claims_the_signed_payload_carries() -> None:
    claims = decode_token(_signed(_payload()))

    assert claims == TokenClaims(
        user_id=7,
        role="admin",
        jti="jti-0123456789abcdef",
        issued_at=HISTORIC_EXPIRY,
        expires_at=LIVE_EXPIRY,
    )


def test_decode_token_reports_an_expired_token_as_expired() -> None:
    # Signed at a fixed moment in 2020, so its 15-minute lifetime ended long ago.
    token, _ = create_access_token(7, "viewer", now=HISTORIC_EXPIRY)

    _assert_refused(token, EXPIRED_MESSAGE)


def test_decode_token_refuses_a_token_signed_with_another_secret() -> None:
    _assert_refused(_signed(_payload(), secret=OTHER_SECRET), INVALID_MESSAGE)


@pytest.mark.parametrize(
    "algorithm",
    [
        pytest.param("none", id="alg-none"),
        pytest.param("HS384", id="alg-hs384"),
        pytest.param("HS512", id="alg-hs512"),
    ],
)
def test_decode_token_refuses_a_token_signed_with_another_algorithm(algorithm: str) -> None:
    _assert_refused(_signed(_payload(), algorithm=algorithm), INVALID_MESSAGE)


@pytest.mark.parametrize(
    "algorithm",
    [pytest.param("RS256", id="alg-rs256"), pytest.param("ES256", id="alg-es256")],
)
def test_decode_token_refuses_an_asymmetric_algorithm_header(algorithm: str) -> None:
    _assert_refused(_with_header_algorithm(algorithm, _payload()), INVALID_MESSAGE)


@pytest.mark.parametrize("payload", REJECTED_PAYLOADS)
def test_decode_token_refuses_a_payload_that_carries_an_unusable_claim(
    payload: dict[str, Any],
) -> None:
    _assert_refused(_signed(payload), INVALID_MESSAGE)


def test_decode_token_accepts_the_largest_bigint_user_id() -> None:
    claims = decode_token(_signed(_payload(sub=str(MAX_BIGINT))))

    assert claims.user_id == MAX_BIGINT


@pytest.mark.parametrize("token", MALFORMED_TOKENS)
def test_decode_token_refuses_a_string_that_is_not_a_token(token: str) -> None:
    _assert_refused(token, INVALID_MESSAGE)


@pytest.mark.parametrize(
    "token",
    [
        pytest.param(None, id="none"),
        pytest.param(7, id="integer"),
        pytest.param(3.5, id="float"),
        pytest.param(True, id="boolean"),
        pytest.param(b"bytes-not-a-token", id="bytes"),
        pytest.param(["a", "b", "c"], id="list"),
        pytest.param({"sub": "7"}, id="mapping"),
    ],
)
def test_decode_token_refuses_an_input_that_is_not_a_string(token: object) -> None:
    # A caller forwarding an unset header value reaches here with None; whatever the type,
    # the module answers its one 401 refusal instead of letting a TypeError escape as a 500.
    with pytest.raises(AppError) as excinfo:
        decode_token(token)  # type: ignore[arg-type]

    error = excinfo.value
    assert error.code is ErrorCode.unauthorized
    assert error.status_code == 401
    assert error.message == INVALID_MESSAGE


def test_decode_token_refuses_a_token_whose_signature_does_not_match() -> None:
    token = _signed(_payload())
    header, body, signature = token.split(".")
    substituted = _signed(_payload(sub="1")).split(".")[1]
    flipped = signature[:-1] + ("A" if signature[-1] != "A" else "B")

    for tampered in (
        f"{header}.{body}.{signature[:-4]}",
        f"{header}.{body}.{flipped}",
        f"{header}.{substituted}.{signature}",
    ):
        _assert_refused(tampered, INVALID_MESSAGE)


@pytest.mark.parametrize("payload", UNUSABLE_IAT_PAYLOADS)
def test_decode_token_derives_the_issue_time_when_iat_is_unusable(
    payload: dict[str, Any],
) -> None:
    claims = decode_token(_signed(payload))

    assert claims.expires_at == LIVE_EXPIRY
    assert claims.issued_at == LIVE_EXPIRY - ACCESS_TTL


def test_decode_token_accepts_fractional_numeric_dates() -> None:
    claims = decode_token(_signed(_payload(iat=1.5, exp=float(EXPIRY_EPOCH))))

    assert claims.issued_at == datetime(1970, 1, 1, 0, 0, 1, 500000, tzinfo=UTC)
    assert claims.expires_at == LIVE_EXPIRY


def test_decode_token_keeps_a_string_jti() -> None:
    claims = decode_token(_signed(_payload(jti="token-identifier")))

    assert claims.jti == "token-identifier"


def test_decode_token_returns_an_empty_jti_when_the_claim_is_absent() -> None:
    claims = decode_token(_signed(_without("jti")))

    assert claims.jti == ""


def test_token_claims_are_frozen_and_slotted() -> None:
    claims = decode_token(_signed(_payload()))

    with pytest.raises(FrozenInstanceError):
        claims.user_id = 8  # type: ignore[misc]
    assert not hasattr(claims, "__dict__")


def test_the_signing_key_is_read_from_the_settings_on_every_call(
    monkeypatch: pytest.MonkeyPatch, now: datetime
) -> None:
    token, _ = create_access_token(7, "admin", now=now)
    assert decode_token(token).user_id == 7

    monkeypatch.setattr(
        jwt_module, "get_settings", lambda: SimpleNamespace(jwt_secret=OTHER_SECRET)
    )

    _assert_refused(token, INVALID_MESSAGE)
    assert decode_token(_signed(_payload(), secret=OTHER_SECRET)).user_id == 7


# ------------------------------------------------------------------ create_refresh_token


def test_create_refresh_token_returns_a_high_entropy_url_safe_secret() -> None:
    first = create_refresh_token(7)
    second = create_refresh_token(7)

    assert first != second
    assert len(first) == len(second) == REFRESH_SECRET_LENGTH
    assert set(first) <= URLSAFE_ALPHABET
    assert "." not in first


@pytest.mark.parametrize("session_id", [0, -1, -42])
def test_create_refresh_token_refuses_a_non_positive_session_id(session_id: int) -> None:
    with pytest.raises(ValueError) as excinfo:
        create_refresh_token(session_id)

    assert str(excinfo.value) == "session_id must be a positive integer"


def test_create_refresh_token_accepts_the_largest_bigint_session_id() -> None:
    secret = create_refresh_token(MAX_BIGINT)

    assert len(secret) == REFRESH_SECRET_LENGTH
    assert set(secret) <= URLSAFE_ALPHABET
    assert "." not in secret


@pytest.mark.parametrize("session_id", [MAX_BIGINT + 1, 2**63, 2**64])
def test_create_refresh_token_refuses_a_session_id_above_the_bigint_ceiling(
    session_id: int,
) -> None:
    with pytest.raises(ValueError) as excinfo:
        create_refresh_token(session_id)

    assert str(excinfo.value) == f"session_id must be at most {MAX_BIGINT}"


# ----------------------------------------------- format_refresh_cookie / parse_refresh_cookie


def test_format_refresh_cookie_composes_a_value_that_parses_back() -> None:
    secret = create_refresh_token(42)

    cookie = format_refresh_cookie(42, secret)

    assert cookie == f"42.{secret}"
    assert parse_refresh_cookie(cookie) == (42, secret)


def test_format_refresh_cookie_accepts_the_largest_bigint_session_id() -> None:
    cookie = format_refresh_cookie(MAX_BIGINT, "abc")

    assert cookie == f"{MAX_BIGINT}.abc"
    assert parse_refresh_cookie(cookie) == (MAX_BIGINT, "abc")


@pytest.mark.parametrize(
    ("session_id", "secret", "message"),
    [
        pytest.param(0, "abc", "session_id must be a positive integer", id="session-zero"),
        pytest.param(-1, "abc", "session_id must be a positive integer", id="session-negative"),
        pytest.param(
            MAX_BIGINT + 1,
            "abc",
            f"session_id must be at most {MAX_BIGINT}",
            id="session-one-past-bigint",
        ),
        pytest.param(
            2**63,
            "abc",
            f"session_id must be at most {MAX_BIGINT}",
            id="session-two-to-the-63",
        ),
        pytest.param(
            7,
            "",
            "refresh secret must be non-empty and must not contain '.'",
            id="empty-secret",
        ),
        pytest.param(
            7,
            "a.b",
            "refresh secret must be non-empty and must not contain '.'",
            id="secret-with-a-dot",
        ),
    ],
)
def test_format_refresh_cookie_refuses_a_malformed_pair(
    session_id: int, secret: str, message: str
) -> None:
    with pytest.raises(ValueError) as excinfo:
        format_refresh_cookie(session_id, secret)

    assert str(excinfo.value) == message


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("", id="empty"),
        pytest.param("abc", id="no-separator"),
        pytest.param("7", id="id-only"),
        pytest.param("x.y", id="non-numeric-id"),
        pytest.param("7.", id="empty-secret"),
        pytest.param(".abc", id="empty-id"),
        pytest.param("7.a.b", id="second-separator"),
        pytest.param("0.abc", id="zero-id"),
        pytest.param("-1.abc", id="negative-id"),
        pytest.param("+1.abc", id="signed-id"),
        pytest.param(" 7.abc", id="space-padded-id"),
        pytest.param("\u0661.abc", id="non-ascii-digits"),
        pytest.param("\uff17.abc", id="fullwidth-digit"),
        pytest.param(f"{MAX_BIGINT + 1}.abc", id="id-one-past-bigint"),
        pytest.param("9" * 4300 + ".abc", id="id-at-int-string-limit-past-bigint"),
        pytest.param("9" * 4301 + ".abc", id="id-past-int-string-limit"),
    ],
)
def test_parse_refresh_cookie_refuses_a_malformed_value(value: str) -> None:
    with pytest.raises(AppError) as excinfo:
        parse_refresh_cookie(value)

    error = excinfo.value
    assert error.code is ErrorCode.unauthorized
    assert error.status_code == 401
    assert error.message == COOKIE_MESSAGE
    if value:
        assert value not in error.message


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param("7.abc", (7, "abc"), id="single-digit-id"),
        pytest.param("1.abc", (1, "abc"), id="smallest-positive-id"),
        pytest.param("42.abc", (42, "abc"), id="multi-digit-id"),
        pytest.param(f"{MAX_BIGINT}.abc", (MAX_BIGINT, "abc"), id="largest-bigint-id"),
        pytest.param(
            f"7.{'a' * REFRESH_SECRET_LENGTH}",
            (7, "a" * REFRESH_SECRET_LENGTH),
            id="full-length-secret",
        ),
    ],
)
def test_parse_refresh_cookie_accepts_a_well_formed_value(
    value: str, expected: tuple[int, str]
) -> None:
    assert parse_refresh_cookie(value) == expected
