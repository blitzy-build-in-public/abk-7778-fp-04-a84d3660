"""Dashboard session tokens: the 15-minute access JWT and the 7-day refresh secret.

Two credentials leave this module, and each one belongs to a single surface.

The *access token* is a signed HS256 web token carrying ``sub`` (the user id as
a string), ``role``, ``iat``, ``exp`` and ``jti``. The login and refresh routes
return it as ``{access_token, expires_in}``, with the lifetime
:func:`create_access_token` reports, and an HTTP route accepts it only as an
``Authorization: Bearer`` header. No socket accepts an access token: a browser
WebSocket authenticates with the single-use ticket the stream-ticket endpoint
mints (plan 0.7.3), so this module deliberately offers nothing a socket could
verify.

The *refresh credential* is not a token. ``sessions`` stores ``refresh_hash`` as
an argon2id hash, which is salted per row and therefore cannot be looked up by
value, so the cookie carries the session id beside the secret:
``<session_id>.<secret>``. :func:`create_refresh_token` mints only the secret;
the caller hashes it with ``app.security.passwords.hash_password`` and never
stores the plaintext. :func:`format_refresh_cookie` and :func:`parse_refresh_cookie`
are the only encoder and decoder of that cookie value, and the cookie itself is
set by the auth routes with ``HttpOnly`` (no script access), ``SameSite=Lax``
(withheld from cross-site posts, sent on the same-origin refresh call),
``Secure`` and ``path=/api/v1`` (or ``/``, which covers the same URLs). The
path has to reach the browser sockets as well as the auth routes:
``app.api.deps._socket_user`` identifies the caller of ``/api/v1/stream``,
``/api/v1/logs/tail``, the container-log socket and the terminal socket from
this cookie on the WebSocket handshake, and a browser never sends a cookie
whose path excludes the socket URL, so the narrower ``/api/v1/auth`` would
refuse every browser socket with ``4401``. The cookie is no bearer credential
for an HTTP route at any path: :func:`app.api.deps.get_current_user` reads only
the ``Authorization`` header.

The two lifetimes are the product's contract (plan 0.3.2: a 15-minute access
token and a 7-day refresh session), not tuning knobs: a client may treat them
as fixed, and :data:`REFRESH_TTL` is the value the caller adds to the session
row's ``expires_at``.

Nothing here reads the environment at import time: the signing key is fetched
from :func:`app.settings.get_settings` inside :func:`_secret` on every call, so
the module imports in an image build with no configuration and a test can point
it at another key. Nothing here logs, and no refusal repeats the token, the
secret or a claim value.
"""

from __future__ import annotations

import secrets
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Final

# PyJWT is aliased because this module is itself named ``jwt``: a bare
# ``jwt.decode`` at a call site would be ambiguous about which package it meant,
# so the third-party library is ``pyjwt`` everywhere below.
import jwt as pyjwt
from jwt import ExpiredSignatureError, InvalidTokenError

from app.schemas.common import AppError, ErrorCode

# Aliased on import so this module's own :data:`ROLES` name reads as the set
# form it exports, while the single declaration in ``app.schemas.users`` keeps
# the name it is known by there.
from app.schemas.users import ROLES as _ROLE_VOCABULARY
from app.settings import get_settings

__all__ = [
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

# One symmetric algorithm and one key: the control plane signs and verifies its
# own access tokens, so there is no key distribution to design. It is pinned in
# both directions -- ``encode`` signs with it and ``decode`` accepts only it --
# which is what makes ``alg: none`` and any RS/HS confusion a decode failure.
ALGORITHM: Final[str] = "HS256"

# Plan 0.3.2: "15-minute access JWT + 7-day refresh token in an HttpOnly cookie".
# A short access token bounds what a leaked token is worth; a seven-day refresh
# keeps an operator signed in across a working week without a password prompt.
ACCESS_TTL: Final[timedelta] = timedelta(minutes=15)
REFRESH_TTL: Final[timedelta] = timedelta(days=7)

# Kept beside the lifetimes so the auth routes and this module cannot disagree
# about what the browser stores.
REFRESH_COOKIE_NAME: Final[str] = "fleetview_refresh"

# Every value ``users.role`` may hold (plan 0.7.2), derived from the single
# declaration in ``app.schemas.users`` rather than restated: a role added or
# renamed there reaches this module's checks with no second literal to edit.
# The set form is what the two call sites below need -- `role not in ROLES` in
# :func:`create_access_token` and :func:`decode_token` is a membership test --
# and a ``frozenset`` is immutable and O(1) to probe, so no caller can widen it
# and no scan of a tuple stands between a token and its refusal.
#
# A token carrying anything else is refused at decode rather than passed
# downstream: the role is a claim we signed, so an unexpected one means a defect
# or a forged token, never a role for ``require_role`` to interpret.
ROLES: Final[frozenset[str]] = frozenset(_ROLE_VOCABULARY)

# The largest value a bigint id column can hold: ``users.id`` and ``sessions.id`` are both
# PostgreSQL bigints, so a ``sub`` or a refresh cookie's session id above this ceiling names
# no row and is refused.
_MAX_BIGINT: Final[int] = 2**63 - 1

# How many decimal digits that ceiling spells. A ``sub`` or session id whose digits run longer
# than this is refused before ``int()`` sees it: CPython caps integer-string conversion at 4300
# digits and raises its own ValueError past that, which would escape :func:`decode_token` and
# :func:`parse_refresh_cookie` as an unhandled 500 instead of the uniform 401 refusal they
# promise.
_MAX_BIGINT_DIGITS: Final[int] = len(str(_MAX_BIGINT))


@dataclass(frozen=True, slots=True)
class TokenClaims:
    """The verified contents of an access token, as the API's auth dependency reads them.

    The attribute names are the contract with ``app/api/deps.py``: it loads the
    user row by ``user_id``, rejects an inactive user, and hands ``role`` to
    ``require_role``. ``jti`` and the two timestamps identify an individual
    token in an audit record; ``expires_at`` is what tells a client when to
    refresh.

    Frozen and slotted because this is the result of verification: a caller must
    not be able to edit a claim, and one instance exists per authenticated
    request.
    """

    user_id: int
    role: str
    jti: str
    issued_at: datetime
    expires_at: datetime


def _secret() -> str:
    """Return the HS256 signing key from the process configuration.

    Read on every call, never at import time and never cached in a module
    global: the module has to import without an environment, the configuration
    is validated once by :mod:`app.settings`, and a test can substitute another
    key to prove that a token signed under a different secret is refused.
    """
    return get_settings().jwt_secret


def _unauthorized(message: str) -> AppError:
    """Return the single failure this module raises: the caller is not authenticated."""
    return AppError(code=ErrorCode.unauthorized, message=message, status_code=401)


def _as_utc(moment: datetime) -> datetime:
    """Return ``moment`` in UTC, refusing a naive value.

    A naive datetime is not a UTC one: converting it to an epoch second would
    silently read it in the process's local time, so a caller that forgot
    ``tz=UTC`` would shift every expiry by the host's offset. Raising here turns
    that into a loud programming error at the call that made the mistake.
    """
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ValueError("datetime must be timezone-aware (UTC)")
    return moment.astimezone(UTC)


def _epoch_seconds(moment: datetime) -> int:
    """Return whole seconds since the Unix epoch; a JWT NumericDate is an integer."""
    return int(moment.timestamp())


def _from_epoch_seconds(value: object) -> datetime | None:
    """Read a NumericDate claim, or ``None`` when the claim is not a usable number."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        return datetime.fromtimestamp(value, tz=UTC)
    except (OverflowError, OSError, ValueError):
        return None


def _parse_user_id(value: object) -> int:
    """Read the ``sub`` claim as the positive integer that ``users.id`` is.

    PyJWT has already refused a token whose ``sub`` is not a string, so what is
    left to check is that the string is the canonical decimal spelling of a
    positive integer -- the only form :func:`create_access_token` writes. Anything
    else (empty, negative, zero, padded with spaces or with leading zeros such as
    ``"07"``, non-ASCII digits, ``"not-an-int"``) is a token this API will not act
    on: one id has one spelling, so a claim that parses to an existing id under
    another spelling is refused rather than aliased onto it.

    The id must also fit the PostgreSQL bigint that ``users.id`` is. The digit
    count is checked before ``int()``, because a longer string would raise
    CPython's integer-string conversion ValueError rather than this module's
    refusal, and the ceiling itself is checked after it so an id that converts
    but cannot be a row is refused the same way.
    """
    if not isinstance(value, str) or not value.isascii() or not value.isdigit():
        raise _unauthorized("access token is not valid")
    # Ahead of ``int()``, so an arbitrarily long digit string is refused on its length
    # without reaching CPython's int-string conversion limit.
    if len(value) > _MAX_BIGINT_DIGITS:
        raise _unauthorized("access token is not valid")
    user_id = int(value)
    # ``isdigit()`` accepts a leading-zero spelling that denotes the same id ("07" parses to
    # 7, so the range check alone would let it through); comparing against the canonical
    # rendering ``str()`` writes is what narrows the claim to the single form the module
    # signs. The ceiling is the largest id ``users.id`` (a bigint) can hold, so a value
    # above it is no row this API could load.
    if user_id < 1 or user_id > _MAX_BIGINT or value != str(user_id):
        raise _unauthorized("access token is not valid")
    return user_id


def create_access_token(
    user_id: int,
    role: str,
    *,
    now: datetime | None = None,
) -> tuple[str, int]:
    """Sign an access token for ``user_id`` and return it with its lifetime in seconds.

    The second element is the ``expires_in`` that ``POST /api/v1/auth/login``
    and ``POST /api/v1/auth/refresh`` return (plan 0.7.3), so a client needs no
    clock of its own to know when to refresh.

    ``now`` is keyword-only and defaults to the current UTC time; tests inject
    it to sign a token that is already expired. This function is the only place
    an access token is minted, so it refuses as :class:`ValueError` the inputs
    that would put an unusable claim in the wild: a ``user_id`` below 1 or above
    the PostgreSQL bigint ceiling ``users.id`` holds (:data:`_MAX_BIGINT`, the
    domain :func:`decode_token` accepts), a naive ``now``, and a ``role``
    outside :data:`ROLES`.
    """
    if user_id < 1:
        raise ValueError("user_id must be a positive integer")
    if user_id > _MAX_BIGINT:
        raise ValueError(f"user_id must be at most {_MAX_BIGINT}")
    if role not in ROLES:
        raise ValueError(f"role must be one of {sorted(ROLES)}")
    issued_at = datetime.now(tz=UTC) if now is None else _as_utc(now)
    expires_at = issued_at + ACCESS_TTL
    payload: dict[str, Any] = {
        "sub": str(user_id),
        "role": role,
        "iat": _epoch_seconds(issued_at),
        "exp": _epoch_seconds(expires_at),
        "jti": secrets.token_hex(16),
    }
    token = pyjwt.encode(payload, _secret(), algorithm=ALGORITHM)
    return token, int((expires_at - issued_at).total_seconds())


def decode_token(token: str) -> TokenClaims:
    """Verify an access token and return the claims the API acts on.

    Verification is PyJWT's: the signature against the key from the process
    configuration, ``exp`` against the current time, and the presence of ``exp``,
    ``sub`` and ``role``. ``algorithms`` is pinned to :data:`ALGORITHM`, so a
    token naming ``none`` or any other algorithm is refused before a claim is
    read; there is no negotiation and no unverified decode path.

    Every failure -- expired, wrong key, malformed, a missing claim, a role
    outside :data:`ROLES`, a ``sub`` that is not a positive bigint -- becomes an
    :class:`~app.schemas.common.AppError` with code ``unauthorized`` and status
    401 and a fixed message that repeats nothing from the token, so no caller
    has to inspect a PyJWT exception and a refusal tells an attacker nothing
    about which check failed.
    """
    try:
        payload = pyjwt.decode(
            token,
            _secret(),
            algorithms=[ALGORITHM],
            options={"require": ["exp", "sub", "role"]},
        )
    except ExpiredSignatureError as exc:
        # The one refusal worth naming: the client's next move is to refresh.
        raise _unauthorized("access token has expired") from exc
    except InvalidTokenError as exc:
        raise _unauthorized("access token is not valid") from exc

    role = payload.get("role")
    if not isinstance(role, str) or role not in ROLES:
        raise _unauthorized("access token is not valid")
    user_id = _parse_user_id(payload.get("sub"))

    expires_at = _from_epoch_seconds(payload.get("exp"))
    if expires_at is None:
        raise _unauthorized("access token is not valid")
    issued_at = _from_epoch_seconds(payload.get("iat"))
    if issued_at is None:
        # ``iat`` is not a required claim, and a token without it is still
        # bounded by ``exp``, so derive the issue time from the lifetime it was
        # signed with rather than refuse a token that verifies.
        issued_at = expires_at - ACCESS_TTL

    jti = payload.get("jti")
    return TokenClaims(
        user_id=user_id,
        role=role,
        jti=jti if isinstance(jti, str) else "",
        issued_at=issued_at,
        expires_at=expires_at,
    )


def create_refresh_token(session_id: int) -> str:
    """Return the secret half of a refresh cookie: 32 bytes of URL-safe randomness.

    The caller hashes this value with ``app.security.passwords.hash_password``
    into ``sessions.refresh_hash`` and never stores the plaintext, so the row
    cannot be replayed from a database dump. The session's seven-day life is the
    row's ``expires_at`` (:data:`REFRESH_TTL`), not a property of these
    characters.

    ``session_id`` is accepted so a caller mints the id and the secret at the
    same moment and so an unpersisted session cannot be handed a credential;
    the id travels in the cookie beside the secret
    (:func:`format_refresh_cookie`) because an argon2id hash cannot be looked up
    by the secret it was made from. It must fit the PostgreSQL bigint that
    ``sessions.id`` is -- 1 to :data:`_MAX_BIGINT`, the domain
    :func:`parse_refresh_cookie` accepts -- so a secret is never minted for an
    id the cookie parser would refuse.
    """
    if session_id < 1:
        raise ValueError("session_id must be a positive integer")
    if session_id > _MAX_BIGINT:
        raise ValueError(f"session_id must be at most {_MAX_BIGINT}")
    return secrets.token_urlsafe(32)


def format_refresh_cookie(session_id: int, secret: str) -> str:
    """Compose the cookie value ``<session_id>.<secret>``.

    Composed here, beside :func:`parse_refresh_cookie`, so the pair round-trips
    by construction: ``session_id`` is held to the same 1 to :data:`_MAX_BIGINT`
    domain the parser accepts (the PostgreSQL bigint ``sessions.id`` is), so a
    value composed here is one the parser returns unchanged. The separator is a
    dot, which ``secrets.token_urlsafe`` never produces, and a secret containing
    one is refused for the same reason: the split can then only mean one thing.

    The cookie's attributes belong to the auth routes: ``HttpOnly``,
    ``SameSite=Lax``, ``Secure`` and ``path=/api/v1`` (or ``/``). The path must
    cover the browser sockets, whose handshake ``app.api.deps._socket_user``
    identifies the caller from this same cookie -- ``/api/v1/auth`` alone would
    refuse every one of them with ``4401``. At any path the cookie is no HTTP
    credential: :func:`app.api.deps.get_current_user` reads only the
    ``Authorization`` header.
    """
    if session_id < 1:
        raise ValueError("session_id must be a positive integer")
    if session_id > _MAX_BIGINT:
        raise ValueError(f"session_id must be at most {_MAX_BIGINT}")
    if not secret or "." in secret:
        raise ValueError("refresh secret must be non-empty and must not contain '.'")
    return f"{session_id}.{secret}"


def parse_refresh_cookie(value: str) -> tuple[int, str]:
    """Split a refresh cookie into ``(session_id, secret)``.

    The value is attacker-controlled input arriving in a request header, so
    every malformed shape -- empty, no separator, a second separator, a
    non-numeric or non-positive id, an empty secret, an id above the PostgreSQL
    bigint ceiling ``sessions.id`` is, a digit run longer than CPython can
    convert -- is refused with ``unauthorized`` and status 401. Splitting on the
    first dot keeps the id's boundary unambiguous, and refusing a dot in the
    remainder gives the value exactly two parts. The digit count is checked
    before ``int()``, as :func:`_parse_user_id` does it: past CPython's
    integer-string conversion limit ``int()`` raises its own ValueError, which
    would escape as an unhandled 500 rather than the 401 refusal this function
    promises. The message repeats nothing from the cookie.
    """
    raw_session_id, separator, secret = value.partition(".")
    if not separator or not secret or "." in secret:
        raise _unauthorized("refresh cookie is not valid")
    if not raw_session_id.isascii() or not raw_session_id.isdigit():
        raise _unauthorized("refresh cookie is not valid")
    # Ahead of ``int()``, so an arbitrarily long digit string is refused on its length
    # without reaching CPython's int-string conversion limit.
    if len(raw_session_id) > _MAX_BIGINT_DIGITS:
        raise _unauthorized("refresh cookie is not valid")
    session_id = int(raw_session_id)
    # The ceiling is the largest id ``sessions.id`` (a bigint) can hold, so a value above
    # it is no row this API could load.
    if session_id < 1 or session_id > _MAX_BIGINT:
        raise _unauthorized("refresh cookie is not valid")
    return session_id, secret
