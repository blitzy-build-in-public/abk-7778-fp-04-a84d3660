"""Unit tests for ``app.security.passwords``: argon2id hashing of stored credentials.

The three public functions are the whole of the control plane's at-rest treatment of
user passwords, refresh-token secrets and peppered agent tokens (plan 0.7.1): the
encoding is argon2id, every call draws a fresh salt, the plaintext is never logged or
embedded in the result, a mismatch and a corrupt stored row are both a plain ``False``
from ``verify_password``, and anything it cannot verify is reported by ``needs_rehash``
as a row to upgrade rather than an exception for the caller to handle.

argon2 salts are random, so no test asserts a hash as literal text. The suite pins the
relations the module and function docstrings state -- the ``$argon2id$`` encoding and
its parameters, a distinct salt per call, the exact-password match, and the parameters
``needs_rehash`` compares -- and builds each shared hash once in a module-scope fixture
so the argon2 work is not repeated for every assertion.
"""

from __future__ import annotations

import logging
from collections.abc import Callable

import pytest
from argon2 import PasswordHasher, Type, extract_parameters

from app.security import passwords
from app.security.passwords import hash_password, needs_rehash, verify_password

SECRET = "correct horse battery staple"
UNICODE_SECRET = "pässwörd ☃"
LONG_SECRET = "L" * 512
SPACED_SECRET = "  spaces, punctuation: and an escaped\ttab!  "

# One hasher per parameter ``needs_rehash`` compares with the module's own: time and
# memory cost, parallelism, digest length, salt length and algorithm.
_WEAKER_HASHERS: dict[str, PasswordHasher] = {
    "time-cost-1": PasswordHasher(type=Type.ID, time_cost=1),
    "memory-cost-1024": PasswordHasher(type=Type.ID, memory_cost=1024),
    "parallelism-1": PasswordHasher(type=Type.ID, parallelism=1),
    "hash-len-16": PasswordHasher(type=Type.ID, hash_len=16),
    "salt-len-8": PasswordHasher(type=Type.ID, salt_len=8),
    "argon2i": PasswordHasher(type=Type.I),
}
WEAKER_LABELS = tuple(_WEAKER_HASHERS)


def _salt(encoded: str) -> str:
    """Return the base64 salt field of an encoded argon2 hash."""
    return encoded.split("$")[4]


@pytest.fixture(scope="module")
def hashed_secret() -> str:
    """An argon2id hash of ``SECRET``, shared by the read-only verification tests."""
    return hash_password(SECRET)


@pytest.fixture(scope="module")
def other_hashed_secret() -> str:
    """An argon2id hash of ``UNICODE_SECRET``: the same hasher, a different password."""
    return hash_password(UNICODE_SECRET)


@pytest.fixture(scope="module")
def weaker_hashes() -> dict[str, str]:
    """``SECRET`` hashed once by each hasher in ``_WEAKER_HASHERS``.

    Module-scoped because ``parallelism=1`` alone costs about a quarter of a second and
    the other parameter sets cost tens of milliseconds each.
    """
    return {label: hasher.hash(SECRET) for label, hasher in _WEAKER_HASHERS.items()}


# ------------------------------------------------------------------ module surface


def test_module_exports_exactly_the_three_public_functions() -> None:
    assert sorted(passwords.__all__) == ["hash_password", "needs_rehash", "verify_password"]


@pytest.mark.parametrize("name", ["hash_password", "needs_rehash", "verify_password"])
def test_every_exported_name_is_a_callable_on_the_module(name: str) -> None:
    assert callable(getattr(passwords, name))


# --------------------------------------------------------------------- hash_password


def test_hash_password_returns_an_ascii_argon2id_encoding() -> None:
    encoded = hash_password(SECRET)

    assert encoded.startswith("$argon2id$")
    assert encoded.isascii()
    parameters = extract_parameters(encoded)
    assert parameters.type is Type.ID
    assert parameters.version == 19
    # The shipped hasher's salt and digest sizes.
    assert parameters.salt_len == 16
    assert parameters.hash_len == 32


def test_hash_password_draws_a_fresh_salt_per_call() -> None:
    first = hash_password(SECRET)
    second = hash_password(SECRET)

    assert first != second
    assert _salt(first) != _salt(second)
    assert verify_password(SECRET, first) is True
    assert verify_password(SECRET, second) is True


@pytest.mark.parametrize(
    ("secret", "mutant"),
    [
        pytest.param("", " ", id="empty"),
        pytest.param(UNICODE_SECRET, "pässwörd ☄", id="unicode"),
        pytest.param(LONG_SECRET, LONG_SECRET[:-1], id="512-characters"),
        pytest.param(SPACED_SECRET, SPACED_SECRET[:-1] + "?", id="spaces-and-punctuation"),
    ],
)
def test_round_trip_accepts_the_exact_password_and_refuses_a_one_character_change(
    secret: str, mutant: str
) -> None:
    encoded = hash_password(secret)

    assert verify_password(secret, encoded) is True
    assert verify_password(mutant, encoded) is False


def test_hashes_never_embed_the_plaintext(hashed_secret: str, other_hashed_secret: str) -> None:
    for secret, encoded in ((SECRET, hashed_secret), (UNICODE_SECRET, other_hashed_secret)):
        assert secret not in encoded
        assert encoded.isascii()


def test_hashing_and_verifying_log_nothing(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.DEBUG):
        encoded = hash_password(SECRET)
        assert verify_password(SECRET, encoded) is True
        assert verify_password(SECRET + "x", encoded) is False

    assert caplog.records == []


# ------------------------------------------------------------------- verify_password


def test_verify_password_accepts_the_exact_password(hashed_secret: str) -> None:
    assert verify_password(SECRET, hashed_secret) is True


@pytest.mark.parametrize(
    "candidate",
    [
        pytest.param("correct horse battery stapl3", id="same-length-different"),
        pytest.param(SECRET + " ", id="trailing-space"),
        pytest.param(SECRET + "\n", id="trailing-newline"),
        pytest.param(SECRET[:-1], id="truncated"),
        pytest.param("", id="empty"),
    ],
)
def test_verify_password_refuses_any_other_password(hashed_secret: str, candidate: str) -> None:
    assert verify_password(candidate, hashed_secret) is False


def test_verify_password_refuses_a_hash_minted_from_another_password(
    other_hashed_secret: str,
) -> None:
    assert verify_password(SECRET, other_hashed_secret) is False


def test_verify_password_treats_a_swapped_argument_order_as_a_mismatch(
    hashed_secret: str,
) -> None:
    # The documented order is (password, hash): the hash offered as the password and the
    # password offered as the stored hash can only fail, and must fail without raising.
    assert verify_password(hashed_secret, SECRET) is False


@pytest.mark.parametrize(
    "stored",
    [
        pytest.param("", id="empty"),
        pytest.param("   ", id="spaces"),
        pytest.param("not-a-hash", id="not-a-hash"),
        pytest.param("cGFzc3dvcmQ=", id="base64-junk"),
        pytest.param("$argon2id$", id="algorithm-prefix-only"),
        pytest.param("$argon2id$v=19$m=65536,t=3,p=4$c29tZXNhbHQ", id="no-digest-field"),
        pytest.param(
            "$argon2id$v=19$m=65536,t=3,p=4$c29tZXNhbHQ=$not*base64!",
            id="bad-base64-digest",
        ),
        pytest.param(
            "$argon2id$v=19$m=65536,t=3,p=4$YWJj$PQeztT/MJ9IMj89JizS5Y6kEpM77AzOcVj1mvidwRnM",
            id="three-byte-salt",
        ),
        pytest.param(
            "$argon2id$v=19$m=0,t=3,p=4$c29tZXNhbHQxMjM0NTY3OA$dxITnTIyCk6rRq4Hc/2fMQ",
            id="zero-memory-cost",
        ),
        pytest.param(
            "$argon2id$v=99$m=65536,t=3,p=4$c29tZXNhbHQxMjM0NTY3OA$dxITnTIyCk6rRq4Hc/2fMQ",
            id="unknown-version",
        ),
        pytest.param(
            "$argon2xd$v=19$m=65536,t=3,p=4$c29tZXNhbHQxMjM0NTY3OA$dxITnTIyCk6rRq4Hc/2fMQ",
            id="unknown-algorithm",
        ),
        pytest.param(
            "$argon2id$m=65536,t=3,p=4$c29tZXNhbHQxMjM0NTY3OA$dxITnTIyCk6rRq4Hc/2fMQ",
            id="missing-version-field",
        ),
        pytest.param(
            "$argon2id$v=19$m=65536,t=3,p=0$c29tZXNhbHQxMjM0NTY3OA$dxITnTIyCk6rRq4Hc/2fMQ",
            id="zero-parallelism",
        ),
        pytest.param(
            "$argon2id$v=19$m=65536,t=-1,p=4$c29tZXNhbHQxMjM0NTY3OA$dxITnTIyCk6rRq4Hc/2fMQ",
            id="negative-time-cost",
        ),
        pytest.param(SECRET, id="the-password-itself"),
    ],
)
def test_verify_password_returns_false_for_an_unverifiable_hash(stored: str) -> None:
    assert verify_password(SECRET, stored) is False


@pytest.mark.parametrize(
    "damage",
    [
        pytest.param(lambda valid: valid + "\n", id="trailing-newline"),
        pytest.param(lambda valid: valid + "junk", id="trailing-junk"),
        pytest.param(lambda valid: valid[:20] + "\x00" + valid[20:], id="embedded-nul"),
        pytest.param(lambda valid: valid[:-1] + "\u00e9", id="non-ascii-digest"),
        pytest.param(
            lambda valid: "$ARGON2ID$" + valid.removeprefix("$argon2id$"),
            id="upper-case-algorithm",
        ),
    ],
)
def test_verify_password_returns_false_for_a_damaged_valid_hash(
    hashed_secret: str, damage: Callable[[str], str]
) -> None:
    assert verify_password(SECRET, damage(hashed_secret)) is False


# ---------------------------------------------------------------------- needs_rehash


def test_needs_rehash_is_false_for_a_fresh_hash(hashed_secret: str) -> None:
    assert needs_rehash(hashed_secret) is False


@pytest.mark.parametrize("label", WEAKER_LABELS)
def test_needs_rehash_flags_a_hash_made_with_other_parameters(
    weaker_hashes: dict[str, str], label: str
) -> None:
    weak_hash = weaker_hashes[label]

    assert verify_password(SECRET, weak_hash) is True
    assert needs_rehash(weak_hash) is True


@pytest.mark.parametrize(
    "candidate",
    [
        pytest.param("", id="empty"),
        pytest.param("not-a-hash", id="not-a-hash"),
        pytest.param(SECRET, id="plaintext"),
        pytest.param(UNICODE_SECRET, id="non-ascii"),
        pytest.param("$argon2id$v=19$m=65536,t=3,p=4$", id="truncated-after-parameters"),
    ],
)
def test_needs_rehash_reports_an_unparseable_hash_as_needing_a_rehash(candidate: str) -> None:
    assert needs_rehash(candidate) is True


# --------------------------------------------------------------------------- rotation


def test_rotation_flow_replaces_a_weak_hash_after_it_verifies(
    weaker_hashes: dict[str, str],
) -> None:
    old_hash = weaker_hashes["time-cost-1"]

    assert verify_password(SECRET, old_hash) is True
    assert needs_rehash(old_hash) is True

    replacement = hash_password(SECRET)

    assert verify_password(SECRET, replacement) is True
    assert needs_rehash(replacement) is False
    # Swapping the stored value is the caller's step: until then the old row verifies.
    assert verify_password(SECRET, old_hash) is True
