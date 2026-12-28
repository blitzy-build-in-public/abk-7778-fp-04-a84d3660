"""Unit tests for ``app.security.tokens``: per-host agent tokens and failure counting.

This module is the whole of the agent authentication scheme, which the AAP 0.4.2/0.7.3 keeps
separate from dashboard sessions: 32 bytes of OS entropy rendered URL-safe and handed back
once, stored only as ``argon2id(pepper + token)`` beside the token's last four characters,
verified against the server-side pepper on every request, and counted so that five
consecutive failures revoke the token and mark the host ``auth_failed``.

The suite pins the relations the module and function docstrings state: the 43-character
URL-safe token, the ``$argon2id$`` encoding that never contains the plaintext, both pepper
paths (an explicit keyword argument and the configured value), the quiet ``False`` for every
rejected credential — including an empty token or hash, which is refused before the pepper
is resolved — and the tracker's threshold semantics.

No test reads the environment. The pepper arrives through the keyword argument or through a
``get_settings`` stub monkeypatched onto the module, the token is random so only its
properties are asserted, and the process-wide ``auth_failures`` singleton is reset before
and after every test so no failure count leaks into another module.
"""

from __future__ import annotations

import dataclasses
import string
from collections.abc import Callable, Iterator
from types import SimpleNamespace
from typing import Any

import pytest

from app.security import jwt as session_jwt
from app.security import tokens
from app.security.tokens import (
    AGENT_TOKEN_BYTES,
    MAX_AUTH_FAILURES,
    TOKEN_LAST_FOUR,
    AgentAuthFailureTracker,
    MintedAgentToken,
    auth_failures,
    mint_agent_token,
    verify_agent_token,
)

# Assembled at run time so no credential-shaped literal sits in this file; neither value is
# a real pepper.
PEPPER = "unit-token" + "-pepper" * 6
OTHER_PEPPER = "other-token" + "-pepper" * 6

# ``secrets.token_urlsafe(32)`` renders 32 bytes as 43 unpadded base64url characters.
TOKEN_LENGTH = 43
URLSAFE_ALPHABET = frozenset(string.ascii_letters + string.digits + "-_")


def _mutate_first(token: str) -> str:
    """Replace the first character with a different character of the same alphabet."""
    return ("A" if token[0] != "A" else "B") + token[1:]


def _mutate_middle(token: str) -> str:
    """Replace one middle character with a different character of the same alphabet."""
    index = len(token) // 2
    replacement = "A" if token[index] != "A" else "B"
    return token[:index] + replacement + token[index + 1 :]


def _mutate_last(token: str) -> str:
    """Replace the final character with a different character of the same alphabet."""
    return token[:-1] + ("A" if token[-1] != "A" else "B")


#: One-character and shape mutations of a valid token, each of which must fail verification.
MUTATIONS: dict[str, Callable[[str], str]] = {
    "first-character": _mutate_first,
    "middle-character": _mutate_middle,
    "last-character": _mutate_last,
    "truncated": lambda token: token[:-1],
    "extended": lambda token: token + "A",
    "empty": lambda token: "",
}
MUTATION_LABELS = tuple(MUTATIONS)


@pytest.fixture(autouse=True)
def _clean_process_tracker() -> Iterator[None]:
    """Keep the module-singleton failure counts out of every test."""
    auth_failures.reset_all()
    try:
        yield
    finally:
        auth_failures.reset_all()


@pytest.fixture
def configured_pepper(monkeypatch: pytest.MonkeyPatch) -> str:
    """Bind ``tokens.get_settings`` to a stub carrying ``PEPPER``, never the environment."""
    monkeypatch.setattr(tokens, "get_settings", lambda: SimpleNamespace(agent_token_pepper=PEPPER))
    return PEPPER


@pytest.fixture(scope="module")
def minted() -> MintedAgentToken:
    """One token minted under ``PEPPER``, shared by the read-only verification tests.

    Module-scoped because each argon2id hash and verification costs tens of milliseconds.
    """
    return mint_agent_token(pepper=PEPPER)


# ------------------------------------------------------------------ module surface


def test_module_exports_exactly_the_documented_surface() -> None:
    assert sorted(tokens.__all__) == [
        "AGENT_TOKEN_BYTES",
        "AgentAuthFailureTracker",
        "MAX_AUTH_FAILURES",
        "MintedAgentToken",
        "auth_failures",
        "mint_agent_token",
        "verify_agent_token",
    ]
    for name in tokens.__all__:
        assert hasattr(tokens, name), name


def test_the_published_constants_are_the_values_the_plan_names() -> None:
    assert AGENT_TOKEN_BYTES == 32
    assert TOKEN_LAST_FOUR == 4
    assert MAX_AUTH_FAILURES == 5


def test_the_agent_scheme_offers_no_dashboard_session_helper() -> None:
    # AAP 0.4.2: agent authentication is a separate scheme, so nothing in this module can
    # mint or verify a session credential and an agent token cannot become a dashboard one.
    for name in (
        "create_access_token",
        "decode_token",
        "create_refresh_token",
        "format_refresh_cookie",
        "parse_refresh_cookie",
        "jwt",
    ):
        assert not hasattr(tokens, name), name
    assert tokens.verify_agent_token is not session_jwt.decode_token


# ------------------------------------------------------------------ mint_agent_token


def test_mint_agent_token_returns_the_three_forms_its_caller_needs(
    configured_pepper: str,
) -> None:
    minted = mint_agent_token()

    assert isinstance(minted, MintedAgentToken)
    assert [field.name for field in dataclasses.fields(MintedAgentToken)] == [
        "token",
        "last_four",
        "token_hash",
    ]
    assert len(minted.token) == TOKEN_LENGTH
    assert set(minted.token) <= URLSAFE_ALPHABET
    assert minted.last_four == minted.token[-TOKEN_LAST_FOUR:]
    assert minted.token_hash.startswith("$argon2id$")
    assert minted.token not in minted.token_hash


def test_minting_twice_draws_a_fresh_token_and_a_fresh_hash(configured_pepper: str) -> None:
    first = mint_agent_token()
    second = mint_agent_token()

    assert first.token != second.token
    assert first.token_hash != second.token_hash


def test_mint_reads_the_configured_pepper_when_no_pepper_is_passed(
    configured_pepper: str,
) -> None:
    from_settings = mint_agent_token()

    assert verify_agent_token(from_settings.token, from_settings.token_hash, pepper=PEPPER) is True
    assert (
        verify_agent_token(from_settings.token, from_settings.token_hash, pepper=OTHER_PEPPER)
        is False
    )


def test_an_explicit_pepper_overrides_the_configured_one(configured_pepper: str) -> None:
    explicit = mint_agent_token(pepper=OTHER_PEPPER)

    assert verify_agent_token(explicit.token, explicit.token_hash, pepper=OTHER_PEPPER) is True
    assert verify_agent_token(explicit.token, explicit.token_hash) is False


def test_an_empty_explicit_pepper_is_honoured_rather_than_falling_back(
    configured_pepper: str,
) -> None:
    # The preference in _pepper is keyed on ``is not None``: an empty configured pepper is a
    # legitimate value and must not be replaced by the configured one.
    creds = mint_agent_token(pepper="")

    assert verify_agent_token(creds.token, creds.token_hash, pepper="") is True
    assert verify_agent_token(creds.token, creds.token_hash) is False


# ----------------------------------------------------------------- verify_agent_token


def test_verify_accepts_the_minting_pepper_and_refuses_any_other(
    minted: MintedAgentToken,
) -> None:
    assert verify_agent_token(minted.token, minted.token_hash, pepper=PEPPER) is True
    assert verify_agent_token(minted.token, minted.token_hash, pepper=OTHER_PEPPER) is False


def test_verify_reads_the_configured_pepper_when_no_pepper_is_passed(
    configured_pepper: str, minted: MintedAgentToken
) -> None:
    assert verify_agent_token(minted.token, minted.token_hash) is True


@pytest.mark.parametrize("label", MUTATION_LABELS)
def test_verify_refuses_a_token_that_differs_from_the_minted_one(
    minted: MintedAgentToken, label: str
) -> None:
    mutant = MUTATIONS[label](minted.token)

    assert mutant != minted.token
    assert verify_agent_token(mutant, minted.token_hash, pepper=PEPPER) is False


def test_verify_refuses_a_token_belonging_to_another_host(minted: MintedAgentToken) -> None:
    other = mint_agent_token(pepper=PEPPER)

    assert other.token != minted.token
    assert verify_agent_token(other.token, minted.token_hash, pepper=PEPPER) is False


def test_an_empty_token_or_hash_is_refused_without_resolving_the_pepper(
    monkeypatch: pytest.MonkeyPatch, minted: MintedAgentToken
) -> None:
    def _unreachable() -> Any:
        raise AssertionError("get_settings must not be resolved for an empty credential")

    monkeypatch.setattr(tokens, "get_settings", _unreachable)

    assert verify_agent_token("", minted.token_hash) is False
    assert verify_agent_token(minted.token, "") is False
    assert verify_agent_token("", "") is False


@pytest.mark.parametrize(
    "stored",
    [
        pytest.param("", id="empty"),
        pytest.param("   ", id="spaces"),
        pytest.param("not-a-hash", id="not-a-hash"),
        pytest.param("cGFzc3dvcmQ=", id="base64-junk"),
        pytest.param("$argon2id$", id="algorithm-prefix-only"),
        pytest.param(
            "$argon2id$v=19$m=65536,t=3,p=4$c29tZXNhbHQxMjM0NTY3OA=$not*base64!",
            id="bad-base64-digest",
        ),
        pytest.param(
            "$argon2id$v=19$m=65536,t=3,p=4$c29tZXNhbHQxMjM0NTY3OA$dxITnTIyCk6rRq4Hc/2fMQ\u00e9",
            id="non-ascii-digest",
        ),
    ],
)
def test_verify_refuses_an_unusable_stored_hash_without_raising(
    configured_pepper: str, stored: str
) -> None:
    assert verify_agent_token("a-token", stored) is False


# --------------------------------------------------------------- AgentAuthFailureTracker


def test_record_failure_counts_consecutive_failures_to_the_threshold() -> None:
    tracker = AgentAuthFailureTracker()

    assert [tracker.record_failure("host-a") for _ in range(4)] == [1, 2, 3, 4]
    assert tracker.is_revoked("host-a") is False
    assert tracker.failures("host-a") == 4

    assert tracker.record_failure("host-a") == 5
    assert tracker.is_revoked("host-a") is True

    # Sticky: a sixth failure neither resets nor un-revokes the host.
    assert tracker.record_failure("host-a") == 6
    assert tracker.is_revoked("host-a") is True
    assert tracker.failures("host-a") == 6


def test_reset_forgets_the_count_and_restarts_the_sequence() -> None:
    tracker = AgentAuthFailureTracker()
    for _ in range(MAX_AUTH_FAILURES):
        tracker.record_failure("host-a")
    assert tracker.is_revoked("host-a") is True

    tracker.reset("host-a")

    assert tracker.failures("host-a") == 0
    assert tracker.is_revoked("host-a") is False
    assert tracker.record_failure("host-a") == 1


def test_hosts_are_counted_independently() -> None:
    tracker = AgentAuthFailureTracker()
    for _ in range(MAX_AUTH_FAILURES):
        tracker.record_failure("host-a")

    assert tracker.is_revoked("host-a") is True
    assert tracker.is_revoked("host-b") is False
    assert tracker.failures("host-b") == 0
    assert tracker.record_failure("host-b") == 1
    assert tracker.failures("host-a") == MAX_AUTH_FAILURES


def test_an_unknown_host_is_not_revoked_and_has_no_failures() -> None:
    tracker = AgentAuthFailureTracker()

    assert tracker.is_revoked("never-seen") is False
    assert tracker.failures("never-seen") == 0

    tracker.reset("never-seen")

    assert tracker.failures("never-seen") == 0
    assert tracker.is_revoked("never-seen") is False


def test_the_threshold_is_configurable() -> None:
    tracker = AgentAuthFailureTracker(threshold=2)

    assert tracker.record_failure("host-a") == 1
    assert tracker.is_revoked("host-a") is False
    assert tracker.record_failure("host-a") == 2
    assert tracker.is_revoked("host-a") is True


@pytest.mark.parametrize("threshold", [0, -1, -5])
def test_a_threshold_below_one_is_refused(threshold: int) -> None:
    with pytest.raises(ValueError, match="threshold must be at least 1"):
        AgentAuthFailureTracker(threshold=threshold)


def test_reset_all_clears_every_host() -> None:
    tracker = AgentAuthFailureTracker()
    tracker.record_failure("host-a")
    tracker.record_failure("host-b")
    tracker.record_failure("host-b")

    tracker.reset_all()

    assert tracker.failures("host-a") == 0
    assert tracker.failures("host-b") == 0
    assert tracker.is_revoked("host-b") is False


def test_the_process_wide_tracker_is_the_shared_singleton() -> None:
    assert isinstance(auth_failures, AgentAuthFailureTracker)
    assert auth_failures.record_failure("host-singleton") == 1
    assert auth_failures.failures("host-singleton") == 1
    assert auth_failures.is_revoked("host-singleton") is False

    auth_failures.reset_all()

    assert auth_failures.failures("host-singleton") == 0
