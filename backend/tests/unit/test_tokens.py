"""Unit tests for ``app.security.tokens``: per-host agent tokens and failure counting.

This module is the whole of the agent authentication scheme, which the AAP 0.4.2/0.7.3 keeps
separate from dashboard sessions: 32 bytes of OS entropy rendered URL-safe and handed back
once, stored only as ``argon2id(pepper + token)`` beside the token's last four characters,
verified against the server-side pepper on every request, and counted so that five
consecutive failures revoke the token and mark the host ``auth_failed``.

The suite pins the relations the module and function docstrings state: the 43-character
URL-safe token, the ``$argon2id$`` encoding that never contains the plaintext, both pepper
paths (an explicit keyword argument and the configured value, the latter against a real
``Settings`` as well as a stub), the quiet ``False`` for every rejected credential —
including an empty token or hash, which is refused before the pepper is resolved — and the
tracker's threshold semantics. It also pins the verification memoisation: both outcomes
cached, a token or pepper rotation and the TTL each forcing a fresh digest, the bounded LRU
order, one digest per credential under concurrency and the cap on digests running at once.

No test needs its own environment. The pepper arrives through the keyword argument, through
a ``get_settings`` stub monkeypatched onto the module, or through the session ``settings``
fixture; the token is random so only its properties are asserted, and the process-wide
``auth_failures`` singleton and the memoisation maps are reset before and after every test
so no failure count or cached outcome leaks into another module or test.
"""

from __future__ import annotations

import dataclasses
import string
import threading
import time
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
from app.settings import Settings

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


def _flip_case(token: str) -> str:
    """Swap the case of one alphabetic character, keeping the length identical.

    Falls back to a character replacement for the astronomically unlikely token with no
    letter in it, so the mutation is always a real change to the token.
    """
    for index, character in enumerate(token):
        if character.isalpha():
            return token[:index] + character.swapcase() + token[index + 1 :]
    return _mutate_first(token)


#: One-character, whitespace, case and shape mutations of a valid token, each of which must
#: fail verification: the comparison is exact, so nothing is trimmed or case-folded first.
MUTATIONS: dict[str, Callable[[str], str]] = {
    "first-character": _mutate_first,
    "middle-character": _mutate_middle,
    "last-character": _mutate_last,
    "case-flipped": _flip_case,
    "truncated": lambda token: token[:-1],
    "extended": lambda token: token + "A",
    "trailing-space": lambda token: token + " ",
    "leading-space": lambda token: " " + token,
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


@pytest.fixture(autouse=True)
def _clean_verification_cache() -> Iterator[None]:
    """Keep memoised outcomes and in-flight pending entries out of every test."""
    tokens._verify_cache.clear()
    tokens._verify_pending.clear()
    try:
        yield
    finally:
        tokens._verify_cache.clear()
        tokens._verify_pending.clear()


def _count_verifications(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    """Route ``passwords.verify_password`` through a counter; return the calls it recorded.

    The real verifier still runs beneath the wrapper, so every assertion about the digest
    count is made against genuine argon2id outcomes rather than a canned bool.
    """
    calls: list[tuple[str, str]] = []
    real = tokens.passwords.verify_password

    def _counting(password: str, hash: str) -> bool:
        calls.append((password, hash))
        return real(password, hash)

    monkeypatch.setattr(tokens.passwords, "verify_password", _counting)
    return calls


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


def test_a_minted_token_is_frozen_and_cannot_be_rewritten(configured_pepper: str) -> None:
    minted = mint_agent_token()

    with pytest.raises(dataclasses.FrozenInstanceError):
        minted.token = "replacement"


def test_the_configured_pepper_of_a_real_settings_object_binds_the_token(
    settings: Settings,
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The pepper path the application uses: ``get_settings().agent_token_pepper``.

    ``configured_pepper`` proves the plumbing with a stub; this proves the object production
    actually resolves — a real ``Settings``, whose pepper is a validated string — binds a
    token, and that a rotated pepper takes effect on the very next call, because ``_pepper``
    reads the setting per call instead of caching it at import.
    """
    minted = mint_agent_token(pepper=settings.agent_token_pepper)
    monkeypatch.setattr(tokens, "get_settings", lambda: settings)
    assert verify_agent_token(minted.token, minted.token_hash) is True

    rotated = settings_factory(agent_token_pepper=OTHER_PEPPER)
    monkeypatch.setattr(tokens, "get_settings", lambda: rotated)
    assert verify_agent_token(minted.token, minted.token_hash) is False

    monkeypatch.setattr(tokens, "get_settings", lambda: settings)
    assert verify_agent_token(minted.token, minted.token_hash) is True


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


# ------------------------------------------------------- verification memoisation


def test_an_accepted_outcome_is_served_from_the_cache(
    minted: MintedAgentToken, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A second request with the same credential reuses the first digest's accepted outcome."""
    calls = _count_verifications(monkeypatch)

    assert verify_agent_token(minted.token, minted.token_hash, pepper=PEPPER) is True
    assert verify_agent_token(minted.token, minted.token_hash, pepper=PEPPER) is True

    assert len(calls) == 1, "the repeated credential must cost no second argon2id digest"
    assert len(tokens._verify_cache) == 1
    (key,) = tokens._verify_cache
    assert key[0] == minted.token_hash
    assert isinstance(key[1], bytes) and len(key[1]) == 32, "the key holds a SHA-256 digest"
    assert minted.token not in repr(key), "the plaintext token is never part of a cached key"
    assert tokens._verify_pending == {}


def test_a_rejected_outcome_is_cached_too(
    minted: MintedAgentToken, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A refusal is as pure a function of the credential as an acceptance, so it is cached."""
    calls = _count_verifications(monkeypatch)
    wrong = _mutate_first(minted.token)

    assert verify_agent_token(wrong, minted.token_hash, pepper=PEPPER) is False
    assert verify_agent_token(wrong, minted.token_hash, pepper=PEPPER) is False

    assert len(calls) == 1
    assert len(tokens._verify_cache) == 1


def test_a_rotated_stored_hash_forces_a_fresh_verification(
    minted: MintedAgentToken, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rotating the token rewrites ``token_hash``, which is half the cache key."""
    calls = _count_verifications(monkeypatch)
    rotated = mint_agent_token(pepper=PEPPER)

    assert verify_agent_token(minted.token, minted.token_hash, pepper=PEPPER) is True
    assert verify_agent_token(minted.token, rotated.token_hash, pepper=PEPPER) is False
    assert len(calls) == 2, "the new stored hash must not reuse the old hash's outcome"
    # The first credential's own outcome is still cached under its own key.
    assert verify_agent_token(minted.token, minted.token_hash, pepper=PEPPER) is True
    assert len(calls) == 2
    assert len(tokens._verify_cache) == 2


def test_a_rotated_pepper_forces_a_fresh_verification(
    minted: MintedAgentToken, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rotating the pepper changes the digest of the peppered token in the cache key."""
    calls = _count_verifications(monkeypatch)

    assert verify_agent_token(minted.token, minted.token_hash, pepper=PEPPER) is True
    assert verify_agent_token(minted.token, minted.token_hash, pepper=OTHER_PEPPER) is False

    assert len(calls) == 2, "a different pepper must not reuse the first pepper's outcome"
    assert len(tokens._verify_cache) == 2


def test_a_cached_outcome_stands_until_the_ttl_expires(
    minted: MintedAgentToken, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A hit inside the TTL costs no digest; a call past it drops the entry and re-verifies."""
    now = [1000.0]
    monkeypatch.setattr(tokens, "_monotonic", lambda: now[0])
    calls = _count_verifications(monkeypatch)

    assert verify_agent_token(minted.token, minted.token_hash, pepper=PEPPER) is True
    assert len(calls) == 1

    now[0] += tokens._VERIFY_CACHE_TTL_SECONDS - 1
    assert verify_agent_token(minted.token, minted.token_hash, pepper=PEPPER) is True
    assert len(calls) == 1, "an entry inside its TTL is served without a digest"
    assert len(tokens._verify_cache) == 1

    now[0] += 2
    assert verify_agent_token(minted.token, minted.token_hash, pepper=PEPPER) is True
    assert len(calls) == 2, "a stale entry is deleted and verified afresh"
    assert len(tokens._verify_cache) == 1, "the fresh outcome replaces the expired one"
    (entry,) = tokens._verify_cache.values()
    assert entry[0] == now[0] + tokens._VERIFY_CACHE_TTL_SECONDS


def test_the_cache_is_bounded_and_evicts_the_least_recently_used_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Past the cap the oldest entry goes; a hit refreshes an entry's place in the order."""
    monkeypatch.setattr(tokens, "_VERIFY_CACHE_MAX_ENTRIES", 2)
    calls: list[tuple[str, str]] = []

    def _refuse(password: str, hash: str) -> bool:
        calls.append((password, hash))
        return False

    monkeypatch.setattr(tokens.passwords, "verify_password", _refuse)

    for name in ("hash-oldest", "hash-middle", "hash-newest"):
        assert verify_agent_token("a-token", name, pepper=PEPPER) is False

    assert len(calls) == 3
    assert len(tokens._verify_cache) == tokens._VERIFY_CACHE_MAX_ENTRIES == 2
    assert [key[0] for key in tokens._verify_cache] == ["hash-middle", "hash-newest"]

    # A hit moves the entry to the young end, so the next insert evicts what is now
    # actually the oldest entry rather than the one that arrived first.
    assert verify_agent_token("a-token", "hash-middle", pepper=PEPPER) is False
    assert len(calls) == 3, "the hit is served from the cache"
    assert verify_agent_token("a-token", "hash-later", pepper=PEPPER) is False
    assert len(calls) == 4
    assert [key[0] for key in tokens._verify_cache] == ["hash-middle", "hash-later"]


def test_concurrent_callers_for_one_credential_run_a_single_digest(
    minted: MintedAgentToken, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A second request for a credential already being verified waits for that digest."""
    entered = threading.Event()
    release = threading.Event()
    calls: list[tuple[str, str]] = []
    real = tokens.passwords.verify_password

    def _gated(password: str, hash: str) -> bool:
        calls.append((password, hash))
        entered.set()
        if not release.wait(timeout=10.0):
            raise RuntimeError("the leader's digest was never released")
        return real(password, hash)

    monkeypatch.setattr(tokens.passwords, "verify_password", _gated)
    results: list[bool] = []

    def _verify() -> None:
        results.append(verify_agent_token(minted.token, minted.token_hash, pepper=PEPPER))

    leader = threading.Thread(target=_verify)
    leader.start()
    assert entered.wait(timeout=10.0), "the leader never reached the digest"

    follower = threading.Thread(target=_verify)
    follower.start()
    # The follower has nothing left to do but find the leader's pending event and wait on
    # it; the short settle keeps the release from racing its arrival at that wait.
    time.sleep(0.05)
    assert len(calls) == 1, "the follower must not start a second digest"
    assert follower.is_alive(), "the follower is waiting on the leader's pending entry"

    release.set()
    leader.join(timeout=10.0)
    follower.join(timeout=10.0)

    assert not leader.is_alive() and not follower.is_alive()
    assert results == [True, True]
    assert len(calls) == 1, "both callers share the leader's single argon2id digest"
    assert len(tokens._verify_cache) == 1
    assert tokens._verify_pending == {}


def test_no_more_than_four_digests_run_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """A burst of distinct credentials is capped at ``_VERIFY_MAX_CONCURRENT_KDFS`` digests."""
    lock = threading.Lock()
    active = 0
    peak = 0
    calls = 0
    start = threading.Barrier(12)

    def _slow(password: str, hash: str) -> bool:
        nonlocal active, calls, peak
        with lock:
            active += 1
            calls += 1
            peak = max(peak, active)
        time.sleep(0.05)
        with lock:
            active -= 1
        return True

    monkeypatch.setattr(tokens.passwords, "verify_password", _slow)
    outcomes: list[bool] = []

    def _verify(index: int) -> None:
        start.wait(timeout=10.0)
        outcomes.append(verify_agent_token(f"token-{index}", f"hash-{index}", pepper=PEPPER))

    threads = [threading.Thread(target=_verify, args=(index,)) for index in range(12)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10.0)

    assert all(not thread.is_alive() for thread in threads)
    assert outcomes == [True] * 12, "every credential was verified"
    assert calls == 12
    assert 1 <= peak <= tokens._VERIFY_MAX_CONCURRENT_KDFS
    assert tokens._verify_pending == {}


def test_a_token_that_cannot_be_encoded_is_refused_without_a_digest(
    minted: MintedAgentToken, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A lone surrogate cannot match any stored hash, so it is refused before any work."""
    calls = _count_verifications(monkeypatch)

    assert verify_agent_token("\ud800", minted.token_hash, pepper=PEPPER) is False

    assert calls == []
    assert tokens._verify_cache == {}
    assert tokens._verify_pending == {}


def test_a_raising_digest_caches_nothing_and_leaves_no_pending_entry(
    minted: MintedAgentToken, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A digest that raises propagates, caches nothing and clears its pending entry."""
    calls: list[str] = []
    failure = RuntimeError("argon2id could not allocate its memory")
    real = tokens.passwords.verify_password

    def _failing(password: str, hash: str) -> bool:
        calls.append(password)
        if len(calls) == 1:
            raise failure
        return real(password, hash)

    monkeypatch.setattr(tokens.passwords, "verify_password", _failing)

    with pytest.raises(RuntimeError) as raised:
        verify_agent_token(minted.token, minted.token_hash, pepper=PEPPER)

    assert raised.value is failure
    assert tokens._verify_cache == {}
    assert tokens._verify_pending == {}

    assert verify_agent_token(minted.token, minted.token_hash, pepper=PEPPER) is True
    assert len(calls) == 2, "the second call is a fresh leader rather than a cached outcome"
    assert len(tokens._verify_cache) == 1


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
    # The count restarts rather than resuming at the threshold, so the next four failures
    # leave the host unrevoked and only the fifth revokes it again.
    assert [tracker.record_failure("host-a") for _ in range(4)] == [1, 2, 3, 4]
    assert tracker.is_revoked("host-a") is False
    assert tracker.record_failure("host-a") == MAX_AUTH_FAILURES
    assert tracker.is_revoked("host-a") is True


def test_a_successful_verification_path_leaves_the_host_unrevoked() -> None:
    # AAP 0.4.2: a successful verification resets the counter. ``verify_agent_token`` cannot
    # reach the tracker — it is handed a hash and nothing else — so ``app/api/deps.py`` calls
    # ``reset`` after a verification it accepted. This is the sequence that wiring produces.
    tracker = AgentAuthFailureTracker()
    assert [tracker.record_failure("host-a") for _ in range(3)] == [1, 2, 3]

    tracker.reset("host-a")

    assert tracker.is_revoked("host-a") is False
    assert tracker.failures("host-a") == 0
    assert tracker.record_failure("host-a") == 1


def test_each_failing_host_holds_one_entry_that_a_reset_removes() -> None:
    # The tracker documents its memory as one entry per host that has failed since its last
    # success: repeating failures for one host adds none, and a successful verification takes
    # its entry away, so the map is sized by the hosts currently failing.
    tracker = AgentAuthFailureTracker()
    for _ in range(1000):
        tracker.record_failure("host-a")
    assert tracker.failures("host-a") == 1000
    assert tracker.is_revoked("host-a") is True

    hosts = [f"host-{index:04d}" for index in range(500)]
    assert [tracker.record_failure(host) for host in hosts] == [1] * len(hosts)
    assert [tracker.failures(host) for host in hosts] == [1] * len(hosts)
    assert not any(tracker.is_revoked(host) for host in hosts)

    for host in hosts:
        tracker.reset(host)
    assert [tracker.failures(host) for host in hosts] == [0] * len(hosts)
    assert tracker.is_revoked("host-a") is True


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
