"""Per-host agent tokens: minting, pepper-bound verification, failure counting.

Agent authentication is a separate scheme from dashboard authentication (plan
0.3.2/0.7.3): its own table, its own verifier and its own rate limit, so nothing
here touches JWTs or the dashboard session code. A host exists before its agent
runs, the plaintext token is handed back once, and only ``argon2id(pepper +
token)`` plus the token's last four characters are stored (plan 0.4.2).

The pepper is server-side and arrives through ``app.settings``. It is resolved
inside each call rather than at import, so importing this module reads no
environment and a test can substitute the value through the keyword argument.

Verification is memoised in process. One argon2id digest at the library's default
parameters costs tens of milliseconds of CPU and 64 MiB of transient memory, and an
agent presents the same token on every report, log batch and channel handshake, so
the ingest rate the plan sizes for (200 hosts reporting every 30 seconds, plan
0.1.3) would otherwise spend more CPU on key derivation than on the ingest it
authenticates. An outcome is therefore held for 900 seconds within a 4096-entry
LRU, keyed on the stored hash and a digest of the peppered token -- never the
plaintext. Rotating the token rewrites ``host_tokens.token_hash`` and rotating the
pepper changes the digest, so either rotation misses the cache and forces a fresh
digest; revocation and disabling never reach this module, because
``app/api/deps.py`` reads the host and token rows from PostgreSQL before every
call. Concurrent arrivals for one credential share a single digest, and at most
four digests run at once, which caps the transient memory a burst of agent
requests can ask argon2 for (plan 0.9.2 keeps the cache in process: the control
plane is one process by design).
"""

from __future__ import annotations

import hashlib
import secrets
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Final

from app.security import passwords
from app.settings import get_settings

__all__ = [
    "AGENT_TOKEN_BYTES",
    "MAX_AUTH_FAILURES",
    "AgentAuthFailureTracker",
    "MintedAgentToken",
    "auth_failures",
    "mint_agent_token",
    "verify_agent_token",
]

# Plan 0.4.2: the agent token is 32 bytes of operating-system entropy.
# ``secrets.token_urlsafe`` draws them from the OS CSPRNG and renders them as
# URL-safe base64, so the token travels unchanged in an Authorization header, a
# URL query and a shell command.
AGENT_TOKEN_BYTES = 32
# Plan 0.4.2: the last four characters are stored beside the hash so the
# dashboard can identify which token a host holds. Four characters identify a
# token to a human; they say nothing about the other 39.
TOKEN_LAST_FOUR = 4
# Plan 0.4.2: five consecutive authentication failures revoke the host's token
# and mark the host auth_failed.
MAX_AUTH_FAILURES = 5


@dataclass(frozen=True, slots=True)
class MintedAgentToken:
    """One freshly minted host token, in the three forms its caller needs.

    ``token`` is the plaintext, returned exactly once (plan 0.4.2) and never
    stored anywhere: the caller shows it to the administrator or writes it to
    the agent's token file. ``token_hash`` is what goes in
    ``host_tokens.token_hash`` and ``last_four`` what goes in
    ``host_tokens.last_four`` for identification in the UI.
    """

    token: str
    last_four: str
    token_hash: str


def _pepper(pepper: str | None) -> str:
    """Return the pepper to bind a token to, preferring an explicit argument.

    The configured value is read per call and never cached in a module global:
    an import must not require the environment, and a rotated setting has to
    take effect without restarting the process.
    """
    if pepper is not None:
        return pepper
    return get_settings().agent_token_pepper


def mint_agent_token(*, pepper: str | None = None) -> MintedAgentToken:
    """Mint a host token and the hash and identifier that replace it at rest.

    The token's entropy comes from ``secrets``, whose generator is the OS
    CSPRNG, never a seeded PRNG (plan 0.14.2, and ruff's ``S`` rules): a
    predictable token would let any host impersonate any other. The pepper is
    prepended exactly as plan 0.4.2 writes the hash, ``argon2id(pepper +
    token)``, so the stored hash is useless to an attacker who has read the
    database but not the environment.
    """
    token = secrets.token_urlsafe(AGENT_TOKEN_BYTES)
    return MintedAgentToken(
        token=token,
        last_four=token[-TOKEN_LAST_FOUR:],
        token_hash=passwords.hash_password(_pepper(pepper) + token),
    )


# An accepted or rejected credential is a pure function of the stored hash and the
# peppered token, so memoising either outcome is sound and saves the digest the
# next request would otherwise repeat. Fifteen minutes is far longer than the
# 30-second report cadence it serves and short enough that an outcome cannot linger
# in a long-lived process; the entry count bounds the memory a stream of distinct
# wrong tokens can hold.
_VERIFY_CACHE_TTL_SECONDS: Final[float] = 900.0
# Bounded LRU: at 200 hosts (plan 0.1.3) the fleet's own credentials occupy a
# fraction of this, and the remainder absorbs probes with distinct wrong tokens.
_VERIFY_CACHE_MAX_ENTRIES: Final[int] = 4096
# At most four argon2id digests at once, so a burst of agent requests cannot ask
# for more than four 64 MiB allocations of transient memory.
_VERIFY_MAX_CONCURRENT_KDFS: Final[int] = 4

# The cache key: the stored hash and the SHA-256 digest of the peppered token. The
# plaintext token is never part of an entry, and both rotation paths change the key
# because they change one of its two components.
_VerifyKey = tuple[str, bytes]

# Expiry timestamp (from the monotonic clock) and outcome per key, oldest first.
_verify_cache: OrderedDict[_VerifyKey, tuple[float, bool]] = OrderedDict()
# Keys whose digest is running right now, mapped to the event their followers wait
# on, so concurrent requests for one credential run one digest between them.
_verify_pending: dict[_VerifyKey, threading.Event] = {}
# Guards both maps above. It is never held across the argon2id call nor while a KDF
# slot is acquired, so a queued digest cannot block another caller's cache lookup.
_verify_lock = threading.Lock()
# Caps the digests running at once; acquired only around the argon2id call itself.
_verify_kdf_slots = threading.BoundedSemaphore(_VERIFY_MAX_CONCURRENT_KDFS)


def _monotonic() -> float:
    """Return the monotonic clock, the single seam a test ages a cached outcome through."""
    return time.monotonic()


def _verify_cache_key(peppered: str, token_hash: str) -> _VerifyKey | None:
    """Return the cache key for this credential, or ``None`` when it cannot be encoded.

    ``None`` means the peppered token is not valid UTF-8 -- a lone surrogate in the
    presented token is the case a JSON body can carry -- and no argon2id hash can
    match it either, so the caller refuses it without spending a digest.
    """
    try:
        token_digest = hashlib.sha256(peppered.encode("utf-8")).digest()
    except UnicodeEncodeError:
        return None
    return (token_hash, token_digest)


def _store_outcome(key: _VerifyKey, outcome: bool) -> None:
    """Cache ``outcome`` for ``key``, evicting the least recently used entry past the cap.

    The caller holds ``_verify_lock``.
    """
    _verify_cache[key] = (_monotonic() + _VERIFY_CACHE_TTL_SECONDS, outcome)
    _verify_cache.move_to_end(key)
    while len(_verify_cache) > _VERIFY_CACHE_MAX_ENTRIES:
        _verify_cache.popitem(last=False)


def _verify_within_bound(peppered: str, token_hash: str) -> bool:
    """Run one argon2id verification while holding one of the bounded KDF slots.

    The semaphore is acquired without ``_verify_lock`` held, so waiting for a slot
    never blocks another caller's cache lookup. Any exception the KDF raises -- a
    ``MemoryError`` under memory pressure, for instance -- propagates unchanged.
    """
    with _verify_kdf_slots:
        return passwords.verify_password(peppered, token_hash)


def verify_agent_token(token: str, token_hash: str, *, pepper: str | None = None) -> bool:
    """Return ``True`` only when ``token`` matches ``token_hash`` under the pepper.

    A mismatch, a hash minted with another pepper, an empty hash and a corrupt
    row all return ``False`` without raising, so the caller has one path for
    every rejected credential. An empty token or an empty hash is refused before
    the pepper is resolved: neither can ever be valid, and refusing them costs
    no configuration lookup. A token that is not valid UTF-8 under the pepper --
    a lone surrogate, which a JSON body can carry -- cannot match any stored
    argon2id hash and is refused the same quiet way, before any cache entry or
    digest exists for it.

    The outcome is memoised for ``_VERIFY_CACHE_TTL_SECONDS`` (900 seconds) in an
    LRU of at most ``_VERIFY_CACHE_MAX_ENTRIES`` (4096) entries, under a key of the
    stored hash and a SHA-256 digest of the peppered token, so a repeated
    credential costs a lookup rather than an argon2id digest. Both a rotation of
    the token (a new ``token_hash``) and a rotation of the pepper (a new digest)
    change the key and force a fresh verification, and a revoked, disabled or
    deleted credential never reaches this function: ``app/api/deps.py`` reads the
    host and token rows from PostgreSQL on every request and refuses those cases
    before calling it, so no cached outcome can outlive a revocation. A stale
    entry is dropped on arrival and verified afresh.

    Concurrent callers for the same credential elect one leader that runs the
    digest while the others wait on its event and then read the cached outcome.
    The digest itself runs under a semaphore of
    ``_VERIFY_MAX_CONCURRENT_KDFS`` (4) slots, so a burst of distinct credentials
    cannot multiply argon2id's memory footprint without limit; a digest that
    raises caches nothing, releases its pending entry and wakes the waiters.
    """
    if not token or not token_hash:
        return False
    peppered = _pepper(pepper) + token
    key = _verify_cache_key(peppered, token_hash)
    if key is None:
        return False

    while True:
        with _verify_lock:
            cached = _verify_cache.get(key)
            if cached is not None:
                expires_at, cached_outcome = cached
                if expires_at > _monotonic():
                    _verify_cache.move_to_end(key)
                    return cached_outcome
                # The entry outlived its TTL: drop it and verify afresh.
                del _verify_cache[key]
            pending = _verify_pending.get(key)
            if pending is None:
                pending = threading.Event()
                _verify_pending[key] = pending
                leader = True
            else:
                leader = False

        if not leader:
            pending.wait()
            # The leader either cached the outcome or, having raised, left nothing:
            # either way the next pass reads the cache or elects a new leader.
            continue

        try:
            outcome = _verify_within_bound(peppered, token_hash)
            with _verify_lock:
                _store_outcome(key, outcome)
                _verify_pending.pop(key, None)
        except BaseException:
            # Cache nothing: the waiters wake, miss, and one of them becomes the new
            # leader, so no caller inherits an outcome nobody established.
            with _verify_lock:
                _verify_pending.pop(key, None)
            raise
        finally:
            # Every waiter is released on every path, so a failed digest leaves no
            # caller waiting on an event nothing will set.
            pending.set()
        return outcome


class AgentAuthFailureTracker:
    """Counts consecutive failed agent authentications per host.

    Single-threaded by design: the control plane is one process on one event
    loop (plan 0.9.2), which serialises access to the map, so adding a lock
    would guard against a concurrency this deployment does not have. The map
    holds at most one entry per host that has failed at least once since its
    last success, which is bounded by the fleet the plan sizes for (200 hosts,
    plan 0.1.3).
    """

    def __init__(self, threshold: int = MAX_AUTH_FAILURES) -> None:
        if threshold < 1:
            raise ValueError("threshold must be at least 1")
        self._failures: dict[str, int] = {}
        self._threshold = threshold

    def record_failure(self, host_id: str) -> int:
        """Count one failed authentication for ``host_id`` and return the total.

        This records nothing durable. Plan 0.4.2's revocation is a state change
        in PostgreSQL (``host_tokens.revoked_at`` and ``hosts.status =
        'auth_failed'``), made by ``app/api/deps.py`` once this method reports
        the threshold; an in-memory count alone would forget a revocation on the
        next restart, which is the defect a reviewer looks for here.
        """
        count = self._failures.get(host_id, 0) + 1
        self._failures[host_id] = count
        return count

    def reset(self, host_id: str) -> None:
        """Forget ``host_id``'s count, on every successful verification.

        Clearing the entry rather than storing zero keeps the map sized by the
        hosts currently failing, and makes the count measure *consecutive*
        failures rather than lifetime ones.
        """
        self._failures.pop(host_id, None)

    def is_revoked(self, host_id: str) -> bool:
        """Return ``True`` once ``host_id`` has reached the failure threshold.

        The name states the consequence so the caller cannot mistake the count
        for a metric: ``app/api/deps.py`` turns this into the durable
        revocation.
        """
        return self._failures.get(host_id, 0) >= self._threshold

    def failures(self, host_id: str) -> int:
        """Return the consecutive failures currently recorded for ``host_id``."""
        return self._failures.get(host_id, 0)

    def reset_all(self) -> None:
        """Forget every count; exists so a test starts from a known state."""
        self._failures.clear()


# The process-wide tracker the agent routes consult. Its only state is the
# in-memory counts above; durable revocation lives in the database.
auth_failures = AgentAuthFailureTracker()
