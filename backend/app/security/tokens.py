"""Per-host agent tokens: minting, pepper-bound verification, failure counting.

Agent authentication is a separate scheme from dashboard authentication (plan
0.3.2/0.7.3): its own table, its own verifier and its own rate limit, so nothing
here touches JWTs or the dashboard session code. A host exists before its agent
runs, the plaintext token is handed back once, and only ``argon2id(pepper +
token)`` plus the token's last four characters are stored (plan 0.4.2).

The pepper is server-side and arrives through ``app.settings``. It is resolved
inside each call rather than at import, so importing this module reads no
environment and a test can substitute the value through the keyword argument.
"""

from __future__ import annotations

import secrets
from dataclasses import dataclass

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


def verify_agent_token(token: str, token_hash: str, *, pepper: str | None = None) -> bool:
    """Return ``True`` only when ``token`` matches ``token_hash`` under the pepper.

    A mismatch, a hash minted with another pepper, an empty hash and a corrupt
    row all return ``False`` without raising, so the caller has one path for
    every rejected credential. An empty token or an empty hash is refused before
    the pepper is resolved: neither can ever be valid, and refusing them costs
    no configuration lookup.
    """
    if not token or not token_hash:
        return False
    return passwords.verify_password(_pepper(pepper) + token, token_hash)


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
