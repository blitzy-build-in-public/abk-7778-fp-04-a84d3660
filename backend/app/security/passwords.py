"""Argon2id hashing for the three credentials the control plane stores as hashes.

One algorithm serves every secret kept at rest: user passwords, refresh-token
secrets and per-host agent tokens (the last arrives already peppered by
``app.security.tokens``). Callers hand in the plaintext and get back an encoded
argon2id string; nothing here logs, returns or echoes the plaintext.

Hashing and verification are deliberately synchronous, pure CPU work: argon2 holds
the calling thread for tens of milliseconds per digest and asks for 64 MiB of
memory, and nothing here awaits or touches I/O. The functions therefore stay
callable from a CLI, a worker or a test with no event loop; request-path callers
hand them to a worker thread (``asyncio.to_thread``) so that cost is not paid on
the event loop.
"""

from __future__ import annotations

from argon2 import PasswordHasher, Type
from argon2.exceptions import InvalidHashError, VerificationError

__all__ = ["hash_password", "needs_rehash", "verify_password"]

# One shared hasher: it is immutable once built, so constructing one per call
# would only re-derive the same parameters. Type.ID is argon2id; it is stated
# explicitly so a change of the library default cannot silently move stored
# hashes to another algorithm.
_hasher = PasswordHasher(type=Type.ID)


def hash_password(password: str) -> str:
    """Return the encoded argon2id hash of ``password``.

    Every call draws a fresh random salt, so hashing the same password twice
    yields two different strings that both verify. The returned ``$argon2id$``
    encoding is the only value that leaves this function: the plaintext is never
    logged, returned or embedded in an error.
    """
    return _hasher.hash(password)


def verify_password(password: str, hash: str) -> bool:
    """Return ``True`` only when ``password`` matches the stored ``hash``.

    ``False`` is returned for a mismatch and for any stored hash that cannot be
    verified -- empty, truncated, not an argon2 encoding, not ASCII -- so a
    corrupt row is indistinguishable from a wrong password and callers need no
    ``try``/``except`` around this call.
    """
    # PasswordHasher.verify is the only comparison path: it performs the
    # constant-time secret comparison, so nothing here may compare a hash with
    # ``==`` or reimplement the check. Note the argument order: hash, password.
    try:
        return _hasher.verify(hash, password)
    except (VerificationError, InvalidHashError, UnicodeEncodeError):
        return False


def needs_rehash(hash: str) -> bool:
    """Return ``True`` when ``hash`` should be replaced by a fresh hash.

    ``True`` means the stored hash is verifiable but was produced with weaker
    parameters than this module's hasher now uses, so the caller should re-hash
    at the next successful login. An unparseable hash is reported as needing a
    rehash instead of raising, so a corrupt row is upgraded rather than locking
    its owner out.
    """
    try:
        return _hasher.check_needs_rehash(hash)
    except InvalidHashError:
        return True
