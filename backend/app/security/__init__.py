"""Authentication, authorisation and input-validation primitives of the control plane.

One module per primitive: ``passwords.py`` hashes and verifies credentials with
argon2id, ``tokens.py`` mints and verifies per-host agent tokens under the server-side
pepper, ``jwt.py`` signs the 15-minute access token and formats the refresh cookie,
``ratelimit.py`` holds the in-process token buckets behind every published rate limit,
``allowlist.py`` validates the privileged path and reference values a host action may
accept, and ``tickets.py`` mints the single-use WebSocket tickets. Each module documents
its own invariants; this marker deliberately imports none of them and reads no
environment, so importing ``app.security`` builds nothing and cannot put an import cycle
in front of ``import app.main``.
"""

__all__: list[str] = []
