"""In-process token buckets behind every rate limit the API publishes.

The state is a plain dict in this process and nowhere else. A shared
rate-limit store (Redis or equivalent) is out of scope by design, and the
control plane runs as one uvicorn process on one event loop, so a dict keyed
on the caller's principal is exact rather than approximate: it is the whole
truth for the only process making decisions, and it costs no round trip on
the hot path. Two replicas would each grant their own budget; that is the
documented consequence of that single-process decision, not a defect to fix
by moving the counters out.

The caller supplies the key — a client IP for login, a host id for agent
ingest, a user id for operator actions — and this module never learns which
kind of value it was handed. That is why nothing request-shaped is imported
here: ``app/api/deps.py`` is the one place that knows a request, maps it to a
key and turns the :class:`~app.schemas.common.AppError` raised here into a
``429`` carrying a ``Retry-After`` header read from
:meth:`Limiter.retry_after_seconds`.

The ``(limit, window)`` tuples below are the limits published by the API
contract and are consumed by name from the API layer: the six limits the
architecture names from ``app/api/deps.py``, and the stream-ticket mint limit
from ``app/api/routes_system.py``. The numbers are product behaviour, not
tuning knobs.
"""

from __future__ import annotations

import heapq
import math
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta

from app.schemas.common import AppError, ErrorCode

__all__ = [
    "HOST_ACTIONS_PER_USER",
    "LOGIN_PER_IP",
    "LOGS_BATCHES_PER_HOST",
    "MAX_BUCKETS",
    "REPORTS_PER_HOST",
    "SEARCH_PER_USER",
    "TERMINAL_SESSIONS_PER_USER",
    "TICKETS_PER_USER",
    "Limiter",
    "limiter",
    "reset_limiter",
]

# Published limits, each as ``(limit, window)``. Login is keyed on the client
# IP because the caller is unauthenticated; the other six are keyed on an
# authenticated principal.
LOGIN_PER_IP: tuple[int, timedelta] = (5, timedelta(minutes=1))
# A host reports twice a minute at the default 30s interval, so this ceiling
# leaves room for the spool to drain after a control-plane outage without ever
# being reachable by a healthy agent in normal operation.
REPORTS_PER_HOST: tuple[int, timedelta] = (10, timedelta(minutes=1))
LOGS_BATCHES_PER_HOST: tuple[int, timedelta] = (60, timedelta(minutes=1))
HOST_ACTIONS_PER_USER: tuple[int, timedelta] = (30, timedelta(minutes=1))
# Session creation only: the two-concurrent-sessions-per-host cap is a
# separate limit enforced where sessions are opened, not a request rate.
TERMINAL_SESSIONS_PER_USER: tuple[int, timedelta] = (10, timedelta(minutes=1))
SEARCH_PER_USER: tuple[int, timedelta] = (60, timedelta(minutes=1))
# The browser socket's ticket is minted by an authenticated call, so this limit
# is keyed on the user like the other authenticated ones. Sixty a minute leaves
# room for the reconnects a dashboard makes while it follows a host or an
# operator works in a terminal, and bounds how fast one principal can turn the
# ticket table over: the table holds at most 10,000 entries and evicts the
# soonest-to-expire when it is full, so an unmetered mint loop could evict
# every other user's pending ticket and deny their socket connects.
TICKETS_PER_USER: tuple[int, timedelta] = (60, timedelta(minutes=1))

# The live key set is the authenticated principals plus the client IPs that
# reached login: a few hundred for the 200-host, handful-of-operators fleet
# this is sized for. The cap bounds worst-case memory to roughly a megabyte
# (each bucket is a few floats plus its short string key) when an unknown
# caller sprays distinct keys at an unauthenticated endpoint.
MAX_BUCKETS = 10_000

# A tenth of the cap: the smallest batch ``_evict`` drops once the live key set
# is over ``max_buckets``, so the scan that picks the victims is paid once per
# batch's worth of new keys instead of once per new key. At MAX_BUCKETS that is
# up to 1,000 keys, amortising one O(n log k) heap selection over those 1,000
# requests in place of an O(n log n) full sort on every request that adds a key.
_EVICT_DIVISOR = 10


@dataclass(slots=True)
class _Bucket:
    """Token state of one key.

    ``updated_at`` is the clock reading at which ``tokens`` was last brought
    up to date, so refilling is a multiplication rather than a timer.
    ``retry_after`` is seconds until this key regains the one token its next
    call needs, and ``full_at`` is the clock reading at which it regains its
    ceiling — the eviction check needs to tell an idle, fully-refilled bucket
    from one an active principal is still drawing on, and both quantities
    depend on the limit and window that only the call in progress knows.
    """

    tokens: float
    updated_at: float
    retry_after: float = 0.0
    full_at: float = 0.0


def _whole_seconds(seconds: float) -> int:
    """Return ``seconds`` as a whole number rounded up, and at least one.

    A ``Retry-After`` of ``0`` would invite an immediate retry that is certain
    to be refused again, so any positive wait reports at least one second.
    """
    return max(1, math.ceil(seconds))


class Limiter:
    """Continuous-refill token buckets, one per key.

    A key's bucket holds up to ``limit`` tokens and refills at
    ``limit / window`` tokens per second, so a principal may spend its whole
    allowance in a burst and is then paced at the window's average rate
    rather than blocked until a fixed window boundary. Every method is
    synchronous and does no I/O, so an async dependency can call ``check``
    inline without awaiting and without yielding to another request in the
    middle. Concurrency is the event loop's: each call runs to completion
    before the next one starts, and nothing here spans an ``await``.
    """

    def __init__(
        self,
        *,
        clock: Callable[[], float] = time.monotonic,
        max_buckets: int = MAX_BUCKETS,
    ) -> None:
        if max_buckets < 1:
            raise ValueError("max_buckets must be at least 1")
        # time.monotonic, never time.time: a wall-clock step (NTP correction,
        # manual date change) must not hand every key a fresh burst. Injectable
        # so tests drive time directly instead of sleeping.
        self._clock = clock
        self._max_buckets = max_buckets
        self._buckets: dict[str, _Bucket] = {}

    def check(self, key: str, limit: int, window: timedelta) -> None:
        """Spend one of ``key``'s tokens, or raise ``rate_limited``.

        ``limit`` and ``window`` describe the limit being enforced *now*, so
        one limiter instance serves every limit in the API. A new key starts
        full, which is what "at most ``limit`` calls per ``window``" means for
        a principal seen for the first time. On rejection the raised error
        carries the whole seconds to wait; its message names the limit and
        never the key, because a key may be an IP address or a host id.

        A non-positive ``limit`` or ``window`` is a mistake in the caller's
        own limit declaration and raises :class:`ValueError` rather than
        answering the client with a ``429`` for the server's bug.
        """
        seconds = window.total_seconds()
        if limit <= 0 or seconds <= 0:
            raise ValueError("rate limit requires a positive limit and a positive window")

        now = self._clock()
        rate = limit / seconds
        ceiling = float(limit)
        bucket = self._buckets.get(key)
        if bucket is None:
            bucket = _Bucket(tokens=ceiling, updated_at=now, full_at=now)
            self._buckets[key] = bucket
            self._evict(now, protect=key)

        # The default clock only moves forward; clamping guards an injected
        # test clock stepping backwards, which must not drain a bucket.
        elapsed = max(0.0, now - bucket.updated_at)
        tokens = min(ceiling, bucket.tokens + elapsed * rate)
        bucket.updated_at = now
        if tokens >= 1.0:
            bucket.tokens = tokens - 1.0
            bucket.retry_after = 0.0
            bucket.full_at = now + (ceiling - bucket.tokens) / rate
            return

        bucket.tokens = tokens
        bucket.retry_after = (1.0 - tokens) / rate
        bucket.full_at = now + (ceiling - tokens) / rate
        raise AppError(
            code=ErrorCode.rate_limited,
            message=f"rate limit exceeded: {limit} requests per {seconds:g}s",
            status_code=429,
            details={"retry_after": _whole_seconds(bucket.retry_after)},
        )

    def retry_after_seconds(self, key: str) -> int:
        """Seconds ``key`` must wait before its next call can pass.

        ``0`` for a key never seen and for one whose next call would be
        allowed now. Read-only: the clock is consulted but no bucket is
        refilled or spent, so asking after a rejection does not consume the
        token the caller is being asked to wait for, and asking twice returns
        the same number.
        """
        bucket = self._buckets.get(key)
        if bucket is None:
            return 0
        remaining = bucket.retry_after - max(0.0, self._clock() - bucket.updated_at)
        if remaining <= 0.0:
            return 0
        return _whole_seconds(remaining)

    def reset(self) -> None:
        """Forget every bucket, restoring each key to its full allowance."""
        self._buckets.clear()

    def size(self) -> int:
        """Return the number of keys currently holding a bucket."""
        return len(self._buckets)

    def _evict(self, now: float, *, protect: str) -> None:
        """Evict a batch of buckets once the live set is over ``max_buckets``.

        Called only when a brand-new key has just pushed the dict past the
        cap, never on the common path of an existing key, so the steady state
        stays a single dict lookup.

        Victims are chosen in ONE pass with ``heapq.nsmallest`` over each
        candidate's ``(tier, updated_at, key)``, where the tier is ``0`` for a
        bucket that has refilled to its ceiling (``full_at <= now``) and ``1``
        for one an active principal is still drawing on. That single ordering
        carries the whole preference: refilled buckets first — they are
        indistinguishable from one that never existed, so dropping one costs
        its principal nothing — oldest ``updated_at`` first within each tier,
        and oldest ``updated_at`` regardless once the refilled ones run out.
        ``protect`` is the key being checked right now — its bucket is live
        state this call is about to spend from, so it is never a candidate.
        Unbounded growth is the worse failure, so if more must go than have
        refilled, the oldest of the rest go with them.

        At least ``max_buckets // _EVICT_DIVISOR`` entries, and never fewer
        than the excess, are dropped in that one scan. Batching is what bounds
        the cost on the unauthenticated, per-IP login route: a spray of
        distinct keys pays for the scan once per batch of new keys rather than
        sorting the whole map on every request that adds one, and the keys that
        remain all sit under the cap until the next batch's worth arrive.
        """
        excess = len(self._buckets) - self._max_buckets
        if excess <= 0:
            return
        # ``excess`` is at least 1 past the return above, so ``batch`` is too
        # for every cap, including one below ``_EVICT_DIVISOR``.
        batch = max(excess, self._max_buckets // _EVICT_DIVISOR)

        victims = heapq.nsmallest(
            batch,
            (
                (0 if bucket.full_at <= now else 1, bucket.updated_at, key)
                for key, bucket in self._buckets.items()
                if key != protect
            ),
        )
        for _tier, _updated_at, key in victims:
            del self._buckets[key]


# One limiter per process: callers pass a key, never an instance, so every
# route enforces its limit against the same view of a principal.
limiter = Limiter()


def reset_limiter() -> None:
    """Clear the process-wide limiter, so one test cannot exhaust another's key."""
    limiter.reset()
