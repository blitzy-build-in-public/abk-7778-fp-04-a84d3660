"""The 30-second topology snapshot refresh: the backend's ``topology`` worker loop.

``GET /api/v1/topology`` answers from a snapshot that lives in
:mod:`app.services.topology`, and this module is the only thing that keeps it
current: ``app.workers.scheduler`` runs :func:`run` every
``topology.REFRESH_INTERVAL_SECONDS`` (30 s, plan 0.7.4) and each tick rebuilds
the graph from the inventories ingest has cached plus the ``hosts`` rows. The
topology screen polls that endpoint on the same 30-second cadence (plan 0.4.5),
so nothing here publishes to the realtime hub: a pushed copy of the graph would
duplicate the polling and grow every subscriber's queue for no gain.

What this file does not own
---------------------------
The graph, its cache, ``record_inventory`` and the ``stale`` flag on
``TopologyResponse`` all belong to :mod:`app.services.topology`; this worker only
drives ``refresh`` on the interval. It builds no node and no edge, reads no
time-series store, keeps no cache of its own and writes nothing — the topology is
derived and memory-only (plan 0.4.4), so there is no table and no ``job_runs``
row: nothing is partial, and the next tick rebuilds the whole graph from the
inventories ingest holds.

Why a failed tick keeps serving the old graph
---------------------------------------------
A refresh that cannot read the ``hosts`` table keeps the previous snapshot and
marks it stale; it never empties the cache. An empty graph would tell an operator
the fleet has no connections and no open ports at the moment the control plane is
least able to know, while the last known graph is the best answer available (plan
0.7.4, plan 0.7.5). This worker therefore never calls ``reset_topology`` and
never writes an empty snapshot: it records its own failure and raises it, so the
scheduler's job-named ``error`` record is the single record of the failed tick
and the ``topology`` job's ``last_error`` names the cause on
``GET /api/v1/system/health`` (plan 0.7.4); the next tick retries.

A tick whose snapshot is incomplete — a reporting host has not yet sent its first
report to this process since a restart emptied the memory-only inventory cache — is a
successful refresh and does not raise: every row and inventory the tick had was built
into the snapshot, and ``topology.stats()["stale"]`` reports the failed-refresh flag
alone. The ``topology`` job therefore records no error for that warming window; the
``stale`` the endpoint answers meanwhile comes from the topology service's own
not-yet-populated marker, not from ``stats()``.

Nothing is logged here: the scheduler's job-named ``error`` record of the failed
tick is the single one (plan 0.7.4), the division ``log_partitions``, ``retention``
and ``evaluation`` keep too. That record's text comes from
:func:`app.workers.scheduler._failure_text`, which redacts the message through
:func:`app.settings.redact` and bounds its length, so a driver error naming the
DSN cannot print the database password into a log line or into ``last_error``.

Failure is read from ``topology.stats()["stale"]`` because ``refresh`` never
raises by contract: a read that failed is reported as a stale snapshot, not as an
exception. Both paths — an error escaping ``refresh`` and a failure it swallowed,
visible only through ``stats()`` — are treated the same way here.
"""

from __future__ import annotations

import logging
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncSession

from app.db.session import session_scope
from app.services import topology

__all__ = [
    "REFRESH_INTERVAL_SECONDS",
    "STALE_AFTER_INTERVALS",
    "TopologyRefreshError",
    "is_stale",
    "last_refresh_at",
    "refresh_once",
    "reset_topology_worker",
    "run",
]

logger = logging.getLogger(__name__)

# The cadence is the topology service's own constant rather than a second 30 s
# beside it, so the tick and the snapshot-age rule inside that module cannot drift
# apart.
REFRESH_INTERVAL_SECONDS = topology.REFRESH_INTERVAL_SECONDS

# Two missed cadences — a minute at the 30-second refresh — is when this worker
# stops claiming the snapshot is current. The graph is still served: staleness is
# something the screen says about the fleet, never a reason to replace the last
# known connections with an empty map (plan 0.7.5).
STALE_AFTER_INTERVALS = 2
_STALE_AFTER = timedelta(seconds=STALE_AFTER_INTERVALS * REFRESH_INTERVAL_SECONDS)

# The moment of the refresh the process last completed, and whether the most recent
# attempt failed. Both are read by is_stale() and cleared by reset_topology_worker().
# ``last_refresh_at`` stays at the last successful tick when a later one fails, so a
# failure cannot make an ageing snapshot look fresh.
last_refresh_at: datetime | None = None
_last_failed: bool = False

# The clock the tick in progress was handed, so a test can drive the cadence through
# run(now=...). A context variable rather than module state because it belongs to one
# tick: two ticks in flight at once (tests run them on separate tasks) must each see
# the moment it was given.
_tick_now: ContextVar[datetime | None] = ContextVar("fleetview_topology_tick_now", default=None)

# The clock the most recent tick was handed, kept past the end of that tick. Without
# it a test that injects ``now`` into run() would record a refresh time on the
# injected clock and then have is_stale() measure the gap against the wall clock,
# which answers a question nobody asked. A tick given no clock clears it, so a normal
# tick reads the wall clock.
_injected_now: datetime | None = None


class TopologyRefreshError(RuntimeError):
    """A tick could not rebuild the topology snapshot.

    Raised by :func:`refresh_once` when ``app.services.topology.refresh`` kept the
    previous snapshot instead of building a new one. ``refresh`` swallows the
    failure by contract — a read that failed is a stale snapshot, not an exception
    — so without this error the scheduler would record the tick as a success and an
    operator reading ``GET /api/v1/system/health`` would see a healthy job beside a
    graph that stopped updating.
    """


def _as_utc(moment: datetime) -> datetime:
    """Return ``moment`` as an aware UTC datetime, reading a naive value as UTC."""
    if moment.tzinfo is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def _now() -> datetime:
    """Return the current time in UTC, from the clock a tick was handed when there is one.

    ``run(now=...)`` supplies that clock and :func:`refresh_once` records the moment
    it reports through here, so the time a tick writes and the time ``is_stale``
    judges it against always come from the same clock. With none injected the wall
    clock answers. ``is_stale`` resolves this function at call time, so a test that
    patches it can move time between two ticks without touching any state.
    """
    injected = _tick_now.get()
    if injected is None:
        injected = _injected_now
    if injected is not None:
        return _as_utc(injected)
    return datetime.now(UTC)


async def refresh_once(session: AsyncSession) -> bool:
    """Rebuild the topology snapshot once and return whether that succeeded.

    The testable core of the tick: it awaits ``app.services.topology.refresh`` with
    the session it was handed and records the outcome. ``True`` means the snapshot
    was rebuilt. A failed rebuild raises instead — the original error when
    ``refresh`` itself raises, and :class:`TopologyRefreshError` when it swallowed
    the failure and kept the previous snapshot, which is its contract and what
    ``topology.stats()["stale"]`` reports.

    Nothing is discarded on either path: the graph the topology service holds stays
    in place and is served flagged stale, so an operator keeps seeing the fleet's
    last known connections and ports rather than a blank map (plan 0.7.5).
    ``last_refresh_at`` moves only on success, so a failing tick cannot make an
    ageing snapshot look current.

    No record is emitted on either failure path: the scheduler logs the failed
    tick once under the ``topology`` job's name, which is where the message is
    redacted and bounded, so an operator reads the cause once rather than twice
    (plan 0.7.4).
    """
    global last_refresh_at, _last_failed
    try:
        await topology.refresh(session)
    except Exception:
        # Marked failed before the error reaches the scheduler, so ``is_stale()`` is
        # true for an error escaping ``refresh`` as well as for a failure ``refresh``
        # swallowed; the text itself is logged there, redacted, under the job's name.
        _last_failed = True
        raise
    counts = topology.stats()
    if counts.get("stale"):
        _last_failed = True
        raise TopologyRefreshError("topology refresh failed; serving the previous snapshot")
    _last_failed = False
    last_refresh_at = _now()
    logger.debug(
        "Topology snapshot refreshed: nodes=%d links=%d hosts=%d",
        counts.get("nodes", 0),
        counts.get("links", 0),
        counts.get("hosts", 0),
    )
    return True


async def run(now: datetime | None = None) -> None:
    """Rebuild the topology snapshot once: the scheduler's 30-second tick.

    Callable with no arguments, which is how ``app.workers.scheduler`` runs it. A
    tick opens exactly one session through :func:`app.db.session.session_scope` —
    the block a worker opens for itself, never the request dependency — and hands
    it to :func:`refresh_once`. The failure is deliberately not caught: the
    scheduler records it against the ``topology`` job and logs it once at ``error``
    under that name — the single record of the failed tick — the next tick retries,
    and the previous graph keeps being served stale in the meantime.

    ``now`` is the clock a test injects to drive the cadence; the scheduler passes
    nothing, and a tick handed no clock reads the wall clock.
    """
    global _injected_now
    _injected_now = None if now is None else _as_utc(now)
    token = _tick_now.set(now)
    try:
        async with session_scope() as session:
            await refresh_once(session)
    finally:
        _tick_now.reset(token)


def is_stale() -> bool:
    """Whether the snapshot this worker serves is not known to be current.

    True when the most recent tick failed, when no tick has completed yet, and when
    the last successful one is more than two cadences old — 60 seconds at the
    30-second refresh. A worker that stopped, or whose rebuild keeps failing, must
    not leave a graph that presents itself as fresh; the graph itself is kept,
    because dropping it would replace the fleet's last known connections and ports
    with an empty map (plan 0.7.5).

    This is the worker's own view for ``WorkersHealth``, distinct from
    ``TopologyResponse.stale``: the topology service derives that one from the age
    of the snapshot it holds and the outcome of its last rebuild.
    """
    if _last_failed:
        return True
    last = last_refresh_at
    if last is None:
        return True
    return (_now() - _as_utc(last)) > _STALE_AFTER


def reset_topology_worker() -> None:
    """Clear the worker's own state, for tests that need a cold worker.

    Resets the recorded refresh time, the failure flag and the clock a tick was
    handed. It touches nothing in :mod:`app.services.topology`: the snapshot and
    its cache belong to that module, which clears them through its own
    ``reset_topology``, and this worker never discards a snapshot.
    """
    global last_refresh_at, _last_failed, _injected_now
    last_refresh_at = None
    _last_failed = False
    _injected_now = None
    _tick_now.set(None)
