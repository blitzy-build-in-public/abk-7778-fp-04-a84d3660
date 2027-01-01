"""The one composition of the control plane's health report: what every health surface reports.

Three surfaces report the backend's own state: the unauthenticated readiness probe
``GET /healthz``, the signed-in ``GET /api/v1/system/health`` and the SPA catch-all that
needs to know whether a dashboard bundle exists. ``app.main`` mounts the first and the
catch-all and ``app.api.routes_system`` serves the second, and ``app.main`` imports that
router to mount it, so the router cannot import ``app.main`` back without closing a cycle
at import time. The composition lives here instead: both modules import this one and this
module imports neither, so there is a single source for the five components, the two store
probes, the candidate bundle directories and the fixed detail strings below (plan 0.4.1,
plan 0.7.3, plan 0.14.1).

What this module fixes, and why:

* **The five components** — ``database``, ``influx``, ``agent_channels``, ``workers`` and
  ``static_bundle`` — are assembled here and nowhere else, so the two health endpoints
  cannot silently disagree about a component's state or its wording.
* **The detail strings are fixed.** Each names a state in words an operator can act on and
  none is derived from an exception or from a job's error text, so no detail can carry a
  DSN, a URL, a table or partition name, a filesystem path or a token (plan 0.4.7).
* **``GET /healthz`` withholds the per-job list and the connected-channel count.**
  ``WorkersHealth.jobs`` carries each job's ``last_error``, which is driver or client text
  that can name the DSN's host and port, a table or a partition, or a path on disk, and the
  ``agent_channels`` component's ``detail`` carries the number of live agent control
  channels. ``/healthz`` is unauthenticated — it is the compose healthcheck, so anything
  that can reach the published backend port reads it without a token — so
  :func:`compose_health_report` with ``include_jobs=False`` computes the workers
  component's ``ok`` and ``detail`` from the full job list and sends ``jobs: []``, and
  computes the ``agent_channels`` component without its counter: ``detail`` is ``None``
  when the sweep succeeded and the fixed :data:`CHANNEL_SWEEP_FAILED_DETAIL` sentence when
  it failed. The authenticated ``GET /api/v1/system/health`` passes ``include_jobs=True``
  and publishes the list and the count (plan 0.4.7, plan 0.7.4, plan 0.10.1: the probe
  reports database and storage separately).
* **``agent_channels.ok`` reflects the channel sweep.** The sweep is the ``agent_channels``
  scheduler job — :meth:`app.agent_hub.registry.AgentRegistry.reap_dead_connections` — so
  its ``last_error`` is the last reap outcome. A sweep that failed reports the component
  ``ok`` false with the fixed :data:`CHANNEL_SWEEP_FAILED_DETAIL` sentence — prefixed by
  the connected count on the authenticated ``GET /api/v1/system/health``, alone on
  ``/healthz``; the job's own error text is never echoed into this component, because
  ``/healthz`` publishes it unauthenticated.
* **The bundle root is resolved once per app.** :func:`static_root` caches the outcome on
  ``app.state``, so neither health surface re-runs
  :func:`app.static_bundle.find_bundle_root` over the candidate directories per request and
  a missing bundle is logged once rather than on every read.

Every probe and every collaborator is reached through its module
(:func:`app.db.session.check_database`, :func:`app.influx.client.get_influx`,
:func:`app.agent_hub.registry.stats`, :func:`app.workers.scheduler.status`) rather than
imported by name, so a test that patches the module attribute sees its patch take effect.
Importing this module reads no setting, opens no connection and touches no file.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Final, cast

from fastapi import FastAPI
from starlette.concurrency import run_in_threadpool

from app import static_bundle
from app.agent_hub import registry as hub_registry
from app.db import session as db_session
from app.influx import client as influx_client
from app.schemas.common import HealthComponent
from app.schemas.system import HealthReport, WorkersHealth, WorkerStatus
from app.settings import redact
from app.workers import scheduler

__all__ = [
    "BUNDLE_MISSING_DETAIL",
    "CHANNEL_SWEEP_FAILED_DETAIL",
    "DATABASE_UNREACHABLE_DETAIL",
    "STATIC_DIR",
    "STORAGE_UNAVAILABLE_DETAIL",
    "bundle_candidates",
    "compose_health_report",
    "influx_reachable",
    "static_root",
]

logger = logging.getLogger(__name__)

#: Where the built dashboard lives inside the runtime image: ``backend/Dockerfile`` copies
#: ``frontend/dist`` here, and a native run from the checkout finds the same build in the
#: repository's ``frontend/dist`` second (see :mod:`app.static_bundle`). Fixed paths and not
#: settings: plan 0.4.7 enumerates every environment variable this process reads and adds
#: none for the bundle.
STATIC_DIR: Final[Path] = static_bundle.RUNTIME_STATIC_DIR

#: The fixed detail strings the report carries when a component is not usable. Each names
#: the component's state in words an operator can act on and none can ever carry a DSN, a
#: URL, a path or a token (plan 0.14.2).
BUNDLE_MISSING_DETAIL: Final[str] = "dashboard bundle not found"
DATABASE_UNREACHABLE_DETAIL: Final[str] = "database unreachable"
STORAGE_UNAVAILABLE_DETAIL: Final[str] = "storage_unavailable"

#: The fixed sentence the ``agent_channels`` detail carries when the last channel sweep
#: failed. On the authenticated ``GET /api/v1/system/health`` it is the suffix after the
#: connected count, which is the fact that component publishes; on the unauthenticated
#: ``GET /healthz``, which carries no counter, it is the whole detail. Either way it says
#: why the component is not ``ok`` without echoing the job's error text.
CHANNEL_SWEEP_FAILED_DETAIL: Final[str] = "channel sweep failed"


def bundle_candidates() -> tuple[Path, ...]:
    """Return the directories the dashboard bundle may live in, in search order.

    :data:`STATIC_DIR` — the runtime image's ``/app/static`` — comes first and the
    checkout's ``frontend/dist`` second, for a backend run natively from the repository.
    The order is fixed rather than configurable because plan 0.4.7 adds no environment
    variable for the bundle. ``STATIC_DIR`` is read from this module's global on every
    call, so a test can point the search somewhere else through this seam.
    """
    return (STATIC_DIR, static_bundle.checkout_static_dir())


async def static_root(app: FastAPI) -> Path | None:
    """Return the SPA bundle directory, resolving the candidates once per app.

    The factory may not read the filesystem while this module is imported, so the first
    caller — the lifespan at startup, or a request in a test that runs without one —
    resolves the directories :func:`bundle_candidates` names off the event loop and caches
    the outcome on the app state. Every later caller — the SPA catch-all, ``GET /healthz``
    and ``GET /api/v1/system/health`` — reads the cached value, so the search runs once per
    app and never per request. A missing bundle is logged once, here, naming every
    directory searched, and the API is served without the SPA.

    The cache is probed with :func:`getattr` so a bare ``FastAPI()`` a test builds without
    the factory's state still answers: an app with neither flag has no cached outcome yet
    and resolves the bundle on its first caller.
    """
    state = app.state
    if getattr(state, "static_root_resolved", False):
        return cast(Path | None, state.static_root)
    candidates = bundle_candidates()
    root = await run_in_threadpool(static_bundle.find_bundle_root, candidates)
    if root is None:
        logger.warning(
            "Dashboard bundle not found in %s: serving the API without the SPA",
            ", ".join(str(candidate) for candidate in candidates),
        )
    state.static_root = root
    state.static_root_resolved = True
    return root


async def influx_reachable() -> bool:
    """Report whether storage is usable for the health report; any failure is ``False``.

    ``InfluxStore.ping`` already bounds itself and never raises, but resolving the store
    reads the settings on first use, so the probe is wrapped as well: a health endpoint
    that raises is worse than one that reports storage degraded.

    A reachable server is not enough: plan 0.7.4 has a bootstrap that cannot ensure the
    buckets or the rollup tasks mark storage degraded, and the store records that outcome
    in ``bootstrap_error``. The startup pass and the ``influx_tasks`` job both clear it, so
    the degradation heals on the first bootstrap that succeeds. The warning carries the
    exception class and the redacted message only — a driver error can name the target and
    the URL holds the token.
    """
    try:
        store = influx_client.get_influx()
        reachable = await store.ping()
    except Exception as error:
        logger.warning(
            "InfluxDB health probe failed: %s: %s", type(error).__name__, redact(str(error))
        )
        return False
    if not reachable:
        return False
    return store.bootstrap_error is None


def _agent_channels_component(
    channels: Mapping[str, int],
    jobs: Sequence[WorkerStatus],
    *,
    include_count: bool,
) -> HealthComponent:
    """Return the ``agent_channels`` component: the sweep's outcome, and the count if asked.

    ``ok`` is derived from the channel sweep's last outcome — the ``agent_channels`` job in
    ``jobs`` — so a registry sweep that failed reports the component ``ok`` false with the
    fixed :data:`CHANNEL_SWEEP_FAILED_DETAIL` detail; the job's error text is deliberately
    not echoed. A job list without an ``agent_channels`` entry is not a fault: it means no
    sweep has reported one.

    ``include_count`` decides whether ``detail`` carries the count of connected agent
    channels. The authenticated ``GET /api/v1/system/health`` passes ``True`` and gets
    ``"<N> connected"``, with the fixed suffix when the sweep failed. The unauthenticated
    ``GET /healthz`` passes ``False`` and gets no counter at all — ``None`` when the sweep
    succeeded, the fixed sentence alone when it failed — because anything that can reach
    the published backend port reads the probe without a token, and the number of live
    agent control channels is internal state an unauthenticated client has no claim to
    (plan 0.4.7, plan 0.10.1).
    """
    connected = channels.get("connected", 0)
    sweep = next((job for job in jobs if job.job == scheduler.JOB_AGENT_CHANNELS), None)
    failed = sweep is not None and sweep.last_error is not None
    if not include_count:
        return HealthComponent(
            ok=not failed,
            detail=CHANNEL_SWEEP_FAILED_DETAIL if failed else None,
        )
    detail = f"{connected} connected"
    if failed:
        return HealthComponent(ok=False, detail=f"{detail}; {CHANNEL_SWEEP_FAILED_DETAIL}")
    return HealthComponent(ok=True, detail=detail)


async def compose_health_report(app: FastAPI, *, include_jobs: bool) -> tuple[HealthReport, bool]:
    """Build the one five-component health report, and say whether PostgreSQL answered.

    The two store probes are independent and each bounded at two seconds, so they run
    together: one stalled store then costs the report two seconds rather than four, and the
    whole answer stays inside the three-second readiness budget. The agent registry's
    counts, the scheduler's job outcomes and the cached bundle root finish the report; the
    second return value is the database probe's answer, which is what ``GET /healthz``'s
    ``503`` gates on.

    ``include_jobs`` decides whether the report publishes what the unauthenticated probe
    withholds: the ``workers`` component's per-job list and the ``agent_channels``
    component's connected-channel count. With ``True`` — the authenticated
    ``GET /api/v1/system/health`` — ``jobs`` carries every job's last outcome, whose
    ``last_error`` is the redacted failure text, and ``agent_channels.detail`` carries the
    count. With ``False`` — the unauthenticated ``GET /healthz`` — the components' ``ok``
    and ``detail`` are still computed from the same inputs, ``jobs`` is empty and the
    channel component carries no counter, so neither a job's error text nor the number of
    live agent control channels leaves the process on a surface anyone who can reach the
    port reads without a token (plan 0.4.7, plan 0.10.1).
    """
    database_ok, influx_ok = await asyncio.gather(db_session.check_database(), influx_reachable())
    channels = hub_registry.stats()
    jobs: list[WorkerStatus] = scheduler.status()
    failing = [job.job for job in jobs if job.last_error is not None]
    root = await static_root(app)
    report = HealthReport(
        database=HealthComponent(
            ok=database_ok,
            detail=None if database_ok else DATABASE_UNREACHABLE_DETAIL,
        ),
        influx=HealthComponent(
            ok=influx_ok,
            detail=None if influx_ok else STORAGE_UNAVAILABLE_DETAIL,
        ),
        agent_channels=_agent_channels_component(channels, jobs, include_count=include_jobs),
        workers=WorkersHealth(
            ok=not failing,
            detail=None if not failing else f"failing jobs: {', '.join(failing)}",
            jobs=jobs if include_jobs else [],
        ),
        static_bundle=HealthComponent(
            ok=root is not None,
            detail=None if root is not None else BUNDLE_MISSING_DETAIL,
        ),
    )
    return report, database_ok
