"""Integration tests for the control plane's own health views and its exposure rule.

Three surfaces of plan 0.7.3 are exercised over the real application, the real schema and
the real ``app.workers.scheduler`` state: ``GET /api/v1/system/health`` (plan 0.7.3,
0.4.1), ``GET /healthz`` (plan 0.4.1, 0.10.1) and ``GET /api/v1/settings/channels``
(plan 0.4.7). What is asserted is what an operator and a browser receive:

* the component report names ``database``, ``influx``, ``agent_channels`` and ``workers``
  **separately**, each a ``{ok, detail}`` component, so a store outage is visible without
  the API being down;
* the ``workers`` component publishes one entry per background job with its last run time
  and its last error, so a failing loop is surfaced instead of swallowed and one failing
  job cannot hide the others (plan 0.7.4);
* the channel status is admin-only and its body is **exactly**
  ``{email: {enabled, from}, slack: {enabled}}`` — no webhook URL, no SMTP credential, no
  token, in any state (plan 0.4.7);
* ``GET /healthz`` reports database and storage reachability separately for the compose
  healthcheck.

**Fakes at the boundary.** The database is real (``tests/conftest.py`` builds it from the
shipped migrations), while the two network peers are installed at their documented
boundaries: ``fake_influx`` replaces ``app.influx.client.get_influx`` and
``fake_registry`` replaces ``app.agent_hub.registry.registry``. That is how a component's
health is toggled without a real peer — ``fake_influx.fail()`` degrades storage,
``fake_registry.register()`` adds a connected agent channel — and no router, service,
schema or scheduler line is patched, replaced or stubbed. The one substitution this module
makes inside the scheduler is the registry of jobs itself, the same seam
``tests/unit/test_main_app.py`` uses to keep the loops from ticking: a ``Scheduler``
holding two named jobs whose ticks this module chooses.

Three details of the delivered contract are asserted here, each as the product implements
it:

1. *Where the ``503`` comes from.* ``GET /api/v1/system/health`` answers ``503`` with
   ``storage_unavailable`` naming the relational store while PostgreSQL is unreachable at
   the credential read, because the credential gate fails first: the route authenticates.
   The route's handler never answers ``503`` itself (``app/api/routes_system.py``): it
   reports ``database.ok = False`` at ``200`` so the dashboard renders that component
   instead of an error page. Both halves are asserted below: the ``503`` from the
   credential gate, and ``200`` carrying
   ``database = {ok: false, detail: "database unreachable"}`` when the handler's own
   probe fails. ``GET /healthz``, which needs no sign-in, is where the ``503`` gates the
   container. That ``503`` is answered from the readiness probe's own pool, which
   ``app.db.session`` keeps off the application pool, so a burst holding every application
   connection cannot produce it.
2. *The job vocabulary.* The report publishes the twelve job names ``docs/api.md`` and
   ``app/schemas/system.py`` document — the nine scheduled loops, the two ingest stages
   and the notification dispatcher. The set of reported names is asserted to be exactly
   that documented set, so an invented name fails, and the six loops a report must always
   carry are asserted as a subset of it.
3. *What stamps ``last_run_at``.* The scheduler stamps a successful tick with
   ``datetime.now(UTC)`` rather than an injected clock — there is no ``now`` fixture in
   ``tests/conftest.py``. The worker cases therefore drive the scheduler the router
   reports and bracket the stamp between the two instants the test reads around the tick,
   which is a real value from a real tick without making the assertion depend on how long
   anything took. They substitute that scheduler's job registry rather than call
   ``run_job_once``, which ticks the jobs ``default_jobs()`` registers: the failing loop
   they need beside the healthy one is a tick of this module's own choosing.

No user rules govern this folder (plan 0.12 records that none were provided). Every
credential-shaped constant below is unmistakably a test value: it carries the ``test-`` or
``not-a-real`` marker, and the webhook URL points at ``hooks.example.test``, so no
plausible Slack or SMTP endpoint appears in this file.

**What this module restores.** Entering the real lifespan changes two pieces of
process-global state — the notification dispatcher's workers and the logging controls
``app.main.configure_logging`` and ``app.settings.install_log_redaction`` install — and
the application itself undoes neither. ``tests/conftest.py``'s ``lifespan`` fixture
already snapshots and restores the record factory, its delegate, the loggers and the
handler filters when the lifespan exits, and ``reset_singletons`` puts the interpreter's
own factory back around every test; the two autouse fixtures here put the state back
after every case as well, so this module's cases stay self-contained and the suite does
not depend on the order its files run in (plan 0.14.2). A root logger left at INFO emits
library records that a later case reads out of ``caplog`` and asserts are absent, and a
handler, filter list or level the lifespan changed would otherwise stand for the rest of
the process.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool

from app import settings as settings_module
from app.api.deps import get_settings_dep
from app.db import session as db_session_module
from app.db.session import get_session
from app.main import HEALTHZ_PATH
from app.schemas.common import ErrorCode
from app.services import ingest, notifications
from app.settings import Settings
from app.workers import liveness
from app.workers import scheduler as scheduler_module
from tests.conftest import BackgroundLoops, FakeAgentRegistry, FakeInflux

pytestmark = pytest.mark.integration

#: The three surfaces this module covers (plan 0.7.3): the signed-in component report, the
#: unauthenticated container probe and the admin-only channel status.
HEALTH_PATH = "/api/v1/system/health"
CHANNELS_PATH = "/api/v1/settings/channels"

#: Every job name the health report may publish: the nine loops
#: ``app.workers.scheduler.default_jobs`` registers, the two ingest stages of
#: ``app.services.ingest`` and the notification dispatcher ``scheduler.status`` composes
#: beside them. Built from the constants rather than transcribed, so a renamed job fails
#: here instead of drifting.
_DOCUMENTED_JOBS: frozenset[str] = frozenset(
    {
        scheduler_module.JOB_LIVENESS,
        scheduler_module.JOB_EVALUATION,
        scheduler_module.JOB_TOPOLOGY,
        scheduler_module.JOB_LOG_PARTITIONS,
        scheduler_module.JOB_RETENTION,
        scheduler_module.JOB_INFLUX_TASKS,
        scheduler_module.JOB_AGENT_CHANNELS,
        scheduler_module.JOB_HOUSEKEEPING,
        scheduler_module.JOB_UPTIME_CLOSER,
        scheduler_module.JOB_NOTIFICATIONS,
        ingest.JOB_INGEST_EVALUATION,
        ingest.JOB_INGEST_DISCOVERY,
    }
)

#: The six loops a report must always carry: the liveness sweep, alert evaluation, the
#: topology refresh, log partition maintenance, retention and the Influx task sync.
#: Asserted as a subset of :data:`_DOCUMENTED_JOBS`.
_REQUIRED_JOBS: tuple[str, ...] = (
    scheduler_module.JOB_LIVENESS,
    scheduler_module.JOB_EVALUATION,
    scheduler_module.JOB_TOPOLOGY,
    scheduler_module.JOB_LOG_PARTITIONS,
    scheduler_module.JOB_RETENTION,
    scheduler_module.JOB_INFLUX_TASKS,
)

#: The interval given to each job of a substituted scheduler. Every loop runs its first
#: tick immediately and then sleeps one interval, so a cadence this long makes a test's
#: scheduler tick exactly once: no repetition to wait for and no interleaving.
_ONE_TICK_SECONDS = 3_600.0

#: A DSN whose port nothing listens on: the probe built from it fails to connect rather
#: than timing out, so the database component is reported unreachable in milliseconds.
_UNREACHABLE_DSN = (
    "postgresql+asyncpg://fleetview:test-unreachable-not-a-real@127.0.0.1:1/fleetview"
)

#: The stored password of a DSN a failing job names in its error text. The scheduler
#: redacts it before publishing, which is what the failure case asserts.
_FAILING_PASSWORD = "test-unreachable-not-a-real-pw"
_FAILING_DSN = f"postgresql+asyncpg://fleetview:{_FAILING_PASSWORD}@127.0.0.1:5432/fleetview"

#: The channel configuration the status route reports: the sender it echoes, and the two
#: credentials and the endpoint it must never echo.
SENDER = "alerts@fleetview.test"
SMTP_HOST = "smtp.fleetview.test"
SMTP_USERNAME = "test-mailer-username-not-a-real"
SMTP_PASSWORD = "test-mailer-password-not-a-real"
WEBHOOK_URL = "https://hooks.example.test/services/not-a-real"
#: A plain-http webhook: refused by ``app.settings`` because the URL is itself the
#: credential and must not cross the public internet in clear text.
MALFORMED_WEBHOOK_URL = "http://hooks.example.test/services/not-a-real"

#: The channel members plan 0.4.7 fixes. Asserted as exact key sets at both levels: the
#: model is closed, so a credential-bearing field could not be added without failing here.
_CHANNEL_MEMBERS = frozenset({"email", "slack"})
_EMAIL_MEMBERS = frozenset({"enabled", "from"})
_SLACK_MEMBERS = frozenset({"enabled"})

#: The four components plan 0.7.3 names for the report, and the one further component the
#: delivered ``HealthReport`` carries beside them. The bundle is tolerated rather than
#: asserted, and any other key is policed for shape only.
_NAMED_COMPONENTS = ("database", "influx", "agent_channels", "workers")

#: The loggers ``app.settings.install_log_redaction`` touches — the root logger among
#: them, which ``app.main.configure_logging`` also gives a handler and a level — read off
#: the configuration module rather than transcribed, so the set this module restores is
#: the set the application changes.
_LOGGING_LOGGERS: tuple[str, ...] = settings_module._REDACTED_LOGGER_NAMES

#: The members every component carries. ``workers`` adds its ``jobs`` list, which is why
#: the shape check is a subset rather than an equality.
_COMPONENT_MEMBERS = frozenset({"ok", "detail"})

#: How many event-loop turns a wait in this module may take before a test fails. Every state
#: these tests wait for is produced in this process on this loop: the scheduler stamps a job's
#: first tick the moment it returns and records a raising tick's error on the job record
#: ``Scheduler.status`` reads. Turns of the loop, not seconds of the host's clock, are
#: therefore what a wait is bounded by — a loaded or descheduled host can spend an arbitrary
#: amount of wall-clock time inside one turn while the application is behaving, so a bound on
#: the clock would fail there while the tick was correct. A turn bound still fails rather than
#: hangs, because every turn hands control back to the loop and the turns are counted: a
#: state that can never be reached is reported after ``_WAIT_TURNS`` turns instead of
#: spinning forever.
_WAIT_TURNS = 10_000

#: The turns a wait spends on a bare yield before each turn costs real time instead. The
#: first turns are the common case: the two failing ticks these waits watch raise inside the
#: loop, so their job record is stamped within a turn or two and a bare yield reaches it at no
#: cost. The liveness tick is the exception: it opens a session through ``session_scope`` and
#: queries PostgreSQL over the loop's sockets, so its rows arrive when the database answers,
#: however many turns the loop takes meanwhile. From ``_SPIN_TURNS`` on, each turn waits
#: ``_TURN_DELAY``, which gives that round trip up to
#: ``(_WAIT_TURNS - _SPIN_TURNS) * _TURN_DELAY`` seconds of real time to answer while leaving
#: the bound on turns.
_SPIN_TURNS = 32
_TURN_DELAY = 0.005


@pytest.fixture(autouse=True)
def _notification_state() -> Iterator[None]:
    """Start and end each case with no notification worker, queue or breaker left behind.

    ``workers.ok`` is false whenever an enabled channel has no running dispatcher, so a
    test that left a worker task or a last failure behind would decide the next test's
    answer. ``reset_notifications`` clears the process-wide state and replaces both
    queues — an ``asyncio.Queue`` binds its waiters to the loop that first waited on it,
    so a queue carried over from an earlier test raises on this one.
    """
    notifications.reset_notifications()
    try:
        yield
    finally:
        notifications.reset_notifications()


@pytest.fixture(autouse=True)
def _restored_logging_state() -> Iterator[None]:
    """Put back the process-global logging state that entering the lifespan changes.

    Starting the application runs ``app.main.configure_logging`` and then
    ``app.settings.install_log_redaction`` (plan 0.4.7): the first gives the root logger a
    JSON handler and raises its level to INFO, the second installs a fresh log-record
    factory around its delegate and attaches :class:`~app.settings.RedactionFilter` to the
    root logger, the loggers it names and their handlers. Both are idempotent and neither
    is undone by the application itself, so what the lifespan leaves behind outlives the
    test that entered it:

    * a root logger left at INFO emits library records that a later case reads out of
      ``caplog`` and asserts are absent;
    * a handler, filter list or level the lifespan changed would otherwise stand for the
      rest of the process.

    ``tests/conftest.py``'s ``lifespan`` fixture snapshots and restores the record
    factory, its delegate, the loggers and the handler filters when the lifespan exits, and
    ``reset_singletons`` puts the interpreter's own factory back around every test. This
    fixture keeps that restore local to the module so its cases stay self-contained when
    it runs alone. The factory is part of that same state, and its chain is acyclic by
    construction: ``install_log_redaction`` builds a fresh factory around its delegate per
    install, so the chain ends at the interpreter's factory and cannot call itself.

    The snapshot mirrors the ones ``tests/integration/test_cli_seed.py`` and
    ``tests/unit/test_settings_redaction.py`` take for their own commands and cases, so the
    suite does not depend on file order (plan 0.14.2).
    """
    factory = logging.getLogRecordFactory()
    loggers = {name: logging.getLogger(name) for name in _LOGGING_LOGGERS}
    snapshot = {
        name: (list(logger.handlers), list(logger.filters), logger.level, logger.propagate)
        for name, logger in loggers.items()
    }
    handler_filters = [
        (handler, list(handler.filters))
        for handlers, _, _, _ in snapshot.values()
        for handler in handlers
    ]
    try:
        yield
    finally:
        logging.setLogRecordFactory(factory)
        for handler, filters in handler_filters:
            handler.filters = filters
        for name, (handlers, filters, level, propagate) in snapshot.items():
            logger = logging.getLogger(name)
            logger.handlers = handlers
            logger.filters = filters
            logger.setLevel(level)
            logger.propagate = propagate


# ---------------------------------------------------------------------------------------
# Helpers: the report's shape, an error envelope and a bounded wait for a tick
# ---------------------------------------------------------------------------------------


async def _health(
    client: httpx.AsyncClient, headers: Mapping[str, str] | None = None
) -> dict[str, Any]:
    """Read the component report and return its parsed body, asserting the 200 it fixes.

    ``GET /api/v1/system/health`` answers ``200`` whenever the handler is reached, with
    each component's own flag carrying the state. The one request that answers anything
    else is the store outage the credential gate refuses, which its case issues directly
    so it can read the envelope.
    """
    response = await client.get(HEALTH_PATH, headers=dict(headers or {}))
    assert response.status_code == 200, response.text
    body = response.json()
    assert isinstance(body, dict), "the component report is one JSON object"
    return body


def _component(body: Mapping[str, Any], name: str) -> dict[str, Any]:
    """Return the ``{ok, detail}`` component ``name``, asserting its documented shape.

    The whole body's key set is deliberately not asserted: ``workers`` carries its
    ``jobs`` list beside the two members and the report carries the dashboard bundle
    beside the four components plan 0.7.3 names. ``detail`` is null while the component
    is healthy and a sentence an operator can act on while it is not, so a blank string
    fails here rather than reading as a healthy blank.
    """
    assert name in body, f"the health report has no {name!r} component"
    component = body[name]
    assert isinstance(component, Mapping), f"{name} is not a component object"
    missing = _COMPONENT_MEMBERS - set(component)
    assert not missing, f"{name} is missing {sorted(missing)}: it carries {sorted(component)}"
    assert isinstance(component["ok"], bool), f"{name}.ok is not a boolean"
    detail = component["detail"]
    assert detail is None or (isinstance(detail, str) and detail.strip() != ""), (
        f"{name}.detail must be null or a sentence an operator can act on, got {detail!r}"
    )
    return dict(component)


def _jobs(body: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """Return the ``workers.jobs`` entries keyed by job name, each shape-asserted.

    One entry per job and no duplicate name: ``WorkerStatus.job`` is the key the dashboard
    reads, so two entries under one name would let a second outcome hide the first.
    """
    assert "workers" in body, "the health report has no 'workers' component"
    workers = body["workers"]
    assert isinstance(workers, Mapping), "the workers component is not an object"
    entries = workers.get("jobs")
    assert isinstance(entries, list) and entries, "the workers component lists no job"
    by_name: dict[str, dict[str, Any]] = {}
    for entry in entries:
        assert isinstance(entry, Mapping), "a worker entry is not an object"
        assert set(entry) == {"job", "last_run_at", "last_error"}, (
            f"a worker entry carries other members than the three documented: {sorted(entry)}"
        )
        job, last_run_at, last_error = entry["job"], entry["last_run_at"], entry["last_error"]
        assert isinstance(job, str) and job.strip() != "", "a worker entry has no job name"
        assert last_run_at is None or isinstance(last_run_at, str), (
            f"{job}.last_run_at is neither a timestamp nor null"
        )
        assert last_error is None or isinstance(last_error, str), (
            f"{job}.last_error is neither text nor null"
        )
        by_name[job] = dict(entry)
    assert len(by_name) == len(entries), "a job name appears twice in the workers component"
    return by_name


def _instant(value: str) -> datetime:
    """Parse one wire timestamp into an aware UTC instant, refusing a naive one."""
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    assert parsed.tzinfo is not None, f"{value!r} carries no offset"
    return parsed.astimezone(UTC)


def _error(response: httpx.Response) -> dict[str, Any]:
    """Return the ``error`` object of the uniform envelope, asserting the outer shape."""
    body = response.json()
    assert set(body) == {"error"}, f"not the uniform envelope: {sorted(body)}"
    error = body["error"]
    assert set(error) == {"code", "message", "details"}, (
        f"the error object carries other members than the three documented: {sorted(error)}"
    )
    assert isinstance(error["message"], str) and error["message"].strip() != ""
    assert error["details"] == {}
    return dict(error)


async def _wait_for(predicate: Callable[[], bool], *, what: str) -> None:
    """Yield event-loop turns until ``predicate`` holds, failing past the turn bound.

    The wait is for one in-process tick to return, never for a duration the test asserts
    on: every assertion below reads state that exists only once the tick has completed.
    The bound is turns of the event loop rather than seconds of the host's clock, because
    everything these waits observe is produced by the tick tasks this test started on its
    own loop: a loaded or descheduled host can stretch the wall clock between two turns
    without the scheduler doing anything wrong, and a wait that gave up on the clock would
    fail there while the tick was correct. Yielding a turn is also what lets the liveness
    tick's database round trip answer, so from :data:`_SPIN_TURNS` on each turn waits
    :data:`_TURN_DELAY`. A predicate that can never hold still fails instead of hanging,
    because every turn hands control back to the loop and the turns are counted, and the
    failure names the outcome the wait was for.
    """
    for turn in range(_WAIT_TURNS):
        if predicate():
            return
        await asyncio.sleep(0 if turn < _SPIN_TURNS else _TURN_DELAY)
    raise AssertionError(f"{what} was not reached within {_WAIT_TURNS} event-loop turns")


@asynccontextmanager
async def _dispatcher_running(loops: BackgroundLoops) -> AsyncIterator[None]:
    """Run the notification dispatcher's workers for the duration of the block.

    ``no_background_loops`` wraps ``Scheduler.start`` and the notification dispatcher's
    own ``start`` so the lifespan's calls record the start without spawning a task while
    the fixture is armed, which is what keeps a sweep out of an assertion. Disarming it
    for the block is the seam the fixture documents ("Unarmed they delegate"): the workers
    then start exactly as the lifespan starts them, so ``workers.ok`` can be asserted
    healthy instead of reporting a dispatcher the test itself suppressed, and a case that
    drives a scheduler of its own can start it the same way. Nothing is queued, so both
    workers wait on an empty queue and no SMTP server or webhook is contacted. The
    lifespan has already run its own starts by the time a case reaches here, so nothing
    but this block starts a loop while it is unarmed.
    """
    armed = loops.armed
    loops.armed = False
    try:
        await notifications.start()
        yield
    finally:
        await notifications.stop()
        loops.armed = armed


# ---------------------------------------------------------------------------------------
# GET /api/v1/system/health — each component reported apart (plan 0.7.3, 0.4.1)
# ---------------------------------------------------------------------------------------


async def test_health_reports_every_named_component_separately_while_all_are_healthy(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    no_background_loops: BackgroundLoops,
) -> None:
    """A viewer reads the four components plan 0.7.3 names, each ``ok`` with no fault."""
    async with _dispatcher_running(no_background_loops):
        body = await _health(client, viewer_headers)

    for name in _NAMED_COMPONENTS:
        assert _component(body, name)["ok"] is True, f"{name} is degraded in a healthy run"
    # A healthy component carries no sentence for an operator: only a fault does. The
    # channel count is the one detail that is always present, because it is the fact the
    # component reports rather than a fault to act on.
    assert _component(body, "database") == {"ok": True, "detail": None}
    assert _component(body, "influx") == {"ok": True, "detail": None}
    assert _component(body, "workers")["detail"] is None
    assert _component(body, "agent_channels") == {"ok": True, "detail": "0 connected"}

    # The delivered report carries the dashboard bundle beside the four named components.
    # Tolerated rather than asserted — whether a checkout holds a built SPA is not this
    # module's contract — but every component it does carry must have the same shape.
    for extra in sorted(set(body) - set(_NAMED_COMPONENTS)):
        _component(body, extra)


async def test_health_degrades_storage_alone_and_keeps_serving_the_dashboard(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    no_background_loops: BackgroundLoops,
    fake_influx: FakeInflux,
) -> None:
    """An unreachable time-series store moves ``influx`` only; the API still answers.

    Alert evaluation runs on the report in hand and delivery is queued per channel
    (plan 0.3.3), so storage is the one component this outage is allowed to move: the
    database, the agent channels and the workers stay ``ok`` and the request answers 200.
    """
    fake_influx.fail()

    async with _dispatcher_running(no_background_loops):
        body = await _health(client, viewer_headers)

    storage = _component(body, "influx")
    assert storage["ok"] is False
    assert storage["detail"] == ErrorCode.storage_unavailable.value
    assert _component(body, "database") == {"ok": True, "detail": None}
    assert _component(body, "agent_channels") == {"ok": True, "detail": "0 connected"}
    assert _component(body, "workers")["ok"] is True

    # The outage is recoverable in the same process: storage heals and the report follows.
    fake_influx.recover()
    async with _dispatcher_running(no_background_loops):
        recovered = await _health(client, viewer_headers)
    assert _component(recovered, "influx") == {"ok": True, "detail": None}


async def test_health_answers_503_while_postgres_is_unreachable_at_the_credential_read(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    db_session: AsyncSession,
    app_instance: FastAPI,
) -> None:
    """An unreachable store answers the 503 envelope, naming the relational store.

    The handler never answers 503 itself; the credential gate this route authenticates
    through fails first, and ``app.db.session.database_unavailable`` classifies the
    driver's connectivity failure. It is the one case the endpoint fails, and it must be:
    a store or an agent outage cannot take the health surface down with it.
    """
    outage = _OutageSession(db_session, ConnectionRefusedError(111, "Connection refused"))
    healthy_override = app_instance.dependency_overrides[get_session]

    async def _outage_session() -> AsyncIterator[AsyncSession]:
        yield outage

    app_instance.dependency_overrides[get_session] = _outage_session
    try:
        response = await client.get(HEALTH_PATH, headers=viewer_headers)
    finally:
        app_instance.dependency_overrides[get_session] = healthy_override

    assert response.status_code == 503
    error = _error(response)
    assert error["code"] == ErrorCode.storage_unavailable.value
    # The failing component is named in the envelope's own words: the relational store is
    # the database, and no other component is implicated.
    assert "relational store" in error["message"]
    assert "influx" not in error["message"]
    assert outage.gets == 1, "the credential check is the one store read that runs"
    assert "Connection refused" not in error["message"], "the driver's text is not echoed"

    # The same request answers again as soon as the store is reachable: the 503 was the
    # outage and not the endpoint.
    recovered = await client.get(HEALTH_PATH, headers=viewer_headers)
    assert recovered.status_code == 200


async def test_health_reports_the_database_component_unreachable_when_its_probe_fails(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The handler's own database probe is what answers the component flag at 200.

    ``GET /api/v1/system/health`` answers 200 whenever it is reached, so a store the probe
    cannot reach is reported as the ``database`` component this dashboard renders. The
    probe engine — the pool ``app.db.session.check_database`` checks out of, and not the
    application pool — is pointed at an engine whose port nothing listens on, while the
    real ``check_database`` still runs and still bounds itself.
    """
    unreachable = create_async_engine(_UNREACHABLE_DSN, poolclass=NullPool)
    monkeypatch.setattr(db_session_module, "_get_probe_engine", lambda: unreachable)
    try:
        body = await _health(client, viewer_headers)
    finally:
        await unreachable.dispose()

    assert _component(body, "database") == {"ok": False, "detail": "database unreachable"}
    assert _component(body, "influx")["ok"] is True, "the two store probes are independent"
    assert _component(body, "agent_channels")["ok"] is True


async def test_health_counts_the_agent_channels_it_is_holding(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    fake_registry: FakeAgentRegistry,
    make_host: Callable[..., Any],
) -> None:
    """The channel component reports the count a connected, then dropped, agent moves.

    The count comes from the registry at the boundary, which is the fact this component
    exists to publish: an agent that never connected and one that dropped look the same
    to the channel component, and neither is an error — the host's own status is where a
    silent agent is reported (plan 0.4.6).
    """
    host, _token = await make_host(name="system-health-channel-host")

    before = _component(await _health(client, viewer_headers), "agent_channels")
    fake_registry.register(host.id)
    connected = _component(await _health(client, viewer_headers), "agent_channels")
    fake_registry.unregister(host.id)
    dropped = _component(await _health(client, viewer_headers), "agent_channels")

    assert before == {"ok": True, "detail": "0 connected"}
    assert connected == {"ok": True, "detail": "1 connected"}
    assert dropped == {"ok": True, "detail": "0 connected"}


async def test_health_publishes_exactly_the_documented_jobs(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    no_background_loops: BackgroundLoops,
) -> None:
    """Every job name the report lists is a documented one, and all of them are listed.

    The scheduler the router reports holds the real ``default_jobs()``, so this is the
    vocabulary both health endpoints publish beside the two ingest stages and the
    notification dispatcher. The six loops a report must always carry — ``liveness``,
    ``evaluation``, ``topology``, ``log_partitions``, ``retention`` and ``influx_tasks`` —
    are asserted separately as a subset. The entry into the lifespan is asserted too: the
    list is what the scheduler the application actually started runs, not a list built by
    the test.
    """
    jobs = _jobs(await _health(client, viewer_headers))

    assert no_background_loops.lifespan_started, "the lifespan never reached scheduler.start()"

    missing = sorted(_DOCUMENTED_JOBS - set(jobs))
    invented = sorted(set(jobs) - _DOCUMENTED_JOBS)
    assert not missing, f"the report omits documented jobs: {missing}"
    assert not invented, f"the report names jobs that are not documented: {invented}"
    for name in _REQUIRED_JOBS:
        assert name in jobs, f"the report omits the {name} job the plan names"


async def test_health_surfaces_a_failing_job_without_hiding_its_healthy_siblings(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    no_background_loops: BackgroundLoops,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One failing loop is named with its redacted error while the rest report their own.

    The scheduler under the report is replaced by one holding two jobs: the real liveness
    sweep, and a tick that fails naming a DSN. Each loop ticks once on start, so the
    success moves that job's ``last_run_at`` and the failure lands in the other job's
    ``last_error`` with the DSN's password redacted. ``workers.ok`` is false and its
    detail names the failing job; the ingest stages and the dispatcher keep reporting
    their own state, which is the failure isolation plan 0.7.4 requires.
    """

    async def _broken() -> None:
        raise RuntimeError(f"could not reach {_FAILING_DSN}")

    replacement = scheduler_module.Scheduler(
        [
            scheduler_module.Job(
                name=scheduler_module.JOB_LIVENESS,
                interval_seconds=_ONE_TICK_SECONDS,
                tick=liveness.run,
            ),
            scheduler_module.Job(
                name=scheduler_module.JOB_TOPOLOGY,
                interval_seconds=_ONE_TICK_SECONDS,
                tick=_broken,
            ),
        ]
    )
    monkeypatch.setattr(scheduler_module, "scheduler", replacement)

    before = datetime.now(UTC)
    async with _dispatcher_running(no_background_loops):
        await replacement.start()
        try:
            await _wait_for(
                lambda: all(
                    job.last_run_at is not None or job.last_error is not None
                    for job in replacement.status()
                ),
                what="every job of the substituted scheduler to record its first tick",
            )
        finally:
            await replacement.stop()
        after = datetime.now(UTC)
        body = await _health(client, viewer_headers)

    jobs = _jobs(body)
    assert set(jobs) <= _DOCUMENTED_JOBS, "a substituted job invented a name"

    healthy = jobs[scheduler_module.JOB_LIVENESS]
    assert healthy["last_error"] is None
    assert healthy["last_run_at"] is not None, "a tick that returned must stamp its run"
    # The stamp is the scheduler's own ``datetime.now(UTC)`` read of the process clock,
    # bracketed here by the two instants around the tick rather than injected: no clock
    # fixture reaches the scheduler (see the module docstring).
    assert before <= _instant(healthy["last_run_at"]) <= after

    failing = jobs[scheduler_module.JOB_TOPOLOGY]
    assert failing["last_run_at"] is None, "a tick that raised did not complete"
    assert failing["last_error"] is not None
    assert failing["last_error"].startswith("RuntimeError: ")
    assert _FAILING_PASSWORD not in failing["last_error"], "the DSN's password reached the news"
    assert "***" in failing["last_error"], "the error text is not redacted"

    workers = _component(body, "workers")
    assert workers["ok"] is False
    assert workers["detail"] == f"failing jobs: {scheduler_module.JOB_TOPOLOGY}", (
        "the detail names the failing job and only that job"
    )

    # The jobs beside the failing one are unaffected: the two ingest stages report their
    # own outcome, and the dispatcher started for this case reports a running worker.
    for name in (ingest.JOB_INGEST_EVALUATION, ingest.JOB_INGEST_DISCOVERY):
        assert jobs[name]["last_error"] is None
    assert jobs[scheduler_module.JOB_NOTIFICATIONS]["last_error"] is None
    assert jobs[scheduler_module.JOB_NOTIFICATIONS]["last_run_at"] is None


async def test_health_is_readable_by_every_role_and_refuses_an_anonymous_caller(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    """Viewer and above read the report; no credential is 401 in the uniform envelope."""
    anonymous = await client.get(HEALTH_PATH)

    assert anonymous.status_code == 401
    assert _error(anonymous)["code"] == ErrorCode.unauthorized.value
    for role, headers in (
        ("admin", admin_headers),
        ("operator", operator_headers),
        ("viewer", viewer_headers),
    ):
        response = await client.get(HEALTH_PATH, headers=headers)
        assert response.status_code == 200, f"the {role} role should read the report"


class _OutageSession:
    """A request session whose primary-key read fails as an unreachable PostgreSQL does.

    The real session is delegated to for everything else, so the one store read that runs
    before any handler on this route — the ``users`` row ``app.api.deps.get_current_user``
    loads — is the one that fails. The raised ``ConnectionRefusedError`` is what asyncpg's
    failure to connect surfaces as, which is the class
    ``app.db.session.database_unavailable`` classifies as an outage.
    """

    def __init__(self, session: AsyncSession, error: Exception) -> None:
        self._session = session
        self._error = error
        self.gets = 0

    def __getattr__(self, name: str) -> Any:
        """Delegate everything else — ``execute``, ``rollback`` — untouched."""
        return getattr(self._session, name)

    async def get(self, *args: Any, **kwargs: Any) -> Any:
        """Raise the configured failure instead of loading the row."""
        self.gets += 1
        raise self._error


# ---------------------------------------------------------------------------------------
# GET /healthz — the compose readiness probe (plan 0.4.1, 0.10.1)
# ---------------------------------------------------------------------------------------


async def test_healthz_reports_database_and_storage_separately_while_reachable(
    client: httpx.AsyncClient,
) -> None:
    """The probe answers 200 with both store components, each without a fault."""
    response = await client.get(HEALTHZ_PATH)

    assert response.status_code == 200
    body = response.json()
    assert _component(body, "database") == {"ok": True, "detail": None}
    assert _component(body, "influx") == {"ok": True, "detail": None}
    for name in _NAMED_COMPONENTS:
        _component(body, name)
    # The probe needs no sign-in, so it reports the workers component's verdict and not
    # the per-job list: a job's ``last_error`` is driver text that can name the DSN's host
    # and port, a table or a path. The signed-in report carries the list.
    assert _component(body, "workers")["jobs"] == []


async def test_healthz_stays_ready_while_only_storage_is_unreachable(
    client: httpx.AsyncClient,
    fake_influx: FakeInflux,
) -> None:
    """An unreachable store degrades storage and must not fail the container's probe.

    The compose healthcheck restarts a container that answers non-200 (plan 0.10.1), so a
    backend whose only problem is a store it does not own the availability of would be
    restarted forever, taking the API down with it. The probe stays 200 and says which
    part is degraded.
    """
    fake_influx.fail()

    response = await client.get(HEALTHZ_PATH)

    assert response.status_code == 200
    body = response.json()
    assert _component(body, "database") == {"ok": True, "detail": None}
    assert _component(body, "influx") == {"ok": False, "detail": "storage_unavailable"}
    assert _component(body, "workers")["jobs"] == []


async def test_healthz_answers_503_only_while_postgres_is_unreachable(
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    db_engine: AsyncEngine,
) -> None:
    """The readiness probe fails on the relational store alone, and recovers with it.

    PostgreSQL is what the backend cannot serve a single authenticated request without, so
    it is the one component that fails the probe. The two store probes are independent:
    storage stays ``ok`` while the database is unreachable. The seam is the probe engine
    ``check_database`` checks out of, which is the pool the readiness answer comes from.
    """
    unreachable = create_async_engine(_UNREACHABLE_DSN, poolclass=NullPool)
    try:
        monkeypatch.setattr(db_session_module, "_get_probe_engine", lambda: unreachable)
        degraded = await client.get(HEALTHZ_PATH)

        # Pointing the probe back at the real database — the test's own engine on the
        # migrated schema — is the recovery, with no restart and no state carried over.
        monkeypatch.setattr(db_session_module, "_get_probe_engine", lambda: db_engine)
        recovered = await client.get(HEALTHZ_PATH)
    finally:
        await unreachable.dispose()

    assert degraded.status_code == 503
    degraded_body = degraded.json()
    assert _component(degraded_body, "database") == {
        "ok": False,
        "detail": "database unreachable",
    }
    assert _component(degraded_body, "influx")["ok"] is True
    assert "postgresql" not in degraded.text, "the probe never echoes the DSN"

    assert recovered.status_code == 200
    assert _component(recovered.json(), "database") == {"ok": True, "detail": None}
    assert _component(degraded_body, "workers")["jobs"] == []
    assert _component(recovered.json(), "workers")["jobs"] == []


async def test_healthz_answers_200_while_the_application_pool_holds_its_only_connection(
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    test_database_url: str,
) -> None:
    """A saturated application pool must not make the readiness probe report PostgreSQL down.

    This is the ingest burst as the probe sees it: every application connection is checked
    out, so a probe that had to queue for one of them would be cut off at
    ``HEALTH_TIMEOUT`` and turn ``GET /healthz`` into a ``503`` while PostgreSQL answers. The
    application engine is replaced by a real one-connection engine whose single connection
    this case holds throughout — nothing can check out of it — and the probe is asserted to
    answer from its own pool: ``True`` inside one second and ``200`` from ``/healthz``.
    """
    blocked = create_async_engine(test_database_url, pool_size=1, max_overflow=0)
    monkeypatch.setattr(db_session_module, "_engine", blocked)
    try:
        async with blocked.connect() as connection:
            await connection.execute(text("SELECT 1"))
            assert blocked.pool.checkedout() == 1, "the application pool is fully occupied"
            probe = await asyncio.wait_for(db_session_module.check_database(), timeout=1.0)
            response = await client.get(HEALTHZ_PATH)
        released_checkouts = blocked.pool.checkedout()
    finally:
        await blocked.dispose()

    assert probe is True, "the readiness probe waited behind the saturated application pool"
    assert response.status_code == 200, response.text
    assert _component(response.json(), "database") == {"ok": True, "detail": None}
    assert released_checkouts == 0, "the probe checked a connection out of the held pool"


async def test_healthz_never_publishes_a_job_error_that_names_a_dsn(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    no_background_loops: BackgroundLoops,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The unauthenticated probe withholds the job list; the signed-in report carries it.

    ``WorkerStatus.last_error`` is driver text: for a failure against PostgreSQL the
    scheduler redacts the password and keeps the host, the port and the database name.
    ``GET /healthz`` names the failing job in the workers ``detail`` and sends ``jobs: []``,
    so none of that text leaves the process on a surface anyone who can reach the port
    reads without a token. ``GET /api/v1/system/health`` still publishes the redacted text
    to a signed-in caller.
    """

    async def _broken() -> None:
        raise RuntimeError(f"could not reach {_FAILING_DSN}")

    replacement = scheduler_module.Scheduler(
        [
            scheduler_module.Job(
                name=scheduler_module.JOB_TOPOLOGY,
                interval_seconds=_ONE_TICK_SECONDS,
                tick=_broken,
            ),
        ]
    )
    monkeypatch.setattr(scheduler_module, "scheduler", replacement)

    async with _dispatcher_running(no_background_loops):
        await replacement.start()
        try:
            await _wait_for(
                lambda: replacement.status()[0].last_error is not None,
                what="the failing topology tick's error on the scheduler's job record",
            )
        finally:
            await replacement.stop()
        probe = await client.get(HEALTHZ_PATH)
        report = await _health(client, viewer_headers)

    assert probe.status_code == 200
    probe_workers = _component(probe.json(), "workers")
    assert probe_workers["ok"] is False
    assert probe_workers["detail"] == f"failing jobs: {scheduler_module.JOB_TOPOLOGY}"
    assert probe_workers["jobs"] == []
    assert _FAILING_PASSWORD not in probe.text
    assert "postgresql+asyncpg://" not in probe.text
    assert "127.0.0.1:5432" not in probe.text

    failing = _jobs(report)[scheduler_module.JOB_TOPOLOGY]
    assert failing["last_error"] is not None
    assert "postgresql+asyncpg://" in failing["last_error"], (
        "the signed-in report still publishes the redacted driver text"
    )
    assert _FAILING_PASSWORD not in failing["last_error"]


async def test_health_reports_a_failed_channel_sweep_in_the_agent_channels_component(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    no_background_loops: BackgroundLoops,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed channel sweep turns ``agent_channels.ok`` false with the fixed detail.

    The sweep is the ``agent_channels`` scheduler job, so its ``last_error`` is the last
    reap outcome and the component derives ``ok`` from it on both surfaces. The signed-in
    report keeps the connected count and adds the fixed suffix; the unauthenticated probe,
    which needs no token, carries the fixed sentence alone with no counter. Neither echoes
    the job's error text, while ``workers`` names the same failing job.
    """

    async def _failed_sweep() -> None:
        raise RuntimeError("registry sweep failed against postgresql+asyncpg://fleetview@127.0.0.1")

    replacement = scheduler_module.Scheduler(
        [
            scheduler_module.Job(
                name=scheduler_module.JOB_AGENT_CHANNELS,
                interval_seconds=_ONE_TICK_SECONDS,
                tick=_failed_sweep,
            ),
        ]
    )
    monkeypatch.setattr(scheduler_module, "scheduler", replacement)

    async with _dispatcher_running(no_background_loops):
        await replacement.start()
        try:
            await _wait_for(
                lambda: replacement.status()[0].last_error is not None,
                what="the failed channel sweep's error on the scheduler's job record",
            )
        finally:
            await replacement.stop()
        body = await _health(client, viewer_headers)
        probe = await client.get(HEALTHZ_PATH)

    assert _component(body, "agent_channels") == {
        "ok": False,
        "detail": "0 connected; channel sweep failed",
    }
    workers = _component(body, "workers")
    assert workers["ok"] is False
    assert workers["detail"] == f"failing jobs: {scheduler_module.JOB_AGENT_CHANNELS}"

    assert probe.status_code == 200
    assert _component(probe.json(), "agent_channels") == {
        "ok": False,
        "detail": "channel sweep failed",
    }
    assert "0 connected" not in probe.text
    assert "registry sweep failed" not in probe.text


# ---------------------------------------------------------------------------------------
# GET /api/v1/settings/channels — the exposure rule, made executable (plan 0.4.7)
# ---------------------------------------------------------------------------------------


async def test_channel_status_publishes_the_two_flags_and_never_a_credential(
    client_no_lifespan: httpx.AsyncClient,
    admin_headers: dict[str, str],
    app_instance: FastAPI,
    settings_factory: Callable[..., Settings],
) -> None:
    """An admin reads exactly ``{email: {enabled, from}, slack: {enabled}}`` and nothing else.

    The key sets are asserted at both levels, because the exposure rule is about which
    fields may exist: the SMTP host, port, username and password stay in the environment
    and the webhook URL is itself the credential. Every configured value is then asserted
    absent from the raw response text, which is the strongest form of the rule — a field
    added to the model under another name would still carry the value onto the wire and
    fail here.
    """
    configured = settings_factory(
        FLEETVIEW_SMTP_HOST=SMTP_HOST,
        FLEETVIEW_SMTP_FROM=SENDER,
        FLEETVIEW_SMTP_USERNAME=SMTP_USERNAME,
        FLEETVIEW_SMTP_PASSWORD=SMTP_PASSWORD,
        FLEETVIEW_SLACK_WEBHOOK_URL=WEBHOOK_URL,
    )
    app_instance.dependency_overrides[get_settings_dep] = lambda: configured

    response = await client_no_lifespan.get(CHANNELS_PATH, headers=admin_headers)

    assert response.status_code == 200
    body = response.json()
    assert set(body) == _CHANNEL_MEMBERS
    assert set(body["email"]) == _EMAIL_MEMBERS
    assert set(body["slack"]) == _SLACK_MEMBERS
    # ``from`` is the wire name of the field the model spells ``from_``: the reserved word
    # is an alias on the way out, so the serialised key is asserted, not the attribute.
    assert body == {"email": {"enabled": True, "from": SENDER}, "slack": {"enabled": True}}

    for name, value in (
        ("webhook URL", configured.slack_webhook_url),
        ("SMTP username", configured.smtp_username),
        ("SMTP password", configured.smtp_password),
        ("InfluxDB token", configured.influx_token),
        ("JWT secret", configured.jwt_secret),
        ("agent token pepper", configured.agent_token_pepper),
    ):
        assert value is not None, f"the case configured no {name} to check"
        assert value not in response.text, f"{name} reached the channel status body"


async def test_channel_status_reports_both_disabled_channels_with_the_same_shape(
    client_no_lifespan: httpx.AsyncClient,
    admin_headers: dict[str, str],
    app_instance: FastAPI,
    settings_factory: Callable[..., Settings],
) -> None:
    """An unconfigured process reports no channel, and the body's shape does not change.

    A disabled channel is a warning state the settings screen renders as a prompt to
    configure the environment, not an error (plan 0.4.7): both members are still present,
    both flags are false, and ``from`` is null because there is no envelope sender.
    """
    unset = settings_factory(
        FLEETVIEW_SMTP_HOST=None,
        FLEETVIEW_SMTP_FROM=None,
        FLEETVIEW_SMTP_USERNAME=None,
        FLEETVIEW_SMTP_PASSWORD=None,
        FLEETVIEW_SLACK_WEBHOOK_URL=None,
    )
    app_instance.dependency_overrides[get_settings_dep] = lambda: unset

    response = await client_no_lifespan.get(CHANNELS_PATH, headers=admin_headers)

    assert response.status_code == 200
    body = response.json()
    assert set(body) == _CHANNEL_MEMBERS
    assert set(body["email"]) == _EMAIL_MEMBERS
    assert set(body["slack"]) == _SLACK_MEMBERS
    assert body == {"email": {"enabled": False, "from": None}, "slack": {"enabled": False}}


async def test_channel_status_is_admin_only(
    client_no_lifespan: httpx.AsyncClient,
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    """Operators and viewers are refused 403; an anonymous caller is 401."""
    anonymous = await client_no_lifespan.get(CHANNELS_PATH)
    assert anonymous.status_code == 401
    assert _error(anonymous)["code"] == ErrorCode.unauthorized.value

    for role, headers in (("operator", operator_headers), ("viewer", viewer_headers)):
        refused = await client_no_lifespan.get(CHANNELS_PATH, headers=headers)
        assert refused.status_code == 403, f"the {role} role reached the channel status"
        assert _error(refused)["code"] == ErrorCode.forbidden.value

    allowed = await client_no_lifespan.get(CHANNELS_PATH, headers=admin_headers)
    assert allowed.status_code == 200
    assert set(allowed.json()) == _CHANNEL_MEMBERS


def test_a_malformed_webhook_url_names_the_variable_and_never_its_value(
    settings_factory: Callable[..., Settings],
) -> None:
    """Validation fails at startup with the variable's name, and echoes no credential.

    The webhook URL is the credential, so a refused value must not be repeated in the
    message an operator reads in the startup log. ``settings_factory`` builds ``Settings``
    from the environment exactly as process start does, so this is the startup validation
    the plan requires.
    """
    with pytest.raises(ValidationError) as caught:
        settings_factory(FLEETVIEW_SLACK_WEBHOOK_URL=MALFORMED_WEBHOOK_URL)

    message = str(caught.value)
    assert "FLEETVIEW_SLACK_WEBHOOK_URL" in message, "the error does not name the variable"
    assert MALFORMED_WEBHOOK_URL not in message, "the error echoed the webhook URL"
    assert "not-a-real" not in message, "the error echoed part of the credential"
    assert len(caught.value.errors()) == 1, "the case should trip the one validator"
