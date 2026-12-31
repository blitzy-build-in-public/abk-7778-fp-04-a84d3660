"""Session fixtures and preflight for the end-to-end acceptance suite (plan 0.10.1/0.10.2).

The suite runs against a composed stack that is already up: ``make up`` starts it and
``make verify`` then runs ``pytest tests/e2e -m e2e``. Nothing here starts, stops or
reconfigures a container.

**What a skip means, and what a failure means.** The preflight proves the stack is up
before any test runs, and the two ways it can stop a run are deliberately different.
*Nothing is running* — ``GET /healthz`` never answers, or one of the two notification
receivers is unreachable — is a precondition this suite cannot create for itself, so the
whole suite skips with the reason and the command that starts the stack. *Something is
running and it is wrong* — the backend reports a store or a background loop as down,
Mailpit or the Slack stub answers with an error, the bootstrap login is refused, or the
seed job's three hosts are not reporting when the deadline passes — is a stack defect,
and the suite fails saying what it observed rather than skipping quietly past it. Plan
0.10.1's degradation path is the first case only: a CI runner with no Docker daemon never
reaches a stack and skips, while a stack that is up but broken has to read red.

**What the fixtures own.** ``admin`` is the bootstrap administrator's client, ``viewer``
is a read-only account the suite keeps in place for the permission checks, ``mailpit``
and ``slackstub`` read the two receivers, ``scripted_host`` enrols a host over the public
API and deletes it when the test ends, and ``alert_rule`` creates a rule for one test and
disables it afterwards. Every fixture that changes the stack leaves it as it found it, so
no module depends on another module having run.

**Readings taken where the plan is silent** (plan 0.12 records that no user rules govern
this repository, so the plan and the repository's own contracts decide):

* **No container control from this file.** The suite never shells out to ``docker`` or
  ``docker compose``. A scenario is played over the ingest contract a real agent uses —
  ``scripted_host`` enrols a host with ``POST /api/v1/hosts`` and posts reports to
  ``POST /api/v1/agent/reports`` — so no module reconfigures the composed stack and the
  three seeded hosts stay on the steady scenario for every run. The rows of plan 0.10.2
  that need a spike or a silent host are the rows that enrol one. There is consequently no
  ``docker info`` gate either: a runner whose daemon belongs to the compose job and not to
  the tests runs the suite unchanged.
* **Container seeding is the simulated hosts' own.** ``deploy/simhost/entrypoint.sh``
  seeds one workload container per host on the outer daemon, labelled
  ``fleetview.host=<host-name>``, so the container module reads a container that exists
  before it runs; nothing here starts one.
* **Two sign-ins per session, not three.** The bootstrap administrator and the viewer
  account are the only logins: ``admin`` is at or above ``operator``, so the role checks
  that admit an operator are covered by it and the refusal cases are the viewer's. Login
  is limited to five a minute per IP (plan 0.7.3), which three per run would spend most
  of. A ``429`` is waited out once by the server's own ``Retry-After`` — the only wait in
  this file that is not a poll.
* **Session-scoped fixtures are synchronous** (``httpx.Client``, plain functions) because
  ``tests/e2e/pytest.ini`` pins ``asyncio_default_fixture_loop_scope = function``: an
  async session fixture would run on a loop none of its tests ever see.
"""

from __future__ import annotations

import secrets
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import pytest
from support import (
    REPORT_INTERVAL_SECONDS,
    SEEDED_HOSTS,
    Api,
    ApiResponse,
    Mailpit,
    ScriptedAgent,
    SlackStub,
    StackSettings,
    load_settings,
    seeded_hosts,
    wait_for,
)

# The viewer account's address. It is a .local name for the reason the bootstrap
# administrator's is (plan 0.4.7): no mail is ever delivered to it.
VIEWER_EMAIL = "e2e-viewer@fleetview.local"

# How long the preflight polls ``GET /healthz`` and how often. ``make verify`` gates on the
# compose healthchecks first, so this only covers a suite started by hand while the backend
# is still coming up: polling is what keeps that from skipping on a stack seconds late.
HEALTHZ_READY_TIMEOUT_SECONDS = 60.0
HEALTHZ_POLL_INTERVAL_SECONDS = 2.0

# How long the preflight waits for the seeded fleet to report. The agents boot with
# backoff and the first report of each may take a few intervals, so the wait covers the
# first reports of all three hosts with margin; it is not a timing claim about the stack.
FLEET_READY_TIMEOUT_SECONDS = 180.0

# The ``/healthz`` components the suite depends on (plan 0.10.1): without a reachable
# database or time-series store, or with a background loop whose last run failed, the
# assertions that read them report something other than the defect. ``static_bundle`` is
# reported beside them and deliberately not required here — the suite drives the HTTP and
# WebSocket contracts only, so a native backend run with no built dashboard still
# satisfies every test.
REQUIRED_HEALTH_COMPONENTS: tuple[str, ...] = (
    "database",
    "influx",
    "agent_channels",
    "workers",
)

# The four rules the seed job writes from the request's own thresholds (plan 0.4.6),
# matched on what they evaluate rather than on their names: a rule renamed in the
# dashboard is still the rule the acceptance rows read. ``None`` is an ``absent`` rule's
# threshold.
SEEDED_RULE_SHAPES: tuple[tuple[str, str, float | None], ...] = (
    ("cpu.usage_total", "gt", 90.0),
    ("disk.used_percent", "gt", 85.0),
    ("mem.used_percent", "gt", 95.0),
    ("process.present", "absent", None),
)

# The wait a rate-limited login asks for when its ``Retry-After`` header is absent or
# unreadable, and the ceiling on any wait it does ask for: a refusal cannot hold a run
# longer than a minute.
DEFAULT_RETRY_AFTER_SECONDS = 5.0
MAX_RETRY_AFTER_SECONDS = 60.0

# The agent jitters every cycle by this much and reports the interval that cycle actually
# used (plan 0.4.2), which the backend stores and the host header shows as measured drift:
# for a configured 30s cadence the stored figure is 29, 30 or 31, never a constant.
REPORT_INTERVAL_JITTER_SECONDS = 1


@dataclass(frozen=True, slots=True)
class Stack:
    """What the preflight proved about the running stack."""

    settings: StackSettings
    healthz: dict[str, Any]
    admin: Api
    hosts: dict[str, dict[str, Any]]
    seeded_rules: tuple[int, ...]

    def host(self, name: str) -> dict[str, Any]:
        """Return the seeded host named ``name`` as the preflight read it."""
        host = self.hosts.get(name)
        if host is None:
            pytest.skip(f"the seed job created no host named {name!r}")
        return host


def _healthz_probe(settings: StackSettings) -> tuple[int | None, dict[str, Any]]:
    """Call ``GET /healthz`` once; the status is ``None`` when nothing answered at all."""
    try:
        response = httpx.get(settings.health_url(), timeout=10.0, trust_env=False)
    except httpx.HTTPError:
        return None, {}
    try:
        payload = response.json()
    except ValueError:
        payload = {}
    return response.status_code, payload if isinstance(payload, dict) else {}


def _unhealthy_components(payload: Mapping[str, Any]) -> list[str]:
    """Name every required ``/healthz`` component that is absent or reports ``ok=false``."""
    broken: list[str] = []
    for name in REQUIRED_HEALTH_COMPONENTS:
        component = payload.get(name)
        if not isinstance(component, Mapping):
            broken.append(f"{name} not reported")
        elif component.get("ok") is not True:
            broken.append(f"{name}: {component.get('detail') or 'not ok'}")
    return broken


def _healthz(settings: StackSettings) -> tuple[str, str, dict[str, Any]]:
    """Poll ``GET /healthz`` and classify what the backend reports.

    Returns ``(state, reason, payload)`` where ``state`` is ``unreachable`` (nothing
    answered within the deadline), ``unhealthy`` (the backend answered but reports a
    component the suite needs as down) or ``ready``. Polling rather than one shot is what
    lets a backend that is still starting reach ``ready``, and it is what separates "no
    stack is running" from "the stack is running and broken".
    """
    last: dict[str, Any] = {"status": None, "payload": {}}

    def probe() -> dict[str, Any] | None:
        status, payload = _healthz_probe(settings)
        last["status"], last["payload"] = status, payload
        if status != 200 or _unhealthy_components(payload):
            return None
        return payload

    try:
        payload = wait_for(
            probe,
            timeout=HEALTHZ_READY_TIMEOUT_SECONDS,
            interval=HEALTHZ_POLL_INTERVAL_SECONDS,
            what=f"GET {settings.health_url()} to report a ready backend",
        )
    except AssertionError:
        if last["status"] is None:
            return (
                "unreachable",
                (
                    f"the composed stack is not answering at {settings.api_url}; start it with "
                    "`cp .env.example .env && make up` before running the e2e suite"
                ),
                {},
            )
        broken = ", ".join(_unhealthy_components(last["payload"])) or "no component reported"
        return (
            "unhealthy",
            (
                f"GET {settings.health_url()} answered {last['status']} with {broken}; the "
                "backend is up but the stores or background loops it needs are not ready"
            ),
            last["payload"],
        )
    return "ready", "", payload


def _receivers_ready(settings: StackSettings) -> tuple[str, str]:
    """Probe the two notification receivers the alerting row asserts against.

    An unreachable receiver means the stack is not fully up and skips; a receiver that
    answers with an error is up and broken, which fails.
    """
    mailpit = Mailpit(settings.mailpit_url)
    try:
        mailpit.messages()
    except httpx.HTTPError as error:
        return (
            "unreachable",
            (
                f"Mailpit is not answering at {settings.mailpit_url} ({type(error).__name__}); "
                "the composed stack is not fully up"
            ),
        )
    except AssertionError as error:
        return "unhealthy", f"Mailpit answered its message list with an error: {error}"
    finally:
        mailpit.close()
    slack = SlackStub(settings.slack_url)
    try:
        healthy = slack.health()
    except httpx.HTTPError as error:
        return (
            "unreachable",
            (
                f"the Slack stub is not answering at {settings.slack_url} "
                f"({type(error).__name__}); the composed stack is not fully up"
            ),
        )
    finally:
        slack.close()
    if not healthy:
        return (
            "unhealthy",
            (
                f"the Slack stub answered GET {settings.slack_url}/_health without `ok`; the "
                "composed stack is up but the receiver cannot record a webhook"
            ),
        )
    return "ready", ""


def _fleet_ready(admin: Api) -> tuple[dict[str, dict[str, Any]], str]:
    """Wait for the three seeded hosts to report, and return them when they have.

    Every module reads these hosts, so a fleet that never reports is the one defect the
    suite cannot work around; the failure names what each host was last seen doing.
    """
    observed: dict[str, str] = {}

    def probe() -> dict[str, dict[str, Any]] | None:
        found = seeded_hosts(admin)
        observed.clear()
        for name in SEEDED_HOSTS:
            row = found.get(name)
            observed[name] = (
                "missing"
                if row is None
                else f"{row.get('status')} (last report {row.get('last_report_at')})"
            )
        if len(found) != len(SEEDED_HOSTS):
            return None
        if any(
            row.get("status") != "up" or not row.get("last_report_at") for row in found.values()
        ):
            return None
        return found

    try:
        hosts = wait_for(
            probe,
            timeout=FLEET_READY_TIMEOUT_SECONDS,
            interval=3.0,
            what="the seed job's three hosts to report",
        )
    except AssertionError:
        return {}, (
            f"the seed job's three hosts did not report within "
            f"{FLEET_READY_TIMEOUT_SECONDS:.0f}s: {observed}"
        )
    return hosts, ""


def _missing_seeded_rules(rules: Sequence[Mapping[str, Any]]) -> list[str]:
    """Name each of the four seeded rule shapes no rule in ``rules`` evaluates."""
    missing: list[str] = []
    for metric, comparison, threshold in SEEDED_RULE_SHAPES:
        wanted = f"{metric} {comparison}" + ("" if threshold is None else f" {threshold:g}")
        for entry in rules:
            rule = entry.get("rule", entry)
            if not isinstance(rule, Mapping):
                continue
            if rule.get("metric") != metric or rule.get("comparison") != comparison:
                continue
            stored = rule.get("threshold")
            if threshold is None and stored is None:
                break
            if threshold is not None and stored is not None and float(stored) == threshold:
                break
        else:
            missing.append(wanted)
    return missing


def _seeded_preconditions(admin: Api, hosts: Mapping[str, dict[str, Any]]) -> list[str]:
    """Return what the seeded fleet is missing for the modules that read it.

    The seed job is what makes the suite possible (plan 0.10.1): the 30-second cadence the
    ingest row measures, the four threshold rules the alerting row drives, and one
    deployment target per host for the deployment row. Each is named here, so a stack
    whose seed job did not finish reads as that rather than as a failing assertion three
    tests later.
    """
    problems: list[str] = []
    for name in SEEDED_HOSTS:
        row = hosts.get(name, {})
        interval = row.get("report_interval_seconds")
        low = REPORT_INTERVAL_SECONDS - REPORT_INTERVAL_JITTER_SECONDS
        high = REPORT_INTERVAL_SECONDS + REPORT_INTERVAL_JITTER_SECONDS
        if not isinstance(interval, int) or not low <= interval <= high:
            problems.append(
                f"host {name} reports a {interval!r}s interval, outside the "
                f"{REPORT_INTERVAL_SECONDS}s +/-{REPORT_INTERVAL_JITTER_SECONDS}s its "
                "cadence jitters within"
            )
        host_id = row.get("id")
        targets = admin.get(f"/hosts/{host_id}/deployment-targets") if host_id else []
        if not targets:
            problems.append(f"host {name} has no deployment target")
    missing = _missing_seeded_rules(admin.get("/alert-rules"))
    if missing:
        problems.append(f"the seeded alert rules are missing: {', '.join(missing)}")
    return problems


def _retry_after_seconds(headers: Mapping[str, str]) -> float:
    """Return the wait a ``Retry-After`` header asks for, bounded to a minute."""
    raw = headers.get("Retry-After")
    try:
        seconds = float(raw) if raw is not None else DEFAULT_RETRY_AFTER_SECONDS
    except ValueError:
        seconds = DEFAULT_RETRY_AFTER_SECONDS
    return min(max(seconds, 0.0), MAX_RETRY_AFTER_SECONDS)


def _login(settings: StackSettings, email: str, password: str) -> tuple[Api, ApiResponse]:
    """Sign ``email`` in, waiting out one ``429`` by the server's own ``Retry-After``.

    Plan 0.7.3 bounds login at five a minute per IP. The suite spends two of them per run
    and reuses those sessions throughout, so the limit is reachable only by a reviewer
    re-running the suite inside a minute; a ``429`` is the server saying how long to wait,
    and that wait is honoured once before the refusal is reported.
    """
    api, exchange = Api.login(settings, email, password)
    if exchange.status != 429:
        return api, exchange
    api.close()
    time.sleep(_retry_after_seconds(exchange.headers))
    return Api.login(settings, email, password)


def _login_refusal(settings: StackSettings, exchange: ApiResponse) -> str:
    """Say what a refused sign-in means and how an operator settles it."""
    if exchange.status == 429:
        return (
            "POST /api/v1/auth/login is rate-limited at five a minute per IP (plan 0.7.3) and "
            f"refused the account {settings.admin_email!r} again after the Retry-After wait; "
            "run the suite again in a minute"
        )
    code = exchange.error_code or "unknown"
    return (
        f"POST /api/v1/auth/login answered {exchange.status} ({code}) for the bootstrap "
        f"administrator {settings.admin_email!r}: the stack is answering, so the account and "
        "this run's credentials disagree. The seed job leaves an existing administrator's "
        "password as it is, so restore the password in .env, set it through an administrator "
        "account, or drop the stack's volumes and run `make up` again"
    )


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Mark every case collected under ``tests/e2e`` with the suite's ``e2e`` marker.

    ``make verify`` runs ``pytest tests/e2e -m e2e`` and a CI job with no Docker daemon
    runs ``-m "not e2e"``, so every case this suite collects has to carry the marker —
    including one a later module adds, which is why it is applied here rather than with a
    decorator on each function. Cases outside this directory are left untouched: the
    suite's own conftest only sees items below it, and the filter keeps that true if a
    root-level run ever collects this directory beside others.
    """
    del config
    root = Path(__file__).resolve().parent
    for item in items:
        path = getattr(item, "path", None) or Path(str(item.fspath))
        if root in Path(path).resolve().parents:
            item.add_marker(pytest.mark.e2e)


@pytest.fixture(scope="session")
def settings() -> StackSettings:
    """The stack's URLs and bootstrap login, resolved once for the run."""
    return load_settings()


@pytest.fixture(scope="session")
def stack(settings: StackSettings) -> Iterator[Stack]:
    """The preflight: skip when no stack is running, fail when the stack runs wrong.

    The distinction is the one the module docstring states: an absent stack is a
    precondition this suite cannot create, while a stack that answers and is not ready is
    a defect the run has to report. Each ``pytest.fail`` here carries the observation and
    the command or setting that settles it.
    """
    state, reason, healthz = _healthz(settings)
    if state == "unreachable":
        pytest.skip(reason)
    if state == "unhealthy":
        pytest.fail(reason, pytrace=False)
    state, reason = _receivers_ready(settings)
    if state == "unreachable":
        pytest.skip(reason)
    if state == "unhealthy":
        pytest.fail(reason, pytrace=False)
    if not settings.admin_email or not settings.admin_password:
        pytest.skip(
            "FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL and FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD are unset; "
            "the seed job's login is what the suite signs in with"
        )
    admin, exchange = _login(settings, settings.admin_email, settings.admin_password)
    if exchange.status != 200:
        admin.close()
        pytest.fail(_login_refusal(settings, exchange), pytrace=False)
    hosts, reason = _fleet_ready(admin)
    if reason:
        admin.close()
        pytest.fail(reason, pytrace=False)
    problems = _seeded_preconditions(admin, hosts)
    if problems:
        admin.close()
        pytest.fail(
            "the seeded fleet does not carry what the acceptance rows read: " + "; ".join(problems),
            pytrace=False,
        )
    # The alert rules the seed job created are the ones already enabled before any test
    # runs; a host a test enrols gets each of them switched off through a per-host
    # override, so the only rule that can fire for a scripted scenario is the one the test
    # arranged. A rule the suite itself made is named ``e2e-*`` and is left out: the
    # ``alert_rule`` fixture enables it for the test that asked for it, and disabling it at
    # enrolment would switch off the very rule that test asserts on.
    seeded_rules = tuple(
        int(entry["rule"]["id"])
        for entry in admin.get("/alert-rules")
        if entry["rule"]["enabled"] and not str(entry["rule"]["name"]).startswith("e2e-")
    )
    running = Stack(
        settings=settings,
        healthz=healthz,
        admin=admin,
        hosts=hosts,
        seeded_rules=seeded_rules,
    )
    try:
        yield running
    finally:
        admin.close()


@pytest.fixture(scope="session")
def admin(stack: Stack) -> Api:
    """The bootstrap administrator's client."""
    return stack.admin


@pytest.fixture(scope="session")
def viewer(admin: Api, settings: StackSettings) -> Iterator[Api]:
    """A read-only account's client, for the permission checks of rows 2 and 3.

    The account is kept rather than created per run: the API has no endpoint that
    deletes a user, so a run that created one every time would leave an account behind
    per run. Its password is re-asserted each time, so a run never depends on what an
    earlier run left on the row.
    """
    password = f"{settings.admin_password}-viewer"
    existing = next(
        (user for user in admin.get("/users") if user.get("email") == VIEWER_EMAIL),
        None,
    )
    if existing is None:
        admin.post(
            "/users", payload={"email": VIEWER_EMAIL, "role": "viewer", "password": password}
        )
    else:
        admin.patch(
            f"/users/{existing['id']}",
            payload={"role": "viewer", "is_active": True, "password": password},
        )
    client, exchange = _login(settings, VIEWER_EMAIL, password)
    if exchange.status != 200:
        client.close()
        pytest.fail(
            f"the viewer account {VIEWER_EMAIL} could not sign in: {exchange.status} "
            f"({exchange.error_code or 'unknown'})",
            pytrace=False,
        )
    try:
        yield client
    finally:
        client.close()


@pytest.fixture(scope="session")
def mailpit(settings: StackSettings) -> Iterator[Mailpit]:
    """The Mailpit capture API the email-delivery assertions read."""
    client = Mailpit(settings.mailpit_url)
    try:
        yield client
    finally:
        client.close()


@pytest.fixture(scope="session")
def slackstub(settings: StackSettings) -> Iterator[SlackStub]:
    """The Slack stub's control API the Slack-delivery assertions read."""
    client = SlackStub(settings.slack_url)
    try:
        yield client
    finally:
        client.restore()
        client.close()


@pytest.fixture
def scripted_host(
    stack: Stack, admin: Api, settings: StackSettings
) -> Iterator[Callable[..., ScriptedAgent]]:
    """Enrol a host for one test and delete it, with its configuration, afterwards.

    The name carries a random suffix, so a host left behind by an interrupted run can
    never collide with this one, and every host enrolled this way is deleted in the
    teardown, so the topology fixture's three-node fleet is what the next test sees.

    The seed job's fleet-wide rules are switched off for the new host through a per-host
    override (``PUT /api/v1/alert-rules/{id}/overrides/{host_id}``) as the host is
    enrolled: a scripted report carries no process table, so the seeded "process not
    running" rule would otherwise fire on a host that reports nothing, and a rule a test
    creates would be judged beside the seeded one on the same metric. A test that is about
    a seeded rule re-enables that one for its own host.
    """
    created: list[ScriptedAgent] = []

    def factory(name: str, **labels: str) -> ScriptedAgent:
        unique = f"{name}-{secrets.token_hex(3)}"
        agent = ScriptedAgent.enrol(admin, settings, unique, labels={"e2e": "suite", **labels})
        # Registered before the overrides are written: a host whose enrolment fails after
        # the row exists is still deleted here, because a host left behind becomes a fourth
        # node the topology module reads as part of the fleet.
        created.append(agent)
        for rule_id in stack.seeded_rules:
            admin.put(
                f"/alert-rules/{rule_id}/overrides/{agent.host_id}", payload={"enabled": False}
            )
        return agent

    try:
        yield factory
    finally:
        for agent in reversed(created):
            agent.delete()


@pytest.fixture
def alert_rule(admin: Api) -> Iterator[Callable[..., dict[str, Any]]]:
    """Create an alert rule for one test and disable it when the test ends.

    The API has no endpoint that deletes a rule, so a rule the suite made is disabled
    instead: a disabled rule can never fire, which is what keeps a later run's alert
    set equal to the four rules the seed job created.
    """
    touched: dict[str, int] = {}

    def factory(name: str, **fields: Any) -> dict[str, Any]:
        existing = next(
            (entry["rule"] for entry in admin.get("/alert-rules") if entry["rule"]["name"] == name),
            None,
        )
        if existing is not None:
            answer = admin.patch(
                f"/alert-rules/{existing['id']}", payload={**fields, "enabled": True}
            )
        else:
            answer = admin.post("/alert-rules", payload={"name": name, **fields})
        rule = dict(answer["rule"])
        touched[name] = int(rule["id"])
        return rule

    try:
        yield factory
    finally:
        stuck: list[str] = []
        for name, rule_id in touched.items():
            exchange = admin.call("PATCH", f"/alert-rules/{rule_id}", payload={"enabled": False})
            if exchange.status not in (200, 404):
                stuck.append(f"{name} (id {rule_id}) answered {exchange.status}")
        if stuck:
            raise AssertionError(
                "a rule this suite created could not be disabled and would still be enabled for "
                f"the next run: {', '.join(stuck)}"
            )
