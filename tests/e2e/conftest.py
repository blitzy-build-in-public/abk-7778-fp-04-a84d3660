"""Session fixtures and preflight for the end-to-end acceptance suite (plan 0.10.1/0.10.2).

The suite runs against a composed stack that is already up: ``make up`` starts it and
``make verify`` then runs ``pytest tests/e2e -m e2e``. Nothing here starts, stops or
reconfigures a container.

**What a skip means.** The preflight proves four things before any test runs: the
backend answers ``GET /healthz`` with both its stores reachable, Mailpit and the Slack
stub answer their own health surfaces, the bootstrap administrator can sign in, and the
seed job's three simulated hosts have reported. When any of them is missing the whole
suite skips with the reason that names it — the same reason ``-ra`` prints in the
summary — because a stack that is not up yet is a precondition this suite cannot create
for itself. A module whose own seeded fixture is absent (a deployment target, a seeded
alert rule) skips that module with its own reason.

**What the fixtures own.** ``admin`` is the bootstrap administrator's client, ``viewer``
is a read-only account the suite keeps in place for the permission checks, ``mailpit``
and ``slackstub`` read the two receivers, ``scripted_host`` enrols a host over the public
API and deletes it when the test ends, and ``alert_rule`` creates a rule for one test and
disables it afterwards. Every fixture that changes the stack leaves it as it found it, so
no module depends on another module having run.
"""

from __future__ import annotations

import secrets
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import pytest
from support import (
    SEEDED_HOSTS,
    Api,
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

# How long the preflight waits for the seeded fleet to report. The agents boot with
# backoff and the first report of each may take a few intervals, so the wait covers the
# first reports of all three hosts with margin; it is not a timing claim about the stack.
FLEET_READY_TIMEOUT_SECONDS = 180.0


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


def _healthz(settings: StackSettings) -> tuple[bool, str, dict[str, Any]]:
    """Probe ``GET /healthz`` and report whether the backend is ready."""
    try:
        response = httpx.get(settings.health_url(), timeout=10.0, trust_env=False)
    except httpx.HTTPError as error:
        return (
            False,
            (
                f"the composed stack is not answering at {settings.api_url} ({error}); "
                "start it with `make up` before running the e2e suite"
            ),
            {},
        )
    try:
        payload = response.json()
    except ValueError:
        payload = {}
    if response.status_code != 200 or not isinstance(payload, dict):
        return (
            False,
            (
                f"GET {settings.health_url()} answered {response.status_code}: "
                f"{response.text[:400]}; the backend's stores are not both reachable"
            ),
            payload if isinstance(payload, dict) else {},
        )
    return True, "", payload


def _receivers_ready(settings: StackSettings) -> tuple[bool, str]:
    """Probe the two notification receivers the alerting row asserts against."""
    mailpit = Mailpit(settings.mailpit_url)
    try:
        mailpit.messages()
    except (AssertionError, httpx.HTTPError) as error:
        return False, (
            f"Mailpit is not answering at {settings.mailpit_url} ({error}); "
            "the composed stack is not fully up"
        )
    finally:
        mailpit.close()
    slack = SlackStub(settings.slack_url)
    ready = slack.health()
    slack.close()
    if not ready:
        return False, (
            f"the Slack stub is not answering at {settings.slack_url}/_health; "
            "the composed stack is not fully up"
        )
    return True, ""


def _fleet_ready(admin: Api) -> tuple[dict[str, dict[str, Any]], str]:
    """Wait for the three seeded hosts to report, and return them when they have."""
    try:
        hosts = wait_for(
            lambda: _seeded_hosts_reporting(admin),
            timeout=FLEET_READY_TIMEOUT_SECONDS,
            interval=3.0,
            what="the seed job's three hosts to report",
        )
    except AssertionError as error:
        return {}, (
            f"{error}; either the seed job has not created {', '.join(SEEDED_HOSTS)} "
            "or their agents are not reporting"
        )
    return hosts, ""


def _seeded_hosts_reporting(admin: Api) -> dict[str, dict[str, Any]]:
    """Return the seeded hosts once all three are ``up`` with a report on record."""
    found = seeded_hosts(admin)
    if len(found) != len(SEEDED_HOSTS):
        return {}
    if any(host.get("status") != "up" or not host.get("last_report_at") for host in found.values()):
        return {}
    return found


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
    """The preflight: skip the suite with a reason unless the stack is up and seeded."""
    ready, reason, healthz = _healthz(settings)
    if not ready:
        pytest.skip(reason)
    ready, reason = _receivers_ready(settings)
    if not ready:
        pytest.skip(reason)
    if not settings.admin_email or not settings.admin_password:
        pytest.skip(
            "FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL and FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD are unset; "
            "the seed job's login is what the suite signs in with"
        )
    admin, exchange = Api.login(settings, settings.admin_email, settings.admin_password)
    if exchange.status != 200:
        admin.close()
        pytest.skip(
            f"POST /api/v1/auth/login answered {exchange.status} for the bootstrap "
            f"administrator {settings.admin_email!r}: {exchange.body!r}; "
            "the seed job must create that account before the suite can run"
        )
    hosts, reason = _fleet_ready(admin)
    if reason:
        admin.close()
        pytest.skip(reason)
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
    client, exchange = Api.login(settings, VIEWER_EMAIL, password)
    if exchange.status != 200:
        client.close()
        pytest.fail(
            f"the viewer account {VIEWER_EMAIL} could not sign in: "
            f"{exchange.status} {exchange.body!r}"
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

    def enrol(name: str, **labels: str) -> ScriptedAgent:
        unique = f"{name}-{secrets.token_hex(3)}"
        agent = ScriptedAgent.enrol(admin, settings, unique, labels={"e2e": "suite", **labels})
        for rule_id in stack.seeded_rules:
            admin.put(
                f"/alert-rules/{rule_id}/overrides/{agent.host_id}", payload={"enabled": False}
            )
        return agent

    created: list[ScriptedAgent] = []

    def factory(name: str, **labels: str) -> ScriptedAgent:
        agent = enrol(name, **labels)
        created.append(agent)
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
        for rule_id in touched.values():
            admin.call("PATCH", f"/alert-rules/{rule_id}", payload={"enabled": False})
