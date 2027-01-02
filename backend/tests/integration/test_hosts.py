"""Integration tests for host enrolment, the one-time agent token and host-scoped config.

What is proved here, against a real PostgreSQL 17 schema built by the migrations and driven
through the real application (plan 0.14.2: nothing below the network boundary is mocked):

* **Enrolment (plan 0.4.2).** ``POST /api/v1/hosts`` creates a ULID-keyed host in
  ``pending`` with its labels and answers the 32-byte agent token exactly once; the only
  trace left behind is ``argon2id(pepper + token)`` and the token's last four characters.
  Every later read is scanned for the token rather than trusted on its key set alone,
  because a nested leak is what a key-set assertion would miss.
* **Identity and cascade (plan 0.7.2).** The ``host_tokens``, ``host_labels``,
  ``log_sources``, ``service_checks``, ``deployment_targets``, ``alert_rule_state``,
  ``alert_instances``, ``host_status_events``, ``services`` and ``host_actions`` rows of a
  deleted host are all gone, while a neighbouring host keeps every one of its own.
* **The host routes (plan 0.7.3).** ``GET/POST /hosts``, ``GET/PATCH/DELETE /hosts/{id}``,
  ``POST /hosts/{id}/token`` and the log-source and service-check sub-resources, with the
  role each one requires and the refusal it answers.
* **``allowed_roots`` (plan 0.4.3).** The API refuses a relative path, a path outside its
  root and the shared-prefix boundary case (``/var/logs-evil`` under ``/var/logs``) before
  anything is stored, and the refusal names the rule without echoing the value.
* **``config.sync`` (plan 0.4.2, 0.4.4).** One administrator write to a host's managed
  configuration pushes one frame carrying that host's whole effective configuration, and a
  refused write pushes none; a host with no control channel still stores the change,
  because configuration lives in PostgreSQL and the agent syncs on reconnect.

``fake_registry`` is the only double and it stands in for the agent's network peer, never
for the code under test: ``tests/conftest.py`` installs it at
``registry.registry`` in ``backend/app/agent_hub/registry.py`` and at the three modules
that imported the name, it records every frame the application sends in ``.sent``, and it
answers from scripted expectations — so the ``config.sync`` assertion needs no agent on
the host at all.

Two facts about the routes that the assertions follow rather than second-guess:

* Rotation rewrites the host's single ``host_tokens`` row, because ``host_tokens.host_id``
  is unique (plan 0.7.2) and the product keeps no history of superseded tokens. What
  rotation guarantees, and what is asserted, is that the stored digest and last four
  characters change, that the revocation clears, and that the previous token is refused on
  the next ingest request.
* ``GET /hosts`` and ``GET /hosts/{id}`` carry ``clock_offset_ms`` and no derived
  ``clock_skew`` flag (plan 0.4.2): the client derives the warning from that one number, so
  the warning can never disagree with the value it describes.

Determinism (plan 0.14.2): nothing here reads the wall clock — the fixed ``clock`` fixture
supplies every timestamp a row needs — and nothing sleeps. Every test starts from a
truncated schema (``db_clean``), and this module's own autouse fixture puts back the
process-wide log-record factory and logger state the application lifespan installs, so the
module also leaves nothing behind for a test that runs after it.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator, Mapping
from datetime import datetime
from typing import Any

import httpx
import pytest
import sqlalchemy as sa

from app import settings as settings_module
from app.agent_hub.protocol import FrameType
from app.db import models
from app.db.session import session_scope
from app.security.tokens import AGENT_TOKEN_BYTES
from tests.conftest import agent_headers, wrong_agent_headers

pytestmark = pytest.mark.integration

HOSTS = "/api/v1/hosts"
AGENT_REPORTS = "/api/v1/agent/reports"

#: The dashboard's contract for one host row: the exact member set of
#: ``app.schemas.hosts.HostRead``. Held as a literal so a member added to or dropped from
#: the schema fails here, where the dashboard client would otherwise only find out at
#: runtime. ``clock_skew`` is deliberately absent — see the module docstring.
HOST_READ_KEYS: frozenset[str] = frozenset(
    {
        "id",
        "name",
        "status",
        "last_report_at",
        "report_interval_seconds",
        "clock_offset_ms",
        "agent_version",
        "token_last_four",
        "token_created_at",
        "token_revoked_at",
        "open_alerts",
        "labels",
    }
)

#: The three members of ``HostDetail``, the four counts it carries (plan 0.7.3) and the
#: additive outcome of the host's last ``config.sync`` push (plan 0.4.3, plan 0.14.1).
HOST_DETAIL_KEYS: frozenset[str] = frozenset({"host", "counts", "latest_metrics", "config_sync"})
HOST_COUNT_KEYS: frozenset[str] = frozenset(
    {"open_alerts", "services", "deployments", "log_sources"}
)

#: The six statuses ``GET /hosts?status=`` accepts (plan 0.7.2).
HOST_STATUSES: tuple[str, ...] = ("pending", "up", "degraded", "down", "auth_failed", "disabled")

#: Crockford base32, the alphabet a ULID is written in.
_ULID_ALPHABET: frozenset[str] = frozenset("0123456789ABCDEFGHJKMNPQRSTVWXYZ")

#: Every host-scoped table a delete cascades to (plan 0.7.2), each carrying ``host_id``.
_HOST_SCOPED_TABLES: tuple[Any, ...] = (
    models.HostToken,
    models.HostLabel,
    models.LogSource,
    models.ServiceCheck,
    models.DeploymentTarget,
    models.AlertRuleState,
    models.AlertInstance,
    models.HostStatusEvent,
    models.Service,
    models.HostAction,
)

#: The log source every creation case writes: the path and root the simulated hosts use.
LOG_ROOT = "/var/log/fleetview"
LOG_PATH = f"{LOG_ROOT}/app.log"


# ------------------------------------------------------------------------------- helpers


@pytest.fixture(autouse=True)
def _restore_logging_state() -> Iterator[None]:
    """Give back the process-wide logging state the application lifespan changes.

    ``app.main``'s lifespan calls ``app.main.configure_logging``, which adds a handler to
    the root logger and may raise its level, and ``app.settings.install_log_redaction``,
    which registers a log-record factory for the whole process and attaches a redaction
    filter to the root logger, the named loggers and the handlers they hold. While
    ``reset_singletons`` in ``tests/conftest.py`` puts the interpreter's own factory back
    around every test, it leaves the loggers and handlers as the lifespan left them; this
    module therefore snapshots the factory and the loggers and handlers redaction touches,
    and puts them back — the fixture ``tests/unit/test_main_logging.py`` and
    ``tests/integration/test_cli_seed.py`` carry for the same reason.
    """
    factory = logging.getLogRecordFactory()
    loggers = {name: logging.getLogger(name) for name in settings_module._REDACTED_LOGGER_NAMES}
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


def _assert_error_envelope(response: httpx.Response, status: int, code: str) -> dict[str, Any]:
    """Assert the uniform error envelope at ``status`` and return its ``error`` mapping.

    The shape is the one contract every failure of this API answers with (plan 0.7.3):
    ``{"error": {"code", "message", "details"}}`` with ``details`` always an object, so a
    client can read it without a null check.
    """
    assert response.status_code == status, response.text
    body = response.json()
    assert set(body) == {"error"}, body
    error = body["error"]
    assert set(error) == {"code", "message", "details"}, error
    assert error["code"] == code, error
    assert isinstance(error["message"], str) and error["message"].strip(), error
    assert isinstance(error["details"], dict), error
    return dict(error)


def _all_keys(value: Any) -> set[str]:
    """Return every object key anywhere inside a decoded JSON body."""
    keys: set[str] = set()
    if isinstance(value, Mapping):
        for key, item in value.items():
            keys.add(str(key))
            keys.update(_all_keys(item))
    elif isinstance(value, list | tuple):
        for item in value:
            keys.update(_all_keys(item))
    return keys


def _count_by_host(model: Any, host_id: str) -> Any:
    """Return the statement that counts ``model``'s rows naming ``host_id``."""
    return sa.select(sa.func.count()).select_from(model).where(model.host_id == host_id)


def _frames_for(fake_registry: Any, host_id: str) -> list[Any]:
    """Return the frames the application sent to ``host_id``, in the order it sent them."""
    return [frame for addressed, frame in fake_registry.sent if addressed == host_id]


def _new_host_body(name: str, **extra: Any) -> dict[str, Any]:
    """Return a minimal valid ``POST /hosts`` body."""
    return {"name": name, **extra}


# -------------------------------------------------------- enrolment and the one-time token


async def test_enrolment_returns_the_agent_token_once_and_stores_only_its_digest(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    db_session: Any,
) -> None:
    """``POST /hosts`` answers the token once; every other read is scanned for it."""
    created = await client.post(
        HOSTS,
        json=_new_host_body("web-01", labels={"env": "prod", "tier": "web"}),
        headers=admin_headers,
    )
    assert created.status_code == 201, created.text
    body = created.json()
    assert set(body) == {"host", "agent_token"}
    host = body["host"]
    token = body["agent_token"]

    assert set(host) == HOST_READ_KEYS
    assert host["status"] == "pending"
    assert host["report_interval_seconds"] == 30
    assert host["last_report_at"] is None
    assert host["clock_offset_ms"] is None
    assert host["agent_version"] is None
    assert host["open_alerts"] == 0
    assert host["name"] == "web-01"
    assert host["labels"] == {"env": "prod", "tier": "web"}
    assert len(host["id"]) == 26
    assert set(host["id"]) <= _ULID_ALPHABET
    assert host["token_last_four"] == token[-4:]
    assert host["token_created_at"] is not None
    assert host["token_revoked_at"] is None
    # 32 bytes of entropy rendered as URL-safe base64 is longer than the raw byte count.
    assert len(token) >= AGENT_TOKEN_BYTES

    # The token is answered here and never again: a fleet read, a host read and a write all
    # have to be free of it, whether it leaks as a value or as a populated member.
    later = (
        await client.get(HOSTS, headers=admin_headers),
        await client.get(f"{HOSTS}/{host['id']}", headers=admin_headers),
        await client.patch(f"{HOSTS}/{host['id']}", json={"disabled": True}, headers=admin_headers),
    )
    for response in later:
        assert response.status_code == 200, response.text
        assert token not in response.text
        assert "agent_token" not in _all_keys(response.json())

    rows = (await db_session.execute(sa.select(models.HostToken))).scalars().all()
    assert len(rows) == 1
    row = rows[0]
    assert row.host_id == host["id"]
    assert row.revoked_at is None
    assert row.token_hash.startswith("$argon2id$")
    assert len(row.last_four) == 4
    assert row.last_four == token[-4:]
    assert token not in str(row.__dict__)


@pytest.mark.parametrize("name", ["WEB-01", "web_01", "a" * 65, ""])
async def test_a_host_name_outside_the_published_rule_is_a_validation_error(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    name: str,
) -> None:
    """The name rule is the allowlist's, and its refusal reaches the request body (0.7.2)."""
    response = await client.post(HOSTS, json=_new_host_body(name), headers=admin_headers)
    error = _assert_error_envelope(response, 422, "validation_error")
    fields = error["details"]["fields"]
    assert "name" in fields
    assert "host name must match ^[a-z0-9-]{1,64}$" in fields["name"]


async def test_a_second_host_with_the_same_name_is_a_conflict(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    """``hosts.name`` is unique: the second enrolment collides and stores nothing."""
    first = await client.post(HOSTS, json=_new_host_body("dup-host"), headers=admin_headers)
    assert first.status_code == 201, first.text

    second = await client.post(HOSTS, json=_new_host_body("dup-host"), headers=admin_headers)
    error = _assert_error_envelope(second, 409, "conflict")
    assert error["details"]["name"] == "dup-host"

    listing = await client.get(HOSTS, headers=viewer_headers)
    assert [host["name"] for host in listing.json()] == ["dup-host"]


async def test_only_an_admin_may_enrol_a_host(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    """Enrolment is an administrator action, and a refusal writes no host row."""
    for index, headers in enumerate((operator_headers, viewer_headers)):
        response = await client.post(HOSTS, json=_new_host_body(f"denied-{index}"), headers=headers)
        _assert_error_envelope(response, 403, "forbidden")

    listing = await client.get(HOSTS, headers=admin_headers)
    assert listing.status_code == 200
    assert listing.json() == []


# ------------------------------------------------ the fleet list, its filters and its fields


async def test_the_fleet_list_filters_by_label_and_status(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Any,
) -> None:
    """``label`` reads ``host_labels`` and ``status`` reads ``hosts.status`` (plan 0.7.2)."""
    await make_host(name="prod-web", labels={"env": "prod", "tier": "web"}, status="up")
    await make_host(name="prod-db", labels={"env": "prod", "tier": "db"}, status="degraded")
    await make_host(name="staging-web", labels={"env": "staging"}, status="down")

    by_env = await client.get(HOSTS, params={"label": "env=prod"}, headers=viewer_headers)
    assert by_env.status_code == 200
    assert {host["name"] for host in by_env.json()} == {"prod-web", "prod-db"}

    # The filter is the exact pair: matching on the key alone would return both tiers.
    by_pair = await client.get(HOSTS, params={"label": "tier=db"}, headers=viewer_headers)
    assert [host["name"] for host in by_pair.json()] == ["prod-db"]

    nothing = await client.get(HOSTS, params={"label": "env=qa"}, headers=viewer_headers)
    assert nothing.status_code == 200
    assert nothing.json() == []

    expected_by_status = {
        "up": {"prod-web"},
        "degraded": {"prod-db"},
        "down": {"staging-web"},
        "pending": set(),
        "auth_failed": set(),
        "disabled": set(),
    }
    assert set(expected_by_status) == set(HOST_STATUSES)
    for status, expected in expected_by_status.items():
        response = await client.get(HOSTS, params={"status": status}, headers=viewer_headers)
        assert response.status_code == 200, response.text
        assert {host["name"] for host in response.json()} == expected

    refused = await client.get(HOSTS, params={"status": "bogus"}, headers=viewer_headers)
    error = _assert_error_envelope(refused, 422, "validation_error")
    assert "status filter must be one of" in error["message"]


async def test_open_alerts_counts_every_instance_that_is_not_resolved(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Any,
    make_alert_rule: Any,
    db_session: Any,
    clock: Any,
) -> None:
    """Only a resolved instance is off the count, on the list and on the host detail."""
    host, _token = await make_host(name="alerted-host")
    rule = await make_alert_rule()
    db_session.add_all(
        [
            models.AlertInstance(
                host_id=host.id,
                rule_id=rule.id,
                target="",
                state="firing",
                severity="critical",
            ),
            models.AlertInstance(
                host_id=host.id,
                rule_id=rule.id,
                target="/",
                state="resolved",
                severity="critical",
                resolved_at=clock.now,
            ),
        ]
    )
    await db_session.commit()

    listing = await client.get(HOSTS, headers=viewer_headers)
    assert listing.status_code == 200
    assert [host_row["open_alerts"] for host_row in listing.json()] == [1]

    detail = await client.get(f"{HOSTS}/{host.id}", headers=viewer_headers)
    assert detail.status_code == 200
    body = detail.json()
    assert body["host"]["open_alerts"] == 1
    assert body["counts"]["open_alerts"] == 1


async def test_host_read_carries_the_fleet_fields_and_no_derived_clock_skew(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    make_host: Any,
    clock: Any,
) -> None:
    """The row's own values travel verbatim and the skew warning is not a second field."""
    reported_at = clock.now
    host, _token = await make_host(
        name="reporting-host",
        report_interval_seconds=45,
        clock_offset_ms=1234,
        last_report_at=reported_at,
        agent_version="1.4.2",
    )

    listing = await client.get(HOSTS, headers=viewer_headers)
    assert listing.status_code == 200
    detail = await client.get(f"{HOSTS}/{host.id}", headers=viewer_headers)
    assert detail.status_code == 200

    rows = [listing.json()[0], detail.json()["host"]]
    for row in rows:
        assert set(row) == HOST_READ_KEYS
        assert "clock_skew" not in row
        assert row["id"] == host.id
        assert row["report_interval_seconds"] == 45
        assert row["clock_offset_ms"] == 1234
        assert row["agent_version"] == "1.4.2"
        assert datetime.fromisoformat(row["last_report_at"]) == reported_at

    detail_body = detail.json()
    assert set(detail_body) == HOST_DETAIL_KEYS
    assert set(detail_body["counts"]) == HOST_COUNT_KEYS
    assert set(detail_body["latest_metrics"]) == {
        "collected_at",
        "cpu_percent",
        "mem_percent",
        "disk_percent",
        "net_recv_bps",
        "net_sent_bps",
    }


async def test_an_unknown_host_id_is_not_found(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
) -> None:
    """A well-formed id that names no host is ``404 not_found`` on every host route."""
    missing = "01BX5ZZKBKACTAV9WEVGEMMVRZ"
    calls = (
        ("GET", f"{HOSTS}/{missing}", None, viewer_headers),
        ("PATCH", f"{HOSTS}/{missing}", {"name": "ghost"}, admin_headers),
        ("DELETE", f"{HOSTS}/{missing}", None, admin_headers),
        ("POST", f"{HOSTS}/{missing}/token", None, admin_headers),
        ("GET", f"{HOSTS}/{missing}/log-sources", None, viewer_headers),
        ("GET", f"{HOSTS}/{missing}/service-checks", None, viewer_headers),
    )
    for method, path, body, headers in calls:
        response = await client.request(method, path, json=body, headers=headers)
        error = _assert_error_envelope(response, 404, "not_found")
        assert error["details"]["host_id"] == missing


@pytest.mark.parametrize(
    ("method", "suffix", "body", "as_admin"),
    [
        pytest.param("GET", "", None, False, id="get-host"),
        pytest.param("PATCH", "", {"name": "ghost"}, True, id="patch-host"),
        pytest.param("DELETE", "", None, True, id="delete-host"),
        pytest.param("POST", "/token", None, True, id="rotate-token"),
        pytest.param("GET", "/log-sources", None, False, id="list-log-sources"),
        pytest.param("GET", "/service-checks", None, False, id="list-service-checks"),
    ],
)
async def test_a_malformed_host_id_is_422_invalid_host_id_on_every_host_route(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
    method: str,
    suffix: str,
    body: dict[str, Any] | None,
    as_admin: bool,
) -> None:
    """A path id that is not a 26-character uppercase ULID is ``422 invalid_host_id``.

    The same malformed value answers ``422`` whichever host route it reaches, with the one
    fixed message and no echo of the rejected text — one validation semantic on path and
    query alike (plan 0.7.2). A well-formed id naming no host stays ``404 not_found``, as
    ``test_an_unknown_host_id_is_not_found`` above asserts.
    """
    malformed = "not-an-ulid"
    headers = admin_headers if as_admin else viewer_headers

    response = await client.request(
        method, f"{HOSTS}/{malformed}{suffix}", json=body, headers=headers
    )

    error = _assert_error_envelope(response, 422, "invalid_host_id")
    assert error["message"] == "host_id must be a 26-character uppercase ULID"
    assert error["details"] == {}
    assert malformed not in response.text


# ------------------------------------------------------ edit, delete and token rotation


async def test_patch_renames_relabels_wholesale_and_toggles_disable(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
    make_host: Any,
) -> None:
    """A partial edit touches only what it names; ``labels`` replaces the whole set."""
    host, _token = await make_host(
        name="patch-host", labels={"env": "prod", "tier": "web"}, status="up"
    )

    renamed = await client.patch(
        f"{HOSTS}/{host.id}", json={"name": "renamed-host"}, headers=admin_headers
    )
    assert renamed.status_code == 200, renamed.text
    renamed_body = renamed.json()
    assert set(renamed_body) == {"host"}
    assert set(renamed_body["host"]) == HOST_READ_KEYS
    assert renamed_body["host"]["name"] == "renamed-host"
    # ``model_dump(exclude_unset=True)``: a rename must not rewrite the labels.
    assert renamed_body["host"]["labels"] == {"env": "prod", "tier": "web"}

    relabelled = await client.patch(
        f"{HOSTS}/{host.id}", json={"labels": {"env": "staging"}}, headers=admin_headers
    )
    assert relabelled.status_code == 200, relabelled.text
    assert relabelled.json()["host"]["labels"] == {"env": "staging"}

    stored = await client.get(HOSTS, headers=viewer_headers)
    assert [host_row["labels"] for host_row in stored.json()] == [{"env": "staging"}]

    disabled = await client.patch(
        f"{HOSTS}/{host.id}", json={"disabled": True}, headers=admin_headers
    )
    assert disabled.status_code == 200, disabled.text
    assert disabled.json()["host"]["status"] == "disabled"
    assert set(disabled.json()["host"]) == HOST_READ_KEYS
    disabled_list = await client.get(HOSTS, params={"status": "disabled"}, headers=viewer_headers)
    assert [host_row["name"] for host_row in disabled_list.json()] == ["renamed-host"]

    # A re-enabled host with no availability interval behind it returns to ``pending``,
    # where its next accepted report makes it ``up`` (plan 0.4.2).
    enabled = await client.patch(
        f"{HOSTS}/{host.id}", json={"disabled": False}, headers=admin_headers
    )
    assert enabled.status_code == 200, enabled.text
    assert enabled.json()["host"]["status"] == "pending"


async def test_delete_cascades_every_host_scoped_row_and_spares_another_host(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    make_host: Any,
    make_alert_rule: Any,
    make_log_source: Any,
    make_service_check: Any,
    make_deployment_target: Any,
    make_status_interval: Any,
    db_session: Any,
    clock: Any,
) -> None:
    """A host's delete takes every row that names it and leaves its neighbour alone."""
    doomed, _doomed_token = await make_host(
        name="doomed-host", labels={"env": "prod", "tier": "web"}
    )
    survivor, _survivor_token = await make_host(name="survivor-host", labels={"env": "prod"})
    rule = await make_alert_rule()

    for host in (doomed, survivor):
        await make_log_source(host)
        await make_service_check(host)
        await make_deployment_target(host)
        await make_status_interval(host, started_at=clock.now)
        db_session.add_all(
            [
                models.AlertRuleState(
                    host_id=host.id, rule_id=rule.id, target="", state="pending", breach_count=1
                ),
                models.AlertInstance(
                    host_id=host.id,
                    rule_id=rule.id,
                    target="",
                    state="firing",
                    severity="critical",
                ),
                models.HostAction(
                    host_id=host.id,
                    action="docker.restart",
                    args_digest="0" * 64,
                    args_summary="{}",
                    result="ok",
                ),
                models.Service(host_id=host.id, signature="nginx", display_name="nginx", unit=None),
            ]
        )
    await db_session.commit()

    deleted = await client.delete(f"{HOSTS}/{doomed.id}", headers=admin_headers)
    assert deleted.status_code == 204, deleted.text
    assert deleted.content == b""

    async with session_scope() as session:
        remaining = (
            await session.execute(sa.select(models.Host).where(models.Host.id == doomed.id))
        ).scalar_one_or_none()
        assert remaining is None
        kept = (
            await session.execute(sa.select(models.Host).where(models.Host.id == survivor.id))
        ).scalar_one_or_none()
        assert kept is not None
        for model in _HOST_SCOPED_TABLES:
            for host_id, expected in ((doomed.id, 0), (survivor.id, 1)):
                count = (await session.execute(_count_by_host(model, host_id))).scalar_one()
                assert count == expected, f"{model.__tablename__} rows for {host_id}"


async def test_a_deleted_hosts_agent_token_is_refused(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    make_host: Any,
    make_report: Any,
) -> None:
    """The cascade reached ``host_tokens``: the deleted host's credential is dead."""
    host, token = await make_host(name="ephemeral-host")
    deleted = await client.delete(f"{HOSTS}/{host.id}", headers=admin_headers)
    assert deleted.status_code == 204, deleted.text

    report = make_report(host.id, sequence=1).model_dump(mode="json")
    response = await client.post(AGENT_REPORTS, json=report, headers=agent_headers(host, token))
    _assert_error_envelope(response, 401, "unauthorized")


async def test_rotation_returns_a_new_token_once_and_the_old_one_stops_working(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
    make_host: Any,
    make_report: Any,
    db_session: Any,
) -> None:
    """Rotation rewrites the host's one token row and invalidates the previous token."""
    host, old_token = await make_host(name="rotating-host")
    before = (
        await db_session.execute(
            sa.select(models.HostToken).where(models.HostToken.host_id == host.id)
        )
    ).scalar_one()
    old_hash = before.token_hash

    rotated = await client.post(f"{HOSTS}/{host.id}/token", headers=admin_headers)
    assert rotated.status_code == 200, rotated.text
    body = rotated.json()
    assert set(body) == {"agent_token"}
    new_token = body["agent_token"]
    assert new_token != old_token

    rows = (
        await db_session.execute(
            sa.select(models.HostToken).where(models.HostToken.host_id == host.id)
        )
    ).scalars()
    stored = rows.all()
    # ``host_tokens.host_id`` is unique: rotation rewrites the row, it does not add one.
    assert len(stored) == 1
    row = stored[0]
    assert row.token_hash != old_hash
    assert row.token_hash.startswith("$argon2id$")
    assert row.last_four == new_token[-4:]
    assert row.revoked_at is None
    assert new_token not in str(row.__dict__)

    report = make_report(host.id, sequence=1).model_dump(mode="json")
    refused = await client.post(AGENT_REPORTS, json=report, headers=agent_headers(host, old_token))
    _assert_error_envelope(refused, 401, "unauthorized")

    accepted = await client.post(AGENT_REPORTS, json=report, headers=agent_headers(host, new_token))
    assert accepted.status_code == 202, accepted.text
    assert accepted.json()["accepted"] is True

    listed = await client.get(HOSTS, headers=viewer_headers)
    assert new_token not in listed.text

    wrong = await client.post(AGENT_REPORTS, json=report, headers=wrong_agent_headers(host))
    _assert_error_envelope(wrong, 401, "unauthorized")


async def test_only_an_admin_may_edit_delete_or_rotate_a_host(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    operator_headers: dict[str, str],
    viewer_headers: dict[str, str],
    make_host: Any,
) -> None:
    """An operator has host actions but not host administration (plan 0.7.3)."""
    host, _token = await make_host(name="protected-host")
    calls = (
        ("PATCH", f"{HOSTS}/{host.id}", {"name": "hijacked"}),
        ("DELETE", f"{HOSTS}/{host.id}", None),
        ("POST", f"{HOSTS}/{host.id}/token", None),
    )
    for headers in (operator_headers, viewer_headers):
        for method, path, body in calls:
            response = await client.request(method, path, json=body, headers=headers)
            _assert_error_envelope(response, 403, "forbidden")

    listing = await client.get(HOSTS, headers=admin_headers)
    assert [host_row["name"] for host_row in listing.json()] == ["protected-host"]


# ------------------------------------------------------- host-scoped configuration sync


async def test_a_log_source_is_created_by_an_admin_and_read_by_a_viewer(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
    make_host: Any,
) -> None:
    """The write is the administrator's, the read is every authenticated role's."""
    host, _token = await make_host(name="logging-host")

    created = await client.post(
        f"{HOSTS}/{host.id}/log-sources",
        json={"name": "app", "path": LOG_PATH, "allowed_root": LOG_ROOT},
        headers=admin_headers,
    )
    assert created.status_code == 201, created.text
    body = created.json()
    assert set(body) == {"source"}
    source = body["source"]
    assert set(source) == {
        "id",
        "name",
        "path",
        "allowed_root",
        "enabled",
        "last_seen_size",
        "rejection_reason",
    }
    assert source["name"] == "app"
    assert source["path"] == LOG_PATH
    assert source["allowed_root"] == LOG_ROOT
    assert source["enabled"] is True
    # No column holds a size: it is a file fact the host has not reported yet.
    assert source["last_seen_size"] is None

    listed = await client.get(f"{HOSTS}/{host.id}/log-sources", headers=viewer_headers)
    assert listed.status_code == 200, listed.text
    assert listed.json() == [source]

    refused = await client.post(
        f"{HOSTS}/{host.id}/log-sources",
        json={"name": "other", "path": LOG_PATH, "allowed_root": LOG_ROOT},
        headers=viewer_headers,
    )
    _assert_error_envelope(refused, 403, "forbidden")


async def test_a_log_path_must_be_absolute_and_inside_its_allowed_root(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    make_host: Any,
) -> None:
    """Both rules are refused before anything is stored, and neither echoes the path."""
    host, _token = await make_host(name="path-host")
    cases = (
        ("relative", "var/log/fleetview/app.log", LOG_ROOT),
        # The shared-prefix boundary: a comparison that only checks ``startswith`` would
        # let ``/var/logs-evil`` through as if it lay under ``/var/logs``.
        ("prefix", "/var/logs-evil/app.log", "/var/logs"),
        ("traversal", f"{LOG_ROOT}/../secrets/app.log", LOG_ROOT),
        # A source names a file inside the root: the root itself is a directory, so a
        # row naming it would be applied and tail nothing.
        ("root", LOG_ROOT, LOG_ROOT),
    )
    for label, path, root in cases:
        response = await client.post(
            f"{HOSTS}/{host.id}/log-sources",
            json={"name": label, "path": path, "allowed_root": root},
            headers=admin_headers,
        )
        error = _assert_error_envelope(response, 422, "validation_error")
        assert "log path must be" in error["details"]["fields"]["body"], label
        assert path not in response.text, label

    listed = await client.get(f"{HOSTS}/{host.id}/log-sources", headers=admin_headers)
    assert listed.status_code == 200
    assert listed.json() == []


async def test_a_log_source_path_carrying_a_control_character_is_refused_naming_the_field(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    make_host: Any,
) -> None:
    """A control character is refused under the member that carried it, and nothing is stored.

    ``log_sources.path`` and ``log_sources.allowed_root`` are stored verbatim and pushed to the
    agent, so a NUL byte the driver refuses — and the other C0 controls the database would hold
    and the dashboard would then render — answer ``422`` under ``details["fields"]`` keyed by
    the member the body named, instead of being stored.
    """
    host, _token = await make_host(name="control-char-source-host")
    cases = (
        (
            "bell-in-the-path",
            {"name": "bell", "path": f"{LOG_ROOT}/a\x07.log", "allowed_root": LOG_ROOT},
            "path",
        ),
        (
            "newline-in-the-root",
            {"name": "newline", "path": LOG_PATH, "allowed_root": f"{LOG_ROOT}\n"},
            "allowed_root",
        ),
        (
            "nul-in-the-path",
            {"name": "nul", "path": f"{LOG_ROOT}/a\x00.log", "allowed_root": LOG_ROOT},
            "path",
        ),
    )
    for label, body, field in cases:
        response = await client.post(
            f"{HOSTS}/{host.id}/log-sources",
            json=body,
            headers=admin_headers,
        )
        error = _assert_error_envelope(response, 422, "validation_error")
        assert set(error["details"]["fields"]) == {field}, label
        assert "must not contain control characters" in error["details"]["fields"][field], label
        assert "\\u0007" not in response.text and "\\u0000" not in response.text, label

    listed = await client.get(f"{HOSTS}/{host.id}/log-sources", headers=admin_headers)
    assert listed.status_code == 200
    assert listed.json() == []


async def test_a_log_source_patch_path_carrying_a_control_character_is_refused(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    make_host: Any,
) -> None:
    """Repointing a source obeys the same character rule, and the stored path is untouched."""
    host, _token = await make_host(name="control-char-patch-host")
    created = await client.post(
        f"{HOSTS}/{host.id}/log-sources",
        json={"name": "app", "path": LOG_PATH, "allowed_root": LOG_ROOT},
        headers=admin_headers,
    )
    assert created.status_code == 201, created.text
    source_id = created.json()["source"]["id"]

    refused = await client.patch(
        f"{HOSTS}/{host.id}/log-sources/{source_id}",
        json={"path": f"{LOG_ROOT}/a\x07b.log"},
        headers=admin_headers,
    )
    error = _assert_error_envelope(refused, 422, "validation_error")
    assert set(error["details"]["fields"]) == {"path"}
    assert "must not contain control characters" in error["details"]["fields"]["path"]

    listed = await client.get(f"{HOSTS}/{host.id}/log-sources", headers=admin_headers)
    assert listed.status_code == 200
    assert [source["path"] for source in listed.json()] == [LOG_PATH]


async def test_each_host_config_write_pushes_one_config_sync_frame(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    make_host: Any,
    fake_registry: Any,
) -> None:
    """One write, one frame, carrying the host's whole effective configuration."""
    host, _token = await make_host(name="connected-host")
    fake_registry.register(host.id)
    fake_registry.expect("config.sync")
    fake_registry.expect("config.sync")

    source = await client.post(
        f"{HOSTS}/{host.id}/log-sources",
        json={"name": "app", "path": LOG_PATH, "allowed_root": LOG_ROOT},
        headers=admin_headers,
    )
    assert source.status_code == 201, source.text
    frames = _frames_for(fake_registry, host.id)
    assert len(frames) == 1
    assert frames[0].type == FrameType.CONFIG_SYNC
    payload = frames[0].payload
    # All three lists travel on every push: a missing key would clear that list on the
    # host, because the agent replaces each wholesale.
    assert set(payload) == {"log_sources", "deployment_targets", "service_checks"}
    assert payload["log_sources"] == [
        {
            "id": str(source.json()["source"]["id"]),
            "path": LOG_PATH,
            "allowed_roots": [LOG_ROOT],
        }
    ]
    assert payload["deployment_targets"] == []
    assert payload["service_checks"] == []

    check = await client.post(
        f"{HOSTS}/{host.id}/service-checks",
        json={"kind": "tcp", "target": "127.0.0.1", "port": 6379},
        headers=admin_headers,
    )
    assert check.status_code == 201, check.text
    frames = _frames_for(fake_registry, host.id)
    assert len(frames) == 2
    assert frames[1].type == FrameType.CONFIG_SYNC
    assert frames[1].payload["service_checks"] == [
        {
            "id": str(check.json()["check"]["id"]),
            "kind": "tcp",
            "target": "127.0.0.1",
            "port": 6379,
            "path": "",
            "interval_seconds": 60,
        }
    ]
    # The second push carries the source again: it is the effective configuration, not a
    # delta of the change that triggered it.
    assert frames[1].payload["log_sources"] == payload["log_sources"]

    refused = await client.post(
        f"{HOSTS}/{host.id}/log-sources",
        json={"name": "escaped", "path": "/var/logs-evil/app.log", "allowed_root": LOG_ROOT},
        headers=admin_headers,
    )
    _assert_error_envelope(refused, 422, "validation_error")
    assert len(_frames_for(fake_registry, host.id)) == 2


async def test_an_offline_host_still_stores_its_configuration(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
    make_host: Any,
    fake_registry: Any,
) -> None:
    """Configuration belongs to PostgreSQL: a missing channel is not a failed write."""
    host, _token = await make_host(name="offline-host")
    fake_registry.expect_offline(host.id)

    created = await client.post(
        f"{HOSTS}/{host.id}/log-sources",
        json={"name": "app", "path": LOG_PATH, "allowed_root": LOG_ROOT},
        headers=admin_headers,
    )
    assert created.status_code == 201, created.text
    assert fake_registry.is_connected(host.id) is False

    listed = await client.get(f"{HOSTS}/{host.id}/log-sources", headers=viewer_headers)
    assert listed.status_code == 200
    assert [source["name"] for source in listed.json()] == ["app"]

    # An offline host has no answer to record, so the read carries no outcome at all:
    # null here means "not pushed yet", never "refused".
    detail = await client.get(f"{HOSTS}/{host.id}", headers=viewer_headers)
    assert detail.status_code == 200
    assert detail.json()["config_sync"] is None


async def test_a_partial_config_sync_answer_is_surfaced_until_a_later_push_is_accepted(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
    make_host: Any,
    fake_registry: Any,
) -> None:
    """A refused source is distinguishable from an unread one, and a later push clears it.

    The agent admits the push and refuses only the entry outside the roots its local
    ``agent.yaml`` grants, reporting it in its ``response`` frame (plan 0.4.3, 0.14.1).
    The control plane records that answer: ``GET /hosts/{id}`` carries it as
    ``config_sync`` with status ``partial`` and the refused entry, and the refused
    log-source row carries ``rejection_reason`` while its accepted sibling stays null.
    Both rows have ``last_seen_size`` null, so the refusal is the only thing that tells
    them apart. A later push the agent accepts leaves status ``applied`` with no
    refusals, and the row's ``rejection_reason`` is null again.
    """
    host, _token = await make_host(name="partial-host")
    fake_registry.register(host.id)
    fake_registry.expect("config.sync", {"applied": True, "log_sources": 1})

    first = await client.post(
        f"{HOSTS}/{host.id}/log-sources",
        json={"name": "app", "path": LOG_PATH, "allowed_root": LOG_ROOT},
        headers=admin_headers,
    )
    assert first.status_code == 201, first.text
    refused_id = int(first.json()["source"]["id"])
    reason = (
        f'log_sources[0].path "/etc/passwd" is outside the locally granted roots ["{LOG_ROOT}"]'
    )

    fake_registry.expect(
        "config.sync",
        {
            "applied": True,
            "log_sources": 2,
            "deployment_targets": 0,
            "service_checks": 0,
            "rejected": [
                {"list": "log_sources", "index": 0, "id": str(refused_id), "reason": reason}
            ],
        },
    )
    second = await client.post(
        f"{HOSTS}/{host.id}/log-sources",
        json={"name": "escaped", "path": "/etc/passwd", "allowed_root": "/etc"},
        headers=admin_headers,
    )
    assert second.status_code == 201, second.text
    accepted_id = int(second.json()["source"]["id"])

    detail = await client.get(f"{HOSTS}/{host.id}", headers=viewer_headers)
    assert detail.status_code == 200
    status = detail.json()["config_sync"]
    assert set(status) == {"status", "at", "rejected", "error"}
    assert status["status"] == "partial"
    assert status["error"] is None
    assert datetime.fromisoformat(status["at"]).utcoffset() is not None
    assert status["rejected"] == [
        {"list": "log_sources", "index": 0, "id": str(refused_id), "reason": reason}
    ]

    listed = await client.get(f"{HOSTS}/{host.id}/log-sources", headers=viewer_headers)
    assert listed.status_code == 200
    rows = {row["id"]: row for row in listed.json()}
    assert rows[refused_id]["rejection_reason"] == reason
    assert rows[accepted_id]["rejection_reason"] is None
    assert rows[refused_id]["last_seen_size"] is None
    assert rows[accepted_id]["last_seen_size"] is None

    fake_registry.expect("config.sync", {"applied": True, "log_sources": 2})
    third = await client.post(
        f"{HOSTS}/{host.id}/log-sources",
        json={"name": "metrics", "path": f"{LOG_ROOT}/metrics.log", "allowed_root": LOG_ROOT},
        headers=admin_headers,
    )
    assert third.status_code == 201, third.text

    cleared = await client.get(f"{HOSTS}/{host.id}", headers=viewer_headers)
    assert cleared.status_code == 200
    cleared_status = cleared.json()["config_sync"]
    assert cleared_status["status"] == "applied"
    assert cleared_status["rejected"] == []
    assert cleared_status["error"] is None
    listed_after = await client.get(f"{HOSTS}/{host.id}/log-sources", headers=viewer_headers)
    assert [row["rejection_reason"] for row in listed_after.json()] == [None, None, None]


async def test_a_failed_config_sync_push_is_surfaced_as_a_failed_outcome(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
    make_host: Any,
    fake_registry: Any,
) -> None:
    """A push that never got an answer is ``failed`` with its bounded line, not silent."""
    host, _token = await make_host(name="failed-push-host")
    fake_registry.register(host.id)
    fake_registry.expect_error("config.sync", "agent did not answer within 10.0s")

    created = await client.post(
        f"{HOSTS}/{host.id}/log-sources",
        json={"name": "app", "path": LOG_PATH, "allowed_root": LOG_ROOT},
        headers=admin_headers,
    )
    assert created.status_code == 201, created.text

    detail = await client.get(f"{HOSTS}/{host.id}", headers=viewer_headers)
    assert detail.status_code == 200
    status = detail.json()["config_sync"]
    assert status["status"] == "failed"
    assert status["error"] == "agent did not answer within 10.0s"
    assert status["rejected"] == []

    listed = await client.get(f"{HOSTS}/{host.id}/log-sources", headers=viewer_headers)
    assert [row["rejection_reason"] for row in listed.json()] == [None]


async def test_service_checks_round_trip_and_accept_only_three_kinds(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
    operator_headers: dict[str, str],
    make_host: Any,
) -> None:
    """Each kind's cross-field rule holds, and all three writes are the administrator's."""
    host, _token = await make_host(name="checks-host")
    created: dict[str, Any] = {}
    for payload in (
        {"kind": "tcp", "target": "127.0.0.1", "port": 6379},
        {"kind": "http", "target": "127.0.0.1", "port": 8080, "path": "/health"},
        {"kind": "process", "target": "redis-server"},
    ):
        response = await client.post(
            f"{HOSTS}/{host.id}/service-checks", json=payload, headers=admin_headers
        )
        assert response.status_code == 201, response.text
        assert set(response.json()) == {"check"}
        created[payload["kind"]] = response.json()["check"]

    assert created["tcp"]["port"] == 6379
    assert created["tcp"]["path"] is None
    assert created["tcp"]["interval_seconds"] == 60
    assert created["http"]["path"] == "/health"
    assert created["process"]["port"] is None
    assert created["process"]["path"] is None

    listed = await client.get(f"{HOSTS}/{host.id}/service-checks", headers=viewer_headers)
    assert listed.status_code == 200
    assert sorted(check["kind"] for check in listed.json()) == ["http", "process", "tcp"]

    unknown = await client.post(
        f"{HOSTS}/{host.id}/service-checks",
        json={"kind": "grpc", "target": "127.0.0.1"},
        headers=admin_headers,
    )
    error = _assert_error_envelope(unknown, 422, "validation_error")
    assert "kind" in error["details"]["fields"]

    tcp_id = created["tcp"]["id"]
    patched = await client.patch(
        f"{HOSTS}/{host.id}/service-checks/{tcp_id}",
        json={"interval_seconds": 30},
        headers=admin_headers,
    )
    assert patched.status_code == 200, patched.text
    assert set(patched.json()) == {"check"}
    assert patched.json()["check"]["interval_seconds"] == 30
    # A partial edit keeps the members it did not name.
    assert patched.json()["check"]["port"] == 6379

    for method, path, body in (
        ("POST", f"{HOSTS}/{host.id}/service-checks", {"kind": "process", "target": "nginx"}),
        ("PATCH", f"{HOSTS}/{host.id}/service-checks/{tcp_id}", {"interval_seconds": 120}),
        ("DELETE", f"{HOSTS}/{host.id}/service-checks/{tcp_id}", None),
    ):
        response = await client.request(method, path, json=body, headers=operator_headers)
        _assert_error_envelope(response, 403, "forbidden")

    removed = await client.delete(
        f"{HOSTS}/{host.id}/service-checks/{tcp_id}", headers=admin_headers
    )
    assert removed.status_code == 204, removed.text
    remaining = await client.get(f"{HOSTS}/{host.id}/service-checks", headers=viewer_headers)
    assert sorted(check["kind"] for check in remaining.json()) == ["http", "process"]


async def test_deployment_targets_are_validated_before_they_are_stored(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    viewer_headers: dict[str, str],
    operator_headers: dict[str, str],
    make_host: Any,
) -> None:
    """A target's restart path and checkout are judged at save time (plan 0.7.2)."""
    host, _token = await make_host(name="targets-host")

    empty = await client.get(f"{HOSTS}/{host.id}/deployment-targets", headers=viewer_headers)
    assert empty.status_code == 200
    assert empty.json() == []

    compose_body = {
        "repo_path": "/srv/app",
        "service_kind": "compose",
        "service_name": "demo",
        "compose_file": "/srv/app/docker-compose.yml",
    }
    created = await client.post(
        f"{HOSTS}/{host.id}/deployment-targets", json=compose_body, headers=admin_headers
    )
    assert created.status_code == 201, created.text
    assert set(created.json()) == {"target"}
    target = created.json()["target"]
    assert target["repo_path"] == "/srv/app"
    assert target["service_kind"] == "compose"
    assert target["service_name"] == "demo"
    assert target["compose_file"] == "/srv/app/docker-compose.yml"

    relative = await client.post(
        f"{HOSTS}/{host.id}/deployment-targets",
        json={**compose_body, "repo_path": "srv/app"},
        headers=admin_headers,
    )
    error = _assert_error_envelope(relative, 400, "validation_error")
    assert error["message"] == "repository path must be absolute and contain no '..' segment"

    no_compose = await client.post(
        f"{HOSTS}/{host.id}/deployment-targets",
        json={
            "repo_path": "/srv/app",
            "service_kind": "compose",
            "service_name": "demo",
        },
        headers=admin_headers,
    )
    error = _assert_error_envelope(no_compose, 422, "validation_error")
    assert "compose_file is required" in error["details"]["fields"]["body"]

    refused = await client.post(
        f"{HOSTS}/{host.id}/deployment-targets", json=compose_body, headers=operator_headers
    )
    _assert_error_envelope(refused, 403, "forbidden")

    listed = await client.get(f"{HOSTS}/{host.id}/deployment-targets", headers=viewer_headers)
    assert [row["id"] for row in listed.json()] == [target["id"]]
