"""Integration tests for automatic service discovery and health history through the API.

What this module proves is the persisted half of feature 5 (plan 0.4.8) over HTTP against a
real PostgreSQL 17: the two read routes plan 0.7.3 publishes — ``GET /api/v1/services`` with
its ``host_id`` and ``signature`` filters, and ``GET /api/v1/services/{id}/health`` with its
``from`` and ``to`` window — after real reports have been posted to
``POST /api/v1/agent/reports``. Every report goes through the whole ingest path (the sequence
claim, alert evaluation, discovery inside its savepoint, the commit and the store write), so
what an assertion reads is what a running control plane would have written, not what a
service function called directly would have returned. Nothing about discovery is mocked: the
signature catalogue, the matcher, the health mapping, the upsert, the routers and the SQL are
the product's own.

**The catalogue is code, not rows (plan 0.4.4).** ``nginx``, ``postgres``, ``redis``,
``mysql``, ``docker`` and the ``generic`` fallback live in ``app.services.discovery`` as
constants, so this module seeds no signature and asserts the names the catalogue carries. No
route here creates or edits a service, and no test expects one.

**The constraint under test is PostgreSQL 17 syntax.** ``services`` is unique on
``(host_id, signature, unit)`` with ``NULLS NOT DISTINCT``, which is PostgreSQL 15+ syntax
materialised by ``alembic upgrade head`` (revision ``0001_initial``) — not something SQLAlchemy
can emulate for SQLite. That clause is the whole reason a host without systemd keeps one row
per service instead of inserting a fresh row every report: PostgreSQL treats two null units as
equal, and ``app.services.discovery`` therefore lets the database own that identity with
one ``INSERT ... ON CONFLICT ON CONSTRAINT uq_services_host_signature_unit DO UPDATE``
upsert. **This module cannot run on SQLite**: it reads ``SELECT count(*) FROM services`` to
prove the row count stays at one per service across repeated reports, and on a database
without that clause the count would grow with the report count.

**The two unit paths are both first-class (plan 0.10.1).** Every simulated host is a container
with no systemd, so it reports ``systemd: false`` with an empty unit list and its discovered
services carry ``unit: null`` while discovery runs on process names and listening sockets. A
real host lists units, and its services carry the unit name. Five of the tests below use the
simulated shape and one uses the systemd shape.

**One event per status change (plan 0.4.4, 0.7.2).** ``services_health_events`` is a
transition log, not a sample log: a report that leaves every status as it was appends nothing,
a transition appends exactly one row, and a service the host stops showing is marked ``down``
once and keeps its row so its history stays continuous. The row counts are read straight from
the table, because a transition that is invisible in the history would look identical in the
listing.

**Discovery cannot fail ingest.** ``app.services.ingest`` runs discovery inside a savepoint
and rolls back to it when it raises, so a defect costs that report's discovery and never the
accepted report itself. Two of the tests below are that design's regression guard from
opposite ends: an inventory the wire schema refuses never reaches ingest at all and the
discovered services are untouched, while a database error raised *inside* discovery is rolled
back to its savepoint, ingest still answers ``202``, and the service rows, their statuses,
their ports and their last-seen instants are exactly what they were.

**Determinism (plan 0.14.2).** Every inventory comes from the ``make_inventory`` factory and
every report from ``make_report``, so a payload is fixed rather than typed twice. The ``clock``
fixture stamps each report's host-side ``collected_at``. Nothing here waits: there is no
``asyncio.sleep``, no polling loop and no assertion on an absolute instant. A health event's
``created_at`` is stamped with the *backend receipt* moment (plan 0.4.2) — never the host's
``collected_at``, which a skewed host could move — so the two window bounds a test sends are
taken from the timestamps the API itself returned, and the one assertion about that clock is a
relation (receipt is not the host clock), not a date. The harness's ``now`` fixture does not
exist and no test here needs a scheduler tick: nothing about discovery is driven by a job, and
the 30-day retention of ``services_health_events`` is covered by
``tests/integration/test_workers_retention.py`` rather than repeated here.

**What is faked.** InfluxDB, at the module boundary the ``fake_influx`` fixture installs, and
the agent control channel, which the harness fakes for every test. Both are network peers of
the control plane rather than code under test; one test leans on ``fake_influx`` to prove that
discovery is durable before the time-series write is attempted (plan 0.3.3).

No user rules govern this folder (plan 0.12 records that none were provided).
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Host
from app.schemas.agent import AgentReport, InventoryBlock
from tests.conftest import agent_headers

pytestmark = pytest.mark.integration

#: The two services the simulated host runs (plan 0.10.1): nginx on 8080 and redis on 6379.
#: ``deploy/simhost/nginx.conf`` opens 8080 and nothing else, so the fixture inventory carries
#: the ports the composed stack really listens on rather than nginx's privileged defaults.
_NGINX_PROCESS = "nginx"
_NGINX_PORT = 8080
_REDIS_PROCESS = "redis-server"
_REDIS_PORT = 6379

#: A port no signature of the catalogue claims, so a socket on it becomes the ``generic``
#: service (plan 0.4.8).
_GENERIC_PORT = 3000

#: How many characters fits ``services.display_name`` (VARCHAR(128), plan 0.7.2). A process
#: name past that bound is a database error raised inside discovery, which is what the
#: savepoint test triggers without patching anything.
_DISPLAY_NAME_LIMIT = 128

#: The one agent-facing route every test drives discovery through.
_REPORTS_PATH = "/api/v1/agent/reports"
_SERVICES_PATH = "/api/v1/services"

ReportFactory = Callable[..., AgentReport]
InventoryFactory = Callable[..., InventoryBlock]


# --------------------------------------------------------------------------- fixtures


def _process(pid: int, name: str) -> dict[str, Any]:
    """Return one row of a report's process table."""
    return {"pid": pid, "name": name}


def _port(port: int, process: str, pid: int) -> dict[str, Any]:
    """Return one listening socket owned by the process that holds it.

    The address is ``127.0.0.1`` rather than another loopback address on purpose: discovery
    reads every non-canonical loopback listener as Docker's embedded resolver inside a
    container and leaves it out of the catalogue's attribution, so a fixture socket has to
    sit on a canonical address to be a service at all.
    """
    return {"protocol": "tcp", "address": "127.0.0.1", "port": port, "pid": pid, "process": process}


def _unit(name: str, active_state: str = "active") -> dict[str, Any]:
    """Return one row of a report's systemd unit list."""
    return {"name": name, "active_state": active_state, "sub_state": "running"}


def _sim_inventory(
    make_inventory: InventoryFactory,
    *,
    redis: bool = True,
    systemd: bool = False,
) -> InventoryBlock:
    """Return the simulated host's inventory: nginx on 8080 and optionally redis on 6379.

    ``redis=False`` is the host after redis stopped — the process and its socket are simply
    absent, which is what the agent reports when a service it was running no longer is.
    ``systemd=True`` adds the unit rows a systemd host lists beside the same process table and
    sockets, so one inventory serves both of the paths plan 0.10.1 describes.
    """
    processes = [_process(21, _NGINX_PROCESS)]
    ports = [_port(_NGINX_PORT, _NGINX_PROCESS, 21)]
    units: list[dict[str, Any]] = [_unit("nginx.service")] if systemd else []
    if redis:
        processes.append(_process(55, _REDIS_PROCESS))
        ports.append(_port(_REDIS_PORT, _REDIS_PROCESS, 55))
        if systemd:
            units.append(_unit("redis-server.service"))
    return make_inventory(
        processes=processes,
        listening_ports=ports,
        units=units,
        systemd=systemd,
    )


async def apply_report(
    client: httpx.AsyncClient,
    host: Host,
    sequence: int,
    *,
    token: str,
    make_report: ReportFactory,
    inventory: InventoryBlock | None = None,
    services: Sequence[Mapping[str, Any]] | None = None,
    collected_at: datetime | None = None,
    expected_status: int = 202,
) -> httpx.Response:
    """Post one agent report carrying ``inventory`` and ``services`` and return the response.

    Every discovery assertion in this module goes through here, so what a test reads was
    produced by the real ingest path — the real agent credential, the real report schema, the
    real sequence claim, the real savepoint around discovery and the real commit — rather than
    by a service function called directly. ``services`` is the report's ``services[]`` block:
    the agent's own opinion of what it found and the probe results beside it. ``inventory=None``
    leaves the factory's default, which is an inventory that observed nothing.
    """
    report = make_report(
        host.id,
        sequence=sequence,
        inventory=inventory,
        services=services,
        collected_at=collected_at,
    )
    response = await client.post(
        _REPORTS_PATH,
        json=report.model_dump(mode="json"),
        headers=agent_headers(host, token),
    )
    assert response.status_code == expected_status, (
        f"POST {_REPORTS_PATH} answered {response.status_code}: {response.text}"
    )
    return response


async def _listed_services(
    client: httpx.AsyncClient,
    headers: Mapping[str, str],
    params: Mapping[str, str] | None = None,
) -> list[dict[str, Any]]:
    """Read ``GET /api/v1/services`` and return its rows, asserting the answer is a list.

    The route answers a bare JSON array (``list[ServiceWithStatus]``), not an envelope, and
    an empty array is a complete answer rather than an error. ``params`` is a mapping because
    one of the filters is named ``signature`` and the window bounding has a parameter named
    ``from``, which no call signature can spell as a keyword.
    """
    response = await client.get(_SERVICES_PATH, params=params, headers=headers)
    assert response.status_code == 200, response.text
    body = response.json()
    assert isinstance(body, list), f"GET {_SERVICES_PATH} must answer a list, got {body!r}"
    return body


async def _health_events(
    client: httpx.AsyncClient,
    headers: Mapping[str, str],
    service_id: int,
    params: Mapping[str, str] | None = None,
) -> list[dict[str, Any]]:
    """Read one service's health history through the API and return its events."""
    response = await client.get(
        f"{_SERVICES_PATH}/{service_id}/health", params=params, headers=headers
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert isinstance(body, dict) and isinstance(body.get("events"), list), body
    return body["events"]


def _only(rows: Sequence[Mapping[str, Any]], signature: str) -> dict[str, Any]:
    """Return the single row whose service carries ``signature``."""
    matches = [dict(row) for row in rows if row["service"]["signature"] == signature]
    assert len(matches) == 1, f"expected exactly one {signature!r} row, got {matches!r}"
    return matches[0]


def _instant(value: str) -> datetime:
    """Parse one of the API's UTC timestamps back into an aware datetime."""
    return datetime.fromisoformat(value)


async def _service_rows_in_db(session: AsyncSession, host_id: str) -> int:
    """Count this host's ``services`` rows in PostgreSQL.

    Read with literal SQL rather than through the session's identity map, because the count
    is the evidence for the ``NULLS NOT DISTINCT`` clause: a host without systemd must have
    one row per service however many reports it sent, and only the database can say so.
    """
    result = await session.execute(
        sa.text("SELECT count(*) FROM services WHERE host_id = :id"), {"id": host_id}
    )
    return int(result.scalar_one())


async def _event_count(session: AsyncSession, service_id: int) -> int:
    """Count one service's ``services_health_events`` rows in PostgreSQL."""
    result = await session.execute(
        sa.text("SELECT count(*) FROM services_health_events WHERE service_id = :id"),
        {"id": service_id},
    )
    return int(result.scalar_one())


# --------------------------------------------------------------------- discovery and listing


async def test_a_host_without_systemd_lists_its_services_with_a_null_unit(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_inventory: InventoryFactory,
    make_report: ReportFactory,
    viewer_headers: Mapping[str, str],
) -> None:
    """Two reports from a systemd-less host list nginx and redis with ``unit: null``.

    This is the simulated host's shape (plan 0.10.1): no systemd, so discovery falls back to
    process names and listening sockets and the discovered service carries no unit name. The
    listing is read after the second report, which is what proves the second report updated
    the rows the first created rather than adding to them.
    """
    host, token = await make_host(name="sim-host-a")
    inventory = _sim_inventory(make_inventory)
    for sequence in (1, 2):
        await apply_report(
            client, host, sequence, token=token, make_report=make_report, inventory=inventory
        )

    rows = await _listed_services(client, viewer_headers, {"host_id": host.id})

    assert [row["service"]["signature"] for row in rows] == ["nginx", "redis"]
    nginx = _only(rows, "nginx")
    assert nginx["service"]["display_name"] == "nginx"
    assert nginx["service"]["unit"] is None
    assert nginx["service"]["ports"] == [_NGINX_PORT]
    assert nginx["status"] == "ok"
    assert nginx["service"]["status"] == "ok"
    assert nginx["last_check"] is not None
    redis = _only(rows, "redis")
    assert redis["service"]["display_name"] == "Redis"
    assert redis["service"]["unit"] is None
    assert redis["service"]["ports"] == [_REDIS_PORT]
    assert redis["status"] == "ok"


async def test_a_systemd_host_lists_the_unit_names_it_reported(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_inventory: InventoryFactory,
    make_report: ReportFactory,
    viewer_headers: Mapping[str, str],
) -> None:
    """The same two services carry their unit names when the host lists units.

    A systemd host reports the unit state beside the process table and the sockets, and the
    unit it lists is what the service row records — the other half of plan 0.10.1's two paths,
    and the half the local stack cannot exercise because its hosts have no systemd.
    """
    host, token = await make_host(name="sim-host-systemd")
    inventory = _sim_inventory(make_inventory, systemd=True)
    await apply_report(client, host, 1, token=token, make_report=make_report, inventory=inventory)

    rows = await _listed_services(client, viewer_headers, {"host_id": host.id})

    assert [row["service"]["signature"] for row in rows] == ["nginx", "redis"]
    assert _only(rows, "nginx")["service"]["unit"] == "nginx.service"
    assert _only(rows, "redis")["service"]["unit"] == "redis-server.service"
    assert _only(rows, "nginx")["service"]["ports"] == [_NGINX_PORT]
    assert _only(rows, "redis")["service"]["ports"] == [_REDIS_PORT]


async def test_three_identical_reports_keep_one_row_per_service(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_inventory: InventoryFactory,
    make_report: ReportFactory,
    viewer_headers: Mapping[str, str],
    db_session: AsyncSession,
) -> None:
    """``UNIQUE NULLS NOT DISTINCT (host_id, signature, unit)`` holds the row count at two.

    Three reports of one inventory on a host whose services carry ``unit IS NULL`` must leave
    exactly one row per service: PostgreSQL 17 treats two null units as equal, and discovery
    upserts through that constraint (``INSERT ... ON CONFLICT ON CONSTRAINT
    uq_services_host_signature_unit DO UPDATE``), so each report updates the row the first
    one inserted. A database without that clause — SQLite among them — would insert a second
    and a third row here, which is why this count is read straight from the table.
    ``first_seen_at`` is the row's birth certificate and is never rewritten; ``last_seen_at``
    follows the latest report.
    """
    host, token = await make_host(name="sim-host-a")
    inventory = _sim_inventory(make_inventory)
    await apply_report(client, host, 1, token=token, make_report=make_report, inventory=inventory)
    opened = await _listed_services(client, viewer_headers, {"host_id": host.id})

    for sequence in (2, 3):
        await apply_report(
            client, host, sequence, token=token, make_report=make_report, inventory=inventory
        )
    closed = await _listed_services(client, viewer_headers, {"host_id": host.id})

    assert await _service_rows_in_db(db_session, host.id) == 2
    assert [row["service"]["id"] for row in closed] == [row["service"]["id"] for row in opened]
    for before, after in zip(opened, closed, strict=True):
        assert _instant(after["service"]["first_seen_at"]) == _instant(
            before["service"]["first_seen_at"]
        )
        assert _instant(after["service"]["last_seen_at"]) > _instant(
            before["service"]["last_seen_at"]
        )


async def test_a_process_the_catalogue_does_not_know_becomes_a_generic_service(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_inventory: InventoryFactory,
    make_report: ReportFactory,
    viewer_headers: Mapping[str, str],
) -> None:
    """An unclaimed listening socket is reported as ``generic``, never dropped and never an error.

    ``node`` is not in the fixed catalogue, so the socket it holds on 3000 is claimed by no
    signature and collapses into the one ``generic`` detection a host may have (the same
    uniqueness keeps a host to a single row with ``unit IS NULL``). Its display name is the
    process that holds the socket, so an operator can still tell what is listening.
    """
    host, token = await make_host(name="sim-host-node")
    inventory = make_inventory(
        processes=[_process(91, "node")],
        listening_ports=[_port(_GENERIC_PORT, "node", 91)],
    )
    await apply_report(client, host, 1, token=token, make_report=make_report, inventory=inventory)

    rows = await _listed_services(client, viewer_headers, {"host_id": host.id})

    assert [row["service"]["signature"] for row in rows] == ["generic"]
    generic = rows[0]
    assert generic["service"]["display_name"] == "node"
    assert generic["service"]["unit"] is None
    assert generic["service"]["ports"] == [_GENERIC_PORT]
    assert generic["status"] == "ok"


async def test_a_host_with_no_recognisable_service_answers_an_empty_list(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_inventory: InventoryFactory,
    make_report: ReportFactory,
    viewer_headers: Mapping[str, str],
) -> None:
    """Plan 0.10.2's negative case: nothing discovered reads as ``[]`` at 200, not as an error.

    Two shapes of "nothing here": an inventory that observed nothing at all, and a host whose
    process table holds only names the catalogue does not know with no socket to claim. Both
    are a complete answer — the Services tab renders it as a message in words — and neither
    may arrive as the uniform error envelope.
    """
    host, token = await make_host(name="sim-host-quiet")
    await apply_report(
        client, host, 1, token=token, make_report=make_report, inventory=make_inventory()
    )
    unknown_processes = make_inventory(processes=[_process(7, "cron"), _process(8, "agetty")])
    await apply_report(
        client, host, 2, token=token, make_report=make_report, inventory=unknown_processes
    )

    response = await client.get(_SERVICES_PATH, params={"host_id": host.id}, headers=viewer_headers)

    assert response.status_code == 200
    assert response.json() == []
    assert "error" not in response.text


async def test_the_signature_filter_narrows_the_list_and_an_authenticated_role_reads_it(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_inventory: InventoryFactory,
    make_report: ReportFactory,
    viewer_headers: Mapping[str, str],
    admin_headers: Mapping[str, str],
) -> None:
    """The two filters, the roles that may read, and the 401 an unauthenticated caller gets.

    ``?signature=`` narrows to one signature of the catalogue, ``?host_id=`` to one host — and a
    host that runs nothing the catalogue recognises answers ``[]`` rather than an error. Both
    reads are ``viewer+`` (plan 0.7.3), so a viewer and an admin see the same list, while a
    request with no bearer token is refused by the real ``get_current_user`` in the uniform
    envelope.
    """
    host, token = await make_host(name="sim-host-a")
    quiet, _quiet_token = await make_host(name="sim-host-quiet")
    await apply_report(
        client,
        host,
        1,
        token=token,
        make_report=make_report,
        inventory=_sim_inventory(make_inventory),
    )

    filtered = await _listed_services(client, viewer_headers, {"signature": "nginx"})

    assert [row["service"]["signature"] for row in filtered] == ["nginx"]
    assert filtered[0]["service"]["ports"] == [_NGINX_PORT]
    assert await _listed_services(client, viewer_headers, {"host_id": quiet.id}) == []
    for headers in (viewer_headers, admin_headers):
        rows = await _listed_services(client, headers, {"host_id": host.id})
        assert [row["service"]["signature"] for row in rows] == ["nginx", "redis"]

    anonymous = await client.get(_SERVICES_PATH)
    assert anonymous.status_code == 401
    assert anonymous.json()["error"]["code"] == "unauthorized"
    anonymous_history = await client.get(f"{_SERVICES_PATH}/{filtered[0]['service']['id']}/health")
    assert anonymous_history.status_code == 401


# ---------------------------------------------------------------------------- health events


def _nginx_probe(status: str, latency_ms: int, detail: str = "") -> list[dict[str, Any]]:
    """Return the report's ``services[]`` block carrying one ``http`` check result for nginx.

    ``http`` is the name ``deploy/simhost/agent.yaml`` gives the administrator's nginx check,
    and the agent reports a probe under the name of the check that produced it. The control
    plane reads the result as the service's health evidence whichever check produced it, so the
    name only has to match the check an operator configured.
    """
    return [
        {
            "signature": _NGINX_PROCESS,
            "checks": [
                {
                    "name": "http",
                    "status": status,
                    "latency_ms": latency_ms,
                    "detail": detail,
                }
            ],
        }
    ]


async def test_health_history_lists_the_transitions_oldest_first_and_windows_them(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_inventory: InventoryFactory,
    make_report: ReportFactory,
    viewer_headers: Mapping[str, str],
) -> None:
    """``GET /services/{id}/health`` returns ascending transitions and honours its window.

    Redis is discovered healthy on the first report and gone on the second, so its history is
    ``ok`` then ``down``, oldest first, each event carrying its status, latency, detail and
    timestamp. The window is half-open — ``[from, to)`` — so a window bounded by the two
    transitions reports the earlier one alone and a window that opens at the second reports
    the later one alone. Both bounds are the timestamps the API itself returned, so no
    assertion depends on the wall clock.
    """
    host, token = await make_host(name="sim-host-a")
    await apply_report(
        client,
        host,
        1,
        token=token,
        make_report=make_report,
        inventory=_sim_inventory(make_inventory),
    )
    await apply_report(
        client,
        host,
        2,
        token=token,
        make_report=make_report,
        inventory=_sim_inventory(make_inventory, redis=False),
    )
    rows = await _listed_services(client, viewer_headers, {"host_id": host.id})
    redis_id = _only(rows, "redis")["service"]["id"]

    events = await _health_events(client, viewer_headers, redis_id)

    assert [event["status"] for event in events] == ["ok", "down"]
    assert [event["detail"] for event in events] == ["present", "process missing"]
    assert [event["latency_ms"] for event in events] == [None, None]
    created = [_instant(event["created_at"]) for event in events]
    assert created[0] < created[1]
    before_the_stop = await _health_events(
        client,
        viewer_headers,
        redis_id,
        {"from": events[0]["created_at"], "to": events[1]["created_at"]},
    )
    from_the_stop = await _health_events(
        client, viewer_headers, redis_id, {"from": events[1]["created_at"]}
    )
    assert [event["status"] for event in before_the_stop] == ["ok"]
    assert [event["status"] for event in from_the_stop] == ["down"]


async def test_a_status_change_appends_one_event_and_an_unchanged_report_appends_none(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_inventory: InventoryFactory,
    make_report: ReportFactory,
    viewer_headers: Mapping[str, str],
    db_session: AsyncSession,
) -> None:
    """Health history is a transition log: one row per change, none per report.

    Four reports: the first discovers both services ``ok``, the second repeats the same
    inventory, the third stops redis, the fourth repeats the stopped inventory. Nginx's count
    stays at one throughout; redis's grows by exactly one on the report that lost it and stays
    there on the report that confirms it is still gone. A per-report log would read four each.
    """
    host, token = await make_host(name="sim-host-a")
    running = _sim_inventory(make_inventory)
    stopped = _sim_inventory(make_inventory, redis=False)
    await apply_report(client, host, 1, token=token, make_report=make_report, inventory=running)
    rows = await _listed_services(client, viewer_headers, {"host_id": host.id})
    nginx_id = _only(rows, "nginx")["service"]["id"]
    redis_id = _only(rows, "redis")["service"]["id"]
    assert await _event_count(db_session, nginx_id) == 1
    assert await _event_count(db_session, redis_id) == 1

    await apply_report(client, host, 2, token=token, make_report=make_report, inventory=running)

    assert await _event_count(db_session, nginx_id) == 1
    assert await _event_count(db_session, redis_id) == 1

    await apply_report(client, host, 3, token=token, make_report=make_report, inventory=stopped)

    assert await _event_count(db_session, nginx_id) == 1
    assert await _event_count(db_session, redis_id) == 2

    await apply_report(client, host, 4, token=token, make_report=make_report, inventory=stopped)

    assert await _event_count(db_session, nginx_id) == 1
    assert await _event_count(db_session, redis_id) == 2


async def test_a_retried_sequence_is_acknowledged_as_a_duplicate_and_discovery_is_skipped(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_inventory: InventoryFactory,
    make_report: ReportFactory,
    viewer_headers: Mapping[str, str],
    db_session: AsyncSession,
) -> None:
    """A retry of an already-evaluated sequence is a duplicate and discovers nothing.

    The retry carries the inventory of a host that lost redis, so if discovery ran again the
    redis row would be marked ``down`` and a transition would be appended. It must not: a
    retried report skips evaluation *and* discovery (plan 0.4.2), which is what keeps a spooled
    retry from scoring the same host twice.
    """
    host, token = await make_host(name="sim-host-a")
    running = _sim_inventory(make_inventory)
    await apply_report(client, host, 1, token=token, make_report=make_report, inventory=running)
    rows = await _listed_services(client, viewer_headers, {"host_id": host.id})
    redis_id = _only(rows, "redis")["service"]["id"]
    nginx_id = _only(rows, "nginx")["service"]["id"]

    retried = await apply_report(
        client,
        host,
        1,
        token=token,
        make_report=make_report,
        inventory=_sim_inventory(make_inventory, redis=False),
    )

    assert retried.json() == {"accepted": True, "duplicate": True}
    assert await _service_rows_in_db(db_session, host.id) == 2
    assert await _event_count(db_session, redis_id) == 1
    assert await _event_count(db_session, nginx_id) == 1
    after = await _listed_services(client, viewer_headers, {"host_id": host.id})
    assert _only(after, "redis")["status"] == "ok"
    assert _only(after, "redis")["service"]["ports"] == [_REDIS_PORT]


async def test_stopping_redis_marks_it_down_appends_a_down_event_and_clears_its_ports(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_inventory: InventoryFactory,
    make_report: ReportFactory,
    viewer_headers: Mapping[str, str],
    db_session: AsyncSession,
) -> None:
    """A stopped service reads ``down``, records one ``down`` event and loses its port.

    All three are asserted together because a partial implementation could satisfy two of them:
    a service that flips to ``down`` while still listing 6379 sends an operator chasing a port
    nothing is bound to, and a status that changed without an event leaves the health history
    disagreeing with the listing. The row itself survives, so the history stays continuous.
    """
    host, token = await make_host(name="sim-host-a")
    await apply_report(
        client,
        host,
        1,
        token=token,
        make_report=make_report,
        inventory=_sim_inventory(make_inventory),
    )
    before = _only(await _listed_services(client, viewer_headers, {"host_id": host.id}), "redis")
    assert before["status"] == "ok"
    assert before["service"]["ports"] == [_REDIS_PORT]

    await apply_report(
        client,
        host,
        2,
        token=token,
        make_report=make_report,
        inventory=_sim_inventory(make_inventory, redis=False),
    )
    after = _only(await _listed_services(client, viewer_headers, {"host_id": host.id}), "redis")

    assert after["service"]["id"] == before["service"]["id"]
    assert after["status"] == "down"
    assert after["service"]["status"] == "down"
    assert after["service"]["ports"] == []
    events = await _health_events(client, viewer_headers, after["service"]["id"])
    assert [event["status"] for event in events] == ["ok", "down"]
    assert events[-1]["detail"] == "process missing"
    assert await _event_count(db_session, after["service"]["id"]) == 2


async def test_a_configured_http_check_decides_the_status_and_its_latency_is_recorded(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_inventory: InventoryFactory,
    make_report: ReportFactory,
    make_service_check: Callable[..., Any],
    viewer_headers: Mapping[str, str],
) -> None:
    """An administrator-defined check drives the status the agent's probe result reports.

    The check is a real ``service_checks`` row for nginx's ``/health`` on 8080, and the report
    carries what the agent's probe of it found: ``ok`` keeps the service ``ok`` with the
    latency recorded, a ``down`` probe makes the service ``down`` with the probe's own reason
    in the health detail, and a ``degraded`` probe makes it ``degraded``. Presence is decided
    first (the process is still there), so each status here comes from the check and the ports
    stay as the host reported them.
    """
    host, token = await make_host(name="sim-host-a")
    check = await make_service_check(
        host, kind="http", target="127.0.0.1", port=_NGINX_PORT, path="/health"
    )
    assert check.kind == "http"
    assert check.target == "127.0.0.1"
    assert check.port == _NGINX_PORT
    assert check.path == "/health"
    inventory = make_inventory(
        processes=[_process(21, _NGINX_PROCESS)],
        listening_ports=[_port(_NGINX_PORT, _NGINX_PROCESS, 21)],
    )

    await apply_report(
        client,
        host,
        1,
        token=token,
        make_report=make_report,
        inventory=inventory,
        services=_nginx_probe("ok", 4),
    )
    healthy = _only(await _listed_services(client, viewer_headers, {"host_id": host.id}), "nginx")

    assert healthy["status"] == "ok"
    assert healthy["service"]["ports"] == [_NGINX_PORT]

    await apply_report(
        client,
        host,
        2,
        token=token,
        make_report=make_report,
        inventory=inventory,
        services=_nginx_probe("down", 2000, "HTTP 502"),
    )
    failing = _only(await _listed_services(client, viewer_headers, {"host_id": host.id}), "nginx")

    assert failing["status"] == "down"
    assert failing["service"]["ports"] == [_NGINX_PORT]

    await apply_report(
        client,
        host,
        3,
        token=token,
        make_report=make_report,
        inventory=inventory,
        services=_nginx_probe("degraded", 700, "slow"),
    )
    impaired = _only(await _listed_services(client, viewer_headers, {"host_id": host.id}), "nginx")

    assert impaired["status"] == "degraded"
    events = await _health_events(client, viewer_headers, impaired["service"]["id"])
    assert [event["status"] for event in events] == ["ok", "down", "degraded"]
    assert [event["latency_ms"] for event in events] == [4, 2000, 700]
    assert [event["detail"] for event in events] == ["checks ok", "http: HTTP 502", "http: slow"]


# ------------------------------------------------------------------- failure isolation


async def test_an_inventory_that_observed_nothing_leaves_the_discovered_services_alone(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_inventory: InventoryFactory,
    make_report: ReportFactory,
    viewer_headers: Mapping[str, str],
    db_session: AsyncSession,
) -> None:
    """A report that observed nothing is not proof that everything stopped.

    A host whose collection came back empty — no units, no processes, no sockets, no probe
    results — reports that honestly, and discovery reads it as "this report could not say what
    the host runs" rather than as an empty process table. Both services stay ``ok`` with their
    ports, no event is appended, and the report is still accepted.
    """
    host, token = await make_host(name="sim-host-a")
    await apply_report(
        client,
        host,
        1,
        token=token,
        make_report=make_report,
        inventory=_sim_inventory(make_inventory),
    )
    before = await _listed_services(client, viewer_headers, {"host_id": host.id})

    await apply_report(
        client, host, 2, token=token, make_report=make_report, inventory=make_inventory()
    )
    after = await _listed_services(client, viewer_headers, {"host_id": host.id})

    assert [row["service"]["id"] for row in after] == [row["service"]["id"] for row in before]
    assert [row["status"] for row in after] == ["ok", "ok"]
    assert [row["service"]["ports"] for row in after] == [[_NGINX_PORT], [_REDIS_PORT]]
    assert await _event_count(db_session, _only(after, "nginx")["service"]["id"]) == 1
    assert await _event_count(db_session, _only(after, "redis")["service"]["id"]) == 1


async def test_a_malformed_inventory_is_refused_and_the_discovered_services_survive(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_inventory: InventoryFactory,
    make_report: ReportFactory,
    viewer_headers: Mapping[str, str],
    db_session: AsyncSession,
) -> None:
    """An inventory the wire schema refuses never reaches ingest, and nothing is lost.

    The socket claims an ``sctp`` protocol the report schema does not admit, so
    ``POST /api/v1/agent/reports`` answers ``422 validation_error`` in the uniform envelope
    before any handler runs. The discovered services, their statuses and their health history
    are exactly what the previously accepted report left.
    """
    host, token = await make_host(name="sim-host-a")
    await apply_report(
        client,
        host,
        1,
        token=token,
        make_report=make_report,
        inventory=_sim_inventory(make_inventory),
    )
    before = await _listed_services(client, viewer_headers, {"host_id": host.id})

    payload = make_report(host.id, sequence=2, inventory=make_inventory()).model_dump(mode="json")
    payload["inventory"]["listening_ports"] = [
        {"protocol": "sctp", "address": "127.0.0.1", "port": 9999, "pid": 91, "process": "node"}
    ]
    response = await client.post(_REPORTS_PATH, json=payload, headers=agent_headers(host, token))

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "validation_error"
    assert set(error) == {"code", "message", "details"}
    assert await _service_rows_in_db(db_session, host.id) == 2
    after = await _listed_services(client, viewer_headers, {"host_id": host.id})
    assert [row["service"] for row in after] == [row["service"] for row in before]
    assert [row["status"] for row in after] == [row["status"] for row in before]
    assert await _event_count(db_session, _only(after, "nginx")["service"]["id"]) == 1


async def test_a_discovery_error_is_rolled_back_to_its_savepoint_and_ingest_still_answers_202(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_inventory: InventoryFactory,
    make_report: ReportFactory,
    viewer_headers: Mapping[str, str],
    db_session: AsyncSession,
) -> None:
    """A database error inside discovery costs that report's discovery and never the report.

    The report carries a process whose name is longer than ``services.display_name`` accepts,
    so the row discovery tries to insert for the socket it holds is refused by PostgreSQL
    itself — a real failure raised inside ``apply_inventory``, with nothing patched to produce
    it. ``app.services.ingest`` runs discovery in a savepoint and rolls back to it, so the
    report is still accepted and every effect of that report's discovery is undone: the two
    rows, their statuses, their ports and even the ``last_seen_at`` the same report had already
    advanced on nginx come back exactly as the previous report left them.
    """
    host, token = await make_host(name="sim-host-a")
    await apply_report(
        client,
        host,
        1,
        token=token,
        make_report=make_report,
        inventory=_sim_inventory(make_inventory),
    )
    before = await _listed_services(client, viewer_headers, {"host_id": host.id})

    unnameable = "p" * (_DISPLAY_NAME_LIMIT + 64)
    inventory = make_inventory(
        processes=[_process(21, _NGINX_PROCESS), _process(77, unnameable)],
        listening_ports=[
            _port(_NGINX_PORT, _NGINX_PROCESS, 21),
            _port(_GENERIC_PORT, unnameable, 77),
        ],
    )
    response = await apply_report(
        client, host, 2, token=token, make_report=make_report, inventory=inventory
    )

    assert response.json() == {"accepted": True, "duplicate": False}
    assert await _service_rows_in_db(db_session, host.id) == 2
    after = await _listed_services(client, viewer_headers, {"host_id": host.id})
    assert [row["service"] for row in after] == [row["service"] for row in before]
    assert [row["status"] for row in after] == [row["status"] for row in before]
    assert await _event_count(db_session, _only(after, "nginx")["service"]["id"]) == 1
    assert await _event_count(db_session, _only(after, "redis")["service"]["id"]) == 1


# --------------------------------------------------------------- the clock and the store


async def test_a_health_event_is_stamped_with_the_receipt_moment_and_never_the_host_clock(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_inventory: InventoryFactory,
    make_report: ReportFactory,
    viewer_headers: Mapping[str, str],
    clock: Any,
) -> None:
    """A transition is dated on the fleet clock, not on the host's (plan 0.4.2).

    The host's clock is set years behind the fleet, so the report arrives carrying a
    ``collected_at`` that could not be mistaken for now. The event is stamped with the backend
    receipt moment — the same instant the service row records as its ``first_seen_at`` — which
    is what stops a skewed host from opening a false alert window or stretching one.
    """
    host, token = await make_host(name="sim-host-a")
    host_clock = datetime(2020, 1, 1, 3, 4, 5, tzinfo=UTC)
    clock.set(host_clock)
    await apply_report(
        client,
        host,
        1,
        token=token,
        make_report=make_report,
        inventory=_sim_inventory(make_inventory),
        collected_at=clock.now,
    )
    row = _only(await _listed_services(client, viewer_headers, {"host_id": host.id}), "nginx")

    events = await _health_events(client, viewer_headers, row["service"]["id"])

    assert len(events) == 1
    stamped = _instant(events[0]["created_at"])
    assert stamped == _instant(row["service"]["first_seen_at"])
    assert stamped != host_clock
    assert stamped > host_clock


async def test_a_store_outage_keeps_the_discovery_the_report_committed(
    client: httpx.AsyncClient,
    make_host: Callable[..., Any],
    make_inventory: InventoryFactory,
    make_report: ReportFactory,
    viewer_headers: Mapping[str, str],
    fake_influx: Any,
) -> None:
    """Discovery is durable before the time-series write, so a store outage cannot cost it.

    The report is committed before its samples are written (plan 0.3.3), so with the store
    refusing the batch ingest answers ``503 storage_unavailable`` — the answer that sends the
    agent back to its spool — while the services the same report discovered are already in
    PostgreSQL and readable.
    """
    host, token = await make_host(name="sim-host-a")
    fake_influx.fail()

    response = await apply_report(
        client,
        host,
        1,
        token=token,
        make_report=make_report,
        inventory=_sim_inventory(make_inventory),
        expected_status=503,
    )

    assert response.json()["error"]["code"] == "storage_unavailable"
    fake_influx.recover()
    rows = await _listed_services(client, viewer_headers, {"host_id": host.id})
    assert [row["service"]["signature"] for row in rows] == ["nginx", "redis"]
    assert [row["status"] for row in rows] == ["ok", "ok"]
    assert [row["service"]["ports"] for row in rows] == [[_NGINX_PORT], [_REDIS_PORT]]
