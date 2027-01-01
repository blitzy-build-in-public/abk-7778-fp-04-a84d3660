"""Integration tests for ``app.api.routes_uptime`` over the shared migrated harness.

Two reads of feature 9: ``GET /api/v1/uptime`` (availability intervals and their totals)
and ``GET /api/v1/incidents`` (the merged status, alert and deployment timeline). What is
asserted here is the contract a client sees over ASGI against the real tables:

* **Uptime, per host.** The intervals of a window are clipped to it, carry their recorded
  reason, and the four totals are computed from those same rows — up_seconds, down_seconds,
  total_seconds and availability_percent (``100.0`` only when total_seconds is zero).
  ``total_seconds`` is the judged host-time those figures are measured against: the
  requested window clipped per host to its ``registered_at`` and to ``now``, the rule the
  SLA report's ``total_seconds`` uses, so a host enrolled inside the window is charged only
  from its registration, time inside its share that no interval covers still counts in the
  denominator, and a host enrolled after the window closed reads ``100.0``. An interval
  still open in a window that closed in the past ends at the window's end; an unknown host
  answers an empty interval list with zero up and down seconds and no host-time
  (``total_seconds`` 0.0, ``availability_percent`` 100.0), not a failure.
* **Uptime, fleet scope.** Without ``host_id`` the read covers the whole fleet and its
  totals measure judged host-time: every host contributes the width of the window clipped
  to its ``registered_at`` and to the present instant, so a host enrolled mid-window is
  charged only for the time it existed and a fleet of one host up and one host down over
  the window reports 50 % — a time-weighted figure, never a count of intervals. Over one
  window the fleet totals equal the SLA report's fleet figures.
* **Window refusals.** An unparseable ``from``, an inverted window and a window wider than
  the 400-day retention of ``host_status_events`` are ``422 invalid_range`` in the uniform
  error envelope, never an empty answer that reads as complete availability. A window
  holding more than ``uptime.MAX_INTERVALS`` intervals is refused the same way rather than
  truncated, while a window holding exactly that many is answered in full.
* **Incidents, merged and ordered.** ``host_down`` and ``host_up`` come from the availability
  intervals (a first ``up`` interval is an enrolment, not a recovery; a recovery in the
  window of an outage that began before it is still a ``host_up``), ``alert_firing`` /
  ``alert_acknowledged`` / ``alert_resolved`` / ``alert_silenced`` (and ``alert_<type>`` for
  a transition this build does not know) from ``alert_events``, and ``deployment_failed``
  from failed deployment rows at ``finished_at`` falling back to ``started_at``. Rows come
  back oldest-first with a total tie-break, each with a server-assembled summary and the
  instance id on alert rows only.
* **Incidents, scoping and bounds.** ``?host_id=`` narrows the timeline, a blank filter is
  no filter, a value that is not a ULID is ``422 invalid_host_id`` with the fixed message
  and the rejected text absent from the body while a well-formed id matching no host
  answers ``200`` with an empty list, the window is half-open, a window wider than the
  180-day retention of its failed-deployment source is refused with
  ``details={"max_days": 180}`` while a window of exactly 180 days is answered, and the
  answer is bounded to the newest ``MAX_INCIDENTS`` rows.
* **Who may read them.** A viewer token reaches both routes; a request with no bearer token
  is ``401 unauthorized`` from the real ``get_current_user``.

The tests run on the shared harness in ``tests/conftest.py``: the schema the Alembic
migrations build, a truncated database per test, the real application with its own error
handlers and ``get_current_user``, and access tokens minted by the shared fixtures. No
InfluxDB is touched: both routes' reads are PostgreSQL-only by contract (plan 0.4.4), and
the SLA report the two report cases call directly asks its optional reconciliation figure
of the process-wide store from ``app.influx.client.get_influx``, which the shared
``fake_influx`` stands in for.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import (
    AlertEvent,
    AlertInstance,
    Deployment,
    DeploymentTarget,
    Host,
    HostStatusEvent,
)
from app.schemas.common import AppError, ErrorCode
from app.services import sla, uptime
from tests.conftest import FakeInflux

pytestmark = pytest.mark.integration

# Three canonical 26-character ULIDs, the shape `hosts.id` holds, and one that names no row.
HOST_A = "01JQ8Z6T9K4M2X5V7B1C3D5E7F"
HOST_B = "01JQ8Z6T9K4M2X5V7B1C3D5E7G"
HOST_C = "01JQ8Z6T9K4M2X5V7B1C3D5E7H"
UNKNOWN_HOST_ID = "01BX5ZZKBKACTAV9WEVGEMMVRZ"

# A fixed past window: the clock is well past it, so an open interval's clipping and the
# half-open window boundaries are exact rather than racing the wall clock.
T0 = datetime(2026, 5, 4, 10, 0, 0, tzinfo=UTC)
WINDOW_END = T0 + timedelta(minutes=10)

# The seeded hosts' enrolment instant: before the fixed window, so each host exists for the
# whole of it and the pinned totals of a full-window host hold. A test that needs a host
# enrolled inside or after the window moves its ``registered_at`` itself.
REGISTERED_AT = T0 - timedelta(days=1)


def _iso(moment: datetime) -> str:
    """Render a UTC instant as the ISO-8601 text a client sends in ``from`` or ``to``."""
    return moment.isoformat().replace("+00:00", "Z")


def _at(seconds: int) -> datetime:
    """Return the instant ``seconds`` after ``T0``."""
    return T0 + timedelta(seconds=seconds)


@dataclass
class _Database:
    """The shared session, the two seeded hosts and the rule one test works with."""

    session: AsyncSession
    rule_id: int


@pytest.fixture
def influx_store(fake_influx: FakeInflux, monkeypatch: pytest.MonkeyPatch) -> FakeInflux:
    """The shared Influx fake, reporting itself down and counting the pings it answers.

    ``app.services.sla.report`` pings the process-wide store for each host's availability
    reconciliation count and answers ``None`` for a store that reports itself down, so the
    down store keeps the report off the network deterministically.
    """
    fake_influx.healthy = False
    original_ping = fake_influx.ping
    pings = 0

    async def _ping() -> bool:
        nonlocal pings
        pings += 1
        fake_influx.pings = pings  # type: ignore[attr-defined]
        return await original_ping()

    fake_influx.pings = 0  # type: ignore[attr-defined]
    monkeypatch.setattr(fake_influx, "ping", _ping)
    return fake_influx


@pytest.fixture
async def database(
    db_session: AsyncSession,
    make_alert_rule: Callable[..., Any],
) -> _Database:
    """Seed the two hosts and the rule this module's windows are judged against.

    The hosts carry the fixed ids and the enrolment instant the pinned windows name, so
    every judged host-time is exact rather than read off the wall clock.
    """
    db_session.add_all(
        [
            Host(id=HOST_A, name="sim-host-a", status="up", registered_at=REGISTERED_AT),
            Host(id=HOST_B, name="sim-host-b", status="up", registered_at=REGISTERED_AT),
        ]
    )
    rule = await make_alert_rule(name="CPU above 90%")
    await db_session.commit()
    return _Database(session=db_session, rule_id=int(rule.id))


def _assert_error_envelope(response: httpx.Response, code: str) -> dict[str, object]:
    """Assert the uniform error envelope with ``code`` and return its ``error`` object."""
    body = response.json()
    assert set(body) == {"error"}
    error = body["error"]
    assert set(error) == {"code", "message", "details"}
    assert error["code"] == code
    return error


# --------------------------------------------------------------------------- writers


def _status(
    database: _Database,
    host_id: str,
    status: str,
    started_at: datetime,
    *,
    ended_at: datetime | None = None,
    reason: str | None = None,
) -> None:
    """Add one availability interval to the test's session."""
    database.session.add(
        HostStatusEvent(
            host_id=host_id,
            status=status,
            started_at=started_at,
            ended_at=ended_at,
            reason=reason,
        )
    )


async def _enrol(database: _Database, host_id: str, registered_at: datetime) -> None:
    """Move one seeded host's ``registered_at`` to the instant its share begins at."""
    host = await database.session.get(Host, host_id)
    assert host is not None, f"the fixture seeds host {host_id}"
    host.registered_at = registered_at


async def _alert_instance(
    database: _Database,
    *,
    host_id: str,
    rule_id: int,
    state: str = "firing",
    target: str = "",
) -> int:
    """Add one alert instance and return its id."""
    instance = AlertInstance(
        host_id=host_id,
        rule_id=rule_id,
        target=target,
        state=state,
        severity="critical",
        started_at=T0,
    )
    database.session.add(instance)
    await database.session.flush()
    return int(instance.id)


def _alert_event(
    database: _Database, instance_id: int, event_type: str, created_at: datetime
) -> None:
    """Add one alert transition to the test's session."""
    database.session.add(
        AlertEvent(instance_id=instance_id, event_type=event_type, created_at=created_at)
    )


async def _deployment(
    database: _Database,
    *,
    host_id: str,
    kind: str,
    status: str,
    started_at: datetime,
    finished_at: datetime | None,
) -> None:
    """Add a deployment target for ``host_id`` when needed plus one deployment row."""
    target = await database.session.scalar(
        sa.select(DeploymentTarget.id).where(
            DeploymentTarget.host_id == host_id,
            DeploymentTarget.service_name == "app.service",
        )
    )
    if target is None:
        target_row = DeploymentTarget(
            host_id=host_id,
            repo_path="/srv/app",
            remote="origin",
            branch="main",
            service_kind="systemd",
            service_name="app.service",
        )
        database.session.add(target_row)
        await database.session.flush()
        target = target_row.id
    database.session.add(
        Deployment(
            host_id=host_id,
            target_id=int(target),
            requested_by=None,
            kind=kind,
            from_sha=None,
            to_sha=None,
            status=status,
            started_at=started_at,
            finished_at=finished_at,
        )
    )


# --------------------------------------------------------------------------- uptime


async def test_uptime_returns_clipped_intervals_and_their_totals(
    database: _Database, client: httpx.AsyncClient, viewer_headers: dict[str, str]
) -> None:
    """One host's window carries its clipped intervals and the four interval-derived totals."""
    _status(database, HOST_A, "down", _at(60), ended_at=_at(180), reason="silence")
    _status(database, HOST_A, "up", _at(180), ended_at=WINDOW_END)
    await database.session.commit()

    response = await client.get(
        "/api/v1/uptime",
        params={"host_id": HOST_A, "from": _iso(T0), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )

    assert response.status_code == 200
    body = response.json()
    assert set(body) == {"intervals", "totals"}
    intervals = body["intervals"]
    assert [row["status"] for row in intervals] == ["down", "up"]
    assert [row["reason"] for row in intervals] == ["silence", None]
    assert [row["host_id"] for row in intervals] == [HOST_A, HOST_A]
    assert datetime.fromisoformat(intervals[0]["started_at"]) == _at(60)
    assert datetime.fromisoformat(intervals[0]["ended_at"]) == _at(180)
    assert datetime.fromisoformat(intervals[1]["started_at"]) == _at(180)
    assert datetime.fromisoformat(intervals[1]["ended_at"]) == WINDOW_END
    assert all(isinstance(row["id"], int) for row in intervals)
    assert body["totals"] == {
        "up_seconds": 420.0,
        "down_seconds": 120.0,
        "total_seconds": 600.0,
        "availability_percent": 70.0,
    }


async def test_an_open_interval_is_clipped_to_the_window_end(
    database: _Database, client: httpx.AsyncClient, viewer_headers: dict[str, str]
) -> None:
    """A window that closed in the past ends an open interval at the window's end."""
    _status(database, HOST_A, "up", _at(120), ended_at=None, reason="report")
    await database.session.commit()

    response = await client.get(
        "/api/v1/uptime",
        params={"host_id": HOST_A, "from": _iso(T0), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )

    assert response.status_code == 200
    body = response.json()
    assert len(body["intervals"]) == 1
    assert datetime.fromisoformat(body["intervals"][0]["ended_at"]) == WINDOW_END
    assert body["totals"] == {
        "up_seconds": 480.0,
        "down_seconds": 0.0,
        "total_seconds": 600.0,
        "availability_percent": 80.0,
    }


async def test_an_open_interval_stays_open_in_a_window_that_reaches_now(
    database: _Database,
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:
    """A window with no ``to`` reaches the present, so a still-open interval carries no end.

    ``docs/api.md`` publishes ``ended_at`` as ``null`` while the interval is open, and the
    only window that closes one is a window whose end lies in the past. ``from`` alone
    resolves the window end to the request's own instant, so the interval read has to be
    handed that same instant: a second, later clock reading would put the window end
    microseconds before the reference and answer the open row with a fabricated end.
    """
    started = datetime.now(tz=UTC) - timedelta(minutes=5)
    _status(database, HOST_A, "down", started, ended_at=None, reason="silence")
    await database.session.commit()

    response = await client.get(
        "/api/v1/uptime",
        params={"host_id": HOST_A, "from": "-1h"},
        headers=viewer_headers,
    )

    assert response.status_code == 200
    body = response.json()
    assert len(body["intervals"]) == 1
    interval = body["intervals"][0]
    assert interval["status"] == "down"
    assert interval["reason"] == "silence"
    assert interval["ended_at"] is None, (
        f"an interval that is still open answered ended_at={interval['ended_at']!r}; the "
        "window reaches the present, so nothing has closed it"
    )
    assert body["totals"]["down_seconds"] > 0.0


async def test_fleet_scope_totals_measure_host_time(
    database: _Database, client: httpx.AsyncClient, viewer_headers: dict[str, str]
) -> None:
    """Without ``host_id`` the read covers the fleet and its totals are time-weighted."""
    _status(database, HOST_A, "up", T0, ended_at=WINDOW_END, reason="report")
    _status(database, HOST_B, "down", T0, ended_at=WINDOW_END, reason="silence")
    await database.session.commit()

    fleet = await client.get(
        "/api/v1/uptime",
        params={"from": _iso(T0), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )

    assert fleet.status_code == 200
    body = fleet.json()
    assert [(row["host_id"], row["status"]) for row in body["intervals"]] == [
        (HOST_A, "up"),
        (HOST_B, "down"),
    ]
    assert body["totals"] == {
        "up_seconds": 600.0,
        "down_seconds": 600.0,
        "total_seconds": 1200.0,
        "availability_percent": 50.0,
    }

    blank = await client.get(
        "/api/v1/uptime",
        params={"host_id": "  ", "from": _iso(T0), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )
    assert blank.status_code == 200
    assert blank.json() == body

    one_host = await client.get(
        "/api/v1/uptime",
        params={"host_id": HOST_A, "from": _iso(T0), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )
    assert one_host.status_code == 200
    assert one_host.json()["totals"] == {
        "up_seconds": 600.0,
        "down_seconds": 0.0,
        "total_seconds": 600.0,
        "availability_percent": 100.0,
    }


async def test_a_host_enrolled_inside_the_window_is_charged_only_from_its_registration(
    database: _Database,
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:
    """A host enrolled mid-window has a share from its ``registered_at`` to the window end."""
    await _enrol(database, HOST_A, _at(120))
    _status(database, HOST_A, "up", _at(120), ended_at=WINDOW_END, reason="report")
    await database.session.commit()

    response = await client.get(
        "/api/v1/uptime",
        params={"host_id": HOST_A, "from": _iso(T0), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )

    assert response.status_code == 200
    assert response.json()["totals"] == {
        "up_seconds": 480.0,
        "down_seconds": 0.0,
        "total_seconds": 480.0,
        "availability_percent": 100.0,
    }


async def test_a_fleet_read_sums_each_hosts_clipped_width(
    database: _Database, client: httpx.AsyncClient, viewer_headers: dict[str, str]
) -> None:
    """A fleet read adds every host's clipped share, not the nominal width times the fleet."""
    await _enrol(database, HOST_B, _at(300))
    _status(database, HOST_A, "up", T0, ended_at=WINDOW_END, reason="report")
    _status(database, HOST_B, "up", _at(300), ended_at=_at(420), reason="report")
    _status(database, HOST_B, "down", _at(420), ended_at=WINDOW_END, reason="silence")
    await database.session.commit()

    response = await client.get(
        "/api/v1/uptime",
        params={"from": _iso(T0), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )

    assert response.status_code == 200
    assert response.json()["totals"] == {
        "up_seconds": 720.0,
        "down_seconds": 180.0,
        "total_seconds": 900.0,
        "availability_percent": 80.0,
    }


async def test_a_host_registered_after_the_window_closed_has_no_share(
    database: _Database,
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:
    """A host enrolled after the window closed contributes 0.0 and reads 100 %."""
    await _enrol(database, HOST_A, WINDOW_END + timedelta(days=30))
    _status(database, HOST_B, "up", T0, ended_at=WINDOW_END, reason="report")
    await database.session.commit()

    single = await client.get(
        "/api/v1/uptime",
        params={"host_id": HOST_A, "from": _iso(T0), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )

    assert single.status_code == 200
    assert single.json() == {
        "intervals": [],
        "totals": {
            "up_seconds": 0.0,
            "down_seconds": 0.0,
            "total_seconds": 0.0,
            "availability_percent": 100.0,
        },
    }

    fleet = await client.get(
        "/api/v1/uptime",
        params={"from": _iso(T0), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )

    assert fleet.status_code == 200
    assert fleet.json()["totals"] == {
        "up_seconds": 600.0,
        "down_seconds": 0.0,
        "total_seconds": 600.0,
        "availability_percent": 100.0,
    }


async def test_uncovered_time_inside_a_hosts_share_counts_in_the_denominator(
    database: _Database,
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:
    """Time inside a host's share that no interval covers is neither up nor down but counts."""
    _status(database, HOST_A, "up", _at(300), ended_at=WINDOW_END, reason="report")
    await database.session.commit()

    response = await client.get(
        "/api/v1/uptime",
        params={"host_id": HOST_A, "from": _iso(T0), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )

    assert response.status_code == 200
    assert response.json()["totals"] == {
        "up_seconds": 300.0,
        "down_seconds": 0.0,
        "total_seconds": 600.0,
        "availability_percent": 50.0,
    }


async def test_a_window_reaching_into_the_future_is_clipped_to_now(
    database: _Database,
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:
    """A host's share ends no later than ``now``, so a future window end charges no extra.

    The window is an hour back to a day ahead: the nominal width is 25 hours, while a host
    enrolled before the hour began is judged over the hour alone. No interval covers it, so
    the uncovered share is the whole denominator and availability reads 0 %.
    """
    before = datetime.now(tz=UTC)
    future_end = before + timedelta(days=1)

    response = await client.get(
        "/api/v1/uptime",
        params={"host_id": HOST_A, "from": "-1h", "to": _iso(future_end)},
        headers=viewer_headers,
    )
    after = datetime.now(tz=UTC)

    assert response.status_code == 200
    totals = response.json()["totals"]
    assert totals["up_seconds"] == 0.0
    assert totals["down_seconds"] == 0.0
    assert totals["total_seconds"] >= 3600.0
    assert totals["total_seconds"] <= 3600.0 + (after - before).total_seconds()
    assert totals["total_seconds"] < (future_end - before).total_seconds() - 3600.0
    assert totals["availability_percent"] == 0.0


async def test_an_unknown_host_answers_an_empty_window(
    database: _Database, client: httpx.AsyncClient, viewer_headers: dict[str, str]
) -> None:
    """A host id nothing matches answers 200 with no interval and no judged width.

    There is no ``registered_at`` to clip a share to, so the host contributes no host-time
    at all: ``total_seconds`` is ``0.0`` and availability reads ``100.0`` — the "nothing to
    judge" reading the SLA report gives a host judged over no time.
    """

    response = await client.get(
        "/api/v1/uptime",
        params={"host_id": UNKNOWN_HOST_ID, "from": _iso(T0), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )

    assert response.status_code == 200
    assert response.json() == {
        "intervals": [],
        "totals": {
            "up_seconds": 0.0,
            "down_seconds": 0.0,
            "total_seconds": 0.0,
            "availability_percent": 100.0,
        },
    }


UPTIME_REGISTRATION_CASES = [
    pytest.param(REGISTERED_AT, 600.0, 510.0, 90.0, 85.0, id="enrolled-before-window"),
    pytest.param(_at(240), 360.0, 270.0, 90.0, 75.0, id="enrolled-mid-window"),
    pytest.param(_at(300), 300.0, 210.0, 90.0, 70.0, id="enrolled-during-downtime"),
    pytest.param(WINDOW_END, 0.0, 0.0, 0.0, 100.0, id="enrolled-at-window-end"),
    pytest.param(
        WINDOW_END + timedelta(minutes=5),
        0.0,
        0.0,
        0.0,
        100.0,
        id="enrolled-after-window",
    ),
]


@pytest.mark.parametrize(
    ("registered_at", "expected_total", "expected_up", "expected_down", "expected_percent"),
    UPTIME_REGISTRATION_CASES,
)
async def test_a_host_is_judged_from_its_registered_at(
    database: _Database,
    registered_at: datetime,
    expected_total: float,
    expected_up: float,
    expected_down: float,
    expected_percent: float,
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:
    """A host's judged window starts at its ``registered_at``, clipping both totals and rows."""
    await database.session.execute(
        sa.update(Host).where(Host.id == HOST_A).values(registered_at=registered_at)
    )
    _status(database, HOST_A, "up", T0, ended_at=_at(300), reason="report")
    _status(database, HOST_A, "down", _at(300), ended_at=_at(390), reason="silence")
    _status(database, HOST_A, "up", _at(390), ended_at=WINDOW_END, reason="report")
    await database.session.commit()

    response = await client.get(
        "/api/v1/uptime",
        params={"host_id": HOST_A, "from": _iso(T0), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )

    assert response.status_code == 200
    assert response.json()["totals"] == {
        "up_seconds": expected_up,
        "down_seconds": expected_down,
        "total_seconds": expected_total,
        "availability_percent": expected_percent,
    }


async def test_fleet_totals_sum_each_hosts_clipped_width(
    database: _Database, client: httpx.AsyncClient, viewer_headers: dict[str, str]
) -> None:
    """A fleet read sums each host's clipped width and never counts an open interval past it."""
    database.session.add(
        Host(
            id=HOST_C,
            name="sim-host-c",
            status="up",
            registered_at=WINDOW_END + timedelta(minutes=5),
        )
    )
    await database.session.execute(
        sa.update(Host).where(Host.id == HOST_B).values(registered_at=_at(300))
    )
    _status(database, HOST_A, "up", T0, ended_at=WINDOW_END, reason="report")
    _status(database, HOST_B, "up", T0, ended_at=None, reason="report")
    await database.session.commit()

    response = await client.get(
        "/api/v1/uptime",
        params={"from": _iso(T0), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )

    assert response.status_code == 200
    body = response.json()
    assert [row["host_id"] for row in body["intervals"]] == [HOST_A, HOST_B]
    # HOST_A is judged over the full 600 s; HOST_B is judged over the 300 s after its
    # registration and its open interval is cut at that judged end too, so availability is
    # 100 %, never over 100 %; HOST_C registered after the window and contributes nothing.
    assert body["totals"] == {
        "up_seconds": 900.0,
        "down_seconds": 0.0,
        "total_seconds": 900.0,
        "availability_percent": 100.0,
    }
    assert body["totals"]["availability_percent"] <= 100.0


async def test_a_window_reaching_into_the_future_is_cut_at_the_present_instant(
    database: _Database,
) -> None:
    """The judged window and an open interval both end at now, so the total undercuts the window."""
    reference = _at(300)
    _status(database, HOST_A, "up", _at(60), ended_at=None, reason="report")
    await database.session.commit()

    figures = await uptime.totals(database.session, HOST_A, T0, WINDOW_END, now=reference)

    assert figures == {
        "up_seconds": 240.0,
        "down_seconds": 0.0,
        "total_seconds": 300.0,
        "availability_percent": 80.0,
    }
    assert figures["total_seconds"] < (WINDOW_END - T0).total_seconds()
    assert figures["availability_percent"] <= 100.0


async def test_fleet_totals_agree_with_the_sla_report_over_one_window(
    database: _Database,
    influx_store: FakeInflux,
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:
    """Over one window the fleet totals equal ``sla.report``'s fleet figures key for key."""
    await database.session.execute(
        sa.update(Host).where(Host.id == HOST_B).values(registered_at=_at(240))
    )
    _status(database, HOST_A, "up", T0, ended_at=WINDOW_END, reason="report")
    _status(database, HOST_B, "up", T0, ended_at=_at(300), reason="report")
    _status(database, HOST_B, "down", _at(300), ended_at=WINDOW_END, reason="silence")
    await database.session.commit()

    response = await client.get(
        "/api/v1/uptime",
        params={"from": _iso(T0), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )
    report = await sla.report(database.session, start=T0, stop=WINDOW_END, now=WINDOW_END)

    assert response.status_code == 200
    totals = response.json()["totals"]
    # HOST_A is up for its full 600 s; HOST_B registered at _at(240), is judged over 360 s
    # and is up for the first 60 s of that judged window: 660 of 960 s available.
    assert totals["total_seconds"] == report.fleet.total_seconds == 960.0
    assert totals["up_seconds"] == report.fleet.available_seconds == 660.0
    assert totals["availability_percent"] == report.fleet.availability_percent == 68.75
    assert report.fleet.host_count == 2
    assert influx_store.pings == 1


UPTIME_BAD_WINDOWS = [
    pytest.param({"from": "yesterday"}, id="unparseable-from"),
    pytest.param({"from": "-500d"}, id="look-back-beyond-retention"),
    pytest.param(
        {"from": _iso(WINDOW_END), "to": _iso(T0)},
        id="inverted",
    ),
    pytest.param(
        {"from": _iso(T0 - timedelta(days=401)), "to": _iso(T0)},
        id="absolute-window-beyond-retention",
    ),
]


@pytest.mark.parametrize("window", UPTIME_BAD_WINDOWS)
async def test_an_unusable_uptime_window_is_refused(
    database: _Database,
    window: dict[str, str],
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:
    """An unparseable, inverted or over-wide window is 422 invalid_range, never empty data."""

    response = await client.get(
        "/api/v1/uptime",
        params={"host_id": HOST_A, **window},
        headers=viewer_headers,
    )

    assert response.status_code == 422
    _assert_error_envelope(response, "invalid_range")


async def test_uptime_accepts_a_relative_window_of_the_retention_width(
    database: _Database,
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:
    """A relative look-back inside the 400-day retention is answered, not refused."""

    response = await client.get(
        "/api/v1/uptime",
        params={"from": "-1h"},
        headers=viewer_headers,
    )

    assert response.status_code == 200
    body = response.json()
    assert set(body["totals"]) == {
        "up_seconds",
        "down_seconds",
        "total_seconds",
        "availability_percent",
    }
    assert body["totals"]["total_seconds"] > 0.0


UPTIME_INTERVAL_CEILING = [
    pytest.param(2, 200, id="at-the-ceiling"),
    pytest.param(3, 422, id="over-the-ceiling"),
]


@pytest.mark.parametrize(("interval_count", "expected_status"), UPTIME_INTERVAL_CEILING)
async def test_the_uptime_answer_is_bounded_to_max_intervals(
    database: _Database,
    monkeypatch: pytest.MonkeyPatch,
    interval_count: int,
    expected_status: int,
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:
    """Exactly ``uptime.MAX_INTERVALS`` intervals is answered; one more is refused, not cut."""
    ceiling = 2
    for index in range(interval_count):
        start = _at(index * 60)
        _status(database, HOST_A, "up", start, ended_at=start + timedelta(seconds=30))
    await database.session.commit()
    monkeypatch.setattr(uptime, "MAX_INTERVALS", ceiling)

    response = await client.get(
        "/api/v1/uptime",
        params={"host_id": HOST_A, "from": _iso(T0), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )

    assert response.status_code == expected_status
    if expected_status == 200:
        body = response.json()
        assert len(body["intervals"]) == ceiling
        assert body["totals"]["up_seconds"] == float(ceiling * 30)
        return

    error = _assert_error_envelope(response, "invalid_range")
    assert error["details"] == {"max_intervals": ceiling}
    assert error["message"] == (
        "the requested window holds more availability intervals than one response "
        "carries; narrow the window or select a host"
    )


# --------------------------------------------------------------------------- incidents


async def test_incidents_merge_status_alerts_and_failed_deployments(
    database: _Database,
    make_alert_rule: Callable[..., Any],
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:
    """The timeline merges all three sources chronologically with deterministic tie-breaks."""
    # Host A: an enrolment up interval (not a recovery), an outage, then a recovery.
    _status(database, HOST_A, "up", _at(0), ended_at=_at(60), reason="report")
    _status(database, HOST_A, "down", _at(60), ended_at=_at(180), reason="silence")
    _status(database, HOST_A, "up", _at(180), ended_at=WINDOW_END, reason="report")

    cpu_instance = await _alert_instance(database, host_id=HOST_A, rule_id=database.rule_id)
    _alert_event(database, cpu_instance, "firing", _at(90))
    _alert_event(database, cpu_instance, "silenced", _at(120))
    _alert_event(database, cpu_instance, "acknowledged", _at(240))
    _alert_event(database, cpu_instance, "resolved", _at(300))
    _alert_event(database, cpu_instance, "suppressed", _at(330))

    disk_rule = await make_alert_rule(
        name="Disk above 85%",
        metric="disk.used_percent",
        threshold=85.0,
        target="/var",
        severity="warning",
    )
    disk_instance = await _alert_instance(
        database, host_id=HOST_B, rule_id=int(disk_rule.id), target="/var"
    )
    _alert_event(database, disk_instance, "firing", _at(150))

    await _deployment(
        database,
        host_id=HOST_B,
        kind="deploy",
        status="failed",
        started_at=_at(30),
        finished_at=_at(150),
    )
    await _deployment(
        database,
        host_id=HOST_B,
        kind="rollback",
        status="failed",
        started_at=_at(270),
        finished_at=None,
    )
    await _deployment(
        database,
        host_id=HOST_B,
        kind="deploy",
        status="succeeded",
        started_at=_at(40),
        finished_at=_at(50),
    )
    await _deployment(
        database,
        host_id=HOST_B,
        kind="deploy",
        status="failed",
        started_at=_at(-300),
        finished_at=_at(-200),
    )
    await _deployment(
        database,
        host_id=HOST_B,
        kind="deploy",
        status="failed",
        started_at=_at(500),
        finished_at=_at(700),
    )
    await database.session.commit()

    response = await client.get(
        "/api/v1/incidents",
        params={"from": _iso(T0), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )

    assert response.status_code == 200
    rows = response.json()
    assert [(datetime.fromisoformat(row["at"]), row["kind"]) for row in rows] == [
        (_at(60), "host_down"),
        (_at(90), "alert_firing"),
        (_at(120), "alert_silenced"),
        (_at(150), "alert_firing"),
        (_at(150), "deployment_failed"),
        (_at(180), "host_up"),
        (_at(240), "alert_acknowledged"),
        (_at(270), "deployment_failed"),
        (_at(300), "alert_resolved"),
        (_at(330), "alert_suppressed"),
    ]
    assert [row["host_id"] for row in rows] == [
        HOST_A,
        HOST_A,
        HOST_A,
        HOST_B,
        HOST_B,
        HOST_A,
        HOST_A,
        HOST_B,
        HOST_A,
        HOST_A,
    ]
    assert [row["host"] for row in rows] == [
        "sim-host-a",
        "sim-host-a",
        "sim-host-a",
        "sim-host-b",
        "sim-host-b",
        "sim-host-a",
        "sim-host-a",
        "sim-host-b",
        "sim-host-a",
        "sim-host-a",
    ]
    assert all(row["host_name"] == row["host"] for row in rows)
    assert [row["alert_id"] for row in rows] == [
        None,
        cpu_instance,
        cpu_instance,
        disk_instance,
        None,
        None,
        cpu_instance,
        None,
        cpu_instance,
        cpu_instance,
    ]
    # The timeline is app.services.sla.timeline's projection, shared with the SLA report:
    # one sentence per row naming the host, the rule and its target where the rule has one,
    # and the target's service for a failed deployment.
    assert [row["summary"] for row in rows] == [
        "sim-host-a went down (stopped reporting)",
        "CPU above 90% fired on sim-host-a",
        "CPU above 90% silenced on sim-host-a",
        "Disk above 85% fired on sim-host-b (/var)",
        "Deployment of app.service failed on sim-host-b",
        "sim-host-a came back up",
        "CPU above 90% acknowledged on sim-host-a",
        "Rollback of app.service failed on sim-host-b",
        "CPU above 90% resolved on sim-host-a",
        "CPU above 90% suppressed on sim-host-a",
    ]


async def test_a_recovery_of_an_outage_that_began_before_the_window_is_a_host_up(
    database: _Database,
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:
    """The recovery is inside the window even though the outage started before it."""
    _status(database, HOST_A, "down", _at(-300), ended_at=_at(60), reason="silence")
    _status(database, HOST_A, "up", _at(60), ended_at=None, reason="report")
    await database.session.commit()

    response = await client.get(
        "/api/v1/incidents",
        params={"from": _iso(T0), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )

    assert response.status_code == 200
    rows = response.json()
    assert [(datetime.fromisoformat(row["at"]), row["kind"]) for row in rows] == [
        (_at(60), "host_up"),
    ]
    assert rows[0]["summary"] == "sim-host-a came back up"
    assert rows[0]["alert_id"] is None


async def test_the_timeline_filters_by_host_and_a_blank_filter_reads_the_fleet(
    database: _Database,
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:
    """``?host_id=`` narrows the timeline; an empty value is no filter and an unknown id empty."""
    _status(database, HOST_A, "down", _at(60), ended_at=_at(180), reason="agent_disconnected")
    instance = await _alert_instance(database, host_id=HOST_B, rule_id=database.rule_id)
    _alert_event(database, instance, "firing", _at(90))
    await _deployment(
        database,
        host_id=HOST_B,
        kind="deploy",
        status="failed",
        started_at=_at(100),
        finished_at=_at(120),
    )
    await database.session.commit()
    window = {"from": _iso(T0), "to": _iso(WINDOW_END)}

    host_a = await client.get(
        "/api/v1/incidents", params={"host_id": HOST_A, **window}, headers=viewer_headers
    )
    assert host_a.status_code == 200
    assert [row["kind"] for row in host_a.json()] == ["host_down"]
    assert host_a.json()[0]["summary"] == "sim-host-a went down (agent disconnected)"

    host_b = await client.get(
        "/api/v1/incidents", params={"host_id": HOST_B, **window}, headers=viewer_headers
    )
    assert host_b.status_code == 200
    assert [row["kind"] for row in host_b.json()] == ["alert_firing", "deployment_failed"]

    fleet = await client.get(
        "/api/v1/incidents", params={"host_id": "   ", **window}, headers=viewer_headers
    )
    assert fleet.status_code == 200
    assert [row["kind"] for row in fleet.json()] == [
        "host_down",
        "alert_firing",
        "deployment_failed",
    ]

    unknown = await client.get(
        "/api/v1/incidents",
        params={"host_id": UNKNOWN_HOST_ID, **window},
        headers=viewer_headers,
    )
    assert unknown.status_code == 200
    assert unknown.json() == []


async def test_a_non_ulid_host_filter_is_refused_without_echoing_it(
    database: _Database,
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:
    """``?host_id=`` that is not a ULID is 422 invalid_host_id and never echoes the text.

    The timeline validates its host selection through the same gate the SLA report's
    ``host_ids`` selection passes, so a malformed filter is the report's refusal: status
    422, the fixed message, and the rejected text absent from the response body. A blank
    filter stays no filter and a well-formed unknown id still answers an empty timeline,
    which the scoping test beside this one asserts.
    """

    response = await client.get(
        "/api/v1/incidents",
        params={"host_id": "not-a-ulid", "from": _iso(T0), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )

    assert response.status_code == 422
    error = _assert_error_envelope(response, "invalid_host_id")
    assert error["message"] == "host_ids must be 26-character uppercase ULIDs"
    assert "not-a-ulid" not in response.text


async def test_the_timeline_window_is_half_open(
    database: _Database, client: httpx.AsyncClient, viewer_headers: dict[str, str]
) -> None:
    """An event exactly at ``from`` is included; an event exactly at ``to`` is excluded."""
    _status(database, HOST_A, "up", _at(0), ended_at=_at(60), reason="report")
    _status(database, HOST_A, "down", _at(60), ended_at=_at(120), reason="auth_failed")
    instance = await _alert_instance(database, host_id=HOST_B, rule_id=database.rule_id)
    _alert_event(database, instance, "firing", _at(0))
    await database.session.commit()

    up_to_boundary = await client.get(
        "/api/v1/incidents",
        params={"from": _iso(_at(0)), "to": _iso(_at(60))},
        headers=viewer_headers,
    )
    assert up_to_boundary.status_code == 200
    assert [(row["kind"], datetime.fromisoformat(row["at"])) for row in up_to_boundary.json()] == [
        ("alert_firing", _at(0)),
    ]

    after_boundary = await client.get(
        "/api/v1/incidents",
        params={"from": _iso(_at(1)), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )
    assert after_boundary.status_code == 200
    rows = after_boundary.json()
    assert [(row["kind"], datetime.fromisoformat(row["at"])) for row in rows] == [
        ("host_down", _at(60)),
    ]
    assert rows[0]["summary"] == "sim-host-a went down (authentication failed)"


INCIDENT_BAD_WINDOWS = [
    pytest.param({"from": "yesterday"}, id="unparseable-from"),
    pytest.param(
        {"from": _iso(WINDOW_END), "to": _iso(T0)},
        id="inverted",
    ),
    pytest.param(
        {"from": _iso(T0 - timedelta(days=181)), "to": _iso(T0)},
        id="window-beyond-deployment-retention",
    ),
    pytest.param(
        {"from": _iso(T0 - timedelta(days=401)), "to": _iso(T0)},
        id="window-beyond-retention",
    ),
]


@pytest.mark.parametrize("window", INCIDENT_BAD_WINDOWS)
async def test_an_unusable_incident_window_is_refused(
    database: _Database,
    window: dict[str, str],
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:
    """An unparseable, inverted or over-wide window is 422 invalid_range."""

    response = await client.get("/api/v1/incidents", params=window, headers=viewer_headers)

    assert response.status_code == 422
    _assert_error_envelope(response, "invalid_range")


INCIDENT_OVER_CEILING_SPANS = [
    pytest.param(timedelta(days=181), id="past-the-failed-deployment-retention"),
    pytest.param(timedelta(days=400), id="at-the-interval-retention"),
]


@pytest.mark.parametrize("span", INCIDENT_OVER_CEILING_SPANS)
async def test_a_timeline_window_wider_than_the_failed_deployment_retention_is_refused(
    database: _Database,
    span: timedelta,
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:
    """A 181-400-day window is 422 invalid_range with the 180-day ceiling, never partial rows."""

    response = await client.get(
        "/api/v1/incidents",
        params={"from": _iso(T0 - span), "to": _iso(T0)},
        headers=viewer_headers,
    )

    assert response.status_code == 422
    error = _assert_error_envelope(response, "invalid_range")
    assert error["details"] == {"max_days": 180}
    assert "180-day retention of the incident timeline" in error["message"]


async def test_a_timeline_window_of_exactly_the_ceiling_is_accepted(
    database: _Database, client: httpx.AsyncClient, viewer_headers: dict[str, str]
) -> None:
    """A window of exactly 180 days is inside the contract and answered, not refused."""

    response = await client.get(
        "/api/v1/incidents",
        params={"from": _iso(T0 - timedelta(days=180)), "to": _iso(T0)},
        headers=viewer_headers,
    )

    assert response.status_code == 200
    assert response.json() == []


async def test_the_timeline_ceiling_is_enforced_in_the_service_and_leaves_the_report_uncapped(
    database: _Database,
    influx_store: FakeInflux,
) -> None:
    """``sla.timeline`` and ``sla.incidents`` refuse > 180 days; ``sla.report`` keeps 400 days.

    ``deployment_failed`` is one of the timeline's three sources and ``deployments`` is
    retained 180 days (plan 0.4.4), so a wider timeline window could only be answered with
    a timeline silently missing its failed deployments. The SLA report is not capped with
    it: its availability and incident figures come from the 400-day tables, and only its
    ``incidents`` array is the timeline of the window's newest 180 days. The reconciliation
    count it reads beside those figures comes from the faked store, so the report is
    answered with no InfluxDB reached.
    """
    for entry in (sla.timeline, sla.incidents):
        with pytest.raises(AppError) as service:
            await entry(database.session, start=T0 - timedelta(days=181), stop=T0, now=T0)
        assert service.value.code is ErrorCode.invalid_range
        assert service.value.details == {"max_days": 180}

        assert await entry(database.session, start=T0 - timedelta(days=180), stop=T0, now=T0) == []

    # The report's figures keep the 400-day window while its timeline is the same builder
    # over the window's newest 180 days.
    report = await sla.report(database.session, start=T0 - timedelta(days=181), stop=T0, now=T0)
    assert report.window.from_ == T0 - timedelta(days=181)
    assert report.window.to == T0
    assert len(report.per_host) == 2
    assert report.incidents == []
    assert influx_store.pings == 1
    assert all(host.reconciled_sample_count is None for host in report.per_host)


async def test_the_timeline_is_bounded_to_its_newest_rows(
    database: _Database,
    monkeypatch: pytest.MonkeyPatch,
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
) -> None:
    """At most ``sla.MAX_INCIDENTS`` rows come back: the newest of the window, oldest first."""
    instance = await _alert_instance(database, host_id=HOST_A, rule_id=database.rule_id)
    for second in (10, 20, 30, 40, 50):
        _alert_event(database, instance, "firing", _at(second))
    await database.session.commit()
    monkeypatch.setattr(sla, "MAX_INCIDENTS", 3)

    response = await client.get(
        "/api/v1/incidents",
        params={"from": _iso(T0), "to": _iso(WINDOW_END)},
        headers=viewer_headers,
    )

    assert response.status_code == 200
    rows = response.json()
    assert [datetime.fromisoformat(row["at"]) for row in rows] == [_at(30), _at(40), _at(50)]
    assert all(row["kind"] == "alert_firing" for row in rows)


# --------------------------------------------------------------------------- auth


@pytest.mark.parametrize("path", ["/api/v1/uptime", "/api/v1/incidents"])
async def test_both_reads_require_a_bearer_token(
    database: _Database, path: str, client: httpx.AsyncClient, viewer_headers: dict[str, str]
) -> None:
    """No bearer token is 401 unauthorized in the uniform envelope; a viewer token is 200."""

    anonymous = await client.get(path)
    assert anonymous.status_code == 401
    _assert_error_envelope(anonymous, "unauthorized")

    forged = await client.get(path, headers={"Authorization": "Bearer not-a-jwt"})
    assert forged.status_code == 401
    _assert_error_envelope(forged, "unauthorized")

    viewer = await client.get(path, headers=viewer_headers)
    assert viewer.status_code == 200
