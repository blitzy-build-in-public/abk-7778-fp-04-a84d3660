"""Integration tests for liveness, availability intervals, the SLA figure and the timeline.

Contractual uptime is interval-derived and nothing else. ``host_status_events`` in PostgreSQL
is the record the SLA report is served from (plan 0.4.4, 0.4.6), while the InfluxDB
``count()`` of cpu samples is a **reconciliation figure** shown beside it and never
substituted for it. That distinction is the single most important thing this module
protects: an availability percentage must survive a store that answers a contradictory
count, and it must survive the store being down.

What is proved here, over HTTP through the real routers and against a real PostgreSQL
(plan 0.4.6, 0.7.3, 0.7.4, 0.10.2 row 9):

* **Liveness thresholds.** Past 1.5 report intervals a host is ``degraded``:
  ``hosts.status`` is written and nothing else — no ``host_status_events`` row and no alert,
  because ``degraded`` must never enter the availability arithmetic. At 3 intervals it is
  ``down``: one open ``down`` interval at the backdated threshold instant and one synthetic
  ``host_down`` alert. A repeated sweep at the same instant changes nothing.
* **Recovery and reconciliation.** An accepted report closes the ``down`` interval exactly
  once and opens the ``up`` interval it recovers into; a duplicate report and a later sweep
  cannot reopen or duplicate it. A second silence opens a second, distinct interval, so the
  history is a sequence rather than one row reused. The restart reconciler closes an
  orphaned open interval and aligns an open interval with ``hosts.status``, opening no extra
  interval, and is idempotent.
* **``GET /api/v1/uptime``.** ``{intervals, totals}`` for a window: intervals clipped to it,
  a still-open interval reported ongoing at the present and clipped to a window that closed
  in the past, totals computed from those clipped rows (``up_seconds``/``down_seconds``/
  ``total_seconds``/``availability_percent``), a window with no rows answered 200, and a
  zero-width, inverted or over-400-day window refused ``invalid_range``.
* **``GET /api/v1/reports/sla``.** ``available_seconds``, ``total_seconds`` clipped to each
  host's ``registered_at``, ``downtime_seconds``, ``availability_percent``,
  ``incident_count`` from the overlapping fired ``alert_instances``,
  ``incident_downtime_seconds`` beside it, ``mtta_seconds``/``mttr_seconds`` positive or
  ``null`` (never a fabricated zero), the time-weighted fleet roll-up with
  ``hosts_below_target`` for the requested target, and ``reconciled_sample_count`` as its
  **own** nullable field.
* **``GET /api/v1/incidents``.** Host status boundaries and alert transitions merged into
  one non-decreasing chronological list carrying ``at``, ``kind``, the host, a server
  assembled ``summary`` and an ``alert_id`` on alert rows only.

Nothing here mocks the unit under test: the liveness worker, ``app.services.uptime``,
``app.services.sla``, ``app.services.alerting``, the routers and the SQL are the product's
own. What a test injects is time. Every boundary in this chain — 1.5 and 3 intervals,
window clipping, the instant a report is received — is a function of an instant, and no
test waits for a real 90-second threshold: the ``clock`` fixture is bound to the liveness
tick and to the report receipt instant, so each boundary is reached by naming the instant
it happens at.

No user rules govern this folder (plan 0.12 records that none were provided).
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Iterator, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from app.db.models import Host
from app.services import alerting, ingest
from app.workers import liveness
from tests.conftest import Clock, agent_headers

pytestmark = pytest.mark.integration

#: The report interval every host in this module runs at: the request's 30-second cadence.
INTERVAL_SECONDS = 30

#: The two liveness thresholds the sweep derives from that interval (plan 0.4.6): degraded
#: past 1.5 intervals and down at three. They are written here as durations so the tests
#: assert behaviour at the thresholds rather than reaching into the worker's constants.
DEGRADED_AFTER = timedelta(seconds=1.5 * INTERVAL_SECONDS)
DOWN_AFTER = timedelta(seconds=3 * INTERVAL_SECONDS)

#: A second either side of a threshold, so a case is unambiguously past or short of it
#: without any reliance on how the comparison itself is spelled.
MARGIN = timedelta(seconds=1)


# ---------------------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------------------


def advance(clock: Clock, seconds: float) -> datetime:
    """Move the injected clock forward by ``seconds`` and return the new instant."""
    return clock.advance(seconds)


def _iso(moment: datetime) -> str:
    """Return ``moment`` as the ISO-8601 text a ``from``/``to`` window parameter carries."""
    return moment.isoformat()


def _at(value: str) -> datetime:
    """Parse a timestamp the API emitted back into an aware UTC datetime."""
    return datetime.fromisoformat(value).astimezone(UTC)


def _error(response: httpx.Response, code: str, *, status_code: int = 422) -> dict[str, Any]:
    """Assert the uniform error envelope answered ``code``, and return its ``error`` block."""
    assert response.status_code == status_code, response.text
    body = response.json()
    assert set(body) == {"error"}
    error = body["error"]
    assert set(error) == {"code", "message", "details"}
    assert error["code"] == code
    return dict(error)


async def _host_status(client: httpx.AsyncClient, headers: dict[str, str], host_id: str) -> str:
    """Read ``hosts.status`` the way an operator does: through ``GET /api/v1/hosts/{id}``."""
    response = await client.get(f"/api/v1/hosts/{host_id}", headers=headers)
    assert response.status_code == 200, response.text
    return str(response.json()["host"]["status"])


async def _uptime(
    client: httpx.AsyncClient,
    headers: dict[str, str],
    host_id: str,
    *,
    start: datetime,
    end: datetime | None = None,
) -> dict[str, Any]:
    """Read ``GET /api/v1/uptime`` for one host over ``[start, end)``.

    ``end`` omitted leaves the window open at the present, which is what makes a still-open
    interval come back with ``ended_at: null`` instead of clipped to a window end.
    """
    params: dict[str, str] = {"host_id": host_id, "from": _iso(start)}
    if end is not None:
        params["to"] = _iso(end)
    response = await client.get("/api/v1/uptime", params=params, headers=headers)
    assert response.status_code == 200, response.text
    return dict(response.json())


async def _intervals(
    client: httpx.AsyncClient,
    headers: dict[str, str],
    host_id: str,
    *,
    start: datetime,
    end: datetime | None = None,
) -> list[dict[str, Any]]:
    """Return only the interval list of ``GET /api/v1/uptime`` for one host."""
    body = await _uptime(client, headers, host_id, start=start, end=end)
    return list(body["intervals"])


async def _sla(
    client: httpx.AsyncClient,
    headers: dict[str, str],
    *,
    start: datetime,
    end: datetime,
    host_ids: Sequence[str] | None = None,
    target: float | None = None,
) -> dict[str, Any]:
    """Read ``GET /api/v1/reports/sla`` over ``[start, end)`` for ``host_ids``."""
    params: list[tuple[str, str]] = [("from", _iso(start)), ("to", _iso(end))]
    for host_id in host_ids or ():
        params.append(("host_ids", host_id))
    if target is not None:
        params.append(("target", str(target)))
    response = await client.get("/api/v1/reports/sla", params=params, headers=headers)
    assert response.status_code == 200, response.text
    return dict(response.json())


async def _alerts(
    client: httpx.AsyncClient, headers: dict[str, str], **params: str
) -> list[dict[str, Any]]:
    """Read ``GET /api/v1/alerts`` with optional filters and return the rows."""
    response = await client.get("/api/v1/alerts", params=params, headers=headers)
    assert response.status_code == 200, response.text
    return list(response.json())


async def _incidents(
    client: httpx.AsyncClient,
    headers: dict[str, str],
    *,
    start: datetime,
    end: datetime,
    host_id: str | None = None,
) -> list[dict[str, Any]]:
    """Read ``GET /api/v1/incidents`` over ``[start, end)`` and return the timeline."""
    params: dict[str, str] = {"from": _iso(start), "to": _iso(end)}
    if host_id is not None:
        params["host_id"] = host_id
    response = await client.get("/api/v1/incidents", params=params, headers=headers)
    assert response.status_code == 200, response.text
    return list(response.json())


# ---------------------------------------------------------------------------------------
# module fixtures: the injected clock and the factories built on it
# ---------------------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _restore_logging() -> Iterator[None]:
    """Undo the root handler and record factory the application lifespan installs.

    ``client`` enters the lifespan, which calls ``app.main.configure_logging`` and
    ``app.settings.install_log_redaction`` and so replaces the process-wide log-record
    factory, adds a root handler and raises the root level. Those changes outlive the test,
    and the modules that assert on logging state — ``tests/unit/test_settings_redaction.py``
    among them — would inherit them. This module therefore leaves logging as it found it,
    exactly as the other lifespan-entering modules (``tests/unit/test_presence_listener.py``,
    ``tests/unit/test_main_logging.py``) do.
    """
    root = logging.getLogger()
    handlers = list(root.handlers)
    level = root.level
    factory = logging.getLogRecordFactory()
    try:
        yield
    finally:
        logging.setLogRecordFactory(factory)
        for handler in list(root.handlers):
            if handler not in handlers:
                root.removeHandler(handler)
        root.setLevel(level)


@pytest.fixture
def now(clock: Clock) -> datetime:
    """The instant the injected clock starts at; ``clock.now`` tracks it afterwards."""
    return clock.now


@pytest.fixture
def enroll_host(
    make_host: Callable[..., Any], db_session: Any
) -> Callable[..., Awaitable[tuple[Host, str]]]:
    """Return an async factory that creates a host enrolled at an explicit instant.

    ``make_host`` leaves ``hosts.registered_at`` to the database's ``now()``, which is the
    wall clock — months after every instant these tests use. The SLA report clips a host's
    judged time to its enrolment (plan 0.4.6), so a host enrolled "now" would be judged
    over no time at all inside a window that closed before it. Every host here therefore
    names the instant it joined the fleet.
    """

    async def _enroll(
        *,
        at: datetime,
        name: str | None = None,
        status: str = "up",
        last_report_at: datetime | None = None,
        report_interval_seconds: int = INTERVAL_SECONDS,
    ) -> tuple[Host, str]:
        host, token = await make_host(
            name=name,
            status=status,
            last_report_at=last_report_at,
            report_interval_seconds=report_interval_seconds,
        )
        host.registered_at = at
        await db_session.commit()
        return host, token

    return _enroll


@pytest.fixture
def run_liveness(
    clock: Clock, run_job_once: Callable[..., Any], monkeypatch: pytest.MonkeyPatch
) -> Callable[[], Awaitable[Any]]:
    """Return an async function that runs one liveness tick at the injected clock's instant.

    The scheduler registers the tick as ``liveness.run`` with no arguments, so the job reads
    the wall clock and a 90-second threshold could only be reached by waiting. Rebinding the
    module's ``run`` to the real one with ``now=clock.now`` replaces the clock reading alone:
    the reconciliation a tick performs, the sweep, the savepoints and the ``host_down`` alert
    are the product's own code. ``liveness._reconciled`` is reset so that reconciliation runs
    inside the test rather than in whichever test ran first in this process.
    """
    real_run = liveness.run

    async def _run() -> Any:
        return await real_run(now=clock.now)

    monkeypatch.setattr(liveness, "run", _run)
    monkeypatch.setattr(liveness, "_reconciled", False)

    async def _liveness() -> Any:
        return await run_job_once("liveness")

    return _liveness


@pytest.fixture
def receipt_clock(clock: Clock, monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind the receipt instant ``POST /api/v1/agent/reports`` stamps to the injected clock.

    ``ingest.ingest_report`` stamps ``hosts.last_report_at`` and the availability interval
    with the backend receipt time, which the route leaves to the wall clock. Rebinding that
    single clock read keeps every row a report writes on the injected clock, so the interval
    a recovery closes ends at the instant the test names.
    """
    real = ingest._receipt_moment

    def _moment(received_at: datetime | None) -> datetime:
        return clock.now if received_at is None else real(received_at)

    monkeypatch.setattr(ingest, "_receipt_moment", _moment)


# ---------------------------------------------------------------------------------------
# degraded, down and recovery: the liveness sweep and the interval it records
# ---------------------------------------------------------------------------------------


async def test_degraded_past_one_and_a_half_intervals_writes_status_only(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    enroll_host: Callable[..., Any],
    now: datetime,
    run_liveness: Callable[[], Awaitable[Any]],
) -> None:
    """A host 1.5 intervals silent is degraded, and nothing reaches the interval record.

    ``degraded`` is a display state of ``hosts.status``. Recording it as an interval would
    split one availability window into segments and move every SLA figure computed from it
    (plan 0.4.6), so the assertions that matter are that the status moved, that nothing was
    written to ``host_status_events`` and that no alert opened.
    """
    host, _token = await enroll_host(
        at=now - timedelta(hours=1),
        status="up",
        last_report_at=now - DEGRADED_AFTER - MARGIN,
    )

    report = await run_liveness()

    assert report.degraded == (host.id,)
    assert report.down == ()
    assert report.failed == ()
    assert await _host_status(client, viewer_headers, host.id) == "degraded"

    body = await _uptime(
        client, viewer_headers, host.id, start=now - timedelta(minutes=10), end=now
    )
    assert body["intervals"] == []
    assert body["totals"]["down_seconds"] == 0.0
    assert await _alerts(client, viewer_headers, host_id=host.id) == []


async def test_three_silent_intervals_open_one_down_interval_and_a_host_down_alert(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    enroll_host: Callable[..., Any],
    now: datetime,
    run_liveness: Callable[[], Awaitable[Any]],
) -> None:
    """Three silent intervals mark the host down, open one interval and raise one alert.

    Both the interval and the synthetic ``host_down`` instance start at the backdated
    threshold instant ``last_report_at + 3 intervals`` rather than at the moment the sweep
    happened to run, so the outage is recorded from when it began (plan 0.4.6).
    """
    last_report = now - DOWN_AFTER - MARGIN
    threshold = last_report + DOWN_AFTER
    host, _token = await enroll_host(
        at=now - timedelta(hours=2), status="up", last_report_at=last_report
    )

    report = await run_liveness()

    assert report.down == (host.id,)
    assert report.degraded == ()
    assert await _host_status(client, viewer_headers, host.id) == "down"

    intervals = await _intervals(client, viewer_headers, host.id, start=now - timedelta(hours=1))
    assert len(intervals) == 1
    assert intervals[0]["status"] == "down"
    assert intervals[0]["reason"] == "silence"
    assert _at(intervals[0]["started_at"]) == threshold
    # The window reaches the present, so the open interval is reported ongoing.
    assert intervals[0]["ended_at"] is None

    alerts = await _alerts(client, viewer_headers, host_id=host.id)
    assert len(alerts) == 1
    assert alerts[0]["rule"]["metric"] == "host.alive"
    assert alerts[0]["instance"]["state"] == "firing"
    assert alerts[0]["instance"]["target"] == ""
    assert _at(alerts[0]["instance"]["started_at"]) == threshold


async def test_repeated_sweeps_at_the_same_instant_change_nothing(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    enroll_host: Callable[..., Any],
    now: datetime,
    run_liveness: Callable[[], Awaitable[Any]],
) -> None:
    """A sweep that repeats at the same instant writes no second interval and no alert.

    The liveness job ticks every 15 seconds against a 90-second threshold, so it meets the
    same silent host several times; idempotency is what keeps one outage one interval
    (plan 0.7.4).
    """
    host, _token = await enroll_host(
        at=now - timedelta(hours=1),
        status="up",
        last_report_at=now - DOWN_AFTER - MARGIN,
    )
    first = await run_liveness()
    assert first.down == (host.id,)
    intervals = await _intervals(client, viewer_headers, host.id, start=now - timedelta(hours=1))
    alerts = await _alerts(client, viewer_headers, host_id=host.id)

    second = await run_liveness()
    third = await run_liveness()

    assert second.down == ()
    assert second.degraded == ()
    assert third.down == ()
    assert third.degraded == ()
    assert await _intervals(client, viewer_headers, host.id, start=now - timedelta(hours=1)) == (
        intervals
    )
    assert await _alerts(client, viewer_headers, host_id=host.id) == alerts


async def test_a_fresh_report_closes_the_down_interval_exactly_once(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    enroll_host: Callable[..., Any],
    make_report: Callable[..., Any],
    now: datetime,
    run_liveness: Callable[[], Awaitable[Any]],
    receipt_clock: None,
) -> None:
    """The accepted report ends the outage at its receipt instant, once and only once.

    The ``down`` interval gains an ``ended_at``, the ``up`` interval it recovers into opens
    at the same instant, and the synthetic ``host_down`` alert resolves. A later sweep
    cannot reopen it and a retried report cannot add an interval (plan 0.4.6, 0.7.4).
    """
    del receipt_clock
    host, token = await enroll_host(
        at=now - timedelta(hours=1),
        status="up",
        last_report_at=now - DOWN_AFTER - MARGIN,
    )
    await run_liveness()
    assert await _host_status(client, viewer_headers, host.id) == "down"

    report = make_report(host.id, sequence=1, collected_at=now)
    ack = await client.post(
        "/api/v1/agent/reports",
        json=report.model_dump(mode="json"),
        headers=agent_headers(host, token),
    )
    assert ack.status_code == 202, ack.text
    assert ack.json() == {"accepted": True, "duplicate": False}

    assert await _host_status(client, viewer_headers, host.id) == "up"
    intervals = await _intervals(client, viewer_headers, host.id, start=now - timedelta(hours=1))
    assert [row["status"] for row in intervals] == ["down", "up"]
    closed_row, recovered_row = intervals
    assert _at(closed_row["ended_at"]) == now
    assert _at(recovered_row["started_at"]) == now
    assert recovered_row["reason"] == "report"
    assert recovered_row["ended_at"] is None
    assert sum(1 for row in intervals if row["ended_at"] is not None) == 1

    alerts = await _alerts(client, viewer_headers, host_id=host.id)
    assert len(alerts) == 1
    assert alerts[0]["instance"]["state"] == "resolved"
    assert _at(alerts[0]["instance"]["resolved_at"]) == now

    sweep_again = await run_liveness()
    assert sweep_again.down == ()
    assert sweep_again.degraded == ()
    assert await _intervals(client, viewer_headers, host.id, start=now - timedelta(hours=1)) == (
        intervals
    )

    duplicate = await client.post(
        "/api/v1/agent/reports",
        json=report.model_dump(mode="json"),
        headers=agent_headers(host, token),
    )
    assert duplicate.status_code == 202, duplicate.text
    assert duplicate.json() == {"accepted": True, "duplicate": True}
    assert await _intervals(client, viewer_headers, host.id, start=now - timedelta(hours=1)) == (
        intervals
    )


async def test_a_second_silence_after_recovery_opens_a_second_distinct_interval(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    enroll_host: Callable[..., Any],
    make_report: Callable[..., Any],
    clock: Clock,
    now: datetime,
    run_liveness: Callable[[], Awaitable[Any]],
    receipt_clock: None,
) -> None:
    """A second outage is a new interval with its own id and its own alert instance.

    The history is a sequence of rows, never a row reused, so two outages inside one window
    are two intervals and two incidents.
    """
    del receipt_clock
    host, token = await enroll_host(
        at=now - timedelta(hours=2),
        status="up",
        last_report_at=now - DOWN_AFTER - MARGIN,
    )
    await run_liveness()
    first_silence = await _intervals(
        client, viewer_headers, host.id, start=now - timedelta(hours=1)
    )
    assert [row["status"] for row in first_silence] == ["down"]
    first_interval_id = first_silence[0]["id"]

    report = make_report(host.id, sequence=1, collected_at=now)
    posted = await client.post(
        "/api/v1/agent/reports",
        json=report.model_dump(mode="json"),
        headers=agent_headers(host, token),
    )
    assert posted.status_code == 202, posted.text
    first_instance = (await _alerts(client, viewer_headers, host_id=host.id))[0]["instance"]["id"]

    advance(clock, DOWN_AFTER.total_seconds() + MARGIN.total_seconds())
    second = await run_liveness()
    assert second.down == (host.id,)

    intervals = await _intervals(client, viewer_headers, host.id, start=now - timedelta(hours=1))
    assert [row["status"] for row in intervals] == ["down", "up", "down"]
    down_rows = [row for row in intervals if row["status"] == "down"]
    assert down_rows[0]["id"] == first_interval_id
    assert down_rows[1]["id"] != first_interval_id
    assert _at(down_rows[1]["started_at"]) == now + DOWN_AFTER
    assert down_rows[1]["ended_at"] is None
    assert _at(down_rows[0]["ended_at"]) == now

    alerts = await _alerts(client, viewer_headers, host_id=host.id)
    assert len(alerts) == 2
    firing = [row for row in alerts if row["instance"]["state"] == "firing"]
    assert len(firing) == 1
    assert firing[0]["instance"]["id"] != first_instance
    assert _at(firing[0]["instance"]["started_at"]) == now + DOWN_AFTER


async def test_restart_reconciliation_closes_the_orphaned_interval_and_opens_none(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    enroll_host: Callable[..., Any],
    make_status_interval: Callable[..., Any],
    now: datetime,
    run_liveness: Callable[[], Awaitable[Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A crash that left two intervals open is repaired by closing one, not by adding one.

    Reconciliation (plan 0.7.4) keeps the newest open interval when it agrees with
    ``hosts.status`` and closes the older one at that interval's start, so the history stays
    continuous and no second interval is opened. A second pass repairs nothing.
    """
    host, _token = await enroll_host(at=now - timedelta(hours=2), status="up", last_report_at=now)
    orphan = await make_status_interval(
        host, status="down", started_at=now - timedelta(seconds=1000), reason="silence"
    )
    current = await make_status_interval(
        host, status="up", started_at=now - timedelta(seconds=500), reason="report"
    )

    await run_liveness()

    intervals = await _intervals(client, viewer_headers, host.id, start=now - timedelta(hours=1))
    assert [row["id"] for row in intervals] == [orphan.id, current.id]
    assert intervals[0]["status"] == "down"
    assert intervals[0]["reason"] == "silence"
    assert _at(intervals[0]["ended_at"]) == now - timedelta(seconds=500)
    assert intervals[1]["status"] == "up"
    assert intervals[1]["ended_at"] is None
    assert await _host_status(client, viewer_headers, host.id) == "up"

    monkeypatch.setattr(liveness, "_reconciled", False)
    await run_liveness()

    assert await _intervals(client, viewer_headers, host.id, start=now - timedelta(hours=1)) == (
        intervals
    )


async def test_reconciliation_aligns_an_open_interval_with_the_host_status(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    enroll_host: Callable[..., Any],
    make_status_interval: Callable[..., Any],
    now: datetime,
    run_liveness: Callable[[], Awaitable[Any]],
) -> None:
    """An open interval disagreeing with ``hosts.status`` is closed and replaced in place.

    A host recorded ``up`` whose newest open interval is ``down`` is repaired at its last
    accepted report: the stale interval closes there and the matching one opens at the same
    instant, so the host row and the interval record agree again (plan 0.7.4).
    """
    host, _token = await enroll_host(at=now - timedelta(hours=1), status="up", last_report_at=now)
    stale = await make_status_interval(
        host, status="down", started_at=now - timedelta(seconds=1000), reason="silence"
    )

    await run_liveness()

    intervals = await _intervals(client, viewer_headers, host.id, start=now - timedelta(hours=1))
    assert [row["status"] for row in intervals] == ["down", "up"]
    assert intervals[0]["id"] == stale.id
    assert _at(intervals[0]["ended_at"]) == now
    assert _at(intervals[1]["started_at"]) == now
    assert intervals[1]["reason"] == "report"
    assert intervals[1]["ended_at"] is None
    assert await _host_status(client, viewer_headers, host.id) == "up"


# ---------------------------------------------------------------------------------------
# GET /api/v1/uptime: the intervals of a window and the totals derived from them
# ---------------------------------------------------------------------------------------


async def test_uptime_clips_intervals_to_the_window_and_derives_its_totals_from_them(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    enroll_host: Callable[..., Any],
    make_status_interval: Callable[..., Any],
    now: datetime,
) -> None:
    """The totals are the clipped rows, not the nominal width of the window.

    A 3600-second window holding 3300 seconds of ``up`` and 300 of ``down`` reads
    91.6667 %; the ``up`` interval begins 100 seconds before the window, so its clipped
    start is the window's and its 100 stray seconds are not counted.
    """
    host, _token = await enroll_host(at=now - timedelta(hours=2), status="up", last_report_at=now)
    window_start = now - timedelta(hours=1)
    down_start = now - timedelta(seconds=300)
    await make_status_interval(
        host,
        status="up",
        started_at=now - timedelta(seconds=3700),
        ended_at=down_start,
        reason="report",
    )
    await make_status_interval(
        host, status="down", started_at=down_start, ended_at=now, reason="silence"
    )

    body = await _uptime(client, viewer_headers, host.id, start=window_start, end=now)

    intervals = body["intervals"]
    assert [row["status"] for row in intervals] == ["up", "down"]
    assert [_at(row["started_at"]) for row in intervals] == [window_start, down_start]
    assert [_at(row["ended_at"]) for row in intervals] == [down_start, now]
    assert [row["reason"] for row in intervals] == ["report", "silence"]
    totals = body["totals"]
    assert totals["up_seconds"] == 3300.0
    assert totals["down_seconds"] == 300.0
    assert totals["total_seconds"] == 3600.0
    # The interval totals carry the raw ratio; the SLA report is the surface that rounds
    # its percentage to four decimals (plan 0.4.6: the report is evidence and must not
    # move in the eighth decimal between two calls).
    assert totals["availability_percent"] == pytest.approx(3300.0 / 3600.0 * 100.0)


async def test_an_open_interval_is_clipped_to_a_past_window_and_ongoing_at_the_present(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    enroll_host: Callable[..., Any],
    make_status_interval: Callable[..., Any],
    now: datetime,
) -> None:
    """An interval with no ``ended_at`` ends at a past window's end and is null at the present.

    The same open row answers two ways because the question differs: a window that closed in
    the past measures it to its own end, while a window reaching the present reports it as
    ongoing rather than inventing an end time for it.
    """
    host, _token = await enroll_host(
        at=now - timedelta(hours=2), status="down", last_report_at=now - timedelta(seconds=600)
    )
    opened = await make_status_interval(
        host, status="down", started_at=now - timedelta(seconds=600), reason="silence"
    )

    closed_window = await _uptime(
        client,
        viewer_headers,
        host.id,
        start=now - timedelta(hours=1),
        end=now - timedelta(seconds=60),
    )
    clipped = closed_window["intervals"]
    assert len(clipped) == 1
    assert clipped[0]["id"] == opened.id
    assert _at(clipped[0]["ended_at"]) == now - timedelta(seconds=60)
    assert closed_window["totals"]["down_seconds"] == 540.0

    ongoing = await _uptime(client, viewer_headers, host.id, start=now - timedelta(hours=1))
    assert ongoing["intervals"][0]["id"] == opened.id
    assert ongoing["intervals"][0]["ended_at"] is None
    assert ongoing["totals"]["down_seconds"] >= 600.0


async def test_a_window_holding_no_rows_answers_full_availability_when_no_time_is_judged(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    enroll_host: Callable[..., Any],
    now: datetime,
) -> None:
    """A host enrolled at the window's end has no judged time, so the window reads 100 %.

    An empty interval list is not an error: the host existed for none of the window, so
    there is no unavailable time to report.
    """
    host, _token = await enroll_host(at=now, status="pending", last_report_at=None)

    body = await _uptime(client, viewer_headers, host.id, start=now - timedelta(hours=1), end=now)

    assert body == {
        "intervals": [],
        "totals": {
            "up_seconds": 0.0,
            "down_seconds": 0.0,
            "total_seconds": 0.0,
            "availability_percent": 100.0,
        },
    }


async def test_a_window_holding_no_interval_still_counts_uncovered_time_as_unavailable(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    enroll_host: Callable[..., Any],
    now: datetime,
) -> None:
    """A host that existed for the window but recorded no interval is not 100 % available.

    The judged width is the denominator whether or not an interval covers it, so blank
    history reads 0 % availability with zero down seconds beside it — an empty list is not
    read as a healthy host.
    """
    host, _token = await enroll_host(at=now - timedelta(hours=2), status="up", last_report_at=now)

    body = await _uptime(
        client, viewer_headers, host.id, start=now - timedelta(minutes=10), end=now
    )

    assert body["intervals"] == []
    assert body["totals"] == {
        "up_seconds": 0.0,
        "down_seconds": 0.0,
        "total_seconds": 600.0,
        "availability_percent": 0.0,
    }


@pytest.mark.parametrize(
    "window",
    [
        pytest.param("inverted", id="inverted"),
        pytest.param("zero-width", id="zero-width"),
    ],
)
async def test_an_inverted_or_empty_window_is_refused(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    now: datetime,
    window: str,
) -> None:
    """A window that ends before it starts, or holds no width, is 422 ``invalid_range``."""
    params = {
        "inverted": {"from": _iso(now), "to": _iso(now - timedelta(seconds=60))},
        "zero-width": {
            "from": _iso(now - timedelta(minutes=10)),
            "to": _iso(now - timedelta(minutes=10)),
        },
    }[window]

    response = await client.get("/api/v1/uptime", params=params, headers=viewer_headers)

    _error(response, "invalid_range")


async def test_a_window_wider_than_the_interval_retention_is_refused(
    client: httpx.AsyncClient, viewer_headers: dict[str, str], now: datetime
) -> None:
    """A window wider than the 400-day retention of the intervals is refused, not answered.

    ``host_status_events`` is retained 400 days (plan 0.4.4), so a wider window could only
    be answered with a shortened history that reads as complete availability.
    """
    params = {
        "from": _iso(now - timedelta(days=401)),
        "to": _iso(now),
    }

    response = await client.get("/api/v1/uptime", params=params, headers=viewer_headers)

    error = _error(response, "invalid_range")
    assert error["details"] == {"max_days": 400}


# ---------------------------------------------------------------------------------------
# GET /api/v1/reports/sla: the contractual figure, its incidents and the reconciliation
# ---------------------------------------------------------------------------------------


async def test_the_sla_report_derives_availability_from_intervals_and_counts_incidents(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    enroll_host: Callable[..., Any],
    make_status_interval: Callable[..., Any],
    users: Any,
    db_session: Any,
    now: datetime,
    run_liveness: Callable[[], Awaitable[Any]],
) -> None:
    """Per-host availability, downtime, incidents and response times, all from PostgreSQL.

    ``alpha`` goes silent inside the window, so the liveness sweep opens a ``down`` interval
    and the synthetic alert; acknowledging and resolving it inside the window gives the
    report its two response times and its incident downtime. ``beta`` is down for 600
    seconds with no alert instance at all, which must still show its downtime minutes and
    zero incidents (plan 0.4.6) — and its response times must be ``null`` rather than a
    fabricated zero. The fleet row is the sum of the two.
    """
    window_start = now - timedelta(hours=1)
    alpha, _alpha_token = await enroll_host(
        at=now - timedelta(hours=2),
        name="alpha",
        status="up",
        last_report_at=now - timedelta(seconds=600),
    )
    beta, _beta_token = await enroll_host(
        at=now - timedelta(hours=2), name="beta", status="up", last_report_at=None
    )
    await make_status_interval(alpha, status="up", started_at=window_start, reason="report")
    await make_status_interval(
        beta,
        status="up",
        started_at=window_start,
        ended_at=now - timedelta(seconds=600),
        reason="report",
    )
    await make_status_interval(
        beta,
        status="down",
        started_at=now - timedelta(seconds=600),
        ended_at=now,
        reason="silence",
    )

    outage_start = now - timedelta(seconds=600) + DOWN_AFTER
    swept = await run_liveness()
    assert swept.down == (alpha.id,)

    alerts = await _alerts(client, viewer_headers, host_id=alpha.id)
    assert len(alerts) == 1
    instance_id = alerts[0]["instance"]["id"]
    actor = await users.operator()
    await alerting.acknowledge(
        db_session, instance_id, actor.id, now=outage_start + timedelta(seconds=30)
    )
    await db_session.commit()
    await alerting.resolve(
        db_session, instance_id, actor.id, now=outage_start + timedelta(seconds=250)
    )
    await db_session.commit()

    body = await _sla(
        client,
        viewer_headers,
        start=window_start,
        end=now,
        host_ids=[alpha.id, beta.id],
        target=99.9,
    )

    assert [row["host_name"] for row in body["per_host"]] == ["alpha", "beta"]
    rows = {row["host_name"]: row for row in body["per_host"]}
    reported_alpha = rows["alpha"]
    assert reported_alpha["available_seconds"] == 3090.0
    assert reported_alpha["total_seconds"] == 3600.0
    assert reported_alpha["downtime_seconds"] == 510.0
    assert reported_alpha["availability_percent"] == 85.8333
    assert reported_alpha["incident_count"] == 1
    assert reported_alpha["incident_downtime_seconds"] == 250.0
    assert reported_alpha["mtta_seconds"] == 30.0
    assert reported_alpha["mttr_seconds"] == 250.0
    assert reported_alpha["reconciled_sample_count"] == 0
    assert reported_alpha["meets_target"] is False

    reported_beta = rows["beta"]
    assert reported_beta["available_seconds"] == 3000.0
    assert reported_beta["total_seconds"] == 3600.0
    assert reported_beta["downtime_seconds"] == 600.0
    assert reported_beta["availability_percent"] == 83.3333
    assert reported_beta["incident_count"] == 0
    assert reported_beta["incident_downtime_seconds"] == 0.0
    assert reported_beta["mtta_seconds"] is None
    assert reported_beta["mttr_seconds"] is None
    assert reported_beta["meets_target"] is False

    fleet = body["fleet"]
    assert fleet["available_seconds"] == 6090.0
    assert fleet["total_seconds"] == 7200.0
    assert fleet["downtime_seconds"] == 1110.0
    assert fleet["availability_percent"] == 84.5833
    assert fleet["incident_count"] == 1
    assert fleet["incident_downtime_seconds"] == 250.0
    assert fleet["host_count"] == 2
    assert fleet["hosts_below_target"] == 2
    assert fleet["mtta_seconds"] == 30.0
    assert fleet["mttr_seconds"] == 250.0

    assert body["target"] == 99.9
    assert _at(body["window"]["from"]) == window_start
    assert _at(body["window"]["to"]) == now


async def test_the_fleet_availability_is_time_weighted_across_hosts_of_different_shares(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    enroll_host: Callable[..., Any],
    make_status_interval: Callable[..., Any],
    now: datetime,
) -> None:
    """The fleet percentage is the ratio of available to judged seconds, not a mean of rows.

    One host judged over 3600 seconds at 50 % and one judged over 1800 seconds at 100 %
    give 66.6667 % — their available seconds over their judged seconds — and never the
    75 % a mean of the two percentages would read.
    """
    window_start = now - timedelta(hours=1)
    long_share, _long_token = await enroll_host(
        at=now - timedelta(hours=2), name="long-share", status="up", last_report_at=now
    )
    short_share, _short_token = await enroll_host(
        at=now - timedelta(minutes=30), name="short-share", status="up", last_report_at=now
    )
    await make_status_interval(
        long_share,
        status="up",
        started_at=window_start,
        ended_at=now - timedelta(minutes=30),
        reason="report",
    )
    await make_status_interval(
        long_share,
        status="down",
        started_at=now - timedelta(minutes=30),
        ended_at=now,
        reason="silence",
    )
    await make_status_interval(
        short_share,
        status="up",
        started_at=now - timedelta(minutes=30),
        ended_at=now,
        reason="report",
    )

    body = await _sla(client, viewer_headers, start=window_start, end=now)

    rows = {row["host_name"]: row for row in body["per_host"]}
    assert rows["long-share"]["total_seconds"] == 3600.0
    assert rows["long-share"]["availability_percent"] == 50.0
    assert rows["short-share"]["total_seconds"] == 1800.0
    assert rows["short-share"]["availability_percent"] == 100.0

    fleet = body["fleet"]
    assert fleet["host_count"] == 2
    assert fleet["available_seconds"] == 3600.0
    assert fleet["total_seconds"] == 5400.0
    assert fleet["availability_percent"] == 66.6667
    mean_of_percentages = (
        rows["long-share"]["availability_percent"] + rows["short-share"]["availability_percent"]
    ) / 2
    assert fleet["availability_percent"] != mean_of_percentages
    assert fleet["hosts_below_target"] == 1

    relaxed = await _sla(client, viewer_headers, start=window_start, end=now, target=50.0)
    assert relaxed["target"] == 50.0
    assert relaxed["fleet"]["hosts_below_target"] == 0
    assert [row["meets_target"] for row in relaxed["per_host"]] == [True, True]


async def test_reconciled_sample_count_is_a_separate_figure_from_the_contractual_uptime(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    enroll_host: Callable[..., Any],
    make_status_interval: Callable[..., Any],
    fake_influx: Any,
    now: datetime,
) -> None:
    """The InfluxDB count is its own nullable field and never moves the reported figure.

    A store answering 4321 samples for a host that was available for 1800 seconds leaves
    ``available_seconds`` and ``availability_percent`` exactly as the intervals computed
    them; a store that cannot answer leaves the count ``null`` and the percentage
    unchanged (plan 0.4.4, 0.4.6).
    """
    window_start = now - timedelta(hours=1)
    host, _token = await enroll_host(at=now - timedelta(hours=2), status="up", last_report_at=now)
    await make_status_interval(
        host,
        status="up",
        started_at=window_start,
        ended_at=now - timedelta(minutes=30),
        reason="report",
    )
    await make_status_interval(
        host,
        status="down",
        started_at=now - timedelta(minutes=30),
        ended_at=now,
        reason="silence",
    )

    fake_influx.queue_response("fn: count", [{"host_id": host.id, "_value": 4321}])
    answered = await _sla(client, viewer_headers, start=window_start, end=now, host_ids=[host.id])
    row = answered["per_host"][0]
    assert row["available_seconds"] == 1800.0
    assert row["availability_percent"] == 50.0
    assert row["reconciled_sample_count"] == 4321
    assert row["reconciled_sample_count"] != row["available_seconds"]
    assert any("fn: count" in query for query in fake_influx.queries)

    fake_influx.fail()
    unavailable = await _sla(
        client, viewer_headers, start=window_start, end=now, host_ids=[host.id]
    )
    unavailable_row = unavailable["per_host"][0]
    assert unavailable_row["reconciled_sample_count"] is None
    assert unavailable_row["available_seconds"] == 1800.0
    assert unavailable_row["availability_percent"] == 50.0
    assert unavailable["fleet"]["availability_percent"] == 50.0


async def test_a_window_with_no_downtime_reports_full_availability_and_no_incident(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    enroll_host: Callable[..., Any],
    make_status_interval: Callable[..., Any],
    now: datetime,
) -> None:
    """A window the host was available for answers 100 % and zero incidents."""
    window_start = now - timedelta(hours=1)
    host, _token = await enroll_host(at=now - timedelta(hours=2), status="up", last_report_at=now)
    await make_status_interval(
        host, status="up", started_at=window_start, ended_at=now, reason="report"
    )

    body = await _sla(client, viewer_headers, start=window_start, end=now, host_ids=[host.id])

    row = body["per_host"][0]
    assert row["available_seconds"] == 3600.0
    assert row["total_seconds"] == 3600.0
    assert row["downtime_seconds"] == 0.0
    assert row["availability_percent"] == 100.0
    assert row["incident_count"] == 0
    assert row["incident_downtime_seconds"] == 0.0
    assert row["mtta_seconds"] is None
    assert row["mttr_seconds"] is None
    assert row["meets_target"] is True

    fleet = body["fleet"]
    assert fleet["host_count"] == 1
    assert fleet["hosts_below_target"] == 0
    assert fleet["incident_count"] == 0
    assert fleet["availability_percent"] == 100.0
    assert body["incidents"] == []


async def test_a_hosts_share_is_clipped_to_its_registration(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    enroll_host: Callable[..., Any],
    make_status_interval: Callable[..., Any],
    now: datetime,
) -> None:
    """A host enrolled half way through the window is judged only over half of it.

    Its judged width is the window cut to ``registered_at``, and the ``up`` interval that
    began before its enrolment cannot add time the host did not have.
    """
    window_start = now - timedelta(hours=1)
    host, _token = await enroll_host(
        at=now - timedelta(minutes=30), status="up", last_report_at=now
    )
    await make_status_interval(
        host, status="up", started_at=window_start, ended_at=now, reason="report"
    )

    body = await _sla(client, viewer_headers, start=window_start, end=now, host_ids=[host.id])

    row = body["per_host"][0]
    assert row["total_seconds"] == 1800.0
    assert row["available_seconds"] == 1800.0
    assert row["downtime_seconds"] == 0.0
    assert row["availability_percent"] == 100.0


async def test_a_silenced_alert_still_counts_its_downtime_in_the_sla_report(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    enroll_host: Callable[..., Any],
    make_status_interval: Callable[..., Any],
    users: Any,
    db_session: Any,
    now: datetime,
    run_liveness: Callable[[], Awaitable[Any]],
) -> None:
    """Silencing suppresses delivery and nothing else.

    The instance stays visible and firing, and the report's downtime minutes, availability
    and incident count are the ones it reported before the silence (plan 0.4.6, 0.10.2
    row 9): maintenance is not an exclusion from the availability record.
    """
    window_start = now - timedelta(hours=1)
    host, _token = await enroll_host(
        at=now - timedelta(hours=2),
        status="up",
        last_report_at=now - timedelta(seconds=600),
    )
    await make_status_interval(host, status="up", started_at=window_start, reason="report")

    await run_liveness()

    before_body = await _sla(
        client, viewer_headers, start=window_start, end=now, host_ids=[host.id]
    )
    before = before_body["per_host"][0]
    assert before["incident_count"] == 1
    assert before["downtime_seconds"] == 510.0
    assert before["incident_downtime_seconds"] == 510.0
    assert before["availability_percent"] == 85.8333

    alerts = await _alerts(client, viewer_headers, host_id=host.id)
    instance_id = alerts[0]["instance"]["id"]
    actor = await users.operator()
    silenced_until = now + timedelta(hours=1)
    await alerting.silence(
        db_session, instance_id, silenced_until, "planned maintenance", actor.id, now=now
    )
    await db_session.commit()

    silenced = await _alerts(client, viewer_headers, host_id=host.id)
    assert len(silenced) == 1
    assert _at(silenced[0]["instance"]["silenced_until"]) == silenced_until
    assert silenced[0]["instance"]["state"] == "firing"

    after_body = await _sla(client, viewer_headers, start=window_start, end=now, host_ids=[host.id])
    after = after_body["per_host"][0]
    assert after["downtime_seconds"] == before["downtime_seconds"]
    assert after["incident_count"] == before["incident_count"]
    assert after["incident_downtime_seconds"] == before["incident_downtime_seconds"]
    assert after["availability_percent"] == before["availability_percent"]


async def test_a_pending_alert_counts_as_no_incident_until_it_fires(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    enroll_host: Callable[..., Any],
    make_alert_rule: Callable[..., Any],
    make_report: Callable[..., Any],
    clock: Clock,
    now: datetime,
    receipt_clock: None,
) -> None:
    """A single breaching report is a pending alert, not an incident; the second fires it.

    The report's incident count comes from instances that have fired, so a single-sample
    spike neither counts nor contributes alert-instance downtime (plan 0.10.2 #4). Once the
    rule's two consecutive breaches are reached the incident counts, and both response times
    are ``null`` because nothing acknowledged or resolved it.
    """
    del receipt_clock
    window_start = now - timedelta(hours=1)
    host, token = await enroll_host(at=window_start, status="up", last_report_at=window_start)
    await make_alert_rule()

    clock.set(now - timedelta(seconds=600))
    first = make_report(host.id, sequence=1, collected_at=clock.now, cpu_used_percent=95.0)
    first_ack = await client.post(
        "/api/v1/agent/reports",
        json=first.model_dump(mode="json"),
        headers=agent_headers(host, token),
    )
    assert first_ack.status_code == 202, first_ack.text
    assert [
        row["instance"]["state"] for row in await _alerts(client, viewer_headers, host_id=host.id)
    ] == ["pending"]

    pending = await _sla(client, viewer_headers, start=window_start, end=now, host_ids=[host.id])
    pending_row = pending["per_host"][0]
    assert pending_row["incident_count"] == 0
    assert pending_row["incident_downtime_seconds"] == 0.0
    assert pending_row["available_seconds"] == 600.0
    assert pending_row["downtime_seconds"] == 3000.0
    assert pending_row["availability_percent"] == 16.6667
    assert pending_row["mtta_seconds"] is None
    assert pending_row["mttr_seconds"] is None

    clock.set(now - timedelta(seconds=570))
    second = make_report(host.id, sequence=2, collected_at=clock.now, cpu_used_percent=95.0)
    second_ack = await client.post(
        "/api/v1/agent/reports",
        json=second.model_dump(mode="json"),
        headers=agent_headers(host, token),
    )
    assert second_ack.status_code == 202, second_ack.text
    assert [
        row["instance"]["state"] for row in await _alerts(client, viewer_headers, host_id=host.id)
    ] == ["firing"]

    fired = await _sla(client, viewer_headers, start=window_start, end=now, host_ids=[host.id])
    fired_row = fired["per_host"][0]
    assert fired_row["incident_count"] == 1
    assert fired_row["incident_downtime_seconds"] == 600.0
    assert fired_row["available_seconds"] == 600.0
    assert fired_row["downtime_seconds"] == 3000.0
    assert fired_row["availability_percent"] == 16.6667
    assert fired_row["mtta_seconds"] is None
    assert fired_row["mttr_seconds"] is None


# ---------------------------------------------------------------------------------------
# GET /api/v1/incidents: the merged chronological timeline
# ---------------------------------------------------------------------------------------


async def test_the_incident_timeline_merges_status_and_alert_events_in_order(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    enroll_host: Callable[..., Any],
    make_status_interval: Callable[..., Any],
    make_report: Callable[..., Any],
    users: Any,
    db_session: Any,
    clock: Clock,
    now: datetime,
    run_liveness: Callable[[], Awaitable[Any]],
    receipt_clock: None,
) -> None:
    """Status boundaries and alert transitions interleave in non-decreasing time.

    One outage produces a ``host_down`` at the backdated threshold, an ``alert_firing`` for
    the synthetic instance recorded at the same sweep, then the two operator transitions,
    and finally the ``host_up`` of the report that recovered the host. Alert rows carry the
    instance id and status rows do not; the report's own timeline is the same list.
    """
    del receipt_clock
    window_start = now - timedelta(hours=2)
    outage_at = now - timedelta(seconds=1620)
    host, token = await enroll_host(
        at=window_start, status="up", last_report_at=now - timedelta(seconds=1710)
    )
    other, _other_token = await enroll_host(at=window_start, status="pending", last_report_at=None)
    await make_status_interval(host, status="up", started_at=window_start, reason="report")

    clock.set(outage_at)
    swept = await run_liveness()
    assert swept.down == (host.id,)
    instance_id = (await _alerts(client, viewer_headers, host_id=host.id))[0]["instance"]["id"]
    actor = await users.operator()
    await alerting.acknowledge(
        db_session, instance_id, actor.id, now=clock.set(now - timedelta(seconds=1560))
    )
    await db_session.commit()
    await alerting.resolve(
        db_session, instance_id, actor.id, now=clock.set(now - timedelta(seconds=1200))
    )
    await db_session.commit()

    clock.set(now - timedelta(seconds=900))
    report = make_report(host.id, sequence=1, collected_at=clock.now)
    posted = await client.post(
        "/api/v1/agent/reports",
        json=report.model_dump(mode="json"),
        headers=agent_headers(host, token),
    )
    assert posted.status_code == 202, posted.text

    timeline = await _incidents(client, viewer_headers, start=window_start, end=now)

    assert len(timeline) == 5
    assert [row["kind"] for row in timeline] == [
        "alert_firing",
        "host_down",
        "alert_acknowledged",
        "alert_resolved",
        "host_up",
    ]
    instants = [_at(row["at"]) for row in timeline]
    assert instants == sorted(instants)
    assert instants[0] == outage_at
    assert instants[1] == outage_at
    assert instants[2] == now - timedelta(seconds=1560)
    assert instants[3] == now - timedelta(seconds=1200)
    assert instants[4] == now - timedelta(seconds=900)

    for row in timeline:
        assert set(row) == {"at", "kind", "host_id", "host_name", "summary", "alert_id", "host"}
        assert row["host_id"] == host.id
        assert row["host_name"] == host.name
        assert row["host"] == host.name
        assert row["summary"].strip() == row["summary"]
        assert row["summary"] != ""
        if str(row["kind"]).startswith("alert_"):
            assert row["alert_id"] == instance_id
        else:
            assert row["alert_id"] is None

    report_body = await _sla(
        client, viewer_headers, start=window_start, end=now, host_ids=[host.id]
    )
    assert report_body["incidents"] == timeline

    scoped = await _incidents(client, viewer_headers, start=window_start, end=now, host_id=host.id)
    assert scoped == timeline
    assert (
        await _incidents(client, viewer_headers, start=window_start, end=now, host_id=other.id)
        == []
    )
    blank = await client.get(
        "/api/v1/incidents",
        params={"from": _iso(window_start), "to": _iso(now), "host_id": ""},
        headers=viewer_headers,
    )
    assert blank.status_code == 200, blank.text
    assert blank.json() == timeline
    assert (
        await _incidents(
            client,
            viewer_headers,
            start=window_start,
            end=now - timedelta(seconds=1700),
        )
        == []
    )


# ---------------------------------------------------------------------------------------
# who may read the three screens
# ---------------------------------------------------------------------------------------


async def test_the_three_reads_admit_every_role_and_refuse_an_anonymous_caller(
    client: httpx.AsyncClient,
    viewer_headers: dict[str, str],
    operator_headers: dict[str, str],
    admin_headers: dict[str, str],
    now: datetime,
) -> None:
    """Each read is ``viewer+``: a bearer session of any role answers 200 and none is 401."""
    window = {"from": _iso(now - timedelta(hours=1)), "to": _iso(now)}
    for path in ("/api/v1/uptime", "/api/v1/reports/sla", "/api/v1/incidents"):
        anonymous = await client.get(path, params=window)
        assert anonymous.status_code == 401, (path, anonymous.text)
        for headers in (viewer_headers, operator_headers, admin_headers):
            response = await client.get(path, params=window, headers=headers)
            assert response.status_code == 200, (path, response.text)
