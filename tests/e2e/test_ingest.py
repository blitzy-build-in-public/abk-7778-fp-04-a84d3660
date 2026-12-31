"""Acceptance row 1 — the 30-second metric pipeline (plan 0.10.2).

Reviewer action: let the stack run three minutes, then open the fleet overview and one
host's charts. Observable result: three hosts ``up``, each host's report count growing by
about six per three minutes, the measured inter-report delta at 30 s +/-2 s (the host
header's cadence and last-report age), and cpu/mem/disk/net series in the charts. The
negative case: a host whose agent stops is ``down`` within 90 s with an open status
interval, and its chart shows a gap rather than a row of zeros.

What is asserted, and from which contract:

* ``GET /api/v1/hosts`` answers the fleet's three seeded hosts, each ``up``, the cadence
  it reported (``report_interval_seconds``) and its last-report age.
* The cadence is measured rather than read back from the configuration the stack states
  about itself (plan 0.10.2, "claims about timing are measured, not asserted"): five
  intervals of ``last_report_at`` are sampled live, and the sample spacing the store holds
  over that same span is compared against them by mean.
* Each of the four families answers raw series over an hour, with the tags and the value
  ranges plan 0.4.2 and 0.4.4 fix, and the server alone chooses the resolution a window is
  read at (plan 0.7.3).
* Negative case: a host whose agent stops is ``degraded`` at 1.5 report intervals and
  ``down`` at three, carries an open ``down`` interval, and its chart holds no sample for
  the silence. One accepted report afterwards closes that interval and returns it to
  ``up``.

How the negative case is played. The seeded fleet runs the ``steady`` scenario and the
simulated hosts' containers belong to the compose job rather than to this suite, so the
silence is played on a host this module enrols over the public ingest contract
(``scripted_host`` in ``tests/e2e/conftest.py``): silence of three report intervals is
exactly what the liveness sweep declares a host ``down`` at (plan 0.7.4). The host is
deleted when each test ends, so the fleet of three is what the next module reads.

**No cadence bound here spans a stack restart.** The live window opens after the preflight
saw all three hosts report, and the stored cross-check reads only the samples inside that
same window, so the gap a ``make down && make up`` on retained volumes leaves in a series
can never be mistaken for a missed cadence: a failure here is a defect, not a flake (plan
0.14.2). The liveness contract (a host silent for three intervals is ``down``) is what
owns a silence of any length.
"""

from __future__ import annotations

import itertools
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import pytest
from conftest import REPORT_INTERVAL_JITTER_SECONDS
from support import (
    DOWN_AFTER_INTERVALS,
    LIVENESS_TICK_SECONDS,
    REPORT_INTERVAL_SECONDS,
    SEEDED_HOSTS,
    iso,
    liveness_bound_seconds,
    parse_iso,
    print_measurement,
    utc_now,
    wait_for,
)

# conftest.py's ``pytest_collection_modifyitems`` already marks every case it collects
# under tests/e2e, and the module states the marker as well so the module carries its own
# reason for being excluded by `-m "not e2e"` (plan 0.10.1).
pytestmark = pytest.mark.e2e

# One stored field of each family the request fixes (plan 0.4.2), so a chart assertion
# names a field the store really carries rather than counting whatever came back.
_FAMILY_FIELD = {
    "cpu": "usage_idle",
    "mem": "used_percent",
    "disk": "used_percent",
    "net": "recv_bps",
}

# The tag columns each family's series carry (plan 0.4.4): cpu is the whole-host aggregate
# under one tag, disk one series per filesystem, net one per interface, and memory is a
# single whole-host series with no tag column of its own.
_FAMILY_TAGS: dict[str, tuple[str, ...]] = {
    "cpu": ("cpu",),
    "mem": (),
    "disk": ("device", "path", "fstype"),
    "net": ("interface",),
}

# The cpu tag every series must carry: the aggregate is one series per field, and a
# per-core series would carry ``cpu0``, ``cpu1`` and so on (plan 0.4.4 excludes them).
_CPU_AGGREGATE_TAG = "cpu-total"

# The fields whose value is a percentage of a whole, so a chart read has to answer a
# number inside 0..100 (plan 0.4.2). Everything else a family carries is a byte count, a
# rate or a counter, none of which can go below zero.
_PERCENT_FIELDS: dict[str, frozenset[str]] = {
    "cpu": frozenset({"usage_user", "usage_system", "usage_idle", "usage_iowait", "usage_steal"}),
    "mem": frozenset({"used_percent", "swap_used_percent"}),
    "disk": frozenset({"used_percent"}),
    "net": frozenset(),
}

# The root filesystem the disk rule reads and the interface the simulated hosts' traffic
# crosses (plan 0.4.6, 0.10.1), so a bare "some series came back" cannot pass.
_ROOT_FILESYSTEM = "/"
_HOST_INTERFACE = "eth0"

# The row's tolerance for the cadence the agent reports (plan 0.10.2 row 1): a
# 30-second promise measured at 30 s +/-2 s.
_CADENCE_TOLERANCE_SECONDS = 2.0

# The band one live interval has to fall in. The agent jitters each cycle by up to a
# second, so a value inside this band is one jittered cycle while a value outside it is
# not jitter at all: below two thirds of an interval is a report counted twice, above one
# and a half is a report missed.
_MIN_DELTA_SECONDS = REPORT_INTERVAL_SECONDS * 2 / 3
_MAX_DELTA_SECONDS = REPORT_INTERVAL_SECONDS * 3 / 2

# How long the live cadence window runs: five report intervals. Four comparable intervals
# is what a mean needs to be a measurement rather than one sample, and the count test
# reads the first three intervals of the same window, so the module polls the fleet once
# for both.
_LIVE_WINDOW_INTERVALS = 5
_LIVE_WINDOW_SECONDS = _LIVE_WINDOW_INTERVALS * REPORT_INTERVAL_SECONDS
_COUNT_WINDOW_INTERVALS = 3
_COUNT_WINDOW_SECONDS = _COUNT_WINDOW_INTERVALS * REPORT_INTERVAL_SECONDS

# The reports a count window of three intervals carries, and how far either side of it the
# observed count may sit: a report landing on a window edge may be observed once in one
# window and not in the next.
_COUNT_WINDOW_EXPECTED = _COUNT_WINDOW_SECONDS // REPORT_INTERVAL_SECONDS
_COUNT_TOLERANCE = 1

# How often the fleet is read during the live window. A report lands every 30 s, so a
# two-second poll cannot miss a value of ``last_report_at`` while keeping the read cheap.
_POLL_INTERVAL_SECONDS = 2.0

# The window the stored cross-check is asked for: the trailing fifteen minutes, which the
# server answers from the raw bucket (plan 0.4.4) and which holds the live window the
# spacing is measured over.
_STORED_LOOKBACK = "-15m"

# A host past 1.5 report intervals is ``degraded`` (plan 0.4.6). support.py derives the
# bound a silent host has for going ``down``; the degraded bound is the same shape.
_DEGRADED_AFTER_INTERVALS = 1.5


@dataclass(frozen=True, slots=True)
class ReportObservation:
    """One fleet read: when it was taken and what it showed for one host."""

    seen_at: datetime
    last_report_at: datetime | None
    status: str


def _degraded_bound_seconds(interval_seconds: int = REPORT_INTERVAL_SECONDS) -> float:
    """Seconds a silent host may serve before the sweep has marked it ``degraded``.

    The threshold is 1.5 report intervals and the sweep ticks every 15 s (plan 0.7.4), so
    the bound covers the threshold plus two ticks: the one that may have just run and the
    one that observes it.
    """
    return _DEGRADED_AFTER_INTERVALS * float(interval_seconds) + 2.0 * float(LIVENESS_TICK_SECONDS)


def _fleet_rows(admin: Any) -> list[dict[str, Any]]:
    """Return every host row ``GET /api/v1/hosts`` answers."""
    return [dict(row) for row in admin.get("/hosts")]


def _seeded_host(admin: Any, name: str) -> dict[str, Any]:
    """Return one seeded host's fleet row by name."""
    for host in _fleet_rows(admin):
        if host["name"] == name:
            return host
    raise AssertionError(f"GET /api/v1/hosts holds no host named {name!r}")


def _host_summary(admin: Any, host_id: str) -> dict[str, Any]:
    """Return one host's detail summary, by id."""
    return dict(admin.get(f"/hosts/{host_id}")["host"])


def _last_report_at(admin: Any, host_id: str) -> datetime:
    """Return one host's last accepted report instant, which the API always sets."""
    recorded = _host_summary(admin, host_id)["last_report_at"]
    assert recorded, f"GET /api/v1/hosts/{host_id} carries no last_report_at"
    return parse_iso(str(recorded))


def _observe_fleet(admin: Any, *, seconds: float) -> dict[str, list[ReportObservation]]:
    """Poll ``GET /api/v1/hosts`` for ``seconds`` and record what each seeded host showed.

    One fleet read per poll observes the three hosts together, so the count and the
    cadence measurement share a single window. The window is closed by a poll rather than
    by a sleep, so nothing waits out a fixed delay.
    """
    started = utc_now()
    seen: dict[str, list[ReportObservation]] = {name: [] for name in SEEDED_HOSTS}

    def poll() -> bool:
        seen_at = utc_now()
        for row in _fleet_rows(admin):
            name = str(row.get("name"))
            if name not in seen:
                continue
            last = row.get("last_report_at")
            seen[name].append(
                ReportObservation(
                    seen_at=seen_at,
                    last_report_at=parse_iso(str(last)) if last else None,
                    status=str(row.get("status")),
                )
            )
        return (seen_at - started).total_seconds() >= seconds

    wait_for(
        poll,
        timeout=seconds + 4 * _POLL_INTERVAL_SECONDS + 30.0,
        interval=_POLL_INTERVAL_SECONDS,
        what=f"{seconds:.0f}s of live last_report_at readings from GET /api/v1/hosts",
    )
    return seen


def _report_sequence(
    observations: list[ReportObservation], *, until: datetime | None = None
) -> list[tuple[datetime, datetime]]:
    """Return ``(first_seen, last_report_at)`` for every report the readings show.

    A fleet row carries only the newest ``last_report_at`` the backend recorded, so a
    value that changed between two polls is a report that landed in between.
    """
    sequence: list[tuple[datetime, datetime]] = []
    for observation in observations:
        if until is not None and observation.seen_at > until:
            break
        if observation.last_report_at is None:
            continue
        if sequence and sequence[-1][1] == observation.last_report_at:
            continue
        sequence.append((observation.seen_at, observation.last_report_at))
    return sequence


def _reports_landed(observations: list[ReportObservation], *, within: float) -> int:
    """Count the reports that landed in the first ``within`` seconds of a window.

    The window's first value is whatever was on record when it opened, so the reports
    inside the window are the values after it.
    """
    assert observations, "the live window recorded no reading at all"
    cutoff = observations[0].seen_at + timedelta(seconds=within)
    return max(len(_report_sequence(observations, until=cutoff)) - 1, 0)


def _cadence_deltas(observations: list[ReportObservation]) -> tuple[list[float], int]:
    """Return the intervals between consecutive reports, plus how many were skipped.

    An interval is skipped when the host was not ``up`` at a reading inside it. A host
    restarted or unreachable in the middle of an interval leaves a gap that is downtime
    rather than a missed cadence, and the liveness contract — a host silent for three
    intervals is ``down`` (plan 0.4.6) — is what owns that gap. On a host that reported
    continuously, every interval is judged.
    """
    marks: list[int] = []
    values: list[datetime] = []
    for index, observation in enumerate(observations):
        if observation.last_report_at is None:
            continue
        if values and values[-1] == observation.last_report_at:
            continue
        values.append(observation.last_report_at)
        marks.append(index)
    deltas: list[float] = []
    skipped = 0
    for (start_index, start_value), (end_index, end_value) in itertools.pairwise(
        zip(marks, values, strict=True)
    ):
        span = observations[start_index : end_index + 1]
        if any(observation.status != "up" for observation in span):
            skipped += 1
            continue
        deltas.append((end_value - start_value).total_seconds())
    return deltas, skipped


def _metric_payload(
    admin: Any, host_id: str, *, family: str, lookback: str, until: str | None = None
) -> dict[str, Any]:
    """Return one metric family of one host over a window, at the server's resolution."""
    params: dict[str, Any] = {"family": family, "from": lookback}
    if until is not None:
        params["to"] = until
    return dict(admin.get(f"/hosts/{host_id}/metrics", params=params))


def _field_instants(payload: dict[str, Any], field: str) -> list[datetime]:
    """Return the sample instants of the series that plots ``field``, oldest first.

    The cpu family answers one series per field under the single ``cpu=cpu-total`` tag,
    which is the family the gap and spacing assertions read.
    """
    for entry in payload["series"]:
        if entry["field"] == field:
            return sorted(parse_iso(str(point[0])) for point in entry["points"])
    return []


def _intervals(instants: list[datetime]) -> list[float]:
    """Return the gaps between consecutive sample instants."""
    ordered = sorted(instants)
    return [(later - earlier).total_seconds() for earlier, later in itertools.pairwise(ordered)]


def _assert_point(family: str, field: str, point: Any) -> None:
    """Assert one chart point is a ``[timestamp, number]`` pair inside its field's range.

    A percentage field is a share of a whole and cannot leave 0..100 (plan 0.4.2);
    everything else a family carries — a byte count, a rate, a counter — cannot go below
    zero. A value outside those ranges is a sample no sensor produced.
    """
    assert isinstance(point, list) and len(point) == 2, (
        f"{family} series {field!r} carries {point!r}; the contract is a two-element "
        "[timestamp, value] pair"
    )
    stamp, value = point
    assert isinstance(stamp, str) and stamp, f"{family} {field} point carries timestamp {stamp!r}"
    parse_iso(stamp)
    assert isinstance(value, (int, float)) and not isinstance(value, bool), (
        f"{family} {field} point carries value {value!r}; the contract is a JSON number"
    )
    if field in _PERCENT_FIELDS[family]:
        assert 0.0 <= value <= 100.0, (
            f"{family} {field} reads {value}, outside the 0..100 a percentage field is"
        )
    else:
        assert value >= 0.0, f"{family} {field} reads {value}, below the zero it cannot cross"


@pytest.fixture(scope="module")
def live_reports(admin: Any) -> dict[str, list[ReportObservation]]:
    """Five report intervals of live ``last_report_at`` readings for the seeded hosts.

    Read once for the module, so the count of reports and the interval between them are
    two readings of the same window of the same fleet rather than two separate waits.
    """
    return _observe_fleet(admin, seconds=_LIVE_WINDOW_SECONDS)


def test_three_hosts_report_and_are_up(admin: Any) -> None:
    """The fleet is the three seeded hosts, every one ``up`` and recently reported."""
    rows = {str(row["name"]): dict(row) for row in _fleet_rows(admin)}
    assert set(rows) == set(SEEDED_HOSTS), (
        f"GET /api/v1/hosts answered {sorted(rows)}; the fleet the row reads is the three "
        "hosts the seed job created, and the suite deletes every host it enrols"
    )
    for name in SEEDED_HOSTS:
        host = rows[name]
        assert host["status"] == "up", f"{name} is {host['status']!r}, not 'up'"
        assert host["agent_version"], f"{name} reported no agent_version"
        assert host["last_report_at"], f"{name} has no last_report_at on record"
        age = (utc_now() - parse_iso(str(host["last_report_at"]))).total_seconds()
        # The agent jitters every cycle by up to a second and reports the interval that
        # cycle actually used (plan 0.4.2), which the backend stores and the host header
        # shows as measured drift, so the stored figure is never a constant.
        cadence = host["report_interval_seconds"]
        print(f"MEASURE {name} last-report age: {age:.1f}s at a reported cadence of {cadence}s")
        assert age <= 2 * REPORT_INTERVAL_SECONDS, (
            f"{name}'s last report is {age:.0f}s old; an agent reporting every "
            f"{REPORT_INTERVAL_SECONDS}s is at most two intervals behind"
        )
        assert (
            REPORT_INTERVAL_SECONDS - REPORT_INTERVAL_JITTER_SECONDS
            <= cadence
            <= REPORT_INTERVAL_SECONDS + REPORT_INTERVAL_JITTER_SECONDS
        ), (
            f"{name} reports a {cadence}s cadence; the request fixes "
            f"{REPORT_INTERVAL_SECONDS}s and the agent jitters each cycle by "
            f"+/-{REPORT_INTERVAL_JITTER_SECONDS}s, so the figure it stores sits in "
            f"[{REPORT_INTERVAL_SECONDS - REPORT_INTERVAL_JITTER_SECONDS}, "
            f"{REPORT_INTERVAL_SECONDS + REPORT_INTERVAL_JITTER_SECONDS}]"
        )
        open_alerts = host["open_alerts"]
        assert isinstance(open_alerts, int) and open_alerts >= 0, (
            f"{name} carries open_alerts {open_alerts!r}; the fleet row counts them"
        )


def test_report_count_grows_by_about_six_every_three_minutes(
    live_reports: dict[str, list[ReportObservation]],
) -> None:
    """Each host lands about six reports per three minutes, counted off ``last_report_at``.

    The count is the reports the fleet row's ``last_report_at`` moved through inside the
    window, not the samples a chart happens to hold, so a report the store lost still
    counts as a report the control plane accepted.
    """
    low = _COUNT_WINDOW_EXPECTED - _COUNT_TOLERANCE
    high = _COUNT_WINDOW_EXPECTED + _COUNT_TOLERANCE
    for name, observations in live_reports.items():
        landed = _reports_landed(observations, within=_COUNT_WINDOW_SECONDS)
        per_three_minutes = landed * (3 * 60.0) / _COUNT_WINDOW_SECONDS
        print(
            f"MEASURE {name} reports landed in {_COUNT_WINDOW_SECONDS:.0f}s: {landed} "
            f"(~{per_three_minutes:.1f} per 3 minutes, bound {low}..{high})"
        )
        assert low <= landed <= high, (
            f"{name} landed {landed} reports in {_COUNT_WINDOW_SECONDS:.0f}s; a "
            f"{REPORT_INTERVAL_SECONDS}s cadence lands {_COUNT_WINDOW_EXPECTED} and the row "
            f"reads that as about six per three minutes, so the band is {low}..{high}"
        )


def test_inter_report_interval_is_thirty_seconds_within_two_seconds(
    admin: Any, live_reports: dict[str, list[ReportObservation]]
) -> None:
    """The measured inter-report interval is 30 s +/-2 s, live and in the stored series.

    The live half judges the intervals between the reports the control plane recorded
    arriving; the stored half asks the time-series store for the same span and compares
    its sample spacing by mean. Both are measured inside one continuous reporting run, so
    a series that also holds a stack restart's gap cannot move either figure.
    """
    low = REPORT_INTERVAL_SECONDS - _CADENCE_TOLERANCE_SECONDS
    high = REPORT_INTERVAL_SECONDS + _CADENCE_TOLERANCE_SECONDS
    for name, observations in live_reports.items():
        deltas, skipped = _cadence_deltas(observations)
        assert len(deltas) >= 3, (
            f"{name} showed {len(deltas)} comparable intervals in a "
            f"{_LIVE_WINDOW_SECONDS:.0f}s window ({skipped} skipped because the host was not "
            f"'up' inside them); a {REPORT_INTERVAL_SECONDS}s cadence produces "
            f"{_LIVE_WINDOW_INTERVALS - 1}"
        )
        mean, _ = print_measurement(
            f"{name} live inter-report delta",
            deltas,
            bound=(
                f"{REPORT_INTERVAL_SECONDS}s +/-{_CADENCE_TOLERANCE_SECONDS:g}s mean, every "
                f"interval in [{_MIN_DELTA_SECONDS:g}s, {_MAX_DELTA_SECONDS:g}s]"
            ),
        )
        if skipped:
            print(
                f"MEASURE {name} cadence: {skipped} interval(s) skipped because the host was "
                "not 'up' inside them"
            )
        assert low <= mean <= high, (
            f"{name}'s measured report interval averages {mean:.2f}s over {len(deltas)} "
            f"intervals, outside the {REPORT_INTERVAL_SECONDS}s +/-{_CADENCE_TOLERANCE_SECONDS:g}s "
            "the row asserts"
        )
        assert min(deltas) >= _MIN_DELTA_SECONDS, (
            f"{name} reported twice {min(deltas):.2f}s apart; nothing shorter than "
            f"{_MIN_DELTA_SECONDS:g}s is one jittered cycle of a {REPORT_INTERVAL_SECONDS}s cadence"
        )
        assert max(deltas) <= _MAX_DELTA_SECONDS, (
            f"{name} went {max(deltas):.2f}s between reports; nothing longer than "
            f"{_MAX_DELTA_SECONDS:g}s is one jittered cycle of a "
            f"{REPORT_INTERVAL_SECONDS}s cadence, so a report was missed"
        )

        # The store's own account of the same span: the samples it holds between the first
        # and the last reading of the live window. Only the points inside the window are
        # measured, so samples written before a restart of the stack cannot enter it.
        host_id = str(_seeded_host(admin, name)["id"])
        started, ended = observations[0].seen_at, observations[-1].seen_at
        stored = _metric_payload(
            admin, host_id, family="cpu", lookback=_STORED_LOOKBACK, until=iso(utc_now())
        )
        assert stored["resolution"] == "raw", (
            f"a {_STORED_LOOKBACK} window answered resolution {stored['resolution']!r}; the "
            "resolution rule reads raw up to six hours"
        )
        instants = [
            instant
            for instant in _field_instants(stored, _FAMILY_FIELD["cpu"])
            if started <= instant <= ended
        ]
        gaps = _intervals(instants)
        assert len(gaps) >= 2, (
            f"{name}'s stored cpu series holds {len(instants)} sample(s) inside the live "
            f"window and {len(gaps)} comparable interval(s); the store is not keeping up "
            "with the reports the fleet row shows"
        )
        stored_mean, _ = print_measurement(
            f"{name} stored cpu sample spacing",
            gaps,
            bound=f"{REPORT_INTERVAL_SECONDS}s +/-{_CADENCE_TOLERANCE_SECONDS:g}s mean over "
            "the live window",
        )
        assert low <= stored_mean <= high, (
            f"{name}'s stored cpu samples average {stored_mean:.2f}s apart over {len(gaps)} "
            f"intervals inside the live window, outside the "
            f"{REPORT_INTERVAL_SECONDS}s +/-{_CADENCE_TOLERANCE_SECONDS:g}s the row asserts"
        )
        difference = abs(stored_mean - mean)
        print(
            f"MEASURE {name} cadence agreement: live {mean:.2f}s, stored "
            f"{stored_mean:.2f}s, difference {difference:.2f}s of "
            f"+/-{_CADENCE_TOLERANCE_SECONDS:g}s"
        )
        assert difference <= _CADENCE_TOLERANCE_SECONDS, (
            f"{name}'s live cadence averages {mean:.2f}s while the store's samples average "
            f"{stored_mean:.2f}s apart: {difference:.2f}s of disagreement over the same span"
        )


def test_metrics_endpoint_returns_all_four_families(admin: Any) -> None:
    """A one-hour window answers usable raw series for cpu, mem, disk and net."""
    host = _seeded_host(admin, "sim-host-a")
    for family, required_field in _FAMILY_FIELD.items():
        payload = _metric_payload(admin, str(host["id"]), family=family, lookback="-1h")
        assert payload["resolution"] == "raw", (
            f"a one-hour {family} window answered resolution {payload['resolution']!r}; the "
            "resolution rule reads raw up to six hours"
        )
        series = payload["series"]
        assert series, f"{family} answered no series for a host that reports"
        fields = {entry["field"] for entry in series}
        assert required_field in fields, (
            f"{family} answered {sorted(fields)}, none of them {required_field!r}"
        )
        for entry in series:
            tag = entry["tag"]
            for column in _FAMILY_TAGS[family]:
                assert tag.get(column), (
                    f"{family} series {entry['field']!r} carries tags {sorted(tag)}, none of "
                    f"them {column!r}"
                )
            assert entry["points"], f"{family} series {entry['field']!r} carries no points"
            for point in entry["points"]:
                _assert_point(family, str(entry["field"]), point)
        print(
            f"MEASURE {family} series over 1h: {len(series)} series, "
            f"{sorted(fields)}, {sum(len(entry['points']) for entry in series)} points"
        )

    cpu_tags = {
        entry["tag"].get("cpu")
        for entry in _metric_payload(admin, str(host["id"]), family="cpu", lookback="-1h")["series"]
    }
    assert cpu_tags == {_CPU_AGGREGATE_TAG}, (
        f"the cpu chart carries the tag set {sorted(str(tag) for tag in cpu_tags)}; the "
        f"request fixes one whole-host aggregate series per field under "
        f"{_CPU_AGGREGATE_TAG!r} and plan 0.4.4 excludes the per-core ones"
    )
    disk_paths = {
        entry["tag"].get("path")
        for entry in _metric_payload(admin, str(host["id"]), family="disk", lookback="-1h")[
            "series"
        ]
    }
    assert _ROOT_FILESYSTEM in disk_paths, (
        f"the disk chart's series mount {sorted(str(path) for path in disk_paths)}, none of "
        f"them {_ROOT_FILESYSTEM!r}, which is the filesystem the disk rule evaluates"
    )
    net_interfaces = {
        entry["tag"].get("interface")
        for entry in _metric_payload(admin, str(host["id"]), family="net", lookback="-1h")["series"]
    }
    assert _HOST_INTERFACE in net_interfaces, (
        f"the net chart's series name {sorted(str(name) for name in net_interfaces)}, none "
        f"of them {_HOST_INTERFACE!r}, which is the interface the simulated host's traffic "
        "crosses"
    )


def test_resolution_is_chosen_server_side(admin: Any) -> None:
    """The window alone chooses the bucket, and a client-supplied step changes nothing."""
    host = _seeded_host(admin, "sim-host-a")
    expected = {"-1h": "raw", "-7d": "5m", "-40d": "1h"}
    observed: dict[str, str] = {}
    for lookback, resolution in expected.items():
        payload = _metric_payload(admin, str(host["id"]), family="mem", lookback=lookback)
        observed[lookback] = str(payload["resolution"])
        assert payload["resolution"] == resolution, (
            f"a {lookback} window answered resolution {payload['resolution']!r}; plan 0.4.4 "
            f"reads raw up to six hours, the five-minute rollup up to 30 days and the hourly "
            f"one beyond that, so this window is {resolution!r}"
        )
    print(f"MEASURE resolutions chosen for -1h/-7d/-40d: {observed}")

    # The route declares family, from and to and no step, so FastAPI discards the extra
    # parameter: no client can pull a month of 30-second samples by asking for them.
    stepped = dict(
        admin.get(
            f"/hosts/{host['id']}/metrics",
            params={"family": "mem", "from": "-7d", "step": "1s"},
        )
    )
    assert stepped["resolution"] == observed["-7d"], (
        f"a 7 d request carrying step=1s answered resolution {stepped['resolution']!r} where "
        f"the same window without it answers {observed['-7d']!r}; the server chooses the "
        "bucket and ignores step"
    )


def test_silent_agent_marks_host_degraded_then_down_with_open_interval(
    admin: Any, scripted_host: Any
) -> None:
    """A host whose agent stops is ``degraded``, then ``down`` with an open interval.

    The row's negative case. Silence becomes a status the fleet list reads rather than a
    chart that keeps its last value: the host carries an open ``down`` interval, and the
    store holds no sample for the silence. That absence is what the dashboard renders as
    its "stopped reporting" notice (plan 0.7.5); the wording is the frontend's, so this
    suite asserts the absence itself.
    """
    agent = scripted_host("e2e-ingest-silent")
    agent.report(hostname=agent.name)
    wait_for(
        lambda: _host_summary(admin, agent.host_id)["status"] == "up",
        timeout=2 * REPORT_INTERVAL_SECONDS,
        interval=1.0,
        what=f"{agent.name} to come up on its first accepted report",
    )
    last_report = _last_report_at(admin, agent.host_id)

    degraded_bound = _degraded_bound_seconds()
    wait_for(
        lambda: _host_summary(admin, agent.host_id)["status"] == "degraded",
        timeout=degraded_bound + 2 * _POLL_INTERVAL_SECONDS,
        interval=_POLL_INTERVAL_SECONDS,
        what=(
            f"{agent.name} to be marked degraded at {_DEGRADED_AFTER_INTERVALS:g} report "
            "intervals of silence"
        ),
    )
    degraded_after = (utc_now() - last_report).total_seconds()
    print(
        f"MEASURE {agent.name} marked degraded {degraded_after:.0f}s after its last report "
        f"(bound {degraded_bound:.0f}s)"
    )
    assert degraded_after <= degraded_bound, (
        f"{agent.name} was marked degraded {degraded_after:.0f}s after its last report; the "
        f"liveness sweep's {_DEGRADED_AFTER_INTERVALS:g}-interval threshold plus its "
        f"{LIVENESS_TICK_SECONDS}s tick bounds it at {degraded_bound:.0f}s"
    )

    down_bound = liveness_bound_seconds()
    wait_for(
        lambda: _host_summary(admin, agent.host_id)["status"] == "down",
        timeout=down_bound + 2 * _POLL_INTERVAL_SECONDS,
        interval=_POLL_INTERVAL_SECONDS,
        what=(
            f"{agent.name} to be marked down after {DOWN_AFTER_INTERVALS} report intervals of "
            "silence"
        ),
    )
    down_after = (utc_now() - last_report).total_seconds()
    print(
        f"MEASURE {agent.name} marked down {down_after:.0f}s after its last report "
        f"(bound {down_bound:.0f}s)"
    )
    assert down_after <= down_bound, (
        f"{agent.name} was marked down {down_after:.0f}s after its last report; "
        f"{DOWN_AFTER_INTERVALS} report intervals plus the sweep's "
        f"{LIVENESS_TICK_SECONDS}s tick bounds it at {down_bound:.0f}s"
    )

    stalled = _last_report_at(admin, agent.host_id)
    assert stalled == last_report, (
        f"{agent.name}'s last_report_at moved from {iso(last_report)} to {iso(stalled)} while "
        "its agent had stopped reporting"
    )
    down_rows = [dict(row) for row in admin.get("/hosts", params={"status": "down"})]
    assert agent.host_id in {str(row["id"]) for row in down_rows}, (
        f"GET /api/v1/hosts?status=down answered {[row['name'] for row in down_rows]}, which "
        f"does not hold {agent.name!r} while it is down"
    )

    uptime = dict(admin.get("/uptime", params={"host_id": agent.host_id, "from": "-1h"}))
    open_down = [
        interval
        for interval in uptime["intervals"]
        if interval["status"] == "down" and interval["ended_at"] is None
    ]
    assert open_down, (
        f"{agent.name} is down but GET /api/v1/uptime holds no open down interval: "
        f"{uptime['intervals']}"
    )
    assert uptime["totals"]["down_seconds"] > 0, (
        f"the downtime total stayed at {uptime['totals']['down_seconds']} after the down "
        "interval opened"
    )

    stored = _metric_payload(admin, agent.host_id, family="cpu", lookback="-1h")
    assert stored["resolution"] == "raw", (
        f"a one-hour window answered resolution {stored['resolution']!r}; the resolution rule "
        "reads raw up to six hours"
    )
    instants = _field_instants(stored, _FAMILY_FIELD["cpu"])
    assert instants, f"{agent.name} reported nothing that reached the store"
    newest = instants[-1]
    silence = (utc_now() - newest).total_seconds()
    print(f"MEASURE {agent.name} chart gap: newest sample {silence:.0f}s old")
    assert newest <= last_report + timedelta(seconds=REPORT_INTERVAL_SECONDS), (
        f"the newest stored sample is {newest.isoformat()}, more than one report interval "
        f"after the last report ({last_report.isoformat()}) the agent ever sent"
    )
    late = [
        instant
        for instant in instants
        if instant > last_report + timedelta(seconds=REPORT_INTERVAL_SECONDS)
    ]
    assert not late, (
        f"the store holds {len(late)} sample(s) after {agent.name}'s agent stopped reporting: "
        "the segment of the chart the host was silent for is a gap, not zeros"
    )
    assert silence >= DOWN_AFTER_INTERVALS * REPORT_INTERVAL_SECONDS, (
        f"the newest sample is only {silence:.0f}s old, so the chart cannot be showing the "
        f"silence of {DOWN_AFTER_INTERVALS} intervals the host spent going down"
    )


def test_recovered_agent_returns_host_to_up_and_closes_interval(
    admin: Any, scripted_host: Any
) -> None:
    """One accepted report after a silence closes the down interval and returns the host up.

    The closing half of the row's negative case: the interval the silence opened is now
    ended, a new report has landed, and an open ``up`` interval follows it. The host this
    test enrols is deleted when it ends, so nothing is left for another module to read.
    """
    agent = scripted_host("e2e-ingest-recovery")
    agent.report(hostname=agent.name)
    wait_for(
        lambda: _host_summary(admin, agent.host_id)["status"] == "up",
        timeout=2 * REPORT_INTERVAL_SECONDS,
        interval=1.0,
        what=f"{agent.name} to come up on its first accepted report",
    )
    last_report = _last_report_at(admin, agent.host_id)

    down_bound = liveness_bound_seconds()
    wait_for(
        lambda: _host_summary(admin, agent.host_id)["status"] == "down",
        timeout=down_bound + 2 * _POLL_INTERVAL_SECONDS,
        interval=_POLL_INTERVAL_SECONDS,
        what=(
            f"{agent.name} to be marked down after {DOWN_AFTER_INTERVALS} report intervals of "
            "silence"
        ),
    )
    open_before = [
        interval
        for interval in admin.get("/uptime", params={"host_id": agent.host_id, "from": "-1h"})[
            "intervals"
        ]
        if interval["status"] == "down" and interval["ended_at"] is None
    ]
    assert open_before, (
        f"{agent.name} is down but GET /api/v1/uptime holds no open down interval to close"
    )

    resumed_at = utc_now()
    agent.report(hostname=agent.name)
    wait_for(
        lambda: _host_summary(admin, agent.host_id)["status"] == "up",
        timeout=REPORT_INTERVAL_SECONDS,
        interval=1.0,
        what=f"{agent.name} to come back up when its reports resume",
    )
    recovery = (utc_now() - resumed_at).total_seconds()
    print(
        f"MEASURE {agent.name} returned to 'up' {recovery:.1f}s after a report resumed "
        f"(bound {REPORT_INTERVAL_SECONDS}s)"
    )
    assert recovery <= REPORT_INTERVAL_SECONDS, (
        f"{agent.name} took {recovery:.1f}s to return to 'up' after its agent resumed; one "
        "accepted report is what closes the interval (plan 0.7.4), so it cannot take longer "
        f"than one report interval of {REPORT_INTERVAL_SECONDS}s"
    )

    intervals = admin.get("/uptime", params={"host_id": agent.host_id, "from": "-1h"})["intervals"]
    closed = [interval for interval in intervals if interval["status"] == "down"]
    assert closed, f"no down interval is recorded for {agent.name}: {intervals}"
    assert all(interval["ended_at"] for interval in closed), (
        f"the down interval stayed open after reports resumed: {closed}"
    )
    assert any(
        interval["status"] == "up" and interval["ended_at"] is None for interval in intervals
    ), f"no open up interval follows the down interval: {intervals}"

    resumed = _last_report_at(admin, agent.host_id)
    print(
        f"MEASURE {agent.name} new report landed {(resumed - last_report).total_seconds():.0f}s "
        "after its last, which ended the silence"
    )
    assert resumed > last_report, (
        f"{agent.name}'s last_report_at is still {iso(resumed)} after a report was accepted; "
        "the silence was never ended"
    )
