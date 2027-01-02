"""Unit tests for the Flux rollup task definitions in ``app.influx.tasks``.

The eight assertions of the module docstring are mirrored here one test each, in the
same order: the pure-import contract, the two definitions and their schedule values,
the exact rendered body, the absence of any baked-in bucket name, the body's shape
guards, the validation errors for missing buckets, the brace balance, and the validation
errors for an organisation Flux cannot carry.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from app.influx.tasks import (
    FIVE_MINUTES_TO_1H,
    MEASUREMENTS,
    RAW_TO_5M,
    TASK_DEFINITIONS,
    TaskDefinition,
)
from app.schemas.common import AppError, ErrorCode

BUCKETS = {"raw": "fleetview_raw", "5m": "fleetview_5m", "1h": "fleetview_1h"}
OTHER_BUCKETS = {"raw": "site_raw", "5m": "site_rollup_5m", "1h": "site_rollup_1h"}
ORG = "fleetview"

# The rendered bodies byte for byte, spelled out rather than rebuilt from the module's
# own constants, so a change to the template fails here instead of agreeing with itself.
# The look-back is one duration literal per task equal to its ``every``, so the range
# starts on the epoch grid at the scheduled instant and covers the last complete window;
# Flux supports neither duration + duration nor duration - duration, so
# ``-task.every - 1m`` fails every run with "duration is not Subtractable". Each
# ``aggregateWindow`` labels its result with the window's start, so the stored point
# carries the timestamp of the window it summarises.
EXPECTED_RAW_TO_5M = (
    'option task = {name: "raw_to_5m", every: 5m, offset: 1m}\n'
    "\n"
    'from(bucket: "fleetview_raw")\n'
    "    |> range(start: -5m)\n"
    '    |> filter(fn: (r) => r._measurement == "cpu" or r._measurement == "mem" or '
    'r._measurement == "disk" or r._measurement == "net")\n'
    '    |> aggregateWindow(every: 5m, fn: mean, timeSrc: "_start", createEmpty: false)\n'
    '    |> to(bucket: "fleetview_5m", org: "fleetview")'
)
EXPECTED_5M_TO_1H = (
    'option task = {name: "5m_to_1h", every: 1h, offset: 5m}\n'
    "\n"
    'from(bucket: "fleetview_5m")\n'
    "    |> range(start: -1h)\n"
    '    |> filter(fn: (r) => r._measurement == "cpu" or r._measurement == "mem" or '
    'r._measurement == "disk" or r._measurement == "net")\n'
    '    |> aggregateWindow(every: 1h, fn: mean, timeSrc: "_start", createEmpty: false)\n'
    '    |> to(bucket: "fleetview_1h", org: "fleetview")'
)
EXPECTED_BODIES = (EXPECTED_RAW_TO_5M, EXPECTED_5M_TO_1H)

# Organisations Flux cannot carry: each would be interpolated into the unescaped
# ``to(bucket: ..., org: "...")`` literal as it stands.
_UNRENDERABLE_ORGS = [
    pytest.param('acme"org', id="double-quote"),
    pytest.param("acme\\org", id="backslash"),
    pytest.param("acme org", id="space"),
    pytest.param("acme\norg", id="newline"),
    pytest.param("o" * 65, id="65-characters"),
]

# Organisations that render to nothing: refused before any body is built.
_BLANK_ORGS = [
    pytest.param("", id="empty"),
    pytest.param("   ", id="spaces"),
    pytest.param("\t", id="tab"),
]

# One Flux duration literal and its length in nanoseconds, for the lookback == every check.
_FLUX_DURATION = re.compile(r"(?P<count>\d+)(?P<unit>ns|us|ms|s|m|h|d|w)")
_UNIT_NANOSECONDS = {
    "ns": 1,
    "us": 1_000,
    "ms": 1_000_000,
    "s": 1_000_000_000,
    "m": 60 * 1_000_000_000,
    "h": 3_600 * 1_000_000_000,
    "d": 86_400 * 1_000_000_000,
    "w": 604_800 * 1_000_000_000,
}


def _duration_ns(literal: str) -> int:
    """Return one Flux duration literal in nanoseconds, rejecting anything compound."""
    match = _FLUX_DURATION.fullmatch(literal)
    assert match is not None, f"{literal!r} is not a single Flux duration literal"
    return int(match["count"]) * _UNIT_NANOSECONDS[match["unit"]]


def test_import_needs_no_environment_and_pulls_in_no_client_or_settings() -> None:
    """Assertion 1: importing the module needs no configuration and stays pure."""
    backend_root = Path(__file__).resolve().parents[2]
    environment = {
        key: value for key, value in os.environ.items() if not key.startswith("FLEETVIEW_")
    }
    script = (
        "import sys\n"
        "import app.influx.tasks as tasks\n"
        "assert 'influxdb_client' not in sys.modules, 'imported influxdb_client'\n"
        "assert 'app.settings' not in sys.modules, 'imported app.settings'\n"
        "print(len(tasks.TASK_DEFINITIONS))\n"
    )
    result = subprocess.run(  # noqa: S603 - fixed argv against this interpreter, no shell
        [sys.executable, "-c", script],
        cwd=backend_root,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "2"


def test_definitions_hold_the_two_tasks_in_rollup_order() -> None:
    """Assertion 2: two definitions, raw_to_5m first, with the plan's schedule values."""
    assert all(isinstance(definition, TaskDefinition) for definition in TASK_DEFINITIONS)
    assert [definition.name for definition in TASK_DEFINITIONS] == [RAW_TO_5M, FIVE_MINUTES_TO_1H]
    assert TASK_DEFINITIONS[0].name == "raw_to_5m"
    assert TASK_DEFINITIONS[1].name == "5m_to_1h"

    first, second = TASK_DEFINITIONS
    assert (first.every, first.offset, first.window) == ("5m", "1m", "5m")
    assert (first.source_key, first.target_key) == ("raw", "5m")
    assert (second.every, second.offset, second.window) == ("1h", "5m", "1h")
    assert (second.source_key, second.target_key) == ("5m", "1h")
    assert MEASUREMENTS == ("cpu", "mem", "disk", "net")


def test_lookback_is_one_duration_literal_equal_to_every() -> None:
    """Assertion 2: the look-back is a single literal equal to ``every``.

    Flux has no duration arithmetic, so the look-back is one literal per definition
    rather than ``-task.every - <offset>``; holding it equal to ``every`` is what starts
    the range on the epoch grid at the scheduled instant instead of a minute or five
    minutes into the previous window.
    """
    assert [definition.lookback for definition in TASK_DEFINITIONS] == ["5m", "1h"]
    for definition in TASK_DEFINITIONS:
        assert _duration_ns(definition.lookback) == _duration_ns(definition.every)
        body = definition.render(BUCKETS, org=ORG)
        assert f"    |> range(start: -{definition.lookback})\n" in body


def test_each_task_ranges_over_its_every_and_labels_points_by_their_window_start() -> None:
    """Assertion 2: aligned range, start-labelled windows, no empty windows.

    ``now()`` in a task is the scheduled instant, which sits on the ``every`` boundary, so
    a range of ``every`` summarises exactly the last complete window; and
    ``timeSrc: "_start"`` stamps each stored point with that window's start rather than
    its stop, which is what lets ``5m_to_1h`` read one whole hour.
    """
    for definition in TASK_DEFINITIONS:
        body = definition.render(BUCKETS, org=ORG)
        assert _duration_ns(definition.lookback) == _duration_ns(definition.every)
        assert f"    |> range(start: -{definition.every})\n" in body
        aggregate = (
            f"    |> aggregateWindow(every: {definition.window}, fn: mean, "
            'timeSrc: "_start", createEmpty: false)'
        )
        assert aggregate in body.splitlines()
        assert 'timeSrc: "_stop"' not in body
        assert "createEmpty: true" not in body


def test_no_rendered_body_uses_duration_arithmetic() -> None:
    """Assertion 2: the regression guard — no body contains the invalid ``-task.every``."""
    for definition in TASK_DEFINITIONS:
        body = definition.render(BUCKETS, org=ORG)
        assert "-task.every" not in body
        assert "task.every" not in body


def test_render_produces_the_exact_flux_body() -> None:
    """Assertion 3: each definition renders its exact Flux task body."""
    rendered = tuple(definition.render(BUCKETS, org=ORG) for definition in TASK_DEFINITIONS)
    assert rendered == EXPECTED_BODIES


def test_render_bakes_in_no_bucket_name() -> None:
    """Assertion 4: other bucket names render verbatim, with no fleetview_ left."""
    for definition, expected in zip(TASK_DEFINITIONS, EXPECTED_BODIES, strict=True):
        body = definition.render(OTHER_BUCKETS, org="acme")
        assert "fleetview_" not in body
        assert body == (
            expected.replace("fleetview_raw", "site_raw")
            .replace("fleetview_5m", "site_rollup_5m")
            .replace("fleetview_1h", "site_rollup_1h")
            .replace('org: "fleetview"', 'org: "acme"')
        )
        assert OTHER_BUCKETS[definition.source_key] in body
        assert OTHER_BUCKETS[definition.target_key] in body


def test_rendered_bodies_keep_the_single_to_and_no_empty_windows() -> None:
    """Assertion 5: one ``to(``, one option record, no empty windows, four measurements."""
    for definition in TASK_DEFINITIONS:
        body = definition.render(BUCKETS, org=ORG)
        assert body.count("to(") == 1
        assert body.count("option task = {") == 1
        assert "createEmpty: false" in body
        assert "createEmpty: true" not in body
        assert "true" not in body
        assert ", true" not in body
        assert 'timeSrc: "_start"' in body
        assert body.count("aggregateWindow(") == 1
        for measurement in ("cpu", "mem", "disk", "net"):
            assert f'r._measurement == "{measurement}"' in body


def test_render_rejects_a_missing_or_blank_bucket_naming_the_key() -> None:
    """Assertion 6: an unusable bucket mapping raises validation_error naming the key."""
    for definition in TASK_DEFINITIONS:
        with pytest.raises(AppError) as missing:
            definition.render({}, org="o")
        assert missing.value.code is ErrorCode.validation_error
        assert definition.source_key in missing.value.message
        assert missing.value.details["bucket_key"] == definition.source_key

        blank = dict(BUCKETS)
        blank[definition.target_key] = "   "
        with pytest.raises(AppError) as blank_error:
            definition.render(blank, org="o")
        assert blank_error.value.code is ErrorCode.validation_error
        assert definition.target_key in blank_error.value.message
        assert blank_error.value.details["bucket_key"] == definition.target_key

        empty_source = dict(BUCKETS)
        empty_source[definition.source_key] = ""
        with pytest.raises(AppError) as blank_source:
            definition.render(empty_source, org="o")
        assert blank_source.value.code is ErrorCode.validation_error
        assert blank_source.value.details["bucket_key"] == definition.source_key


def test_rendered_bodies_have_balanced_braces_and_open_with_the_option_record() -> None:
    """Assertion 7: the brace guard — balanced braces, option record first."""
    for definition, expected in zip(TASK_DEFINITIONS, EXPECTED_BODIES, strict=True):
        body = definition.render(BUCKETS, org=ORG)
        assert body.startswith("option task = {")
        assert body.count("{") == body.count("}")
        assert body.count("(") == body.count(")")
        assert body == expected


@pytest.mark.parametrize("org", _UNRENDERABLE_ORGS)
def test_render_rejects_an_org_flux_cannot_carry_naming_the_task(org: str) -> None:
    """Assertion 8: a malformed org raises validation_error and renders no body."""
    for definition in TASK_DEFINITIONS:
        with pytest.raises(AppError) as excinfo:
            definition.render(BUCKETS, org=org)

        error = excinfo.value
        assert error.code is ErrorCode.validation_error
        assert error.details == {"task": definition.name}
        assert "FLEETVIEW_INFLUX_ORG" in error.message
        assert org not in error.message


@pytest.mark.parametrize("org", _BLANK_ORGS)
def test_render_rejects_a_blank_org_with_validation_error(org: str) -> None:
    """Assertion 8: a whitespace-only org is refused with validation_error."""
    for definition in TASK_DEFINITIONS:
        with pytest.raises(AppError) as excinfo:
            definition.render(BUCKETS, org=org)

        error = excinfo.value
        assert error.code is ErrorCode.validation_error
        assert error.details == {"task": definition.name}
        assert "the organisation is empty" in error.message
