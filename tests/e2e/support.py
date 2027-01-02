"""Shared harness for the end-to-end acceptance suite (plan 0.10.2).

The suite drives the composed stack through its public HTTP and WebSocket contracts and
nothing else: no container runtime, no database connection, no file inside a service.
That is what lets a reviewer run one module on its own against a stack ``make up``
already started, and what keeps the suite usable from a CI runner whose Docker daemon
belongs to the compose job rather than to the tests.

What lives here
---------------
* :class:`StackSettings` and :func:`load_settings` — where every URL and the bootstrap
  login come from.
* :class:`Api` — one authenticated dashboard client over ``/api/v1``, plus the error
  helpers the negative cases read.
* :class:`WsClient` — a synchronous client for the dashboard sockets, built on
  ``websockets``, which is already a runtime dependency of the backend
  (``backend/requirements.txt``), so the suite introduces no new dependency.
* :class:`Mailpit` and :class:`SlackStub` — the two receivers plan 0.10.1 names, read
  through their own HTTP APIs instead of a mailbox or a Slack workspace.
* :class:`ScriptedAgent` and :func:`report_payload` — a host the suite enrols through
  ``POST /api/v1/hosts`` and drives through ``POST /api/v1/agent/reports``.
* :func:`read_scenario` — the ``fixtures/scenarios/*.yaml`` files (plan 0.10.1) read with
  the standard library alone, so a test's values come from the fixture rather than a
  second copy of the numbers.
* :func:`wait_for`, :func:`summarise`, :func:`print_measurement` — the polling and the
  measured-not-asserted timing evidence plan 0.10.2 asks for.

Three decisions worth knowing before reading a module
----------------------------------------------------
**Configuration.** A value is taken from the process environment, then the repository's
``.env``, then ``.env.example`` — the same files an operator's ``make up`` reads, so a
setting compose honoured is a setting the suite honours. ``.env.example`` also supplies
the local stack's bootstrap login rather than a credential written into test code.

**Scenarios are played over the ingest contract.** The composed stack's three simulated
hosts run the ``steady`` scenario; switching a host to ``cpu-spike``, or stopping its
agent, is a reconfiguration of that host's container rather than an HTTP call. For the
rows that need anything other than a steady, always-reporting host — the alert
transitions of row 4, the silence and liveness checks of rows 1 and 9, the topology
staleness check of row 8 — :class:`ScriptedAgent` enrols a host and posts the scenario's
values to ``POST /api/v1/agent/reports``: the same endpoint, payload, sequence key and
rate limit ``fleetview-agent`` uses. Every host the suite enrols is deleted again when
its test ends, so the seeded fleet of three is what the next module reads.

**Timing claims are measured.** :func:`print_measurement` puts a mean and a p95 into the
test output beside the bound that is asserted, which is the evidence plan 0.10.2 asks
for in place of a bare assertion.
"""

from __future__ import annotations

import contextlib
import json
import math
import os
import re
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Self, TypeVar
from urllib.parse import urlencode, urlsplit, urlunsplit

import httpx
from websockets.exceptions import ConnectionClosed
from websockets.sync.client import ClientConnection, connect

__all__ = [
    "API_PREFIX",
    "DOWN_AFTER_INTERVALS",
    "FIXTURES_DIR",
    "LIVENESS_TICK_SECONDS",
    "LOG_CORPUS",
    "REFRESH_COOKIE_NAME",
    "REPORT_INTERVAL_SECONDS",
    "REPO_ROOT",
    "SCENARIOS_DIR",
    "SEEDED_HOSTS",
    "TOPOLOGY_EXPECTED",
    "AgentClient",
    "Api",
    "ApiResponse",
    "Mailpit",
    "Scenario",
    "ScenarioStep",
    "ScriptedAgent",
    "SlackStub",
    "StackSettings",
    "WsClient",
    "WsClosed",
    "WsTimeout",
    "ago",
    "describe_delta",
    "iso",
    "liveness_bound_seconds",
    "load_settings",
    "new_request_id",
    "parse_iso",
    "percentile",
    "print_measurement",
    "read_json",
    "read_scenario",
    "report_payload",
    "seeded_hosts",
    "summarise",
    "utc_now",
    "wait_for",
]

T = TypeVar("T")

REPO_ROOT = Path(__file__).resolve().parents[2]
FIXTURES_DIR = REPO_ROOT / "fixtures"
SCENARIOS_DIR = FIXTURES_DIR / "scenarios"
LOG_CORPUS = FIXTURES_DIR / "log-corpus.ndjson"
TOPOLOGY_EXPECTED = FIXTURES_DIR / "topology-expected.json"

API_PREFIX = "/api/v1"

# The HttpOnly cookie ``POST /auth/login`` sets. A browser presents it automatically on
# every handshake, and it is the second half of what a dashboard socket authenticates
# with: the ticket proves which surface may open, the cookie proves who is opening it
# (``app.api.deps._socket_user``). A socket client outside a browser has to send it.
REFRESH_COOKIE_NAME = "fleetview_refresh"

# The route that trades the refresh cookie for a fresh access token. It is authenticated by
# the cookie alone (``app.api.routes_auth.refresh``), which is why a client whose bearer
# token has expired can still reach it.
_REFRESH_PATH = "/auth/refresh"

# The local stack's published ports (plan 0.10.1), one per service the suite calls: the port
# each answers on when the ``FLEETVIEW_*_HOST_PORT`` key compose interpolates for it is
# absent or blank. A host running several stacks publishes each on its own port through
# that key, because two stacks cannot bind the same port twice, and ``load_settings``
# follows the key rather than these defaults.
DEFAULT_API_PORT = 8000
DEFAULT_MAILPIT_PORT = 8025
DEFAULT_SLACK_PORT = 8099

# The three hosts the seed job creates (plan 0.10.1, fixtures/topology-expected.json).
# Every fleet-wide assertion names them, so a host the suite enrols for one row can
# never be mistaken for one of them.
SEEDED_HOSTS: tuple[str, ...] = ("sim-host-a", "sim-host-b", "sim-host-c")

# The cadence the request fixes for the agent (plan 0.4.2) and the value the seed
# writes onto the rules, so both the seeded fleet and a scripted agent report at it.
REPORT_INTERVAL_SECONDS = 30

# The liveness sweep runs every 15 s and marks a host down at three report intervals
# (plan 0.7.4), so a scripted host goes down 90-105 s after its last report.
LIVENESS_TICK_SECONDS = 15
DOWN_AFTER_INTERVALS = 3

_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1", "[::1]"})

# The address a scripted agent reports its listener on. Loopback is kept by the topology
# snapshot (only the non-canonical loopback addresses are dropped, and 127.0.0.1 is one
# of the two the snapshot keeps), and it is not an interface bind address this process
# ever opens.
_LISTEN_ADDRESS = "127.0.0.1"

# The backend waits up to 60 s for an agent to answer a container action and up to 30 s
# for a container list (``app.services.actions``). A client deadline has to sit above
# both: with a shorter one the client reports its own timeout before the server has had
# the chance to answer with the contract's ``agent_offline`` or ``agent_error``.
AGENT_ANSWER_BOUND_SECONDS = 60.0
HTTP_TIMEOUT_SECONDS = AGENT_ANSWER_BOUND_SECONDS + 15.0


def liveness_bound_seconds(interval_seconds: int = REPORT_INTERVAL_SECONDS) -> float:
    """Seconds a silent host may serve before the sweep has marked it ``down``.

    Three report intervals is when the liveness sweep declares a host down (plan 0.7.4)
    and the sweep itself ticks every 15 s, so a bound has to cover both the silence and
    the tick that observes it — with one more tick for the sweep that may have just run.
    """
    return DOWN_AFTER_INTERVALS * float(interval_seconds) + 2.0 * float(LIVENESS_TICK_SECONDS)


# --------------------------------------------------------------------------- settings


@dataclass(frozen=True, slots=True)
class StackSettings:
    """Where the composed stack answers and who signs in to it."""

    api_url: str
    mailpit_url: str
    slack_url: str
    admin_email: str
    admin_password: str
    timeout: float = HTTP_TIMEOUT_SECONDS

    def ws_url(self, path: str, params: Mapping[str, str] | None = None) -> str:
        """Return the ``ws://`` URL of one dashboard socket under ``/api/v1``.

        ``path`` is written as the API spells it, so the ticket the socket presents
        travels as the ``?ticket=`` query parameter beside any parameter the surface
        takes.
        """
        parts = urlsplit(self.api_url)
        scheme = "wss" if parts.scheme == "https" else "ws"
        base = urlunsplit((scheme, parts.netloc, f"{API_PREFIX}{path}", "", ""))
        return f"{base}?{urlencode(params, doseq=True)}" if params else base

    def health_url(self) -> str:
        """Return the unauthenticated readiness probe's URL."""
        return f"{self.api_url.rstrip('/')}/healthz"


def _parse_dotenv(path: Path) -> dict[str, str]:
    """Read a compose ``--env-file`` into a mapping, tolerating its usual shapes.

    Comments, blank lines, an optional ``export`` prefix and quoted values are all
    accepted; an unquoted value stops at a whitespace-preceded ``#``. A missing file is
    an empty mapping rather than an error, because a checkout may have no ``.env``.
    """
    values: dict[str, str] = {}
    try:
        text = path.read_text(encoding="utf-8")
    except OSError:
        return values
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        key, separator, value = line.partition("=")
        key = key.strip()
        if not separator or not key:
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        elif " #" in value:
            value = value.split(" #", 1)[0].rstrip()
        values[key] = value
    return values


def _loopback_origin(url: str) -> str | None:
    """Return ``scheme://host:port`` when ``url`` points at a loopback address.

    Used to locate the Slack stub from ``FLEETVIEW_SLACK_WEBHOOK_URL``, which names the stub
    inside the compose network. A webhook hosted anywhere else is a real workspace and is
    never touched by the suite, whose fallback is then the stub's published host port.
    """
    parts = urlsplit(url)
    if parts.hostname not in _LOOPBACK_HOSTS:
        return None
    return urlunsplit((parts.scheme or "http", parts.netloc, "", "", ""))


def _loopback_url(port: int) -> str:
    """Return the ``http://127.0.0.1:<port>`` URL the suite reaches a published port on."""
    return f"http://127.0.0.1:{port}"


def _host_port(key: str, raw: str | None, default: int) -> int:
    """Return the host port ``key`` publishes, or the compose default when it is unset.

    ``key`` is one of the ``FLEETVIEW_*_HOST_PORT`` settings compose interpolates as
    ``${KEY:-default}``, so absent and blank both mean the port the stack publishes with no
    key set. Anything else has to be a TCP port: a value that is not one would only become a
    nonsense URL to probe, so it is refused, named by the key that carries it.
    """
    if raw is None:
        return default
    try:
        port = int(raw)
    except ValueError:
        raise ValueError(f"{key} must be an integer port, got {raw!r}") from None
    if not 1 <= port <= 65535:
        raise ValueError(f"{key} must be a port from 1 to 65535, got {raw!r}")
    return port


def load_settings() -> StackSettings:
    """Resolve the stack's URLs and the bootstrap login from the environment and files.

    Precedence is the process environment, then the repository's ``.env``, then
    ``.env.example`` — the file an operator copies to ``.env``. Each URL has a
    ``FLEETVIEW_E2E_*`` override over it, and its fallback is the loopback URL of the port
    the stack publishes: ``FLEETVIEW_BACKEND_HOST_PORT`` for the API (through
    ``FLEETVIEW_PUBLIC_URL`` when that is set, since it carries the same published port),
    ``FLEETVIEW_MAILPIT_HTTP_HOST_PORT`` for Mailpit and ``FLEETVIEW_SLACKSTUB_HOST_PORT``
    for the Slack stub. A second stack on one host moves its six ``FLEETVIEW_*_HOST_PORT``
    keys in its own ``.env`` and the suite follows the ports it published, with no export.
    """
    dotenv = _parse_dotenv(REPO_ROOT / ".env")
    example = _parse_dotenv(REPO_ROOT / ".env.example")

    def value(key: str, default: str | None = None) -> str | None:
        for candidate in (os.environ.get(key), dotenv.get(key), example.get(key)):
            if candidate:
                return candidate
        return default

    def published_port(key: str, default: int) -> int:
        """Return the host port ``key`` publishes, or ``default`` when it is unset."""
        return _host_port(key, value(key), default)

    # Read eagerly, so a mistyped host-port key is refused before any probe runs, whichever
    # of the three URLs the suite would have taken it from.
    api_port = published_port("FLEETVIEW_BACKEND_HOST_PORT", DEFAULT_API_PORT)
    mailpit_port = published_port("FLEETVIEW_MAILPIT_HTTP_HOST_PORT", DEFAULT_MAILPIT_PORT)
    slack_port = published_port("FLEETVIEW_SLACKSTUB_HOST_PORT", DEFAULT_SLACK_PORT)

    api_url = (
        value("FLEETVIEW_E2E_API_URL") or value("FLEETVIEW_PUBLIC_URL") or _loopback_url(api_port)
    )
    mailpit_url = value("FLEETVIEW_E2E_MAILPIT_URL") or _loopback_url(mailpit_port)
    slack_setting = value("FLEETVIEW_E2E_SLACK_URL")
    if slack_setting:
        slack_url = slack_setting
    else:
        webhook = value("FLEETVIEW_SLACK_WEBHOOK_URL")
        slack_url = (_loopback_origin(webhook) if webhook else None) or _loopback_url(slack_port)
    return StackSettings(
        api_url=api_url.rstrip("/"),
        mailpit_url=mailpit_url.rstrip("/"),
        slack_url=slack_url.rstrip("/"),
        admin_email=value("FLEETVIEW_BOOTSTRAP_ADMIN_EMAIL", "") or "",
        admin_password=value("FLEETVIEW_BOOTSTRAP_ADMIN_PASSWORD", "") or "",
    )


# ------------------------------------------------------------------------ small helpers


def utc_now() -> datetime:
    """Return the current UTC instant."""
    return datetime.now(UTC)


def iso(moment: datetime) -> str:
    """Render an instant the way every timestamp in this API is spelled."""
    return moment.astimezone(UTC).isoformat().replace("+00:00", "Z")


def ago(seconds: float) -> str:
    """Return the ISO-8601 timestamp ``seconds`` before now."""
    return iso(utc_now() - timedelta(seconds=seconds))


def parse_iso(text: str) -> datetime:
    """Parse an ISO-8601 timestamp the API emitted, keeping its offset.

    Python 3.11's ``fromisoformat`` reads the ``Z`` suffix every timestamp this API emits
    carries, so no substitution is needed to get an aware UTC instant back.
    """
    return datetime.fromisoformat(text)


def percentile(values: Sequence[float], fraction: float) -> float:
    """Return the nearest-rank percentile of ``values`` for ``fraction`` in 0..1."""
    ordered = sorted(values)
    if not ordered:
        raise ValueError("percentile needs at least one value")
    rank = max(1, math.ceil(fraction * len(ordered)))
    return ordered[min(rank, len(ordered)) - 1]


def summarise(values: Sequence[float]) -> tuple[float, float]:
    """Return ``(mean, p95)`` of ``values``."""
    if not values:
        raise ValueError("summarise needs at least one value")
    return sum(values) / len(values), percentile(values, 0.95)


def describe_delta(seconds: float) -> str:
    """Render a duration for a test measurement line in a unit that carries the value.

    A sub-second duration prints in milliseconds with one decimal and anything longer in
    seconds with two. Plan 0.10.2 asks for the measured value to appear in the run's
    output: the terminal round trip is one WebSocket hop of a few milliseconds, so
    hundredths of a second printed ``0.00s`` for every probe and recorded nothing.
    """
    if seconds < 1:
        return f"{seconds * 1000:.1f}ms"
    return f"{seconds:.2f}s"


def print_measurement(label: str, values: Sequence[float], *, bound: str) -> tuple[float, float]:
    """Print one timing measurement into the test output and return ``(mean, p95)``.

    Plan 0.10.2 asks for the measured value and its bound to be visible in the run's
    output rather than implied by an assertion that happens to pass.
    """
    mean, p95 = summarise(values)
    print(
        f"MEASURE {label}: n={len(values)} mean={describe_delta(mean)} "
        f"p95={describe_delta(p95)} min={describe_delta(min(values))} "
        f"max={describe_delta(max(values))} bound={bound}"
    )
    return mean, p95


def wait_for[T](
    probe: Callable[[], T],
    *,
    timeout: float,
    what: str,
    interval: float = 1.0,
) -> T:
    """Poll ``probe`` until it returns a truthy value, or fail naming what was awaited.

    The failure carries the last value ``probe`` returned, so a timeout says what the
    stack was answering instead of only that it never got there.
    """
    deadline = time.monotonic() + timeout
    last: T = probe()
    while not last:
        if time.monotonic() >= deadline:
            raise AssertionError(
                f"timed out after {timeout:.0f}s waiting for {what}; last observation: {last!r}"
            )
        time.sleep(interval)
        last = probe()
    return last


def read_json(path: Path) -> Any:
    """Read one fixture file as JSON using the standard library only."""
    return json.loads(path.read_text(encoding="utf-8"))


@dataclass(frozen=True, slots=True)
class ScenarioStep:
    """One report of a scenario fixture, reduced to the values the seeded rules judge.

    ``cpu_usage_total`` is the derived number the CPU rule compares with its threshold: the
    backend computes ``100 - usage_idle`` at evaluation (plan 0.4.2) and stores no
    ``usage_total`` field, so the reader applies that derivation and rounds it the way
    :func:`_percent_pair` rounds the idle it writes into a report. ``disk_used_percent`` is
    keyed by mount path because a disk rule's target is the mount (plan 0.4.6), and
    ``remove_processes`` names the processes the step withholds from the process table.
    """

    cpu_usage_total: float
    mem_used_percent: float
    disk_used_percent: Mapping[str, float]
    remove_processes: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Scenario:
    """One ``fixtures/scenarios/*.yaml`` file (plan 0.10.1) as the fixture states it."""

    name: str
    seed: int
    interval_seconds: int
    repeat: str
    steps: tuple[ScenarioStep, ...]


@dataclass(frozen=True, slots=True)
class _ScenarioLine:
    """One significant line of a scenario fixture: where it sits and what it says."""

    number: int
    indent: int
    text: str
    raw: str


# A bare ``key:`` opens a nested block and a ``key: value`` carries a scalar; a line that
# matches neither is refused rather than read as something it is not.
_SCENARIO_KEY = re.compile(r"([A-Za-z_][A-Za-z0-9_]*):(?:\s+(.*))?")
_SCENARIO_INT = re.compile(r"[+-]?[0-9]+")
_SCENARIO_FLOAT = re.compile(r"[+-]?(?:[0-9]+\.[0-9]*|\.[0-9]+|[0-9]+)(?:[eE][+-]?[0-9]+)?")

# YAML indicators this reader does not implement — flow collections, block scalars,
# anchors, aliases and tags. A scalar starting with one of them is refused, because
# taking it as a plain string would silently change what the fixture states.
_UNSUPPORTED_SCALAR_PREFIXES = "[{|>&*!?%@`"


def _scenario_error(path: Path, line: _ScenarioLine, message: str) -> ValueError:
    """Return the error a line outside the fixture subset is refused with."""
    return ValueError(f"{path}: line {line.number}: {message}: {line.raw!r}")


def _scenario_lines(path: Path) -> list[_ScenarioLine]:
    """Return the fixture's significant lines, with blank lines and comments dropped."""
    lines: list[_ScenarioLine] = []
    for number, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        stripped = raw.strip()
        if not stripped or stripped.startswith("#"):
            continue
        body = raw.lstrip(" \t")
        indent = len(raw) - len(body)
        if "\t" in raw[:indent]:
            raise ValueError(f"{path}: line {number}: tab indentation is not supported: {raw!r}")
        lines.append(_ScenarioLine(number, indent, body.rstrip(), raw))
    return lines


def _scenario_scalar(path: Path, line: _ScenarioLine, text: str) -> Any:
    """Parse one scalar of the fixture subset, refusing anything it does not implement."""
    if text[0] in "\"'":
        quote = text[0]
        if len(text) < 2 or not text.endswith(quote):
            raise _scenario_error(path, line, f"unterminated quoted scalar {text!r}")
        if quote == '"':
            try:
                return json.loads(text)
            except json.JSONDecodeError as exc:
                raise _scenario_error(path, line, f"invalid quoted scalar {text!r}: {exc}") from exc
        return text[1:-1].replace("''", "'")
    if text[0] in _UNSUPPORTED_SCALAR_PREFIXES:
        raise _scenario_error(path, line, f"unsupported YAML syntax {text!r}")
    if _SCENARIO_INT.fullmatch(text):
        return int(text)
    if _SCENARIO_FLOAT.fullmatch(text):
        return float(text)
    if text in ("true", "false"):
        return text == "true"
    if text in ("null", "~"):
        return None
    return text


def _parse_scenario_entry(
    path: Path,
    lines: Sequence[_ScenarioLine],
    index: int,
    indent: int,
    line: _ScenarioLine,
    text: str,
    mapping: dict[str, Any],
) -> int:
    """Parse one ``key: value`` or ``key:`` entry into ``mapping`` and return the next line."""
    match = _SCENARIO_KEY.fullmatch(text)
    if match is None:
        raise _scenario_error(path, line, f"expected 'key: value' or 'key:', got {text!r}")
    key, rest = match.group(1), (match.group(2) or "").strip()
    if key in mapping:
        raise _scenario_error(path, line, f"duplicate key {key!r}")
    index += 1
    if rest:
        mapping[key] = _scenario_scalar(path, line, rest)
        return index
    if index >= len(lines) or lines[index].indent <= indent:
        raise _scenario_error(path, line, f"key {key!r} has no value and no nested block")
    nested, index = _parse_scenario_block(path, lines, index, lines[index].indent)
    mapping[key] = nested
    return index


def _parse_scenario_mapping(
    path: Path,
    lines: Sequence[_ScenarioLine],
    start: int,
    indent: int,
    mapping: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], int]:
    """Parse the block mapping whose entries sit at ``indent``, starting at ``start``."""
    entries = {} if mapping is None else mapping
    index = start
    while index < len(lines):
        line = lines[index]
        if line.indent < indent:
            break
        if line.indent > indent:
            raise _scenario_error(
                path, line, f"unexpected indentation {line.indent}, expected {indent}"
            )
        if line.text == "-" or line.text.startswith("- "):
            break
        index = _parse_scenario_entry(path, lines, index, indent, line, line.text, entries)
    return entries, index


def _parse_scenario_sequence(
    path: Path, lines: Sequence[_ScenarioLine], start: int, indent: int
) -> tuple[list[Any], int]:
    """Parse the block sequence whose ``-`` items sit at ``indent``, starting at ``start``."""
    items: list[Any] = []
    index = start
    while index < len(lines):
        line = lines[index]
        if line.indent < indent:
            break
        if line.indent > indent:
            raise _scenario_error(
                path, line, f"unexpected indentation {line.indent}, expected {indent}"
            )
        if line.text != "-" and not line.text.startswith("- "):
            break
        body = line.text[1:]
        text = body.strip()
        if not text:
            index += 1
            if index >= len(lines) or lines[index].indent <= indent:
                raise _scenario_error(path, line, "sequence item has no value and no nested block")
            nested, index = _parse_scenario_block(path, lines, index, lines[index].indent)
            items.append(nested)
            continue
        entry_line = index
        index += 1
        if _SCENARIO_KEY.fullmatch(text):
            # A mapping item: its first key sits on the dash line and its siblings sit
            # where the text after the dash starts — the shape the fixtures' steps,
            # disk entries and net entries all use.
            item_indent = indent + 1 + (len(body) - len(body.lstrip(" ")))
            entry: dict[str, Any] = {}
            index = _parse_scenario_entry(path, lines, entry_line, item_indent, line, text, entry)
            entry, index = _parse_scenario_mapping(path, lines, index, item_indent, entry)
            items.append(entry)
            continue
        items.append(_scenario_scalar(path, line, text))
    return items, index


def _parse_scenario_block(
    path: Path, lines: Sequence[_ScenarioLine], start: int, indent: int
) -> tuple[Any, int]:
    """Parse the block at ``indent`` from ``start``: a mapping or a sequence."""
    if lines[start].text == "-" or lines[start].text.startswith("- "):
        return _parse_scenario_sequence(path, lines, start, indent)
    return _parse_scenario_mapping(path, lines, start, indent)


def _parse_scenario_document(path: Path) -> dict[str, Any]:
    """Parse a scenario fixture into the top-level mapping it states."""
    lines = _scenario_lines(path)
    if not lines:
        raise ValueError(f"{path}: the file states no scenario")
    if lines[0].indent != 0:
        raise _scenario_error(path, lines[0], "the document must start at column 0")
    document, index = _parse_scenario_block(path, lines, 0, 0)
    if not isinstance(document, dict):
        raise ValueError(f"{path}: the document must be a mapping, got {type(document).__name__}")
    if index != len(lines):
        raise _scenario_error(path, lines[index], "unexpected content")
    return document


def _scenario_text(path: Path, where: str, value: Any) -> str:
    """Return a fixture's non-empty string field, or refuse anything else naming it."""
    if not isinstance(value, str) or not value:
        raise ValueError(f"{path}: {where} must be a non-empty string, got {value!r}")
    return value


def _scenario_int(path: Path, where: str, value: Any) -> int:
    """Return a fixture's integer field, or refuse anything else naming it."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{path}: {where} must be an integer, got {value!r}")
    return value


def _scenario_number(path: Path, where: str, value: Any) -> float:
    """Return a fixture's numeric field as a float, or refuse anything else naming it."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError(f"{path}: {where} must be a number, got {value!r}")
    return float(value)


def _scenario_step(path: Path, index: int, raw: Any) -> ScenarioStep:
    """Build one step from its parsed mapping, refusing a step that lacks a family."""
    where = f"step {index}"
    if not isinstance(raw, Mapping):
        raise ValueError(f"{path}: {where} must be a mapping, got {raw!r}")
    metrics = raw.get("metrics")
    if not isinstance(metrics, Mapping):
        raise ValueError(f"{path}: {where} has no metrics mapping, got {raw!r}")
    cpu = metrics.get("cpu")
    if not isinstance(cpu, Mapping):
        raise ValueError(f"{path}: {where} has no cpu mapping, got {metrics!r}")
    mem = metrics.get("mem")
    if not isinstance(mem, Mapping):
        raise ValueError(f"{path}: {where} has no mem mapping, got {metrics!r}")
    disk = metrics.get("disk")
    if not isinstance(disk, list) or not disk:
        raise ValueError(f"{path}: {where} has no disk entries, got {disk!r}")
    mounts: dict[str, float] = {}
    for entry in disk:
        if not isinstance(entry, Mapping):
            raise ValueError(f"{path}: {where} has a disk entry that is not a mapping: {entry!r}")
        mount = _scenario_text(path, f"{where} disk path", entry.get("path"))
        if mount in mounts:
            raise ValueError(f"{path}: {where} names the mount {mount!r} twice")
        mounts[mount] = _scenario_number(
            path, f"{where} disk[{mount}] used_percent", entry.get("used_percent")
        )
    processes = raw.get("remove_processes")
    if processes is None:
        processes = []
    if not isinstance(processes, list) or any(
        not isinstance(name, str) or not name for name in processes
    ):
        raise ValueError(
            f"{path}: {where} remove_processes must be a list of process names, got {processes!r}"
        )
    usage_idle = _scenario_number(path, f"{where} cpu.usage_idle", cpu.get("usage_idle"))
    return ScenarioStep(
        # usage_total is never a field of the fixture — the backend derives it as
        # 100 - usage_idle (plan 0.4.2) — so the reader derives the same number and
        # rounds it the way _percent_pair rounds the idle it writes into a report.
        cpu_usage_total=round(100.0 - usage_idle, 2),
        mem_used_percent=_scenario_number(
            path, f"{where} mem.used_percent", mem.get("used_percent")
        ),
        disk_used_percent=mounts,
        remove_processes=tuple(processes),
    )


def read_scenario(name: str) -> Scenario:
    """Read ``fixtures/scenarios/<name>.yaml`` as the scenario the fixture states (plan 0.10.1).

    The e2e job installs only ``backend/requirements.txt`` and
    ``backend/requirements-dev.txt``, neither of which declares a YAML package, so the
    fixtures are read with the standard library alone: the block mappings and block
    sequences those files use, and nothing else. A line outside that subset raises
    ``ValueError`` naming the file, the line number and the text rather than being guessed
    at.
    """
    path = SCENARIOS_DIR / f"{name}.yaml"
    document = _parse_scenario_document(path)
    raw_steps = document.get("steps")
    if not isinstance(raw_steps, list) or not raw_steps:
        raise ValueError(f"{path}: steps must be a non-empty sequence, got {raw_steps!r}")
    return Scenario(
        name=_scenario_text(path, "name", document.get("name")),
        seed=_scenario_int(path, "seed", document.get("seed")),
        interval_seconds=_scenario_int(path, "interval_seconds", document.get("interval_seconds")),
        repeat=_scenario_text(path, "repeat", document.get("repeat")),
        steps=tuple(_scenario_step(path, index, raw) for index, raw in enumerate(raw_steps)),
    )


def new_request_id() -> str:
    """Return a fresh idempotency key in the shape the deployment contract accepts.

    ``DeploymentCreate.request_id`` takes a 26-character ULID or a UUID v4 and nothing
    else, so a free-form token is refused with ``validation_error`` before any row is
    created. A UUID v4 is what this returns: every call needs its own key, because the
    same key twice is the idempotent replay rather than a second run.
    """
    return str(uuid.uuid4())


# ------------------------------------------------------------------------ HTTP surface

# A ``429`` is the server refusing a request before its handler ran: every dashboard limit
# is a token bucket spent in the route dependency (plan 0.7.3), so the refused request did
# nothing and the identical one may be presented again once the wait the server named has
# passed. The default covers a ``Retry-After`` that is absent or unreadable, the per-wait
# ceiling keeps one refusal from parking the run for longer than a minute, and the budget
# bounds one request's whole waiting: once it is spent the refusal goes back to the caller
# as the ordinary answer it is rather than being retried until the run looks hung.
DEFAULT_RETRY_AFTER_SECONDS = 5.0
MAX_RETRY_AFTER_SECONDS = 60.0
RATE_LIMIT_WAIT_BUDGET_SECONDS = 90.0


def _retry_after_seconds(headers: Mapping[str, str]) -> float:
    """Return the wait a ``Retry-After`` header asks for, bounded to a minute.

    The backend writes the header as whole seconds (``app.security.ratelimit``), so that
    is the only form read; an absent or unreadable header falls back to the default
    instead of being read as "retry now", which would spin against the limiter that just
    refused.
    """
    raw = headers.get("Retry-After")
    try:
        seconds = float(raw) if raw is not None else DEFAULT_RETRY_AFTER_SECONDS
    except ValueError:
        seconds = DEFAULT_RETRY_AFTER_SECONDS
    return min(max(seconds, 0.0), MAX_RETRY_AFTER_SECONDS)


class ApiResponse:
    """One HTTP exchange, with the assertions the negative cases read."""

    __slots__ = ("body", "headers", "status")

    def __init__(self, response: httpx.Response) -> None:
        self.status = response.status_code
        self.headers = response.headers
        try:
            self.body: Any = response.json()
        except ValueError:
            self.body = response.text

    @property
    def error_code(self) -> str | None:
        """Return ``error.code`` of the uniform envelope, or ``None`` when absent."""
        if isinstance(self.body, Mapping):
            error = self.body.get("error")
            if isinstance(error, Mapping):
                code = error.get("code")
                return code if isinstance(code, str) else None
        return None

    def __repr__(self) -> str:  # pragma: no cover - diagnostic text only
        return f"ApiResponse(status={self.status}, body={self.body!r})"


class Api:
    """One dashboard client: a JSON request surface over ``{api_url}/api/v1``.

    Every successful call returns the decoded body and fails loudly with the status and
    the body when the server answered something else, so a broken contract is reported
    where it was requested rather than three assertions later. A call that is expected
    to fail uses :meth:`call`, which returns the exchange unchanged.
    """

    def __init__(self, settings: StackSettings, *, token: str | None = None) -> None:
        self._settings = settings
        self._token = token
        headers = {"Accept": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        self._client = httpx.Client(
            base_url=f"{settings.api_url}{API_PREFIX}",
            headers=headers,
            timeout=settings.timeout,
            # The stack is local: an operator's HTTP proxy must never carry these calls.
            trust_env=False,
        )

    @property
    def settings(self) -> StackSettings:
        return self._settings

    def close(self) -> None:
        self._client.close()

    def set_token(self, token: str) -> None:
        """Replace the access token this client presents."""
        self._token = token
        self._client.headers["Authorization"] = f"Bearer {token}"

    @staticmethod
    def _is_expired(response: httpx.Response) -> bool:
        """Whether a 401 says the access token expired — the one refusal a refresh cures."""
        try:
            body = response.json()
        except ValueError:
            return False
        error = body.get("error") if isinstance(body, Mapping) else None
        return (
            isinstance(error, Mapping)
            and error.get("code") == "unauthorized"
            and "expired" in str(error.get("message", "")).lower()
        )

    def refresh_once(self) -> bool:
        """Rotate the refresh cookie for a fresh access token; ``True`` when it worked.

        The access token lives fifteen minutes (``app.security.jwt.ACCESS_TTL``) and the
        dashboard session outlives it: a single full run of this suite takes longer, and
        every fixture holds its client for the whole session. The refresh route is
        authenticated by the cookie alone — it is what the dashboard calls when its token
        has expired — and it answers a rotated cookie beside the new token, which the
        client's cookie jar keeps for the sockets that present it.

        The cookie travels as a ``Cookie`` header rather than being left to the jar: the
        server sets it ``Secure`` (plan 0.3.2), and while a browser counts
        ``http://localhost`` as a secure context, an HTTP client does not and withholds a
        secure cookie from a plain-``http`` request.
        """
        cookie = self.refresh_cookie
        if not cookie:
            return False
        response = self._client.post(
            _REFRESH_PATH, headers={"Cookie": f"{REFRESH_COOKIE_NAME}={cookie}"}
        )
        try:
            body = response.json()
        except ValueError:
            return False
        if response.status_code != 200 or not isinstance(body, Mapping):
            return False
        self.set_token(str(body["access_token"]))
        return True

    def _present(self, send: Callable[[], httpx.Response]) -> httpx.Response:
        """Present one request, waiting out each ``429`` by the server's own ``Retry-After``.

        The suite holds two sessions for a whole run, so one account's per-user budgets
        (plan 0.7.3: thirty host actions and ten terminal-session creations a minute) are
        spent by every module in the run. A module that follows another therefore meets
        the limiter rather than the handler, and a refusal there is not an answer to the
        request: the server named the wait, so the wait is slept and the identical
        request presented again.

        The refused body is read before sleeping, because a connection still holding an
        unread body cannot be reused. One wait is capped at a minute and the request's
        whole waiting at :data:`RATE_LIMIT_WAIT_BUDGET_SECONDS`: a refusal that has not
        cleared inside the budget, or one advertising no wait at all, is returned to the
        caller as the ``429`` it is, so an assertion reports it instead of the run
        hanging. Anything that is not a ``429`` is returned after a single presentation.
        """
        deadline = time.monotonic() + RATE_LIMIT_WAIT_BUDGET_SECONDS
        response = send()
        while response.status_code == 429:
            wait = _retry_after_seconds(response.headers)
            remaining = deadline - time.monotonic()
            if wait <= 0.0 or remaining <= 0.0:
                return response
            response.read()
            time.sleep(min(wait, remaining))
            response = send()
        return response

    def _send(
        self,
        method: str,
        path: str,
        *,
        payload: Any | None,
        params: Mapping[str, Any] | None,
    ) -> httpx.Response:
        """Perform one request, waiting out a ``429`` and rotating an expired access token.

        A ``429`` is waited out and the identical request presented again
        (:meth:`_present`) before the answer is judged at all, and the answer that
        follows an expired token's rotation honours a ``429`` in its turn. The rotation
        is skipped for the refresh route itself, so a refusal there is reported to the
        caller rather than renewed in a loop.
        """

        def present() -> httpx.Response:
            return self._client.request(method, path, json=payload, params=params)

        response = self._present(present)
        if (
            response.status_code == 401
            and path != _REFRESH_PATH
            and self._is_expired(response)
            and self.refresh_once()
        ):
            response = self._present(present)
        return response

    def call(
        self,
        method: str,
        path: str,
        *,
        payload: Any | None = None,
        params: Mapping[str, Any] | None = None,
    ) -> ApiResponse:
        """Perform one request and return the exchange without judging its status."""
        return ApiResponse(self._send(method, path, payload=payload, params=params))

    def _expect(
        self,
        method: str,
        path: str,
        *,
        payload: Any | None,
        params: Mapping[str, Any] | None,
        expect: tuple[int, ...],
    ) -> Any:
        response = self._send(method, path, payload=payload, params=params)
        if response.status_code not in expect:
            raise AssertionError(
                f"{method} {path} answered {response.status_code}, expected {expect}: "
                f"{response.text[:2000]}"
            )
        if response.status_code == 204 or not response.content:
            return None
        return response.json()

    def get(self, path: str, *, params: Mapping[str, Any] | None = None) -> Any:
        return self._expect("GET", path, payload=None, params=params, expect=(200,))

    def post(
        self,
        path: str,
        *,
        payload: Any | None = None,
        params: Mapping[str, Any] | None = None,
        expect: tuple[int, ...] = (200, 201, 202),
    ) -> Any:
        return self._expect("POST", path, payload=payload, params=params, expect=expect)

    def patch(self, path: str, *, payload: Any | None = None) -> Any:
        return self._expect("PATCH", path, payload=payload, params=None, expect=(200,))

    def put(self, path: str, *, payload: Any | None = None) -> Any:
        return self._expect("PUT", path, payload=payload, params=None, expect=(200,))

    def delete(self, path: str) -> None:
        self._expect("DELETE", path, payload=None, params=None, expect=(204,))

    def stream(self, path: str, *, payload: Any) -> httpx.Response:
        """Open a streaming response (the image pull's NDJSON body) for line iteration.

        A pull is a host action, limited like any other, so the request is presented
        through :meth:`_present` and a ``429`` is waited out before the stream is reopened.
        A ``401`` rotates the token and presents the request once more, that second
        presentation honouring a ``429`` in its turn.
        """

        def present() -> httpx.Response:
            request = self._client.build_request("POST", path, json=payload)
            return self._client.send(request, stream=True)

        response = self._present(present)
        if response.status_code == 401:
            response.read()
            if self._is_expired(response) and self.refresh_once():
                response = self._present(present)
        if response.status_code != 200:
            response.read()
            raise AssertionError(
                f"POST {path} answered {response.status_code}: {response.text[:2000]}"
            )
        return response

    @classmethod
    def login(cls, settings: StackSettings, email: str, password: str) -> tuple[Api, ApiResponse]:
        """Sign in and return the authenticated client beside the raw exchange.

        The client that signed in is the client that is returned, so the ``HttpOnly``
        refresh cookie the login set stays in its cookie jar: every dashboard socket the
        client opens presents it beside the ticket. The raw exchange is returned as well
        so a caller can tell a refused login (``401``) from a rate-limited one (``429``).
        """
        api = cls(settings)
        exchange = api.call("POST", "/auth/login", payload={"email": email, "password": password})
        if exchange.status != 200 or not isinstance(exchange.body, Mapping):
            return api, exchange
        api.set_token(str(exchange.body["access_token"]))
        return api, exchange

    @property
    def refresh_cookie(self) -> str | None:
        """The refresh cookie value the login set, or ``None`` when there is none."""
        return self._client.cookies.get(REFRESH_COOKIE_NAME)

    def ws(self, path: str, params: Mapping[str, str] | None = None) -> WsClient:
        """Open one dashboard socket as this user, with the ticket in ``params``.

        The refresh cookie travels as the handshake's ``Cookie`` header, which is what a
        browser does and what ``_socket_user`` reads. A ticket minted for another user is
        refused ``4403`` precisely because the two are compared, so a client that left the
        cookie out would be testing its own omission rather than the control.
        """
        cookie = self.refresh_cookie
        if not cookie:
            raise AssertionError(
                "this client holds no refresh cookie; a dashboard socket is opened by a "
                "signed-in user, and the cookie is half of that proof"
            )
        return WsClient(
            self._settings.ws_url(path, params),
            cookie=f"{REFRESH_COOKIE_NAME}={cookie}",
        )


def seeded_hosts(api: Api) -> dict[str, dict[str, Any]]:
    """Return the seeded sim hosts that exist, keyed by name (plan 0.10.1)."""
    found: dict[str, dict[str, Any]] = {}
    for host in api.get("/hosts"):
        name = host.get("name")
        if name in SEEDED_HOSTS:
            found[str(name)] = host
    return found


# --------------------------------------------------------------------- WebSocket client


class WsTimeout(Exception):
    """No frame arrived within the time the caller allowed."""


class WsClosed(Exception):
    """The socket closed; ``code`` is the close code the server sent."""

    def __init__(self, code: int | None, reason: str) -> None:
        super().__init__(f"socket closed with code {code}: {reason!r}")
        self.code = code
        self.reason = reason


class WsClient:
    """A synchronous client for one dashboard socket.

    Every one of the four dashboard sockets is opened with a single-use ``?ticket=`` and
    the signed-in user's refresh cookie; a refusal arrives as the close code the plan
    publishes (``4401``, ``4403``, ``4408`` or ``4404``), which :class:`WsClosed` carries
    so a test can assert on it.
    """

    def __init__(self, url: str, *, cookie: str | None = None, open_timeout: float = 10.0) -> None:
        self._url = url
        headers = {"Cookie": cookie} if cookie else None
        self._connection: ClientConnection = connect(
            url,
            open_timeout=open_timeout,
            additional_headers=headers,
            max_size=8 * 1024 * 1024,
            # Local socket: no proxy, so an operator's environment cannot intercept it.
            proxy=None,
            # A socket a test holds open across several assertions is not a `with` block:
            # ``legacy=True`` is websockets' documented direct-connection mode, which hands
            # back the connection itself and leaves :meth:`close` to the caller.
            legacy=True,
        )

    def send(self, payload: Mapping[str, Any]) -> None:
        """Send one JSON frame."""
        self._connection.send(json.dumps(payload))

    def recv(self, timeout: float) -> Any:
        """Return the next JSON frame, or raise :class:`WsTimeout` / :class:`WsClosed`."""
        try:
            message = self._connection.recv(timeout=timeout)
        except TimeoutError as error:
            raise WsTimeout(f"no frame within {timeout:.1f}s on {self._url}") from error
        except ConnectionClosed as error:
            # The close frame carries the code the server chose; a socket that ended
            # without one (the peer vanished) is an abnormal closure.
            closed = error.rcvd
            code = int(closed.code) if closed is not None else 1006
            reason = closed.reason if closed is not None else ""
            raise WsClosed(code, reason) from error
        if isinstance(message, bytes):
            message = message.decode("utf-8", errors="replace")
        return json.loads(message)

    def recv_until(
        self,
        done: Callable[[Any], bool],
        *,
        timeout: float,
    ) -> list[Any]:
        """Collect frames until ``done`` accepts one, the deadline passes or the socket ends."""
        deadline = time.monotonic() + timeout
        frames: list[Any] = []
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise WsTimeout(
                    f"condition not met within {timeout:.1f}s; {len(frames)} frames seen"
                )
            frame = self.recv(remaining)
            frames.append(frame)
            if done(frame):
                return frames

    @property
    def close_code(self) -> int | None:
        """The close code the server sent once the socket has closed."""
        return self._connection.close_code

    def close(self) -> None:
        """Close the socket, tolerating one the server already closed."""
        with contextlib.suppress(ConnectionClosed):
            self._connection.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()


# -------------------------------------------------------------- notification receivers


class _HttpJson:
    """A minimal JSON client for one of the stack's receivers."""

    def __init__(self, base_url: str, *, timeout: float = 20.0) -> None:
        self._base_url = base_url.rstrip("/")
        self._client = httpx.Client(base_url=self._base_url, timeout=timeout, trust_env=False)

    def close(self) -> None:
        self._client.close()

    def get(self, path: str, *, params: Mapping[str, Any] | None = None) -> Any:
        response = self._client.get(path, params=params)
        if response.status_code != 200:
            raise AssertionError(
                f"GET {path} on {self._base_url} answered {response.status_code}: "
                f"{response.text[:1000]}"
            )
        return response.json()

    def delete(self, path: str) -> Any:
        """Delete a resource; Mailpit answers its purge with the plain text ``ok``."""
        response = self._client.delete(path)
        if response.status_code not in (200, 204):
            raise AssertionError(
                f"DELETE {path} on {self._base_url} answered {response.status_code}: "
                f"{response.text[:1000]}"
            )
        if not response.content:
            return None
        if "json" in response.headers.get("content-type", ""):
            return response.json()
        return response.text

    def post(self, path: str, payload: Mapping[str, Any]) -> Any:
        response = self._client.post(path, json=payload)
        if response.status_code != 200:
            raise AssertionError(
                f"POST {path} on {self._base_url} answered {response.status_code}: "
                f"{response.text[:1000]}"
            )
        return response.json()


class Mailpit(_HttpJson):
    """The Mailpit capture API the email-delivery assertions read (plan 0.10.1)."""

    def messages(self) -> list[dict[str, Any]]:
        """Return every captured message, newest first, as Mailpit lists them."""
        payload = self.get("/api/v1/messages", params={"limit": 200})
        messages = payload.get("messages") if isinstance(payload, Mapping) else None
        return list(messages or [])

    def bodies(self) -> list[dict[str, Any]]:
        """Return the captured messages with their text bodies resolved.

        The list endpoint carries headers only, so the text a subject assertion needs
        comes from ``/api/v1/message/{ID}``. A message that disappeared between the two
        calls is skipped rather than failing the assertion.
        """
        resolved: list[dict[str, Any]] = []
        for summary in self.messages():
            identifier = summary.get("ID")
            if not identifier:
                continue
            try:
                detail = self.get(f"/api/v1/message/{identifier}")
            except AssertionError:  # pragma: no cover - the message was deleted meanwhile
                continue
            resolved.append({**summary, "detail": detail})
        return resolved

    def clear(self) -> None:
        """Delete every captured message."""
        self.delete("/api/v1/messages")

    def health(self) -> dict[str, Any]:
        """Return the API's liveness answer the preflight asserts on."""
        payload = self.messages()
        return {"messages": len(payload)}


class SlackStub(_HttpJson):
    """The Slack webhook stand-in's control API (``deploy/slackstub/main.py``)."""

    def health(self) -> bool:
        """Whether the stub answers ``GET /_health``."""
        try:
            payload = self.get("/_health")
        except AssertionError:
            return False
        return isinstance(payload, Mapping) and payload.get("ok") is True

    def records(self) -> list[dict[str, Any]]:
        """Return every recorded webhook POST, oldest first."""
        payload = self.get("/_recorded")
        return list(payload) if isinstance(payload, list) else []

    def clear(self) -> None:
        """Drop every recorded webhook POST."""
        self.delete("/_recorded")

    def set_mode(self, *, status: int, fail_next: int | None = None) -> dict[str, Any]:
        """Force the next webhook POSTs to ``status`` (plan 0.10.2 row 4's 500 case)."""
        payload: dict[str, Any] = {"status": status}
        if fail_next is not None:
            payload["fail_next"] = fail_next
        return self.post("/_mode", payload)

    def restore(self) -> None:
        """Return the stub to answering webhook POSTs with ``200``."""
        self.post("/_mode", {"status": 200, "fail_next": 0})


# ----------------------------------------------------------------------- agent surface


def _percent_pair(total: float) -> dict[str, float]:
    """Split a CPU total into the five stored fields, ``usage_idle`` last.

    ``cpu.usage_total`` is derived at evaluation as ``100 - usage_idle`` (plan 0.4.2) and
    is never stored, so a report states idle and the harness derives the rest.
    """
    clamped = min(max(total, 0.0), 100.0)
    idle = round(100.0 - clamped, 2)
    busy = round(clamped, 2)
    user = round(busy * 0.74, 2)
    system = round(busy * 0.20, 2)
    iowait = round(busy - user - system, 2)
    return {
        "usage_user": user,
        "usage_system": system,
        "usage_idle": idle,
        "usage_iowait": max(iowait, 0.0),
        "usage_steal": 0.0,
    }


def report_payload(
    host_id: str,
    sequence: int,
    *,
    collected_at: datetime | None = None,
    interval_seconds: int = REPORT_INTERVAL_SECONDS,
    cpu_total: float = 22.0,
    mem_percent: float = 48.0,
    disk_percent: float = 60.0,
    hostname: str = "e2e-scripted",
    agent_version: str = "1.0.0-e2e",
    listening_ports: Sequence[int] = (),
    connections: Sequence[Mapping[str, Any]] = (),
    processes: Sequence[Mapping[str, Any]] = (),
    services: Sequence[Mapping[str, Any]] = (),
    interfaces: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Return one valid ``AgentReport`` body (plan 0.4.2) with the given headline values.

    The block is always complete — every field the ingest model requires — so a report
    can never be refused for shape; what the caller varies is the metric under test.
    ``systemd`` is false because a host that reports no unit inventory is exactly what
    the simulated hosts report (plan 0.10.1).
    """
    moment = collected_at or utc_now()
    mem_total = 8 * 1024 * 1024 * 1024
    mem_used = int(mem_total * mem_percent / 100)
    disk_total = 40 * 1024 * 1024 * 1024
    disk_used = int(disk_total * disk_percent / 100)
    return {
        "schema_version": 1,
        "host_id": host_id,
        "sequence": sequence,
        "collected_at": iso(moment),
        "interval_seconds": interval_seconds,
        "clock_offset_ms": 0,
        "agent_version": agent_version,
        "spool_dropped": 0,
        "metrics": {
            "cpu": _percent_pair(cpu_total),
            "mem": {
                "used_percent": mem_percent,
                "used_bytes": mem_used,
                "available_bytes": mem_total - mem_used,
                "total_bytes": mem_total,
                "cached_bytes": int(mem_total * 0.18),
                "swap_used_percent": 1.0,
            },
            "disk": [
                {
                    "device": "/dev/vda1",
                    "path": "/",
                    "fstype": "ext4",
                    "used_percent": disk_percent,
                    "used_bytes": disk_used,
                    "free_bytes": disk_total - disk_used,
                    "total_bytes": disk_total,
                    "inodes_free": 1_000_000,
                }
            ],
            "net": [
                {
                    "interface": "eth0",
                    "recv_bps": 1024.0,
                    "sent_bps": 512.0,
                    "recv_errors": 0,
                    "sent_errors": 0,
                }
            ],
        },
        "inventory": {
            "hostname": hostname,
            "fqdn": f"{hostname}.e2e.invalid",
            "os": "Debian GNU/Linux 13 (trixie)",
            "kernel": "6.12.9-amd64",
            "arch": "amd64",
            "uptime_seconds": 3600,
            "load1": 0.4,
            "load5": 0.3,
            "load15": 0.2,
            "interfaces": list(
                interfaces
                if interfaces is not None
                else [
                    {
                        "name": "eth0",
                        "mac": "02:42:ac:14:00:02",
                        "addresses": ["172.20.0.2/16"],
                        "up": True,
                    }
                ]
            ),
            "listening_ports": [
                {"protocol": "tcp", "address": _LISTEN_ADDRESS, "port": int(port)}
                for port in listening_ports
            ],
            "connections": list(connections),
            "processes": list(processes),
            "units": [],
            "containers": [],
            "log_sources": [],
            "systemd": False,
        },
        "services": list(services),
    }


class AgentClient:
    """The ingest half of a host's agent: the two POSTs a host may call."""

    def __init__(self, settings: StackSettings, *, host_id: str, token: str) -> None:
        self._host_id = host_id
        self._client = httpx.Client(
            base_url=f"{settings.api_url}{API_PREFIX}",
            headers={
                "Authorization": f"Bearer {token}",
                "X-Fleetview-Host-Id": host_id,
                "Accept": "application/json",
            },
            timeout=settings.timeout,
            trust_env=False,
        )

    def close(self) -> None:
        self._client.close()

    def _post(self, path: str, payload: Mapping[str, Any]) -> dict[str, Any]:
        response = self._client.post(path, json=payload)
        if response.status_code != 202:
            raise AssertionError(
                f"POST {path} for host {self._host_id} answered {response.status_code}: "
                f"{response.text[:2000]}"
            )
        if not response.content:
            # ``POST /agent/logs`` answers 202 Accepted with no body: the API publishes no
            # response shape for a batch, and the agent reads only the status.
            return {}
        body = response.json()
        return body if isinstance(body, dict) else {"raw": body}

    def report(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        """Submit one report and return the ack."""
        return self._post("/agent/reports", payload)

    def logs(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        """Submit one log batch and return the body: empty, since the route answers 202."""
        return self._post("/agent/logs", payload)


class ScriptedAgent:
    """A host the suite enrols and drives over the public ingest contract.

    ``POST /api/v1/hosts`` answers the one-time agent token; the suite then reports with
    it exactly as ``fleetview-agent`` does — same endpoint, same headers, same
    ``(host_id, sequence)`` idempotency key. The host is deleted by the test that
    enrolled it, so a scenario run leaves the seeded fleet of three behind.
    """

    def __init__(self, api: Api, scripted: AgentClient, host: dict[str, Any], name: str) -> None:
        self._api = api
        self._agent = scripted
        self._host = host
        self._name = name
        self._sequence = 0

    @classmethod
    def enrol(
        cls,
        api: Api,
        settings: StackSettings,
        name: str,
        *,
        labels: Mapping[str, str] | None = None,
    ) -> ScriptedAgent:
        """Create the host row and return the agent bound to its token."""
        created = api.post("/hosts", payload={"name": name, "labels": dict(labels or {})})
        host = created["host"]
        agent = AgentClient(settings, host_id=host["id"], token=created["agent_token"])
        return cls(api, agent, host, name)

    @property
    def host_id(self) -> str:
        return str(self._host["id"])

    @property
    def name(self) -> str:
        return self._name

    def report(self, **overrides: Any) -> dict[str, Any]:
        """Post the next report in the host's sequence and return the ack.

        ``sequence`` and ``host_id`` always come from this host; every other member is
        :func:`report_payload`'s, overridable per call.
        """
        self._sequence += 1
        payload = report_payload(self.host_id, self._sequence, **overrides)
        return self._agent.report(payload)

    def batch_logs(
        self,
        source_id: int,
        lines: Sequence[str],
        *,
        level: str = "info",
        sent_at: datetime | None = None,
    ) -> dict[str, Any]:
        """Ship one log batch for a configured source and return the ack."""
        sent_at = sent_at or utc_now()
        payload = {
            "schema_version": 1,
            "host_id": self.host_id,
            "source_id": int(source_id),
            "sent_at": iso(sent_at),
            "dropped": 0,
            "lines": [{"ts": iso(sent_at), "level": level, "message": text} for text in lines],
        }
        return self._agent.logs(payload)

    def delete(self) -> None:
        """Remove the host row and everything the suite configured on it."""
        exchange = self._api.call("DELETE", f"/hosts/{self.host_id}")
        if exchange.status not in (204, 404):
            raise AssertionError(
                f"DELETE /hosts/{self.host_id} answered {exchange.status}: {exchange.body!r}"
            )
        self._agent.close()
