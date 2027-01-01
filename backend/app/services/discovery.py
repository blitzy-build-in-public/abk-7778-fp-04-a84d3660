"""Service discovery, health evaluation and health transitions (plan 0.4.8 feature 5).

A host's services are discovered, never configured. Every accepted report
carries the host's systemd units, process table and listening sockets (plan
0.4.2), and :func:`match_signature` folds those three observations against the
fixed signature catalogue below into the services the host is running. Health is
the worst of what the probes said plus the presence of the process, unit or
socket, so stopping redis flips it to ``down`` on the very report that shows it
gone (plan 0.4.8).

The catalogue is code
---------------------
``SIGNATURES`` and ``GENERIC`` are module constants, not seeded rows: a
signature names a fixed set of unit patterns, process names and ports, and a
change to one is a reviewed code change rather than a data edit (plan 0.4.4).
No table, no configuration file and no admin UI carries a signature.

Failure isolation happens at the caller's boundary
--------------------------------------------------
Matching and health evaluation are pure functions over the report in hand and
never raise: an unknown signature becomes ``generic``, and an inventory that
observed nothing yields no detections and writes nothing. Database work is
different — :func:`apply_inventory` lets a database error propagate instead of
swallowing it, because a half-written transition leaves the service row and its
health history disagreeing. The caller (``app.services.ingest.ingest_report``)
runs this module inside a savepoint and rolls back to it when it raises, so a
defect here costs that report's discovery and never the accepted report itself
(plan 0.4.6's bulkhead rule).

One row per service, one event per transition
---------------------------------------------
``services`` is unique on ``(host_id, signature, unit)`` NULLS NOT DISTINCT, so a
host without systemd — every simulated host, which reports ``systemd: false``
with an empty unit list (plan 0.10.1) — keeps exactly one row per service with
``unit IS NULL`` instead of inserting a new row per report. The row is written
with one ``INSERT ... ON CONFLICT ON CONSTRAINT uq_services_host_signature_unit
DO UPDATE``, so that constraint is the only place the identity is decided:
PostgreSQL treats a null unit as equal to its own null, and two overlapping
reports for one host cannot both insert the same service — the second updates
the row the first created (plan 0.7.2). ``services_health_events`` is a
transition log, not a sample log (plan 0.7.2): an event is appended only when
the status differs from the service's latest event, so a service that stayed
``ok`` for a day has one event.

What a generic detection holds
-------------------------------
A listening socket no signature claims becomes one ``generic`` service per host
carrying every unclaimed port, because the uniqueness above allows a host only
one row with ``unit IS NULL`` whatever its signature; ``display_name`` is the
first unclaimed process name in order, or ``Service`` when the host could not
name a socket's owner. The services table has no process column (plan 0.7.2), so
the process name a match resolves to is reported on the read path beside the
listening ports from the last detection, never stored, and the row is identified
by its ports. A socket bound to a loopback address other than 127.0.0.1 or ::1 is
not a service at all: Docker's embedded resolver listens on 127.0.0.11 inside
every container, and that socket is the host's sandbox, so it is left out of
the catalogue attribution and never becomes a generic detection. The agent
aggregates the same way, so the two sides never disagree about how many generic
rows a host has.

What this module does not do
----------------------------
No audit row (read-only discovery, plan 0.4.3), no probe of its own (the agent
runs the checks and sends their results), no blocking call and no sleep. A
health change is pushed once on ``host:<id>`` as a ``service.health`` envelope
and read back over the usual 30-second poll (plan 0.4.5).
"""

from __future__ import annotations

import ipaddress
import logging
import re
from collections import OrderedDict
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from functools import lru_cache
from typing import Final

from sqlalchemy import insert, select
from sqlalchemy.dialects.postgresql import distinct_on
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Host, Service, ServiceHealthEvent
from app.schemas.agent import (
    InventoryBlock,
    ListeningPort,
    ProcessInfo,
    ServiceCheckResult,
    ServiceSignalIn,
    SystemdUnit,
)
from app.schemas.common import AppError, ErrorCode
from app.schemas.services import (
    ServiceHealthEventRead,
    ServiceRead,
    ServiceStatus,
    ServiceWithStatus,
)
from app.services import realtime

__all__ = [
    "GENERIC",
    "HEALTH_HISTORY_DEFAULT_LIMIT",
    "MAX_LIST_LIMIT",
    "MAX_TRACKED_HOSTS",
    "SIGNATURES",
    "DetectedService",
    "Signature",
    "Transition",
    "apply_inventory",
    "forget_host",
    "health_history",
    "health_status",
    "list_services",
    "match_signature",
    "reset_discovery_state",
]

logger = logging.getLogger(__name__)

# The three statuses ``services_health_events.status`` accepts, from the table's
# CHECK constraint. ``unknown`` belongs to a service that has no event yet and is
# never written to a row.
_STATUS_BY_NAME: Final[dict[str, ServiceStatus]] = {
    "ok": "ok",
    "degraded": "degraded",
    "down": "down",
}

# systemd's running states. ``reloading`` is included because systemd reports it
# while a unit restarts itself: the process is running, so the service is not down.
_RUNNING_UNIT_STATES: Final[frozenset[str]] = frozenset({"active", "reloading"})

# The states that say a unit is not running. Only consulted to word the detail of
# a service the inventory already shows as absent.
_INACTIVE_UNIT_STATES: Final[frozenset[str]] = frozenset({"inactive", "failed", "dead"})

# The two details an absent service reads as (plan 0.4.8): the plan's vocabulary,
# and the reason a stopped service's health event is comprehensible without the
# inventory that produced it.
_DETAIL_UNIT_INACTIVE: Final[str] = "unit inactive"
_DETAIL_PROCESS_MISSING: Final[str] = "process missing"

# Bound on a stored health detail. A probe's reason code is short; a timeout
# message with an embedded URL is not, and this column is rendered verbatim.
_MAX_DETAIL_CHARS: Final[int] = 256

# Bound on one page of services or health events. Neither ``GET /api/v1/services``
# nor ``GET /api/v1/services/{id}/health`` has a cursor (plan 0.7.3), so the cap is
# what keeps each listing bounded. The plan sizes the fleet at 200 hosts with at most
# one row per catalogue signature (plan 0.3.3) — roughly 1,400 rows — so the bound
# sits at 2,000: above a complete fleet list, where a lower cap would silently
# truncate one, and still far below an unbounded table scan.
_MIN_LIST_LIMIT: Final[int] = 1
MAX_LIST_LIMIT: Final[int] = 2000

# The page a health-history read returns when the caller names no ``limit``. It sits
# below ``MAX_LIST_LIMIT`` because this table is a 30-day transition log rather than a
# fleet-sized catalogue: a service that flaps writes a transition per probe, so the
# history is the one list whose rows grow with elapsed time instead of with the fleet,
# and 500 transitions keeps one response small enough for a browser to parse promptly.
# A caller that needs a wider view asks for a larger page, up to ``MAX_LIST_LIMIT``.
HEALTH_HISTORY_DEFAULT_LIMIT: Final[int] = 500

# How many hosts' last detection the in-memory detection cache holds. The plan sizes
# the fleet at 200 hosts (plan 0.3.3), so the bound is five times that.
MAX_TRACKED_HOSTS: Final[int] = 1000


# --------------------------------------------------------------------------- catalogue


@dataclass(frozen=True, slots=True)
class Signature:
    """One known service: the unit patterns, process names and ports that identify it.

    ``units`` holds systemd unit names, where ``*`` is a wildcard so a template
    (``postgresql@*.service``) covers its instances. ``default_check`` is the check
    the agent runs for a service it discovered through this signature when no
    administrator-defined check names it: ``http`` for a web server, ``tcp`` for a
    daemon with a listening port, ``process`` for one that has neither.
    """

    name: str
    display_name: str
    units: tuple[str, ...]
    processes: tuple[str, ...]
    ports: tuple[int, ...]
    default_check: str


# The fixed catalogue (plan 0.4.4). Extending it is a reviewed code change.
SIGNATURES: Final[tuple[Signature, ...]] = (
    # nginx lists 8080 alongside its standard ports because the local stack's
    # nginx listens there (plan 0.10.1) and an unprivileged agent cannot name
    # the owner of a root-owned socket, so the port has to be identified by the
    # catalogue rather than by the process table. The agent's catalogue carries
    # the same three ports.
    Signature("nginx", "nginx", ("nginx.service",), ("nginx",), (80, 443, 8080), "http"),
    Signature(
        "postgres",
        "PostgreSQL",
        ("postgresql.service", "postgresql@*.service"),
        ("postgres",),
        (5432,),
        "tcp",
    ),
    Signature(
        "redis",
        "Redis",
        ("redis.service", "redis-server.service"),
        ("redis-server", "redis"),
        (6379,),
        "tcp",
    ),
    Signature(
        "mysql",
        "MySQL",
        ("mysql.service", "mariadb.service"),
        ("mysqld", "mariadbd"),
        (3306,),
        "tcp",
    ),
    Signature("docker", "Docker", ("docker.service",), ("dockerd",), (2375, 2376), "process"),
)

# The fallback for a listening socket no signature claims. Never an error, never
# an absent service: a host running something the catalogue does not know still
# shows it, with port-based health only (plan 0.4.8).
GENERIC: Final[Signature] = Signature("generic", "Service", (), (), (), "tcp")

_SIGNATURE_BY_NAME: Final[dict[str, Signature]] = {
    signature.name: signature for signature in (*SIGNATURES, GENERIC)
}


@dataclass(frozen=True, slots=True)
class DetectedService:
    """One service a report shows running.

    ``signature`` is a catalogue name. ``unit`` is the unit the host actually
    listed — ``None`` on a host without systemd, where the match came from the
    process table or a listening socket (plan 0.10.1). ``process_name`` is the
    process the match resolved to and is ``None`` for a signature matched only by
    a socket whose owning process the host could not name.
    """

    signature: str
    display_name: str
    unit: str | None
    ports: tuple[int, ...]
    process_name: str | None


@dataclass(frozen=True, slots=True)
class Transition:
    """One health transition :func:`apply_inventory` recorded.

    ``from_status`` is ``unknown`` for a service's first observation, which is
    what a never-probed service reads as (``ServiceRead.status``), so a consumer
    never has to tell "no previous status" from "not healthy".
    """

    service_id: int
    signature: str
    from_status: ServiceStatus
    to_status: ServiceStatus
    occurred_at: datetime


# --------------------------------------------------------------------------- matching


@lru_cache(maxsize=64)
def _unit_regex(pattern: str) -> re.Pattern[str] | None:
    """Compile a unit pattern; ``None`` for a plain name, which needs no regex."""
    if "*" not in pattern:
        return None
    body = ".*".join(re.escape(part) for part in pattern.split("*"))
    return re.compile(body)


def _unit_matches(pattern: str, name: str) -> bool:
    """Return whether the unit ``name`` is the unit ``pattern`` names."""
    compiled = _unit_regex(pattern)
    if compiled is None:
        return pattern == name
    return compiled.fullmatch(name) is not None


def _matched_units(signature: Signature, units: Sequence[SystemdUnit]) -> list[SystemdUnit]:
    """Return every listed unit one of the signature's patterns names."""
    if not signature.units:
        return []
    return [
        unit
        for unit in units
        if any(_unit_matches(pattern, unit.name) for pattern in signature.units)
    ]


def _reported_unit(matched: Sequence[SystemdUnit]) -> str | None:
    """Return the unit a detection reports: the active one when several matched."""
    for unit in matched:
        if unit.active_state in _RUNNING_UNIT_STATES:
            return unit.name
    return matched[0].name if matched else None


# Loopback addresses that name a service the host itself exposes. Docker's
# embedded resolver holds a TCP socket and a UDP one on 127.0.0.11 inside every
# container: that is the host's sandbox, not a service, so a listener bound to
# any other loopback address is skipped — the same rule a topology node's ports
# apply in ``app.services.topology``.
_CANONICAL_LOOPBACK: Final[frozenset[str]] = frozenset({"127.0.0.1", "::1"})


def _sandbox_listener(port: ListeningPort) -> bool:
    """Return whether a listening socket is the host's sandbox rather than a service.

    Only a socket bound to a loopback address other than 127.0.0.1 or ::1 is
    excluded: Docker's embedded resolver answers on 127.0.0.11 inside every
    container at an ephemeral TCP port as well as on 53/udp, and reporting it
    would make the host's own sandbox a ``generic`` service whose implicit tcp
    check reads down. An address that cannot be parsed is kept, because it names
    a socket the host reported and might not be loopback at all.
    """
    text = port.address.strip().split("/", 1)[0].split("%", 1)[0]
    if not text:
        return False
    try:
        address = ipaddress.ip_address(text)
    except ValueError:
        return False
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        address = address.ipv4_mapped
    return address.is_loopback and str(address) not in _CANONICAL_LOOPBACK


def _matched_process(
    signature: Signature,
    processes: Sequence[ProcessInfo],
    listening_ports: Sequence[ListeningPort],
) -> str | None:
    """Return the process name that identifies ``signature`` on this host, if any.

    The process table is read first because it is the fuller observation; a
    listening socket's owning process is the fallback for a process the table did
    not show.
    """
    for process in processes:
        if process.name in signature.processes:
            return process.name
    for port in listening_ports:
        if port.process is not None and port.process in signature.processes:
            return port.process
    return None


def match_signature(
    *,
    units: Sequence[SystemdUnit],
    processes: Sequence[ProcessInfo],
    listening_ports: Sequence[ListeningPort],
) -> list[DetectedService]:
    """Match the signature catalogue against one report's inventory.

    Pure and synchronous: it reads the three sequences it is given and nothing
    else, so a malformed inventory produces fewer detections rather than an
    exception. A signature is detected when one of its units is listed, one of its
    process names is in the process table, or one of its ports is listening — and
    the reported ``unit`` is a listed unit's name only when the host listed one.
    A host that reports no units (``systemd: false``) therefore yields detections
    with ``unit is None``, which the services table's NULLS NOT DISTINCT
    constraint keeps to one row per service (plan 0.10.1).

    ``ports`` is the intersection of the listening ports with the signature's own
    ports when that is non-empty, and otherwise every port a socket of the
    matched process is bound to. Sockets no signature claims collapse into one
    ``generic`` detection: its ports are the unclaimed ones and its name is the
    first unclaimed process name in sorted order (``Service`` when no socket
    owner was resolvable). A socket bound to a non-canonical loopback address is
    Docker's sandbox resolver, not a service: it takes no part in the matching,
    the reported ports or the generic detection.
    """
    # Docker's embedded resolver binds 127.0.0.11 inside every container, and a
    # loopback address other than 127.0.0.1 or ::1 is the host's sandbox rather
    # than an address a client reaches the host on, so those sockets are left
    # out here exactly as a topology node leaves them out of its ports.
    listeners = [port for port in listening_ports if not _sandbox_listener(port)]

    detections: list[DetectedService] = []
    claimed_ports: set[int] = set()
    claimed_processes: set[str] = set()

    for signature in SIGNATURES:
        matched_units = _matched_units(signature, units)
        process_name = _matched_process(signature, processes, listeners)
        signature_ports = sorted({port.port for port in listeners if port.port in signature.ports})
        if not matched_units and process_name is None and not signature_ports:
            continue
        ports = signature_ports or sorted(
            {
                port.port
                for port in listeners
                if port.process is not None and port.process in signature.processes
            }
        )
        detections.append(
            DetectedService(
                signature=signature.name,
                display_name=signature.display_name,
                unit=_reported_unit(matched_units),
                ports=tuple(ports),
                process_name=process_name,
            )
        )
        # What this signature claimed, so its sockets do not resurface as part of
        # the generic detection: every port it reported, plus every socket its
        # process holds, named or not.
        claimed_ports.update(ports)
        claimed_ports.update(signature_ports)
        claimed_processes.update(signature.processes)
        if process_name is not None:
            claimed_processes.add(process_name)

    unmatched = [
        port
        for port in listeners
        if port.port not in claimed_ports
        and not (port.process is not None and port.process in claimed_processes)
    ]
    if unmatched:
        names = sorted({port.process for port in unmatched if port.process})
        primary = names[0] if names else None
        detections.append(
            DetectedService(
                signature=GENERIC.name,
                display_name=primary if primary is not None else GENERIC.display_name,
                unit=None,
                ports=tuple(sorted({port.port for port in unmatched})),
                process_name=primary,
            )
        )
    return detections


# --------------------------------------------------------------------------- health


def _status_of(value: str | None) -> ServiceStatus:
    """Read a stored status as the API's vocabulary; ``unknown`` when there is none."""
    if value is None:
        return "unknown"
    return _STATUS_BY_NAME.get(value, "unknown")


def _max_latency(checks: Sequence[ServiceCheckResult]) -> int | None:
    """Return the slowest latency any check reported, or ``None`` when none did."""
    latencies = [check.latency_ms for check in checks if check.latency_ms is not None]
    return max(latencies) if latencies else None


def _process_names(detected: DetectedService) -> frozenset[str]:
    """Return the process names that would show ``detected`` running."""
    names: set[str] = set()
    if detected.process_name:
        names.add(detected.process_name)
    signature = _SIGNATURE_BY_NAME.get(detected.signature)
    if signature is not None:
        names.update(signature.processes)
    return frozenset(names)


def _matching_units(detected: DetectedService, units: Sequence[SystemdUnit]) -> list[SystemdUnit]:
    """Return the listed units that belong to a detection.

    The unit the detection reports and the signature's own patterns are both
    considered, so a detection a signal named an instance for
    (``postgresql@12-main.service``) still resolves against the template pattern
    the catalogue carries.
    """
    signature = _SIGNATURE_BY_NAME.get(detected.signature)
    patterns = signature.units if signature is not None else ()
    matched: list[SystemdUnit] = []
    for unit in units:
        named = detected.unit is not None and _unit_matches(detected.unit, unit.name)
        if named or any(_unit_matches(pattern, unit.name) for pattern in patterns):
            matched.append(unit)
    return matched


def _absence_detail(detected: DetectedService, signal: ServiceSignalIn | None) -> str:
    """Word why a service the inventory no longer shows is down.

    A unit-keyed service reads ``unit inactive``: the unit is listed and not
    active, or it is gone. Everything else reads ``process missing``. The agent's
    own signal is consulted only here, where its ``state`` can say the unit is
    inactive or failed rather than missing from a host that has no systemd at all.
    """
    if detected.unit is not None:
        return _DETAIL_UNIT_INACTIVE
    if signal is not None and signal.state in _INACTIVE_UNIT_STATES:
        return _DETAIL_UNIT_INACTIVE
    return _DETAIL_PROCESS_MISSING


def _presence(
    detected: DetectedService,
    units: Sequence[SystemdUnit],
    processes: Sequence[ProcessInfo],
    signal: ServiceSignalIn | None,
) -> tuple[bool, str]:
    """Decide whether the inventory still shows ``detected`` running.

    Presence comes from the report's own inventory and never from the agent's
    signal: a signal is the agent's opinion of what it saw, and a host that
    stopped a service must read ``down`` on the report that shows it gone. A
    running unit, a listed process, or — for a signature matched only by a socket
    whose owner the host could not name — the open socket itself is enough.
    """
    for unit in _matching_units(detected, units):
        if unit.active_state in _RUNNING_UNIT_STATES:
            return True, ""
    names = _process_names(detected)
    if any(process.name in names for process in processes):
        return True, ""
    if detected.unit is None and detected.process_name is None and detected.ports:
        return True, ""
    return False, _absence_detail(detected, signal)


def _check_detail(check: ServiceCheckResult) -> str:
    """Render one failing check as the reason its service is not healthy."""
    reason = (check.detail or "").strip()
    return f"{check.name}: {reason}" if reason else f"{check.name}: {check.status}"


def _clip_detail(detail: str) -> str:
    """Keep a stored health detail inside the column's practical bound."""
    text = detail.strip()
    if len(text) <= _MAX_DETAIL_CHARS:
        return text
    return text[: _MAX_DETAIL_CHARS - 3] + "..."


def health_status(
    *,
    signal: ServiceSignalIn | None,
    detected: DetectedService,
    units: Sequence[SystemdUnit],
    processes: Sequence[ProcessInfo],
    checks: Sequence[ServiceCheckResult],
) -> tuple[ServiceStatus, int | None, str]:
    """Return ``(status, latency_ms, detail)`` for one detected service.

    Pure, and returns a status the ``services_health_events.status`` constraint
    accepts. Absence is decided first and overrides every check: a service whose
    process is gone is ``down`` whatever a probe said before it stopped (plan
    0.4.8). A present service takes the worst of its checks — any ``down`` makes
    it ``down``, else any ``degraded`` makes it ``degraded``, else it is ``ok`` —
    and a check that reported ``unknown`` (due, but past the agent's probe budget)
    counts neither as healthy nor as a failure. A service present with no decisive
    check at all is ``ok`` with detail ``present``: it is running and nothing
    contradicts it.

    ``latency_ms`` is the slowest latency any check reported and ``None`` when no
    check produced a measurement.
    """
    latency = _max_latency(checks)
    present, absence = _presence(detected, units, processes, signal)
    if not present:
        return "down", latency, absence
    failed = [check for check in checks if check.status == "down"]
    if failed:
        return "down", latency, _check_detail(failed[0])
    impaired = [check for check in checks if check.status == "degraded"]
    if impaired:
        return "degraded", latency, _check_detail(impaired[0])
    if any(check.status == "ok" for check in checks):
        return "ok", latency, "checks ok"
    return "ok", latency, "present"


# --------------------------------------------------------------------------- merging


@dataclass(frozen=True, slots=True)
class _Candidate:
    """One service to upsert: what the catalogue matched plus the agent's own signal."""

    detected: DetectedService
    signal: ServiceSignalIn | None
    checks: tuple[ServiceCheckResult, ...]


def _merge_signals(
    detections: Sequence[DetectedService],
    signals: Sequence[ServiceSignalIn],
) -> list[_Candidate]:
    """Fold the agent's service signals into the catalogue's detections.

    The catalogue owns a detection's identity — signature, unit and display name —
    so a signal for a signature the catalogue already matched joins that detection
    whatever unit the signal names, and its probe results become the detection's
    checks. A signal the catalogue did not match (a catalogue signature only an
    administrator-defined check referenced, or a name this build does not know)
    becomes a candidate of its own: an unknown name is read as ``generic``, an
    empty unit is no unit, and a generic candidate never carries a unit because
    the services table allows a host only one row with ``unit IS NULL``.
    """
    candidates: list[_Candidate] = [
        _Candidate(detected=detected, signal=None, checks=()) for detected in detections
    ]
    by_signature: dict[str, int] = {
        candidate.detected.signature: index for index, candidate in enumerate(candidates)
    }
    by_key: dict[tuple[str, str | None], int] = {}

    for signal in signals:
        name = signal.signature if signal.signature in _SIGNATURE_BY_NAME else GENERIC.name
        unit = None if name == GENERIC.name else (signal.unit or None)
        index = by_signature.get(name)
        if index is None:
            index = by_key.get((name, unit))
        if index is None:
            signature = _SIGNATURE_BY_NAME[name]
            candidates.append(
                _Candidate(
                    detected=DetectedService(
                        signature=name,
                        display_name=signature.display_name,
                        unit=unit,
                        ports=tuple(sorted(set(signal.ports))),
                        process_name=None,
                    ),
                    signal=signal,
                    checks=tuple(signal.checks),
                )
            )
            by_key[(name, unit)] = len(candidates) - 1
            continue
        current = candidates[index]
        candidates[index] = _Candidate(
            detected=replace(
                current.detected,
                ports=tuple(sorted(set(current.detected.ports) | set(signal.ports))),
            ),
            signal=current.signal if current.signal is not None else signal,
            checks=current.checks + tuple(signal.checks),
        )
        if name in by_signature:
            continue
        by_key[(name, unit)] = index
    return candidates


# --------------------------------------------------------------------------- transitions


def _aware(moment: datetime | None) -> datetime:
    """Return ``moment`` as an aware UTC datetime, defaulting to the current instant."""
    if moment is None:
        return datetime.now(tz=UTC)
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ValueError("now must be timezone-aware (UTC)")
    return moment.astimezone(UTC)


async def _upsert_service(
    session: AsyncSession,
    host_id: str,
    detected: DetectedService,
    moment: datetime,
) -> int:
    """Return the id of the host's row for ``detected``, inserting it when absent.

    One statement, with the table's identity constraint doing the matching:
    ``uq_services_host_signature_unit`` is ``UNIQUE NULLS NOT DISTINCT (host_id,
    signature, unit)``, so PostgreSQL treats two null units as equal and resolves a
    systemd-less host's report onto the row it already has instead of inserting a
    second one. Reading the row and then inserting it would be a check-then-act that
    re-implements that constraint in application code: discovery is not serialised
    per host, so two overlapping reports for one host — a spooled replay meeting a
    live report, or a client retry — could both miss the read and the loser would
    fail on the constraint, rolling back its discovery savepoint and failing the
    ingest discovery stage. ``first_seen_at`` is written by the insert alone and is
    absent from the update set, so it is never rewritten; ``last_seen_at`` and the
    display name follow what the host reported.

    The status the row was last recorded at is not read here: the caller resolves
    the newest health event of every service the report touches in one batched
    read over the upserted rows, so a report costs one health-event query rather
    than one per candidate.
    """
    statement = (
        pg_insert(Service)
        .values(
            host_id=host_id,
            signature=detected.signature,
            display_name=detected.display_name,
            unit=detected.unit,
            first_seen_at=moment,
            last_seen_at=moment,
        )
        .on_conflict_do_update(
            constraint="uq_services_host_signature_unit",
            set_={"last_seen_at": moment, "display_name": detected.display_name},
        )
        .returning(Service.id)
    )
    return int((await session.execute(statement)).scalar_one())


async def _other_services(
    session: AsyncSession,
    host_id: str,
    handled: set[int],
) -> list[Service]:
    """Return the host's service rows this report did not show running, in id order.

    The exclusion is a predicate in the query rather than a filter in Python: this
    runs for every accepted report of every host, so PostgreSQL answers only the
    rows the caller still has to mark ``down``. The predicate is applied only when
    ``handled`` is non-empty, where it would exclude nothing.
    """
    statement = select(Service).where(Service.host_id == host_id)
    if handled:
        statement = statement.where(Service.id.not_in(handled))
    statement = statement.order_by(Service.id)
    rows = (await session.execute(statement)).scalars().all()
    return list(rows)


async def _append_event(
    session: AsyncSession,
    service_id: int,
    status: ServiceStatus,
    latency_ms: int | None,
    detail: str,
    moment: datetime,
) -> None:
    """Append one health transition row; callers only pass a stored status."""
    await session.execute(
        insert(ServiceHealthEvent).values(
            service_id=service_id,
            status=status,
            latency_ms=latency_ms,
            detail=_clip_detail(detail) or None,
            created_at=moment,
        )
    )


def _publish_change(
    host_id: str,
    service_id: int,
    signature: str,
    status: ServiceStatus,
    latency_ms: int | None,
    moment: datetime,
) -> None:
    """Push one health change on the host's topic (plan 0.4.5).

    ``realtime.publish`` is synchronous and never raises, so a browser that cannot
    keep up cannot slow ingest down.
    """
    realtime.publish(
        f"host:{host_id}",
        "service.health",
        {
            "service_id": service_id,
            "signature": signature,
            "status": status,
            "latency_ms": latency_ms,
        },
        now=moment,
    )


# Ports and the matched process name are not columns of ``services`` (plan 0.7.2):
# the open socket and the running process are the evidence for them, so a stored
# copy would outlive the process that held it. The last detection is therefore
# remembered per host here, bounded and oldest-first evicted, purely so the read
# path can show the ports each service was listening on and the process name the
# catalogue match resolved to. A restart reads both as absent until the agent's
# next report, which is the same answer a service that stopped listening gives.
@dataclass(frozen=True, slots=True)
class _RememberedDetection:
    """What the read path shows of one service from its host's last detection."""

    ports: tuple[int, ...]
    process: str | None


_NO_DETECTION: Final[_RememberedDetection] = _RememberedDetection(ports=(), process=None)

_detections_by_host: OrderedDict[str, dict[tuple[str, str | None], _RememberedDetection]] = (
    OrderedDict()
)


def _remember_detections(
    host_id: str,
    detections: dict[tuple[str, str | None], _RememberedDetection],
) -> None:
    """Remember the ports and process name of every service ``host_id`` reported."""
    _detections_by_host[host_id] = detections
    _detections_by_host.move_to_end(host_id)
    while len(_detections_by_host) > MAX_TRACKED_HOSTS:
        _detections_by_host.popitem(last=False)


def _remembered(host_id: str, signature: str, unit: str | None) -> _RememberedDetection:
    """Return what this process last saw for ``signature`` on the host."""
    return _detections_by_host.get(host_id, {}).get((signature, unit), _NO_DETECTION)


def forget_host(host_id: str) -> None:
    """Drop the ports and process names remembered for a deleted host."""
    _detections_by_host.pop(host_id, None)


def reset_discovery_state() -> None:
    """Forget the remembered ports and process names of every host (a cold service).

    ``_detections_by_host`` is this module's only process state, and it is module
    state by design: ports and the matched process name are not columns of
    ``services`` (plan 0.7.2), so a restart reads them as absent until the agent's
    next report, the same answer a service that stopped listening gives. Never a
    production operation — :func:`forget_host` is what a deleted host calls — and
    it exists for tests that need a cold service, so one test's inventory cannot
    leave ports or a process name behind that the next test reads.
    """
    _detections_by_host.clear()


async def apply_inventory(
    session: AsyncSession,
    host: Host,
    inventory: InventoryBlock,
    signals: Sequence[ServiceSignalIn] = (),
    *,
    now: datetime | None = None,
) -> list[Transition]:
    """Upsert the services one report shows and append its health transitions.

    Called by ingest for every report it evaluates, never for a duplicate whose
    evaluation was skipped. What it does, in order:

    1. Match the catalogue against the report's units, processes and listening
       sockets, folding the agent's own ``signals`` in (the catalogue owns
       identity, the signals supply probe results).
    2. Upsert one ``services`` row per detection with one ``INSERT ... ON CONFLICT
       ON CONSTRAINT uq_services_host_signature_unit DO UPDATE``: the table's NULLS
       NOT DISTINCT identity keeps a systemd-less host to one row per service, a
       concurrent report for the same service updates that row instead of failing
       on the constraint, and ``first_seen_at`` is never rewritten.
    3. Read the newest ``services_health_events`` row of every service the report
       touches — the candidates and the host's stale rows — in one batched query,
       then compute each candidate's health and append an event **only when the
       status differs from that service's latest event** — health history is a
       transition log, not a sample log (plan 0.7.2).
    4. For a service the host no longer shows at all, append one ``down`` event
       and keep its row, so the health history stays continuous and the Services
       screen can still show the last known state.
    5. Push every status change as a ``service.health`` envelope on
       ``host:<id>`` (plan 0.4.5) and return the transitions.

    An inventory that observed nothing — no units, no processes, no listening
    sockets and no signals — returns ``[]`` and writes nothing: that is a report
    that could not say what the host runs, not proof that everything stopped.

    A database error is **not** swallowed: the caller runs this inside a savepoint
    and rolls back to it, so a defect here loses that report's discovery and never
    the accepted report itself (plan 0.4.6).
    """
    moment = _aware(now)
    units = tuple(inventory.units) if inventory.systemd else ()
    processes = tuple(inventory.processes)
    listening_ports = tuple(inventory.listening_ports)
    signal_list = tuple(signals)

    if not (units or processes or listening_ports or signal_list):
        return []

    detections = match_signature(
        units=units,
        processes=processes,
        listening_ports=listening_ports,
    )
    candidates = _merge_signals(detections, signal_list)

    transitions: list[Transition] = []
    handled: set[int] = set()
    remembered: dict[tuple[str, str | None], _RememberedDetection] = {}
    evaluated: list[tuple[int, DetectedService, ServiceStatus, int | None, str]] = []

    for candidate in candidates:
        detected = candidate.detected
        remembered[(detected.signature, detected.unit)] = _RememberedDetection(
            ports=detected.ports,
            process=detected.process_name,
        )
        service_id = await _upsert_service(session, host.id, detected, moment)
        handled.add(service_id)
        status, latency, detail = health_status(
            signal=candidate.signal,
            detected=detected,
            units=units,
            processes=processes,
            checks=candidate.checks,
        )
        evaluated.append((service_id, detected, status, latency, detail))

    stale = await _other_services(session, host.id, handled)
    touched = handled | {int(row.id) for row in stale}
    # One read for the whole report, taken before any health event is appended so
    # every service's previous status comes from the state the report arrived on:
    # a report costs one health-event query rather than one per candidate plus one
    # per stale row.
    latest: dict[int, ServiceHealthEvent] = (
        await _latest_events(session, sorted(touched)) if touched else {}
    )

    for service_id, detected, status, latency, detail in evaluated:
        event = latest.get(service_id)
        previous = _status_of(event.status if event is not None else None)
        if status == previous:
            continue
        await _append_event(session, service_id, status, latency, detail, moment)
        _publish_change(host.id, service_id, detected.signature, status, latency, moment)
        transitions.append(
            Transition(
                service_id=service_id,
                signature=detected.signature,
                from_status=previous,
                to_status=status,
                occurred_at=moment,
            )
        )

    for row in stale:
        event = latest.get(int(row.id))
        previous = _status_of(event.status if event is not None else None)
        if previous == "down":
            continue
        detail = _DETAIL_UNIT_INACTIVE if row.unit is not None else _DETAIL_PROCESS_MISSING
        await _append_event(session, int(row.id), "down", None, detail, moment)
        _publish_change(host.id, int(row.id), row.signature, "down", None, moment)
        transitions.append(
            Transition(
                service_id=int(row.id),
                signature=row.signature,
                from_status=previous,
                to_status="down",
                occurred_at=moment,
            )
        )

    _remember_detections(host.id, remembered)
    return transitions


# --------------------------------------------------------------------------- read path


def _page_size(limit: int) -> int:
    """Clamp a caller's page size into the bound this module serves."""
    return max(_MIN_LIST_LIMIT, min(MAX_LIST_LIMIT, int(limit)))


def _aware_moment(value: datetime, field: str) -> datetime:
    """Refuse a naive bound rather than reading it as local time."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise AppError(
            code=ErrorCode.validation_error,
            message=f"{field} must be a timezone-aware timestamp",
            status_code=400,
            details={"field": field},
        )
    return value.astimezone(UTC)


async def _latest_events(
    session: AsyncSession,
    service_ids: Sequence[int],
) -> dict[int, ServiceHealthEvent]:
    """Return the newest health event of every service id that has one.

    One query for every service in hand, and PostgreSQL returns one row per
    service — its newest event — instead of every transition the table still
    holds for it: the statement applies no age bound, because retention deletes
    a transition once it passes the 30-day window ``services_health_events`` is
    kept for (plan 0.4.4) yet keeps every service's newest event at any age,
    that row being the service's current status rather than history. A list
    page holds up to ``MAX_LIST_LIMIT`` services and a report touches every
    service of one host, and a flapping service accumulates thousands of events,
    so fetching them all would grow with the table rather than with the fleet.
    ``DISTINCT ON`` is what moves that reduction into the database; the order
    inside each service is newest-first with the identity as tie-break, so the
    newest event is one definite row even when two transitions share an instant.
    """
    statement = (
        select(ServiceHealthEvent)
        .where(ServiceHealthEvent.service_id.in_(list(service_ids)))
        .order_by(
            ServiceHealthEvent.service_id,
            ServiceHealthEvent.created_at.desc(),
            ServiceHealthEvent.id.desc(),
        )
        .ext(distinct_on(ServiceHealthEvent.service_id))
    )
    events = (await session.execute(statement)).scalars().all()
    return {int(event.service_id): event for event in events}


async def list_services(
    session: AsyncSession,
    *,
    host_id: str | None = None,
    signature: str | None = None,
    limit: int = 500,
) -> list[ServiceWithStatus]:
    """Return discovered services with their current health, ordered by host then signature.

    An empty list is a valid answer and never a 404: a host that runs nothing the
    catalogue recognises, and a fleet whose hosts have not reported yet, both read
    as no services (plan 0.4.8). ``status`` is the status recorded by the
    service's latest health event — ``unknown`` for a service that has none.

    ``last_check`` is when discovery last evaluated the service: the backend
    receipt time of the host's latest accepted report (``hosts.last_report_at``),
    which every accepted report advances because it re-evaluates every service row
    the host has — the candidates and the stale rows alike. Health events are
    written only on a status change (plan 0.7.2), so an event's ``created_at``
    stays at the discovery time for a service that stays healthy and would age
    without bound; the event is the fallback for a row whose host carries no
    report yet, and a service with no event at all has never been probed, so its
    ``last_check`` is ``None`` and it stays distinguishable from a healthy one.

    ``ports`` and ``process`` come from the last detection this process saw for
    the service, not from the database: a port's evidence is the open socket and a
    process's is the running process, and a stored copy would outlive both (plan
    0.7.2). ``process`` is ``None`` when the host named none — a service matched
    only by a unit or an agent signal.
    """
    page_size = _page_size(limit)
    statement = select(Service, Host.name, Host.last_report_at).join(
        Host, Host.id == Service.host_id
    )
    if host_id is not None:
        statement = statement.where(Service.host_id == host_id)
    if signature is not None:
        statement = statement.where(Service.signature == signature)
    statement = statement.order_by(Host.name, Service.signature, Service.unit, Service.id).limit(
        page_size
    )
    rows = (await session.execute(statement)).all()
    if not rows:
        return []

    latest = await _latest_events(session, [int(row[0].id) for row in rows])
    items: list[ServiceWithStatus] = []
    for row in rows:
        service = row[0]
        host_last_report_at = row[2]
        event = latest.get(int(service.id))
        status = _status_of(event.status if event is not None else None)
        remembered = _remembered(service.host_id, service.signature, service.unit)
        items.append(
            ServiceWithStatus(
                service=ServiceRead(
                    id=int(service.id),
                    signature=service.signature,
                    display_name=service.display_name,
                    unit=service.unit,
                    first_seen_at=service.first_seen_at,
                    last_seen_at=service.last_seen_at,
                    status=status,
                    ports=list(remembered.ports),
                    process=remembered.process,
                ),
                status=status,
                # The host's latest receipt instant rather than the event's: an event is
                # written only on a status change, so a healthy service's newest event
                # stays at its discovery time while every report re-checks it.
                last_check=(
                    (host_last_report_at or event.created_at) if event is not None else None
                ),
            )
        )
    return items


async def health_history(
    session: AsyncSession,
    service_id: int,
    start: datetime | None = None,
    stop: datetime | None = None,
    limit: int = HEALTH_HISTORY_DEFAULT_LIMIT,
) -> list[ServiceHealthEventRead]:
    """Return one service's health transitions oldest-first inside a half-open window.

    The window is ``created_at >= start AND created_at < stop``: ``start`` is
    inclusive and ``stop`` is not, so two adjacent windows never both report the
    transition on their shared boundary. Both bounds are aware timestamps — a
    naive bound is ``validation_error`` — and an inverted window (``start`` after
    ``stop``) is ``invalid_range`` at 400.

    Every read is bounded: ``limit`` defaults to ``HEALTH_HISTORY_DEFAULT_LIMIT``
    (500 transitions) and is clamped through this module's page bound, 1 to
    ``MAX_LIST_LIMIT`` (2,000). The window is not a row bound on its own —
    ``services_health_events`` is a transition log, so a service that flaps writes
    a transition per probe — and no value of ``limit``, ``None`` included, lifts
    the cap. Because the order is oldest-first, a window holding more transitions
    than the page answers its oldest ``limit`` rows.

    An empty list is the honest answer for a service that has never changed
    status. A ``service_id`` that names no service is ``404 not_found``, not an
    empty history, so a mistyped id never looks like a service that never moved.
    """
    if start is not None:
        start = _aware_moment(start, "start")
    if stop is not None:
        stop = _aware_moment(stop, "stop")
    if start is not None and stop is not None and start > stop:
        raise AppError(
            code=ErrorCode.invalid_range,
            message="start must not be after stop",
            status_code=400,
            details={"start": start.isoformat(), "stop": stop.isoformat()},
        )

    page_size = _page_size(limit)
    found = await session.scalar(select(Service.id).where(Service.id == service_id))
    if found is None:
        raise AppError(
            code=ErrorCode.not_found,
            message=f"service {service_id} not found",
            status_code=404,
            details={"service_id": service_id},
        )

    statement = select(ServiceHealthEvent).where(ServiceHealthEvent.service_id == service_id)
    if start is not None:
        statement = statement.where(ServiceHealthEvent.created_at >= start)
    if stop is not None:
        statement = statement.where(ServiceHealthEvent.created_at < stop)
    statement = statement.order_by(
        ServiceHealthEvent.created_at.asc(), ServiceHealthEvent.id.asc()
    ).limit(page_size)
    events = (await session.execute(statement)).scalars().all()
    return [
        ServiceHealthEventRead(
            status=_status_of(event.status),
            latency_ms=event.latency_ms,
            detail=event.detail,
            created_at=event.created_at,
        )
        for event in events
    ]
