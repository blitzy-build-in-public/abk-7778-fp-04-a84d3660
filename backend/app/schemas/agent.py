"""Wire contract shared with the Fleetview Go agent.

Every model in this module is **agent-originated**: it is what ``fleetview-agent``
sends to the control plane over HTTPS ingest and the agent control channel, and
what the control plane answers it with. That origin decides the tolerance rule
applied to every model here — ``ConfigDict(extra="ignore")`` — because a newer
agent release may add fields behind the same ``schema_version``, and a backend
that refused unknown keys would drop whole reports from a compatible agent. The
strictness is kept where it decides behaviour: ``schema_version`` (only the
versions in :data:`SUPPORTED_SCHEMA_VERSIONS` are accepted), ``host_id`` (a
ULID) and ``sequence``. Collection sizes and the log batch's ``source_id`` are
bounded as well: an agent's own payload caps are not a server-side control, so
the boundary refuses an over-sized or out-of-range body as ``422`` instead of
turning one authenticated-agent request into an unbounded bulk INSERT or an
unbounded cache entry. The dashboard-facing schema modules do the opposite
(``extra="forbid"``) because their input arrives from a browser.

Field names are the agent's JSON exactly (plan 0.4.2): the Go side marshals these
keys, so a rename here silently drops the value from every report.

This module imports no other ``app`` module besides ``app.schemas.common``.
``app.services``, ``app.api``, ``app.agent_hub`` and ``app.schemas.logs`` import
from here, never the reverse, which is what keeps it importable on its own.
"""

from __future__ import annotations

import re
from typing import Any, Final, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.schemas.common import ULID, UtcDatetime, validated_text

__all__ = [
    "SUPPORTED_SCHEMA_VERSIONS",
    "AgentFrameEnvelope",
    "AgentLogBatch",
    "AgentLogLine",
    "AgentReport",
    "ConnectionInfo",
    "ContainerInfo",
    "CpuMetrics",
    "DiskMetrics",
    "InterfaceInfo",
    "InventoryBlock",
    "ListeningPort",
    "LogSourceInfo",
    "MemMetrics",
    "MetricsBlock",
    "NetMetrics",
    "ProcessInfo",
    "ReportAck",
    "ServiceCheckResult",
    "ServiceSignalIn",
    "SystemdUnit",
]

# Caps on the collections this contract carries, enforced at the agent ingest boundary.
# Each one exists because the agent's own payload caps are not a server-side control: a
# compromised or misbehaving host can POST any body it likes, and every collection below
# becomes either one unbounded bulk INSERT (``AgentLogBatch.lines`` through
# ``app.services.logs.store``) or one unbounded in-memory entry in the topology cache
# (``InventoryBlock``). Each value mirrors the agent cap it stands for, so a conforming
# agent's report still validates, and is a documented generous bound where the agent
# itself has no cap.
#
# The inventory caps are the agent's own: ``agent/internal/collector/snapshot.go``
# maxReportInterfaces, maxReportFilesystems and maxReportNetInterfaces (64 each);
# ``ports_conns.go`` maxReportListeningPorts (1024) and maxReportConnections (2048);
# ``processes.go`` maxReportProcesses (1024); ``systemd.go`` maxReportUnits (512);
# ``docker_inventory.go`` maxReportContainers (256).

# Mirrors agent/internal/collector/snapshot.go maxReportFilesystems.
_MAX_REPORT_FILESYSTEMS: Final[int] = 64

# Mirrors agent/internal/collector/snapshot.go maxReportNetInterfaces.
_MAX_REPORT_NET_INTERFACES: Final[int] = 64

# The agent caps no interface's address list, so this is a generous bound rather than a
# mirror: a host carrying 256 addresses on one interface is already unusual, and the
# list cannot be made arbitrarily large either way.
_MAX_INTERFACE_ADDRESSES: Final[int] = 256

# The agent mirrors the Docker daemon's port bindings verbatim and caps neither list, so
# the two container bounds are generous ones: far above the bindings and labels any real
# container publishes.
_MAX_CONTAINER_PORTS: Final[int] = 1024
_MAX_CONTAINER_LABELS: Final[int] = 256

# Mirrors agent/internal/collector/snapshot.go maxReportInterfaces.
_MAX_REPORT_INTERFACES: Final[int] = 64

# Mirrors agent/internal/collector/ports_conns.go maxReportListeningPorts.
_MAX_REPORT_LISTENING_PORTS: Final[int] = 1024

# Mirrors agent/internal/collector/ports_conns.go maxReportConnections.
_MAX_REPORT_CONNECTIONS: Final[int] = 2048

# Mirrors agent/internal/collector/processes.go maxReportProcesses.
_MAX_REPORT_PROCESSES: Final[int] = 1024

# Mirrors agent/internal/collector/systemd.go maxReportUnits.
_MAX_REPORT_UNITS: Final[int] = 512

# Mirrors agent/internal/collector/docker_inventory.go maxReportContainers.
_MAX_REPORT_CONTAINERS: Final[int] = 256

# Mirrors agent/internal/config/config.go MaxLogSources.
_MAX_REPORT_LOG_SOURCES: Final[int] = 128

# The agent emits one row per matched catalogue signature plus one generic row (6 rows
# today), so 64 leaves room for a larger catalogue while keeping the list bounded.
_MAX_REPORT_SERVICES: Final[int] = 64

# Mirrors agent/internal/config/config.go MaxServiceChecks: the most configured
# administrator-defined checks one host may carry.
_MAX_REPORT_SERVICE_CHECKS: Final[int] = 128

# One service's checks: every check configured on the host plus one implicit TCP check
# per listening port attributed to the service (_MAX_REPORT_LISTENING_PORTS).
_MAX_SERVICE_CHECKS: Final[int] = _MAX_REPORT_SERVICE_CHECKS + _MAX_REPORT_LISTENING_PORTS

# The agent keeps a 1,000-line ring buffer per log source, which is the most a single
# batch can carry — its tailer drains the ring 500 lines at a time
# (agent/internal/tailer/tailer.go defaultMaxBatchLines). One batch is one bulk INSERT,
# so this bound is what keeps that statement and the memory to build it finite.
_MAX_LOG_BATCH_LINES: Final[int] = 1000

# The largest id ``log_entries.source_id`` can hold: that column is a signed 64-bit
# ``BIGINT`` and ``log_sources.id`` is a BIGINT identity, so an id at or below zero names
# no row an identity column assigned and a larger number cannot be bound for the lookup
# without a driver error. A body id outside that range is the caller's mistake, so it is
# refused at the contract as ``422`` instead of reaching the query and answering
# ``500 internal_error`` — the same bound and reasoning as ``_MAX_TARGET_ID`` in
# ``app.schemas.deployments``.
_MAX_BIGINT: Final[int] = 2**63 - 1


class CpuMetrics(BaseModel):
    """Whole-host CPU utilisation: the aggregate series tagged ``cpu=cpu-total``.

    ``usage_total`` is deliberately not a field: it is derived as ``100 -
    usage_idle`` at alert evaluation (plan 0.4.6) and is never stored a second
    time. Per-core series are absent because cardinality multiplies with core
    count while no dashboard query groups by core (plan 0.4.4).
    """

    model_config = ConfigDict(extra="ignore", allow_inf_nan=False)

    usage_user: float = Field(ge=0, le=100)
    usage_system: float = Field(ge=0, le=100)
    usage_idle: float = Field(ge=0, le=100)
    usage_iowait: float = Field(ge=0, le=100)
    usage_steal: float = Field(ge=0, le=100)


class MemMetrics(BaseModel):
    """Whole-host memory and swap, in percent and bytes."""

    model_config = ConfigDict(extra="ignore", allow_inf_nan=False)

    used_percent: float = Field(ge=0, le=100)
    used_bytes: int = Field(ge=0)
    available_bytes: int
    total_bytes: int
    cached_bytes: int
    swap_used_percent: float = Field(ge=0, le=100)


class DiskMetrics(BaseModel):
    """One filesystem's usage, tagged ``device``/``path``/``fstype``.

    ``tmpfs`` is stored but excluded from alert evaluation (plan 0.4.4): a
    memory-backed mount has no meaningful "disk full" threshold, and including
    it would fire on every host that uses one.
    """

    model_config = ConfigDict(extra="ignore", allow_inf_nan=False)

    device: str
    path: str
    fstype: str
    used_percent: float = Field(ge=0, le=100)
    used_bytes: int
    free_bytes: int
    total_bytes: int
    inodes_free: int


class NetMetrics(BaseModel):
    """One network interface's throughput and error counters.

    ``recv_bps`` and ``sent_bps`` are bytes per second averaged over the report
    interval; the error counters are cumulative since boot, so a consumer reads
    their delta rather than their value.
    """

    model_config = ConfigDict(extra="ignore", allow_inf_nan=False)

    interface: str
    recv_bps: float = Field(ge=0)
    sent_bps: float = Field(ge=0)
    recv_errors: int = Field(ge=0)
    sent_errors: int = Field(ge=0)


class MetricsBlock(BaseModel):
    """The four metric families of one report (plan 0.4.2).

    ``allow_inf_nan=False`` on the block and on each family rejects a NaN or an
    infinity from a broken host at the boundary, instead of letting it reach
    InfluxDB and poison every aggregate computed over the series.

    ``cpu`` is the one optional family: a report whose cycle carried no CPU
    measurement — the first collection after an agent start or restart, counters
    that went backwards, an unreadable ``/proc/stat`` — omits the ``cpu`` object
    from the payload and arrives here with ``cpu`` as ``None``, never as a zeroed
    reading the backend would derive into 100% busy.

    ``disk`` and ``net`` are bounded at the agent's own report caps — 64
    filesystems and 64 interfaces — because an agent's caps are not a server-side
    control: they are enforced by the sender, on a payload this backend did not
    build, so the boundary sets its own ceiling. A conforming agent never reaches
    it.
    """

    model_config = ConfigDict(extra="ignore", allow_inf_nan=False)

    cpu: CpuMetrics | None = None
    mem: MemMetrics
    disk: list[DiskMetrics] = Field(default_factory=list, max_length=_MAX_REPORT_FILESYSTEMS)
    net: list[NetMetrics] = Field(default_factory=list, max_length=_MAX_REPORT_NET_INTERFACES)


class InterfaceInfo(BaseModel):
    """One network interface with its addresses and link state.

    ``addresses`` holds IPv4 and IPv6 literals as the host reports them,
    unscoped, so hosts and external endpoints can be resolved by address when
    the topology map is built (plan 0.4.8). The agent caps no address list, so the
    boundary's 256-entry bound is a generous one rather than a mirror of an agent
    constant: it refuses only a payload no real interface produces.
    """

    model_config = ConfigDict(extra="ignore")

    name: str
    mac: str | None = None
    addresses: list[str] = Field(default_factory=list, max_length=_MAX_INTERFACE_ADDRESSES)
    up: bool = True


class ListeningPort(BaseModel):
    """One listening TCP or UDP socket, with its owning process when known.

    ``pid`` and ``process`` are optional because a socket owned by another user
    is still a listening port: losing the owner must not lose the port from the
    topology node.
    """

    model_config = ConfigDict(extra="ignore")

    protocol: Literal["tcp", "udp"]
    address: str
    port: int = Field(ge=0, le=65535)
    pid: int | None = None
    process: str | None = None


class ConnectionInfo(BaseModel):
    """One established connection, local and remote endpoint included.

    Edges of the topology map come from these: an established connection whose
    remote address matches another managed host is an inter-host edge, and one
    whose remote address belongs to no managed host is an external leaf
    (plan 0.4.8).
    """

    model_config = ConfigDict(extra="ignore")

    protocol: Literal["tcp", "udp"]
    local_address: str
    local_port: int
    remote_address: str
    remote_port: int
    state: str
    pid: int | None = None
    process: str | None = None


class ProcessInfo(BaseModel):
    """One row of the host's process table.

    ``cmdline_hash`` is a hash of the command line, never the command line
    itself (plan 0.4.2): a process argument list routinely carries a password,
    a token or a connection string, and an inventory is not a place for one.
    """

    model_config = ConfigDict(extra="ignore")

    pid: int
    ppid: int | None = None
    name: str
    user: str | None = None
    cpu_percent: float = 0.0
    rss_bytes: int = 0
    start_time: UtcDatetime | None = None
    cmdline_hash: str | None = None


class SystemdUnit(BaseModel):
    """One systemd unit's state, as ``systemctl show`` reports it."""

    model_config = ConfigDict(extra="ignore")

    name: str
    active_state: str
    sub_state: str | None = None
    enabled: bool | None = None


class ContainerInfo(BaseModel):
    """One container on the host, running or stopped.

    ``ports`` stays a list of loose mappings because the Engine API's port
    binding shape is the daemon's, not this product's, and the dashboard reads
    it verbatim. ``compose_project`` lets a deployment target's compose service
    be matched to its containers.

    ``ports`` (1,024 entries) and ``labels`` (256 entries) are bounded here even
    though the agent mirrors both verbatim and caps neither: they arrive from a
    host's Docker daemon, not from this product, so the boundary sets its own
    generous ceiling rather than letting one container carry an arbitrary list.
    """

    model_config = ConfigDict(extra="ignore")

    id: str
    name: str
    image: str
    image_digest: str | None = None
    state: str
    status: str | None = None
    ports: list[dict[str, Any]] = Field(default_factory=list, max_length=_MAX_CONTAINER_PORTS)
    labels: dict[str, str] = Field(default_factory=dict, max_length=_MAX_CONTAINER_LABELS)
    compose_project: str | None = None


class LogSourceInfo(BaseModel):
    """One configured log source as the agent currently sees it on disk.

    ``id`` is the agent-side source identifier: it is ``log_sources.id`` as a
    string, which is how the log batch's integer ``source_id`` is attributed
    back to a configured source.
    """

    model_config = ConfigDict(extra="ignore")

    id: str
    path: str
    size_bytes: int = 0
    inode: int | None = None


class InventoryBlock(BaseModel):
    """The host facts a report carries beyond the four metric families (plan 0.4.2).

    Service discovery, topology and uptime cannot be computed from CPU, memory,
    disk and network alone, which is why the agent also reports what it runs
    and what it listens on.

    ``systemd`` records whether the host has systemd at all: a container or a
    non-systemd host reports ``False`` with an empty ``units`` list, service
    discovery then falls back to process and listening-port signatures, and a
    ``service_kind=systemd`` deployment target fails with
    ``systemd_unavailable`` before any git work (plan 0.4.3, 0.10.1).

    ``container_runtime_error`` carries the stable code ``runtime_unavailable``
    when the agent could not reach the host's Docker daemon, and is ``None``
    when the daemon answered — including a host with no containers — so a
    reader can tell an unreachable daemon from an empty host (plan 0.3.3). It
    is a plain string rather than a literal vocabulary so that a status code a
    newer agent introduces still validates instead of failing the whole report.

    Every collection is capped at the agent's own report cap — ``interfaces`` 64,
    ``listening_ports`` 1,024, ``connections`` 2,048, ``processes`` 1,024,
    ``units`` 512, ``containers`` 256 and ``log_sources`` 128 — because the
    control plane caches an inventory block per host and the agent's caps are not
    a server-side control. A conforming agent never reaches a bound, so the caps
    cost nothing and an unbounded payload never becomes unbounded memory.
    """

    model_config = ConfigDict(extra="ignore")

    hostname: str
    fqdn: str | None = None
    os: str = ""
    kernel: str = ""
    arch: str = ""
    boot_time: UtcDatetime | None = None
    uptime_seconds: int = 0
    load1: float = 0.0
    load5: float = 0.0
    load15: float = 0.0
    interfaces: list[InterfaceInfo] = Field(default_factory=list, max_length=_MAX_REPORT_INTERFACES)
    listening_ports: list[ListeningPort] = Field(
        default_factory=list, max_length=_MAX_REPORT_LISTENING_PORTS
    )
    connections: list[ConnectionInfo] = Field(
        default_factory=list, max_length=_MAX_REPORT_CONNECTIONS
    )
    processes: list[ProcessInfo] = Field(default_factory=list, max_length=_MAX_REPORT_PROCESSES)
    units: list[SystemdUnit] = Field(default_factory=list, max_length=_MAX_REPORT_UNITS)
    containers: list[ContainerInfo] = Field(default_factory=list, max_length=_MAX_REPORT_CONTAINERS)
    log_sources: list[LogSourceInfo] = Field(
        default_factory=list, max_length=_MAX_REPORT_LOG_SOURCES
    )
    systemd: bool = True
    container_runtime_error: str | None = None


class ServiceCheckResult(BaseModel):
    """The outcome of one health check the agent ran against a service.

    ``latency_ms`` is whole milliseconds, the unit the agent's probe publishes
    (``int64`` ms, sub-millisecond attempts report 0 — plan 0.4.2) and the one
    ``services_health_events.latency_ms`` stores as an INTEGER column (plan
    0.7.2), so a fractional value is refused rather than losing its fraction.
    It is ``None`` when no attempt produced a measurement. ``detail`` carries a
    stable reason code rather than prose. ``status`` defaults to ``unknown`` so
    a check that did not run is never read as ``ok``.
    """

    model_config = ConfigDict(extra="ignore")

    name: str
    status: Literal["ok", "degraded", "down", "unknown"] = "unknown"
    latency_ms: int | None = None
    detail: str | None = None


class ServiceSignalIn(BaseModel):
    """One service the agent detected on its host, as it appears in a report.

    ``app.services.discovery`` matches the signature catalogue against these
    signals, upserts the ``services`` row and records a health transition when
    the status changes. ``unit`` is ``None`` on a host without systemd, and
    ``state`` is the unit or process state the signature matched.

    ``signature`` and ``unit`` are bounded to the widths of the ``services``
    columns they stand for — ``services.signature`` is ``VARCHAR(64)`` and
    ``services.unit`` is ``VARCHAR(255)`` (plan 0.7.2) — with ``unit`` stored
    verbatim by discovery. A longer value is refused here as a ``422``
    ``validation_error`` instead of failing that upsert with a ``DataError``
    inside ingest's discovery savepoint, which the accepted report would
    swallow and repeat on every later report from the same host, freezing its
    discovered-service inventory.

    ``ports`` and ``checks`` carry the boundary's own bounds for the same reason
    the lists around them do: ``ports`` at the agent's 1,024 listening-port cap,
    and ``checks`` at 1,152 — every configured health check one host may carry
    (``MaxServiceChecks``, 128) plus one implicit TCP check per attributed
    listening port — so a service row a host reports cannot grow without limit.
    """

    model_config = ConfigDict(extra="ignore")

    signature: str = Field(max_length=64)
    unit: str | None = Field(default=None, max_length=255)
    state: str = ""
    ports: list[int] = Field(default_factory=list, max_length=_MAX_REPORT_LISTENING_PORTS)
    checks: list[ServiceCheckResult] = Field(default_factory=list, max_length=_MAX_SERVICE_CHECKS)


# The report schema versions this backend can evaluate. A report naming any
# other version is refused at validation so an incompatible agent is a visible
# rejection rather than a silently misread payload.
SUPPORTED_SCHEMA_VERSIONS: frozenset[int] = frozenset({1})

# Refused ``agent_version`` text, as a rule message: fixed text that names the field
# and never interpolates the value. ``app.services.ingest`` writes the reported version
# verbatim into ``hosts.agent_version``, a PostgreSQL ``text`` column, so a NUL byte the
# driver refuses outright — or a lone surrogate no UTF-8 encoding can carry — would
# otherwise fail the host-row UPDATE as an unhandled ``500`` instead of answering
# ``422`` naming ``agent_version``. The remaining C0 controls and DEL are refused with
# them because the stored version is rendered back in the host header, where a newline
# rewrites what the operator reads; TAB and ESC pass because one rule defines the text
# a ``text`` column may hold, and a log line's tab and ANSI escape are ordinary content.
_AGENT_VERSION_TEXT_RULE: Final[str] = (
    "agent_version must not contain control characters or unpaired surrogates"
)


class AgentReport(BaseModel):
    """One report as ``POST /api/v1/agent/reports`` carries it (plan 0.4.2).

    Invariants the ingest path relies on:

    * Idempotent per ``(host_id, sequence)``: a retried report is recognised by
      its sequence and skips evaluation, so a retry cannot advance a breach
      count twice, while its samples are still written at ``collected_at`` —
      after a store outage the retry is the only chance that window has of
      reaching InfluxDB.
    * The stored point timestamp is ``collected_at`` shifted by
      ``clock_offset_ms``, which is what lands a host with a drifting clock on
      the fleet clock instead of opening a phantom gap in its charts.
      ``clock_offset_ms`` is bounded to the int32 range of the
      ``hosts.clock_offset_ms`` column that stores it verbatim, so a value past
      the column's width is refused here instead of failing the host-row UPDATE
      at commit.
    * ``interval_seconds`` is the interval the agent actually used, not the one
      it was configured with, so measured cadence drift is observable.
    * ``spool_dropped`` counts reports the agent dropped from its bounded spool
      since the previous accepted report; ingest surfaces it, never discards it.
    * ``services`` is capped at 64 rows — the agent emits one row per matched
      catalogue signature plus one generic row, 6 today — so a larger catalogue
      still fits while the list stays bounded at the boundary rather than only in
      the agent.
    * ``agent_version`` is free text the agent reports about itself, and ingest
      writes it verbatim into ``hosts.agent_version``, a PostgreSQL ``text``
      column, so it is held to the characters that column can hold
      (``app.schemas.common.validated_text``): a NUL byte the driver refuses — or
      a lone surrogate no UTF-8 encoding can carry — answers ``422`` naming
      ``agent_version`` instead of failing the host-row UPDATE as a ``500``.
    """

    model_config = ConfigDict(extra="ignore")

    schema_version: int
    host_id: ULID
    sequence: int = Field(ge=0)
    collected_at: UtcDatetime
    interval_seconds: int = Field(default=30, ge=1, le=3600)
    # Bounded to the int32 range of ``hosts.clock_offset_ms``: ingest stores the value
    # verbatim in that column and shifts every point timestamp by it, so an
    # out-of-range report would fail the host-row UPDATE at commit (a 500, and every
    # later report from that host fails the same way) instead of being refused here.
    # The bound is the column's own width and no tighter: the shipped agent reports
    # its offset clamped to ±(2**31 - 1), which a narrower bound would refuse.
    clock_offset_ms: int = Field(default=0, ge=-(2**31), le=2**31 - 1)
    agent_version: str = Field(default="", max_length=64)
    metrics: MetricsBlock
    inventory: InventoryBlock
    services: list[ServiceSignalIn] = Field(default_factory=list, max_length=_MAX_REPORT_SERVICES)
    spool_dropped: int = Field(default=0, ge=0)

    @field_validator("schema_version")
    @classmethod
    def _validate_schema_version(cls, value: int) -> int:
        """Accept only a version this backend knows how to read."""
        if value not in SUPPORTED_SCHEMA_VERSIONS:
            raise ValueError(
                f"unsupported schema_version {value}; "
                f"supported: {sorted(SUPPORTED_SCHEMA_VERSIONS)}"
            )
        return value

    @field_validator("agent_version")
    @classmethod
    def _check_agent_version_text(cls, value: str) -> str:
        """Refuse an agent version carrying a refused control or an unpaired surrogate.

        ``app.schemas.common.validated_text`` fixes the set: NUL, the C0 controls
        other than TAB and ESC, DEL and the surrogate range. A tab and an ANSI escape
        pass, because the rule is the definition of text the column can hold.
        """
        return validated_text(value, _AGENT_VERSION_TEXT_RULE)


# Refused log-line message text, as a rule message: fixed text that names the
# rule and never interpolates the line, which can itself carry a secret-shaped
# string and reaches both the response body and the log.
_MESSAGE_TEXT_RULE: Final[str] = "message must not contain NUL, DEL or unpaired surrogates"

# The characters a shipped log line's message may not carry: NUL (``0x00``), which
# PostgreSQL refuses in a UTF-8 ``text`` value outright, DEL (``0x7f``) and the
# surrogate code points (``\ud800``-``\udfff``), which are not Unicode scalar values
# and so no ``text`` column can hold either. Every other character is ordinary log
# content and is accepted verbatim: a log line is data stored as the file carries
# it, not a single-line name, so the C0 controls that ``validated_text`` refuses
# for the labels and versions it guards, beside DEL and the surrogates — a tab, a
# newline, a BEL, an ANSI escape — pass here.
_MESSAGE_FORBIDDEN_RE: Final[re.Pattern[str]] = re.compile(r"[\x00\x7f\ud800-\udfff]")


class AgentLogLine(BaseModel):
    """One shipped log line. ``message`` is capped at the store-side limit.

    65 536 characters matches the cap the log store enforces (plan 0.4.8), so a
    line the agent sends is one the store can hold whole.

    A log line is data stored verbatim, not a single-line name, so ``message``
    refuses only the characters no stored line may carry: NUL (``0x00``), which
    PostgreSQL refuses with ``invalid byte sequence for encoding "UTF8": 0x00``;
    DEL (``0x7f``), which the agent's tailer already replaces with U+FFFD; and an
    unpaired surrogate, which is not a Unicode scalar value at all. A line carrying
    one is refused here as a ``422`` naming ``message`` instead of reaching the
    ``log_entries`` ``INSERT`` and failing as a ``500``. Every other character is
    ordinary log content and accepted as the file carries it — a tab, a newline, a
    BEL, an ANSI escape, ordinary unicode and emoji. The shared
    ``validated_text`` rule refuses the C0 controls other than TAB and ESC, beside
    DEL and the surrogates, which is right for the names, labels and versions it
    guards —
    single-line values rendered back in the dashboard — and too broad for this one
    field. The refusal costs the agent the whole batch the line travels in, because
    the agent drops a batch the control plane rejects
    (``agent/internal/tailer/tailer.go``), so the rule stops at exactly these
    three.
    """

    model_config = ConfigDict(extra="ignore")

    ts: UtcDatetime
    level: str = Field(default="info", max_length=16)
    message: str = Field(max_length=65536)

    @field_validator("message")
    @classmethod
    def _check_message_text(cls, value: str) -> str:
        """Refuse a message carrying a NUL, a DEL or an unpaired surrogate."""
        if _MESSAGE_FORBIDDEN_RE.search(value):
            raise ValueError(_MESSAGE_TEXT_RULE)
        return value


class AgentLogBatch(BaseModel):
    """The ``POST /api/v1/agent/logs`` body: lines from one configured source.

    ``app.schemas.logs`` re-exports this as ``LogBatchIn`` and
    :class:`AgentLogLine` as ``LogLineIn``; those aliases are the names the
    routers and services use, while the definitions stay here because the agent
    is their only producer.

    ``source_id`` is the integer ``log_sources.id`` (BIGINT, plan 0.7.2) the
    batch belongs to — never the source name. The agent carries the same id in
    its configuration as a decimal string and ships it here as a JSON number. It
    is bounded to the positive BIGINT range (1..2**63-1) an identity column can
    assign, because the store binds it into ``log_entries.source_id``: an id
    outside that range is refused here as a ``422`` instead of failing that bind
    as a ``500``, while an in-range id naming no source of the host stays the
    route's ``404``.

    ``schema_version`` is the agent's envelope version, refused unless
    :data:`SUPPORTED_SCHEMA_VERSIONS` names it, exactly as for
    :class:`AgentReport`. ``sent_at`` is the agent's send instant, ``null`` when
    it is absent. ``dropped`` counts the lines the agent's bounded ring discarded
    since the last accepted batch, so that accounting is part of the contract
    instead of silently discarded.

    ``lines`` is capped at 1,000: the agent's ring buffer per log source, and its
    tailer drains that ring 500 lines at a time, so no conforming batch reaches
    the bound. The store turns the whole list into one bulk INSERT, so without the
    bound the agent's own ring would be the only limit on a statement whose size
    an authenticated request chooses.
    """

    model_config = ConfigDict(extra="ignore")

    schema_version: int = 1
    host_id: ULID
    source_id: int = Field(ge=1, le=_MAX_BIGINT)
    sent_at: UtcDatetime | None = None
    dropped: int = Field(default=0, ge=0)
    lines: list[AgentLogLine] = Field(default_factory=list, max_length=_MAX_LOG_BATCH_LINES)

    @field_validator("schema_version")
    @classmethod
    def _validate_schema_version(cls, value: int) -> int:
        """Accept only a version this backend knows how to read."""
        if value not in SUPPORTED_SCHEMA_VERSIONS:
            raise ValueError(
                f"unsupported schema_version {value}; "
                f"supported: {sorted(SUPPORTED_SCHEMA_VERSIONS)}"
            )
        return value


class ReportAck(BaseModel):
    """The exact ``202 Accepted`` body of ``POST /api/v1/agent/reports``.

    ``duplicate=True`` means the sequence had already been seen: the samples
    were still written — a retry after a storage outage is the only chance that
    window has of reaching InfluxDB — but evaluation was skipped so a breach
    count cannot advance twice.
    """

    model_config = ConfigDict(extra="ignore")

    accepted: bool
    duplicate: bool


class AgentFrameEnvelope(BaseModel):
    """The six-field control-channel envelope shared with ``agent/internal/channel/frames.go``.

    Inbound types (agent to control plane, plan 0.7.3): ``hello``, ``ping``,
    ``response``, ``stream.data``, ``stream.end``, ``stream.error``. Outbound
    types (control plane to agent): ``request``, ``stream.open``,
    ``stream.ack``, ``config.sync``, ``pong``.

    ``app.agent_hub.protocol`` owns the executable side — the op allowlist,
    stream routing, per-stream sequence tracking and ping/pong — while this
    model is the documented shape. ``type`` stays a plain ``str`` on purpose: a
    frame type introduced on the agent side has to deserialise here so the
    protocol layer can answer it with an ``agent_error`` frame; rejecting it
    during validation would drop the frame without a reply.
    """

    model_config = ConfigDict(extra="ignore")

    id: str | None = None
    type: str
    stream_id: str | None = None
    seq: int | None = None
    payload: dict[str, Any] = {}
    error: str | None = None
