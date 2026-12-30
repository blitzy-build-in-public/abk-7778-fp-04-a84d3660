"""Wire contract shared with the Fleetview Go agent.

Every model in this module is **agent-originated**: it is what ``fleetview-agent``
sends to the control plane over HTTPS ingest and the agent control channel, and
what the control plane answers it with. That origin decides the tolerance rule
applied to every model here — ``ConfigDict(extra="ignore")`` — because a newer
agent release may add fields behind the same ``schema_version``, and a backend
that refused unknown keys would drop whole reports from a compatible agent. The
strictness is kept where it decides behaviour: ``schema_version`` (only the
versions in :data:`SUPPORTED_SCHEMA_VERSIONS` are accepted), ``host_id`` (a
ULID) and ``sequence``. The dashboard-facing schema modules do the opposite
(``extra="forbid"``) because their input arrives from a browser.

Field names are the agent's JSON exactly (plan 0.4.2): the Go side marshals these
keys, so a rename here silently drops the value from every report.

This module imports no other ``app`` module besides ``app.schemas.common``.
``app.services``, ``app.api``, ``app.agent_hub`` and ``app.schemas.logs`` import
from here, never the reverse, which is what keeps it importable on its own.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.schemas.common import ULID, UtcDatetime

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
    """

    model_config = ConfigDict(extra="ignore", allow_inf_nan=False)

    cpu: CpuMetrics | None = None
    mem: MemMetrics
    disk: list[DiskMetrics] = []
    net: list[NetMetrics] = []


class InterfaceInfo(BaseModel):
    """One network interface with its addresses and link state.

    ``addresses`` holds IPv4 and IPv6 literals as the host reports them,
    unscoped, so hosts and external endpoints can be resolved by address when
    the topology map is built (plan 0.4.8).
    """

    model_config = ConfigDict(extra="ignore")

    name: str
    mac: str | None = None
    addresses: list[str] = []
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
    """

    model_config = ConfigDict(extra="ignore")

    id: str
    name: str
    image: str
    image_digest: str | None = None
    state: str
    status: str | None = None
    ports: list[dict[str, Any]] = []
    labels: dict[str, str] = {}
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
    interfaces: list[InterfaceInfo] = []
    listening_ports: list[ListeningPort] = []
    connections: list[ConnectionInfo] = []
    processes: list[ProcessInfo] = []
    units: list[SystemdUnit] = []
    containers: list[ContainerInfo] = []
    log_sources: list[LogSourceInfo] = []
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
    """

    model_config = ConfigDict(extra="ignore")

    signature: str = Field(max_length=64)
    unit: str | None = Field(default=None, max_length=255)
    state: str = ""
    ports: list[int] = []
    checks: list[ServiceCheckResult] = []


# The report schema versions this backend can evaluate. A report naming any
# other version is refused at validation so an incompatible agent is a visible
# rejection rather than a silently misread payload.
SUPPORTED_SCHEMA_VERSIONS: frozenset[int] = frozenset({1})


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
    services: list[ServiceSignalIn] = []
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


class AgentLogLine(BaseModel):
    """One shipped log line. ``message`` is capped at the store-side limit.

    65 536 characters matches the cap the log store enforces (plan 0.4.8), so a
    line the agent sends is one the store can hold whole.
    """

    model_config = ConfigDict(extra="ignore")

    ts: UtcDatetime
    level: str = Field(default="info", max_length=16)
    message: str = Field(max_length=65536)


class AgentLogBatch(BaseModel):
    """The ``POST /api/v1/agent/logs`` body: lines from one configured source.

    ``app.schemas.logs`` re-exports this as ``LogBatchIn`` and
    :class:`AgentLogLine` as ``LogLineIn``; those aliases are the names the
    routers and services use, while the definitions stay here because the agent
    is their only producer.

    ``source_id`` is the integer ``log_sources.id`` (BIGINT, plan 0.7.2) the
    batch belongs to — never the source name. The agent carries the same id in
    its configuration as a decimal string and ships it here as a JSON number.
    ``schema_version`` is the agent's envelope version, refused unless
    :data:`SUPPORTED_SCHEMA_VERSIONS` names it, exactly as for
    :class:`AgentReport`. ``sent_at`` is the agent's send instant, ``null`` when
    it is absent. ``dropped`` counts the lines the agent's bounded ring discarded
    since the last accepted batch, so that accounting is part of the contract
    instead of silently discarded.
    """

    model_config = ConfigDict(extra="ignore")

    schema_version: int = 1
    host_id: ULID
    source_id: int
    sent_at: UtcDatetime | None = None
    dropped: int = Field(default=0, ge=0)
    lines: list[AgentLogLine] = []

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
