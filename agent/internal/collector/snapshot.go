// Package collector builds the one snapshot each fleetview-agent report
// carries: the four metric families, the host inventory and the services the
// host was seen running (plan 0.4.2, 0.7.1).
//
// Ownership split. This package fills the collector-owned half of a report —
// collected_at (the host clock), interval_seconds, metrics, inventory and
// services. internal/reporter fills the other half at send time:
// schema_version, host_id, sequence, clock_offset_ms and agent_version,
// because it owns the token, the persisted sequence counter and the smoothed
// clock offset. Collect therefore leaves those five fields, and the spool's
// dropped-report count, zero; a caller reads them as "not this package's to
// set" rather than as a missing value.
//
// Nothing here evaluates a threshold. Alerting is the backend's work on the
// report it receives (plan 0.4.4): a host that scored its own metrics could
// silence its own alerts, so this package records measurements and passes no
// judgement on them. Nor does this package hold a Docker daemon call of its
// own: the container inventory arrives through ContainerLister, whose
// production implementation is internal/docker's seven-verb allowlist (plan
// 0.4.3), and no other daemon operation is reachable from here.
//
// Collection is sequential on the caller's goroutine, one bounded unit per
// report (plan 0.7.1): there is no goroutine per metric family, so a report
// cycle has a fixed, known goroutine count whatever the host looks like. A
// family that fails degrades only itself — a missing Docker socket, an absent
// systemctl, an unreadable /proc entry — and Collect reports an error only
// when there is no usable snapshot at all.
package collector

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/shirou/gopsutil/v4/host"
	"github.com/shirou/gopsutil/v4/load"
	"github.com/shirou/gopsutil/v4/mem"
	gopsnet "github.com/shirou/gopsutil/v4/net"
	"github.com/shirou/gopsutil/v4/process"

	"github.com/fleetview/fleetview/agent/internal/config"
	"github.com/fleetview/fleetview/agent/internal/docker"
	"github.com/fleetview/fleetview/agent/internal/probe"
)

// The bounds this file applies to the inventory it builds. Each is a number a
// later change will be tempted to raise, so each states what it protects: the
// agent runs on every production server under a 50 MB resident-set ceiling
// (plan 0.1.1, N2) and ships one report per 30 seconds per host, so an
// unbounded inventory list is both memory and bandwidth on every report.
const (
	// maxReportInterfaces bounds the interface list. Hosts running a container
	// runtime accumulate transient veth pairs — one per container network
	// namespace — that no consumer reads (the topology map resolves hosts by
	// the addresses of their own interfaces), so the list is sorted by name and
	// cut at this ceiling.
	maxReportInterfaces = 64

	// maxReportFilesystems bounds the disk family. Each entry costs one statfs
	// per report and one series in the time-series store, so a host with a
	// pathological number of mounts is cut at this ceiling after sorting by
	// mount path, which keeps "/" and the other early paths in the report.
	maxReportFilesystems = 64

	// maxReportNetInterfaces bounds the network family for the same reason: one
	// series per interface, sorted by name so the series a host publishes do
	// not change between reports.
	maxReportNetInterfaces = 64

	// maxReportUnits bounds the systemd unit list, which is sorted by name
	// before the cut. A typical Linux host runs a few dozen service units; 512
	// is far above that and still bounds the payload a compromised or
	// pathological host can make the agent serialise every 30 seconds.
	maxReportUnits = 512

	// maxReportProcesses is a memory guard rather than a policy: the process
	// table is reported whole because a process the report omits reads in the
	// backend's `process.present` rule as a process that is not running (plan
	// 0.4.6), and its size is bounded by the host's own pid count. The rows are
	// kept in ascending pid order, so a fork storm — whose children take the
	// highest pids — is what the ceiling drops first, leaving the host's
	// long-running daemons in the report.
	maxReportProcesses = 4096

	// maxReportListeningPorts and maxReportConnections bound the two socket
	// lists. Listening ports are sorted by port before the cut, so the
	// well-known service ports survive it. Connections are sorted by remote
	// endpoint, and a host past this many established connections is describing
	// a load pattern the topology map could not draw anyway.
	maxReportListeningPorts = 512
	maxReportConnections    = 512

	// maxReportChecks bounds the health probes one report runs. Every check
	// costs a dial, a request or a process-table scan on the host, so a
	// misconfigured check list must not be able to stretch a report cycle past
	// its interval. 32 matches probe.MaxConcurrentProbes, which is the number
	// of probes the probe package runs at once: a batch at this ceiling
	// completes in one probe timeout rather than in several.
	maxReportChecks = 32

	// establishedState and listenState are the kernel's spellings, as gopsutil
	// reports them for a TCP socket.
	establishedState = "ESTABLISHED"
	listenState      = "LISTEN"

	// interfaceUpFlag is the flag name gopsutil reports for an interface that
	// is administratively up (net.FlagUp's spelling).
	interfaceUpFlag = "up"

	// resolvConfPath is read for a search domain when the hostname is a bare
	// label, so the report's fqdn is a real name rather than an invented one.
	resolvConfPath = "/etc/resolv.conf"

	// systemctlShowProperties is the property list requested from
	// `systemctl show`: the unit's id, its two states and its enablement.
	// Asking for exactly these four keeps the answer small and its parse total
	// — no field is inferred from a missing line.
	systemctlShowProperties = "Id,ActiveState,SubState,UnitFileState"

	// serviceSignatureGeneric is the fallback signature for a listening port
	// whose owning process matched no catalogue row (plan 0.8.1's catalogue).
	serviceSignatureGeneric = "generic"

	// probeTargetLoopback is the host an implicit per-port TCP check dials: the
	// port is on this host by definition, and dialling the loopback address
	// never leaves the machine.
	probeTargetLoopback = "127.0.0.1"
)

// Snapshot is one report's payload in the shape the control plane accepts
// (plan 0.4.2; backend/app/schemas/agent.AgentReport). Every JSON key is the
// pydantic field name the backend reads verbatim, so a rename on either side
// silently drops the value from every report.
//
// The struct is split by owner. Collect fills CollectedAt, IntervalSeconds,
// Metrics, Inventory and Services; the reporter-owned fields above them —
// SchemaVersion, HostID, Sequence, ClockOffsetMS, AgentVersion and
// SpoolDropped — are zero on a snapshot this package returns.
type Snapshot struct {
	// SchemaVersion is the report schema version, always 1. Reporter-owned.
	SchemaVersion int `json:"schema_version"`
	// HostID is the agent's host identity, a ULID issued by the control plane.
	// Reporter-owned.
	HostID string `json:"host_id"`
	// Sequence is the host's monotonic report counter. Reporter-owned.
	Sequence int64 `json:"sequence"`
	// ClockOffsetMS is the backend-minus-host offset the reporter smooths from
	// the Date header of accepted responses. Reporter-owned.
	ClockOffsetMS int64 `json:"clock_offset_ms"`
	// AgentVersion is the binary's version. Reporter-owned.
	AgentVersion string `json:"agent_version"`
	// SpoolDropped counts the reports the agent dropped from its bounded spool
	// since the previous accepted report; it is omitted when zero, which is the
	// common case and the only absent-by-meaning field besides the network rates
	// and the container runtime error.
	SpoolDropped int64 `json:"spool_dropped,omitempty"`

	// CollectedAt is the sample time on the host clock, truncated to the second
	// and serialised as RFC 3339 UTC (plan 0.4.2's "2026-05-04T10:15:30Z").
	// Truncating to the second keeps the payload stable between runs and the
	// backend's UtcDatetime parse unambiguous.
	CollectedAt time.Time `json:"collected_at"`
	// IntervalSeconds is the reporting interval actually in use, not the one the
	// configuration asks for: the 30-second promise of plan 0.1.1 has to be
	// observable from the payload rather than assumed.
	IntervalSeconds int `json:"interval_seconds"`

	// Metrics are the four metric families of plan 0.4.2.
	Metrics Metrics `json:"metrics"`
	// Inventory carries the host facts the four families cannot express.
	Inventory Inventory `json:"inventory"`
	// Services are the discovered services with the checks that ran against
	// them. Always a slice, never nil, so "no services" reads as [] and never
	// as null.
	Services []Service `json:"services"`
}

// Metrics holds the four metric families of one report.
//
// The granularity is fixed by plan 0.4.2 and by cardinality: CPU is the
// whole-host aggregate, memory is whole-host, disk is one entry per filesystem
// and network is one entry per interface. Per-core CPU series, per-container
// series and per-PID series are deliberately not collected: each multiplies the
// series count with core, container and process count while no dashboard query
// groups by them (plan 0.2.1, 0.4.4).
type Metrics struct {
	// Cpu is the aggregate CPU utilisation tagged cpu=cpu-total.
	Cpu CPU `json:"cpu"`
	// Mem is whole-host memory and swap.
	Mem Mem `json:"mem"`
	// Disk is one entry per filesystem, never nil.
	Disk []Disk `json:"disk"`
	// Net is one entry per interface, never nil.
	Net []Net `json:"net"`
}

// CPU is whole-host CPU utilisation over the interval since the previous
// collection, as percentages of the host's aggregate capacity.
//
// UsageTotal is not a field: the backend derives it as 100 − usage_idle at
// alert evaluation (plan 0.4.6), so collecting it would store a second copy of
// a derived number. Every value is in [0, 100] — the backend's CpuMetrics
// bounds it and rejects NaN — which is what clampPercent enforces.
//
// The first collection after start has no baseline to subtract, so all five
// fields are zero on that one report: nothing has been measured over an
// interval yet, and a counter-since-boot average would be a different
// measurement from the one every later report carries. An idle reading of zero
// derives to a busy-looking 100%, which the evaluator's breach window of two
// consecutive samples (plan 0.4.6) is what keeps from opening an alert on a
// single unknown sample.
type CPU struct {
	UsageUser   float64 `json:"usage_user"`
	UsageSystem float64 `json:"usage_system"`
	UsageIdle   float64 `json:"usage_idle"`
	UsageIowait float64 `json:"usage_iowait"`
	UsageSteal  float64 `json:"usage_steal"`
}

// Mem is whole-host memory and swap, in percent and bytes.
type Mem struct {
	UsedPercent     float64 `json:"used_percent"`
	UsedBytes       uint64  `json:"used_bytes"`
	AvailableBytes  uint64  `json:"available_bytes"`
	TotalBytes      uint64  `json:"total_bytes"`
	CachedBytes     uint64  `json:"cached_bytes"`
	SwapUsedPercent float64 `json:"swap_used_percent"`
}

// Disk is one filesystem's usage. Path is the mount point and is what a disk
// threshold rule targets, so each breaching mount opens its own alert instance
// in the backend (plan 0.4.6) rather than moving an existing one.
//
// tmpfs is collected like any other filesystem and left out of alert
// evaluation by the backend (plan 0.4.4): a memory-backed mount has no
// meaningful "disk full" threshold, and the alert decision is not this
// package's to make.
type Disk struct {
	Device      string  `json:"device"`
	Path        string  `json:"path"`
	Fstype      string  `json:"fstype"`
	UsedPercent float64 `json:"used_percent"`
	UsedBytes   uint64  `json:"used_bytes"`
	FreeBytes   uint64  `json:"free_bytes"`
	TotalBytes  uint64  `json:"total_bytes"`
	InodesFree  uint64  `json:"inodes_free"`
}

// Net is one network interface's throughput and error counters.
//
// RecvBPS and SentBPS are bytes per second averaged over the interval since the
// previous collection. They are pointers because "no measurement" and "zero
// bytes per second" are different facts, and omitempty keeps an absent rate out
// of the payload instead of writing null. The backend's NetMetrics declares
// both rates required, so an emitted point always carries them: collectNet
// emits no point at all for the cycle that has no baseline (see collectNet),
// and zero is never written in place of an unknown rate.
//
// RecvErrors and SentErrors are cumulative counters since boot — the backend
// reads their delta — which is why they need no baseline of their own.
type Net struct {
	Interface  string   `json:"interface"`
	RecvBPS    *float64 `json:"recv_bps,omitempty"`
	SentBPS    *float64 `json:"sent_bps,omitempty"`
	RecvErrors uint64   `json:"recv_errors"`
	SentErrors uint64   `json:"sent_errors"`
}

// Inventory is the host facts a report carries beyond the four metric families
// (plan 0.4.2). Service discovery, topology and uptime cannot be computed from
// CPU, memory, disk and network alone, which is why the agent also reports what
// it runs and what it listens on.
//
// Two fields are additive to the literal plan 0.4.2 payload: Systemd and
// ContainerRuntimeError. Both are mirrored by the backend's InventoryBlock
// (backend/app/schemas/agent.py) under the same JSON keys, so the control plane
// reads back the same values the agent reports here.
type Inventory struct {
	// Hostname is the host's short name. It is required by the backend model
	// and is empty only on a host whose /proc refused the lookup.
	Hostname string `json:"hostname"`
	// FQDN is the fully qualified name, derived without a DNS lookup (see
	// deriveFQDN).
	FQDN string `json:"fqdn"`
	// OS is the distribution name and version ("Debian GNU/Linux 13 (trixie)").
	OS string `json:"os"`
	// Kernel is the kernel release ("6.12.9-amd64").
	Kernel string `json:"kernel"`
	// Arch is the machine architecture ("amd64").
	Arch string `json:"arch"`
	// BootTime is when the host booted, in UTC. A zero value means the lookup
	// failed; the backend's model treats the field as optional.
	BootTime time.Time `json:"boot_time"`
	// UptimeSeconds is the host's uptime in seconds.
	UptimeSeconds uint64 `json:"uptime_seconds"`
	// Load1, Load5 and Load15 are the kernel load averages.
	Load1  float64 `json:"load1"`
	Load5  float64 `json:"load5"`
	Load15 float64 `json:"load15"`

	// Interfaces are the host's network interfaces with their addresses.
	Interfaces []Interface `json:"interfaces"`
	// ListeningPorts are the sockets the host waits for connections on.
	ListeningPorts []ListeningPort `json:"listening_ports"`
	// Connections are the host's established TCP connections.
	Connections []Connection `json:"connections"`
	// Processes is the host's process table.
	Processes []Process `json:"processes"`
	// Units are the host's systemd service units; empty on a host without
	// systemd.
	Units []Unit `json:"units"`
	// Containers are the containers the allowlisted Docker client listed.
	Containers []Container `json:"containers"`
	// LogSources are the configured log files as the agent currently sees them.
	LogSources []LogSourceInfo `json:"log_sources"`

	// Systemd records whether the host has systemd at all (plan 0.4.3: "the
	// inventory reports systemd: false with an empty unit list"). The backend
	// model declares it, and a host that predates the field is read as true.
	//
	// The load-bearing fallback signal is an empty Units slice plus a service
	// whose unit is empty: a backend that ignored this key would still see that
	// no unit was matched, which is what discovery and the deploy path act on.
	Systemd bool `json:"systemd"`

	// ContainerRuntimeError carries the stable code "runtime_unavailable" when
	// the Docker daemon could not be reached, and is empty otherwise (plan
	// 0.3.3: the container surface shows "runtime unavailable" for that host
	// instead of an empty panel).
	//
	// It is additive to the literal plan 0.4.2 payload and is mirrored by the
	// backend's InventoryBlock (backend/app/schemas/agent.py) under the same
	// JSON key, so a reader of the stored report can tell an empty host from an
	// unreachable daemon. It is omitted when empty, which is the normal case.
	ContainerRuntimeError string `json:"container_runtime_error,omitempty"`
}

// Interface is one network interface with its addresses and link state —
// plan 0.4.2's "network interfaces with MAC, IPv4 and IPv6 addresses and
// up/down state".
//
// Two address views travel in one payload and are filled from one scan, so they
// cannot disagree. Addresses is the backend's contract: app.schemas.agent
// declares InterfaceInfo.addresses and the topology service resolves inter-host
// edges from those literals, so every address the interface holds is listed
// there as an unscoped IPv4 or IPv6 literal. IPv4 and IPv6 are the per-family
// slices plan 0.4.2 describes, kept beside it because that is the payload shape
// the plan names; the backend ignores unknown keys.
//
// MAC is empty on an interface that has none, which is the loopback interface's
// case.
type Interface struct {
	Name      string   `json:"name"`
	MAC       string   `json:"mac"`
	Addresses []string `json:"addresses"`
	IPv4      []string `json:"ipv4"`
	IPv6      []string `json:"ipv6"`
	Up        bool     `json:"up"`
}

// ListeningPort is one listening socket and the process that owns it.
//
// Protocol is "tcp" or "udp", the two values the backend's ListeningPort
// Literal admits, so the address family is carried by the address and not by
// the protocol name: an IPv6 listener reports "tcp" with an IPv6 literal in
// Address.
//
// PID 0 means the owner could not be identified — typically a socket held by
// another user whose /proc entry the agent may not read. Such a socket is
// reported with PID 0 and an empty process name and never dropped: a port the
// host listens on is a fact about the host whatever its owner, and the topology
// map is built from exactly these rows (plan 0.4.8).
type ListeningPort struct {
	Protocol    string `json:"protocol"`
	Address     string `json:"address"`
	Port        uint16 `json:"port"`
	PID         int32  `json:"pid"`
	ProcessName string `json:"process"`
}

// Connection is one established TCP connection with both endpoints.
//
// Protocol is part of the backend's ConnectionInfo and is recorded as "tcp";
// the field is additive to the shape plan 0.4.2 sketches, and the backend
// requires it.
type Connection struct {
	Protocol      string `json:"protocol"`
	LocalAddress  string `json:"local_address"`
	LocalPort     uint16 `json:"local_port"`
	RemoteAddress string `json:"remote_address"`
	RemotePort    uint16 `json:"remote_port"`
	State         string `json:"state"`
	PID           int32  `json:"pid"`
	ProcessName   string `json:"process"`
}

// Process is one row of the host's process table.
//
// CmdlineHash is the SHA-256 hex of the argument vector, never the vector
// itself (plan 0.4.2): a command line routinely carries a password, a token or
// a connection string, and an inventory that travels to the control plane and
// on to a dashboard is not the place for one. It is empty when the vector could
// not be read, which is the case for every kernel thread.
type Process struct {
	PID         int32     `json:"pid"`
	PPID        int32     `json:"ppid"`
	Name        string    `json:"name"`
	User        string    `json:"user"`
	CPUPercent  float64   `json:"cpu_percent"`
	RSSBytes    uint64    `json:"rss_bytes"`
	StartTime   time.Time `json:"start_time"`
	CmdlineHash string    `json:"cmdline_hash"`
}

// Unit is one systemd service unit's state, as `systemctl show` reports it.
//
// Enabled is true only for a unit that starts with the system: "enabled" and
// "enabled-runtime" in systemd's UnitFileState. "static" has no [Install]
// section to enable and "disabled" or "masked" do not start, and all three are
// false here.
type Unit struct {
	Name        string `json:"name"`
	ActiveState string `json:"active_state"`
	SubState    string `json:"sub_state"`
	Enabled     bool   `json:"enabled"`
}

// Container is one container on the host, running or stopped (plan 0.4.2).
// Its fields mirror internal/docker's Container: this package makes no daemon
// call, it copies what the allowlisted client listed.
//
// Ports carry the keys the dashboard's ContainerPort type and
// app.schemas.containers.ContainerPort both declare — private_port, public_port,
// type and ip — which is also what internal/docker's Port marshals under, so a
// port object reads the same in a report and in a docker.list answer.
type Container struct {
	ID             string            `json:"id"`
	Name           string            `json:"name"`
	Image          string            `json:"image"`
	ImageDigest    string            `json:"image_digest"`
	State          string            `json:"state"`
	Status         string            `json:"status"`
	Ports          []ContainerPort   `json:"ports"`
	Labels         map[string]string `json:"labels"`
	ComposeProject string            `json:"compose_project"`
}

// ContainerPort is one port a container exposes or publishes. Protocol is the
// daemon's port type ("tcp", "udp", "sctp") and travels under the JSON key
// "type", which is the name the dashboard reads.
type ContainerPort struct {
	PrivatePort uint16 `json:"private_port"`
	PublicPort  uint16 `json:"public_port"`
	Protocol    string `json:"type"`
	IP          string `json:"ip"`
}

// LogSourceInfo is one configured log source as the agent currently sees it on
// disk (plan 0.4.2: "the configured log sources with current path, size and
// inode").
//
// Inode is the identity the tailer follows across a rename-and-create
// rotation. A size and inode of zero mean the path could not be stat-ed — it
// does not exist yet, or the agent may not read it — which is a state the
// operator needs to see rather than a source that silently disappears from the
// inventory.
type LogSourceInfo struct {
	ID        string `json:"id"`
	Path      string `json:"path"`
	SizeBytes int64  `json:"size_bytes"`
	Inode     uint64 `json:"inode"`
}

// Service is one service the host was seen running, described from the fixed
// signature catalogue (plan 0.4.2's services[]).
//
// The catalogue is code, not configuration: a signature states how nginx or
// redis looks on a Linux host, so it ships with the agent and changing it is a
// change to this file. The backend's discovery service stays authoritative for
// which services exist for a host, their health transitions and their history
// (plan 0.7.1); what is inferred here only describes what the host runs in the
// report it sends.
type Service struct {
	Signature string `json:"signature"`
	// Unit is the systemd unit that matched and is empty when the host has no
	// systemd or the match came from a process or a listening port. A unit name
	// is never invented for a host without systemd (plan 0.4.3, 0.10.1).
	Unit string `json:"unit"`
	// State is the matched unit's active_state when a unit matched, "active"
	// when a running process or an open listening port matched, and "unknown"
	// when only a configured check referenced the service.
	State string `json:"state"`
	// Ports are the listening ports attributable to this service, ascending.
	Ports []int `json:"ports"`
	// Checks are the probe results that ran for this service. Empty, never nil,
	// when none ran, so the report carries [] and not null.
	Checks []ServiceCheckResult `json:"checks"`
}

// ServiceCheckResult is the outcome of one health check for a service, in the
// shape plan 0.4.2 prints: {"name":"http","status":"ok","latency_ms":4}.
//
// Detail is probe.Result's stable reason code and is absent when the check
// answered ok — the same absence rule probe.Result applies to its own JSON —
// which is what lets the backend store the reason in
// services_health_events.detail without storing an empty string for a healthy
// check.
type ServiceCheckResult struct {
	Name      string `json:"name"`
	Status    string `json:"status"`
	LatencyMS int64  `json:"latency_ms"`
	Detail    string `json:"detail,omitempty"`
}

// ContainerLister is the one thing this package needs from the Docker world:
// the allowlisted container inventory (internal/docker.Client satisfies it).
// Declaring the interface here rather than importing a wider type is what keeps
// internal/docker's seven-verb allowlist the only daemon surface the agent's
// container path compiles in (plan 0.4.3), and it lets a test supply a literal
// container list.
type ContainerLister interface {
	List(ctx context.Context) ([]docker.Container, error)
}

// Deps carries every external seam so a test substitutes hand-written fakes for
// what a build machine does not have: a Docker daemon, systemd, a controlled
// clock. A nil field means the production default.
//
// The seams are here and not on the per-family helpers because those helpers
// take their narrow source as an argument (see collectCPU and its siblings),
// which is what lets a test hand a helper literal gopsutil stat structs without
// owning a Collector's wiring at all.
type Deps struct {
	// Containers supplies the container inventory. Nil means no container
	// section at all: the report carries containers: [] and no runtime error,
	// which is what an agent with no Docker client configured reports.
	Containers ContainerLister
	// Probe runs the batched health checks; nil means probe.Run.
	Probe func(context.Context, []probe.Check) []probe.Result
	// Clock supplies the sample time and the network rate's elapsed time; nil
	// means time.Now.
	Clock func() time.Time
	// LookPath resolves systemctl once, at construction; nil means
	// exec.LookPath.
	LookPath func(string) (string, error)
}

// netBaselineSample is one interface's cumulative counters at a moment in time,
// kept so the next collection can turn two monotonic counters into a rate.
type netBaselineSample struct {
	at   time.Time
	recv uint64
	sent uint64
}

// checkRun is the last time a configured health check ran and what it answered,
// kept so a check with an interval_seconds of its own is probed on its cadence
// while still reporting a result on every report.
type checkRun struct {
	at     time.Time
	result ServiceCheckResult
}

// processBaseline is one process's cumulative CPU time at a moment in time.
// The map of them is rebuilt from each collection's samples, so the state is
// bounded by the host's process count and never accumulates dead pids.
type processBaseline struct {
	at         time.Time
	cpuSeconds float64
}

// Collector builds one snapshot per report call. It is constructed once from an
// immutable *config.Config, holds the baselines that must survive between
// collections and is safe for concurrent use: Collect serialises the baseline
// work under one mutex, which is what keeps a CPU or network rate from
// subtracting the same pair of counters twice.
type Collector struct {
	cfg      *config.Config
	interval time.Duration
	// logSources and serviceChecks are copies of the configuration's slices,
	// taken at construction: the configuration is immutable (plan 0.14.1), and a
	// copy means this package never holds a caller's slice.
	logSources    []config.LogSource
	serviceChecks []config.ServiceCheck

	containers ContainerLister
	probe      func(context.Context, []probe.Check) []probe.Result
	clock      func() time.Time
	lookPath   func(string) (string, error)

	// systemdPath and systemdOK are the result of the one-time systemctl probe
	// New performs. Nothing re-runs it: a host does not grow systemd part way
	// through its uptime, and a probe per report would fork a process every 30
	// seconds to answer a question whose answer cannot change.
	systemdPath  string
	systemdOK    bool
	runSystemctl func(ctx context.Context, args ...string) ([]byte, error)

	// mu guards the collection baselines below. Collect runs its families
	// sequentially on the caller's goroutine, so the mutex is not for the normal
	// path: it is what makes two concurrent Collect calls on one Collector
	// correct rather than merely unlikely.
	mu              sync.Mutex
	cpuBaseline     *cpu.TimesStat
	netBaseline     map[string]netBaselineSample
	processBaseline map[int32]processBaseline
	checkRuns       map[string]checkRun
}

// New builds the collector for one host from its validated configuration.
//
// It copies what it needs from the configuration, fills every nil Deps field
// with its production default and performs the one-time systemctl probe, so
// SystemdAvailable answers from a cached fact for the rest of the process's
// life. The only error it returns is a nil configuration: everything else this
// package depends on — a Docker daemon, a log path, a systemd unit — is looked
// for when it is used, because their absence is a fact about the host and not a
// reason for the agent to refuse to start.
func New(cfg *config.Config, deps Deps) (*Collector, error) {
	if cfg == nil {
		return nil, errors.New("collector: a configuration is required")
	}
	c := &Collector{
		cfg:             cfg,
		interval:        cfg.ReportInterval.Duration(),
		logSources:      slices.Clone(cfg.LogSources),
		serviceChecks:   slices.Clone(cfg.ServiceChecks),
		containers:      deps.Containers,
		probe:           deps.Probe,
		clock:           deps.Clock,
		lookPath:        deps.LookPath,
		netBaseline:     make(map[string]netBaselineSample),
		processBaseline: make(map[int32]processBaseline),
		checkRuns:       make(map[string]checkRun),
	}
	if c.interval <= 0 {
		// A configuration built in code rather than loaded from YAML has no
		// default applied, and a zero interval would divide by zero in the
		// network rate. The documented default is the only honest substitute.
		c.interval = config.DefaultReportInterval
	}
	if c.probe == nil {
		c.probe = probe.Run
	}
	if c.clock == nil {
		c.clock = time.Now
	}
	if c.lookPath == nil {
		c.lookPath = exec.LookPath
	}
	c.runSystemctl = c.execSystemctl

	// The one-time probe is a path lookup, not a command: nothing runs unless
	// the binary is there, and the path it resolves to is the one every later
	// `systemctl show` uses. No shell is involved anywhere in this path (plan
	// 0.4.3): the binary is executed directly with an argv array.
	if path, err := c.lookPath("systemctl"); err == nil && path != "" {
		c.systemdPath = path
		c.systemdOK = true
	}
	return c, nil
}

// SystemdAvailable reports whether the host has systemctl, from the probe New
// performed. internal/channel's deploy runner reads it to refuse a
// service_kind=systemd target with systemd_unavailable before any git work
// (plan 0.4.3).
func (c *Collector) SystemdAvailable() bool {
	return c != nil && c.systemdOK
}

// now reads the collector's clock. A Collector built by New always has one; the
// fallback keeps a Collector assembled by hand in a test from panicking on a
// nil seam rather than reporting the wall clock it would have used anyway.
func (c *Collector) now() time.Time {
	if c.clock != nil {
		return c.clock()
	}
	return time.Now()
}

// intervalSeconds is the interval a report declares: rounded down to whole
// seconds because the payload field is an integer, and floored at 1 because the
// backend validates interval_seconds >= 1.
func (c *Collector) intervalSeconds() int {
	secs := int(c.interval / time.Second)
	if secs < 1 {
		return 1
	}
	return secs
}

// Collect builds one snapshot: the host's facts, the four metric families, the
// inventory and the discovered services, each measured in this cycle.
//
// It returns an error only when the snapshot is unusable as a whole: a nil
// receiver or configuration, or a context that was already cancelled before
// anything was collected. Every other failure degrades the one section it
// belongs to — the Docker daemon being unreachable leaves the rest of the
// report intact and sets Inventory.ContainerRuntimeError — because a host with
// no Docker, or with one unreadable /proc entry, still has metrics worth
// reporting.
//
// The families run one after another on the caller's goroutine with a context
// check between them: a cancelled collection returns what it has rather than
// starting new work, and the goroutine count of a report cycle stays fixed at
// one (plan 0.7.1).
func (c *Collector) Collect(ctx context.Context) (Snapshot, error) {
	if c == nil || c.cfg == nil {
		return Snapshot{}, errors.New("collector: nil configuration")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Snapshot{}, fmt.Errorf("collector: collection cancelled before it started: %w", err)
	}

	snap := Snapshot{
		CollectedAt:     c.now().UTC().Truncate(time.Second),
		IntervalSeconds: c.intervalSeconds(),
		Metrics: Metrics{
			Disk: []Disk{},
			Net:  []Net{},
		},
		Inventory: Inventory{
			Interfaces:     []Interface{},
			ListeningPorts: []ListeningPort{},
			Connections:    []Connection{},
			Processes:      []Process{},
			Units:          []Unit{},
			Containers:     []Container{},
			LogSources:     []LogSourceInfo{},
			Systemd:        c.systemdOK,
		},
		Services: []Service{},
	}

	if facts, err := c.collectHost(ctx, host.InfoWithContext, load.AvgWithContext); err == nil {
		snap.Inventory.Hostname = facts.hostname
		snap.Inventory.FQDN = facts.fqdn
		snap.Inventory.OS = facts.os
		snap.Inventory.Kernel = facts.kernel
		snap.Inventory.Arch = facts.arch
		snap.Inventory.BootTime = facts.bootTime
		snap.Inventory.UptimeSeconds = facts.uptimeSeconds
		snap.Inventory.Load1 = facts.load1
		snap.Inventory.Load5 = facts.load5
		snap.Inventory.Load15 = facts.load15
	}
	if ctx.Err() != nil {
		return snap, nil
	}

	if v, err := c.collectCPU(ctx, cpu.TimesWithContext); err == nil {
		snap.Metrics.Cpu = v
	}
	if ctx.Err() != nil {
		return snap, nil
	}

	if v, err := c.collectMem(ctx, mem.VirtualMemoryWithContext, mem.SwapMemoryWithContext); err == nil {
		snap.Metrics.Mem = v
	}
	if v, err := c.collectDisks(ctx, disk.PartitionsWithContext, disk.UsageWithContext); err == nil {
		snap.Metrics.Disk = v
	}
	if v, err := c.collectNet(ctx, gopsnet.IOCountersWithContext); err == nil {
		snap.Metrics.Net = v
	}
	if ctx.Err() != nil {
		return snap, nil
	}

	if v, err := c.collectInterfaces(ctx, gopsnet.InterfacesWithContext); err == nil {
		snap.Inventory.Interfaces = v
	}
	if v, err := c.collectProcesses(ctx, processesWithContext); err == nil {
		snap.Inventory.Processes = v
	}
	if ctx.Err() != nil {
		return snap, nil
	}

	// The socket families are read after the processes so a socket's owner can
	// be named from the table already in hand instead of reading /proc again
	// per socket.
	owners := processNamesByPID(snap.Inventory.Processes)
	if listening, established, err := c.collectPorts(ctx, gopsnet.ConnectionsWithContext, owners); err == nil {
		snap.Inventory.ListeningPorts = listening
		snap.Inventory.Connections = established
	}

	// The unit list is collected only on a host that has systemd: the probe is
	// cached, so this is a fact and not a second attempt (plan 0.4.3).
	if c.systemdOK {
		run := c.runSystemctl
		if run == nil {
			run = c.execSystemctl
		}
		if v, err := c.collectUnits(ctx, run); err == nil {
			snap.Inventory.Units = v
		}
	}

	containers, runtimeErr := c.collectContainers(ctx)
	snap.Inventory.Containers = containers
	snap.Inventory.ContainerRuntimeError = runtimeErr

	snap.Inventory.LogSources = c.collectLogSources(os.Stat)

	if ctx.Err() != nil {
		return snap, nil
	}
	snap.Services = c.inferServices(ctx, &snap.Inventory)
	return snap, nil
}

// hostFacts is the host-level metadata a report carries: who the host is, what
// it runs and how long it has been up. The unexported type exists so collectHost
// returns its values in one place rather than through seven result parameters.
type hostFacts struct {
	hostname      string
	fqdn          string
	os            string
	kernel        string
	arch          string
	bootTime      time.Time
	uptimeSeconds uint64
	load1         float64
	load5         float64
	load15        float64
}

// collectHost gathers the host's identity, platform, boot time and load
// averages from the two gopsutil calls that answer them (plan 0.4.2's "Host
// facts beyond the named metrics").
//
// The load average is best-effort: a host whose /proc/loadavg is unreadable
// still reports its identity, and the three load fields stay zero rather than
// failing the whole host section over a figure nothing alerts on. The identity
// call is not: without it there is nothing to report, so its failure is
// returned, and Collect leaves the section empty.
func (c *Collector) collectHost(
	ctx context.Context,
	info func(context.Context) (*host.InfoStat, error),
	avg func(context.Context) (*load.AvgStat, error),
) (hostFacts, error) {
	stat, err := info(ctx)
	if err != nil {
		return hostFacts{}, fmt.Errorf("collector: host info: %w", err)
	}
	if stat == nil {
		return hostFacts{}, errors.New("collector: host info: empty answer")
	}
	facts := hostFacts{
		hostname:      stat.Hostname,
		fqdn:          deriveFQDN(stat.Hostname, readResolvConf()),
		os:            describeOS(stat),
		kernel:        stat.KernelVersion,
		arch:          stat.KernelArch,
		uptimeSeconds: stat.Uptime,
	}
	if facts.arch == "" {
		facts.arch = runtime.GOARCH
	}
	if stat.BootTime > 0 {
		facts.bootTime = time.Unix(int64(stat.BootTime), 0).UTC()
	}
	if a, err := avg(ctx); err == nil && a != nil {
		facts.load1 = nonNegativeRate(a.Load1)
		facts.load5 = nonNegativeRate(a.Load5)
		facts.load15 = nonNegativeRate(a.Load15)
	}
	return facts, nil
}

// describeOS renders the host's operating system the way plan 0.4.2's example
// does ("Debian GNU/Linux 13 (trixie)") from gopsutil's two platform fields:
// Platform is the distribution's own name and PlatformVersion its version
// string. The version is appended only when the name does not already carry it,
// because some distributions repeat it and "Debian 13 13" is worse than either
// half.
func describeOS(stat *host.InfoStat) string {
	name := strings.TrimSpace(stat.Platform)
	version := strings.TrimSpace(stat.PlatformVersion)
	switch {
	case name == "" && version == "":
		return strings.TrimSpace(stat.OS)
	case name == "":
		return version
	case version == "" || strings.Contains(name, version):
		return name
	default:
		return name + " " + version
	}
}

// readResolvConf returns /etc/resolv.conf's contents, or nil when it cannot be
// read. It is a best-effort read on the host's own file: no network call is
// made, and a failure loses only the domain part of the report's fqdn.
func readResolvConf() []byte {
	data, err := os.ReadFile(resolvConfPath)
	if err != nil {
		return nil
	}
	return data
}

// deriveFQDN produces the host's fully qualified name without a DNS lookup.
// gopsutil v4 reports no FQDN, so it is derived from what the host itself
// states: a hostname that already carries a dot is its own FQDN, and a bare
// label is qualified with the first domain /etc/resolv.conf names (the `domain`
// or `search` directive). When neither exists the hostname is returned
// unchanged, because an invented domain would be worse than a short name.
func deriveFQDN(hostname string, resolvConf []byte) string {
	name := strings.TrimSpace(hostname)
	if name == "" {
		return ""
	}
	if strings.Contains(name, ".") {
		return strings.TrimSuffix(name, ".")
	}
	for _, domain := range resolvConfDomains(string(resolvConf)) {
		if domain != "" {
			return name + "." + strings.Trim(domain, ".")
		}
	}
	return name
}

// resolvConfDomains returns the domain and search directives of a resolv.conf
// in the order they appear. Both may be present — the file format allows it
// even though resolvers use the last one — so both are returned as candidates
// and the caller takes the first.
func resolvConfDomains(text string) []string {
	var domains []string
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		for _, marker := range [...]string{"#", ";"} {
			if i := strings.Index(line, marker); i >= 0 {
				line = strings.TrimSpace(line[:i])
			}
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		switch fields[0] {
		case "domain":
			domains = append(domains, fields[1])
		case "search":
			domains = append(domains, fields[1:]...)
		}
	}
	return domains
}

// collectInterfaces turns gopsutil's interface list into the report's, filling
// the backend's `addresses` list and the plan's per-family `ipv4`/`ipv6` slices
// from one pass so the two views cannot disagree.
//
// An address that cannot be parsed as an IP literal is dropped: an inventory
// entry no consumer can match against a connection's remote address is worse
// than its absence, and the topology map is built by matching addresses (plan
// 0.4.8). The list is sorted by interface name and cut at maxReportInterfaces.
func (c *Collector) collectInterfaces(
	ctx context.Context,
	list func(context.Context) (gopsnet.InterfaceStatList, error),
) ([]Interface, error) {
	stats, err := list(ctx)
	if err != nil {
		return nil, fmt.Errorf("collector: network interfaces: %w", err)
	}
	out := make([]Interface, 0, len(stats))
	for _, stat := range stats {
		ifaces := Interface{
			Name:      stat.Name,
			MAC:       stat.HardwareAddr,
			Addresses: []string{},
			IPv4:      []string{},
			IPv6:      []string{},
			Up:        slices.Contains(stat.Flags, interfaceUpFlag),
		}
		for _, addr := range stat.Addrs {
			literal, family := interfaceAddrLiteral(addr.Addr)
			if literal == "" {
				continue
			}
			ifaces.Addresses = append(ifaces.Addresses, literal)
			if family == 4 {
				ifaces.IPv4 = append(ifaces.IPv4, literal)
			} else {
				ifaces.IPv6 = append(ifaces.IPv6, literal)
			}
		}
		out = append(out, ifaces)
	}
	slices.SortFunc(out, func(a, b Interface) int { return strings.Compare(a.Name, b.Name) })
	if len(out) > maxReportInterfaces {
		out = out[:maxReportInterfaces]
	}
	return out, nil
}

// interfaceAddrLiteral turns one address as the standard library prints it
// ("192.168.1.5/24", "fe80::1%eth0/64") into the bare literal the report
// carries — plan 0.4.2 stores addresses unscoped — together with the address
// family it belongs to. An IPv4-mapped IPv6 address is unmapped first, because
// a connection's remote address resolves to the IPv4 host, and the two would
// otherwise never match.
func interfaceAddrLiteral(raw string) (string, int) {
	literal := raw
	if i := strings.IndexByte(literal, '/'); i >= 0 {
		literal = literal[:i]
	}
	addr, err := netip.ParseAddr(literal)
	if err != nil {
		return "", 0
	}
	addr = addr.WithZone("")
	if addr.Is4In6() {
		addr = addr.Unmap()
	}
	if addr.Is4() {
		return addr.String(), 4
	}
	return addr.String(), 6
}

// collectLogSources reports what the agent can see of each configured log
// source: the file's current size and inode, the identity the tailer follows
// across a rename-and-create rotation. A source whose path is missing or
// unreadable still gets an entry with a zero size and inode, so an operator
// sees that it is configured and not readable rather than watching it vanish
// from the inventory. The list stays in configuration order, which makes two
// reports of an unchanged host compare equal.
func (c *Collector) collectLogSources(stat func(string) (os.FileInfo, error)) []LogSourceInfo {
	out := make([]LogSourceInfo, 0, len(c.logSources))
	for _, source := range c.logSources {
		entry := LogSourceInfo{ID: source.ID, Path: source.Path}
		if info, err := stat(source.Path); err == nil && info != nil {
			entry.SizeBytes = info.Size()
			entry.Inode = inodeOf(info)
		}
		out = append(out, entry)
	}
	return out
}

// inodeOf reads the inode number out of a FileInfo's underlying stat. A
// FileInfo that did not come from a stat — a test's fake — yields 0, which is
// the "unknown" value LogSourceInfo.Inode documents.
func inodeOf(info os.FileInfo) uint64 {
	if st, ok := info.Sys().(*syscall.Stat_t); ok && st != nil {
		return st.Ino
	}
	return 0
}

// collectContainers copies the allowlisted container inventory into the
// report's container list, and reports the one failure the wire has a code for:
// a daemon that is not there becomes Inventory.ContainerRuntimeError =
// "runtime_unavailable" (plan 0.3.3), so the dashboard renders "runtime
// unavailable" for that host instead of an empty panel and the rest of the
// host's monitoring carries on.
//
// Any other failure leaves the list empty and the code empty. The daemon
// answered, and its answer is not this package's to reinterpret: an action that
// needs to name a daemon error names it from the same internal/docker error
// (CodeDaemonError) on the path that attempted it.
//
// Labels are never a nil map on the wire: the backend types them as a dict, and
// a null would fail validation of the whole report.
func (c *Collector) collectContainers(ctx context.Context) ([]Container, string) {
	if c.containers == nil {
		return []Container{}, ""
	}
	listed, err := c.containers.List(ctx)
	if err != nil {
		if docker.IsUnavailable(err) {
			return []Container{}, string(docker.CodeRuntimeUnavailable)
		}
		return []Container{}, ""
	}
	out := make([]Container, 0, len(listed))
	for _, item := range listed {
		ports := make([]ContainerPort, 0, len(item.Ports))
		for _, port := range item.Ports {
			ports = append(ports, ContainerPort{
				PrivatePort: port.Private,
				PublicPort:  port.Public,
				Protocol:    port.Type,
				IP:          port.IP,
			})
		}
		labels := maps.Clone(item.Labels)
		if labels == nil {
			labels = map[string]string{}
		}
		out = append(out, Container{
			ID:             item.ID,
			Name:           item.Name,
			Image:          item.Image,
			ImageDigest:    item.ImageDigest,
			State:          item.State,
			Status:         item.Status,
			Ports:          ports,
			Labels:         labels,
			ComposeProject: item.ComposeProject,
		})
	}
	slices.SortFunc(out, func(a, b Container) int { return strings.Compare(a.Name, b.Name) })
	return out, ""
}

// execSystemctl runs the resolved systemctl binary with an argv array and no
// shell (plan 0.4.3). Every argument is a constant from this file: no request
// payload, host name or threshold ever reaches this command line.
func (c *Collector) execSystemctl(ctx context.Context, args ...string) ([]byte, error) {
	if !c.systemdOK || c.systemdPath == "" {
		return nil, errSystemdUnavailable
	}
	cmd := exec.CommandContext(ctx, c.systemdPath, args...)
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("collector: %s %s: %w",
			filepath.Base(c.systemdPath), strings.Join(args, " "), err)
	}
	return out, nil
}

// errSystemdUnavailable is the reason execSystemctl refuses on a host whose
// startup probe found no systemctl. It is a condition, not a failure of the
// command: the caller reports an empty unit list.
var errSystemdUnavailable = errors.New("collector: systemctl is not available on this host")

// collectCPU turns two consecutive CPU time snapshots into the five usage
// percentages of plan 0.4.2.
//
// gopsutil reports cumulative jiffy counters since boot, not percentages, so a
// percentage is only defined as the difference between two collections — which
// is why the previous counters live on the Collector as cpuBaseline and must
// survive between reports. times is passed in so a test can hand this method
// literal TimesStat values: every percentage rule below is then testable
// without depending on what the build machine's CPU happened to do.
//
// The first call records the baseline and returns the zero CPU: no interval
// exists to average over yet. Two counters that did not advance — a stopped
// clock, a virtualised /proc — also return zero instead of dividing by zero.
// Each field's delta is floored at zero because /proc can move a counter
// backwards when a CPU is taken offline, which would otherwise turn one
// negative tick into a negative percentage.
func (c *Collector) collectCPU(
	ctx context.Context,
	times func(context.Context, bool) ([]cpu.TimesStat, error),
) (CPU, error) {
	// percpu=false asks gopsutil for the aggregate entry only: per-core series
	// are deliberately excluded (plan 0.4.4).
	stats, err := times(ctx, false)
	if err != nil {
		return CPU{}, fmt.Errorf("collector: cpu times: %w", err)
	}
	if len(stats) == 0 {
		return CPU{}, errors.New("collector: cpu times: empty answer")
	}
	current := stats[0]

	c.mu.Lock()
	previous := c.cpuBaseline
	c.cpuBaseline = &current
	c.mu.Unlock()
	if previous == nil {
		return CPU{}, nil
	}

	total := cpuDeltaTotal(*previous, current)
	if total <= 0 {
		return CPU{}, nil
	}
	return CPU{
		UsageUser:   deltaPercent(current.User, previous.User, total),
		UsageSystem: deltaPercent(current.System, previous.System, total),
		UsageIdle:   deltaPercent(current.Idle, previous.Idle, total),
		UsageIowait: deltaPercent(current.Iowait, previous.Iowait, total),
		UsageSteal:  deltaPercent(current.Steal, previous.Steal, total),
	}, nil
}

// cpuDeltaTotal is the tick count the percentages are taken against: every
// counter gopsutil reports, not only the five named fields. Acknowledging the
// remainder (nice, irq, softirq, guest) is what keeps the five percentages
// honest — measuring them against their own sum would report 100% idle on a
// host spending half its time in interrupt handlers. Each field's delta is
// floored at zero for the reason collectCPU gives.
func cpuDeltaTotal(previous, current cpu.TimesStat) float64 {
	pairs := [...][2]float64{
		{previous.User, current.User},
		{previous.System, current.System},
		{previous.Idle, current.Idle},
		{previous.Nice, current.Nice},
		{previous.Iowait, current.Iowait},
		{previous.Irq, current.Irq},
		{previous.Softirq, current.Softirq},
		{previous.Steal, current.Steal},
		{previous.Guest, current.Guest},
		{previous.GuestNice, current.GuestNice},
	}
	var total float64
	for _, pair := range pairs {
		if delta := pair[1] - pair[0]; delta > 0 {
			total += delta
		}
	}
	return total
}

// deltaPercent is one field's share of the interval, as a percentage.
func deltaPercent(current, previous, total float64) float64 {
	delta := current - previous
	if delta <= 0 || total <= 0 {
		return 0
	}
	return clampPercent(100 * delta / total)
}

// collectMem reads whole-host memory and swap.
//
// Swap is optional in a way memory is not: a host can have none configured, and
// a kernel that refuses the read leaves swap_used_percent at 0 rather than
// failing the family the four metric families are built on.
func (c *Collector) collectMem(
	ctx context.Context,
	virtual func(context.Context) (*mem.VirtualMemoryStat, error),
	swap func(context.Context) (*mem.SwapMemoryStat, error),
) (Mem, error) {
	vm, err := virtual(ctx)
	if err != nil {
		return Mem{}, fmt.Errorf("collector: memory: %w", err)
	}
	if vm == nil {
		return Mem{}, errors.New("collector: memory: empty answer")
	}
	out := Mem{
		UsedPercent:    clampPercent(vm.UsedPercent),
		UsedBytes:      vm.Used,
		AvailableBytes: vm.Available,
		TotalBytes:     vm.Total,
		CachedBytes:    vm.Cached,
	}
	if sw, err := swap(ctx); err == nil && sw != nil {
		out.SwapUsedPercent = clampPercent(sw.UsedPercent)
	}
	return out, nil
}

// collectDisks reads one entry per filesystem.
//
// Two partition reads are combined, and the reason is a filesystem type, not a
// preference. gopsutil's all=false keeps the filesystems backed by a block
// device and drops everything the kernel marks "nodev" — which drops both
// tmpfs, which plan 0.4.4 stores while excluding it from alert evaluation, and
// overlay, which is the root filesystem of every container including the
// simulated hosts this agent is verified against. So the physical set comes
// from all=false and the two nodev filesystems that matter are added from
// all=true. squashfs, proc, sysfs and the rest stay out: a read-only image mount
// is always 100% full and would fire a disk threshold on every host that has
// one.
//
// A mount whose usage cannot be read is skipped: a zeroed filesystem would look
// like an empty disk and read as healthy. The list is sorted by mount path —
// which is the target a disk rule matches — and cut at maxReportFilesystems.
func (c *Collector) collectDisks(
	ctx context.Context,
	partitions func(context.Context, bool) ([]disk.PartitionStat, error),
	usage func(context.Context, string) (*disk.UsageStat, error),
) ([]Disk, error) {
	physical, err := partitions(ctx, false)
	if err != nil {
		return nil, fmt.Errorf("collector: disk partitions: %w", err)
	}
	selected := slices.Clone(physical)
	// The second read is additive: failing it costs the nodev filesystems and
	// nothing else, so it is not an error for the family.
	if all, err := partitions(ctx, true); err == nil {
		selected = append(selected, nodevFilesystems(all, physical)...)
	}

	out := make([]Disk, 0, len(selected))
	seen := make(map[string]struct{}, len(selected))
	for _, part := range selected {
		if _, duplicate := seen[part.Mountpoint]; duplicate {
			continue
		}
		seen[part.Mountpoint] = struct{}{}
		used, err := usage(ctx, part.Mountpoint)
		if err != nil || used == nil {
			continue
		}
		out = append(out, Disk{
			Device:      part.Device,
			Path:        part.Mountpoint,
			Fstype:      part.Fstype,
			UsedPercent: clampPercent(used.UsedPercent),
			UsedBytes:   used.Used,
			FreeBytes:   used.Free,
			TotalBytes:  used.Total,
			InodesFree:  used.InodesFree,
		})
	}
	slices.SortFunc(out, func(a, b Disk) int {
		if order := strings.Compare(a.Path, b.Path); order != 0 {
			return order
		}
		return strings.Compare(a.Device, b.Device)
	})
	if len(out) > maxReportFilesystems {
		out = out[:maxReportFilesystems]
	}
	return out, nil
}

// nodevFilesystems picks the nodev mounts plan 0.4.4 stores — tmpfs and the
// overlay root of a container — out of the all=true partition list, skipping
// any mount point the physical read already reported.
func nodevFilesystems(all, physical []disk.PartitionStat) []disk.PartitionStat {
	known := make(map[string]struct{}, len(physical))
	for _, part := range physical {
		known[part.Mountpoint] = struct{}{}
	}
	out := make([]disk.PartitionStat, 0, len(all))
	for _, part := range all {
		if part.Fstype != "tmpfs" && part.Fstype != "overlay" {
			continue
		}
		if _, duplicate := known[part.Mountpoint]; duplicate {
			continue
		}
		out = append(out, part)
	}
	return out
}

// collectNet turns cumulative interface byte counters into the per-interface
// rates of plan 0.4.2.
//
// A rate is a difference over the interval since the previous collection, so
// the counters are kept on the Collector as netBaseline, under the same mutex
// as the CPU baseline. The cycle that has no baseline records one and emits no
// point at all: the backend's NetMetrics declares recv_bps and sent_bps
// required, so a point cannot omit them and a zero would state that the
// interface moved nothing. An empty net list for one report is the honest
// version of "not measured yet", and every report after it carries real rates.
//
// An interface seen for the first time (a veth created between two reports) gets
// a baseline and no point in the same way. A counter that moved backwards — an
// interface reset — reports zero for that interface instead of a negative rate.
// The elapsed time is measured from the clock, not assumed to be the configured
// interval, so a slow collection does not inflate the rate.
func (c *Collector) collectNet(
	ctx context.Context,
	counters func(context.Context, bool) ([]gopsnet.IOCountersStat, error),
) ([]Net, error) {
	stats, err := counters(ctx, true)
	if err != nil {
		return nil, fmt.Errorf("collector: network counters: %w", err)
	}
	now := c.now()

	c.mu.Lock()
	previous := c.netBaseline
	next := make(map[string]netBaselineSample, len(stats))
	out := make([]Net, 0, len(stats))
	for _, stat := range stats {
		if stat.Name == "" {
			continue
		}
		next[stat.Name] = netBaselineSample{at: now, recv: stat.BytesRecv, sent: stat.BytesSent}
		base, seen := previous[stat.Name]
		if !seen {
			continue
		}
		elapsed := now.Sub(base.at).Seconds()
		if elapsed <= 0 {
			continue
		}
		recv := nonNegativeRate(counterDelta(stat.BytesRecv, base.recv) / elapsed)
		sent := nonNegativeRate(counterDelta(stat.BytesSent, base.sent) / elapsed)
		out = append(out, Net{
			Interface:  stat.Name,
			RecvBPS:    &recv,
			SentBPS:    &sent,
			RecvErrors: stat.Errin,
			SentErrors: stat.Errout,
		})
	}
	c.netBaseline = next
	c.mu.Unlock()

	slices.SortFunc(out, func(a, b Net) int { return strings.Compare(a.Interface, b.Interface) })
	if len(out) > maxReportNetInterfaces {
		out = out[:maxReportNetInterfaces]
	}
	return out, nil
}

// processSample is the subset of one process this collector reads, taken from
// gopsutil's process.Process by processesWithContext.
//
// The argument vector is carried as a slice only until collectProcesses hashes
// it: nothing between the two ever puts it in a Process, which is what keeps a
// credential on a command line out of the report (plan 0.4.2).
//
// CpuSeconds is the process's cumulative CPU time since it started, not a
// percentage: gopsutil's CPUPercent divides by the process's *lifetime*, which
// for a table re-enumerated every report would report an average since boot
// rather than what the process is doing now. collectProcesses turns this
// counter into a percentage over the report interval, the same way the CPU
// family is turned from counters into percentages.
type processSample struct {
	pid        int32
	ppid       int32
	name       string
	user       string
	cpuSeconds float64
	rssBytes   uint64
	startTime  time.Time
	cmdline    []string
}

// processesWithContext walks the host's process table through gopsutil, reading
// each field with its context-aware accessor so a cancelled collection stops
// reading /proc instead of finishing the walk.
//
// A field that cannot be read is left at its zero value rather than failing the
// table: a process that exits while the table is walked, or a /proc entry the
// agent's user may not read, still has a pid worth reporting.
func processesWithContext(ctx context.Context) ([]processSample, error) {
	procs, err := process.ProcessesWithContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing processes: %w", err)
	}
	out := make([]processSample, 0, len(procs))
	for _, p := range procs {
		if p == nil {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		sample := processSample{pid: p.Pid}
		sample.name, _ = p.NameWithContext(ctx)
		sample.ppid, _ = p.PpidWithContext(ctx)
		sample.user, _ = p.UsernameWithContext(ctx)
		if times, err := p.TimesWithContext(ctx); err == nil {
			sample.cpuSeconds = times.Total()
		}
		if info, err := p.MemoryInfoWithContext(ctx); err == nil && info != nil {
			sample.rssBytes = info.RSS
		}
		if created, err := p.CreateTimeWithContext(ctx); err == nil && created > 0 {
			sample.startTime = time.UnixMilli(created).UTC()
		}
		if argv, err := p.CmdlineSliceWithContext(ctx); err == nil {
			sample.cmdline = argv
		}
		out = append(out, sample)
	}
	return out, nil
}

// collectProcesses turns process samples into the report's process table,
// hashing each argument vector here so it never leaves this package.
//
// CPUPercent is the share of one core the process used over the interval since
// the previous collection, computed from the cumulative CPU seconds in the
// sample against the per-pid baseline kept on the Collector — the same
// counters-to-percentage step the CPU family takes. A pid seen for the first
// time has no baseline and reports 0 for that one report; a pid whose counter
// went backwards (a recycled pid) also reports 0 rather than a negative share.
// The baseline map is rebuilt every collection, so a process that exits leaves
// nothing behind.
//
// The table is sorted by pid and cut at maxReportProcesses — a memory guard,
// not a policy (see the constant): sorting by pid keeps the host's long-running
// daemons and drops the newest children of a fork storm first.
func (c *Collector) collectProcesses(
	ctx context.Context,
	source func(context.Context) ([]processSample, error),
) ([]Process, error) {
	samples, err := source(ctx)
	if err != nil {
		return nil, fmt.Errorf("collector: process table: %w", err)
	}
	now := c.now()

	c.mu.Lock()
	previous := c.processBaseline
	next := make(map[int32]processBaseline, len(samples))
	out := make([]Process, 0, len(samples))
	for _, sample := range samples {
		percent := 0.0
		if base, seen := previous[sample.pid]; seen {
			if elapsed := now.Sub(base.at).Seconds(); elapsed > 0 {
				percent = nonNegativeRate(100 * floatDelta(sample.cpuSeconds, base.cpuSeconds) / elapsed)
			}
		}
		next[sample.pid] = processBaseline{at: now, cpuSeconds: sample.cpuSeconds}
		out = append(out, Process{
			PID:         sample.pid,
			PPID:        sample.ppid,
			Name:        sample.name,
			User:        sample.user,
			CPUPercent:  percent,
			RSSBytes:    sample.rssBytes,
			StartTime:   sample.startTime,
			CmdlineHash: hashArgv(sample.cmdline),
		})
	}
	c.processBaseline = next
	c.mu.Unlock()

	slices.SortFunc(out, func(a, b Process) int { return cmp.Compare(a.PID, b.PID) })
	if len(out) > maxReportProcesses {
		out = out[:maxReportProcesses]
	}
	return out, nil
}

// floatDelta is the increase between two cumulative float counters, floored at
// zero so a counter that moved backwards reports no change instead of a
// negative rate.
func floatDelta(current, previous float64) float64 {
	if current <= previous {
		return 0
	}
	return current - previous
}

// hashArgv is the SHA-256 hex of an argument vector joined with NUL bytes, or
// the empty string for a process with no vector (every kernel thread).
//
// The vector is hashed rather than reported because a command line routinely
// carries a password, a token or a connection string (plan 0.4.2). Joining with
// a byte that cannot appear inside an argument is what keeps ("a", "bc") and
// ("ab", "c") from hashing alike.
func hashArgv(argv []string) string {
	if len(argv) == 0 {
		return ""
	}
	sum := sha256.Sum256([]byte(strings.Join(argv, "\x00")))
	return hex.EncodeToString(sum[:])
}

// processNamesByPID indexes a process table by pid, so a socket's owner is a
// map lookup instead of another /proc read.
func processNamesByPID(processes []Process) map[int32]string {
	owners := make(map[int32]string, len(processes))
	for _, proc := range processes {
		if proc.PID <= 0 || proc.Name == "" {
			continue
		}
		owners[proc.PID] = proc.Name
	}
	return owners
}

// collectPorts reads the host's TCP and UDP socket tables and splits them into
// the two lists the inventory carries: the sockets a service listens on and the
// established connections the topology map draws edges from (plan 0.4.8).
//
// kind is passed to the source because gopsutil reads one protocol per call,
// and "tcp" covers both address families on Linux while "udp" covers the other
// two. The protocol recorded is the one the socket belongs to — "tcp" or "udp",
// the two values the backend's Literal admits — and the address carries the
// literal, so an IPv6 listener stays distinguishable by its address.
//
// What counts as listening differs by protocol and is the kernel's own rule: a
// TCP socket in LISTEN state, and a UDP socket with no remote end, since an
// unconnected UDP socket is how a UDP service waits. A connected UDP socket has
// no state the kernel reports to gopsutil (it answers "NONE"), so it is reported
// in neither list rather than with an invented state: only an established TCP
// connection is what plan 0.4.2 means by an established connection.
//
// Sockets whose owner could not be resolved keep PID 0 and an empty process name
// (see ListeningPort). Only established TCP connections are reported, because
// TIME_WAIT and CLOSE_WAIT sockets sit in the tens of thousands on a busy host
// and describe no connection a topology could draw. One protocol failing leaves
// the other's rows in place.
func (c *Collector) collectPorts(
	ctx context.Context,
	conns func(context.Context, string) ([]gopsnet.ConnectionStat, error),
	owners map[int32]string,
) ([]ListeningPort, []Connection, error) {
	listening := make([]ListeningPort, 0, 32)
	established := make([]Connection, 0, 32)
	var firstErr error
	for _, protocol := range [...]string{"tcp", "udp"} {
		stats, err := conns(ctx, protocol)
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("collector: %s sockets: %w", protocol, err)
			}
			continue
		}
		for _, stat := range stats {
			listeningSocket := protocol == "udp" && stat.Raddr.Port == 0
			if protocol == "tcp" && stat.Status == listenState {
				listeningSocket = true
			}
			if listeningSocket {
				listening = append(listening, ListeningPort{
					Protocol:    protocol,
					Address:     stat.Laddr.IP,
					Port:        uint16(stat.Laddr.Port),
					PID:         stat.Pid,
					ProcessName: owners[stat.Pid],
				})
				continue
			}
			if protocol == "tcp" && stat.Status == establishedState && stat.Raddr.Port != 0 {
				established = append(established, Connection{
					Protocol:      protocol,
					LocalAddress:  stat.Laddr.IP,
					LocalPort:     uint16(stat.Laddr.Port),
					RemoteAddress: stat.Raddr.IP,
					RemotePort:    uint16(stat.Raddr.Port),
					State:         stat.Status,
					PID:           stat.Pid,
					ProcessName:   owners[stat.Pid],
				})
			}
		}
	}
	if len(listening) == 0 && len(established) == 0 && firstErr != nil {
		return nil, nil, firstErr
	}

	// Sorted by port so a cut at the ceiling keeps the service ports, then by
	// the rest of the row so two collections of an unchanged host compare equal.
	slices.SortFunc(listening, func(a, b ListeningPort) int {
		if order := cmp.Compare(a.Port, b.Port); order != 0 {
			return order
		}
		if order := strings.Compare(a.Protocol, b.Protocol); order != 0 {
			return order
		}
		if order := strings.Compare(a.Address, b.Address); order != 0 {
			return order
		}
		return cmp.Compare(a.PID, b.PID)
	})
	if len(listening) > maxReportListeningPorts {
		listening = listening[:maxReportListeningPorts]
	}
	slices.SortFunc(established, func(a, b Connection) int {
		if order := strings.Compare(a.RemoteAddress, b.RemoteAddress); order != 0 {
			return order
		}
		if order := cmp.Compare(a.RemotePort, b.RemotePort); order != 0 {
			return order
		}
		if order := strings.Compare(a.LocalAddress, b.LocalAddress); order != 0 {
			return order
		}
		if order := cmp.Compare(a.LocalPort, b.LocalPort); order != 0 {
			return order
		}
		return cmp.Compare(a.PID, b.PID)
	})
	if len(established) > maxReportConnections {
		established = established[:maxReportConnections]
	}
	return listening, established, nil
}

// collectUnits reads the host's systemd service units.
//
// run is `systemctl` behind the one-time probe: on a host without systemd the
// caller never reaches here, and the inventory reports an empty unit list with
// systemd: false (plan 0.4.3). The command is `systemctl show --all --no-pager
// --property=...` with an argv array — no shell, and every argument a constant
// of this file (plan 0.4.3).
func (c *Collector) collectUnits(
	ctx context.Context,
	run func(context.Context, ...string) ([]byte, error),
) ([]Unit, error) {
	out, err := run(ctx, "show", "--all", "--no-pager", "--property="+systemctlShowProperties)
	if err != nil {
		return nil, fmt.Errorf("collector: systemd units: %w", err)
	}
	return parseSystemctlShow(out), nil
}

// parseSystemctlShow reads the Key=Value blocks `systemctl show` prints, one
// block per unit separated by a blank line, and keeps the service units.
//
// Only .service units are reported: every consumer of this list — the signature
// catalogue's unit names, the "what this host serves" view — reads service
// units, while targets, mounts, slices and sockets would multiply the payload
// with rows nothing reads. A block without an Id is not a unit and is skipped,
// and a property missing from a block leaves its field empty rather than
// inventing a value. Output that is not key-value blocks at all yields no
// units, which is the same degradation as a host without systemd.
func parseSystemctlShow(data []byte) []Unit {
	units := make([]Unit, 0, 64)
	var current *Unit
	flush := func() {
		if current != nil && strings.HasSuffix(current.Name, ".service") {
			units = append(units, *current)
		}
		current = nil
	}
	for _, raw := range strings.Split(string(data), "\n") {
		line := strings.TrimRight(raw, "\r")
		if strings.TrimSpace(line) == "" {
			flush()
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		if key == "Id" {
			flush()
			current = &Unit{Name: value}
			continue
		}
		if current == nil {
			continue
		}
		switch key {
		case "ActiveState":
			current.ActiveState = value
		case "SubState":
			current.SubState = value
		case "UnitFileState":
			current.Enabled = unitFileEnabled(value)
		}
	}
	flush()

	slices.SortFunc(units, func(a, b Unit) int { return strings.Compare(a.Name, b.Name) })
	if len(units) > maxReportUnits {
		units = units[:maxReportUnits]
	}
	return units
}

// unitFileEnabled maps systemd's UnitFileState to the report's boolean. Only
// "enabled" and "enabled-runtime" mean the unit starts with the system:
// "static" has no [Install] section to enable, and "disabled", "masked" and
// "indirect" do not start.
func unitFileEnabled(state string) bool {
	switch state {
	case "enabled", "enabled-runtime":
		return true
	default:
		return false
	}
}

// clampPercent makes a percentage safe for the wire. The backend's metric
// models reject NaN, infinities and values outside [0, 100]
// (app.schemas.agent, allow_inf_nan=False), and one rejected value fails the
// whole report, so a non-finite or out-of-range computation becomes the nearest
// defensible value rather than travelling. Values are rounded to two decimals:
// a report stays small, and two hosts on identical hardware compare equal.
func clampPercent(value float64) float64 {
	rounded := nonNegativeRate(value)
	if rounded > 100 {
		return 100
	}
	return rounded
}

// counterDelta is the increase between two cumulative uint64 counters, floored
// at zero. Subtracting in unsigned arithmetic is the trap this exists for: an
// interface whose counters were reset between two collections would wrap to a
// number near 2^64, and dividing that by the interval would report a colossal
// spike instead of no traffic.
func counterDelta(current, previous uint64) float64 {
	if current <= previous {
		return 0
	}
	return float64(current - previous)
}

// nonNegativeRate makes a measurement safe for a float field that must not be
// negative, infinite or NaN — a process's CPU percentage, a network rate, a load
// average. It is not clamped at 100: a process can consume a whole core per
// thread and a network rate has no ceiling, so both legitimately exceed it.
func nonNegativeRate(value float64) float64 {
	if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
		return 0
	}
	return math.Round(value*100) / 100
}

// statusUnknown is the status a check carries when it did not run: the probe
// package never produces it, and the backend's ServiceCheckResult defaults to
// it, so a check that was due but did not fit the report's probe budget is
// reported as unknown rather than as a healthy ok.
const statusUnknown = "unknown"

// serviceSignature is one row of the fixed service catalogue: the unit names,
// process names and ports that identify a service on a Linux host.
//
// The catalogue is code, not configuration. A signature is a reviewed statement
// about how nginx or redis looks on a host, so it ships with the agent and a
// change to it is a change to this file; an operator who runs something the
// catalogue does not know gets the generic row rather than a per-host config
// file. The backend's discovery service remains authoritative for the service
// records, the health transitions and the history (plan 0.7.1).
type serviceSignature struct {
	signature string
	units     []string
	processes []string
	ports     []int
}

// serviceCatalogue is the whole of the signature list, in a fixed order so a
// report's services[] is deterministic. "generic" is not a row here: it is the
// fallback for what no row matched, assembled per host by inferServices.
var serviceCatalogue = [...]serviceSignature{
	// nginx lists 8080 alongside its standard ports because the local stack's
	// nginx listens there (plan 0.10.1) and the agent runs unprivileged, so it
	// cannot name the owner of a root-owned socket: the port has to be
	// identified by the catalogue rather than by the process table. The
	// backend's catalogue carries the same three ports.
	{signature: "nginx", units: []string{"nginx.service"}, processes: []string{"nginx"}, ports: []int{80, 443, 8080}},
	{signature: "postgres", units: []string{"postgresql.service"}, processes: []string{"postgres"}, ports: []int{5432}},
	{signature: "redis", units: []string{"redis-server.service", "redis.service"}, processes: []string{"redis-server"}, ports: []int{6379}},
	{signature: "mysql", units: []string{"mysql.service", "mariadb.service"}, processes: []string{"mysqld"}, ports: []int{3306}},
	{signature: "docker", units: []string{"docker.service"}, processes: []string{"dockerd", "containerd"}, ports: []int{2375, 2376}},
}

// plannedCheck is one health check about to run, or to reuse from the last
// time it ran, with the interval it repeats on. An implicit check — the TCP
// probe this package adds for a listening port — has no configured interval and
// runs every report.
type plannedCheck struct {
	check    probe.Check
	interval time.Duration
}

// canonicalLoopback is the loopback addresses a service the host exposes may
// listen on. Any other loopback address names the host's container sandbox:
// Docker's embedded DNS resolver listens on 127.0.0.11 inside every container,
// holding a TCP socket at an ephemeral port as well as its UDP one, and that
// socket is not a service. The backend's topology ports leave it out for the
// same reason.
var canonicalLoopback = [...]netip.Addr{
	netip.MustParseAddr("127.0.0.1"),
	netip.MustParseAddr("::1"),
}

// isSandboxListener reports whether a listening socket belongs to the host's
// container sandbox rather than to a service the host exposes.
//
// Service inference skips these sockets the same way the backend's service
// discovery does, so the agent's detections and the backend's agree: folded
// into a service they would become a generic row whose implicit tcp check reads
// down. An address that cannot be parsed is kept, because it is a socket the
// host reported and may not be loopback at all.
func isSandboxListener(port ListeningPort) bool {
	// The same normalisation the backend applies: a prefix length or a zone id
	// is not part of the address that decides loopback membership.
	text := strings.TrimSpace(port.Address)
	text, _, _ = strings.Cut(text, "/")
	text, _, _ = strings.Cut(text, "%")
	if text == "" {
		return false
	}
	addr, err := netip.ParseAddr(text)
	if err != nil {
		return false
	}
	addr = addr.Unmap()
	if !addr.IsLoopback() {
		return false
	}
	return addr != canonicalLoopback[0] && addr != canonicalLoopback[1]
}

// discoveredService is one service while inferServices assembles it: the row it
// will report, the checks that belong to it, and the identity facts used to
// decide which configured check references it.
type discoveredService struct {
	signature string
	unit      string
	state     string
	ports     []int
	planned   []plannedCheck
}

// inferServices describes the services the host was seen running, from the
// inventory already collected and one batched round of health probes.
//
// For each catalogue row it records what matched — a systemd unit, a running
// process, a listening port — the ports attributable to it, and the results of
// the probes that ran against it. A configured check may reference a catalogue
// row nothing matched on this host; that row is reported with state "unknown"
// and the check's result, because a check that watches a stopped service is
// exactly how an operator finds out it stopped. Everything nothing referenced
// lands in one "generic" row.
//
// There is exactly one generic row per host, not one per unmatched port,
// because the backend's services table is keyed on (host_id, signature, unit)
// and could only hold one generic row per host anyway (plan 0.7.2). A socket
// bound to a loopback address other than 127.0.0.1 or ::1 is Docker's embedded
// resolver on the host's sandbox rather than a service, so it takes no part in
// the attribution or the generic row — the same exclusion the backend's
// service discovery applies.
//
// The checks run as one batched probe.Run call, capped at maxReportChecks; a
// check with an interval_seconds of its own runs on that cadence and reports
// its last result in between, so the service's check list stays complete on
// every report while the host is probed only as often as configured.
func (c *Collector) inferServices(ctx context.Context, inv *Inventory) []Service {
	units := make(map[string]Unit, len(inv.Units))
	for _, unit := range inv.Units {
		units[unit.Name] = unit
	}
	running := make(map[string]struct{}, len(inv.Processes))
	for _, proc := range inv.Processes {
		if proc.Name != "" {
			running[proc.Name] = struct{}{}
		}
	}

	// Docker's embedded resolver binds a non-canonical loopback address
	// (127.0.0.11) inside every container: that is the host's sandbox, not a
	// service, so its sockets take no part in the catalogue attribution or the
	// generic row below.
	listening := make([]ListeningPort, 0, len(inv.ListeningPorts))
	for _, port := range inv.ListeningPorts {
		if !isSandboxListener(port) {
			listening = append(listening, port)
		}
	}

	// Each listening socket is attributed to at most one catalogue row: by the
	// port it listens on or by the process that owns it. Walking the catalogue
	// in order makes the attribution deterministic when two rows could claim
	// the same socket.
	assignment := make([]int, len(listening))
	for i := range assignment {
		assignment[i] = -1
	}
	for index, sig := range serviceCatalogue {
		for i, port := range listening {
			if assignment[i] >= 0 {
				continue
			}
			if slices.Contains(sig.ports, int(port.Port)) || slices.Contains(sig.processes, port.ProcessName) {
				assignment[i] = index
			}
		}
	}

	drafts := make([]*discoveredService, len(serviceCatalogue))
	for index, sig := range serviceCatalogue {
		draft := &discoveredService{signature: sig.signature, ports: []int{}}

		matchedUnit, hasUnit := Unit{}, false
		for _, name := range sig.units {
			if unit, ok := units[name]; ok {
				matchedUnit, hasUnit = unit, true
				break
			}
		}
		processMatched := false
		for _, name := range sig.processes {
			if _, ok := running[name]; ok {
				processMatched = true
				break
			}
		}
		portMatched := false
		for i, port := range listening {
			if assignment[i] == index {
				draft.ports = append(draft.ports, int(port.Port))
				portMatched = true
			}
		}
		draft.ports = sortedUniqueInts(draft.ports)
		if !hasUnit && !processMatched && !portMatched {
			// Nothing on this host matched the row. It is created only if a
			// configured check names it (see below).
			continue
		}

		if hasUnit {
			// A unit name is only reported for a host that has systemd: on a
			// host without it the inventory holds no units and the match cannot
			// happen, so an empty unit is never a fabricated one.
			if inv.Systemd {
				draft.unit = matchedUnit.Name
			}
			draft.state = matchedUnit.ActiveState
			if draft.state == "" {
				draft.state = statusUnknown
			}
		} else {
			// Matched by a running process or an open listening port: the host
			// is running it, whatever a unit state would have said.
			draft.state = "active"
		}
		drafts[index] = draft
	}

	genericPorts := []int{}
	for i, port := range listening {
		if assignment[i] < 0 {
			genericPorts = append(genericPorts, int(port.Port))
		}
	}
	genericPorts = sortedUniqueInts(genericPorts)

	var generic *discoveredService
	ensureGeneric := func() *discoveredService {
		if generic == nil {
			generic = &discoveredService{signature: serviceSignatureGeneric, ports: genericPorts}
			generic.state = "active"
			if len(genericPorts) == 0 {
				// Its only evidence is a configured check that named no
				// discovered service.
				generic.state = statusUnknown
			}
		}
		return generic
	}
	ensureCatalogue := func(index int) *discoveredService {
		if drafts[index] == nil {
			sig := serviceCatalogue[index]
			drafts[index] = &discoveredService{
				signature: sig.signature,
				state:     statusUnknown,
				ports:     []int{},
			}
		}
		return drafts[index]
	}
	if len(genericPorts) > 0 {
		// A listening port no signature accounts for is a service the host
		// runs, so the generic row exists whether or not a configured check
		// names it.
		ensureGeneric()
	}

	// Attach each configured check to the service it references: a process
	// check by the process name it watches, a tcp or http check by the port it
	// dials — first against the services actually found, then against the
	// catalogue's own port list, and finally to the generic row.
	for _, configured := range c.serviceChecks {
		var target *discoveredService
		switch configured.Kind {
		case probe.KindProcess:
			for index, sig := range serviceCatalogue {
				if slices.Contains(sig.processes, configured.Target) {
					target = ensureCatalogue(index)
					break
				}
			}
		case probe.KindTCP, probe.KindHTTP:
			if configured.Port > 0 {
				for _, draft := range drafts {
					if draft != nil && slices.Contains(draft.ports, configured.Port) {
						target = draft
						break
					}
				}
				if target == nil {
					for index, sig := range serviceCatalogue {
						if slices.Contains(sig.ports, configured.Port) {
							target = ensureCatalogue(index)
							break
						}
					}
				}
			}
		}
		if target == nil {
			target = ensureGeneric()
		}
		target.planned = append(target.planned, plannedCheck{
			check:    toProbeCheck(configured),
			interval: time.Duration(configured.IntervalSeconds) * time.Second,
		})
	}

	// Collect the ordered rows: catalogue order first, generic last, so the
	// probe budget below is spent on the named services before the generic row.
	ordered := make([]*discoveredService, 0, len(serviceCatalogue)+1)
	for _, draft := range drafts {
		if draft != nil {
			ordered = append(ordered, draft)
		}
	}
	if generic != nil {
		ordered = append(ordered, generic)
	}

	// Add the implicit per-port TCP check for every listening port no
	// configured check already dials. The check dials the loopback address:
	// the port is on this host, and nothing leaves the machine.
	for _, draft := range ordered {
		dialled := make(map[int]struct{}, len(draft.planned))
		for _, planned := range draft.planned {
			if planned.check.Port > 0 && (planned.check.Kind == probe.KindTCP || planned.check.Kind == probe.KindHTTP) {
				dialled[planned.check.Port] = struct{}{}
			}
		}
		for _, port := range draft.ports {
			if _, already := dialled[port]; already {
				continue
			}
			draft.planned = append(draft.planned, plannedCheck{check: probe.Check{
				Name:   "tcp:" + strconv.Itoa(port),
				Kind:   probe.KindTCP,
				Target: probeTargetLoopback,
				Port:   port,
			}})
		}
	}

	results := make([][]ServiceCheckResult, len(ordered))
	for i := range results {
		results[i] = []ServiceCheckResult{}
	}
	now := c.now()
	runs := c.snapshotCheckRuns()

	// pending remembers where a probed check's result goes, so results are
	// matched to checks by position — probe.Run returns one result per check in
	// input order — rather than by name, which two checks could share.
	type pendingSlot struct {
		draft int
		pos   int
		name  string
		key   string
	}
	batch := make([]probe.Check, 0, maxReportChecks)
	pending := make([]pendingSlot, 0, maxReportChecks)
	for index, draft := range ordered {
		out := make([]ServiceCheckResult, 0, len(draft.planned))
		for _, planned := range draft.planned {
			key := checkKey(planned.check)
			if last, seen := runs[key]; seen && planned.interval > 0 && now.Sub(last.at) < planned.interval {
				out = append(out, last.result)
				continue
			}
			if len(batch) >= maxReportChecks {
				// The report's probe budget is spent: the check is reported as
				// unknown, so the service still lists every check configured for
				// it without the host being probed past the ceiling.
				out = append(out, ServiceCheckResult{Name: planned.check.Name, Status: statusUnknown})
				continue
			}
			pending = append(pending, pendingSlot{draft: index, pos: len(out), name: planned.check.Name, key: key})
			batch = append(batch, planned.check)
			out = append(out, ServiceCheckResult{})
		}
		results[index] = out
	}

	if len(batch) > 0 {
		probeFn := c.probe
		if probeFn == nil {
			probeFn = probe.Run
		}
		probed := probeFn(ctx, batch)
		updated := maps.Clone(runs)
		for i, slot := range pending {
			if i >= len(probed) {
				break
			}
			result := probed[i]
			name := result.Name
			if name == "" {
				name = slot.name
			}
			status := result.Status
			if status == "" {
				// probe.Run never returns an empty status; a substituted probe
				// that did is reported down rather than as a zero-value ok.
				status = probe.StatusDown
			}
			entry := ServiceCheckResult{
				Name:      name,
				Status:    status,
				LatencyMS: result.LatencyMS,
				Detail:    result.Detail,
			}
			results[slot.draft][slot.pos] = entry
			updated[slot.key] = checkRun{at: now, result: entry}
		}
		c.storeCheckRuns(updated)
	}

	services := make([]Service, 0, len(ordered))
	for index, draft := range ordered {
		checks := results[index]
		if checks == nil {
			checks = []ServiceCheckResult{}
		}
		ports := draft.ports
		if ports == nil {
			ports = []int{}
		}
		services = append(services, Service{
			Signature: draft.signature,
			Unit:      draft.unit,
			State:     draft.state,
			Ports:     ports,
			Checks:    checks,
		})
	}
	return services
}

// toProbeCheck converts one configured service check into the probe the agent
// runs. The name is the check's configured name, falling back to its id so a
// result is never anonymous in the UI — the same fallback probe.Run applies.
func toProbeCheck(configured config.ServiceCheck) probe.Check {
	name := configured.Name
	if name == "" {
		name = configured.ID
	}
	return probe.Check{
		ID:     configured.ID,
		Name:   name,
		Kind:   configured.Kind,
		Target: configured.Target,
		Port:   configured.Port,
		Path:   configured.Path,
	}
}

// checkKey identifies a check across reports so its last run can be
// remembered. It is built from the check's identity fields and not its display
// name, because two checks may share a name while dialling different ports.
func checkKey(check probe.Check) string {
	return check.Kind + "|" + check.Target + "|" + strconv.Itoa(check.Port) + "|" + check.Path
}

// snapshotCheckRuns copies the remembered check results under the collector's
// mutex, so the probe batch can be planned without holding the lock across the
// network calls it makes.
func (c *Collector) snapshotCheckRuns() map[string]checkRun {
	c.mu.Lock()
	defer c.mu.Unlock()
	runs := make(map[string]checkRun, len(c.checkRuns))
	for key, run := range c.checkRuns {
		runs[key] = run
	}
	return runs
}

// storeCheckRuns replaces the remembered check results, under the same mutex.
// The map is replaced whole rather than merged: the caller's map was copied
// from this one and is the newer truth.
func (c *Collector) storeCheckRuns(runs map[string]checkRun) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.checkRuns = runs
}

// sortedUniqueInts returns the distinct values ascending, and an empty slice
// rather than nil for an empty input, so a service's ports field is [] and
// never null.
func sortedUniqueInts(values []int) []int {
	if len(values) == 0 {
		return []int{}
	}
	out := slices.Clone(values)
	slices.Sort(out)
	return slices.Compact(out)
}
