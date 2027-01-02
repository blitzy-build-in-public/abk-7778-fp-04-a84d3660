// Package synthetic replays a deterministic scenario file as the four metric
// families of an agent report.
//
// The package is acceptance-only (plan 0.10.1): the composed stack drives the
// real agent binary from a scenario file instead of the host's own /proc
// readings, so a scenario states the CPU, memory, disk and network values of
// every step as literals, two runs of the same scenario produce byte-identical
// metric values, and an alert assertion can name the step at which a threshold
// is crossed.
//
// # Ownership boundary
//
// A synthetic source replaces the four metric families and withholds the
// process names a step names — nothing else. Every other fact in a report is
// still collected from the real host: hostname, kernel, uptime, interfaces,
// sockets, connections, the process table, systemd units, containers, log
// sources, discovered services and their health checks. That is what keeps the
// acceptance suite meaningful, because services, logs and deployments stay real
// (plan 0.10.1).
//
// Sample therefore returns no timestamp and no inventory. The collector remains
// the sole owner of collected_at and interval_seconds, and internal/reporter
// remains the owner of schema_version, host_id, sequence, clock_offset_ms and
// agent_version. This package imports neither of them: its only in-repo
// dependency is internal/collector, for the metric types it produces.
//
// # Determinism
//
// A sampled value is a pure function of the scenario file, the resolved seed
// and the instant passed in. Nothing here reads the wall clock (New's clock
// argument is accepted for its caller and never called), draws from math/rand,
// iterates a map for an order-sensitive result, touches the network or starts a
// goroutine. Two decodes of the same bytes sampled at the same instants
// therefore marshal to identical JSON, and nothing carries over from one sample
// to the next.
//
// # Timeline
//
// The timeline is derived from the instant the caller passes to Sample, never
// from the wall clock and never from the scenario's own start_at: step =
// floor((at - start_at) / interval_seconds), with repeat: hold clamping to the
// last step and repeat: loop wrapping back to step 0. An instant at or before
// start_at plays step 0. A sample's timestamp is the caller's at (plan 0.10.1's
// "injectable clock"), so a stack started months after the fixture's start_at
// still writes metric points inside the last-hour chart windows.
//
// # Decoding
//
// The decoder is strict (yaml KnownFields): an unknown key anywhere is an error
// naming it, because a renamed fixture field would otherwise decode to a zero
// value and quietly replay a flat-line host. A file holding a second YAML
// document is refused for the same reason. usage_total is never a field of the
// file — the control plane derives it as 100 - usage_idle at evaluation.
//
// # Coverage
//
// This package is excluded from the agent's >= 80 % line-coverage gate (plan
// 0.14.2): the scenarios are exercised end to end by the acceptance suite
// rather than by unit tests. Its own unit tests still run and must pass.
package synthetic

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/fleetview/fleetview/agent/internal/collector"
)

// ErrInvalidScenario is returned (wrapped) for every malformed or out-of-range
// scenario file, so a caller can tell a bad fixture from an I/O failure with
// errors.Is.
var ErrInvalidScenario = errors.New("invalid synthetic scenario")

const (
	// supportedSchemaVersion is the only scenario schema this build decodes.
	supportedSchemaVersion = 1

	// repeatHold holds the last step once it is reached; repeatLoop wraps back
	// to step 0. An omitted repeat means repeatHold, which is the only safe
	// default: wrapping would replay a spike no operator asked for.
	repeatHold = "hold"
	repeatLoop = "loop"

	// minIntervalSeconds and maxIntervalSeconds bound interval_seconds. They
	// duplicate the agent configuration's report_interval range — 5s to 5m
	// (plan 0.4.2) — rather than importing internal/config, because this
	// package's import set is fixed and a scenario's cadence has to match the
	// interval the agent actually reports with.
	minIntervalSeconds = 5
	maxIntervalSeconds = 300

	// diskSeriesPerStep and netSeriesPerStep are the fixed number of filesystem
	// and interface entries every step carries. Nine series per host is the
	// arithmetic plan 0.4.4 sizes the stores against: 1 cpu + 1 mem + 4 disk +
	// 3 net. Pinning the count keeps a fixture from silently changing the
	// fleet's cardinality, and lets disk-fill express "one mount only" inside
	// the same four mounts every other scenario reports.
	diskSeriesPerStep = 4
	netSeriesPerStep  = 3

	// maxJitterPercent bounds jitter_percent: past 5 % a jittered value could
	// cross an alert threshold the scenario never named.
	maxJitterPercent = 5
)

// Source is one loaded scenario.
//
// It is a concrete type rather than an interface, and it exposes StartAt(),
// because the agent's playback loop anchors the scenario's timeline to the
// moment it loaded the file: it samples at StartAt() + (now - load time), so a
// stack started long after the fixture's start_at still walks the scenario's
// steps in real time instead of pinning on the held last step. Sample(at)
// remains the only way to obtain metrics.
//
// A Source is immutable after New: it holds no goroutine, no open file and no
// mutable state, so concurrent Sample calls need no lock, and every call
// allocates the slices it returns.
type Source struct {
	name            string
	seed            int64
	intervalSeconds int
	repeat          string
	startAt         time.Time
	steps           []stepValues
}

// stepValues is one validated step, already converted to the collector's own
// metric types (and already carrying the scenario's jitter, when it asks for
// any), so Sample allocates only the slices it hands out.
type stepValues struct {
	metrics         collector.Metrics
	removeProcesses []string
}

// fileShape is the on-disk shape of a scenario file. The yaml tags are the exact
// key set the fixtures use; KnownFields(true) refuses anything else.
type fileShape struct {
	SchemaVersion   int         `yaml:"schema_version"`
	Name            string      `yaml:"name"`
	Description     string      `yaml:"description"`
	Seed            int64       `yaml:"seed"`
	IntervalSeconds int         `yaml:"interval_seconds"`
	StartAt         string      `yaml:"start_at"`
	Repeat          string      `yaml:"repeat"`
	JitterPercent   float64     `yaml:"jitter_percent"`
	Steps           []stepShape `yaml:"steps"`
}

// stepShape is one step. Metrics is a pointer so an absent block is
// distinguishable from a block of zeros: a step that names only its
// remove_processes list must be refused, not replayed as an idle host.
type stepShape struct {
	Metrics         *metricsShape `yaml:"metrics"`
	RemoveProcesses []string      `yaml:"remove_processes"`
}

type metricsShape struct {
	CPU  *cpuShape   `yaml:"cpu"`
	Mem  *memShape   `yaml:"mem"`
	Disk []diskShape `yaml:"disk"`
	Net  []netShape  `yaml:"net"`
}

type cpuShape struct {
	UsageUser   float64 `yaml:"usage_user"`
	UsageSystem float64 `yaml:"usage_system"`
	UsageIdle   float64 `yaml:"usage_idle"`
	UsageIowait float64 `yaml:"usage_iowait"`
	UsageSteal  float64 `yaml:"usage_steal"`
}

type memShape struct {
	UsedPercent     float64 `yaml:"used_percent"`
	UsedBytes       int64   `yaml:"used_bytes"`
	AvailableBytes  int64   `yaml:"available_bytes"`
	TotalBytes      int64   `yaml:"total_bytes"`
	CachedBytes     int64   `yaml:"cached_bytes"`
	SwapUsedPercent float64 `yaml:"swap_used_percent"`
}

// diskShape decodes byte and inode counts as int64 rather than uint64 so a
// negative literal is refused as a negative number instead of wrapping into a
// huge unsigned value.
type diskShape struct {
	Device      string  `yaml:"device"`
	Path        string  `yaml:"path"`
	Fstype      string  `yaml:"fstype"`
	UsedPercent float64 `yaml:"used_percent"`
	UsedBytes   int64   `yaml:"used_bytes"`
	FreeBytes   int64   `yaml:"free_bytes"`
	TotalBytes  int64   `yaml:"total_bytes"`
	InodesFree  int64   `yaml:"inodes_free"`
}

type netShape struct {
	Interface  string  `yaml:"interface"`
	RecvBPS    float64 `yaml:"recv_bps"`
	SentBPS    float64 `yaml:"sent_bps"`
	RecvErrors int64   `yaml:"recv_errors"`
	SentErrors int64   `yaml:"sent_errors"`
}

// New loads and validates the scenario file at path.
//
// seed replaces the scenario file's own seed when it is non-zero; zero means
// "use the file's own seed", which is the value a caller who never sets one
// passes. The resolved seed only matters to a scenario carrying jitter_percent,
// because a fixture without it reproduces its literals exactly.
//
// clock is the caller's clock, accepted so the caller has one place to inject
// time. New does not read it and nothing else in this package reads a clock
// either: playback is driven by the instant the caller hands to Sample, which
// it anchors through StartAt (see Source).
func New(path string, seed int64, clock func() time.Time) (*Source, error) {
	_ = clock
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("%w: scenario path is empty", ErrInvalidScenario)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("synthetic: open scenario %s: %w", path, err)
	}
	defer f.Close()

	shape, err := decodeScenario(f)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrInvalidScenario, path, err)
	}
	src, err := buildSource(shape, seed)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrInvalidScenario, path, err)
	}
	return src, nil
}

// decodeScenario reads exactly one strict YAML document from r.
func decodeScenario(r io.Reader) (*fileShape, error) {
	dec := yaml.NewDecoder(r)
	// KnownFields refuses a key the structs above do not declare, which turns a
	// renamed fixture field into an error instead of a zero value.
	dec.KnownFields(true)

	var shape fileShape
	if err := dec.Decode(&shape); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("file holds no YAML document")
		}
		return nil, err
	}
	var trailing any
	switch err := dec.Decode(&trailing); {
	case errors.Is(err, io.EOF):
		return &shape, nil
	case err != nil:
		return nil, err
	default:
		return nil, errors.New("a scenario is one YAML document, but a second document follows it")
	}
}

// buildSource validates the file-level fields and converts every step.
func buildSource(shape *fileShape, seed int64) (*Source, error) {
	if shape.SchemaVersion != supportedSchemaVersion {
		return nil, fmt.Errorf(
			"schema_version must be %d, got %d", supportedSchemaVersion, shape.SchemaVersion,
		)
	}
	if strings.TrimSpace(shape.Name) == "" {
		return nil, errors.New("name is required")
	}
	if shape.IntervalSeconds < minIntervalSeconds || shape.IntervalSeconds > maxIntervalSeconds {
		return nil, fmt.Errorf("interval_seconds must be between %d and %d, got %d",
			minIntervalSeconds, maxIntervalSeconds, shape.IntervalSeconds)
	}
	startAt, err := time.Parse(time.RFC3339, shape.StartAt)
	if err != nil {
		return nil, fmt.Errorf("start_at must be an RFC 3339 string: %w", err)
	}
	repeat := shape.Repeat
	if repeat == "" {
		repeat = repeatHold
	}
	if repeat != repeatHold && repeat != repeatLoop {
		return nil, fmt.Errorf("repeat must be %q or %q, got %q", repeatHold, repeatLoop, repeat)
	}
	if !finite(shape.JitterPercent) || shape.JitterPercent < 0 || shape.JitterPercent > maxJitterPercent {
		return nil, fmt.Errorf("jitter_percent must be within 0..%d, got %v",
			maxJitterPercent, shape.JitterPercent)
	}
	if len(shape.Steps) == 0 {
		return nil, errors.New("steps must hold at least one step")
	}

	effectiveSeed := shape.Seed
	if seed != 0 {
		effectiveSeed = seed
	}

	jitter := jitterer{seed: effectiveSeed, percent: shape.JitterPercent}
	steps := make([]stepValues, len(shape.Steps))
	for i, raw := range shape.Steps {
		step, err := validateStep(raw, i)
		if err != nil {
			return nil, err
		}
		// Jitter depends only on the resolved seed, the step index and the
		// field's ordinal, so it is applied once here rather than per sample.
		step.metrics = jitter.apply(i, step.metrics)
		steps[i] = step
	}

	return &Source{
		name:            shape.Name,
		seed:            effectiveSeed,
		intervalSeconds: shape.IntervalSeconds,
		repeat:          repeat,
		startAt:         startAt,
		steps:           steps,
	}, nil
}

// validateStep converts one decoded step into the collector's metric types and
// refuses every value the control plane's own models would reject: a missing
// metrics block, a percentage outside 0..100, a negative byte or inode count, a
// non-finite number, an entry missing its identity, a repeated mount or
// interface, and the wrong number of filesystems or interfaces.
func validateStep(raw stepShape, index int) (stepValues, error) {
	fail := func(format string, args ...any) (stepValues, error) {
		return stepValues{}, fmt.Errorf("step %d: %s", index, fmt.Sprintf(format, args...))
	}

	if raw.Metrics == nil {
		return fail("metrics block is required")
	}
	metrics := raw.Metrics

	cpu := metrics.CPU
	if cpu == nil {
		return fail("metrics.cpu is required")
	}
	for _, field := range []struct {
		name  string
		value float64
	}{
		{"cpu.usage_user", cpu.UsageUser},
		{"cpu.usage_system", cpu.UsageSystem},
		{"cpu.usage_idle", cpu.UsageIdle},
		{"cpu.usage_iowait", cpu.UsageIowait},
		{"cpu.usage_steal", cpu.UsageSteal},
	} {
		if !percentInRange(field.value) {
			return fail("metrics.%s must be a percentage within 0..100, got %v", field.name, field.value)
		}
	}

	mem := metrics.Mem
	if mem == nil {
		return fail("metrics.mem is required")
	}
	if !percentInRange(mem.UsedPercent) {
		return fail("metrics.mem.used_percent must be a percentage within 0..100, got %v", mem.UsedPercent)
	}
	if !percentInRange(mem.SwapUsedPercent) {
		return fail("metrics.mem.swap_used_percent must be a percentage within 0..100, got %v",
			mem.SwapUsedPercent)
	}
	for _, field := range []struct {
		name  string
		value int64
	}{
		{"mem.used_bytes", mem.UsedBytes},
		{"mem.available_bytes", mem.AvailableBytes},
		{"mem.total_bytes", mem.TotalBytes},
		{"mem.cached_bytes", mem.CachedBytes},
	} {
		if field.value < 0 {
			return fail("metrics.%s must not be negative, got %d", field.name, field.value)
		}
	}
	if mem.TotalBytes == 0 {
		return fail("metrics.mem.total_bytes must be positive; a zero total means the block carries no memory reading")
	}

	if metrics.Disk == nil {
		return fail("metrics.disk is required")
	}
	if len(metrics.Disk) != diskSeriesPerStep {
		return fail("metrics.disk must hold exactly %d filesystems (plan 0.4.4's four disk series), got %d",
			diskSeriesPerStep, len(metrics.Disk))
	}
	disks := make([]collector.Disk, len(metrics.Disk))
	paths := make(map[string]struct{}, len(metrics.Disk))
	devices := make(map[string]struct{}, len(metrics.Disk))
	for i, d := range metrics.Disk {
		if strings.TrimSpace(d.Device) == "" {
			return fail("metrics.disk[%d].device is required", i)
		}
		if strings.TrimSpace(d.Path) == "" {
			return fail("metrics.disk[%d].path is required", i)
		}
		if strings.TrimSpace(d.Fstype) == "" {
			return fail("metrics.disk[%d].fstype is required", i)
		}
		if !percentInRange(d.UsedPercent) {
			return fail("metrics.disk[%d].used_percent must be a percentage within 0..100, got %v",
				i, d.UsedPercent)
		}
		if d.UsedBytes < 0 || d.FreeBytes < 0 || d.TotalBytes < 0 || d.InodesFree < 0 {
			return fail("metrics.disk[%d] byte and inode counts must not be negative", i)
		}
		// The mount path is a disk rule's per-mount target (plan 0.4.6) and the
		// device is part of the series key, so a repeat of either would make two
		// entries indistinguishable to the control plane.
		if _, duplicate := paths[d.Path]; duplicate {
			return fail("metrics.disk[%d].path %q repeats an earlier entry", i, d.Path)
		}
		paths[d.Path] = struct{}{}
		if _, duplicate := devices[d.Device]; duplicate {
			return fail("metrics.disk[%d].device %q repeats an earlier entry", i, d.Device)
		}
		devices[d.Device] = struct{}{}
		disks[i] = collector.Disk{
			Device:      d.Device,
			Path:        d.Path,
			Fstype:      d.Fstype,
			UsedPercent: d.UsedPercent,
			UsedBytes:   uint64(d.UsedBytes),
			FreeBytes:   uint64(d.FreeBytes),
			TotalBytes:  uint64(d.TotalBytes),
			InodesFree:  uint64(d.InodesFree),
		}
	}

	if metrics.Net == nil {
		return fail("metrics.net is required")
	}
	if len(metrics.Net) != netSeriesPerStep {
		return fail("metrics.net must hold exactly %d interfaces (plan 0.4.4's three network series), got %d",
			netSeriesPerStep, len(metrics.Net))
	}
	nets := make([]collector.Net, len(metrics.Net))
	interfaces := make(map[string]struct{}, len(metrics.Net))
	for i, n := range metrics.Net {
		if strings.TrimSpace(n.Interface) == "" {
			return fail("metrics.net[%d].interface is required", i)
		}
		if !nonNegativeFinite(n.RecvBPS) || !nonNegativeFinite(n.SentBPS) {
			return fail("metrics.net[%d] rates must not be negative, got recv_bps %v sent_bps %v",
				i, n.RecvBPS, n.SentBPS)
		}
		if n.RecvErrors < 0 || n.SentErrors < 0 {
			return fail("metrics.net[%d] error counters must not be negative, got recv_errors %d sent_errors %d",
				i, n.RecvErrors, n.SentErrors)
		}
		if _, duplicate := interfaces[n.Interface]; duplicate {
			return fail("metrics.net[%d].interface %q repeats an earlier entry", i, n.Interface)
		}
		interfaces[n.Interface] = struct{}{}
		recv, sent := n.RecvBPS, n.SentBPS
		nets[i] = collector.Net{
			Interface:  n.Interface,
			RecvBPS:    &recv,
			SentBPS:    &sent,
			RecvErrors: uint64(n.RecvErrors),
			SentErrors: uint64(n.SentErrors),
		}
	}

	removed := make([]string, 0, len(raw.RemoveProcesses))
	for i, name := range raw.RemoveProcesses {
		if strings.TrimSpace(name) == "" {
			return fail("remove_processes[%d] must name a process", i)
		}
		removed = append(removed, name)
	}

	return stepValues{
		metrics: collector.Metrics{
			Cpu: collector.CPU{
				UsageUser:   cpu.UsageUser,
				UsageSystem: cpu.UsageSystem,
				UsageIdle:   cpu.UsageIdle,
				UsageIowait: cpu.UsageIowait,
				UsageSteal:  cpu.UsageSteal,
			},
			Mem: collector.Mem{
				UsedPercent:     mem.UsedPercent,
				UsedBytes:       uint64(mem.UsedBytes),
				AvailableBytes:  uint64(mem.AvailableBytes),
				TotalBytes:      uint64(mem.TotalBytes),
				CachedBytes:     uint64(mem.CachedBytes),
				SwapUsedPercent: mem.SwapUsedPercent,
			},
			Disk: disks,
			Net:  nets,
		},
		removeProcesses: removed,
	}, nil
}

// percentInRange reports whether v is a finite percentage in 0..100.
func percentInRange(v float64) bool {
	return finite(v) && v >= 0 && v <= 100
}

// nonNegativeFinite reports whether v is a finite, non-negative number.
func nonNegativeFinite(v float64) bool {
	return finite(v) && v >= 0
}

// finite reports whether v is neither NaN nor an infinity.
//
// The check is explicit because YAML can express .nan and .inf, and the control
// plane's request models reject both: a scenario carrying one would otherwise
// load here and be refused on every report the agent ever sent.
func finite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

// Field ordinals for the jitter hash. They need only be distinct within one
// step, so no two fields of the same step move by the same offset.
const (
	cpuUsageUserOrdinal uint64 = iota + 1
	cpuUsageSystemOrdinal
	cpuUsageIdleOrdinal
	cpuUsageIowaitOrdinal
	cpuUsageStealOrdinal
	memUsedPercentOrdinal
	memSwapUsedPercentOrdinal
)

const (
	// diskUsedPercentBase and netRateBase fan the ordinals out per entry, so
	// each of the four mounts and each of the three interfaces has its own.
	diskUsedPercentBase uint64 = 100
	netRateBase         uint64 = 200
)

// jitterer supplies the opt-in per-field offset a scenario asks for with
// jitter_percent.
//
// The key exists although no fixture in fixtures/scenarios carries it: leaving
// jitter at its 0 default means every fixture value is replayed exactly, which
// is what "cpu-spike yields exactly three samples above 90 %" (plan 0.10.2 row
// 4) needs, while a scenario that wants two seeds to yield two different
// replays opts in by setting it. A fixture that omits the key decodes
// unchanged.
type jitterer struct {
	seed    int64
	percent float64
}

// apply returns metrics with every percentage and rate field moved by its own
// deterministic offset.
//
// Byte counts, inode counts and error counters are never moved: a total that
// drifted would read as a different machine, and a counter that drifted would
// corrupt the delta the control plane computes between two reports.
func (j jitterer) apply(step int, in collector.Metrics) collector.Metrics {
	if j.percent <= 0 {
		return in
	}
	out := in
	out.Cpu = collector.CPU{
		UsageUser:   j.percentField(step, cpuUsageUserOrdinal, in.Cpu.UsageUser),
		UsageSystem: j.percentField(step, cpuUsageSystemOrdinal, in.Cpu.UsageSystem),
		UsageIdle:   j.percentField(step, cpuUsageIdleOrdinal, in.Cpu.UsageIdle),
		UsageIowait: j.percentField(step, cpuUsageIowaitOrdinal, in.Cpu.UsageIowait),
		UsageSteal:  j.percentField(step, cpuUsageStealOrdinal, in.Cpu.UsageSteal),
	}
	out.Mem.UsedPercent = j.percentField(step, memUsedPercentOrdinal, in.Mem.UsedPercent)
	out.Mem.SwapUsedPercent = j.percentField(step, memSwapUsedPercentOrdinal, in.Mem.SwapUsedPercent)
	out.Disk = make([]collector.Disk, len(in.Disk))
	for i, d := range in.Disk {
		d.UsedPercent = j.percentField(step, diskUsedPercentBase+uint64(i), d.UsedPercent)
		out.Disk[i] = d
	}
	out.Net = make([]collector.Net, len(in.Net))
	for i, n := range in.Net {
		recv, sent := 0.0, 0.0
		if n.RecvBPS != nil {
			recv = *n.RecvBPS
		}
		if n.SentBPS != nil {
			sent = *n.SentBPS
		}
		recv = j.rateField(step, netRateBase+uint64(i)*2, recv)
		sent = j.rateField(step, netRateBase+uint64(i)*2+1, sent)
		out.Net[i] = collector.Net{
			Interface:  n.Interface,
			RecvBPS:    &recv,
			SentBPS:    &sent,
			RecvErrors: n.RecvErrors,
			SentErrors: n.SentErrors,
		}
	}
	return out
}

// percentField moves a percentage by its offset and clamps it back into 0..100,
// so a jittered scenario can never emit a value the backend would reject.
func (j jitterer) percentField(step int, ordinal uint64, value float64) float64 {
	out := value + value*unitOffset(j.seed, step, ordinal)*j.percent/100
	switch {
	case out < 0:
		return 0
	case out > 100:
		return 100
	default:
		return out
	}
}

// rateField moves a bytes-per-second rate by its offset and clamps it at zero.
func (j jitterer) rateField(step int, ordinal uint64, value float64) float64 {
	out := value + value*unitOffset(j.seed, step, ordinal)*j.percent/100
	if out < 0 {
		return 0
	}
	return out
}

// unitOffset maps (seed, step, ordinal) to a value in [-1, 1).
//
// The offset comes from splitmix64's finaliser over a fold of the tuple rather
// than from math/rand: a generator's sequence depends on how many values were
// drawn before it, so adding a field to a step would shift every later field
// and could not be computed from the tuple alone. A pure hash makes "the same
// inputs give the same output" true on every machine, on every build, and
// regardless of which fields a step happened to read.
func unitOffset(seed int64, step int, ordinal uint64) float64 {
	h := mix64(uint64(seed))
	h = mix64(h ^ uint64(step))
	h = mix64(h ^ ordinal)
	return float64(h>>11)/float64(uint64(1)<<53)*2 - 1
}

// mix64 is splitmix64's finaliser: a bijection on uint64 with no state, so its
// output depends on its input and nothing else.
func mix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// Sample returns the four metric families for the instant at.
//
// The step is floor((at - start_at) / interval_seconds): repeat: hold clamps it
// to the last step, repeat: loop wraps it back to step 0, and an instant at or
// before start_at plays step 0. Every call allocates its own Disk and Net slices
// and its own rate pointers, so a caller that mutates the result cannot corrupt
// a later sample and two goroutines may call Sample concurrently.
func (s *Source) Sample(at time.Time) collector.Metrics {
	return s.metricsAt(s.stepAt(at))
}

// metricsAt copies one step's metrics into freshly allocated slices.
func (s *Source) metricsAt(step int) collector.Metrics {
	src := s.steps[step].metrics
	out := collector.Metrics{
		Cpu:  src.Cpu,
		Mem:  src.Mem,
		Disk: make([]collector.Disk, len(src.Disk)),
		Net:  make([]collector.Net, len(src.Net)),
	}
	copy(out.Disk, src.Disk)
	for i, n := range src.Net {
		// Each rate gets its own variable: a shared one, or the address of a
		// value reused across iterations, would give all three interfaces the
		// same reading. collector.Net carries the rates as pointers so that
		// "no measurement" and "zero bytes per second" stay distinct.
		recv, sent := 0.0, 0.0
		if n.RecvBPS != nil {
			recv = *n.RecvBPS
		}
		if n.SentBPS != nil {
			sent = *n.SentBPS
		}
		out.Net[i] = collector.Net{
			Interface:  n.Interface,
			RecvBPS:    &recv,
			SentBPS:    &sent,
			RecvErrors: n.RecvErrors,
			SentErrors: n.SentErrors,
		}
	}
	return out
}

// RemoveProcesses returns the process names the step selected by at withholds
// from the host's process table. It returns a copy, and an empty slice for
// every step that withholds nothing.
func (s *Source) RemoveProcesses(at time.Time) []string {
	removed := s.steps[s.stepAt(at)].removeProcesses
	out := make([]string, len(removed))
	copy(out, removed)
	return out
}

// StepIndex returns the step index at selects: the elapsed whole intervals
// since start_at, clamped to the last step for repeat: hold or wrapped for
// repeat: loop, and 0 for an instant at or before start_at.
//
// It is exported so a caller or a test can assert the step boundaries, and so
// the arithmetic exists in exactly one place.
func (s *Source) StepIndex(at time.Time) int {
	return s.stepAt(at)
}

// stepAt selects the step index for at. The quotient is taken in int64 before
// any conversion, so a far-future instant cannot overflow a 32-bit int.
func (s *Source) stepAt(at time.Time) int {
	last := len(s.steps) - 1
	if last <= 0 || !at.After(s.startAt) {
		return 0
	}
	interval := time.Duration(s.intervalSeconds) * time.Second
	slots := int64(at.Sub(s.startAt) / interval)
	if slots <= 0 {
		return 0
	}
	if s.repeat == repeatLoop {
		return int(slots % int64(len(s.steps)))
	}
	if slots > int64(last) {
		return last
	}
	return int(slots)
}

// StartAt returns the scenario's start_at instant: the timeline's origin.
//
// Sample takes an instant on the scenario's own timeline, so a caller replaying
// the scenario in real time anchors it here: an agent that loaded the scenario
// at t0 samples at StartAt() + (now - t0). Without that anchor a scenario whose
// start_at lies in the past would be sampled at its last step from the first
// report on, and one whose start_at lies in the future would never leave step 0.
func (s *Source) StartAt() time.Time { return s.startAt }

// Name returns the scenario's name.
func (s *Source) Name() string { return s.name }

// Interval returns the scenario's step cadence as a duration.
func (s *Source) Interval() time.Duration {
	return time.Duration(s.intervalSeconds) * time.Second
}

// IntervalSeconds returns the scenario's step cadence in whole seconds, the
// form the report's interval_seconds field carries.
func (s *Source) IntervalSeconds() int { return s.intervalSeconds }

// Seed returns the effective seed: the override New was given when it was
// non-zero, otherwise the scenario file's own.
//
// A scenario without jitter_percent replays its literals whatever the seed, so
// the seed there records provenance only; a scenario with jitter_percent above
// zero derives every offset from it, which is what makes two seeds yield two
// different replays of the same file.
func (s *Source) Seed() int64 { return s.seed }

// Steps returns the number of steps the scenario defines.
func (s *Source) Steps() int { return len(s.steps) }
