// Package synthetic replays a deterministic scenario file as the four metric
// families of an agent report.
//
// The acceptance stack drives the real agent with a scenario file instead of the
// host's own /proc readings (plan 0.10.1): a scenario states the CPU, memory,
// disk and network values of every step as literals, so two runs of the same
// scenario produce byte-identical metric values and an alert assertion can name
// the step at which a threshold is crossed. Only the metrics are replayed; the
// host inventory the collector gathers from the kernel stays real.
//
// The timeline is derived from the injected instant, never from the wall clock
// and never from the scenario's own start_at: step = floor((at - start_at) /
// interval_seconds), clamped to the last step because every scenario repeats
// with repeat: hold. The sample timestamp is the caller's `at` (plan 0.10.1's
// "injectable clock"), so a stack started months after the fixture's start_at
// still writes metric points inside the last-hour chart windows.
//
// The decoder is strict (yaml KnownFields): an unknown key anywhere is an error
// naming it, because a renamed fixture field would otherwise decode to a zero
// value and quietly replay a flat-line host. usage_total is never a field of
// the file — it is derived by the control plane as 100 - usage_idle.
package synthetic

import (
	"errors"
	"fmt"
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

// supportedSchemaVersion is the only scenario schema this build decodes.
const supportedSchemaVersion = 1

// repeatHold is the only repeat policy: the last step is held indefinitely.
const repeatHold = "hold"

// Source is one loaded scenario. It is immutable after New, holds no goroutine
// and no reference to the file, and is safe for concurrent Sample calls.
type Source struct {
	name            string
	seed            int64
	intervalSeconds int
	startAt         time.Time
	steps           []stepValues
}

// stepValues is one validated step, already converted to the collector's own
// metric types so Sample allocates only the slices it hands out.
type stepValues struct {
	metrics         collector.Metrics
	removeProcesses []string
}

// fileShape is the on-disk shape of a scenario file. The yaml tags are the
// exact key set every fixture uses; KnownFields(true) in New refuses anything
// else.
type fileShape struct {
	SchemaVersion   int         `yaml:"schema_version"`
	Name            string      `yaml:"name"`
	Description     string      `yaml:"description"`
	Seed            int64       `yaml:"seed"`
	IntervalSeconds int         `yaml:"interval_seconds"`
	StartAt         string      `yaml:"start_at"`
	Repeat          string      `yaml:"repeat"`
	Steps           []stepShape `yaml:"steps"`
}

type stepShape struct {
	Metrics         metricsShape `yaml:"metrics"`
	RemoveProcesses []string     `yaml:"remove_processes"`
}

type metricsShape struct {
	CPU  cpuShape    `yaml:"cpu"`
	Mem  memShape    `yaml:"mem"`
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
// seed replaces the scenario file's own seed when it is non-zero; config's
// Synthetic.Seed uses 0 to mean "the file's own seed". clock is the caller's
// clock: it is accepted so a caller has one place to inject time and is not
// consulted here, because Sample takes its instant explicitly.
func New(path string, seed int64, clock func() time.Time) (*Source, error) {
	_ = clock
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("%w: scenario path is empty", ErrInvalidScenario)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open synthetic scenario: %w", err)
	}
	defer f.Close()

	dec := yaml.NewDecoder(f)
	dec.KnownFields(true)
	var shape fileShape
	if err := dec.Decode(&shape); err != nil {
		return nil, fmt.Errorf("%w: decode %s: %w", ErrInvalidScenario, path, err)
	}

	if shape.SchemaVersion != supportedSchemaVersion {
		return nil, fmt.Errorf(
			"%w: schema_version must be %d, got %d",
			ErrInvalidScenario, supportedSchemaVersion, shape.SchemaVersion,
		)
	}
	if strings.TrimSpace(shape.Name) == "" {
		return nil, fmt.Errorf("%w: name is required", ErrInvalidScenario)
	}
	if shape.IntervalSeconds <= 0 {
		return nil, fmt.Errorf(
			"%w: interval_seconds must be positive, got %d", ErrInvalidScenario, shape.IntervalSeconds,
		)
	}
	startAt, err := time.Parse(time.RFC3339, shape.StartAt)
	if err != nil {
		return nil, fmt.Errorf("%w: start_at must be an RFC 3339 string: %w", ErrInvalidScenario, err)
	}
	if shape.Repeat != repeatHold {
		return nil, fmt.Errorf(
			"%w: repeat must be %q, got %q", ErrInvalidScenario, repeatHold, shape.Repeat,
		)
	}
	if len(shape.Steps) == 0 {
		return nil, fmt.Errorf("%w: steps must hold at least one step", ErrInvalidScenario)
	}

	steps := make([]stepValues, len(shape.Steps))
	for i, raw := range shape.Steps {
		values, err := validateStep(raw, i)
		if err != nil {
			return nil, err
		}
		steps[i] = values
	}

	effectiveSeed := shape.Seed
	if seed != 0 {
		effectiveSeed = seed
	}
	return &Source{
		name:            shape.Name,
		seed:            effectiveSeed,
		intervalSeconds: shape.IntervalSeconds,
		startAt:         startAt,
		steps:           steps,
	}, nil
}

// validateStep converts one decoded step into the collector's metric types and
// refuses every value the backend model would reject (negative byte counts,
// percentages outside 0..100, entries missing their identity).
func validateStep(raw stepShape, index int) (stepValues, error) {
	fail := func(format string, args ...any) (stepValues, error) {
		return stepValues{}, fmt.Errorf(
			"%w: step %d: %s", ErrInvalidScenario, index, fmt.Sprintf(format, args...),
		)
	}

	cpu := raw.Metrics.CPU
	for _, pct := range []struct {
		name  string
		value float64
	}{
		{"cpu.usage_user", cpu.UsageUser},
		{"cpu.usage_system", cpu.UsageSystem},
		{"cpu.usage_idle", cpu.UsageIdle},
		{"cpu.usage_iowait", cpu.UsageIowait},
		{"cpu.usage_steal", cpu.UsageSteal},
	} {
		if pct.value < 0 || pct.value > 100 {
			return fail("%s must be within 0..100, got %v", pct.name, pct.value)
		}
	}

	mem := raw.Metrics.Mem
	if mem.UsedPercent < 0 || mem.UsedPercent > 100 {
		return fail("mem.used_percent must be within 0..100, got %v", mem.UsedPercent)
	}
	if mem.SwapUsedPercent < 0 || mem.SwapUsedPercent > 100 {
		return fail("mem.swap_used_percent must be within 0..100, got %v", mem.SwapUsedPercent)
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
			return fail("%s must not be negative, got %d", field.name, field.value)
		}
	}
	if mem.TotalBytes == 0 {
		return fail("mem.total_bytes must be positive (the metrics block is missing)")
	}

	if len(raw.Metrics.Disk) == 0 {
		return fail("disk must hold at least one filesystem")
	}
	disks := make([]collector.Disk, len(raw.Metrics.Disk))
	for i, d := range raw.Metrics.Disk {
		if strings.TrimSpace(d.Device) == "" || strings.TrimSpace(d.Path) == "" ||
			strings.TrimSpace(d.Fstype) == "" {
			return fail("disk[%d] must carry device, path and fstype", i)
		}
		if d.UsedPercent < 0 || d.UsedPercent > 100 {
			return fail("disk[%d].used_percent must be within 0..100, got %v", i, d.UsedPercent)
		}
		if d.UsedBytes < 0 || d.FreeBytes < 0 || d.TotalBytes < 0 || d.InodesFree < 0 {
			return fail("disk[%d] byte and inode counts must not be negative", i)
		}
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

	if len(raw.Metrics.Net) == 0 {
		return fail("net must hold at least one interface")
	}
	nets := make([]collector.Net, len(raw.Metrics.Net))
	for i, n := range raw.Metrics.Net {
		if strings.TrimSpace(n.Interface) == "" {
			return fail("net[%d] must carry an interface name", i)
		}
		if n.RecvBPS < 0 || n.SentBPS < 0 {
			return fail("net[%d] rates must not be negative", i)
		}
		if n.RecvErrors < 0 || n.SentErrors < 0 {
			return fail("net[%d] error counters must not be negative", i)
		}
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

// Sample returns the four metric families for the instant at.
//
// The step is floor((at - start_at) / interval_seconds), clamped to the last
// step because scenarios repeat with repeat: hold; an instant before start_at
// is step 0. Every value is copied, so mutating the result cannot corrupt a
// later sample and two calls with the same instant are identical.
func (s *Source) Sample(at time.Time) collector.Metrics {
	step := s.stepAt(at)
	src := s.steps[step].metrics

	out := collector.Metrics{
		Cpu:  src.Cpu,
		Mem:  src.Mem,
		Disk: make([]collector.Disk, len(src.Disk)),
		Net:  make([]collector.Net, len(src.Net)),
	}
	copy(out.Disk, src.Disk)
	for i, n := range src.Net {
		var recv, sent float64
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

// RemoveProcesses returns the process names the step selected by at removes
// from the host's inventory. It returns a copy, and an empty slice for every
// step that removes nothing.
func (s *Source) RemoveProcesses(at time.Time) []string {
	removed := s.steps[s.stepAt(at)].removeProcesses
	out := make([]string, len(removed))
	copy(out, removed)
	return out
}

// stepAt selects the step index for at: the elapsed whole intervals since
// start_at, clamped to the last step.
func (s *Source) stepAt(at time.Time) int {
	last := len(s.steps) - 1
	if last <= 0 || !at.After(s.startAt) {
		return 0
	}
	interval := time.Duration(s.intervalSeconds) * time.Second
	step := int(at.Sub(s.startAt) / interval)
	if step < 0 {
		return 0
	}
	if step > last {
		return last
	}
	return step
}

// StartAt returns the scenario's start_at instant: the timeline's origin.
//
// Sample takes an instant on the scenario's own timeline, so a caller replaying
// the scenario in real time anchors it here: the source's start_at is the
// instant the first step begins, and an agent that loaded the scenario at t0
// samples at StartAt() + (now - t0). Without that anchor a scenario whose
// start_at lies in the past would be sampled at its last step from the first
// report on.
func (s *Source) StartAt() time.Time { return s.startAt }

// Name returns the scenario's name.
func (s *Source) Name() string { return s.name }

// IntervalSeconds returns the scenario's step cadence in seconds.
func (s *Source) IntervalSeconds() int { return s.intervalSeconds }

// Seed returns the effective seed: the override New was given when it was
// non-zero, otherwise the scenario file's own. The fixture values are literals,
// so the seed records provenance and never changes a sampled value.
func (s *Source) Seed() int64 { return s.seed }

// Steps returns the number of steps the scenario defines.
func (s *Source) Steps() int { return len(s.steps) }
