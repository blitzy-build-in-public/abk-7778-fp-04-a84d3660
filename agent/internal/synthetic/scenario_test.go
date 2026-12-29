package synthetic

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/fleetview/fleetview/agent/internal/collector"
)

const (
	fixtureDir   = "../../../fixtures/scenarios"
	startLiteral = "2026-05-04T10:00:00Z"
)

func fixtureStart(t *testing.T) time.Time {
	t.Helper()
	at, err := time.Parse(time.RFC3339, startLiteral)
	if err != nil {
		t.Fatalf("parse start literal: %v", err)
	}
	return at
}

// metricsEqual compares two samples field by field, dereferencing the net rates
// so two independent copies of the same step compare equal.
func metricsEqual(a, b collector.Metrics) bool {
	if a.Cpu != b.Cpu || a.Mem != b.Mem || len(a.Disk) != len(b.Disk) || len(a.Net) != len(b.Net) {
		return false
	}
	for i := range a.Disk {
		if a.Disk[i] != b.Disk[i] {
			return false
		}
	}
	for i := range a.Net {
		x, y := a.Net[i], b.Net[i]
		if x.Interface != y.Interface || x.RecvErrors != y.RecvErrors || x.SentErrors != y.SentErrors {
			return false
		}
		if (x.RecvBPS == nil) != (y.RecvBPS == nil) || (x.SentBPS == nil) != (y.SentBPS == nil) {
			return false
		}
		if x.RecvBPS != nil && *x.RecvBPS != *y.RecvBPS {
			return false
		}
		if x.SentBPS != nil && *x.SentBPS != *y.SentBPS {
			return false
		}
	}
	return true
}

func loadFixture(t *testing.T, name string) *Source {
	t.Helper()
	src, err := New(filepath.Join(fixtureDir, name+".yaml"), 0, nil)
	if err != nil {
		t.Fatalf("load fixture %s: %v", name, err)
	}
	return src
}

func TestFixturesLoadWithExpectedShape(t *testing.T) {
	cases := []struct {
		name  string
		steps int
		seed  int64
	}{
		{name: "steady", steps: 6, seed: 1001},
		{name: "cpu-spike", steps: 6, seed: 1002},
		{name: "disk-fill", steps: 8, seed: 1003},
		{name: "mem-pressure", steps: 6, seed: 1004},
		{name: "process-crash", steps: 6, seed: 1005},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src := loadFixture(t, tc.name)
			if src.Name() != tc.name {
				t.Errorf("Name() = %q, want %q", src.Name(), tc.name)
			}
			if src.IntervalSeconds() != 30 {
				t.Errorf("IntervalSeconds() = %d, want 30", src.IntervalSeconds())
			}
			if src.Steps() != tc.steps {
				t.Errorf("Steps() = %d, want %d", src.Steps(), tc.steps)
			}
			if src.Seed() != tc.seed {
				t.Errorf("Seed() = %d, want %d", src.Seed(), tc.seed)
			}
			// A zero mem.total_bytes is the marker of a metrics block that did
			// not decode; the fixtures all carry a full block.
			metrics := src.Sample(fixtureStart(t))
			if metrics.Mem.TotalBytes == 0 {
				t.Error("Sample returned a zero mem.total_bytes")
			}
			if got := len(metrics.Disk); got != 4 {
				t.Errorf("len(disk) = %d, want 4", got)
			}
			if got := len(metrics.Net); got != 3 {
				t.Errorf("len(net) = %d, want 3", got)
			}
			for i, n := range metrics.Net {
				if n.RecvBPS == nil || n.SentBPS == nil {
					t.Errorf("net[%d] rates are nil; both must be present", i)
				}
			}
		})
	}
}

func TestSampleSelectsStepByElapsedIntervals(t *testing.T) {
	src := loadFixture(t, "steady")
	start := fixtureStart(t)
	last := src.Steps() - 1

	cases := []struct {
		name string
		at   time.Time
		want int // expected step index
	}{
		{name: "before start is step 0", at: start.Add(-time.Hour), want: 0},
		{name: "at start is step 0", at: start, want: 0},
		{name: "one interval in is step 1", at: start.Add(30 * time.Second), want: 1},
		{name: "three intervals in is step 3", at: start.Add(90 * time.Second), want: 3},
		{name: "far future holds the last step", at: start.Add(10 * 365 * 24 * time.Hour), want: last},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := src.Sample(tc.at)
			want := src.steps[tc.want].metrics
			if got.Cpu != want.Cpu {
				t.Errorf("cpu = %+v, want step %d %+v", got.Cpu, tc.want, want.Cpu)
			}
			if got.Mem != want.Mem {
				t.Errorf("mem = %+v, want step %d %+v", got.Mem, tc.want, want.Mem)
			}
			if len(got.Disk) != len(want.Disk) || got.Disk[0] != want.Disk[0] {
				t.Errorf("disk = %+v, want step %d %+v", got.Disk, tc.want, want.Disk)
			}
		})
	}
}

func TestSampleAtStartAndHoldClampToLastStep(t *testing.T) {
	src := loadFixture(t, "cpu-spike")
	start := fixtureStart(t)

	first := src.Sample(start)
	if first.Cpu != src.steps[0].metrics.Cpu || first.Mem != src.steps[0].metrics.Mem {
		t.Errorf("Sample(start_at) = %+v, want step 0 values", first)
	}

	holdAt := start.Add(time.Duration(src.Steps()+50) * 30 * time.Second)
	held := src.Sample(holdAt)
	last := src.steps[src.Steps()-1].metrics
	if held.Cpu != last.Cpu || held.Mem != last.Mem {
		t.Errorf("Sample(far future) = %+v, want the last step's values %+v", held, last)
	}
	if len(held.Disk) != len(last.Disk) || held.Disk[0] != last.Disk[0] {
		t.Errorf("Sample(far future) disk = %+v, want %+v", held.Disk, last.Disk)
	}
}

func TestCpuSpikeBreachesThresholdAtStepsOneToThree(t *testing.T) {
	src := loadFixture(t, "cpu-spike")
	start := fixtureStart(t)
	for _, step := range []int{1, 2, 3} {
		at := start.Add(time.Duration(step) * 30 * time.Second)
		metrics := src.Sample(at)
		if total := 100 - metrics.Cpu.UsageIdle; total <= 90 {
			t.Errorf("step %d usage_total = %.1f, want > 90", step, total)
		}
	}
	for _, step := range []int{0, 4, 5} {
		at := start.Add(time.Duration(step) * 30 * time.Second)
		metrics := src.Sample(at)
		if total := 100 - metrics.Cpu.UsageIdle; total > 90 {
			t.Errorf("step %d usage_total = %.1f, want <= 90", step, total)
		}
	}
}

func TestSampleIsDeterministicAndIndependent(t *testing.T) {
	src := loadFixture(t, "disk-fill")
	at := fixtureStart(t).Add(45 * time.Second)

	first := src.Sample(at)
	second := src.Sample(at)
	if !metricsEqual(first, second) {
		t.Fatalf("two samples at the same instant differ:\n%+v\n%+v", first, second)
	}
	if first.Net[0].RecvBPS == nil || second.Net[0].RecvBPS == nil {
		t.Fatal("net rates must be present")
	}
	if *first.Net[0].RecvBPS != *second.Net[0].RecvBPS {
		t.Errorf("recv_bps = %v then %v, want identical", *first.Net[0].RecvBPS, *second.Net[0].RecvBPS)
	}

	// Mutating one result must not corrupt a later sample.
	first.Mem.UsedPercent = -1
	first.Disk[0].Path = "mutated"
	*first.Net[0].RecvBPS = -1
	third := src.Sample(at)
	if third.Mem.UsedPercent != second.Mem.UsedPercent {
		t.Errorf("later sample was affected: mem.used_percent = %v, want %v",
			third.Mem.UsedPercent, second.Mem.UsedPercent)
	}
	if third.Disk[0].Path != second.Disk[0].Path {
		t.Errorf("later sample disk path = %q, want %q", third.Disk[0].Path, second.Disk[0].Path)
	}
	if *third.Net[0].RecvBPS != *second.Net[0].RecvBPS {
		t.Errorf("later sample net rate was affected: %v", *third.Net[0].RecvBPS)
	}
}

func TestProcessCrashRemovesRedisAtBreachingSteps(t *testing.T) {
	src := loadFixture(t, "process-crash")
	start := fixtureStart(t)

	removedAt := func(step int) []string {
		return src.RemoveProcesses(start.Add(time.Duration(step) * 30 * time.Second))
	}
	for _, step := range []int{2, 3, 4} {
		got := removedAt(step)
		if len(got) != 1 || got[0] != "redis-server" {
			t.Errorf("step %d removes %v, want [redis-server]", step, got)
		}
	}
	for _, step := range []int{0, 1, 5} {
		if got := removedAt(step); len(got) != 0 {
			t.Errorf("step %d removes %v, want nothing", step, got)
		}
	}
	// The returned slice is a copy: mutating it must not affect a later call.
	got := removedAt(2)
	got[0] = "mutated"
	if again := removedAt(2); len(again) != 1 || again[0] != "redis-server" {
		t.Errorf("RemoveProcesses returned a shared slice: %v", again)
	}
	// A far-future instant holds the last step, which restores redis-server.
	held := src.RemoveProcesses(start.Add(10 * 365 * 24 * time.Hour))
	if len(held) != 0 {
		t.Errorf("held last step removes %v, want nothing", held)
	}
}

func TestSteadyNeverBreachesAnyThreshold(t *testing.T) {
	src := loadFixture(t, "steady")
	start := fixtureStart(t)
	for step := 0; step < src.Steps(); step++ {
		m := src.Sample(start.Add(time.Duration(step) * 30 * time.Second))
		if total := 100 - m.Cpu.UsageIdle; total > 90 {
			t.Errorf("step %d cpu usage_total %.1f exceeds 90", step, total)
		}
		if m.Mem.UsedPercent > 95 {
			t.Errorf("step %d mem.used_percent %.1f exceeds 95", step, m.Mem.UsedPercent)
		}
		for _, d := range m.Disk {
			if d.UsedPercent > 85 {
				t.Errorf("step %d disk %s used_percent %.1f exceeds 85", step, d.Path, d.UsedPercent)
			}
		}
	}
}

func TestSeedOverrideAndProvenance(t *testing.T) {
	src, err := New(filepath.Join(fixtureDir, "steady.yaml"), 42, time.Now)
	if err != nil {
		t.Fatalf("load with seed override: %v", err)
	}
	if src.Seed() != 42 {
		t.Errorf("Seed() = %d, want 42", src.Seed())
	}
	own := loadFixture(t, "steady")
	if own.Seed() != 1001 {
		t.Errorf("Seed() = %d without override, want the file's own 1001", own.Seed())
	}
	// The seed records provenance only: the sampled values are the file's
	// literals whatever the seed.
	at := fixtureStart(t)
	if a, b := src.Sample(at), own.Sample(at); !metricsEqual(a, b) {
		t.Errorf("seed override changed sampled values")
	}
}

// scenarioBody renders a scenario document from its parts, applying the
// document's defaults for an empty start_at or repeat and appending trailer (an
// extra top-level key) after the steps block when it is non-empty.
func scenarioBody(name string, interval int, startValue, repeat, steps, trailer string) string {
	if startValue == "" {
		startValue = `"2026-05-04T10:00:00Z"`
	}
	if repeat == "" {
		repeat = "hold"
	}
	return fmt.Sprintf(`schema_version: 1
name: %s
description: test fixture
seed: 7
interval_seconds: %d
start_at: %s
repeat: %s
steps:
%s%s`, name, interval, startValue, repeat, steps, trailer)
}

const validStep = `  - metrics:
      cpu:
        usage_user: 10
        usage_system: 5
        usage_idle: 85
        usage_iowait: 0
        usage_steal: 0
%s
      mem:
        used_percent: 40
        used_bytes: 100
        available_bytes: 100
        total_bytes: 200
        cached_bytes: 10
        swap_used_percent: 0
      disk:
        - device: /dev/vda1
          path: /
          fstype: ext4
          used_percent: 50
          used_bytes: 100
          free_bytes: 100
          total_bytes: 200
          inodes_free: 10
      net:
        - interface: eth0
          recv_bps: 10.5
          sent_bps: 5.5
          recv_errors: 0
          sent_errors: 0
`

func validScenario(name string) string {
	return scenarioBody(name, 30, "", "", fmt.Sprintf(validStep, ""), "")
}

func writeScenario(t *testing.T, name, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name+".yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write scenario: %v", err)
	}
	return path
}

func TestValidScenarioHelperLoads(t *testing.T) {
	path := writeScenario(t, "valid", validScenario("valid"))
	src, err := New(path, 0, nil)
	if err != nil {
		t.Fatalf("New(valid minimal scenario): %v", err)
	}
	if src.Steps() != 1 || src.Name() != "valid" {
		t.Errorf("loaded %q with %d steps", src.Name(), src.Steps())
	}
}

func TestDecodeAndValidationFailures(t *testing.T) {
	extraCPUStep := fmt.Sprintf(validStep, "        usage_total: 15\n")
	badPercentStep := fmt.Sprintf(validStep, "")
	badPercentStep = replaceOnce(badPercentStep, "usage_idle: 85", "usage_idle: 185")
	zeroTotalStep := fmt.Sprintf(validStep, "")
	zeroTotalStep = replaceOnce(zeroTotalStep, "total_bytes: 200", "total_bytes: 0")

	failures := []struct {
		name string
		body string
	}{
		{
			name: "extra top-level key",
			body: scenarioBody("extra-top", 30, "", "", fmt.Sprintf(validStep, ""), "unexpected_key: 1\n"),
		},
		{
			name: "extra key inside metrics.cpu",
			body: scenarioBody("extra-cpu", 30, "", "", extraCPUStep, ""),
		},
		{
			name: "schema version 2",
			body: replaceOnce(validScenario("v2"), "schema_version: 1", "schema_version: 2"),
		},
		{
			name: "missing name",
			body: scenarioBody("", 30, "", "", fmt.Sprintf(validStep, ""), ""),
		},
		{
			name: "repeat once",
			body: scenarioBody("repeat-once", 30, "", "once", fmt.Sprintf(validStep, ""), ""),
		},
		{
			name: "zero interval",
			body: scenarioBody("zero-interval", 0, "", "", fmt.Sprintf(validStep, ""), ""),
		},
		{
			name: "no steps",
			body: scenarioBody("no-steps", 30, "", "", "  []\n", ""),
		},
		{
			name: "percent out of range",
			body: scenarioBody("bad-percent", 30, "", "", badPercentStep, ""),
		},
		{
			name: "missing metrics block",
			body: scenarioBody("missing-metrics", 30, "", "",
				"  - remove_processes:\n      - redis-server\n", ""),
		},
		{
			name: "zero mem total",
			body: scenarioBody("zero-total", 30, "", "", zeroTotalStep, ""),
		},
		{
			name: "bad start_at",
			body: scenarioBody("bad-start", 30, `"yesterday"`, "", fmt.Sprintf(validStep, ""), ""),
		},
	}
	for _, tc := range failures {
		t.Run(tc.name, func(t *testing.T) {
			path := writeScenario(t, tc.name, tc.body)
			_, err := New(path, 0, nil)
			if err == nil {
				t.Fatalf("New(%s) succeeded, want an error", tc.name)
			}
			if !errors.Is(err, ErrInvalidScenario) {
				t.Errorf("error %v does not wrap ErrInvalidScenario", err)
			}
		})
	}
}

// replaceOnce returns body with the first occurrence of old replaced by new, so
// a failure case differs from a valid file in exactly one place.
func replaceOnce(body, old, new string) string {
	for i := 0; i+len(old) <= len(body); i++ {
		if body[i:i+len(old)] == old {
			return body[:i] + new + body[i+len(old):]
		}
	}
	return body
}

func TestNewRejectsEmptyPathAndMissingFile(t *testing.T) {
	if _, err := New("", 0, nil); err == nil || !errors.Is(err, ErrInvalidScenario) {
		t.Errorf("New(\"\") error = %v, want ErrInvalidScenario", err)
	}
	if _, err := New(filepath.Join(t.TempDir(), "absent.yaml"), 0, nil); err == nil {
		t.Error("New with an absent file succeeded, want an error")
	}
}

func TestSampleNeverReturnsNilSlices(t *testing.T) {
	src := loadFixture(t, "steady")
	metrics := src.Sample(time.Time{})
	if metrics.Disk == nil || metrics.Net == nil {
		t.Error("Sample returned a nil slice; the report contract serialises disk and net as arrays")
	}
	first := src.steps[0].metrics
	if metrics.Cpu != first.Cpu {
		t.Errorf("Sample(zero time) cpu = %+v, want step 0 %+v", metrics.Cpu, first.Cpu)
	}
}
