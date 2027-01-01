package synthetic

// The five files in fixtures/scenarios/ are the acceptance scenarios plan 0.10.1
// names: each states one breach property that a feature's e2e row depends on,
// and an edit that broke that property would otherwise leave every test passing
// while the composed stack replayed something else. This file reads each shipped
// fixture through New and holds it to the property its header comment documents.
//
// scenario_test.go stays self-contained — it builds every document inline so the
// package is testable without fixtures/ — and this file is the one that reads
// the directory. Every case uses the fixture's own seed and a clock fixed at its
// start_at: no wall clock and no math/rand.

import (
	"bytes"
	"math"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/fleetview/fleetview/agent/internal/collector"
)

const (
	// The thresholds the seeded rules carry (plan 0.10.2 row 4): cpu.usage_total
	// > 90, disk.used_percent > 85, mem.used_percent > 95 and process.present
	// absent. Each fixture's property is stated against them.
	fixtureCPUThreshold  = 90.0
	fixtureDiskThreshold = 85.0
	fixtureMemThreshold  = 95.0

	// fixtureIntervalSeconds is the cadence every shipped scenario declares: the
	// agent's 30 s report interval (plan 0.4.2), which is what lines a scenario's
	// steps up with the reports the alert rules are evaluated on.
	fixtureIntervalSeconds = 30
)

// shippedScenarioNames is every fixture in fixtures/scenarios/, in the order plan
// 0.10.1 lists them.
var shippedScenarioNames = []string{
	"steady",
	"cpu-spike",
	"disk-fill",
	"mem-pressure",
	"process-crash",
}

// fixturePath returns the path of a shipped scenario file relative to this
// package's directory, which is the working directory go test gives a package.
func fixturePath(name string) string {
	return filepath.Join("..", "..", "..", "fixtures", "scenarios", name+".yaml")
}

// loadFixture decodes one shipped scenario the way the agent does: the strict
// decoder over the real file, at the file's own seed and under a clock stuck at
// the fixture's start_at. A file New refuses fails the test outright, because
// every later assertion would otherwise be skipped silently.
func loadFixture(t *testing.T, name string) *Source {
	t.Helper()
	src, err := New(fixturePath(name), 0, fixedClock(startInstant(t)))
	if err != nil {
		t.Fatalf("New(%s): %v", fixturePath(name), err)
	}
	return src
}

// cpuUsageTotal is the value the CPU rule compares with its threshold: the
// backend derives usage_total as 100 - usage_idle (plan 0.4.6) and never stores
// it.
func cpuUsageTotal(m collector.Metrics) float64 {
	return 100 - m.Cpu.UsageIdle
}

// breachingSteps returns the indices of the steps whose sample satisfies breach,
// in ascending order.
func breachingSteps(src *Source, start time.Time, breach func(collector.Metrics) bool) []int {
	var steps []int
	for k := 0; k < src.Steps(); k++ {
		if breach(src.Sample(instantAt(start, k))) {
			steps = append(steps, k)
		}
	}
	return steps
}

// assertNoCPUBreach fails the test for each step whose derived cpu.usage_total
// exceeds the 90 % threshold.
func assertNoCPUBreach(t *testing.T, src *Source, start time.Time) {
	t.Helper()
	for k := 0; k < src.Steps(); k++ {
		if total := cpuUsageTotal(src.Sample(instantAt(start, k))); total > fixtureCPUThreshold {
			t.Errorf("step %d: cpu usage_total = %v, want <= %v", k, total, fixtureCPUThreshold)
		}
	}
}

// assertNoMemBreach fails the test for each step whose mem.used_percent exceeds
// the 95 % threshold.
func assertNoMemBreach(t *testing.T, src *Source, start time.Time) {
	t.Helper()
	for k := 0; k < src.Steps(); k++ {
		if used := src.Sample(instantAt(start, k)).Mem.UsedPercent; used > fixtureMemThreshold {
			t.Errorf("step %d: mem used_percent = %v, want <= %v", k, used, fixtureMemThreshold)
		}
	}
}

// assertNoDiskBreach fails the test for each step carrying a mount whose
// used_percent exceeds the 85 % threshold.
func assertNoDiskBreach(t *testing.T, src *Source, start time.Time) {
	t.Helper()
	for k := 0; k < src.Steps(); k++ {
		for _, mount := range src.Sample(instantAt(start, k)).Disk {
			if mount.UsedPercent > fixtureDiskThreshold {
				t.Errorf("step %d: disk %s used_percent = %v, want <= %v",
					k, mount.Path, mount.UsedPercent, fixtureDiskThreshold)
			}
		}
	}
}

// assertNoProcessWithheld fails the test for each step that withholds a process
// name, which is how this package publishes a process crash.
func assertNoProcessWithheld(t *testing.T, src *Source, start time.Time) {
	t.Helper()
	for k := 0; k < src.Steps(); k++ {
		if withheld := src.RemoveProcesses(instantAt(start, k)); len(withheld) != 0 {
			t.Errorf("step %d: RemoveProcesses = %v, want nothing", k, withheld)
		}
	}
}

// TestShippedScenariosAreNamedByFileAndHoldTheLastStep pins the header contract
// every shipped fixture shares (plan 0.10.1): the strict decoder accepts the
// file, the scenario's name is the file's base name, its cadence is the 30 s
// report interval, and repeat: hold clamps an instant far past the last step to
// the last step rather than wrapping or running off the end.
func TestShippedScenariosAreNamedByFileAndHoldTheLastStep(t *testing.T) {
	start := startInstant(t)
	for _, name := range shippedScenarioNames {
		t.Run(name, func(t *testing.T) {
			src := loadFixture(t, name)
			if got := src.Name(); got != name {
				t.Errorf("Name() = %q, want %q", got, name)
			}
			if got := src.IntervalSeconds(); got != fixtureIntervalSeconds {
				t.Errorf("IntervalSeconds() = %d, want %d", got, fixtureIntervalSeconds)
			}
			steps := src.Steps()
			if steps < 1 {
				t.Fatalf("Steps() = %d, want at least 1", steps)
			}
			const farPast = 1000
			at := instantAt(start, steps-1+farPast)
			if got := src.StepIndex(at); got != steps-1 {
				t.Errorf("StepIndex(%d steps past the start) = %d, want %d",
					steps-1+farPast, got, steps-1)
			}
			held := src.Sample(at)
			last := src.Sample(instantAt(start, steps-1))
			if got, want := sampleJSON(t, held), sampleJSON(t, last); !bytes.Equal(got, want) {
				t.Errorf("the held step differs from the last step:\n got %s\nwant %s", got, want)
			}
		})
	}
}

// TestSteadyScenarioKeepsEveryMetricUnderEveryThreshold holds steady.yaml to
// plan 0.10.1's property: no step breaches any of the four seeded thresholds —
// cpu.usage_total > 90, disk.used_percent > 85 on any mount, mem.used_percent
// > 95 and process.present absent — so no alert rule can fire for a host
// replaying it.
func TestSteadyScenarioKeepsEveryMetricUnderEveryThreshold(t *testing.T) {
	src := loadFixture(t, "steady")
	start := startInstant(t)

	assertNoCPUBreach(t, src, start)
	assertNoMemBreach(t, src, start)
	assertNoDiskBreach(t, src, start)
	assertNoProcessWithheld(t, src, start)
}

// TestCpuSpikeScenarioBreachesOnlyCPUForThreeConsecutiveSteps holds cpu-spike.yaml
// to plan 0.10.1's property and to the six values its header states:
// cpu.usage_total (100 - usage_idle) reads 23.9, 94.0, 97.5, 91.4, 29.1 and 24.9
// across its steps, exceeds the 90 % threshold on exactly steps 1, 2 and 3 and
// recovers at step 4, while memory, disk and the process inventory never
// breach, so the alert set is exactly one CPU instance (plan 0.10.2 row 4).
func TestCpuSpikeScenarioBreachesOnlyCPUForThreeConsecutiveSteps(t *testing.T) {
	src := loadFixture(t, "cpu-spike")
	start := startInstant(t)

	wantTotals := []float64{23.9, 94.0, 97.5, 91.4, 29.1, 24.9}
	if got := src.Steps(); got != len(wantTotals) {
		t.Fatalf("Steps() = %d, want %d", got, len(wantTotals))
	}
	for k, want := range wantTotals {
		if got := cpuUsageTotal(src.Sample(instantAt(start, k))); math.Abs(got-want) > 1e-9 {
			t.Errorf("step %d: cpu usage_total = %v, want %v", k, got, want)
		}
	}
	steps := breachingSteps(src, start, func(m collector.Metrics) bool {
		return cpuUsageTotal(m) > fixtureCPUThreshold
	})
	if want := []int{1, 2, 3}; !slices.Equal(steps, want) {
		t.Errorf("cpu breaching steps = %v, want %v", steps, want)
	}
	assertNoMemBreach(t, src, start)
	assertNoDiskBreach(t, src, start)
	assertNoProcessWithheld(t, src, start)
}

// TestDiskFillScenarioBreachesTheDiskThresholdOnOneMountOnly holds disk-fill.yaml
// to plan 0.10.1's property: disk.used_percent crosses 85 % on one mount only —
// /var — for three consecutive reports (steps 3, 4 and 5, the pending, firing
// and suppressed-repeat breaches of plan 0.10.2 row 4's disk variant), while
// every other mount stays at or below the threshold in every step, so the disk
// rule opens exactly one instance and its target is /var (plan 0.4.6).
func TestDiskFillScenarioBreachesTheDiskThresholdOnOneMountOnly(t *testing.T) {
	src := loadFixture(t, "disk-fill")
	start := startInstant(t)

	const breachingMount = "/var"
	overThreshold := func(m collector.Metrics) []string {
		var mounts []string
		for _, mount := range m.Disk {
			if mount.UsedPercent > fixtureDiskThreshold {
				mounts = append(mounts, mount.Path)
			}
		}
		return mounts
	}
	steps := breachingSteps(src, start, func(m collector.Metrics) bool {
		return len(overThreshold(m)) > 0
	})
	if want := []int{3, 4, 5}; !slices.Equal(steps, want) {
		t.Errorf("disk breaching steps = %v, want %v", steps, want)
	}
	for k := 0; k < src.Steps(); k++ {
		mounts := overThreshold(src.Sample(instantAt(start, k)))
		if slices.Contains(steps, k) {
			if want := []string{breachingMount}; !slices.Equal(mounts, want) {
				t.Errorf("step %d: breaching mounts = %v, want %v", k, mounts, want)
			}
			continue
		}
		if len(mounts) != 0 {
			t.Errorf("step %d: breaching mounts = %v, want none", k, mounts)
		}
	}
	assertNoCPUBreach(t, src, start)
	assertNoMemBreach(t, src, start)
	assertNoProcessWithheld(t, src, start)
}

// TestMemPressureScenarioBreachesTheMemoryThresholdOnThreeConsecutiveSteps holds
// mem-pressure.yaml to plan 0.10.1's property: mem.used_percent crosses 95 % on
// exactly steps 2, 3 and 4 — three consecutive reports — while CPU, disk and the
// process inventory never breach, so the memory rule is the only one that can
// fire (plan 0.10.2 row 4's memory variant).
func TestMemPressureScenarioBreachesTheMemoryThresholdOnThreeConsecutiveSteps(t *testing.T) {
	src := loadFixture(t, "mem-pressure")
	start := startInstant(t)

	steps := breachingSteps(src, start, func(m collector.Metrics) bool {
		return m.Mem.UsedPercent > fixtureMemThreshold
	})
	if want := []int{2, 3, 4}; !slices.Equal(steps, want) {
		t.Errorf("mem breaching steps = %v, want %v", steps, want)
	}
	assertNoCPUBreach(t, src, start)
	assertNoDiskBreach(t, src, start)
	assertNoProcessWithheld(t, src, start)
}

// TestProcessCrashScenarioWithholdsRedisServerForThreeConsecutiveSteps holds
// process-crash.yaml to plan 0.10.1's property: the step withholds redis-server
// on exactly steps 2, 3 and 4 — three consecutive absent reports — and nothing
// on the steps around them, while no metric family breaches, so the process
// rule is the only one that can fire (plan 0.10.2 row 4's process variant).
func TestProcessCrashScenarioWithholdsRedisServerForThreeConsecutiveSteps(t *testing.T) {
	src := loadFixture(t, "process-crash")
	start := startInstant(t)

	const watched = "redis-server"
	want := []int{2, 3, 4}
	for k := 0; k < src.Steps(); k++ {
		got := src.RemoveProcesses(instantAt(start, k))
		if slices.Contains(want, k) {
			if !slices.Equal(got, []string{watched}) {
				t.Errorf("step %d: RemoveProcesses = %v, want [%s]", k, got, watched)
			}
			continue
		}
		if len(got) != 0 {
			t.Errorf("step %d: RemoveProcesses = %v, want nothing", k, got)
		}
	}
	assertNoCPUBreach(t, src, start)
	assertNoMemBreach(t, src, start)
	assertNoDiskBreach(t, src, start)
}
