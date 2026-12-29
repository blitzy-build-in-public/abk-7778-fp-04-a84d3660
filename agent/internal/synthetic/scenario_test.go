package synthetic

// The synthetic driver is the acceptance suite's deterministic metric source: a
// scenario file states every metric value as a literal, and two runs of the
// same file must produce byte-identical values (plan 0.10.1). These tests are
// that claim's proof. They build every scenario document as a string constant
// inside this file and write it under t.TempDir() — the package must be testable
// without the fixtures/ directory — read no wall clock, and compare samples by
// their JSON serialisation, so "byte-identical" is asserted rather than
// approximated.
//
// Source's export set is New plus Name, Interval, IntervalSeconds, Seed, Steps,
// StartAt, Sample, RemoveProcesses and StepIndex. There is no clock-driven Next
// and no FilterProcesses: playback is a pure function of the instant passed to
// Sample, and a process crash is published as the list of process names the
// step withholds, which the agent applies to the real process table while
// assembling a report.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/fleetview/fleetview/agent/internal/collector"
)

const (
	// scenarioStart is the start_at every generated scenario declares, and
	// scenarioStartYAML is the same instant as it appears in the file: quoted,
	// because the colons of an RFC 3339 timestamp are not valid in a plain YAML
	// scalar.
	scenarioStart     = "2026-05-04T10:00:00Z"
	scenarioStartYAML = `"` + scenarioStart + `"`

	// stepSeconds is the cadence every generated scenario declares. A step index
	// and an elapsed duration convert through it, which is what lets a timeline
	// table state its boundaries as step counts.
	stepSeconds = 30

	// documentSeed is the seed every generated document declares, so a test that
	// omits the seed override can observe the file's own seed.
	documentSeed = 42
)

// fixedClock returns a clock stuck at at. New accepts the caller's clock without
// reading it, so a fixed clock is the only kind a test should pass: it keeps the
// package free of time.Now.
func fixedClock(at time.Time) func() time.Time {
	return func() time.Time { return at }
}

// startInstant parses the generated scenarios' start_at.
func startInstant(t *testing.T) time.Time {
	t.Helper()
	at, err := time.Parse(time.RFC3339, scenarioStart)
	if err != nil {
		t.Fatalf("parse scenarioStart %q: %v", scenarioStart, err)
	}
	return at
}

// instantAt returns the instant k whole steps after start: the boundary
// StepIndex maps to step k, wraps for repeat: loop and clamps for repeat: hold.
func instantAt(start time.Time, k int) time.Time {
	return start.Add(time.Duration(k) * stepSeconds * time.Second)
}

// headerLines renders a scenario document's top-level block. Each field is a
// parameter so a rejection case can substitute or omit exactly one of them.
func headerLines(name string, intervalSeconds int, startAt, repeat string) string {
	return fmt.Sprintf(`schema_version: 1
name: %q
description: deterministic playback fixture
seed: %d
interval_seconds: %d
start_at: %s
repeat: %s
`, name, documentSeed, intervalSeconds, startAt, repeat)
}

// scenarioDoc joins a top-level header block with an already-indented block of
// steps, so a case can supply a header of its own.
func scenarioDoc(header, steps string) string {
	return header + "steps:\n" + steps
}

// scenarioYAML renders a complete, valid document around the given steps, with
// the standard header and repeat: hold.
func scenarioYAML(steps ...string) string {
	return scenarioYAMLRepeat(repeatHold, steps...)
}

// scenarioYAMLRepeat renders a valid document with the given repeat mode.
func scenarioYAMLRepeat(repeat string, steps ...string) string {
	return scenarioDoc(
		headerLines("det", stepSeconds, scenarioStartYAML, repeat),
		strings.Join(steps, ""),
	)
}

// scenarioYAMLJittered renders a valid document carrying jitter_percent, the
// opt-in that makes the resolved seed move the values.
func scenarioYAMLJittered(jitter string, steps ...string) string {
	header := headerLines("det", stepSeconds, scenarioStartYAML, repeatHold) +
		"jitter_percent: " + jitter + "\n"
	return scenarioDoc(header, strings.Join(steps, ""))
}

// The metric blocks one step is built from. Every percentage is finite and in
// 0..100, every byte and inode count is non-negative, and the four filesystems
// and three interfaces carry distinct identities, because the decoder refuses a
// duplicate mount path, device or interface. Every field is a literal: the
// pass-through test reads the same numbers back from Sample.
const memStepBlock = `      mem:
        used_percent: 40
        used_bytes: 1000
        available_bytes: 3000
        total_bytes: 4000
        cached_bytes: 500
        swap_used_percent: 0
`

// cpuStepBlock renders the cpu family with usage_user set to cpuUser and
// usage_idle set so the control plane's derived usage_total (100 - usage_idle,
// plan 0.4.6) equals cpuUser.
func cpuStepBlock(cpuUser float64) string {
	return fmt.Sprintf(`      cpu:
        usage_user: %s
        usage_system: 5
        usage_idle: %s
        usage_iowait: 0
        usage_steal: 0
`, floatLiteral(cpuUser), floatLiteral(100-cpuUser))
}

const (
	diskEntryRoot = `        - device: /dev/vda1
          path: /
          fstype: ext4
          used_percent: 50
          used_bytes: 100
          free_bytes: 100
          total_bytes: 200
          inodes_free: 10
`
	diskEntryVar = `        - device: /dev/vda3
          path: /var
          fstype: ext4
          used_percent: 40
          used_bytes: 100
          free_bytes: 100
          total_bytes: 200
          inodes_free: 11
`
	diskEntryBoot = `        - device: /dev/vda2
          path: /boot
          fstype: ext4
          used_percent: 20
          used_bytes: 100
          free_bytes: 100
          total_bytes: 200
          inodes_free: 12
`
	diskEntryRun = `        - device: tmpfs
          path: /run
          fstype: tmpfs
          used_percent: 5
          used_bytes: 100
          free_bytes: 100
          total_bytes: 200
          inodes_free: 13
`
	diskEntryExtra = `        - device: /dev/vdb1
          path: /srv
          fstype: ext4
          used_percent: 10
          used_bytes: 100
          free_bytes: 100
          total_bytes: 200
          inodes_free: 14
`
)

// The three interfaces of a valid step. lo's two rates are equal, which is why
// they still need two pointers of their own: the pass-through test pins that.
const (
	netEntryEth0 = `        - interface: eth0
          recv_bps: 10.5
          sent_bps: 5.5
          recv_errors: 0
          sent_errors: 0
`
	netEntryLo = `        - interface: lo
          recv_bps: 1.5
          sent_bps: 1.5
          recv_errors: 1
          sent_errors: 1
`
	netEntryDocker0 = `        - interface: docker0
          recv_bps: 3.25
          sent_bps: 2.75
          recv_errors: 2
          sent_errors: 3
`
	netEntryEns5 = `        - interface: ens5
          recv_bps: 7.5
          sent_bps: 6.5
          recv_errors: 0
          sent_errors: 0
`
	netEntryEns6 = `        - interface: ens6
          recv_bps: 8.5
          sent_bps: 7.5
          recv_errors: 0
          sent_errors: 0
`
)

// diskBlock and netBlock render a family from the entries they are given, so a
// case can carry three or five filesystems or reuse one identity.
func diskBlock(entries ...string) string {
	return "      disk:\n" + strings.Join(entries, "")
}

func netBlock(entries ...string) string {
	return "      net:\n" + strings.Join(entries, "")
}

func defaultDiskBlock() string {
	return diskBlock(diskEntryRoot, diskEntryVar, diskEntryBoot, diskEntryRun)
}

func defaultNetBlock() string {
	return netBlock(netEntryEth0, netEntryLo, netEntryDocker0)
}

// stepFromBlocks renders a step from the metric blocks it is given, so a
// rejection case can leave a family out altogether.
func stepFromBlocks(blocks ...string) string {
	return "  - metrics:\n" + strings.Join(blocks, "")
}

// validStep renders one complete, valid step: all four metric families, the
// fixed four filesystems and three interfaces, and an optional remove_processes
// list naming the processes the step withholds from the host's process table.
func validStep(cpuUser float64, remove ...string) string {
	step := stepFromBlocks(
		cpuStepBlock(cpuUser),
		memStepBlock,
		defaultDiskBlock(),
		defaultNetBlock(),
	)
	if len(remove) > 0 {
		step += "    remove_processes:\n"
		for _, name := range remove {
			step += "      - " + name + "\n"
		}
	}
	return step
}

// floatLiteral writes a value as the plainest YAML scalar: an integer whenever
// the value is integral.
func floatLiteral(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}

// writeScenario writes body to scenario.yaml inside a fresh temp directory and
// returns the path. Every scenario in this file lands under t.TempDir(), so no
// test writes outside its own directory and none reads the real fixtures.
func writeScenario(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "scenario.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write scenario: %v", err)
	}
	return path
}

// replaceOnce returns body with the first occurrence of old replaced by new, so
// a rejection case differs from a valid document in exactly one place. A
// missing anchor fails the test: it means the case would otherwise pass for the
// wrong reason.
func replaceOnce(t *testing.T, body, old, new string) string {
	t.Helper()
	i := strings.Index(body, old)
	if i < 0 {
		t.Fatalf("replaceOnce: %q is not in the document", old)
	}
	return body[:i] + new + body[i+len(old):]
}

// sampleJSON serialises a sample the way a report serialises its metrics, so
// two samples are compared byte for byte instead of field by field.
func sampleJSON(t *testing.T, m collector.Metrics) []byte {
	t.Helper()
	out, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal sample: %v", err)
	}
	return out
}

// loadScenario writes body to a temp file and decodes it with a fixed clock and
// the file's own seed, failing the test when it does not load.
func loadScenario(t *testing.T, body string) *Source {
	t.Helper()
	src, err := New(writeScenario(t, body), 0, fixedClock(startInstant(t)))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return src
}

// TestTwoDecodesProduceByteIdenticalSamples pins plan 0.10.1's determinism
// claim: the same document decoded twice and sampled at the same instants
// marshals to identical bytes. Source has no clock-driven Next, so Sample(at)
// is the only playback path and has to be a pure function of at.
func TestTwoDecodesProduceByteIdenticalSamples(t *testing.T) {
	path := writeScenario(t, scenarioYAML(
		validStep(10), validStep(20), validStep(30), validStep(40), validStep(50),
	))
	start := startInstant(t)
	clock := fixedClock(start)

	first, err := New(path, 0, clock)
	if err != nil {
		t.Fatalf("first decode: %v", err)
	}
	second, err := New(path, 0, clock)
	if err != nil {
		t.Fatalf("second decode: %v", err)
	}

	for k := 0; k < 5; k++ {
		at := instantAt(start, k)
		a := sampleJSON(t, first.Sample(at))
		if b := sampleJSON(t, second.Sample(at)); !bytes.Equal(a, b) {
			t.Errorf("step %d: two decodes differ:\n got %s\nwant %s", k, b, a)
		}
		if again := sampleJSON(t, first.Sample(at)); !bytes.Equal(again, a) {
			t.Errorf("step %d: one Source sampled twice differs:\n got %s\nwant %s", k, again, a)
		}
	}

	// The clock New accepts is the caller's injection point and is never read,
	// so a clock far from the start instant plays the same bytes at at.
	far, err := New(path, 0, fixedClock(start.Add(72*time.Hour)))
	if err != nil {
		t.Fatalf("decode with a far clock: %v", err)
	}
	at := instantAt(start, 2)
	a := sampleJSON(t, first.Sample(at))
	if b := sampleJSON(t, far.Sample(at)); !bytes.Equal(a, b) {
		t.Errorf("the clock argument changed playback:\n got %s\nwant %s", b, a)
	}
}

// TestHoldClampsToTheLastStep covers repeat: hold, the default: once the last
// step is reached every later instant replays it, and its values are the last
// step's own.
func TestHoldClampsToTheLastStep(t *testing.T) {
	src := loadScenario(t, scenarioYAML(validStep(10), validStep(20), validStep(95)))
	start := startInstant(t)

	cases := []struct {
		step int
		want int
	}{
		{step: 0, want: 0},
		{step: 1, want: 1},
		{step: 2, want: 2},
		{step: 3, want: 2},
		{step: 50, want: 2},
	}
	for _, tc := range cases {
		if got := src.StepIndex(instantAt(start, tc.step)); got != tc.want {
			t.Errorf("StepIndex(at(%d)) = %d, want %d", tc.step, got, tc.want)
		}
	}

	held := src.Sample(instantAt(start, 3))
	last := src.Sample(instantAt(start, 2))
	if got, want := sampleJSON(t, held), sampleJSON(t, last); !bytes.Equal(got, want) {
		t.Errorf("the held step differs from the last step:\n got %s\nwant %s", got, want)
	}
}

// TestLoopWrapsTheStepIndex covers repeat: loop: the index wraps at the end of
// the step list and replays the same values a full cycle later.
func TestLoopWrapsTheStepIndex(t *testing.T) {
	src := loadScenario(t, scenarioYAMLRepeat(repeatLoop,
		validStep(10), validStep(20), validStep(95),
	))
	start := startInstant(t)

	cases := []struct {
		name string
		step int
		want int
	}{
		{name: "first step", step: 0, want: 0},
		{name: "second step", step: 1, want: 1},
		{name: "last step of the first cycle", step: 2, want: 2},
		{name: "step 0 of the next cycle", step: 3, want: 0},
		{name: "one full cycle after step 0", step: 6, want: 0},
		{name: "one full cycle after step 1", step: 7, want: 1},
		{name: "one full cycle after the last step", step: 8, want: 2},
	}
	for _, tc := range cases {
		if got := src.StepIndex(instantAt(start, tc.step)); got != tc.want {
			t.Errorf("%s: StepIndex(at(%d)) = %d, want %d", tc.name, tc.step, got, tc.want)
		}
	}

	wrapped := src.Sample(instantAt(start, 3))
	first := src.Sample(instantAt(start, 0))
	if got, want := sampleJSON(t, wrapped), sampleJSON(t, first); !bytes.Equal(got, want) {
		t.Errorf("the wrapped step does not replay step 0:\n got %s\nwant %s", got, want)
	}
}

// TestPreStartInstantPlaysStepZero pins the documented boundary: an instant at
// or before start_at selects step 0, and it replays step 0's values.
func TestPreStartInstantPlaysStepZero(t *testing.T) {
	src := loadScenario(t, scenarioYAML(validStep(10), validStep(20)))
	start := startInstant(t)

	before := start.Add(-stepSeconds * time.Second)
	midStep := start.Add(15 * time.Second)
	for _, at := range []time.Time{before, start.Add(-72 * time.Hour), start, midStep} {
		if got := src.StepIndex(at); got != 0 {
			t.Errorf("StepIndex(%s) = %d, want 0", at.Format(time.RFC3339), got)
		}
	}

	early := src.Sample(before)
	atStart := src.Sample(start)
	if got, want := sampleJSON(t, early), sampleJSON(t, atStart); !bytes.Equal(got, want) {
		t.Errorf("a pre-start instant does not replay step 0:\n got %s\nwant %s", got, want)
	}
}

// TestCpuSpikeYieldsExactlyThreeSamplesAboveNinety is plan 0.10.2 row 4's
// acceptance property: a cpu-spike shaped scenario yields exactly three reports
// whose derived usage_total exceeds the 90 % threshold, then recovers.
func TestCpuSpikeYieldsExactlyThreeSamplesAboveNinety(t *testing.T) {
	cpus := []float64{40, 40, 95, 96, 97, 41, 40}
	steps := make([]string, 0, len(cpus))
	for _, v := range cpus {
		steps = append(steps, validStep(v))
	}
	src := loadScenario(t, scenarioYAML(steps...))
	start := startInstant(t)

	var breaching []int
	for k, want := range cpus {
		metrics := src.Sample(instantAt(start, k))
		// The backend derives usage_total as 100 - usage_idle (plan 0.4.6), so
		// this is the number the CPU rule compares with 90.
		total := 100 - metrics.Cpu.UsageIdle
		if math.Abs(total-want) > 1e-9 {
			t.Errorf("step %d: 100 - usage_idle = %v, want %v", k, total, want)
		}
		if total > 90 {
			breaching = append(breaching, k)
		}
	}
	t.Logf("cpu-spike: %d of %d steps above 90%%: steps %v", len(breaching), len(cpus), breaching)
	if len(breaching) != 3 {
		t.Errorf("%d steps exceed 90%%, want exactly 3", len(breaching))
	}
	if !slices.Equal(breaching, []int{2, 3, 4}) {
		t.Errorf("breaching steps = %v, want [2 3 4]", breaching)
	}
}

// TestProcessCrashWithholdsTheNamedProcesses pins the process-crash semantics.
// The source publishes the crash as the list of process names a step withholds;
// the agent removes those names from the real process table while assembling a
// report, so the contract this package owns is the name list itself — which
// names, in file order, and whether an unknown name is carried through without
// error.
func TestProcessCrashWithholdsTheNamedProcesses(t *testing.T) {
	src := loadScenario(t, scenarioYAML(
		validStep(40),
		validStep(40, "redis-server"),
		validStep(40, "redis-server", "not-a-running-process"),
	))
	start := startInstant(t)

	cases := []struct {
		name string
		step int
		want []string
	}{
		{
			name: "a step without remove_processes withholds nothing",
			step: 0,
			want: []string{},
		},
		{
			name: "the watched process is withheld",
			step: 1,
			want: []string{"redis-server"},
		},
		{
			name: "an unknown name is carried through unchanged",
			step: 2,
			want: []string{"redis-server", "not-a-running-process"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := src.RemoveProcesses(instantAt(start, tc.step))
			if got == nil {
				t.Fatal("RemoveProcesses returned nil; the report needs a name list")
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("RemoveProcesses(at(%d)) = %v, want %v", tc.step, got, tc.want)
			}
		})
	}

	// Naming an unknown process changes neither the step's metrics nor another
	// step's withheld list: the list is data the agent filters with, not a
	// condition on playback.
	withUnknown := src.Sample(instantAt(start, 2))
	known := src.Sample(instantAt(start, 1))
	if got, want := sampleJSON(t, withUnknown), sampleJSON(t, known); !bytes.Equal(got, want) {
		t.Errorf("an unknown remove_processes name changed the step's metrics:\n got %s\nwant %s", got, want)
	}
	if got := src.RemoveProcesses(instantAt(start, 0)); len(got) != 0 {
		t.Errorf("step 0 withholds %v, want nothing", got)
	}
}

// TestSampleAndRemoveProcessesHandOutFreshCopies proves a caller cannot corrupt
// playback: the source allocates the slices and rate pointers it hands out, and
// the withheld-name list is a copy.
func TestSampleAndRemoveProcessesHandOutFreshCopies(t *testing.T) {
	src := loadScenario(t, scenarioYAML(validStep(40, "redis-server"), validStep(60)))
	start := startInstant(t)
	at := instantAt(start, 0)

	original := sampleJSON(t, src.Sample(at))

	sample := src.Sample(at)
	sample.Cpu.UsageUser = -1
	sample.Mem.UsedPercent = -1
	sample.Disk[0].Path = "mutated"
	*sample.Net[0].RecvBPS = -1
	*sample.Net[0].SentBPS = -1
	sample.Net = append(sample.Net, collector.Net{Interface: "extra"})

	if got := sampleJSON(t, src.Sample(at)); !bytes.Equal(got, original) {
		t.Errorf("a mutated sample changed later playback:\n got %s\nwant %s", got, original)
	}

	removed := src.RemoveProcesses(at)
	removed[0] = "mutated"
	removed = append(removed, "another")
	if got := src.RemoveProcesses(at); !slices.Equal(got, []string{"redis-server"}) {
		t.Errorf("RemoveProcesses returned a shared slice: %v", got)
	}

	// Two samples of one instant share neither a disk slice nor a rate pointer.
	a, b := src.Sample(at), src.Sample(at)
	if &a.Disk[0] == &b.Disk[0] {
		t.Error("two samples share a disk slice")
	}
	if a.Net[0].RecvBPS == b.Net[0].RecvBPS || a.Net[0].SentBPS == b.Net[0].SentBPS {
		t.Error("two samples share a rate pointer")
	}
}

// TestJitterFollowsTheResolvedSeed covers both halves of the seed contract. With
// jitter_percent above zero the resolved seed — the override when it is
// non-zero, otherwise the file's own — moves the values; without it every seed
// replays the file's literals, which is the property that keeps a fixture's
// exact thresholds intact.
func TestJitterFollowsTheResolvedSeed(t *testing.T) {
	steps := []string{validStep(40), validStep(60), validStep(30)}
	path := writeScenario(t, scenarioYAMLJittered("2", steps...))
	plainPath := writeScenario(t, scenarioYAML(steps...))
	start := startInstant(t)
	clock := fixedClock(start)

	load := func(p string, seed int64) *Source {
		t.Helper()
		src, err := New(p, seed, clock)
		if err != nil {
			t.Fatalf("New(%s, seed %d): %v", filepath.Base(p), seed, err)
		}
		return src
	}

	seedOneA := load(path, 1)
	seedOneB := load(path, 1)
	seedTwo := load(path, 2)
	fileSeed := load(path, documentSeed)
	fileSeedDefault := load(path, 0)
	plainOne := load(plainPath, 1)
	plainTwo := load(plainPath, 2)

	for k := range steps {
		at := instantAt(start, k)
		a := sampleJSON(t, seedOneA.Sample(at))
		if b := sampleJSON(t, seedOneB.Sample(at)); !bytes.Equal(a, b) {
			t.Errorf("step %d: one seed gave two replays:\n got %s\nwant %s", k, b, a)
		}
		if b := sampleJSON(t, seedTwo.Sample(at)); bytes.Equal(a, b) {
			t.Errorf("step %d: seeds 1 and 2 gave the same replay %s", k, a)
		}
		fromDefault := sampleJSON(t, fileSeedDefault.Sample(at))
		if b := sampleJSON(t, fileSeed.Sample(at)); !bytes.Equal(fromDefault, b) {
			t.Errorf("step %d: seed 0 did not resolve to the file's own seed:\n got %s\nwant %s", k, fromDefault, b)
		}
		b := sampleJSON(t, plainOne.Sample(at))
		if c := sampleJSON(t, plainTwo.Sample(at)); !bytes.Equal(b, c) {
			t.Errorf("step %d: two seeds differed without jitter_percent:\n got %s\nwant %s", k, c, b)
		}
	}

	// Jitter moved something: the jittered replay differs from the literals,
	// every jittered value stays inside its metric's range and within the
	// scenario's own 2 % of the literal, and counts stay exactly as written.
	lit := plainOne.Sample(instantAt(start, 0))
	jit := seedOneA.Sample(instantAt(start, 0))
	if bytes.Equal(sampleJSON(t, lit), sampleJSON(t, jit)) {
		t.Error("jitter_percent 2 moved no value at all")
	}
	assertJitteredPercent(t, "cpu.usage_user", jit.Cpu.UsageUser, lit.Cpu.UsageUser, 2)
	assertJitteredPercent(t, "cpu.usage_system", jit.Cpu.UsageSystem, lit.Cpu.UsageSystem, 2)
	assertJitteredPercent(t, "cpu.usage_idle", jit.Cpu.UsageIdle, lit.Cpu.UsageIdle, 2)
	assertJitteredPercent(t, "cpu.usage_iowait", jit.Cpu.UsageIowait, lit.Cpu.UsageIowait, 2)
	assertJitteredPercent(t, "cpu.usage_steal", jit.Cpu.UsageSteal, lit.Cpu.UsageSteal, 2)
	assertJitteredPercent(t, "mem.used_percent", jit.Mem.UsedPercent, lit.Mem.UsedPercent, 2)
	assertJitteredPercent(t, "mem.swap_used_percent", jit.Mem.SwapUsedPercent, lit.Mem.SwapUsedPercent, 2)
	for i := range jit.Disk {
		assertJitteredPercent(t, fmt.Sprintf("disk[%d].used_percent", i),
			jit.Disk[i].UsedPercent, lit.Disk[i].UsedPercent, 2)
		if jit.Disk[i].UsedBytes != lit.Disk[i].UsedBytes ||
			jit.Disk[i].FreeBytes != lit.Disk[i].FreeBytes ||
			jit.Disk[i].TotalBytes != lit.Disk[i].TotalBytes ||
			jit.Disk[i].InodesFree != lit.Disk[i].InodesFree {
			t.Errorf("disk[%d] byte or inode counts moved: %+v against %+v", i, jit.Disk[i], lit.Disk[i])
		}
	}
	for i := range jit.Net {
		assertJitteredRate(t, fmt.Sprintf("net[%d].recv_bps", i), *jit.Net[i].RecvBPS, *lit.Net[i].RecvBPS, 2)
		assertJitteredRate(t, fmt.Sprintf("net[%d].sent_bps", i), *jit.Net[i].SentBPS, *lit.Net[i].SentBPS, 2)
		if jit.Net[i].RecvErrors != lit.Net[i].RecvErrors || jit.Net[i].SentErrors != lit.Net[i].SentErrors {
			t.Errorf("net[%d] error counters moved: %+v against %+v", i, jit.Net[i], lit.Net[i])
		}
	}
}

// assertJitteredPercent checks a jittered percentage is inside 0..100 and no
// further from its literal than percent allows.
func assertJitteredPercent(t *testing.T, name string, got, literal, percent float64) {
	t.Helper()
	if got < 0 || got > 100 {
		t.Errorf("%s = %v, outside 0..100", name, got)
	}
	assertWithinJitter(t, name, got, literal, percent)
}

// assertJitteredRate checks a jittered rate is non-negative and no further from
// its literal than percent allows.
func assertJitteredRate(t *testing.T, name string, got, literal, percent float64) {
	t.Helper()
	if got < 0 {
		t.Errorf("%s = %v, must not be negative", name, got)
	}
	assertWithinJitter(t, name, got, literal, percent)
}

func assertWithinJitter(t *testing.T, name string, got, literal, percent float64) {
	t.Helper()
	if math.Abs(got-literal) > math.Abs(literal)*percent/100+1e-9 {
		t.Errorf("%s = %v, more than %g%% from the literal %v", name, got, percent, literal)
	}
}

// TestSampleReplaysStepLiteralsExactly proves the decode neither reorders,
// deduplicates nor recomputes a value: every field of every family equals the
// literal the step declares, and each interface's two rates are distinct
// non-nil pointers holding that interface's own values.
func TestSampleReplaysStepLiteralsExactly(t *testing.T) {
	src := loadScenario(t, scenarioYAML(validStep(40)))
	m := src.Sample(startInstant(t))

	wantCPU := collector.CPU{
		UsageUser:   40,
		UsageSystem: 5,
		UsageIdle:   60,
		UsageIowait: 0,
		UsageSteal:  0,
	}
	if m.Cpu != wantCPU {
		t.Errorf("cpu = %+v, want %+v", m.Cpu, wantCPU)
	}

	wantMem := collector.Mem{
		UsedPercent:     40,
		UsedBytes:       1000,
		AvailableBytes:  3000,
		TotalBytes:      4000,
		CachedBytes:     500,
		SwapUsedPercent: 0,
	}
	if m.Mem != wantMem {
		t.Errorf("mem = %+v, want %+v", m.Mem, wantMem)
	}

	wantDisk := []collector.Disk{
		{Device: "/dev/vda1", Path: "/", Fstype: "ext4", UsedPercent: 50, UsedBytes: 100, FreeBytes: 100, TotalBytes: 200, InodesFree: 10},
		{Device: "/dev/vda3", Path: "/var", Fstype: "ext4", UsedPercent: 40, UsedBytes: 100, FreeBytes: 100, TotalBytes: 200, InodesFree: 11},
		{Device: "/dev/vda2", Path: "/boot", Fstype: "ext4", UsedPercent: 20, UsedBytes: 100, FreeBytes: 100, TotalBytes: 200, InodesFree: 12},
		{Device: "tmpfs", Path: "/run", Fstype: "tmpfs", UsedPercent: 5, UsedBytes: 100, FreeBytes: 100, TotalBytes: 200, InodesFree: 13},
	}
	if len(m.Disk) != len(wantDisk) {
		t.Fatalf("len(disk) = %d, want %d", len(m.Disk), len(wantDisk))
	}
	for i, want := range wantDisk {
		got := m.Disk[i]
		if got.Device != want.Device || got.Path != want.Path || got.Fstype != want.Fstype ||
			got.UsedBytes != want.UsedBytes || got.FreeBytes != want.FreeBytes ||
			got.TotalBytes != want.TotalBytes || got.InodesFree != want.InodesFree {
			t.Errorf("disk[%d] = %+v, want %+v", i, got, want)
		}
		if math.Abs(got.UsedPercent-want.UsedPercent) > 1e-9 {
			t.Errorf("disk[%d].used_percent = %v, want %v", i, got.UsedPercent, want.UsedPercent)
		}
	}

	wantNet := []struct {
		iface      string
		recv, sent float64
		recvErrors uint64
		sentErrors uint64
	}{
		{iface: "eth0", recv: 10.5, sent: 5.5, recvErrors: 0, sentErrors: 0},
		{iface: "lo", recv: 1.5, sent: 1.5, recvErrors: 1, sentErrors: 1},
		{iface: "docker0", recv: 3.25, sent: 2.75, recvErrors: 2, sentErrors: 3},
	}
	if len(m.Net) != len(wantNet) {
		t.Fatalf("len(net) = %d, want %d", len(m.Net), len(wantNet))
	}
	seen := make(map[*float64]string, len(wantNet)*2)
	for i, want := range wantNet {
		got := m.Net[i]
		if got.Interface != want.iface || got.RecvErrors != want.recvErrors || got.SentErrors != want.sentErrors {
			t.Errorf("net[%d] = %+v, want interface %q with errors %d/%d",
				i, got, want.iface, want.recvErrors, want.sentErrors)
		}
		if got.RecvBPS == nil || got.SentBPS == nil {
			t.Fatalf("net[%d] (%s) is missing a rate: recv=%v sent=%v", i, want.iface, got.RecvBPS, got.SentBPS)
		}
		if math.Abs(*got.RecvBPS-want.recv) > 1e-9 {
			t.Errorf("net[%d].recv_bps = %v, want %v", i, *got.RecvBPS, want.recv)
		}
		if math.Abs(*got.SentBPS-want.sent) > 1e-9 {
			t.Errorf("net[%d].sent_bps = %v, want %v", i, *got.SentBPS, want.sent)
		}
		// Every rate is its own allocation: a loop that reused one variable
		// would give all three interfaces one entry's reading.
		for _, rate := range []struct {
			field string
			ptr   *float64
		}{{field: "recv_bps", ptr: got.RecvBPS}, {field: "sent_bps", ptr: got.SentBPS}} {
			if owner, taken := seen[rate.ptr]; taken {
				t.Errorf("net[%d].%s shares its pointer with %s", i, rate.field, owner)
			}
			seen[rate.ptr] = fmt.Sprintf("net[%d].%s", i, rate.field)
		}
	}
}

// TestInvalidScenariosAreRejected is the decoder's rejection table. Every case
// differs from a valid document in exactly one place, so a case cannot pass for
// the wrong reason; the error must wrap ErrInvalidScenario, name the file, say
// what was wrong, and name the step whenever the fault is inside a step.
func TestInvalidScenariosAreRejected(t *testing.T) {
	validDoc := scenarioYAML(validStep(40))
	header := headerLines("det", stepSeconds, scenarioStartYAML, repeatHold)
	stepWith := func(old, new string) string { return replaceOnce(t, validDoc, old, new) }

	cases := []struct {
		name     string
		body     string
		wantErr  string
		wantStep bool
	}{
		{
			name:    "unknown key at the top level",
			body:    replaceOnce(t, validDoc, "schema_version: 1", "schema_verison: 1"),
			wantErr: "schema_verison",
		},
		{
			name:    "unknown key in a step",
			body:    validDoc + "    not_a_step_key: 1\n",
			wantErr: "not_a_step_key",
		},
		{
			name:    "unknown key in metrics.cpu",
			body:    stepWith("        usage_steal: 0", "        usage_steal: 0\n        usage_total: 15"),
			wantErr: "usage_total",
		},
		{
			name:    "trailing second document",
			body:    validDoc + "---\nschema_version: 1\n",
			wantErr: "second document follows it",
		},
		{
			name:    "empty file",
			body:    "",
			wantErr: "no YAML document",
		},
		{
			name:    "comments only",
			body:    "# nothing but a comment\n",
			wantErr: "no YAML document",
		},
		{
			name:    "schema_version absent",
			body:    replaceOnce(t, validDoc, "schema_version: 1\n", ""),
			wantErr: "schema_version must be 1, got 0",
		},
		{
			name:    "schema_version 2",
			body:    replaceOnce(t, validDoc, "schema_version: 1", "schema_version: 2"),
			wantErr: "schema_version must be 1, got 2",
		},
		{
			name:    "empty name",
			body:    scenarioDoc(headerLines("", stepSeconds, scenarioStartYAML, repeatHold), validStep(40)),
			wantErr: "name is required",
		},
		{
			name:    "interval below the floor",
			body:    scenarioDoc(headerLines("det", 4, scenarioStartYAML, repeatHold), validStep(40)),
			wantErr: "interval_seconds must be between 5 and 300, got 4",
		},
		{
			name:    "interval above the ceiling",
			body:    scenarioDoc(headerLines("det", 301, scenarioStartYAML, repeatHold), validStep(40)),
			wantErr: "interval_seconds must be between 5 and 300, got 301",
		},
		{
			name:    "interval absent",
			body:    replaceOnce(t, validDoc, "interval_seconds: 30\n", ""),
			wantErr: "interval_seconds must be between 5 and 300, got 0",
		},
		{
			name:    "start_at absent",
			body:    replaceOnce(t, validDoc, "start_at: "+scenarioStartYAML+"\n", ""),
			wantErr: "start_at must be an RFC 3339 string",
		},
		{
			name:    "start_at is not RFC 3339",
			body:    replaceOnce(t, validDoc, scenarioStartYAML, `"yesterday"`),
			wantErr: "start_at must be an RFC 3339 string",
		},
		{
			name:    "repeat is neither hold nor loop",
			body:    replaceOnce(t, validDoc, "repeat: "+repeatHold, "repeat: sometimes"),
			wantErr: `repeat must be "hold" or "loop"`,
		},
		{
			name:    "steps is an empty list",
			body:    header + "steps: []\n",
			wantErr: "steps must hold at least one step",
		},
		{
			name:    "steps absent",
			body:    header,
			wantErr: "steps must hold at least one step",
		},
		{
			name:     "metrics block absent",
			body:     scenarioYAML("  - remove_processes:\n      - redis-server\n"),
			wantErr:  "metrics block is required",
			wantStep: true,
		},
		{
			name:     "cpu block absent",
			body:     scenarioYAML(stepFromBlocks(memStepBlock, defaultDiskBlock(), defaultNetBlock())),
			wantErr:  "metrics.cpu is required",
			wantStep: true,
		},
		{
			name:     "mem block absent",
			body:     scenarioYAML(stepFromBlocks(cpuStepBlock(40), defaultDiskBlock(), defaultNetBlock())),
			wantErr:  "metrics.mem is required",
			wantStep: true,
		},
		{
			name:     "disk block absent",
			body:     scenarioYAML(stepFromBlocks(cpuStepBlock(40), memStepBlock, defaultNetBlock())),
			wantErr:  "metrics.disk is required",
			wantStep: true,
		},
		{
			name:     "net block absent",
			body:     scenarioYAML(stepFromBlocks(cpuStepBlock(40), memStepBlock, defaultDiskBlock())),
			wantErr:  "metrics.net is required",
			wantStep: true,
		},
		{
			name: "three filesystems",
			body: scenarioYAML(stepFromBlocks(
				cpuStepBlock(40), memStepBlock,
				diskBlock(diskEntryRoot, diskEntryVar, diskEntryBoot),
				defaultNetBlock(),
			)),
			wantErr:  "metrics.disk must hold exactly 4 filesystems",
			wantStep: true,
		},
		{
			name: "five filesystems",
			body: scenarioYAML(stepFromBlocks(
				cpuStepBlock(40), memStepBlock,
				diskBlock(diskEntryRoot, diskEntryVar, diskEntryBoot, diskEntryRun, diskEntryExtra),
				defaultNetBlock(),
			)),
			wantErr:  "metrics.disk must hold exactly 4 filesystems",
			wantStep: true,
		},
		{
			name: "two interfaces",
			body: scenarioYAML(stepFromBlocks(
				cpuStepBlock(40), memStepBlock, defaultDiskBlock(),
				netBlock(netEntryEth0, netEntryLo),
			)),
			wantErr:  "metrics.net must hold exactly 3 interfaces",
			wantStep: true,
		},
		{
			name: "five interfaces",
			body: scenarioYAML(stepFromBlocks(
				cpuStepBlock(40), memStepBlock, defaultDiskBlock(),
				netBlock(netEntryEth0, netEntryLo, netEntryDocker0, netEntryEns5, netEntryEns6),
			)),
			wantErr:  "metrics.net must hold exactly 3 interfaces",
			wantStep: true,
		},
		{
			name:     "usage_user above 100",
			body:     stepWith("        usage_user: 40", "        usage_user: 101"),
			wantErr:  "metrics.cpu.usage_user must be a percentage within 0..100",
			wantStep: true,
		},
		{
			name:     "mem used_percent negative",
			body:     stepWith("      mem:\n        used_percent: 40", "      mem:\n        used_percent: -1"),
			wantErr:  "metrics.mem.used_percent must be a percentage within 0..100",
			wantStep: true,
		},
		{
			name:     "mem total_bytes negative",
			body:     stepWith("        total_bytes: 4000", "        total_bytes: -1"),
			wantErr:  "metrics.mem.total_bytes must not be negative",
			wantStep: true,
		},
		{
			name:     "mem total_bytes zero",
			body:     stepWith("        total_bytes: 4000", "        total_bytes: 0"),
			wantErr:  "metrics.mem.total_bytes must be positive",
			wantStep: true,
		},
		{
			name:     "net recv_errors negative",
			body:     stepWith("          recv_errors: 0", "          recv_errors: -1"),
			wantErr:  "metrics.net[0] error counters must not be negative",
			wantStep: true,
		},
		{
			name:     "mem used_percent NaN",
			body:     stepWith("      mem:\n        used_percent: 40", "      mem:\n        used_percent: .nan"),
			wantErr:  "metrics.mem.used_percent must be a percentage within 0..100",
			wantStep: true,
		},
		{
			name:     "net recv_bps infinity",
			body:     stepWith("          recv_bps: 10.5", "          recv_bps: .inf"),
			wantErr:  "metrics.net[0] rates must not be negative",
			wantStep: true,
		},
		{
			name:     "net recv_bps negative",
			body:     stepWith("          recv_bps: 10.5", "          recv_bps: -0.5"),
			wantErr:  "metrics.net[0] rates must not be negative",
			wantStep: true,
		},
		{
			name: "two filesystems on one path",
			body: scenarioYAML(stepFromBlocks(
				cpuStepBlock(40), memStepBlock,
				diskBlock(diskEntryRoot, replaceOnce(t, diskEntryVar, "path: /var", "path: /"), diskEntryBoot, diskEntryRun),
				defaultNetBlock(),
			)),
			wantErr:  `metrics.disk[1].path "/" repeats an earlier entry`,
			wantStep: true,
		},
		{
			name: "two interfaces on one name",
			body: scenarioYAML(stepFromBlocks(
				cpuStepBlock(40), memStepBlock, defaultDiskBlock(),
				netBlock(netEntryEth0, netEntryLo, replaceOnce(t, netEntryDocker0, "interface: docker0", "interface: eth0")),
			)),
			wantErr:  `metrics.net[2].interface "eth0" repeats an earlier entry`,
			wantStep: true,
		},
		{
			name:     "blank mount path",
			body:     stepWith("path: /boot", "path: ''"),
			wantErr:  "metrics.disk[2].path is required",
			wantStep: true,
		},
		{
			name:     "blank interface name",
			body:     stepWith("interface: lo", "interface: ''"),
			wantErr:  "metrics.net[1].interface is required",
			wantStep: true,
		},
		{
			name:     "blank process name",
			body:     scenarioYAML(validStep(40, "''")),
			wantErr:  "remove_processes[0] must name a process",
			wantStep: true,
		},
		{
			name:    "jitter_percent above the ceiling",
			body:    scenarioYAMLJittered("6", validStep(40)),
			wantErr: "jitter_percent must be within 0..5, got 6",
		},
		{
			name:    "jitter_percent negative",
			body:    scenarioYAMLJittered("-1", validStep(40)),
			wantErr: "jitter_percent must be within 0..5, got -1",
		},
		{
			name:    "jitter_percent NaN",
			body:    scenarioYAMLJittered(".nan", validStep(40)),
			wantErr: "jitter_percent must be within 0..5",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeScenario(t, tc.body)
			_, err := New(path, 0, fixedClock(startInstant(t)))
			if err == nil {
				t.Fatal("New succeeded, want an error")
			}
			if !errors.Is(err, ErrInvalidScenario) {
				t.Errorf("error %v does not wrap ErrInvalidScenario", err)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error %q does not mention %q", err.Error(), tc.wantErr)
			}
			if !strings.Contains(err.Error(), path) {
				t.Errorf("error %q does not name the file %s", err.Error(), path)
			}
			if tc.wantStep && !strings.Contains(err.Error(), "step 0") {
				t.Errorf("error %q does not name the step index", err.Error())
			}
		})
	}
}

// TestAccessorsDescribeTheLoadedScenario covers the accessors the agent's
// playback loop reads: the name and cadence, the step count, the timeline
// origin, and the seed resolution — zero means the file's own seed and a
// non-zero value replaces it.
func TestAccessorsDescribeTheLoadedScenario(t *testing.T) {
	path := writeScenario(t, scenarioYAML(validStep(40), validStep(50)))
	start := startInstant(t)
	clock := fixedClock(start)

	src, err := New(path, 0, clock)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if got := src.Name(); got != "det" {
		t.Errorf("Name() = %q, want %q", got, "det")
	}
	if got, want := src.Interval(), stepSeconds*time.Second; got != want {
		t.Errorf("Interval() = %s, want %s", got, want)
	}
	if got := src.IntervalSeconds(); got != stepSeconds {
		t.Errorf("IntervalSeconds() = %d, want %d", got, stepSeconds)
	}
	if got := src.Steps(); got != 2 {
		t.Errorf("Steps() = %d, want 2", got)
	}
	if !src.StartAt().Equal(start) {
		t.Errorf("StartAt() = %s, want %s", src.StartAt().Format(time.RFC3339), start.Format(time.RFC3339))
	}
	if got := src.Seed(); got != documentSeed {
		t.Errorf("Seed() = %d, want the file's own %d", got, documentSeed)
	}

	overridden, err := New(path, 99, clock)
	if err != nil {
		t.Fatalf("New with a seed override: %v", err)
	}
	if got := overridden.Seed(); got != 99 {
		t.Errorf("Seed() = %d, want the override 99", got)
	}
}

// TestIntervalBoundsAreAcceptedAtTheirEdges pins the 5 s to 5 min range from
// both sides: the edges load, and the rejected neighbours are covered by the
// rejection table.
func TestIntervalBoundsAreAcceptedAtTheirEdges(t *testing.T) {
	start := startInstant(t)
	for _, interval := range []int{5, 30, 300} {
		t.Run(fmt.Sprintf("%ds", interval), func(t *testing.T) {
			body := scenarioDoc(headerLines("det", interval, scenarioStartYAML, repeatHold),
				validStep(40)+validStep(50))
			src, err := New(writeScenario(t, body), 0, fixedClock(start))
			if err != nil {
				t.Fatalf("interval_seconds %d rejected: %v", interval, err)
			}
			if got, want := src.Interval(), time.Duration(interval)*time.Second; got != want {
				t.Errorf("Interval() = %s, want %s", got, want)
			}
			// One interval in selects step 1 whatever the cadence is.
			if got := src.StepIndex(start.Add(time.Duration(interval) * time.Second)); got != 1 {
				t.Errorf("StepIndex(one interval in) = %d, want 1", got)
			}
		})
	}
}

// TestSingleStepScenarioAlwaysPlaysStepZero pins stepAt's short circuit: with
// one step there is nothing to clamp or wrap to, so every instant is step 0.
func TestSingleStepScenarioAlwaysPlaysStepZero(t *testing.T) {
	src := loadScenario(t, scenarioYAMLRepeat(repeatLoop, validStep(70)))
	start := startInstant(t)

	for _, k := range []int{-1, 0, 1, 7, 1000} {
		if got := src.StepIndex(instantAt(start, k)); got != 0 {
			t.Errorf("StepIndex(at(%d)) = %d, want 0", k, got)
		}
	}
	if got := src.StepIndex(time.Time{}); got != 0 {
		t.Errorf("StepIndex(zero time) = %d, want 0", got)
	}
}

// TestSampleNeverReturnsNilSlices pins the report contract: the payload carries
// disk and net as arrays, so a sample's slices are never nil.
func TestSampleNeverReturnsNilSlices(t *testing.T) {
	src := loadScenario(t, scenarioYAML(validStep(40)))
	m := src.Sample(time.Time{})
	if m.Disk == nil || m.Net == nil {
		t.Errorf("Sample returned nil slices: disk %v net %v", m.Disk, m.Net)
	}
	if len(m.Disk) != diskSeriesPerStep {
		t.Errorf("len(disk) = %d, want %d", len(m.Disk), diskSeriesPerStep)
	}
	if len(m.Net) != netSeriesPerStep {
		t.Errorf("len(net) = %d, want %d", len(m.Net), netSeriesPerStep)
	}
	if got := src.RemoveProcesses(time.Time{}); got == nil {
		t.Error("RemoveProcesses returned nil, want an empty slice")
	}
}

// TestNewRejectsUnusablePaths covers the two path failures: an empty path is an
// invalid scenario, and a missing file is an I/O failure that still names the
// path it could not open.
func TestNewRejectsUnusablePaths(t *testing.T) {
	start := startInstant(t)

	if _, err := New("   ", 0, fixedClock(start)); err == nil || !errors.Is(err, ErrInvalidScenario) {
		t.Errorf(`New("   ") error = %v, want ErrInvalidScenario`, err)
	}

	missing := filepath.Join(t.TempDir(), "absent.yaml")
	_, err := New(missing, 0, fixedClock(start))
	if err == nil {
		t.Fatal("New with an absent file succeeded, want an error")
	}
	if !errors.Is(err, os.ErrNotExist) {
		t.Errorf("error %v does not report a missing file", err)
	}
	if !strings.Contains(err.Error(), missing) {
		t.Errorf("error %q does not name the missing path", err.Error())
	}
}
