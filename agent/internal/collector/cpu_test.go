package collector

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/shirou/gopsutil/v4/cpu"
)

// cpuAnswer is one reply of a scripted CPU-times source: either a snapshot
// list or the error the source failed with.
type cpuAnswer struct {
	stats []cpu.TimesStat
	err   error
}

// cpuSequence is a CPU-times source that hands out its answers in order and
// records the percpu argument of every call, so a test can assert both what
// collectCPU computed and that it asked for the aggregate only.
type cpuSequence struct {
	answers []cpuAnswer
	percpu  []bool
}

func (s *cpuSequence) times(_ context.Context, percpu bool) ([]cpu.TimesStat, error) {
	s.percpu = append(s.percpu, percpu)
	if len(s.answers) == 0 {
		return nil, errors.New("cpuSequence: no answer scripted")
	}
	answer := s.answers[0]
	s.answers = s.answers[1:]
	return answer.stats, answer.err
}

// zeroCPU is the zero-valued CPU every non-measurement path returns.
var zeroCPU = CPU{}

// TestCollectCPUPartition pins the fold from the eight tracked CPU modes into
// the five reported fields and the percentages it produces.
//
// The deltas are chosen so each folded mode is an exact percentage of the
// total: user 300 + nice 100 = 400 (40%), system 100 + irq 40 + softirq 60 =
// 200 (20%), idle 360 (36%), iowait 20 (2%), steal 20 (2%) — a sum of 100.
// Guest and guest-nice advance by far more than any tracked mode, so including
// them in the total (the double-count this file refuses) would change every
// field.
func TestCollectCPUPartition(t *testing.T) {
	previous := cpu.TimesStat{
		User: 1000, Nice: 100, System: 500, Idle: 8000, Iowait: 50,
		Irq: 20, Softirq: 30, Steal: 10, Guest: 40, GuestNice: 5,
	}
	current := cpu.TimesStat{
		User: 1300, Nice: 200, System: 600, Idle: 8360, Iowait: 70,
		Irq: 60, Softirq: 90, Steal: 30, Guest: 540, GuestNice: 12,
	}
	source := &cpuSequence{answers: []cpuAnswer{{stats: []cpu.TimesStat{previous}}, {stats: []cpu.TimesStat{current}}}}
	c := &Collector{}
	ctx := context.Background()

	first, err := c.collectCPU(ctx, source.times)
	if err != nil {
		t.Fatalf("first collectCPU() error = %v, want nil", err)
	}
	if first != zeroCPU {
		t.Fatalf("first collectCPU() = %+v, want the zero CPU: no interval exists yet", first)
	}

	got, err := c.collectCPU(ctx, source.times)
	if err != nil {
		t.Fatalf("collectCPU() error = %v, want nil", err)
	}
	want := CPU{UsageUser: 40, UsageSystem: 20, UsageIdle: 36, UsageIowait: 2, UsageSteal: 2}
	if got != want {
		t.Errorf("collectCPU() = %+v, want %+v", got, want)
	}
	sum := got.UsageUser + got.UsageSystem + got.UsageIdle + got.UsageIowait + got.UsageSteal
	if math.Abs(sum-100) > 1e-9 {
		t.Errorf("folded fields sum to %v, want 100: the five fields must partition the interval", sum)
	}
	if !slices.Equal(source.percpu, []bool{false, false}) {
		t.Errorf("times received percpu = %v, want [false false]: the aggregate only", source.percpu)
	}
}

// TestCollectCPUFirstSampleIsZero covers the startup sample and the report that
// follows it with no counter movement: both carry the zero CPU, and the first
// call that does have an interval behind it is measured from the baseline the
// first call stored rather than from boot.
func TestCollectCPUFirstSampleIsZero(t *testing.T) {
	snapshot := cpu.TimesStat{User: 1000, System: 500, Idle: 8000, Iowait: 50, Irq: 20, Softirq: 30, Steal: 10}
	later := snapshot
	later.User += 100
	later.Idle += 300
	source := &cpuSequence{answers: []cpuAnswer{
		{stats: []cpu.TimesStat{snapshot}},
		{stats: []cpu.TimesStat{snapshot}},
		{stats: []cpu.TimesStat{later}},
	}}
	c := &Collector{}
	ctx := context.Background()

	for call := range 2 {
		got, err := c.collectCPU(ctx, source.times)
		if err != nil {
			t.Fatalf("call %d: collectCPU() error = %v, want nil", call+1, err)
		}
		if got != zeroCPU {
			t.Fatalf("call %d: collectCPU() = %+v, want the zero CPU", call+1, got)
		}
	}

	got, err := c.collectCPU(ctx, source.times)
	if err != nil {
		t.Fatalf("call 3: collectCPU() error = %v, want nil", err)
	}
	want := CPU{UsageUser: 25, UsageIdle: 75}
	if got != want {
		t.Errorf("call 3: collectCPU() = %+v, want %+v", got, want)
	}
}

// TestCollectCPUZeroTotalIsZeroNotNaN covers two snapshots whose counters did
// not advance: a stopped clock or a virtualised /proc. The backend rejects NaN
// and infinity, so the family reports zero instead of dividing by zero.
func TestCollectCPUZeroTotalIsZeroNotNaN(t *testing.T) {
	frozen := cpu.TimesStat{User: 250, System: 75, Idle: 1675}
	source := &cpuSequence{answers: []cpuAnswer{
		{stats: []cpu.TimesStat{frozen}},
		{stats: []cpu.TimesStat{frozen}},
	}}
	c := &Collector{}

	if _, err := c.collectCPU(context.Background(), source.times); err != nil {
		t.Fatalf("first collectCPU() error = %v, want nil", err)
	}
	got, err := c.collectCPU(context.Background(), source.times)
	if err != nil {
		t.Fatalf("collectCPU() error = %v, want nil", err)
	}
	if got != zeroCPU {
		t.Errorf("collectCPU() = %+v, want the zero CPU: a zero total has no percentage", got)
	}
	for name, value := range map[string]float64{
		"usage_user":   got.UsageUser,
		"usage_system": got.UsageSystem,
		"usage_idle":   got.UsageIdle,
		"usage_iowait": got.UsageIowait,
		"usage_steal":  got.UsageSteal,
	} {
		if math.IsNaN(value) || math.IsInf(value, 0) {
			t.Errorf("%s = %v, want a finite value", name, value)
		}
	}
}

// TestCollectCPUCounterRegressionStartsANewBaseline covers a reboot between two
// reports: the counters drop, so the pair yields no percentage and the regressed
// counters become the baseline the next report measures from.
func TestCollectCPUCounterRegressionStartsANewBaseline(t *testing.T) {
	beforeReboot := cpu.TimesStat{User: 9000, System: 4000, Idle: 60000, Iowait: 200, Irq: 100, Softirq: 100, Steal: 5}
	afterReboot := cpu.TimesStat{User: 100, System: 20, Idle: 380, Iowait: 0, Irq: 0, Softirq: 0, Steal: 0}
	next := afterReboot
	next.User += 30
	next.System += 20
	next.Idle += 50

	source := &cpuSequence{answers: []cpuAnswer{
		{stats: []cpu.TimesStat{beforeReboot}},
		{stats: []cpu.TimesStat{afterReboot}},
		{stats: []cpu.TimesStat{next}},
	}}
	c := &Collector{}
	ctx := context.Background()

	if _, err := c.collectCPU(ctx, source.times); err != nil {
		t.Fatalf("first collectCPU() error = %v, want nil", err)
	}
	got, err := c.collectCPU(ctx, source.times)
	if err != nil {
		t.Fatalf("collectCPU() after the counters went backwards: error = %v, want nil", err)
	}
	if got != zeroCPU {
		t.Errorf("collectCPU() after the counters went backwards = %+v, want the zero CPU", got)
	}
	for _, value := range []float64{got.UsageUser, got.UsageSystem, got.UsageIdle, got.UsageIowait, got.UsageSteal} {
		if value < 0 {
			t.Errorf("collectCPU() returned a negative percentage: %+v", got)
			break
		}
	}

	recovered, err := c.collectCPU(ctx, source.times)
	if err != nil {
		t.Fatalf("collectCPU() after recovery: error = %v, want nil", err)
	}
	want := CPU{UsageUser: 30, UsageSystem: 20, UsageIdle: 50}
	if recovered != want {
		t.Errorf("collectCPU() after recovery = %+v, want %+v: the regressed counters are the new baseline", recovered, want)
	}
}

// TestCollectCPUSourceErrorIsWrapped pins the error path: the source's error
// reaches the caller wrapped, and because the baseline is replaced only after a
// successful read, the next good call still measures a full interval.
func TestCollectCPUSourceErrorIsWrapped(t *testing.T) {
	sentinel := errors.New("procfs unavailable")
	first := cpu.TimesStat{User: 400, System: 100, Idle: 1500}
	second := first
	second.User += 150
	second.Idle += 350

	source := &cpuSequence{answers: []cpuAnswer{
		{stats: []cpu.TimesStat{first}},
		{err: sentinel},
		{stats: []cpu.TimesStat{second}},
	}}
	c := &Collector{}
	ctx := context.Background()

	if _, err := c.collectCPU(ctx, source.times); err != nil {
		t.Fatalf("first collectCPU() error = %v, want nil", err)
	}
	_, err := c.collectCPU(ctx, source.times)
	if err == nil {
		t.Fatal("collectCPU() error = nil, want the source's error")
	}
	if !errors.Is(err, sentinel) {
		t.Errorf("collectCPU() error = %v, want it to wrap %v", err, sentinel)
	}
	if !strings.Contains(err.Error(), "collector: cpu:") {
		t.Errorf("collectCPU() error = %q, want the collector: cpu: prefix", err.Error())
	}

	got, err := c.collectCPU(ctx, source.times)
	if err != nil {
		t.Fatalf("collectCPU() after the failure: error = %v, want nil", err)
	}
	want := CPU{UsageUser: 30, UsageIdle: 70}
	if got != want {
		t.Errorf("collectCPU() after the failure = %+v, want %+v: a failed read must leave the baseline intact", got, want)
	}
}

// TestCollectCPUEmptyAnswerIsAnError covers a source that answers with no
// aggregate entry at all: there is nothing to subtract, so the family reports an
// error and Collect degrades this section only.
func TestCollectCPUEmptyAnswerIsAnError(t *testing.T) {
	source := &cpuSequence{answers: []cpuAnswer{{stats: []cpu.TimesStat{}}}}
	c := &Collector{}

	_, err := c.collectCPU(context.Background(), source.times)
	if err == nil {
		t.Fatal("collectCPU() error = nil, want an error for an empty answer")
	}
	if !strings.Contains(err.Error(), "no aggregate times returned") {
		t.Errorf("collectCPU() error = %q, want it to name the empty aggregate answer", err.Error())
	}
	if c.cpuBaseline != nil {
		t.Errorf("cpuBaseline = %+v, want nil: an empty answer is not a baseline", c.cpuBaseline)
	}
}

// TestCollectCPUJSONKeys pins the wire contract: the report carries exactly the
// five usage fields of plan 0.4.2, with no derived usage_total and no per-core
// key for the backend's CpuMetrics to ignore.
func TestCollectCPUJSONKeys(t *testing.T) {
	encoded, err := json.Marshal(CPU{UsageUser: 41.2, UsageSystem: 12.7, UsageIdle: 44.9, UsageIowait: 1.1, UsageSteal: 0})
	if err != nil {
		t.Fatalf("json.Marshal(CPU) error = %v, want nil", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("json.Unmarshal(CPU) error = %v", err)
	}
	keys := make([]string, 0, len(decoded))
	for key := range decoded {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	want := []string{"usage_idle", "usage_iowait", "usage_steal", "usage_system", "usage_user"}
	if !slices.Equal(keys, want) {
		t.Errorf("CPU JSON keys = %v, want %v", keys, want)
	}
	if _, derived := decoded["usage_total"]; derived {
		t.Error("CPU JSON carries usage_total, which the backend derives as 100 - usage_idle")
	}
}

// TestCPUPercentStaysWithinBounds pins the two guards every field passes
// through: a share is a percentage in [0, 100] whatever the counters did, and a
// non-finite or absent denominator yields zero rather than a value the backend
// would reject.
func TestCPUPercentStaysWithinBounds(t *testing.T) {
	cases := []struct {
		name      string
		component float64
		total     float64
		want      float64
	}{
		{name: "whole interval in one mode", component: 500, total: 500, want: 100},
		{name: "share above whole", component: 1200, total: 1000, want: 100},
		{name: "negative share", component: -50, total: 1000, want: 0},
		{name: "zero total", component: 10, total: 0, want: 0},
		{name: "negative total", component: 10, total: -1, want: 0},
		{name: "nan component", component: math.NaN(), total: 1000, want: 0},
		{name: "nan total", component: 10, total: math.NaN(), want: 0},
		{name: "infinite component", component: math.Inf(1), total: 1000, want: 0},
		{name: "rounded to two decimals", component: 1, total: 3, want: 33.33},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := cpuPercent(tc.component, tc.total); got != tc.want {
				t.Errorf("cpuPercent(%v, %v) = %v, want %v", tc.component, tc.total, got, tc.want)
			}
		})
	}
}

// TestCollectCPUSingleModeIntervalReportsOneHundred covers the clamp through
// the family itself: a host that spent the whole interval idle reports 100%
// idle and zero everywhere else, never more than the wire allows.
func TestCollectCPUSingleModeIntervalReportsOneHundred(t *testing.T) {
	previous := cpu.TimesStat{User: 100, System: 50, Idle: 1000}
	current := cpu.TimesStat{User: 100, System: 50, Idle: 1000 + 900}
	source := &cpuSequence{answers: []cpuAnswer{
		{stats: []cpu.TimesStat{previous}},
		{stats: []cpu.TimesStat{current}},
	}}
	c := &Collector{}
	ctx := context.Background()

	if _, err := c.collectCPU(ctx, source.times); err != nil {
		t.Fatalf("first collectCPU() error = %v, want nil", err)
	}
	got, err := c.collectCPU(ctx, source.times)
	if err != nil {
		t.Fatalf("collectCPU() error = %v, want nil", err)
	}
	if want := (CPU{UsageIdle: 100}); got != want {
		t.Errorf("collectCPU() = %+v, want %+v", got, want)
	}
}
