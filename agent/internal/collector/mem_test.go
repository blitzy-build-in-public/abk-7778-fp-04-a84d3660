package collector

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/shirou/gopsutil/v4/mem"
)

// fixedVirtual and fixedSwap are the two sources collectMem takes, standing in
// for gopsutil so the family is tested against literal stat values rather than
// against whatever the machine running the test has in its memory.
func fixedVirtual(stat *mem.VirtualMemoryStat, err error) func(context.Context) (*mem.VirtualMemoryStat, error) {
	return func(context.Context) (*mem.VirtualMemoryStat, error) { return stat, err }
}

func fixedSwap(stat *mem.SwapMemoryStat, err error) func(context.Context) (*mem.SwapMemoryStat, error) {
	return func(context.Context) (*mem.SwapMemoryStat, error) { return stat, err }
}

// TestCollectMem covers the six wire fields of plan 0.4.2, the percentages that
// have to be made safe for the backend's allow_inf_nan=False validator, and
// every swap configuration a host can present.
func TestCollectMem(t *testing.T) {
	cases := []struct {
		name  string
		vm    *mem.VirtualMemoryStat
		swap  func(context.Context) (*mem.SwapMemoryStat, error)
		want  Mem
		about string
	}{
		{
			name: "whole host reading is copied field for field",
			vm: &mem.VirtualMemoryStat{
				Total:       8323203072,
				Available:   2458353664,
				Used:        4257218560,
				Cached:      1752207360,
				UsedPercent: 63.4,
			},
			swap: fixedSwap(&mem.SwapMemoryStat{Total: 2147483648, Free: 2104533975, UsedPercent: 2.0}, nil),
			want: Mem{
				UsedPercent:     63.4,
				UsedBytes:       4257218560,
				AvailableBytes:  2458353664,
				TotalBytes:      8323203072,
				CachedBytes:     1752207360,
				SwapUsedPercent: 2.0,
			},
			about: "used_percent comes from the source, not from used/total",
		},
		{
			name:  "host with no swap configured reports zero swap, not an error",
			vm:    &mem.VirtualMemoryStat{Total: 8323203072, Used: 4257218560, UsedPercent: 63.4},
			swap:  fixedSwap(&mem.SwapMemoryStat{Total: 0, Used: 0, UsedPercent: 0}, nil),
			want:  Mem{UsedPercent: 63.4, UsedBytes: 4257218560, TotalBytes: 8323203072},
			about: "Total 0 is a host that swaps nothing, which is normal",
		},
		{
			name:  "no swap configured with a NaN percentage reports zero swap",
			vm:    &mem.VirtualMemoryStat{Total: 8323203072, UsedPercent: 63.4},
			swap:  fixedSwap(&mem.SwapMemoryStat{Total: 0, UsedPercent: math.NaN()}, nil),
			want:  Mem{UsedPercent: 63.4, TotalBytes: 8323203072},
			about: "0/0 on a swap-less kernel must not put NaN on the wire",
		},
		{
			name:  "a nil swap source reads as a host with no swap",
			vm:    &mem.VirtualMemoryStat{Total: 8323203072, Used: 4257218560, UsedPercent: 63.4},
			swap:  nil,
			want:  Mem{UsedPercent: 63.4, UsedBytes: 4257218560, TotalBytes: 8323203072},
			about: "an unwired swap source degrades the one field, not the family",
		},
		{
			name:  "a NaN memory percentage becomes zero",
			vm:    &mem.VirtualMemoryStat{Total: 8323203072, Available: 2458353664, UsedPercent: math.NaN()},
			swap:  fixedSwap(&mem.SwapMemoryStat{Total: 2147483648, UsedPercent: 2.0}, nil),
			want:  Mem{AvailableBytes: 2458353664, TotalBytes: 8323203072, SwapUsedPercent: 2.0},
			about: "the backend rejects NaN, which would drop the whole report",
		},
		{
			name:  "an infinite memory percentage becomes zero",
			vm:    &mem.VirtualMemoryStat{Total: 8323203072, UsedPercent: math.Inf(1)},
			swap:  fixedSwap(&mem.SwapMemoryStat{}, nil),
			want:  Mem{TotalBytes: 8323203072},
			about: "allow_inf_nan=False rejects infinity as well as NaN",
		},
		{
			name:  "a negative memory percentage becomes zero",
			vm:    &mem.VirtualMemoryStat{Total: 8323203072, UsedPercent: -0.5},
			swap:  fixedSwap(&mem.SwapMemoryStat{}, nil),
			want:  Mem{TotalBytes: 8323203072},
			about: "MemMetrics bounds used_percent at ge=0",
		},
		{
			name:  "a memory percentage above 100 is clamped to 100",
			vm:    &mem.VirtualMemoryStat{Total: 8323203072, UsedPercent: 100.4},
			swap:  fixedSwap(&mem.SwapMemoryStat{}, nil),
			want:  Mem{TotalBytes: 8323203072, UsedPercent: 100},
			about: "MemMetrics bounds used_percent at le=100",
		},
		{
			name:  "a swap percentage above 100 is clamped to 100",
			vm:    &mem.VirtualMemoryStat{Total: 8323203072},
			swap:  fixedSwap(&mem.SwapMemoryStat{Total: 2147483648, UsedPercent: 137.5}, nil),
			want:  Mem{TotalBytes: 8323203072, SwapUsedPercent: 100},
			about: "swap_used_percent carries the same le=100 bound",
		},
		{
			name:  "an infinite swap percentage becomes zero",
			vm:    &mem.VirtualMemoryStat{Total: 8323203072},
			swap:  fixedSwap(&mem.SwapMemoryStat{Total: 2147483648, UsedPercent: math.Inf(-1)}, nil),
			want:  Mem{TotalBytes: 8323203072},
			about: "a swap reader that divides by zero must not travel",
		},
		{
			name:  "percentages are rounded to two decimals",
			vm:    &mem.VirtualMemoryStat{Total: 8323203072, UsedPercent: 63.4567},
			swap:  fixedSwap(&mem.SwapMemoryStat{Total: 2147483648, UsedPercent: 1.239}, nil),
			want:  Mem{TotalBytes: 8323203072, UsedPercent: 63.46, SwapUsedPercent: 1.24},
			about: "the package rounds percentages so equal hosts compare equal",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := &Collector{}
			got, err := c.collectMem(context.Background(), fixedVirtual(tc.vm, nil), tc.swap)
			if err != nil {
				t.Fatalf("collectMem() error = %v, want nil (%s)", err, tc.about)
			}
			if got != tc.want {
				t.Errorf("collectMem() = %+v, want %+v (%s)", got, tc.want, tc.about)
			}
		})
	}
}

// TestCollectMemSwapReadFailure pins the best-effort swap rule: a failed swap
// read leaves swap_used_percent at 0 and keeps err nil, so the memory section of
// a report is never blanked by a host that swaps nothing.
func TestCollectMemSwapReadFailure(t *testing.T) {
	c := &Collector{}
	got, err := c.collectMem(
		context.Background(),
		fixedVirtual(&mem.VirtualMemoryStat{Total: 8323203072, Used: 4257218560, UsedPercent: 51.2}, nil),
		fixedSwap(nil, errors.New("open /proc/meminfo: permission denied")),
	)
	if err != nil {
		t.Fatalf("collectMem() error = %v, want nil: a failed swap read is not a failed family", err)
	}
	if got.SwapUsedPercent != 0 {
		t.Errorf("SwapUsedPercent = %v, want 0 when the swap read failed", got.SwapUsedPercent)
	}
	want := Mem{UsedPercent: 51.2, UsedBytes: 4257218560, TotalBytes: 8323203072}
	if got != want {
		t.Errorf("collectMem() = %+v, want the memory fields intact: %+v", got, want)
	}
}

// TestCollectMemSwapNilStat covers a swap source that answers neither a stat nor
// an error: nothing was read, so the field stays at 0 and the family survives.
func TestCollectMemSwapNilStat(t *testing.T) {
	c := &Collector{}
	got, err := c.collectMem(
		context.Background(),
		fixedVirtual(&mem.VirtualMemoryStat{Total: 8323203072, UsedPercent: 40}, nil),
		fixedSwap(nil, nil),
	)
	if err != nil {
		t.Fatalf("collectMem() error = %v, want nil", err)
	}
	if got.SwapUsedPercent != 0 {
		t.Errorf("SwapUsedPercent = %v, want 0 when the swap source answered nothing", got.SwapUsedPercent)
	}
}

// TestCollectMemVirtualMemoryError is the one failure that is an error: the
// wrapped message keeps the source's error reachable for errors.Is, so Collect
// can log the cause and no caller has to parse the text.
func TestCollectMemVirtualMemoryError(t *testing.T) {
	c := &Collector{}
	source := errors.New("read /proc/meminfo: input/output error")
	got, err := c.collectMem(
		context.Background(),
		fixedVirtual(nil, source),
		fixedSwap(&mem.SwapMemoryStat{Total: 2147483648, UsedPercent: 2}, nil),
	)
	if err == nil {
		t.Fatal("collectMem() error = nil, want the wrapped virtual-memory failure")
	}
	if !errors.Is(err, source) {
		t.Errorf("collectMem() error = %v, want it to wrap %v", err, source)
	}
	if !strings.Contains(err.Error(), "collect mem") {
		t.Errorf("collectMem() error = %q, want it to name the family it collected", err)
	}
	if got != (Mem{}) {
		t.Errorf("collectMem() = %+v, want the zero Mem on error", got)
	}
}

// TestCollectMemMissingSource covers the two ways a source can be absent: a nil
// virtual-memory stat with no error, and a nil virtual-memory source. Neither
// may panic, and neither may be reported as a host with zero bytes of memory,
// which an alert rule would read as a real measurement.
func TestCollectMemMissingSource(t *testing.T) {
	t.Run("nil stat", func(t *testing.T) {
		c := &Collector{}
		if _, err := c.collectMem(context.Background(), fixedVirtual(nil, nil), fixedSwap(nil, nil)); err == nil {
			t.Fatal("collectMem() error = nil, want an error for an empty virtual-memory answer")
		}
	})

	t.Run("nil source", func(t *testing.T) {
		c := &Collector{}
		if _, err := c.collectMem(context.Background(), nil, fixedSwap(nil, nil)); err == nil {
			t.Fatal("collectMem() error = nil, want an error for a missing virtual-memory source")
		}
	})
}

// TestCollectMemJSONKeys pins the wire contract: the six keys are exactly the
// MemMetrics fields of backend/app/schemas/agent.py, so a rename here would
// silently drop the value from every report. It also proves the payload carries
// no NaN token — json.Marshal refuses to encode one at all, so a non-nil error
// here is a non-finite percentage that escaped the clamp.
func TestCollectMemJSONKeys(t *testing.T) {
	c := &Collector{}
	got, err := c.collectMem(
		context.Background(),
		fixedVirtual(&mem.VirtualMemoryStat{
			Total:       8323203072,
			Available:   2458353664,
			Used:        4257218560,
			Cached:      1752207360,
			UsedPercent: math.NaN(),
		}, nil),
		fixedSwap(&mem.SwapMemoryStat{Total: 2147483648, UsedPercent: 2.0}, nil),
	)
	if err != nil {
		t.Fatalf("collectMem() error = %v, want nil", err)
	}

	payload, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("json.Marshal(Mem) error = %v, want a finite payload", err)
	}
	if strings.Contains(string(payload), "NaN") {
		t.Errorf("payload = %s, want no NaN token", payload)
	}

	var decoded map[string]float64
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("json.Unmarshal(payload) error = %v", err)
	}
	want := []string{
		"available_bytes",
		"cached_bytes",
		"swap_used_percent",
		"total_bytes",
		"used_bytes",
		"used_percent",
	}
	keys := make([]string, 0, len(decoded))
	for key := range decoded {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	if !slices.Equal(keys, want) {
		t.Errorf("Mem JSON keys = %v, want exactly %v", keys, want)
	}
	if decoded["used_percent"] != 0 {
		t.Errorf("used_percent = %v, want 0 for a NaN reading", decoded["used_percent"])
	}
}
