package collector

import (
	"context"
	"errors"
	"fmt"

	"github.com/shirou/gopsutil/v4/cpu"
)

// This file is the CPU family of one report: the whole-host aggregate as a
// partition of the host's CPU time over the interval since the previous
// collection (plan 0.4.2, 0.7.1).
//
// Three deliberate exclusions live here, next to the code that would break
// them, because each is a change a later reader is tempted to make:
//
//   - usage_total is not collected. The backend derives it as 100 − usage_idle
//     at alert evaluation (plan 0.4.6), so a second copy of a derived number
//     would be stored on every host with no reader for it.
//   - No per-core series. One series per core multiplies the time-series
//     cardinality with core count while no dashboard query groups by core
//     (plan 0.2.1, 0.4.4), so gopsutil is always asked for the aggregate.
//   - Guest and guest-nice time are not added to the total. A host without
//     virtualisation reports them as zero, and on kernels that account a
//     guest's time inside user as well, adding them would count the same ticks
//     twice.

// cpuInterval is the time each of the eight tracked CPU modes accumulated
// between two collections, in the cumulative seconds gopsutil reports for
// /proc/stat.
//
// Eight modes are the tracked set: every tick the kernel accounts to a CPU
// belongs to exactly one of them, which is what makes the five percentages
// folded from these fields a partition that sums to 100. Measuring them against
// their own sum instead would report 100% idle on a host spending half its time
// in interrupt handlers.
type cpuInterval struct {
	user    float64
	nice    float64
	system  float64
	idle    float64
	iowait  float64
	irq     float64
	softirq float64
	steal   float64
}

// cpuIntervalBetween subtracts two cumulative snapshots field by field and
// reports whether the pair is usable.
//
// A component that went backwards is not usable: the counters are cumulative
// since boot, so a decrease means the host rebooted — or the kernel moved a
// counter when a CPU was taken offline — between the two collections. No
// percentage can be taken from that pair, and the caller records the current
// counters as a fresh baseline rather than reporting a negative share.
func cpuIntervalBetween(previous, current cpu.TimesStat) (cpuInterval, bool) {
	interval := cpuInterval{
		user:    current.User - previous.User,
		nice:    current.Nice - previous.Nice,
		system:  current.System - previous.System,
		idle:    current.Idle - previous.Idle,
		iowait:  current.Iowait - previous.Iowait,
		irq:     current.Irq - previous.Irq,
		softirq: current.Softirq - previous.Softirq,
		steal:   current.Steal - previous.Steal,
	}
	if interval.user < 0 || interval.nice < 0 || interval.system < 0 || interval.idle < 0 ||
		interval.iowait < 0 || interval.irq < 0 || interval.softirq < 0 || interval.steal < 0 {
		return cpuInterval{}, false
	}
	return interval, true
}

// total is every tracked tick of the interval: the denominator each percentage
// is taken against.
func (i cpuInterval) total() float64 {
	return i.user + i.nice + i.system + i.idle + i.iowait + i.irq + i.softirq + i.steal
}

// cpuPercent is one component's share of the interval's total, in percent of
// the host's aggregate CPU capacity over the report interval.
//
// A zero, negative or non-finite total yields zero rather than a NaN or an
// infinity: the backend's metric models reject both (app.schemas.agent,
// allow_inf_nan=False) and one rejected value fails the whole report, so a
// degenerate denominator must not produce a value the control plane refuses.
// collectCPU returns the zero CPU before reaching here when the interval's total
// is not positive, and a NaN or an infinite counter folds to zero in every field
// and so to that same unmeasured answer; clampPercent keeps the result inside
// the [0, 100] the wire contract allows.
func cpuPercent(component, total float64) float64 {
	if total <= 0 {
		return 0
	}
	return clampPercent(100 * component / total)
}

// collectCPU turns two consecutive CPU-time snapshots into the five usage
// percentages of plan 0.4.2 — percentages of the host's aggregate CPU capacity
// over the report interval, which is the elapsed time between this collection
// and the previous one. The cadence itself (config.ReportInterval, 30s by
// default) is the report loop's; nothing here reads a clock.
//
// gopsutil reports cumulative seconds since boot rather than percentages, so a
// percentage exists only as the difference between two collections and the
// previous counters have to survive between reports: they live on the Collector
// as cpuBaseline. times is a parameter so a test hands this method literal
// TimesStat values and every rule below is testable without depending on what
// the build machine's CPU happened to do.
//
// The five fields are folded from the eight tracked modes so that they
// partition the interval: user includes nice, system includes irq and softirq,
// and idle, iowait and steal stand alone. Guest and guest-nice are excluded
// from the fold (see the top of this file).
//
// The zero CPU is this family's "nothing measured this cycle" signal. It is what
// the first call after start returns (there is no baseline to subtract yet), what
// a pair of counters that went backwards returns, what a total that did not
// advance returns, and what Collect leaves in place when the source itself
// failed. Metrics.Cpu is tagged omitzero and CPU.IsZero reads it, so the report
// carries no cpu member at all on such a cycle. That is the measurement-honest
// answer twice over: a since-boot average straight from the counters would
// describe the host's whole uptime as if it were the last 30 seconds, and a
// reported idle share of zero would derive into a fabricated 100% busy CPU at
// the backend (plan 0.4.6). The baseline stored on that call is what makes the
// next report — one interval later — the first true measurement.
//
// The baseline is replaced only after times answered, so a failed source leaves
// the previous baseline in place and the next successful call still measures a
// full interval.
func (c *Collector) collectCPU(
	ctx context.Context,
	times func(context.Context, bool) ([]cpu.TimesStat, error),
) (CPU, error) {
	// percpu=false asks gopsutil for the aggregate entry only: per-core series
	// are deliberately excluded (plan 0.4.4).
	stats, err := times(ctx, false)
	if err != nil {
		return CPU{}, fmt.Errorf("collector: cpu: %w", err)
	}
	if len(stats) == 0 {
		return CPU{}, errors.New("collector: cpu: no aggregate times returned")
	}
	current := stats[0]

	// The baseline read, its replacement and the arithmetic are one critical
	// section: two concurrent Collect calls must measure two disjoint intervals
	// rather than both subtracting the same pair of counters.
	c.mu.Lock()
	defer c.mu.Unlock()

	previous := c.cpuBaseline
	c.cpuBaseline = &current
	if previous == nil {
		// First collection: there is no interval to average over yet, and the
		// zero CPU returned here is the unmeasured signal omitzero keeps out of
		// the payload.
		return CPU{}, nil
	}
	interval, usable := cpuIntervalBetween(*previous, current)
	if !usable {
		// The counters went backwards. The baseline stored above is the new
		// one, and this report carries no percentage until an interval measured
		// from it exists: it returns the zero CPU, which is omitted from the
		// payload.
		return CPU{}, nil
	}
	total := interval.total()
	if total <= 0 {
		// A stationary clock or a virtualised /proc: no tick to take a share of,
		// so no measurement to report and the zero CPU is omitted from the
		// payload.
		return CPU{}, nil
	}
	return CPU{
		UsageUser:   cpuPercent(interval.user+interval.nice, total),
		UsageSystem: cpuPercent(interval.system+interval.irq+interval.softirq, total),
		UsageIdle:   cpuPercent(interval.idle, total),
		UsageIowait: cpuPercent(interval.iowait, total),
		UsageSteal:  cpuPercent(interval.steal, total),
	}, nil
}
