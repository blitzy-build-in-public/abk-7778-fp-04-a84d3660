// Whole-host memory and swap: the family of plan 0.4.2 that describes the host
// as a whole rather than per filesystem or per interface, and the family the
// default memory rule reads (plan 0.4.6: fire above 95% used).
//
// It is kept in its own file because it is the only place "memory used" is
// defined. The number the dashboard draws, the number the evaluator compares
// against the 95% threshold and the number an operator matches against free(1)
// on the host all have to be the same quantity, so the mapping from the source
// to the wire lives here and nowhere else.
package collector

import (
	"context"
	"errors"
	"fmt"

	"github.com/shirou/gopsutil/v4/mem"
)

// collectMem reads whole-host memory and swap into the Mem of plan 0.4.2.
//
// virtual and swap are passed in rather than called directly, for the reason
// collectCPU gives: a test hands this method literal stat values, so every rule
// below is exercised without depending on what the build machine's memory
// happens to be doing at the time. Each source is read once, on the caller's
// goroutine — there is no goroutine per metric family, so a report cycle's
// goroutine count stays fixed (plan 0.7.1).
//
// used_percent is the source's own figure and is never recomputed here as
// used/total. On Linux gopsutil reports Used as Total − Available, where
// Available is the kernel's MemAvailable: page cache and reclaimable slab that
// the kernel can hand back under pressure are not counted as used. A
// recomputation from Free — the obvious-looking alternative — counts that cache
// as used, and so disagrees with what free(1) reports and with the operator's
// mental model of the host. That disagreement is the bug: the backend's memory
// rule has to compare the figure the operator sees on the same screen (plan
// 0.4.6). Copying the source is also what keeps this file truthful across the
// platforms gopsutil supports, whose arithmetic differs.
//
// Percentages are sent through clampPercent: the backend's MemMetrics
// (app.schemas.agent) sets allow_inf_nan=False with ge=0 and le=100, so a
// single NaN, infinity or out-of-range value rejects the whole report —
// including the other three metric families in it (plan 0.7.2). A host whose
// memory counters read as NaN is reported as 0% rather than as nothing at all.
//
// Only a failed virtual-memory read is an error, and Collect degrades the
// memory section when it gets one (see Collect). Swap is best-effort: a host
// with no swap configured has a perfectly good report.
func (c *Collector) collectMem(
	ctx context.Context,
	virtual func(context.Context) (*mem.VirtualMemoryStat, error),
	swap func(context.Context) (*mem.SwapMemoryStat, error),
) (Mem, error) {
	if virtual == nil {
		// There is nothing to read without the source. Answering an error is what
		// Collect reads as "degrade this section"; calling the nil source would
		// panic inside the report loop, which no collection failure may do.
		return Mem{}, errors.New("collect mem: no virtual memory source")
	}
	vm, err := virtual(ctx)
	if err != nil {
		return Mem{}, fmt.Errorf("collect mem: %w", err)
	}
	if vm == nil {
		// A source that answers nil with no error has measured nothing at all.
		// Zeroes would tell the backend the host has no memory and can fire an
		// alert on a fabricated figure, so this is an error rather than an empty
		// family.
		return Mem{}, errors.New("collect mem: empty virtual memory answer")
	}

	out := Mem{
		UsedPercent:    clampPercent(vm.UsedPercent), // non-finite becomes 0
		UsedBytes:      vm.Used,
		AvailableBytes: vm.Available,
		TotalBytes:     vm.Total,
		CachedBytes:    vm.Cached,
	}

	// Swap is the one field a host may legitimately have nothing to say about,
	// and none of the ways it can be empty is an error: a host with no swap
	// configured — which is most containers and many servers — has Total 0 and
	// UsedPercent 0, a kernel that refuses the read is answering a question about
	// swap on a host that swaps nothing, and a Total of 0 makes the percentage a
	// 0/0 division that some kernels report as NaN. In all of those cases
	// swap_used_percent is 0: that is the true figure (no swap configured is 0%
	// swapped, not unknown) and Mem's wire contract has no way to say unknown.
	// Failing the family instead would blank the memory section of every report
	// from such a host, which is exactly the section the 95% memory rule reads
	// (plan 0.4.6).
	if swap != nil {
		if sw, err := swap(ctx); err == nil && sw != nil && sw.Total != 0 {
			out.SwapUsedPercent = clampPercent(sw.UsedPercent) // non-finite becomes 0
		}
	}
	return out, nil
}
