package collector

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/shirou/gopsutil/v4/process"
)

// maxReportProcesses bounds the process table a report carries.
//
// The ceiling is a memory and payload guard, not a policy: the agent runs on
// every production server under a 50 MB resident-set ceiling and serialises one
// report every 30 seconds (plan N2, 0.4.2), and a host in a fork storm can hold
// tens of thousands of processes. After the table is sorted by pid the lowest
// pids are kept: that truncation is stable and explainable — the host's
// long-running daemons hold the low pids while a fork storm's children take the
// highest — whereas a ranking by CPU or memory would change between reports and
// leave two reports incomparable.
const maxReportProcesses = 1024

// procFact is one row the gopsutil-backed source extracts per process.
//
// Argv is the one secret-bearing field this package handles: collectProcesses
// hashes it and drops it, so no Process ever carries it and nothing between the
// source and the hash stores it anywhere else.
type procFact struct {
	PID        int32
	PPID       int32
	Name       string
	User       string
	CPUPercent float64
	RSSBytes   uint64
	StartTime  time.Time
	Argv       []string // hashed immediately; never stored on the result
}

// procSource supplies the raw process table for one collection. It is the seam
// that lets a test supply process facts without a real process table; the
// production source is Collector.processesWithContext.
type procSource func(ctx context.Context) ([]procFact, error)

// collectProcesses turns process facts into the report's process table: sorted
// by pid, bounded by maxReportProcesses, with every command line reduced to a
// digest before it can leave this function.
//
// The digest is the only form an argument vector takes anywhere in the agent
// (plan 0.4.2): a command line routinely carries a --password, a bearer token or
// a connection string, and an ingest payload, an InfluxDB field, a log line or
// the browser bundle is nowhere for one (plan 0.4.7, N7). Nothing derived from
// the vector but its SHA-256 hex — not the vector, not a truncated copy, not
// its length or its argument count — reaches the Process rows, so a report
// cannot leak the secret in a command line by construction.
func (c *Collector) collectProcesses(ctx context.Context, src procSource) ([]Process, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("collector: process table: %w", err)
	}
	if src == nil {
		return nil, errors.New("collector: process table: no source")
	}
	facts, err := src(ctx)
	if err != nil {
		return nil, fmt.Errorf("collector: process table: %w", err)
	}

	// Sorted before the cut so the rows a report returns are the same rows
	// whatever order the host listed them in, and so the pid order a test reads
	// is the host's order rather than /proc's directory order.
	sort.SliceStable(facts, func(i, j int) bool { return facts[i].PID < facts[j].PID })
	if len(facts) > maxReportProcesses {
		facts = facts[:maxReportProcesses]
	}

	// A non-nil empty slice: the inventory marshals processes as [] rather than
	// null, so a host whose table came back empty reads as empty rather than as
	// never collected.
	out := make([]Process, 0, len(facts))
	for _, fact := range facts {
		cpuPercent := fact.CPUPercent
		if math.IsNaN(cpuPercent) || math.IsInf(cpuPercent, 0) {
			// The backend's agent models are allow_inf_nan=False, so a single
			// non-finite number would fail the whole report rather than this
			// row; it becomes zero here.
			cpuPercent = 0
		}
		// StartTime takes the shape collected_at has — UTC, whole seconds —
		// because the report's timestamps are RFC3339 in UTC.
		out = append(out, Process{
			PID:         fact.PID,
			PPID:        fact.PPID,
			Name:        fact.Name,
			User:        fact.User,
			CPUPercent:  cpuPercent,
			RSSBytes:    fact.RSSBytes,
			StartTime:   fact.StartTime.UTC().Truncate(time.Second),
			CmdlineHash: hashArgv(fact.Argv),
		})
	}
	return out, nil
}

// hashArgv is the lower-case SHA-256 hex digest of an argument vector, or the
// empty string when no vector could be read.
//
// Why a digest rather than the vector: plan 0.4.2 records a command-line hash
// so that a secret on a command line — a --password=, a bearer token, a DSN —
// can never reach an ingest payload, an InfluxDB field, a log line or the
// browser bundle (plan 0.4.7, N7). The digest still answers what an operator
// asks of a process table, namely whether a service is running with the command
// line it is supposed to run with: two reports with the same digest describe
// the same argument vector, and a changed digest says the command line changed
// without disclosing what the secret in it is.
//
// Why NUL between elements: a space join collides on the argv split that
// matters — `run "ab c"` and `run "a" "bc"` both join to "run ab c" — while a
// NUL byte cannot occur inside an argv element, so the join is injective over
// the vectors a Linux kernel can actually produce.
//
// Why empty for an unreadable vector: a kernel thread has no argv at all and a
// process owned by another user may be unreadable, and those rows must still
// appear in the table. Failing the row would make the inventory lie about what
// is running, which a platform that alerts on "process not running" cannot
// afford.
func hashArgv(argv []string) string {
	if len(argv) == 0 {
		return ""
	}
	sum := sha256.Sum256([]byte(strings.Join(argv, "\x00")))
	return hex.EncodeToString(sum[:])
}

// processesWithContext walks the host's process table through gopsutil, reading
// every field with its context-aware accessor so a cancelled collection stops
// reading /proc instead of finishing the walk.
//
// Only the walk itself is an error. A field that cannot be read — a process
// that exited mid-walk, a /proc entry the agent's user may not read — leaves
// that field zero and keeps the row, so the table never silently drops a
// process the host is running.
//
// CPUPercent is the share of one core the process used over the interval since
// the previous collection, derived from the cumulative CPU seconds gopsutil
// reports against the per-pid baseline held on the Collector. gopsutil's own
// process.CPUPercentWithContext does not serve that purpose in v4.26.11: it
// returns 100 * cpuTotal / time.Since(created), an average over the process's
// whole lifetime, so a daemon up for a week reports near zero however busy it
// is now. The interval figure is computed the way collectCPU turns CPU counters
// into percentages, and the baseline is rebuilt from each walk so a process
// that exits leaves nothing behind. A pid seen for the first time has no
// baseline and reports 0 for that one report; a pid whose counter went
// backwards — a recycled pid — reports 0 rather than a negative share.
func (c *Collector) processesWithContext(ctx context.Context) ([]procFact, error) {
	procs, err := process.ProcessesWithContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("collect processes: %w", err)
	}
	now := c.now()
	facts := make([]procFact, 0, len(procs))
	cpuSeconds := make([]float64, 0, len(procs))
	for _, p := range procs {
		if p == nil {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		fact := procFact{PID: p.Pid}
		fact.Name, _ = p.NameWithContext(ctx)
		fact.PPID, _ = p.PpidWithContext(ctx)
		fact.User, _ = p.UsernameWithContext(ctx)
		if info, err := p.MemoryInfoWithContext(ctx); err == nil && info != nil {
			fact.RSSBytes = info.RSS
		}
		if created, err := p.CreateTimeWithContext(ctx); err == nil && created > 0 {
			fact.StartTime = time.UnixMilli(created).UTC()
		}
		if argv, err := p.CmdlineSliceWithContext(ctx); err == nil {
			fact.Argv = argv
		}
		seconds := 0.0
		if times, err := p.TimesWithContext(ctx); err == nil && times != nil {
			seconds = times.Total()
		}
		facts = append(facts, fact)
		cpuSeconds = append(cpuSeconds, seconds)
	}
	c.applyProcessCPU(now, facts, cpuSeconds)
	return facts, nil
}

// applyProcessCPU converts each process's cumulative CPU seconds into its share
// of one core over the interval since the previous collection and replaces the
// Collector's baseline with this walk's readings. The lock is the Collector's,
// so two concurrent Collect calls cannot subtract the same pair of counters
// twice.
func (c *Collector) applyProcessCPU(now time.Time, facts []procFact, cpuSeconds []float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	previous := c.processBaseline
	next := make(map[int32]processBaseline, len(facts))
	for i := range facts {
		percent := 0.0
		if base, seen := previous[facts[i].PID]; seen {
			if elapsed := now.Sub(base.at).Seconds(); elapsed > 0 {
				percent = nonNegativeRate(100 * floatDelta(cpuSeconds[i], base.cpuSeconds) / elapsed)
			}
		}
		next[facts[i].PID] = processBaseline{at: now, cpuSeconds: cpuSeconds[i]}
		facts[i].CPUPercent = percent
	}
	c.processBaseline = next
}

// floatDelta is the increase between two cumulative float counters, floored at
// zero so a counter that moved backwards reports no change instead of a
// negative share.
func floatDelta(current, previous float64) float64 {
	if current <= previous {
		return 0
	}
	return current - previous
}
