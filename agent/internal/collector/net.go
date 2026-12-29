package collector

import (
	"context"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"time"

	gopsnet "github.com/shirou/gopsutil/v4/net"
)

// netBaselineSample is one interface's cumulative byte counters at the moment
// the previous collection read them, kept so the next collection can turn two
// monotonic counters into the rates plan 0.4.2 asks for.
//
// The map of them lives on the Collector as netBaseline under the collector
// mutex, and is rebuilt from each successful counter read so an interface that
// disappeared (a veth torn down between two reports) takes its baseline with
// it: the state is bounded by the host's interface count and never accumulates
// dead NICs.
type netBaselineSample struct {
	at   time.Time
	recv uint64
	sent uint64
}

// collectNet turns the host's cumulative per-interface byte counters into the
// network family of plan 0.4.2: recv_bps and sent_bps in bytes per second,
// averaged over the interval since the previous collection, beside the
// cumulative error counters.
//
// A rate is a difference between two reads of a counter that only ever grows,
// so three cases have nothing to state and emit no point for that interface
// rather than a fabricated one:
//
//   - The first collection after the agent starts has no baseline to subtract
//     from. It records one. A rate needs two observations, and a
//     counter-since-boot average would be a different measurement from the one
//     every later report carries.
//   - A counter that moved backwards is an interface reset — a reboot, a driver
//     reload, a NIC recreated with the same name. The new value is stored as
//     the baseline and no rate is emitted: a negative rate would fail the
//     control plane's own validation, and an "absurd" one built from a
//     wrapped difference would land in InfluxDB and corrupt every average
//     computed over the series.
//   - A clock that did not advance leaves no elapsed time to divide by.
//
// Emitting no point at all, rather than a point with a null rate, is what the
// control plane's contract requires: backend/app/schemas/agent.py declares
// NetMetrics.recv_bps and NetMetrics.sent_bps as required floats, and
// app/services/ingest.py sums them over the family. A point missing either key
// fails report validation with 422, which internal/reporter classifies as a
// permanent rejection — the whole report would be dropped, taking CPU, memory
// and disk with it, to avoid one absent measurement. Net's optional rate
// pointers stay as declared: they are what makes an unmeasured rate expressible
// in the type, and each emitted point fills both.
//
// The elapsed time is measured on the host's own clock between the two
// collections — time.Time.Sub, which uses the monotonic reading when there is
// one — and never assumed to be the configured interval: a collection delayed
// by a slow disk or a busy host must not inflate the rate for the bytes that
// actually flowed.
//
// ioCounters is a seam rather than a direct gopsutil call so tests can drive
// exact counter pairs and a fake clock, and now is the other half of that seam.
// The gopsutil network package shadows the standard library's net, so it is
// imported as gopsnet here and throughout this package; address parsing uses
// net/netip, which nothing shadows.
func (c *Collector) collectNet(
	ctx context.Context,
	ioCounters func(context.Context, bool) ([]gopsnet.IOCountersStat, error),
	now func() time.Time,
) ([]Net, error) {
	stats, err := ioCounters(ctx, true)
	if err != nil {
		// The baselines are left exactly as they were: a read that failed says
		// nothing about the counters, and the next successful read measures
		// against the last one that worked.
		return nil, fmt.Errorf("collect net: %w", err)
	}
	if now == nil {
		// A hand-built Collector in a test may leave the seam nil; falling
		// back to the collector's own clock keeps the injected clock in charge
		// instead of reaching for the wall clock here.
		now = c.now
	}

	c.mu.Lock()
	// The clock is read under the mutex so two concurrent collections cannot
	// take their instants in one order and their baselines in another, which
	// would measure a negative interval.
	moment := now()
	previous := c.netBaseline
	next := make(map[string]netBaselineSample, len(stats))
	out := make([]Net, 0, len(stats))
	for _, stat := range stats {
		if stat.Name == "" {
			// gopsutil can hand back a blank row when /proc/net/dev is only
			// partly readable. It names no interface, so it is neither an
			// error nor a series; skipping it keeps the report comparable
			// between cycles.
			continue
		}
		next[stat.Name] = netBaselineSample{at: moment, recv: stat.BytesRecv, sent: stat.BytesSent}
		base, seen := previous[stat.Name]
		if !seen {
			continue
		}
		elapsed := moment.Sub(base.at)
		recv, recvOK := counterRate(stat.BytesRecv, base.recv, elapsed)
		sent, sentOK := counterRate(stat.BytesSent, base.sent, elapsed)
		if !recvOK || !sentOK {
			// One counter resetting is enough to say the interface's history
			// broke this cycle; both rates are reported or neither is, because
			// a point states the interface's throughput over the interval.
			continue
		}
		out = append(out, Net{
			Interface: stat.Name,
			RecvBPS:   &recv,
			SentBPS:   &sent,
			// The error counters are cumulative since boot and need no
			// baseline of their own: the control plane reads their delta.
			RecvErrors: stat.Errin,
			SentErrors: stat.Errout,
		})
	}
	c.netBaseline = next
	c.mu.Unlock()

	slices.SortFunc(out, func(a, b Net) int { return strings.Compare(a.Interface, b.Interface) })
	if len(out) > maxReportNetInterfaces {
		out = out[:maxReportNetInterfaces]
	}
	return out, nil
}

// counterRate is the per-second rate of one cumulative counter over the time
// between two reads, and whether a rate can be stated at all.
//
// A counter below its baseline is a reset, and an elapsed time of zero or less
// is a clock that did not advance (or stepped backwards on a host without a
// monotonic reading): both have no rate to report, and neither is an error —
// the caller records the new baseline and emits no point for the cycle.
//
// A measured rate is rounded the way every other float in the report is
// (nonNegativeRate): two decimals keep the payload small and the arithmetic
// reproducible between two hosts under identical traffic.
func counterRate(current, previous uint64, elapsed time.Duration) (float64, bool) {
	if elapsed <= 0 || current < previous {
		return 0, false
	}
	return nonNegativeRate(float64(current-previous) / elapsed.Seconds()), true
}

// collectInterfaces turns gopsutil's interface list into the inventory's
// interfaces array — plan 0.4.2's "network interfaces with MAC, IPv4 and IPv6
// addresses and up/down state".
//
// This is a different array from the metrics family collectNet fills:
// inventory.interfaces[] is what the topology map resolves hosts by (plan
// 0.4.8), so it carries every address the interface holds, while
// metrics.net[] carries one series per interface name. The two are collected
// from separate reads so that a failure of one leaves the other intact.
//
// The addresses are filled from one pass into all three views the payload
// carries: Addresses (the backend's contract, matched literally against a
// connection's remote address), and the per-family IPv4 and IPv6 slices plan
// 0.4.2 describes. One pass is what keeps the three from disagreeing.
//
// An address that cannot be parsed as an IP literal is dropped: an entry no
// consumer can match against a connection is worse than its absence. An
// interface with no hardware address — loopback, a tunnel — keeps its entry
// with an empty MAC, and the list is sorted by name and cut at
// maxReportInterfaces so the payload stays bounded and comparable between
// reports.
//
// ifaces is a seam for the same reason ioCounters is: the signature takes
// gopsutil's own InterfaceStatList because that is what InterfacesWithContext
// returns, and a named slice type is not assignable to []InterfaceStat.
func (c *Collector) collectInterfaces(
	ctx context.Context,
	ifaces func(context.Context) (gopsnet.InterfaceStatList, error),
) ([]Interface, error) {
	stats, err := ifaces(ctx)
	if err != nil {
		return nil, fmt.Errorf("collect interfaces: %w", err)
	}
	out := make([]Interface, 0, len(stats))
	for _, stat := range stats {
		entry := Interface{
			Name: stat.Name,
			MAC:  stat.HardwareAddr,
			// Empty rather than nil, so "no address" marshals as [] and never
			// as null.
			Addresses: []string{},
			IPv4:      []string{},
			IPv6:      []string{},
			Up:        slices.Contains(stat.Flags, interfaceUpFlag),
		}
		for _, addr := range stat.Addrs {
			literal, family := interfaceAddrLiteral(addr.Addr)
			if literal == "" {
				continue
			}
			entry.Addresses = append(entry.Addresses, literal)
			if family == 4 {
				entry.IPv4 = append(entry.IPv4, literal)
			} else {
				entry.IPv6 = append(entry.IPv6, literal)
			}
		}
		out = append(out, entry)
	}
	slices.SortFunc(out, func(a, b Interface) int { return strings.Compare(a.Name, b.Name) })
	if len(out) > maxReportInterfaces {
		out = out[:maxReportInterfaces]
	}
	return out, nil
}

// interfaceAddrLiteral turns one address as the standard library prints it
// ("192.168.1.5/24", "fe80::1%eth0/64") into the bare literal the report
// carries — plan 0.4.2 stores addresses unscoped — together with the address
// family it belongs to.
//
// The prefix length and the zone are stripped because a connection's remote
// address carries neither, so a scoped form would never match the peer the
// topology map is trying to resolve. An IPv4-mapped IPv6 address is unmapped
// first for the same reason: the peer's address resolves to the IPv4 host.
func interfaceAddrLiteral(raw string) (string, int) {
	literal := raw
	if i := strings.IndexByte(literal, '/'); i >= 0 {
		literal = literal[:i]
	}
	addr, err := netip.ParseAddr(literal)
	if err != nil {
		return "", 0
	}
	addr = addr.WithZone("")
	if addr.Is4In6() {
		addr = addr.Unmap()
	}
	if addr.Is4() {
		return addr.String(), 4
	}
	return addr.String(), 6
}
