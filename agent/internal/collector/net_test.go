package collector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	gopsnet "github.com/shirou/gopsutil/v4/net"
)

// testClock is the fake clock the network family's tests drive. A rate is a
// difference divided by elapsed time, so every assertion about one depends on
// an exact interval rather than on how long the test itself took.
type testClock struct {
	at time.Time
}

func newTestClock() *testClock {
	return &testClock{at: time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC)}
}

func (c *testClock) now() time.Time { return c.at }

func (c *testClock) advance(d time.Duration) { c.at = c.at.Add(d) }

// counterSource serves a scripted sequence of counter reads — one per call — so
// a test states the exact cumulative values two collections see. The last read
// repeats once the script is exhausted.
type counterSource struct {
	reads [][]gopsnet.IOCountersStat
	err   error
	calls int
}

func (s *counterSource) read(context.Context, bool) ([]gopsnet.IOCountersStat, error) {
	s.calls++
	if s.err != nil {
		return nil, s.err
	}
	if len(s.reads) == 0 {
		return nil, nil
	}
	read := s.reads[0]
	if len(s.reads) > 1 {
		s.reads = s.reads[1:]
	}
	return read, nil
}

func counter(name string, recv, sent, errIn, errOut uint64) gopsnet.IOCountersStat {
	return gopsnet.IOCountersStat{
		Name:      name,
		BytesRecv: recv,
		BytesSent: sent,
		Errin:     errIn,
		Errout:    errOut,
	}
}

// TestCollectNetFirstSampleEmitsNoRate covers plan 0.4.2's rate rule at the
// start of an agent's life: with no baseline there is nothing to subtract from,
// so the cycle records counters and reports no interface at all rather than a
// fabricated zero, and the marshalled family holds neither rate key.
func TestCollectNetFirstSampleEmitsNoRate(t *testing.T) {
	c := &Collector{}
	clock := newTestClock()
	source := &counterSource{reads: [][]gopsnet.IOCountersStat{{
		counter("eth0", 1000, 500, 3, 1),
		counter("lo", 40, 40, 0, 0),
	}}}

	got, err := c.collectNet(context.Background(), source.read, clock.now)
	if err != nil {
		t.Fatalf("collectNet: %v", err)
	}
	if got == nil {
		t.Fatal("collectNet returned a nil slice, want an empty non-nil one")
	}
	if len(got) != 0 {
		t.Fatalf("first sample = %+v, want no interface: there is no baseline to subtract", got)
	}
	encoded, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal first sample: %v", err)
	}
	if string(encoded) != "[]" {
		t.Fatalf("marshal first sample = %s, want []", encoded)
	}
	for _, key := range []string{"recv_bps", "sent_bps"} {
		if strings.Contains(string(encoded), key) {
			t.Errorf("first sample JSON %s carries %q, want neither rate key", encoded, key)
		}
	}

	// The baseline the cycle recorded is what makes the next cycle measurable.
	clock.advance(30 * time.Second)
	source.reads = [][]gopsnet.IOCountersStat{{counter("eth0", 4000, 2000, 3, 1), counter("lo", 40, 40, 0, 0)}}
	got, err = c.collectNet(context.Background(), source.read, clock.now)
	if err != nil {
		t.Fatalf("collectNet second sample: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("second sample = %+v, want one entry per interface with a baseline", got)
	}
}

// TestCollectNetRatesAndErrors pins the arithmetic: 3000 received bytes and
// 1500 sent bytes over 30 s are exactly 100 and 50 bytes per second, and the
// cumulative error counters travel on the same point (plan 0.4.2's inventory).
func TestCollectNetRatesAndErrors(t *testing.T) {
	c := &Collector{}
	clock := newTestClock()
	source := &counterSource{reads: [][]gopsnet.IOCountersStat{
		{counter("eth0", 1000, 500, 0, 0)},
		{counter("eth0", 4000, 2000, 12, 7)},
	}}

	if _, err := c.collectNet(context.Background(), source.read, clock.now); err != nil {
		t.Fatalf("collectNet baseline: %v", err)
	}
	clock.advance(30 * time.Second)
	got, err := c.collectNet(context.Background(), source.read, clock.now)
	if err != nil {
		t.Fatalf("collectNet: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("collectNet = %+v, want one entry", got)
	}
	entry := got[0]
	if entry.Interface != "eth0" {
		t.Errorf("interface = %q, want eth0", entry.Interface)
	}
	if entry.RecvBPS == nil || entry.SentBPS == nil {
		t.Fatalf("rates = (%v, %v), want both measured", entry.RecvBPS, entry.SentBPS)
	}
	if *entry.RecvBPS != 100 {
		t.Errorf("recv_bps = %v, want exactly 100 for 3000 bytes over 30 s", *entry.RecvBPS)
	}
	if *entry.SentBPS != 50 {
		t.Errorf("sent_bps = %v, want exactly 50 for 1500 bytes over 30 s", *entry.SentBPS)
	}
	if entry.RecvErrors != 12 || entry.SentErrors != 7 {
		t.Errorf("errors = (%d, %d), want (12, 7) from Errin and Errout",
			entry.RecvErrors, entry.SentErrors)
	}
}

// TestCollectNetCounterResetIsANewBaseline covers an interface reset: a counter
// that moved backwards reports nothing for that cycle — never a negative rate
// and never a wrapped, absurd one — and the reset value becomes the baseline
// the next cycle measures from.
func TestCollectNetCounterResetIsANewBaseline(t *testing.T) {
	c := &Collector{}
	clock := newTestClock()
	source := &counterSource{reads: [][]gopsnet.IOCountersStat{
		{counter("eth0", 5_000_000, 2_000_000, 0, 0)},
		{counter("eth0", 5_003_000, 2_001_500, 0, 0)},
		{counter("eth0", 100, 50, 1, 0)},      // the driver reloaded: counters restarted
		{counter("eth0", 3_100, 1_550, 1, 0)}, // 3000 and 1500 bytes later
	}}

	if _, err := c.collectNet(context.Background(), source.read, clock.now); err != nil {
		t.Fatalf("collectNet baseline: %v", err)
	}
	clock.advance(30 * time.Second)
	if got, err := c.collectNet(context.Background(), source.read, clock.now); err != nil || len(got) != 1 {
		t.Fatalf("collectNet before the reset = (%+v, %v), want one entry", got, err)
	}

	clock.advance(30 * time.Second)
	got, err := c.collectNet(context.Background(), source.read, clock.now)
	if err != nil {
		t.Fatalf("collectNet at the reset: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("collectNet at the reset = %+v, want no entry: the counter restarted", got)
	}

	clock.advance(30 * time.Second)
	got, err = c.collectNet(context.Background(), source.read, clock.now)
	if err != nil {
		t.Fatalf("collectNet after the reset: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("collectNet after the reset = %+v, want one entry", got)
	}
	if *got[0].RecvBPS != 100 || *got[0].SentBPS != 50 {
		t.Errorf("rates after the reset = (%v, %v), want (100, 50) measured from the reset baseline",
			*got[0].RecvBPS, *got[0].SentBPS)
	}
	if *got[0].RecvBPS < 0 || *got[0].SentBPS < 0 {
		t.Errorf("rates after the reset = (%v, %v), want neither negative", *got[0].RecvBPS, *got[0].SentBPS)
	}
}

// TestCollectNetRateRounding pins the report's float convention: a rate that
// does not divide evenly is rounded to two decimals, the same way every other
// measured float in the report is.
func TestCollectNetRateRounding(t *testing.T) {
	c := &Collector{}
	clock := newTestClock()
	source := &counterSource{reads: [][]gopsnet.IOCountersStat{
		{counter("eth0", 0, 0, 0, 0)},
		{counter("eth0", 1000, 1000, 0, 0)},
	}}
	if _, err := c.collectNet(context.Background(), source.read, clock.now); err != nil {
		t.Fatalf("collectNet baseline: %v", err)
	}
	clock.advance(3 * time.Second)
	got, err := c.collectNet(context.Background(), source.read, clock.now)
	if err != nil {
		t.Fatalf("collectNet: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("collectNet = %+v, want one entry", got)
	}
	if *got[0].RecvBPS != 333.33 {
		t.Errorf("recv_bps = %v, want 333.33: 1000 bytes over 3 s rounded to two decimals", *got[0].RecvBPS)
	}
}

// TestCollectNetClockDidNotAdvance covers the elapsed-time guard: a clock that
// stood still, or stepped backwards, gives no rate rather than an infinite or
// negative one.
func TestCollectNetClockDidNotAdvance(t *testing.T) {
	cases := []struct {
		name   string
		step   time.Duration
		expect bool
	}{
		{name: "standing still", step: 0, expect: false},
		{name: "stepped backwards", step: -5 * time.Second, expect: false},
		{name: "one second", step: time.Second, expect: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := &Collector{}
			clock := newTestClock()
			source := &counterSource{reads: [][]gopsnet.IOCountersStat{
				{counter("eth0", 1000, 1000, 0, 0)},
				{counter("eth0", 4000, 4000, 0, 0)},
			}}
			if _, err := c.collectNet(context.Background(), source.read, clock.now); err != nil {
				t.Fatalf("collectNet baseline: %v", err)
			}
			clock.advance(tc.step)
			got, err := c.collectNet(context.Background(), source.read, clock.now)
			if err != nil {
				t.Fatalf("collectNet: %v", err)
			}
			if emitted := len(got) == 1; emitted != tc.expect {
				t.Fatalf("emitted = %v, want %v (%+v)", emitted, tc.expect, got)
			}
			if tc.expect && *got[0].RecvBPS != 3000 {
				t.Errorf("recv_bps = %v, want 3000 bytes over 1 s", *got[0].RecvBPS)
			}
		})
	}
}

// TestCollectNetSkipsBlankInterfaceName covers a partly readable
// /proc/net/dev: a row with no name is skipped without failing the family, and
// the interfaces beside it are still reported.
func TestCollectNetSkipsBlankInterfaceName(t *testing.T) {
	c := &Collector{}
	clock := newTestClock()
	source := &counterSource{reads: [][]gopsnet.IOCountersStat{
		{counter("", 1, 1, 0, 0), counter("eth0", 1000, 1000, 0, 0)},
		{counter("", 9, 9, 0, 0), counter("eth0", 4000, 1000, 0, 0)},
	}}
	if _, err := c.collectNet(context.Background(), source.read, clock.now); err != nil {
		t.Fatalf("collectNet baseline: %v", err)
	}
	clock.advance(30 * time.Second)
	got, err := c.collectNet(context.Background(), source.read, clock.now)
	if err != nil {
		t.Fatalf("collectNet: %v", err)
	}
	if len(got) != 1 || got[0].Interface != "eth0" {
		t.Fatalf("collectNet = %+v, want eth0 alone", got)
	}
	if _, named := c.netBaseline[""]; named {
		t.Error("netBaseline holds a blank interface name, want it skipped")
	}
}

// TestCollectNetSortsByInterfaceName keeps two reports of an unchanged host
// comparable: interfaces arrive in whatever order the host listed them and are
// reported by name.
func TestCollectNetSortsByInterfaceName(t *testing.T) {
	c := &Collector{}
	clock := newTestClock()
	source := &counterSource{reads: [][]gopsnet.IOCountersStat{
		{counter("eth0", 0, 0, 0, 0), counter("docker0", 0, 0, 0, 0), counter("lo", 0, 0, 0, 0)},
		{counter("eth0", 300, 0, 0, 0), counter("docker0", 600, 0, 0, 0), counter("lo", 900, 0, 0, 0)},
	}}
	if _, err := c.collectNet(context.Background(), source.read, clock.now); err != nil {
		t.Fatalf("collectNet baseline: %v", err)
	}
	clock.advance(30 * time.Second)
	got, err := c.collectNet(context.Background(), source.read, clock.now)
	if err != nil {
		t.Fatalf("collectNet: %v", err)
	}
	names := make([]string, len(got))
	for i, entry := range got {
		names[i] = entry.Interface
	}
	if want := []string{"docker0", "eth0", "lo"}; !slices.Equal(names, want) {
		t.Fatalf("interfaces = %v, want %v sorted by name", names, want)
	}
}

// TestCollectNetSourceFailureKeepsBaseline covers the failure path: the read's
// error is wrapped so the caller can tell the family failed, and the baselines
// are left untouched so the next successful read measures over the whole
// interval rather than from the failed attempt.
func TestCollectNetSourceFailureKeepsBaseline(t *testing.T) {
	c := &Collector{}
	clock := newTestClock()
	boom := errors.New("/proc/net/dev: permission denied")
	source := &counterSource{reads: [][]gopsnet.IOCountersStat{{counter("eth0", 1000, 1000, 0, 0)}}}
	if _, err := c.collectNet(context.Background(), source.read, clock.now); err != nil {
		t.Fatalf("collectNet baseline: %v", err)
	}

	clock.advance(10 * time.Second)
	source.err = boom
	got, err := c.collectNet(context.Background(), source.read, clock.now)
	if err == nil {
		t.Fatal("collectNet with a failing source returned no error")
	}
	if !errors.Is(err, boom) {
		t.Errorf("error = %v, want it to wrap the source's error", err)
	}
	if !strings.Contains(err.Error(), "collect net") {
		t.Errorf("error = %q, want the wrapping to name the family", err)
	}
	if got != nil {
		t.Errorf("collectNet = %+v with a failing source, want nil", got)
	}
	if len(c.netBaseline) != 1 || !c.netBaseline["eth0"].at.Equal(newTestClock().at) {
		t.Errorf("netBaseline = %+v, want eth0's baseline kept from the successful read", c.netBaseline)
	}

	// The next good read measures from the last successful baseline, 30 s back.
	source.err = nil
	clock.advance(20 * time.Second)
	source.reads = [][]gopsnet.IOCountersStat{{counter("eth0", 4000, 1000, 0, 0)}}
	got, err = c.collectNet(context.Background(), source.read, clock.now)
	if err != nil {
		t.Fatalf("collectNet after the failure: %v", err)
	}
	if len(got) != 1 || *got[0].RecvBPS != 100 {
		t.Fatalf("collectNet after the failure = %+v, want 100 bps over the 30 s since the good read", got)
	}
}

// TestCollectNetNilClockUsesCollectorClock keeps the fallback honest: a nil now
// seam falls back to the collector's own clock, which is the injected one.
func TestCollectNetNilClockUsesCollectorClock(t *testing.T) {
	clock := newTestClock()
	c := &Collector{clock: clock.now}
	source := &counterSource{reads: [][]gopsnet.IOCountersStat{
		{counter("eth0", 0, 0, 0, 0)},
		{counter("eth0", 600, 0, 0, 0)},
	}}
	if _, err := c.collectNet(context.Background(), source.read, nil); err != nil {
		t.Fatalf("collectNet baseline: %v", err)
	}
	clock.advance(30 * time.Second)
	got, err := c.collectNet(context.Background(), source.read, nil)
	if err != nil {
		t.Fatalf("collectNet: %v", err)
	}
	if len(got) != 1 || *got[0].RecvBPS != 20 {
		t.Fatalf("collectNet = %+v, want 20 bps from the collector's clock", got)
	}
}

// TestCollectNetCap covers the bounded payload: a host with more interfaces
// than the ceiling reports the first maxReportNetInterfaces by name, so the
// series a host publishes cannot grow with its transient veth pairs.
func TestCollectNetCap(t *testing.T) {
	c := &Collector{}
	clock := newTestClock()
	first := make([]gopsnet.IOCountersStat, 0, maxReportNetInterfaces+8)
	second := make([]gopsnet.IOCountersStat, 0, maxReportNetInterfaces+8)
	for i := range maxReportNetInterfaces + 8 {
		name := fmt.Sprintf("veth%03d", i)
		first = append(first, counter(name, 0, 0, 0, 0))
		second = append(second, counter(name, 300, 0, 0, 0))
	}
	source := &counterSource{reads: [][]gopsnet.IOCountersStat{first, second}}
	if _, err := c.collectNet(context.Background(), source.read, clock.now); err != nil {
		t.Fatalf("collectNet baseline: %v", err)
	}
	clock.advance(30 * time.Second)
	got, err := c.collectNet(context.Background(), source.read, clock.now)
	if err != nil {
		t.Fatalf("collectNet: %v", err)
	}
	if len(got) != maxReportNetInterfaces {
		t.Fatalf("net entries = %d, want the family cut at %d", len(got), maxReportNetInterfaces)
	}
	if got[0].Interface != "veth000" || got[len(got)-1].Interface != "veth063" {
		t.Errorf("first and last = (%q, %q), want veth000 and veth063: the cut keeps the sorted head",
			got[0].Interface, got[len(got)-1].Interface)
	}
}

// TestCollectNetConcurrentCallsStayNonNegative covers the shared baseline map:
// two collections on one Collector take their instants in different orders, and
// neither may report a negative rate. The race detector is what makes this test
// meaningful — it runs under -race in CI.
func TestCollectNetConcurrentCallsStayNonNegative(t *testing.T) {
	c := &Collector{}
	base := time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC)

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(offset int) {
			defer wg.Done()
			at := base.Add(time.Duration(offset) * time.Second)
			source := &counterSource{reads: [][]gopsnet.IOCountersStat{{
				counter("eth0", uint64(1000*(offset+1)), uint64(500*(offset+1)), 0, 0),
			}}}
			for range 50 {
				got, err := c.collectNet(context.Background(), source.read, func() time.Time { return at })
				if err != nil {
					t.Errorf("collectNet: %v", err)
					return
				}
				for _, entry := range got {
					if *entry.RecvBPS < 0 || *entry.SentBPS < 0 {
						t.Errorf("negative rate %+v from concurrent collections", entry)
					}
				}
			}
		}(i)
	}
	wg.Wait()
}

// TestCollectNetEmptyReadIsNotNil covers a host that reported no counters at
// all: the family is an empty list, never nil, so a report marshals it as [].
func TestCollectNetEmptyReadIsNotNil(t *testing.T) {
	c := &Collector{}
	source := &counterSource{}
	got, err := c.collectNet(context.Background(), source.read, newTestClock().now)
	if err != nil {
		t.Fatalf("collectNet: %v", err)
	}
	if got == nil || len(got) != 0 {
		t.Fatalf("collectNet = %#v, want a non-nil empty slice", got)
	}
	if encoded, err := json.Marshal(got); err != nil || string(encoded) != "[]" {
		t.Fatalf("marshal = (%s, %v), want []", encoded, err)
	}
}

// TestNetWireShape pins the JSON one network point carries — the five keys the
// control plane's NetMetrics reads, the two rates as numbers rather than
// strings, and the two error counters as the cumulative integers they are.
func TestNetWireShape(t *testing.T) {
	recv, sent := 100.0, 100.5
	encoded, err := json.Marshal([]Net{{
		Interface:  "eth0",
		RecvBPS:    &recv,
		SentBPS:    &sent,
		RecvErrors: 3,
		SentErrors: 1,
	}})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	t.Logf("net point JSON: %s", encoded)

	var points []map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &points); err != nil {
		t.Fatalf("unmarshal %s: %v", encoded, err)
	}
	if len(points) != 1 {
		t.Fatalf("points = %d, want 1", len(points))
	}
	keys := make([]string, 0, len(points[0]))
	for key := range points[0] {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	want := []string{"interface", "recv_bps", "recv_errors", "sent_bps", "sent_errors"}
	if !slices.Equal(keys, want) {
		t.Errorf("keys = %v, want exactly %v", keys, want)
	}

	for key, expected := range map[string]float64{"recv_bps": 100, "sent_bps": 100.5} {
		raw := points[0][key]
		var number float64
		if err := json.Unmarshal(raw, &number); err != nil {
			t.Errorf("%s = %s, want a JSON number: %v", key, raw, err)
			continue
		}
		if number != expected {
			t.Errorf("%s = %v, want %v", key, number, expected)
		}
		if strings.HasPrefix(string(raw), `"`) {
			t.Errorf("%s = %s, want a number and never a quoted string", key, raw)
		}
	}
}

// TestNetOmitsUnmeasuredRates covers the asymmetry the type declares: the two
// rates are pointers behind omitempty because a rate can be unmeasurable,
// while the cumulative error counters need no baseline and are always present.
//
// collectNet does not emit such a point — the control plane's NetMetrics
// declares recv_bps and sent_bps required, so a point without them would fail
// report validation and cost the whole report — but the type keeps the
// distinction expressible, and this pins what it marshals.
func TestNetOmitsUnmeasuredRates(t *testing.T) {
	encoded, err := json.Marshal([]Net{{Interface: "eth0", RecvErrors: 3, SentErrors: 1}})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	t.Logf("net point JSON without rates: %s", encoded)

	var points []map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &points); err != nil {
		t.Fatalf("unmarshal %s: %v", encoded, err)
	}
	keys := make([]string, 0, len(points[0]))
	for key := range points[0] {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	want := []string{"interface", "recv_errors", "sent_errors"}
	if !slices.Equal(keys, want) {
		t.Errorf("keys = %v, want %v: the rates absent and both error counters present", keys, want)
	}
	for _, key := range []string{"recv_bps", "sent_bps"} {
		if _, present := points[0][key]; present {
			t.Errorf("%s is present in %s, want it omitted when unmeasured", key, encoded)
		}
	}
}

// interfaceSource serves one scripted interface read.
type interfaceSource struct {
	stats gopsnet.InterfaceStatList
	err   error
}

func (s interfaceSource) read(context.Context) (gopsnet.InterfaceStatList, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.stats, nil
}

// TestCollectInterfaces covers the inventory array plan 0.4.2 asks for: one
// entry per interface, sorted by name, with the hardware address, the
// addresses split by family and the link state — including an interface with
// no hardware address, which keeps its entry.
func TestCollectInterfaces(t *testing.T) {
	c := &Collector{}
	source := interfaceSource{stats: gopsnet.InterfaceStatList{
		{
			Name:         "eth0",
			HardwareAddr: "02:42:ac:11:00:02",
			Flags:        []string{"up", "broadcast"},
			Addrs: gopsnet.InterfaceAddrList{
				{Addr: "172.17.0.2/16"},
				{Addr: "fe80::42:acff:fe11:2%eth0/64"},
				{Addr: "not-an-address"},
			},
		},
		{
			Name:  "lo",
			Flags: []string{"up", "loopback"},
			Addrs: gopsnet.InterfaceAddrList{{Addr: "127.0.0.1/8"}, {Addr: "::1/128"}},
		},
		{Name: "wg0", Flags: []string{"noarp"}},
		{
			Name:         "docker0",
			HardwareAddr: "02:42:00:00:00:01",
			Flags:        []string{"up"},
			Addrs:        gopsnet.InterfaceAddrList{{Addr: "::ffff:10.0.0.1/24"}},
		},
	}}

	got, err := c.collectInterfaces(context.Background(), source.read)
	if err != nil {
		t.Fatalf("collectInterfaces: %v", err)
	}
	names := make([]string, len(got))
	for i, entry := range got {
		names[i] = entry.Name
	}
	if want := []string{"docker0", "eth0", "lo", "wg0"}; !slices.Equal(names, want) {
		t.Fatalf("names = %v, want %v sorted by name", names, want)
	}
	byName := make(map[string]Interface, len(got))
	for _, entry := range got {
		byName[entry.Name] = entry
	}

	eth0 := byName["eth0"]
	if eth0.MAC != "02:42:ac:11:00:02" {
		t.Errorf("eth0 mac = %q, want the address the source printed", eth0.MAC)
	}
	if want := []string{"172.17.0.2", "fe80::42:acff:fe11:2"}; !slices.Equal(eth0.Addresses, want) {
		t.Errorf("eth0 addresses = %v, want %v with prefix, zone and unparseable entries dropped",
			eth0.Addresses, want)
	}
	if want := []string{"172.17.0.2"}; !slices.Equal(eth0.IPv4, want) {
		t.Errorf("eth0 ipv4 = %v, want %v", eth0.IPv4, want)
	}
	if want := []string{"fe80::42:acff:fe11:2"}; !slices.Equal(eth0.IPv6, want) {
		t.Errorf("eth0 ipv6 = %v, want %v", eth0.IPv6, want)
	}
	if !eth0.Up {
		t.Error("eth0 up = false, want true from the up flag")
	}

	lo := byName["lo"]
	if lo.MAC != "" {
		t.Errorf("lo mac = %q, want empty: loopback has no hardware address", lo.MAC)
	}
	if want := []string{"127.0.0.1"}; !slices.Equal(lo.IPv4, want) {
		t.Errorf("lo ipv4 = %v, want %v", lo.IPv4, want)
	}
	if want := []string{"::1"}; !slices.Equal(lo.IPv6, want) {
		t.Errorf("lo ipv6 = %v, want %v", lo.IPv6, want)
	}

	docker0 := byName["docker0"]
	if want := []string{"10.0.0.1"}; !slices.Equal(docker0.IPv4, want) {
		t.Errorf("docker0 ipv4 = %v, want %v: an IPv4-mapped address unmaps to its IPv4 host",
			docker0.IPv4, want)
	}
	if len(docker0.IPv6) != 0 {
		t.Errorf("docker0 ipv6 = %v, want none for an IPv4-mapped address", docker0.IPv6)
	}

	wg0 := byName["wg0"]
	if wg0.Up {
		t.Error("wg0 up = true, want false: its flags carry no up")
	}
	if wg0.Addresses == nil || wg0.IPv4 == nil || wg0.IPv6 == nil {
		t.Errorf("wg0 address slices = (%v, %v, %v), want empty slices and never nil",
			wg0.Addresses, wg0.IPv4, wg0.IPv6)
	}
	encoded, err := json.Marshal(wg0)
	if err != nil {
		t.Fatalf("marshal wg0: %v", err)
	}
	for _, key := range []string{`"addresses":[]`, `"ipv4":[]`, `"ipv6":[]`} {
		if !strings.Contains(string(encoded), key) {
			t.Errorf("wg0 JSON = %s, want %s rather than null", encoded, key)
		}
	}
}

// TestCollectInterfacesFailureAndEmpty covers the two ends of the family: a
// failing source wraps its error and reports nothing, and an empty read is an
// empty non-nil list rather than nil.
func TestCollectInterfacesFailureAndEmpty(t *testing.T) {
	c := &Collector{}

	boom := errors.New("netlink: no such device")
	got, err := c.collectInterfaces(context.Background(), interfaceSource{err: boom}.read)
	if err == nil {
		t.Fatal("collectInterfaces with a failing source returned no error")
	}
	if !errors.Is(err, boom) {
		t.Errorf("error = %v, want it to wrap the source's error", err)
	}
	if !strings.Contains(err.Error(), "collect interfaces") {
		t.Errorf("error = %q, want the wrapping to name the family", err)
	}
	if got != nil {
		t.Errorf("collectInterfaces = %+v with a failing source, want nil", got)
	}

	empty, err := c.collectInterfaces(context.Background(), interfaceSource{}.read)
	if err != nil {
		t.Fatalf("collectInterfaces with no interfaces: %v", err)
	}
	if empty == nil || len(empty) != 0 {
		t.Fatalf("collectInterfaces = %#v, want a non-nil empty slice", empty)
	}
}

// TestCollectInterfacesCap covers the bounded payload: a host with more
// interfaces than the ceiling reports the first maxReportInterfaces by name.
func TestCollectInterfacesCap(t *testing.T) {
	c := &Collector{}
	stats := make(gopsnet.InterfaceStatList, 0, maxReportInterfaces+8)
	for i := range maxReportInterfaces + 8 {
		stats = append(stats, gopsnet.InterfaceStat{Name: fmt.Sprintf("veth%03d", i), Flags: []string{"up"}})
	}
	got, err := c.collectInterfaces(context.Background(), interfaceSource{stats: stats}.read)
	if err != nil {
		t.Fatalf("collectInterfaces: %v", err)
	}
	if len(got) != maxReportInterfaces {
		t.Fatalf("interfaces = %d, want the list cut at %d", len(got), maxReportInterfaces)
	}
	if got[0].Name != "veth000" || got[len(got)-1].Name != "veth063" {
		t.Errorf("first and last = (%q, %q), want veth000 and veth063: the cut keeps the sorted head",
			got[0].Name, got[len(got)-1].Name)
	}
}
