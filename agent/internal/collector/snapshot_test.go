package collector

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fleetview/fleetview/agent/internal/config"
	"github.com/fleetview/fleetview/agent/internal/docker"
	"github.com/fleetview/fleetview/agent/internal/probe"
)

// TestIsSandboxListener pins the loopback rule shared with the backend's
// service discovery: only Docker's non-canonical loopback sockets are the
// host's sandbox, and every other address — including one that cannot be
// parsed — is left for attribution.
func TestIsSandboxListener(t *testing.T) {
	cases := []struct {
		name    string
		address string
		want    bool
	}{
		{name: "docker resolver", address: "127.0.0.11", want: true},
		{name: "other loopback", address: "127.0.0.2", want: true},
		{name: "ipv4-mapped loopback", address: "::ffff:127.0.0.11", want: true},
		{name: "loopback with prefix", address: "127.0.0.11/8", want: true},
		{name: "loopback with zone", address: "127.0.0.11%eth0", want: true},
		{name: "canonical ipv4 loopback", address: "127.0.0.1", want: false},
		{name: "canonical ipv6 loopback", address: "::1", want: false},
		{name: "mapped canonical loopback", address: "::ffff:127.0.0.1", want: false},
		{name: "wildcard", address: "0.0.0.0", want: false},
		{name: "interface address", address: "10.0.0.5", want: false},
		{name: "link-local with zone", address: "fe80::1%eth0", want: false},
		{name: "unparseable", address: "not-an-address", want: false},
		{name: "empty", address: "", want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			port := ListeningPort{Protocol: "tcp", Address: tc.address, Port: 8080}
			if got := isSandboxListener(port); got != tc.want {
				t.Errorf("isSandboxListener(%q) = %v, want %v", tc.address, got, tc.want)
			}
		})
	}
}

// TestInferServicesSkipsSandboxListenersAndAttributesCataloguePorts covers the
// simulated host's shape: nginx binds 8080 as root and redis 6379 on loopback,
// so as an unprivileged agent it cannot name either socket's owner, and Docker's
// embedded resolver holds a UDP and a TCP socket on 127.0.0.11. nginx's port
// comes from the catalogue and the resolver sockets produce no generic row.
func TestInferServicesSkipsSandboxListenersAndAttributesCataloguePorts(t *testing.T) {
	c := &Collector{
		probe: func(_ context.Context, checks []probe.Check) []probe.Result {
			results := make([]probe.Result, len(checks))
			for i, check := range checks {
				results[i] = probe.Result{Name: check.Name, Status: probe.StatusOK}
			}
			return results
		},
		clock: func() time.Time { return time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC) },
	}
	inv := &Inventory{
		Systemd:   false,
		Processes: []Process{{PID: 21, Name: "nginx"}, {PID: 55, Name: "redis-server"}},
		ListeningPorts: []ListeningPort{
			{Protocol: "tcp", Address: "0.0.0.0", Port: 8080},
			{Protocol: "tcp", Address: "127.0.0.1", Port: 6379},
			{Protocol: "udp", Address: "127.0.0.11", Port: 35041},
			{Protocol: "tcp", Address: "127.0.0.11", Port: 46713},
		},
	}

	services := c.inferServices(context.Background(), inv)

	if len(services) != 2 {
		t.Fatalf("inferServices = %+v, want exactly nginx and redis and no generic row", services)
	}
	bySignature := make(map[string]Service, len(services))
	for _, service := range services {
		bySignature[service.Signature] = service
	}
	nginx, ok := bySignature["nginx"]
	if !ok {
		t.Fatalf("inferServices = %+v, want an nginx row", services)
	}
	if !slices.Equal(nginx.Ports, []int{8080}) {
		t.Errorf("nginx ports = %v, want [8080] from the catalogue", nginx.Ports)
	}
	if nginx.State != "active" {
		t.Errorf("nginx state = %q, want active", nginx.State)
	}
	redis, ok := bySignature["redis"]
	if !ok {
		t.Fatalf("inferServices = %+v, want a redis row", services)
	}
	if !slices.Equal(redis.Ports, []int{6379}) {
		t.Errorf("redis ports = %v, want [6379]", redis.Ports)
	}
	if _, generic := bySignature[serviceSignatureGeneric]; generic {
		t.Errorf("inferServices reported a generic row for the sandbox resolver: %+v", services)
	}
}

// ---------------------------------------------------------------------------
// One report, end to end: the assembly, the wire contract and the degradation
// rules (plan 0.4.2, 0.3.3, 0.7.1)
// ---------------------------------------------------------------------------

// The numbers the snapshot tests drive by. report_interval is plan 0.1.1's
// 30 seconds, so a report's interval_seconds is that value made observable in
// the payload rather than read back off the configuration that asked for it.
//
// The tick wait is how long a test lets the host's own CPU and network counters
// advance between two collections: both families are differences between two
// reads of a counter the kernel owns, so they have no seam to fake and a real
// pair of reads is the only honest source. The attempt bound keeps that robust
// on a loaded build host — a cycle that saw no tick tries again instead of
// turning into a flake.
const (
	snapshotReportInterval  = 30 * time.Second
	snapshotTickWait        = 50 * time.Millisecond
	snapshotCollectAttempts = 8

	// snapshotCancelOnRead is the clock read at which the mid-collection
	// cancellation test cancels its context. Collect reads the clock once for
	// collected_at (snapshot.go) and once inside the network family (net.go),
	// so the second read falls between the metric families and the inventory
	// lists — the one place a partial snapshot is observable.
	snapshotCancelOnRead = 2
)

// snapshotTimestamp is plan 0.4.2's timestamp shape: RFC 3339 in UTC with no
// fractional part ("2026-05-04T10:15:30Z"). The control plane parses these two
// fields as UTC datetimes, so a stray nanosecond is a contract break and not a
// formatting preference.
var snapshotTimestamp = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$`)

// snapshotLogLine is the one line the configuration's first log source holds, so
// the inventory's size for that source is a number the test states.
const snapshotLogLine = "2026-05-04T10:15:30Z info fleetview agent started\n"

// snapshotTestInstant is the sample instant every injected clock here starts at:
// plan 0.4.2's own "2026-05-04T10:15:30Z" plus a sub-second part, so that
// Collect's truncation is visible in the assertion rather than assumed.
func snapshotTestInstant() time.Time {
	return time.Date(2026, 5, 4, 10, 15, 30, 987654321, time.UTC)
}

// snapshotTestConfig is the configuration every test in this section runs,
// built in code rather than loaded from YAML: the values under test are
// structural (an interval, two log sources, two checks) and a fixture file
// would add the decoder's failure modes to each assertion.
//
// It returns the two log-source paths so a test asserts the inventory against
// the files it wrote. The first source exists with known content; the second
// does not, which is the "configured but not readable yet" case collectLogSources
// keeps in the inventory with a zero size and inode rather than dropping.
//
// The two service checks are the deterministic half of the services section: a
// process check naming nginx and a tcp check on redis's port each create their
// catalogue row on any host, whatever the host happens to be running, so the
// services assertions do not depend on what listens in the test container.
func snapshotTestConfig(t *testing.T) (*config.Config, []string) {
	t.Helper()
	dir := t.TempDir()
	present := filepath.Join(dir, "app.log")
	missing := filepath.Join(dir, "access.log")
	if err := os.WriteFile(present, []byte(snapshotLogLine), 0o600); err != nil {
		t.Fatalf("write %s: %v", present, err)
	}
	cfg := &config.Config{
		BackendURL:     "https://fleetview.internal:8000",
		HostID:         "01JQ8Z6T9K4M2X5V7B1C3D5E7F",
		TokenFile:      filepath.Join(dir, "agent.token"),
		ReportInterval: config.Duration(snapshotReportInterval),
		StateDir:       filepath.Join(dir, "state"),
		SpoolMaxBytes:  config.MinSpoolMaxBytes,
		LogSources: []config.LogSource{
			{ID: "101", Path: present, AllowedRoots: []string{dir}},
			{ID: "102", Path: missing, AllowedRoots: []string{dir}},
		},
		ServiceChecks: []config.ServiceCheck{
			{ID: "1", Name: "nginx-process", Kind: probe.KindProcess, Target: "nginx"},
			{ID: "2", Name: "redis-tcp", Kind: probe.KindTCP, Target: "127.0.0.1", Port: 6379},
		},
		Docker: config.Docker{SocketPath: config.DefaultDockerSocketPath},
	}
	return cfg, []string{present, missing}
}

// downProbe answers every health check as down without touching the network: a
// host whose services do not answer is the shape the degradation tests need,
// and dialling anything from a unit test would be a port of its own.
func downProbe(_ context.Context, checks []probe.Check) []probe.Result {
	results := make([]probe.Result, len(checks))
	for i, check := range checks {
		results[i] = probe.Result{
			Name:      check.Name,
			Status:    probe.StatusDown,
			LatencyMS: 2000,
			Detail:    "connection_refused",
		}
	}
	return results
}

// cpuTotal sums the five CPU shares, which partition the interval and so come to
// 100 whenever the family was measured. It is the one figure that separates a
// real reading from the zero a first collection carries for want of a baseline.
func cpuTotal(cpu CPU) float64 {
	return cpu.UsageUser + cpu.UsageSystem + cpu.UsageIdle + cpu.UsageIowait + cpu.UsageSteal
}

// collectMeasured runs the two collections a rate needs: the first records the
// collector's CPU and network baselines, and the second states a share and a
// throughput measured against them. It advances the injected clock by one report
// interval per attempt, so the elapsed time is a number the test chose, and
// returns the first snapshot whose CPU and network families carry measurements.
//
// It returns the error rather than failing the test, because the error is itself
// an assertion in the degradation subtests: Collect must answer nil for a host
// whose Docker daemon, systemctl or health checks are gone (plan 0.3.3).
func collectMeasured(c *Collector, clock *advancingClock) (Snapshot, error) {
	if _, err := c.Collect(context.Background()); err != nil {
		return Snapshot{}, err
	}
	var snap Snapshot
	for range snapshotCollectAttempts {
		time.Sleep(snapshotTickWait)
		clock.Advance(snapshotReportInterval)
		next, err := c.Collect(context.Background())
		if err != nil {
			return Snapshot{}, err
		}
		snap = next
		if cpuTotal(snap.Metrics.Cpu) > 0 && len(snap.Metrics.Net) > 0 {
			return snap, nil
		}
	}
	return snap, nil
}

// assertReportIsStillUseful is the headline assertion of plan 0.3.3 and of this
// package's degradation rule: a section that fails takes only itself with it, so
// the four metric families and the host's identity are still in the report.
func assertReportIsStillUseful(t *testing.T, snap Snapshot) {
	t.Helper()
	if snap.Inventory.Hostname == "" {
		t.Error("inventory.hostname is empty, want the host's name despite the degraded section")
	}
	if got := cpuTotal(snap.Metrics.Cpu); got <= 0 {
		t.Errorf("metrics.cpu = %+v, want a measured share despite the degraded section", snap.Metrics.Cpu)
	}
	if snap.Metrics.Mem.TotalBytes == 0 {
		t.Errorf("metrics.mem = %+v, want the host's memory despite the degraded section", snap.Metrics.Mem)
	}
	if len(snap.Metrics.Disk) == 0 {
		t.Error("metrics.disk is empty, want at least one filesystem despite the degraded section")
	}
	if len(snap.Metrics.Net) == 0 {
		t.Error("metrics.net is empty, want at least one interface despite the degraded section")
	}
}

// decodeReport marshals a snapshot and decodes it back into the generic shape a
// reader of the wire sees, so the assertions below compare JSON keys and JSON
// values rather than Go field names — which is the only form the control plane's
// pydantic models ever read.
func decodeReport(t *testing.T, snap Snapshot) (map[string]any, []byte) {
	t.Helper()
	payload, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("json.Marshal(report): %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("json.Unmarshal(report): %v", err)
	}
	return decoded, payload
}

// objectAt returns the JSON object under key.
func objectAt(t *testing.T, parent map[string]any, key string) map[string]any {
	t.Helper()
	value, ok := parent[key]
	if !ok {
		t.Fatalf("payload has no %q key", key)
	}
	object, ok := value.(map[string]any)
	if !ok {
		t.Fatalf("payload[%q] = %#v, want a JSON object", key, value)
	}
	return object
}

// arrayAt returns the JSON array under key, so a null or a bare scalar fails
// with the value in hand.
func arrayAt(t *testing.T, parent map[string]any, key string) []any {
	t.Helper()
	value, ok := parent[key]
	if !ok {
		t.Fatalf("payload has no %q key", key)
	}
	array, ok := value.([]any)
	if !ok {
		t.Fatalf("payload[%q] = %#v, want a JSON array", key, value)
	}
	return array
}

// firstObject returns the first element of the JSON array under key.
func firstObject(t *testing.T, parent map[string]any, key string) map[string]any {
	t.Helper()
	array := arrayAt(t, parent, key)
	if len(array) == 0 {
		t.Fatalf("payload[%q] = [], want at least one element", key)
	}
	object, ok := array[0].(map[string]any)
	if !ok {
		t.Fatalf("payload[%q][0] = %#v, want a JSON object", key, array[0])
	}
	return object
}

// assertKeys compares an object's key set with the exact set the given path
// carries. It reports the difference in both directions: a missing key is a
// value the backend never reads back, and an extra one is a field the payload
// grew without the contract growing with it.
func assertKeys(t *testing.T, path string, object map[string]any, want ...string) {
	t.Helper()
	got := sortedKeys(object)
	slices.Sort(want)
	if slices.Equal(got, want) {
		return
	}
	var missing, extra []string
	for _, key := range want {
		if _, ok := object[key]; !ok {
			missing = append(missing, key)
		}
	}
	for _, key := range got {
		if !slices.Contains(want, key) {
			extra = append(extra, key)
		}
	}
	t.Errorf("%s keys = %v, want %v (missing %v, unexpected %v)", path, got, want, missing, extra)
}

// assertTimestamp holds one of the payload's timestamp fields to plan 0.4.2's
// shape: RFC 3339, UTC, whole seconds.
func assertTimestamp(t *testing.T, path string, value any) {
	t.Helper()
	text, ok := value.(string)
	if !ok {
		t.Errorf("%s = %#v, want an RFC 3339 timestamp string", path, value)
		return
	}
	if !snapshotTimestamp.MatchString(text) {
		t.Errorf("%s = %q, want YYYY-MM-DDTHH:MM:SSZ (plan 0.4.2)", path, text)
	}
}

// fullyPopulatedSnapshot is one report with every field of plan 0.4.2's payload
// set, so the key-set assertions see every key that can ever travel. The values
// are the plan's own example values, which makes the payload the wire-contract
// test prints comparable with the plan by eye.
func fullyPopulatedSnapshot() Snapshot {
	recvBPS := 1827341.5
	sentBPS := 923004.2
	return Snapshot{
		SchemaVersion:   1,
		HostID:          "01JQ8Z6T9K4M2X5V7B1C3D5E7F",
		Sequence:        1842,
		ClockOffsetMS:   42,
		AgentVersion:    "1.0.0",
		CollectedAt:     time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC),
		IntervalSeconds: 30,
		Metrics: Metrics{
			Cpu: CPU{UsageUser: 41.2, UsageSystem: 12.7, UsageIdle: 44.9, UsageIowait: 1.1},
			Mem: Mem{
				UsedPercent:     63.4,
				UsedBytes:       4257218560,
				AvailableBytes:  2458353664,
				TotalBytes:      8323203072,
				CachedBytes:     1752207360,
				SwapUsedPercent: 2.0,
			},
			Disk: []Disk{{
				Device:      "/dev/vda1",
				Path:        "/",
				Fstype:      "ext4",
				UsedPercent: 71.8,
				UsedBytes:   26843545600,
				FreeBytes:   10737418240,
				TotalBytes:  40265318400,
				InodesFree:  1183422,
			}},
			Net: []Net{{
				Interface: "eth0",
				RecvBPS:   &recvBPS,
				SentBPS:   &sentBPS,
			}},
		},
		Inventory: Inventory{
			Hostname:      "web-1",
			FQDN:          "web-1.eu-west-1.internal",
			OS:            "Debian GNU/Linux 13 (trixie)",
			Kernel:        "6.12.9-amd64",
			Arch:          "amd64",
			BootTime:      time.Date(2026, 4, 28, 3, 11, 2, 0, time.UTC),
			UptimeSeconds: 546268,
			Load1:         1.42,
			Load5:         1.18,
			Load15:        0.96,
			Interfaces: []Interface{{
				Name:      "eth0",
				MAC:       "02:42:ac:11:00:02",
				Addresses: []string{"172.17.0.2"},
				IPv4:      []string{"172.17.0.2"},
				IPv6:      []string{},
				Up:        true,
			}},
			ListeningPorts: []ListeningPort{{
				Protocol:    "tcp",
				Address:     "0.0.0.0",
				Port:        80,
				PID:         21,
				ProcessName: "nginx",
			}},
			Connections: []Connection{{
				Protocol:      "tcp",
				LocalAddress:  "172.17.0.2",
				LocalPort:     51234,
				RemoteAddress: "10.0.0.5",
				RemotePort:    5432,
				State:         "ESTABLISHED",
				PID:           55,
				ProcessName:   "app",
			}},
			Processes: []Process{{
				PID:        21,
				PPID:       1,
				Name:       "nginx",
				User:       "www-data",
				CPUPercent: 0.4,
				RSSBytes:   4325376,
				StartTime:  time.Date(2026, 5, 4, 9, 0, 0, 0, time.UTC),
				// The SHA-256 of an argv, never the argv itself (plan 0.4.2).
				CmdlineHash: "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
			}},
			Units: []Unit{{Name: "nginx.service", ActiveState: "active", SubState: "running", Enabled: true}},
			Containers: []Container{{
				ID:             "a1b2c3d4e5f6",
				Name:           "web",
				Image:          "nginx:1.29",
				ImageDigest:    "sha256:0000000000000000000000000000000000000000000000000000000000000000",
				State:          "running",
				Status:         "Up 3 hours",
				Ports:          []ContainerPort{{PrivatePort: 80, PublicPort: 8080, Protocol: "tcp", IP: "0.0.0.0"}},
				Labels:         map[string]string{"fleetview.host": "sim-host-a"},
				ComposeProject: "fleetview",
			}},
			LogSources:            []LogSourceInfo{{ID: "101", Path: "/var/log/fleetview/app.log", SizeBytes: 4096, Inode: 1234567}},
			Systemd:               true,
			ContainerRuntimeError: string(docker.CodeRuntimeUnavailable),
		},
		Services: []Service{{
			Signature: "nginx",
			Unit:      "nginx.service",
			State:     "active",
			Ports:     []int{80, 443},
			Checks: []ServiceCheckResult{
				{Name: "http", Status: probe.StatusOK, LatencyMS: 4},
				{Name: "tcp:443", Status: probe.StatusDown, LatencyMS: 2000, Detail: "connection_refused"},
			},
		}},
	}
}

// TestCollect is the contract of the one call the agent's report loop makes:
// which half of the payload it fills, which half it leaves to the reporter, the
// exact key set the control plane reads back, and the rule that a section which
// fails degrades only itself (plan 0.4.2, 0.3.3, 0.7.1).
func TestCollect(t *testing.T) {
	t.Run("assembly_and_reporter_field_neutrality", func(t *testing.T) {
		cfg, logPaths := snapshotTestConfig(t)
		instant := snapshotTestInstant()
		clock := &advancingClock{at: instant}
		lister := &fakeLister{containers: []docker.Container{{
			ID:     "a1b2c3d4e5f6",
			Name:   "web",
			Image:  "nginx:1.29",
			State:  "running",
			Labels: map[string]string{},
		}}}
		c, err := New(cfg, Deps{
			Containers: lister,
			Probe:      okProbe,
			Clock:      clock.Now,
			LookPath:   noSystemctl,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		first, err := c.Collect(context.Background())
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}

		// collected_at is the host clock truncated to the second and in UTC:
		// plan 0.4.2's "2026-05-04T10:15:30Z". The injected instant carries a
		// sub-second part, so an untruncated value fails here.
		want := instant.Truncate(time.Second)
		if !first.CollectedAt.Equal(want) {
			t.Errorf("collected_at = %s, want %s", first.CollectedAt.Format(time.RFC3339Nano), want.Format(time.RFC3339Nano))
		}
		if first.CollectedAt.Location() != time.UTC {
			t.Errorf("collected_at location = %s, want UTC", first.CollectedAt.Location())
		}
		if first.IntervalSeconds != 30 {
			t.Errorf("interval_seconds = %d, want 30 (plan 0.1.1's report interval)", first.IntervalSeconds)
		}

		// The reporter owns the other half of the payload (plan 0.4.2, 0.7.1):
		// a collector that stamped any of these would double-stamp a spooled
		// report the reporter re-sends with its own sequence and offsets.
		if first.SchemaVersion != 0 {
			t.Errorf("schema_version = %d, want 0: the reporter stamps it at send time", first.SchemaVersion)
		}
		if first.HostID != "" {
			t.Errorf("host_id = %q, want empty: the reporter stamps it at send time", first.HostID)
		}
		if first.Sequence != 0 {
			t.Errorf("sequence = %d, want 0: the reporter owns the monotonic counter", first.Sequence)
		}
		if first.ClockOffsetMS != 0 {
			t.Errorf("clock_offset_ms = %d, want 0: the reporter smooths it from the Date header", first.ClockOffsetMS)
		}
		if first.AgentVersion != "" {
			t.Errorf("agent_version = %q, want empty: the reporter stamps it at send time", first.AgentVersion)
		}
		if first.SpoolDropped != 0 {
			t.Errorf("spool_dropped = %d, want 0: the spool is the reporter's", first.SpoolDropped)
		}

		// The host's identity and platform facts.
		if first.Inventory.Hostname == "" {
			t.Error("inventory.hostname is empty, want the host's name")
		}
		if !strings.HasPrefix(first.Inventory.FQDN, first.Inventory.Hostname) {
			t.Errorf("inventory.fqdn = %q, want it qualified from hostname %q", first.Inventory.FQDN, first.Inventory.Hostname)
		}
		if first.Inventory.OS == "" || first.Inventory.Kernel == "" || first.Inventory.Arch == "" {
			t.Errorf("inventory platform = os %q kernel %q arch %q, want all three populated",
				first.Inventory.OS, first.Inventory.Kernel, first.Inventory.Arch)
		}
		if first.Inventory.UptimeSeconds == 0 {
			t.Error("inventory.uptime_seconds = 0, want the host's uptime")
		}
		if first.Inventory.Load1 < 0 || first.Inventory.Load5 < 0 || first.Inventory.Load15 < 0 {
			t.Errorf("inventory load averages = %v/%v/%v, want non-negative", first.Inventory.Load1, first.Inventory.Load5, first.Inventory.Load15)
		}

		// This host has no systemd (noSystemctl), so the unit list is empty and
		// the verdict says so (plan 0.4.3).
		if first.Inventory.Systemd {
			t.Error("inventory.systemd = true on a host whose probe found no systemctl, want false")
		}
		if len(first.Inventory.Units) != 0 {
			t.Errorf("inventory.units = %+v, want empty on a host without systemd", first.Inventory.Units)
		}

		// The three inventory lists every Linux host has something in.
		if len(first.Inventory.Interfaces) == 0 {
			t.Error("inventory.interfaces is empty, want at least the loopback interface")
		}
		if len(first.Inventory.Processes) == 0 {
			t.Error("inventory.processes is empty, want at least the agent's own process")
		}
		if first.Inventory.ListeningPorts == nil {
			t.Error("inventory.listening_ports is nil, want a list")
		}

		// The container section comes from the ContainerLister seam, and this
		// daemon answered, so there is no runtime marker.
		if len(first.Inventory.Containers) != 1 || first.Inventory.Containers[0].Name != "web" {
			t.Errorf("inventory.containers = %+v, want the web container the lister reported", first.Inventory.Containers)
		}
		if first.Inventory.ContainerRuntimeError != "" {
			t.Errorf("inventory.container_runtime_error = %q, want empty for a daemon that answered", first.Inventory.ContainerRuntimeError)
		}
		if lister.calls != 1 {
			t.Errorf("List called %d times, want once per report", lister.calls)
		}

		// The log sources are reported in configuration order, with the size and
		// inode of what is on disk: the first exists, the second does not and
		// keeps its entry with zeros rather than vanishing.
		if len(first.Inventory.LogSources) != 2 {
			t.Fatalf("inventory.log_sources = %+v, want one entry per configured source", first.Inventory.LogSources)
		}
		present, missing := first.Inventory.LogSources[0], first.Inventory.LogSources[1]
		if present.ID != "101" || present.Path != logPaths[0] {
			t.Errorf("log_sources[0] = %+v, want id 101 at %s", present, logPaths[0])
		}
		if present.SizeBytes != int64(len(snapshotLogLine)) {
			t.Errorf("log_sources[0].size_bytes = %d, want %d", present.SizeBytes, len(snapshotLogLine))
		}
		if present.Inode == 0 {
			t.Error("log_sources[0].inode = 0, want the inode of the file on disk")
		}
		if missing.ID != "102" || missing.Path != logPaths[1] {
			t.Errorf("log_sources[1] = %+v, want id 102 at %s", missing, logPaths[1])
		}
		if missing.SizeBytes != 0 || missing.Inode != 0 {
			t.Errorf("log_sources[1] = %+v, want a zero size and inode for a path that does not exist", missing)
		}

		// Services are inferred from the inventory collected in this same cycle:
		// the two configured checks reference nginx and redis by process name
		// and port, so both rows exist on any host whatever it is running.
		bySignature := make(map[string]Service, len(first.Services))
		for _, service := range first.Services {
			bySignature[service.Signature] = service
		}
		for _, want := range []struct {
			signature string
			check     string
		}{
			{signature: "nginx", check: "nginx-process"},
			{signature: "redis", check: "redis-tcp"},
		} {
			service, ok := bySignature[want.signature]
			if !ok {
				t.Fatalf("services = %+v, want a %s row for the configured check that names it", first.Services, want.signature)
			}
			// The check that names the service is asserted present rather than
			// counted, because a host that runs the service also carries this
			// package's implicit per-port probes beside it.
			check, found := checkByName(service.Checks, want.check)
			if !found {
				t.Fatalf("services[%s].checks = %+v, want the configured check %q", want.signature, service.Checks, want.check)
			}
			if check.Status != probe.StatusOK {
				t.Errorf("services[%s] check %q status = %q, want %q from the probe seam",
					want.signature, want.check, check.Status, probe.StatusOK)
			}
		}

		// The two timestamps the payload carries in plan 0.4.2's shape.
		top, _ := decodeReport(t, first)
		assertTimestamp(t, "collected_at", top["collected_at"])
		assertTimestamp(t, "inventory.boot_time", objectAt(t, top, "inventory")["boot_time"])

		// The CPU and network families are differences between two reads, so the
		// second collection is the one that states them; the clock-driven elapsed
		// time keeps the rate a number the test chose.
		measured, err := collectMeasured(c, clock)
		if err != nil {
			t.Fatalf("measured Collect: %v", err)
		}
		assertReportIsStillUseful(t, measured)
		if want := clock.Now().UTC().Truncate(time.Second); !measured.CollectedAt.Equal(want) {
			t.Errorf("second report collected_at = %s, want %s", measured.CollectedAt.Format(time.RFC3339), want.Format(time.RFC3339))
		}
	})

	t.Run("interval_seconds_is_never_below_one", func(t *testing.T) {
		// interval_seconds is an integer the backend validates at >= 1, so a
		// configuration shorter than a second is reported as the one second the
		// control plane will accept rather than as a zero it refuses.
		cfg, _ := snapshotTestConfig(t)
		cfg.ReportInterval = config.Duration(400 * time.Millisecond)
		clock := &advancingClock{at: snapshotTestInstant()}
		c, err := New(cfg, Deps{Probe: okProbe, Clock: clock.Now, LookPath: noSystemctl})
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		snap, err := c.Collect(context.Background())
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if snap.IntervalSeconds != 1 {
			t.Errorf("interval_seconds = %d, want 1 for a 400ms interval: the payload field is whole seconds >= 1", snap.IntervalSeconds)
		}
	})

	t.Run("wire_contract_field_names", func(t *testing.T) {
		snap := fullyPopulatedSnapshot()
		top, payload := decodeReport(t, snap)

		// The payload as the control plane reads it, so a reviewer can compare it
		// with plan 0.4.2 field by field.
		if indented, err := json.MarshalIndent(snap, "", "  "); err == nil {
			t.Logf("report payload (plan 0.4.2):\n%s", indented)
		}

		assertKeys(t, "report", top,
			"agent_version", "clock_offset_ms", "collected_at", "host_id", "interval_seconds",
			"inventory", "metrics", "schema_version", "sequence", "services")

		metrics := objectAt(t, top, "metrics")
		assertKeys(t, "metrics", metrics, "cpu", "mem", "disk", "net")

		cpu := objectAt(t, metrics, "cpu")
		// usage_total is the backend's to derive as 100 - usage_idle (plan
		// 0.4.6), so a stored copy is a number that can disagree with its source.
		assertKeys(t, "metrics.cpu", cpu,
			"usage_idle", "usage_iowait", "usage_steal", "usage_system", "usage_user")
		if _, present := cpu["usage_total"]; present {
			t.Error("metrics.cpu carries usage_total, want the five usage_* fields only: the backend derives it")
		}
		assertKeys(t, "metrics.mem", objectAt(t, metrics, "mem"),
			"available_bytes", "cached_bytes", "swap_used_percent", "total_bytes", "used_bytes", "used_percent")
		assertKeys(t, "metrics.disk[0]", firstObject(t, metrics, "disk"),
			"device", "free_bytes", "fstype", "inodes_free", "path", "total_bytes", "used_bytes", "used_percent")
		assertKeys(t, "metrics.net[0]", firstObject(t, metrics, "net"),
			"interface", "recv_bps", "recv_errors", "sent_bps", "sent_errors")

		inventory := objectAt(t, top, "inventory")
		// The last two keys are additive to the literal plan 0.4.2 payload and
		// are mirrored by the backend's InventoryBlock under the same names:
		// systemd (plan 0.4.3) and container_runtime_error (plan 0.3.3).
		assertKeys(t, "inventory", inventory,
			"arch", "boot_time", "connections", "container_runtime_error", "containers", "fqdn",
			"hostname", "interfaces", "kernel", "listening_ports", "load1", "load15", "load5",
			"log_sources", "os", "processes", "systemd", "units", "uptime_seconds")

		service := firstObject(t, top, "services")
		assertKeys(t, "services[0]", service, "checks", "ports", "signature", "state", "unit")
		checks := arrayAt(t, service, "checks")
		if len(checks) != 2 {
			t.Fatalf("services[0].checks = %d entries, want the healthy and the failing check", len(checks))
		}
		healthy, ok := checks[0].(map[string]any)
		if !ok {
			t.Fatalf("services[0].checks[0] = %#v, want a JSON object", checks[0])
		}
		// A healthy check carries exactly the three keys plan 0.4.2 prints:
		// {"name":"http","status":"ok","latency_ms":4}, with no empty detail.
		assertKeys(t, "services[0].checks[0]", healthy, "latency_ms", "name", "status")
		failing, ok := checks[1].(map[string]any)
		if !ok {
			t.Fatalf("services[0].checks[1] = %#v, want a JSON object", checks[1])
		}
		assertKeys(t, "services[0].checks[1]", failing, "detail", "latency_ms", "name", "status")

		// Key names alone would pass with two tags swapped, so the values that
		// identify each block are checked where they landed.
		values := []struct {
			path string
			got  any
			want any
		}{
			{"schema_version", top["schema_version"], float64(1)},
			{"host_id", top["host_id"], "01JQ8Z6T9K4M2X5V7B1C3D5E7F"},
			{"sequence", top["sequence"], float64(1842)},
			{"clock_offset_ms", top["clock_offset_ms"], float64(42)},
			{"agent_version", top["agent_version"], "1.0.0"},
			{"interval_seconds", top["interval_seconds"], float64(30)},
			{"metrics.cpu.usage_user", cpu["usage_user"], 41.2},
			{"metrics.mem.total_bytes", objectAt(t, metrics, "mem")["total_bytes"], float64(8323203072)},
			{"inventory.hostname", inventory["hostname"], "web-1"},
			{"inventory.systemd", inventory["systemd"], true},
			{"inventory.container_runtime_error", inventory["container_runtime_error"], string(docker.CodeRuntimeUnavailable)},
			{"services[0].signature", service["signature"], "nginx"},
			{"services[0].unit", service["unit"], "nginx.service"},
			{"services[0].state", service["state"], "active"},
			{"services[0].checks[0].status", healthy["status"], probe.StatusOK},
			{"services[0].checks[1].detail", failing["detail"], "connection_refused"},
		}
		for _, row := range values {
			if row.got != row.want {
				t.Errorf("%s = %#v, want %#v", row.path, row.got, row.want)
			}
		}
		if got := arrayAt(t, service, "ports"); len(got) != 2 || got[0] != float64(80) || got[1] != float64(443) {
			t.Errorf("services[0].ports = %#v, want [80 443]", got)
		}

		assertTimestamp(t, "collected_at", top["collected_at"])
		assertTimestamp(t, "inventory.boot_time", inventory["boot_time"])

		// container_runtime_error is additive and omitted when empty, which is
		// what a host whose daemon answered carries; systemd is never omitted,
		// because false is an answer and not an absence.
		healthyDaemon := fullyPopulatedSnapshot()
		healthyDaemon.Inventory.ContainerRuntimeError = ""
		healthyTop, _ := decodeReport(t, healthyDaemon)
		if _, present := objectAt(t, healthyTop, "inventory")["container_runtime_error"]; present {
			t.Error("inventory.container_runtime_error is present with no runtime failure, want it omitted")
		}
		if _, present := objectAt(t, healthyTop, "inventory")["systemd"]; !present {
			t.Error("inventory.systemd is absent, want it present whether true or false")
		}

		// spool_dropped is the reporter's additive field: absent when the spool
		// dropped nothing and reported when it did (plan 0.4.2).
		if _, present := top["spool_dropped"]; present {
			t.Errorf("report carries spool_dropped with nothing dropped: %s", payload)
		}
		dropped := fullyPopulatedSnapshot()
		dropped.SpoolDropped = 3
		droppedTop, _ := decodeReport(t, dropped)
		if droppedTop["spool_dropped"] != float64(3) {
			t.Errorf("spool_dropped = %#v, want 3 reported on the next accepted report", droppedTop["spool_dropped"])
		}
	})

	// A section that fails takes only itself with it (plan 0.3.3). Each of these
	// runs the whole snapshot with one part of the host missing and asserts the
	// two things an operator depends on: Collect answers no error, and every
	// other family is still measured.
	t.Run("a_degraded_section_does_not_fail_the_collect", func(t *testing.T) {
		t.Run("container_runtime_unavailable", func(t *testing.T) {
			cfg, _ := snapshotTestConfig(t)
			clock := &advancingClock{at: snapshotTestInstant()}
			c, err := New(cfg, Deps{
				Containers: &fakeLister{err: &docker.Error{
					Code: docker.CodeRuntimeUnavailable,
					Verb: docker.VerbContainerList,
					Err:  errors.New("dial unix /var/run/docker.sock: connect: connection refused"),
				}},
				Probe:    okProbe,
				Clock:    clock.Now,
				LookPath: noSystemctl,
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}

			snap, err := collectMeasured(c, clock)
			if err != nil {
				t.Fatalf("Collect returned an error for an unreachable Docker daemon: %v", err)
			}
			assertReportIsStillUseful(t, snap)
			if snap.Inventory.ContainerRuntimeError != string(docker.CodeRuntimeUnavailable) {
				t.Errorf("inventory.container_runtime_error = %q, want %q",
					snap.Inventory.ContainerRuntimeError, docker.CodeRuntimeUnavailable)
			}
			if len(snap.Inventory.Containers) != 0 {
				t.Errorf("inventory.containers = %+v, want none for a daemon that could not be reached", snap.Inventory.Containers)
			}
		})

		t.Run("systemctl_absent", func(t *testing.T) {
			cfg, _ := snapshotTestConfig(t)
			clock := &advancingClock{at: snapshotTestInstant()}
			c, err := New(cfg, Deps{
				Containers: &fakeLister{},
				Probe:      okProbe,
				Clock:      clock.Now,
				LookPath: func(name string) (string, error) {
					return "", errors.New(`exec: "` + name + `": executable file not found in $PATH`)
				},
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if c.SystemdAvailable() {
				t.Fatal("SystemdAvailable() = true after a failed probe, want false")
			}

			snap, err := collectMeasured(c, clock)
			if err != nil {
				t.Fatalf("Collect returned an error on a host without systemctl: %v", err)
			}
			assertReportIsStillUseful(t, snap)
			if snap.Inventory.Systemd {
				t.Error("inventory.systemd = true, want false on a host whose probe found no systemctl")
			}
			if len(snap.Inventory.Units) != 0 {
				t.Errorf("inventory.units = %+v, want the empty list Collect starts with", snap.Inventory.Units)
			}
			// The services it does report carry no unit name: a unit is never
			// invented for a host without systemd (plan 0.4.3, 0.10.1).
			for _, service := range snap.Services {
				if service.Unit != "" {
					t.Errorf("services = %+v, want no unit name on a host without systemd", snap.Services)
					break
				}
			}
		})

		t.Run("probes_down", func(t *testing.T) {
			cfg, _ := snapshotTestConfig(t)
			clock := &advancingClock{at: snapshotTestInstant()}
			c, err := New(cfg, Deps{
				Containers: &fakeLister{},
				Probe:      downProbe,
				Clock:      clock.Now,
				LookPath:   noSystemctl,
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}

			snap, err := collectMeasured(c, clock)
			if err != nil {
				t.Fatalf("Collect returned an error while every health check answered down: %v", err)
			}
			assertReportIsStillUseful(t, snap)

			// A failing check is data for the report, not an error: the service
			// is listed with the down result and its reason code.
			bySignature := make(map[string]Service, len(snap.Services))
			for _, service := range snap.Services {
				bySignature[service.Signature] = service
			}
			nginx, ok := bySignature["nginx"]
			if !ok {
				t.Fatalf("services = %+v, want the nginx row the configured check creates", snap.Services)
			}
			check, found := checkByName(nginx.Checks, "nginx-process")
			if !found {
				t.Fatalf("services[nginx].checks = %+v, want the configured check nginx-process", nginx.Checks)
			}
			if check.Status != probe.StatusDown {
				t.Errorf("services[nginx] check nginx-process status = %q, want %q", check.Status, probe.StatusDown)
			}
			if check.Detail == "" {
				t.Error("services[nginx] check nginx-process detail is empty, want the probe's reason code for a down check")
			}
		})
	})

	t.Run("signature_inference", func(t *testing.T) {
		// This host's shape: nginx has a unit and listens on its two standard
		// ports, redis runs as a process and listens on its own, and a fourth
		// process listens on a port no catalogue row claims. Every fact below
		// arrives through the inventory the collectors build.
		host := &Inventory{
			Systemd: true,
			Units:   []Unit{{Name: "nginx.service", ActiveState: "active", SubState: "running", Enabled: true}},
			Processes: []Process{
				{PID: 21, Name: "nginx"},
				{PID: 55, Name: "redis-server"},
				{PID: 77, Name: "customapp"},
			},
			ListeningPorts: []ListeningPort{
				{Protocol: "tcp", Address: "0.0.0.0", Port: 80, PID: 21, ProcessName: "nginx"},
				{Protocol: "tcp", Address: "0.0.0.0", Port: 443, PID: 21, ProcessName: "nginx"},
				{Protocol: "tcp", Address: "127.0.0.1", Port: 6379, PID: 55, ProcessName: "redis-server"},
				{Protocol: "tcp", Address: "0.0.0.0", Port: 9090, PID: 77, ProcessName: "customapp"},
			},
		}
		c := &Collector{
			probe: okProbe,
			clock: func() time.Time { return snapshotTestInstant() },
		}

		services := c.inferServices(context.Background(), host)
		if len(services) != 3 {
			t.Fatalf("inferServices = %+v, want nginx, redis and one generic row", services)
		}
		bySignature := make(map[string]Service, len(services))
		for _, service := range services {
			bySignature[service.Signature] = service
		}

		nginx, ok := bySignature["nginx"]
		if !ok {
			t.Fatalf("inferServices = %+v, want an nginx row", services)
		}
		// Matched by its unit, so the unit name travels and the unit's own
		// active_state is the service's state.
		if nginx.Unit != "nginx.service" {
			t.Errorf("services[nginx].unit = %q, want nginx.service", nginx.Unit)
		}
		if nginx.State != "active" {
			t.Errorf("services[nginx].state = %q, want active from the unit's active_state", nginx.State)
		}
		if !slices.Equal(nginx.Ports, []int{80, 443}) {
			t.Errorf("services[nginx].ports = %v, want [80 443]", nginx.Ports)
		}
		// No configured check names nginx, so the only checks are the implicit
		// per-port tcp probes this package adds for every listening port: one
		// dial to the host's own loopback per port, ascending with the ports.
		if got, want := checkNames(nginx.Checks), []string{"tcp:80", "tcp:443"}; !slices.Equal(got, want) {
			t.Errorf("services[nginx].checks = %v, want the implicit per-port probes %v", got, want)
		}
		for _, check := range nginx.Checks {
			if check.Status != probe.StatusOK {
				t.Errorf("services[nginx].checks = %+v, want every implicit probe answered by the probe seam", nginx.Checks)
				break
			}
		}

		redis, ok := bySignature["redis"]
		if !ok {
			t.Fatalf("inferServices = %+v, want a redis row", services)
		}
		// Matched by its process only: nothing named a redis unit on this host,
		// and a unit is never fabricated for a host that has none.
		if redis.Unit != "" {
			t.Errorf("services[redis].unit = %q, want empty: redis matched by its process, not by a unit", redis.Unit)
		}
		if redis.State != "active" {
			t.Errorf("services[redis].state = %q, want active for a running process", redis.State)
		}
		if !slices.Equal(redis.Ports, []int{6379}) {
			t.Errorf("services[redis].ports = %v, want [6379]", redis.Ports)
		}
		if got, want := checkNames(redis.Checks), []string{"tcp:6379"}; !slices.Equal(got, want) {
			t.Errorf("services[redis].checks = %v, want %v", got, want)
		}

		generic, ok := bySignature[serviceSignatureGeneric]
		if !ok {
			t.Fatalf("inferServices = %+v, want one generic row for the unclaimed listening port", services)
		}
		if generic.Unit != "" {
			t.Errorf("services[generic].unit = %q, want empty", generic.Unit)
		}
		if generic.State != "active" {
			t.Errorf("services[generic].state = %q, want active for an open listening port", generic.State)
		}
		if !slices.Equal(generic.Ports, []int{9090}) {
			t.Errorf("services[generic].ports = %v, want [9090]: a port no catalogue row claims", generic.Ports)
		}
		if got, want := checkNames(generic.Checks), []string{"tcp:9090"}; !slices.Equal(got, want) {
			t.Errorf("services[generic].checks = %v, want %v", got, want)
		}

		// The unit's active_state is the service's state, in both directions:
		// a failed unit reads failed, and a host without systemd still shows the
		// unit's state while never reporting the unit's name.
		t.Run("unit_state_becomes_service_state", func(t *testing.T) {
			failed := &Inventory{
				Systemd:   true,
				Units:     []Unit{{Name: "nginx.service", ActiveState: "failed", SubState: "failed"}},
				Processes: []Process{{PID: 21, Name: "nginx"}},
			}
			got := serviceBySignature(t, c.inferServices(context.Background(), failed), "nginx")
			if got.State != "failed" {
				t.Errorf("services[nginx].state = %q, want failed from the unit's active_state", got.State)
			}
			if got.Unit != "nginx.service" {
				t.Errorf("services[nginx].unit = %q, want nginx.service on a host that has systemd", got.Unit)
			}

			failed.Systemd = false
			got = serviceBySignature(t, c.inferServices(context.Background(), failed), "nginx")
			if got.Unit != "" {
				t.Errorf("services[nginx].unit = %q, want empty on a host without systemd", got.Unit)
			}
			if got.State != "failed" {
				t.Errorf("services[nginx].state = %q, want the unit record's active_state still reported", got.State)
			}
		})

		// The same inference through a whole Collect, with the unit read wired to
		// a recorded `systemctl show` answer: the unit's state reaches the report.
		t.Run("through_collect", func(t *testing.T) {
			cfg, _ := snapshotTestConfig(t)
			clock := &advancingClock{at: snapshotTestInstant()}
			c, err := New(cfg, Deps{
				Containers: &fakeLister{},
				Probe:      okProbe,
				Clock:      clock.Now,
				LookPath:   systemctlPresent,
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			c.runSystemctl = func(context.Context, string, ...string) ([]byte, error) {
				return []byte(snapshotSystemctlShow), nil
			}

			snap, err := c.Collect(context.Background())
			if err != nil {
				t.Fatalf("Collect: %v", err)
			}
			if !snap.Inventory.Systemd {
				t.Error("inventory.systemd = false on a host whose probe found systemctl, want true")
			}
			nginx := serviceBySignature(t, snap.Services, "nginx")
			if nginx.Unit != "nginx.service" {
				t.Errorf("report services[nginx].unit = %q, want nginx.service from inventory.units", nginx.Unit)
			}
			if nginx.State != "failed" {
				t.Errorf("report services[nginx].state = %q, want failed from the unit's active_state", nginx.State)
			}
		})
	})

	t.Run("empty_collections_marshal_as_arrays", func(t *testing.T) {
		// Collect starts every list as an empty non-nil slice, so an empty
		// section reaches the control plane as [] and the backend's
		// InventoryBlock never has to handle null.
		empty := Snapshot{
			Metrics:   Metrics{Disk: []Disk{}, Net: []Net{}},
			Inventory: emptyInventory(),
			Services:  []Service{},
		}
		top, _ := decodeReport(t, empty)
		metrics := objectAt(t, top, "metrics")
		inventory := objectAt(t, top, "inventory")
		for _, key := range []string{"disk", "net"} {
			if got := arrayAt(t, metrics, key); len(got) != 0 {
				t.Errorf("metrics.%s = %v, want []", key, got)
			}
		}
		for _, key := range []string{"interfaces", "listening_ports", "connections", "processes", "units", "containers", "log_sources"} {
			if got := arrayAt(t, inventory, key); len(got) != 0 {
				t.Errorf("inventory.%s = %v, want []", key, got)
			}
		}
		if got := arrayAt(t, top, "services"); len(got) != 0 {
			t.Errorf("services = %v, want []", got)
		}

		// And on a real report, where the sections this host does fill carry
		// entries: every list field is a JSON array either way. The three that
		// nothing was configured for are the empty ones.
		cfg, _ := snapshotTestConfig(t)
		cfg.LogSources = nil
		clock := &advancingClock{at: snapshotTestInstant()}
		c, err := New(cfg, Deps{Probe: okProbe, Clock: clock.Now, LookPath: noSystemctl})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		snap, err := c.Collect(context.Background())
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		collected, _ := decodeReport(t, snap)
		collectedMetrics := objectAt(t, collected, "metrics")
		collectedInventory := objectAt(t, collected, "inventory")
		for _, key := range []string{"disk", "net"} {
			arrayAt(t, collectedMetrics, key)
		}
		for _, key := range []string{"interfaces", "listening_ports", "connections", "processes", "units", "containers", "log_sources"} {
			arrayAt(t, collectedInventory, key)
		}
		arrayAt(t, collected, "services")
		for _, key := range []string{"containers", "log_sources", "units"} {
			if got := arrayAt(t, collectedInventory, key); len(got) != 0 {
				t.Errorf("inventory.%s = %v, want [] with no Docker client, no log source and no systemd", key, got)
			}
		}
	})

	t.Run("cancelled_context", func(t *testing.T) {
		cfg, _ := snapshotTestConfig(t)
		clock := &advancingClock{at: snapshotTestInstant()}
		c, err := New(cfg, Deps{
			Containers: &fakeLister{},
			Probe:      okProbe,
			Clock:      clock.Now,
			LookPath:   noSystemctl,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		// A context cancelled before Collect starts is one of the two conditions
		// Collect answers with an error for (plan 0.7.1): there is no snapshot to
		// degrade, and it says so instead of collecting anyway.
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		done := make(chan error, 1)
		go func() {
			_, collectErr := c.Collect(ctx)
			done <- collectErr
		}()
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("Collect with a cancelled context returned no error, want the cancellation reported")
			}
			if !errors.Is(err, context.Canceled) {
				t.Errorf("Collect error = %v, want it to wrap context.Canceled", err)
			}
		case <-time.After(snapshotCancelGuard):
			t.Fatal("Collect blocked on a context cancelled before it started")
		}

		// A cancellation part way through returns the snapshot built so far with
		// no error: the families already measured keep their values and the
		// sections that had not started are simply empty.
		midCtx, midCancel := context.WithCancel(context.Background())
		defer midCancel()
		reads := 0
		midClock := &advancingClock{at: snapshotTestInstant()}
		cancelOnSecondRead := func() time.Time {
			reads++
			if reads == snapshotCancelOnRead {
				midCancel()
			}
			return midClock.Now()
		}
		half, err := New(cfg, Deps{
			Containers: &fakeLister{},
			Probe:      okProbe,
			Clock:      cancelOnSecondRead,
			LookPath:   noSystemctl,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		partial, err := half.Collect(midCtx)
		if err != nil {
			t.Fatalf("Collect returned an error for a cancellation part way through: %v", err)
		}
		if partial.CollectedAt.IsZero() {
			t.Error("collected_at is zero, want the sample time the report started at")
		}
		if partial.Inventory.Hostname == "" {
			t.Error("inventory.hostname is empty, want the host facts gathered before the cancellation")
		}
		if len(partial.Metrics.Disk) == 0 {
			t.Error("metrics.disk is empty, want the families gathered before the cancellation")
		}
		if len(partial.Inventory.Processes) != 0 {
			t.Errorf("inventory.processes = %+v, want the sections after the cancellation left uncollected", partial.Inventory.Processes)
		}
		if len(partial.Services) != 0 {
			t.Errorf("services = %+v, want none: the probe batch never ran", partial.Services)
		}
	})

	t.Run("no_docker_configured_is_not_a_runtime_failure", func(t *testing.T) {
		cfg, _ := snapshotTestConfig(t)
		clock := &advancingClock{at: snapshotTestInstant()}

		// An agent with no Docker client configured: an empty list and no
		// marker, because "not configured" and "unreachable" are different
		// states and the dashboard renders them differently.
		c, err := New(cfg, Deps{Probe: okProbe, Clock: clock.Now, LookPath: noSystemctl})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		snap, err := c.Collect(context.Background())
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if snap.Inventory.Containers == nil {
			t.Error("inventory.containers = nil, want the empty slice Collect starts with")
		}
		if len(snap.Inventory.Containers) != 0 {
			t.Errorf("inventory.containers = %+v, want none", snap.Inventory.Containers)
		}
		if snap.Inventory.ContainerRuntimeError != "" {
			t.Errorf("inventory.container_runtime_error = %q, want empty for a host with no Docker client", snap.Inventory.ContainerRuntimeError)
		}
		top, _ := decodeReport(t, snap)
		if _, present := objectAt(t, top, "inventory")["container_runtime_error"]; present {
			t.Error("inventory.container_runtime_error is present with no Docker configured, want it omitted")
		}

		// The contrast: the same host with a daemon that is configured and
		// unreachable carries the marker the container surface turns into
		// "runtime unavailable" (plan 0.3.3).
		unreachable, err := New(cfg, Deps{
			Containers: &fakeLister{err: &docker.Error{
				Code: docker.CodeRuntimeUnavailable,
				Verb: docker.VerbContainerList,
			}},
			Probe:    okProbe,
			Clock:    clock.Now,
			LookPath: noSystemctl,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		broken, err := unreachable.Collect(context.Background())
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		brokenTop, _ := decodeReport(t, broken)
		if got := objectAt(t, brokenTop, "inventory")["container_runtime_error"]; got != string(docker.CodeRuntimeUnavailable) {
			t.Errorf("inventory.container_runtime_error = %#v, want %q for an unreachable daemon", got, docker.CodeRuntimeUnavailable)
		}
	})

	t.Run("unusable_collect_returns_an_error", func(t *testing.T) {
		// The remaining conditions Collect reports an error for: a nil receiver
		// and a collector with no configuration. Both are answers rather than
		// panics, because the reporter's loop has to survive a wiring mistake.
		var nilCollector *Collector
		if _, err := nilCollector.Collect(context.Background()); err == nil {
			t.Error("Collect on a nil collector returned no error, want one")
		}
		if _, err := (&Collector{}).Collect(context.Background()); err == nil {
			t.Error("Collect with no configuration returned no error, want one")
		}
		if _, err := New(nil, Deps{}); err == nil {
			t.Error("New(nil, Deps{}) returned no error, want one: a configuration is required")
		}
	})
}

// emptyInventory is the inventory block Collect starts every report with: each
// list present and empty. The assertions above it are what hold Collect to this
// shape on a real report, where a nil slice would marshal as null and the
// backend's InventoryBlock would have to handle it.
func emptyInventory() Inventory {
	return Inventory{
		Interfaces:     []Interface{},
		ListeningPorts: []ListeningPort{},
		Connections:    []Connection{},
		Processes:      []Process{},
		Units:          []Unit{},
		Containers:     []Container{},
		LogSources:     []LogSourceInfo{},
	}
}

// checkByName returns the check result with the given name. A service's check
// list holds the configured checks and this package's implicit per-port probes
// together, so a test that means one of them names it rather than counting.
func checkByName(checks []ServiceCheckResult, name string) (ServiceCheckResult, bool) {
	for _, check := range checks {
		if check.Name == name {
			return check, true
		}
	}
	return ServiceCheckResult{}, false
}

// checkNames returns the name of each check result in report order, so two
// lists compare without depending on the results' other fields.
func checkNames(checks []ServiceCheckResult) []string {
	names := make([]string, 0, len(checks))
	for _, check := range checks {
		names = append(names, check.Name)
	}
	return names
}

// serviceBySignature returns the row the given signature produced.
func serviceBySignature(t *testing.T, services []Service, signature string) Service {
	t.Helper()
	for _, service := range services {
		if service.Signature == signature {
			return service
		}
	}
	t.Fatalf("services = %+v, want a %s row", services, signature)
	return Service{}
}

// snapshotCancelGuard bounds how long a Collect with a cancelled context may
// take to return. It is a hang guard and not a timing assertion: the bound is
// orders of magnitude above the work left to do, so only a blocked call reaches
// it.
const snapshotCancelGuard = 10 * time.Second

// systemctlPresent is the Deps.LookPath seam of a host that has systemd. The
// unit read itself is wired to the recorded answer below rather than executed,
// because the build host is a container without systemd (plan 0.10.1).
func systemctlPresent(name string) (string, error) {
	if name != "systemctl" {
		return "", errors.New("unexpected lookup " + name)
	}
	return "/usr/bin/systemctl", nil
}

// snapshotSystemctlShow is a recorded `systemctl show` answer: one Key=Value
// block per unit, separated by a blank line, carrying exactly the four
// properties collectUnits asks for.
const snapshotSystemctlShow = "Id=nginx.service\n" +
	"ActiveState=failed\n" +
	"SubState=failed\n" +
	"UnitFileState=enabled\n" +
	"\n" +
	"Id=redis-server.service\n" +
	"ActiveState=active\n" +
	"SubState=running\n" +
	"UnitFileState=enabled\n"
