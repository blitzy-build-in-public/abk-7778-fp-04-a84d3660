package collector

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fleetview/fleetview/agent/internal/config"
	"github.com/fleetview/fleetview/agent/internal/probe"
)

// procSourceFor turns a literal process table into the procSource seam
// collectProcesses takes. Every test in this file supplies its own facts, so no
// test reads the host's real process table and none depends on what the machine
// running it has in /proc.
func procSourceFor(facts ...procFact) procSource {
	return func(context.Context) ([]procFact, error) {
		return facts, nil
	}
}

// collectProcFacts runs the process family over one scripted source through the
// seam and fails the test if the family reported an error.
func collectProcFacts(t *testing.T, src procSource) []Process {
	t.Helper()
	rows, err := (&Collector{}).collectProcesses(context.Background(), src)
	if err != nil {
		t.Fatalf("collectProcesses() error = %v, want nil", err)
	}
	return rows
}

// TestCollectProcessesNeverSerialisesTheArgv is the reason this file exists
// (plan 0.4.2, 0.4.7, N7): a host's command line routinely carries a --password,
// a bearer token or a connection string, and a report travels to the control
// plane, into a store and on to a browser. A failure here means a secret from a
// host's command line reached an ingest payload.
func TestCollectProcessesNeverSerialisesTheArgv(t *testing.T) {
	argv := []string{"payments", "--password=hunter2", "--dsn=postgres://user:SecretPw@db/prod"}
	rows := collectProcFacts(t, procSourceFor(procFact{
		PID:        4242,
		PPID:       1,
		Name:       "payments",
		User:       "fleetview",
		CPUPercent: 3.5,
		RSSBytes:   62914560,
		StartTime:  time.Date(2026, 5, 4, 9, 0, 0, 0, time.UTC),
		Argv:       argv,
	}))
	if len(rows) != 1 {
		t.Fatalf("collectProcesses returned %d rows, want 1", len(rows))
	}

	// The whole report is marshalled, not just the process slice: the leak this
	// guards against is one that reaches the wire inside a snapshot.
	snap := Snapshot{
		SchemaVersion:   1,
		HostID:          "01JQ8Z6T9K4M2X5V7B1C3D5E7F",
		Sequence:        1842,
		CollectedAt:     time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC),
		IntervalSeconds: 30,
		Metrics:         Metrics{Disk: []Disk{}, Net: []Net{}},
		Inventory:       Inventory{Processes: rows},
		Services:        []Service{},
	}
	encoded, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("json.Marshal(Snapshot) error = %v, want nil", err)
	}
	payload := string(encoded)
	for _, secret := range []string{"hunter2", "SecretPw", "--password", "postgres://"} {
		if strings.Contains(payload, secret) {
			t.Errorf("marshalled report contains %q, want no part of the command line on the wire", secret)
		}
	}

	// What the report carries instead is the digest alone: a lower-case SHA-256
	// hex of the NUL-joined vector, 64 characters, computed the way hashArgv
	// documents.
	digest := rows[0].CmdlineHash
	sum := sha256.Sum256([]byte(strings.Join(argv, "\x00")))
	want := hex.EncodeToString(sum[:])
	if digest != want {
		t.Errorf("cmdline_hash = %q, want %q: the digest of the NUL-joined argv", digest, want)
	}
	if len(digest) != 64 {
		t.Errorf("cmdline_hash length = %d, want 64", len(digest))
	}
	if strings.ToLower(digest) != digest {
		t.Errorf("cmdline_hash = %q, want lower-case hex", digest)
	}
	if _, err := hex.DecodeString(digest); err != nil {
		t.Errorf("cmdline_hash = %q, want hexadecimal: %v", digest, err)
	}
	if !strings.Contains(payload, digest) {
		t.Errorf("marshalled report does not carry cmdline_hash %q", digest)
	}
	t.Logf("cmdline_hash for %d arguments = %s (%d hex characters)", len(argv), digest, len(digest))
}

// TestCollectProcessesArgvDigestIsStableAndDistinct pins the two properties the
// digest must have to answer what an operator asks of a process table: two
// reports that saw the same command line agree on it, and two vectors that would
// collide under a space join do not, which is why the join is a NUL byte.
func TestCollectProcessesArgvDigestIsStableAndDistinct(t *testing.T) {
	argv := []string{"/usr/sbin/nginx", "-g", "daemon off;"}
	first := collectProcFacts(t, procSourceFor(procFact{PID: 10, Argv: argv}))[0].CmdlineHash
	second := collectProcFacts(t, procSourceFor(procFact{PID: 10, Argv: argv}))[0].CmdlineHash
	if first == "" {
		t.Fatal("cmdline_hash = \"\", want a digest for a readable argv")
	}
	if first != second {
		t.Errorf("cmdline_hash = %q then %q, want the same digest for the same argv", first, second)
	}

	// One argument containing a space against two arguments holding the same
	// characters: the digests differ, so a re-quoted command line is visible.
	single := collectProcFacts(t, procSourceFor(procFact{PID: 11, Argv: []string{"ab c"}}))[0].CmdlineHash
	split := collectProcFacts(t, procSourceFor(procFact{PID: 12, Argv: []string{"a", "bc"}}))[0].CmdlineHash
	if single == split {
		t.Errorf("cmdline_hash([\"ab c\"]) = cmdline_hash([\"a\" \"bc\"]) = %q, want distinct digests", single)
	}

	// The collision a space join would produce: both vectors join to "a b c".
	// A digest built on that join could not tell them apart; the NUL join can.
	left := []string{"a b", "c"}
	right := []string{"a", "b c"}
	if strings.Join(left, " ") != strings.Join(right, " ") {
		t.Fatalf("fixture is not a space-join collision: %q and %q", strings.Join(left, " "), strings.Join(right, " "))
	}
	leftHash := collectProcFacts(t, procSourceFor(procFact{PID: 13, Argv: left}))[0].CmdlineHash
	rightHash := collectProcFacts(t, procSourceFor(procFact{PID: 14, Argv: right}))[0].CmdlineHash
	if leftHash == "" || rightHash == "" {
		t.Fatalf("cmdline_hash = %q and %q, want a digest for each readable argv", leftHash, rightHash)
	}
	if leftHash == rightHash {
		t.Errorf("cmdline_hash(%q) = cmdline_hash(%q) = %q, want distinct digests: the join is a NUL byte", left, right, leftHash)
	}
}

// TestCollectProcessesUnreadableArgvKeepsTheRow covers the kernel thread and the
// process whose command line the agent may not read: no argv leaves
// cmdline_hash empty and the row is still reported, because a platform that
// alerts on "process not running" cannot afford a table that quietly drops a
// process it could not inspect (plan 0.4.6).
func TestCollectProcessesUnreadableArgvKeepsTheRow(t *testing.T) {
	cases := []struct {
		name string
		argv []string
	}{
		{name: "nil argv is a kernel thread", argv: nil},
		{name: "empty argv is an unreadable command line", argv: []string{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows := collectProcFacts(t, procSourceFor(procFact{
				PID: 2, PPID: 0, Name: "kthreadd", User: "root", Argv: tc.argv,
			}))
			if len(rows) != 1 {
				t.Fatalf("collectProcesses returned %d rows, want the row kept", len(rows))
			}
			if rows[0].CmdlineHash != "" {
				t.Errorf("cmdline_hash = %q, want empty for an argv that could not be read", rows[0].CmdlineHash)
			}
			if rows[0].PID != 2 || rows[0].Name != "kthreadd" {
				t.Errorf("row = %+v, want pid 2 named kthreadd", rows[0])
			}
		})
	}
}

// TestCollectProcessesFieldMapping pins every field of plan 0.4.2's process
// row individually: the bare executable name the host reports — what a
// process.present rule compares — the identity and counters, and a start time in
// UTC truncated to whole seconds so the payload's timestamps have one shape.
func TestCollectProcessesFieldMapping(t *testing.T) {
	start := time.Date(2026, 5, 4, 12, 15, 30, 987654321, time.FixedZone("CEST", 2*60*60))
	rows := collectProcFacts(t, procSourceFor(procFact{
		PID:        4321,
		PPID:       1,
		Name:       "redis-server",
		User:       "redis",
		CPUPercent: 12.5,
		RSSBytes:   8192,
		StartTime:  start,
		Argv:       []string{"redis-server", "*:6379"},
	}))
	if len(rows) != 1 {
		t.Fatalf("collectProcesses returned %d rows, want 1", len(rows))
	}
	row := rows[0]
	if row.PID != 4321 {
		t.Errorf("pid = %d, want 4321", row.PID)
	}
	if row.PPID != 1 {
		t.Errorf("ppid = %d, want 1", row.PPID)
	}
	if row.Name != "redis-server" {
		t.Errorf("name = %q, want the bare process name redis-server", row.Name)
	}
	if row.User != "redis" {
		t.Errorf("user = %q, want redis", row.User)
	}
	if row.CPUPercent != 12.5 {
		t.Errorf("cpu_percent = %v, want 12.5", row.CPUPercent)
	}
	if row.RSSBytes != 8192 {
		t.Errorf("rss_bytes = %d, want 8192", row.RSSBytes)
	}
	wantStart := time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC)
	if !row.StartTime.Equal(wantStart) {
		t.Errorf("start_time = %s, want %s", row.StartTime.Format(time.RFC3339Nano), wantStart.Format(time.RFC3339Nano))
	}
	if row.StartTime.Location() != time.UTC {
		t.Errorf("start_time location = %v, want UTC", row.StartTime.Location())
	}
	if row.StartTime.Nanosecond() != 0 {
		t.Errorf("start_time = %s, want whole seconds", row.StartTime.Format(time.RFC3339Nano))
	}
}

// TestCollectProcessesAscendingPIDAndCap covers the ordering and the ceiling a
// report carries: the table is ascending by pid whatever order the host listed it
// in, and a host in a fork storm is cut at maxReportProcesses with the lowest
// pids kept (processes.go states why the lowest).
func TestCollectProcessesAscendingPIDAndCap(t *testing.T) {
	t.Run("shuffled table is sorted by pid", func(t *testing.T) {
		order := []int32{17, 3, 20, 8, 1, 15, 6, 12, 19, 2, 10, 5, 18, 4, 14, 7, 16, 9, 13, 11}
		facts := make([]procFact, 0, len(order))
		for _, pid := range order {
			facts = append(facts, procFact{PID: pid, Name: fmt.Sprintf("proc-%d", pid)})
		}
		rows := collectProcFacts(t, procSourceFor(facts...))
		if len(rows) != len(order) {
			t.Fatalf("collectProcesses returned %d rows, want %d", len(rows), len(order))
		}
		for i, row := range rows {
			if want := int32(i + 1); row.PID != want {
				t.Errorf("rows[%d].pid = %d, want %d: the table is ascending by pid", i, row.PID, want)
			}
		}
	})

	t.Run("fork storm is cut at the ceiling keeping the lowest pids", func(t *testing.T) {
		const total = 2000
		facts := make([]procFact, 0, total)
		for i := range total {
			// 7919 is coprime with 2000, so this visits every pid once in an
			// order that is neither ascending nor descending.
			pid := int32((i*7919)%total + 1)
			facts = append(facts, procFact{PID: pid, Name: fmt.Sprintf("proc-%d", pid)})
		}
		rows := collectProcFacts(t, procSourceFor(facts...))
		if len(rows) != maxReportProcesses {
			t.Fatalf("collectProcesses returned %d rows for %d facts, want the ceiling %d", len(rows), total, maxReportProcesses)
		}
		if rows[0].PID != 1 {
			t.Errorf("first pid = %d, want 1", rows[0].PID)
		}
		if rows[len(rows)-1].PID != maxReportProcesses {
			t.Errorf("last pid = %d, want %d", rows[len(rows)-1].PID, maxReportProcesses)
		}
		for i, row := range rows {
			if want := int32(i + 1); row.PID != want {
				t.Fatalf("rows[%d].pid = %d, want %d: the lowest pids are the ones kept", i, row.PID, want)
			}
		}
		if rows[0].Name != "proc-1" || rows[len(rows)-1].Name != fmt.Sprintf("proc-%d", maxReportProcesses) {
			t.Errorf("first and last names = %q and %q, want proc-1 and proc-%d: the kept rows are the lowest pids'",
				rows[0].Name, rows[len(rows)-1].Name, maxReportProcesses)
		}
	})
}

// TestCollectProcessesNeutralisesNonFiniteCPU covers the guard on CPU percent:
// the backend's agent models are allow_inf_nan=False, so one non-finite number
// would fail the whole report rather than that one row. It becomes zero here and
// the marshalled payload carries no NaN or Inf token.
func TestCollectProcessesNeutralisesNonFiniteCPU(t *testing.T) {
	nonFinite := []struct {
		name  string
		value float64
	}{
		{name: "nan", value: math.NaN()},
		{name: "plus infinity", value: math.Inf(1)},
		{name: "minus infinity", value: math.Inf(-1)},
	}
	facts := make([]procFact, 0, len(nonFinite))
	for i, tc := range nonFinite {
		facts = append(facts, procFact{PID: int32(i + 1), Name: "proc-" + tc.name, CPUPercent: tc.value})
	}
	rows := collectProcFacts(t, procSourceFor(facts...))
	if len(rows) != len(nonFinite) {
		t.Fatalf("collectProcesses returned %d rows, want %d", len(rows), len(nonFinite))
	}
	for i, tc := range nonFinite {
		if rows[i].CPUPercent != 0 {
			t.Errorf("cpu_percent for %s = %v, want 0", tc.name, rows[i].CPUPercent)
		}
	}
	encoded, err := json.Marshal(rows)
	if err != nil {
		t.Fatalf("json.Marshal(processes) error = %v, want nil: a non-finite number must not reach the wire", err)
	}
	if strings.Contains(string(encoded), "NaN") {
		t.Errorf("marshalled processes contain a NaN token: %s", encoded)
	}
	if strings.Contains(string(encoded), "Inf") {
		t.Errorf("marshalled processes contain an Inf token: %s", encoded)
	}
}

// TestCollectProcessesEmptyTable covers the shape of "no processes": the slice
// is non-nil and marshals as [], so a host whose table came back empty reads as
// empty rather than as null.
func TestCollectProcessesEmptyTable(t *testing.T) {
	cases := []struct {
		name string
		src  procSource
	}{
		{name: "nil facts", src: func(context.Context) ([]procFact, error) { return nil, nil }},
		{name: "empty facts", src: func(context.Context) ([]procFact, error) { return []procFact{}, nil }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows := collectProcFacts(t, tc.src)
			if rows == nil {
				t.Fatal("collectProcesses = nil, want an empty non-nil slice so the report serialises []")
			}
			if len(rows) != 0 {
				t.Fatalf("collectProcesses returned %d rows, want 0", len(rows))
			}
			encoded, err := json.Marshal(rows)
			if err != nil {
				t.Fatalf("json.Marshal(processes) error = %v, want nil", err)
			}
			if string(encoded) != "[]" {
				t.Errorf("marshalled processes = %s, want []", encoded)
			}
			snapEncoded, err := json.Marshal(Snapshot{Inventory: Inventory{Processes: rows}, Services: []Service{}})
			if err != nil {
				t.Fatalf("json.Marshal(Snapshot) error = %v, want nil", err)
			}
			if !strings.Contains(string(snapEncoded), `"processes":[]`) {
				t.Errorf("snapshot JSON = %s, want the processes field serialised as []", snapEncoded)
			}
		})
	}
}

// TestCollectProcessesSourceError covers the error contract and the degradation
// it implies: the source's error reaches the caller wrapped, and because Collect
// guards this one family with an err == nil check, a process-table failure
// leaves every other family in the snapshot and Collect returns no error at all.
func TestCollectProcessesSourceError(t *testing.T) {
	sentinel := errors.New("/proc unreadable")
	rows, err := (&Collector{}).collectProcesses(context.Background(), func(context.Context) ([]procFact, error) {
		return nil, sentinel
	})
	if err == nil {
		t.Fatal("collectProcesses error = nil, want the source's error")
	}
	if !errors.Is(err, sentinel) {
		t.Errorf("collectProcesses error = %v, want it to wrap %v", err, sentinel)
	}
	if !strings.Contains(err.Error(), "collector: process table:") {
		t.Errorf("collectProcesses error = %q, want the collector: process table: prefix", err.Error())
	}
	if rows != nil {
		t.Errorf("collectProcesses rows = %+v, want nil alongside the error", rows)
	}

	// Collect degrades the family rather than the report: on a host with no
	// systemd and no Docker configured, the rest of the snapshot still arrives.
	clock := &advancingClock{at: time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC)}
	c, err := New(&config.Config{ReportInterval: config.Duration(30 * time.Second)}, snapshotCounterDeps(Deps{
		Probe:    okProbe,
		Clock:    clock.Now,
		LookPath: noSystemctl,
	}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// The first collection has no counters to compare against, so the second,
	// one interval later, is the report that shows the families measured,
	// against the counters snapshotCounterDeps injects and the clock advance
	// below.
	if _, err := c.Collect(context.Background()); err != nil {
		t.Fatalf("first Collect: %v", err)
	}
	clock.Advance(30 * time.Second)

	snap, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect returned an error, want nil: a failed family degrades only itself")
	}
	if snap.Inventory.Hostname == "" {
		t.Error("inventory.hostname is empty, want the host's name")
	}
	if snap.Metrics.Mem.TotalBytes == 0 {
		t.Error("metrics.mem.total_bytes = 0, want the host's memory")
	}
	if len(snap.Metrics.Disk) == 0 {
		t.Error("metrics.disk is empty, want at least one filesystem")
	}
	if len(snap.Metrics.Net) == 0 {
		t.Error("metrics.net is empty, want at least one interface")
	}
	if busy := snap.Metrics.Cpu.UsageUser + snap.Metrics.Cpu.UsageSystem + snap.Metrics.Cpu.UsageIdle +
		snap.Metrics.Cpu.UsageIowait + snap.Metrics.Cpu.UsageSteal; busy <= 0 {
		t.Errorf("metrics.cpu = %+v, want at least one non-zero field", snap.Metrics.Cpu)
	}
	if snap.Inventory.Processes == nil {
		t.Error("inventory.processes = nil, want a slice")
	}
}

// TestCollectProcessesWireKeys pins the wire contract: exactly the eight process
// keys the backend reads (plan 0.4.2), and no key that could carry the argument
// vector under another name.
func TestCollectProcessesWireKeys(t *testing.T) {
	rows := collectProcFacts(t, procSourceFor(procFact{
		PID:        7,
		PPID:       1,
		Name:       "nginx",
		User:       "www-data",
		CPUPercent: 1.25,
		RSSBytes:   4096,
		StartTime:  time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC),
		Argv:       []string{"nginx", "-g", "daemon off;"},
	}))
	encoded, err := json.Marshal(rows)
	if err != nil {
		t.Fatalf("json.Marshal(processes) error = %v, want nil", err)
	}
	var decoded []map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("json.Unmarshal(processes) error = %v, want nil", err)
	}
	if len(decoded) != 1 {
		t.Fatalf("decoded %d rows, want 1", len(decoded))
	}
	keys := make([]string, 0, len(decoded[0]))
	for key := range decoded[0] {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	want := []string{"cmdline_hash", "cpu_percent", "name", "pid", "ppid", "rss_bytes", "start_time", "user"}
	if !slices.Equal(keys, want) {
		t.Errorf("Process JSON keys = %v, want %v", keys, want)
	}
	for _, forbidden := range []string{"argv", "cmdline", "command"} {
		if _, present := decoded[0][forbidden]; present {
			t.Errorf("Process JSON carries a %q key, want the argv hashed and nothing else", forbidden)
		}
		if strings.Contains(string(encoded), `"`+forbidden+`"`) {
			t.Errorf("marshalled processes contain a %q key: %s", forbidden, encoded)
		}
	}
	if rows[0].CmdlineHash == "" {
		t.Error("cmdline_hash is empty for a readable argv, want the digest")
	}
}

// TestCollectProcessesServicesWithoutSystemd covers the process-signature
// fallback (plan 0.4.3, 0.10.2 row 5): on a host whose systemctl probe failed,
// redis is still discovered from its process name and listening port, and is
// reported with an empty unit because a unit name is never invented for a host
// without systemd.
func TestCollectProcessesServicesWithoutSystemd(t *testing.T) {
	fixed := time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC)
	c, err := New(&config.Config{ReportInterval: config.Duration(30 * time.Second)}, Deps{
		Probe:    okProbe,
		Clock:    func() time.Time { return fixed },
		LookPath: noSystemctl,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if c.SystemdAvailable() {
		t.Fatal("SystemdAvailable() = true after a failed probe, want false")
	}

	rows, err := c.collectProcesses(context.Background(), procSourceFor(procFact{
		PID: 55, PPID: 1, Name: "redis-server", User: "redis",
		Argv: []string{"redis-server", "*:6379"},
	}))
	if err != nil {
		t.Fatalf("collectProcesses() error = %v, want nil", err)
	}
	inv := Inventory{
		Systemd:   c.SystemdAvailable(),
		Processes: rows,
		ListeningPorts: []ListeningPort{
			{Protocol: "tcp", Address: "127.0.0.1", Port: 6379, PID: 55, ProcessName: "redis-server"},
		},
	}

	services := c.inferServices(context.Background(), &inv)
	if len(services) != 1 {
		t.Fatalf("inferServices = %+v, want exactly the redis row", services)
	}
	redis := services[0]
	if redis.Signature != "redis" {
		t.Errorf("signature = %q, want redis", redis.Signature)
	}
	if redis.Unit != "" {
		t.Errorf("unit = %q, want empty: a host without systemd has no unit to name", redis.Unit)
	}
	if redis.State != "active" {
		t.Errorf("state = %q, want active from the running process and its listening port", redis.State)
	}
	if !slices.Equal(redis.Ports, []int{6379}) {
		t.Errorf("ports = %v, want [6379]", redis.Ports)
	}
	if len(redis.Checks) != 1 || redis.Checks[0].Name != "tcp:6379" || redis.Checks[0].Status != probe.StatusOK {
		t.Errorf("checks = %+v, want the implicit tcp:6379 probe answered ok", redis.Checks)
	}
}

// TestCollectProcessesIntervalCPU pins the per-interval CPU share: the first
// walk has no baseline and reports zero, a pid whose cumulative CPU time
// advanced reports its share of one core over the elapsed interval, a pid whose
// counter went backwards — a recycled pid — reports zero rather than a negative
// share, and a pid that exited leaves nothing behind.
func TestCollectProcessesIntervalCPU(t *testing.T) {
	c := &Collector{}
	at := time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC)

	first := []procFact{{PID: 100}, {PID: 200}, {PID: 300}}
	c.applyProcessCPU(at, first, []float64{10, 20, 5})
	for _, fact := range first {
		if fact.CPUPercent != 0 {
			t.Errorf("first walk pid %d CPUPercent = %v, want 0: no baseline exists yet", fact.PID, fact.CPUPercent)
		}
	}

	// Ten seconds later: pid 100 burned 5 CPU seconds (50% of one core), pid 200
	// reported no CPU time, pid 300's counter went backwards from 5 to 2, and pid
	// 400 is seen for the first time.
	second := []procFact{{PID: 100}, {PID: 200}, {PID: 300}, {PID: 400}}
	c.applyProcessCPU(at.Add(10*time.Second), second, []float64{15, 20, 2, 7})
	want := []float64{50, 0, 0, 0}
	for i, fact := range second {
		if fact.CPUPercent != want[i] {
			t.Errorf("second walk pid %d CPUPercent = %v, want %v", fact.PID, fact.CPUPercent, want[i])
		}
	}

	// A clock that did not advance leaves the share at zero rather than dividing
	// by a zero interval.
	same := []procFact{{PID: 100}}
	c.applyProcessCPU(at.Add(10*time.Second), same, []float64{50})
	if same[0].CPUPercent != 0 {
		t.Errorf("CPUPercent = %v over a zero-length interval, want 0", same[0].CPUPercent)
	}

	// The baseline holds only the pids of the latest walk.
	c.applyProcessCPU(at.Add(20*time.Second), []procFact{{PID: 100}, {PID: 400}}, []float64{50, 7})
	c.mu.Lock()
	held := len(c.processBaseline)
	_, exited := c.processBaseline[200]
	c.mu.Unlock()
	if held != 2 {
		t.Errorf("processBaseline holds %d pids after a two-pid walk, want 2", held)
	}
	if exited {
		t.Error("processBaseline still holds pid 200, want an exited pid dropped")
	}
}

// TestCollectProcessesGuards covers the function's own input handling: a nil
// source is this package's misuse and is refused, a nil context falls back to a
// background one, and an already-cancelled context is reported rather than
// walked.
func TestCollectProcessesGuards(t *testing.T) {
	c := &Collector{}
	rows, err := c.collectProcesses(context.Background(), nil)
	if err == nil {
		t.Fatal("collectProcesses with a nil source: error = nil, want an error")
	}
	if !strings.Contains(err.Error(), "no source") {
		t.Errorf("collectProcesses with a nil source: error = %q, want it to name the missing source", err)
	}
	if rows != nil {
		t.Errorf("collectProcesses with a nil source: rows = %+v, want nil", rows)
	}

	var background context.Context
	rows, err = c.collectProcesses(background, procSourceFor(procFact{PID: 1, Name: "init"}))
	if err != nil {
		t.Fatalf("collectProcesses with a nil context: error = %v, want nil", err)
	}
	if len(rows) != 1 || rows[0].PID != 1 {
		t.Errorf("collectProcesses with a nil context = %+v, want the init row", rows)
	}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	rows, err = c.collectProcesses(cancelled, func(context.Context) ([]procFact, error) {
		t.Error("the source was called although the context was already cancelled")
		return nil, nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("collectProcesses with a cancelled context: error = %v, want context.Canceled", err)
	}
	if err != nil && !strings.Contains(err.Error(), "collector: process table:") {
		t.Errorf("collectProcesses error = %q, want the collector: process table: prefix", err.Error())
	}
	if rows != nil {
		t.Errorf("collectProcesses with a cancelled context: rows = %+v, want nil", rows)
	}
}
