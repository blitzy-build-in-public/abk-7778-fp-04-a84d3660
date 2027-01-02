package reporter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fleetview/fleetview/agent/internal/collector"
	"github.com/fleetview/fleetview/agent/internal/config"
)

// The fixtures every client test draws on: the host id has the shape the
// control plane issues, the token is a value no log line or error may ever
// contain, and the two acknowledgement bodies are the ones the backend's
// ReportAck serialises.
const (
	testHostID       = "01JQ8Z6T9K4M2X5V7B1C3D5E7F"
	testToken        = "agent-token-must-not-leak"
	testAgentVersion = "1.0.0"

	acceptedBody  = `{"accepted":true,"duplicate":false}`
	duplicateBody = `{"accepted":true,"duplicate":true}`
)

// testNow is the injected host clock. Every test fixes it, so the Date header a
// test sets produces an exact, reproducible clock offset and nothing depends on
// the wall clock.
func testNow() time.Time {
	return time.Date(2026, 5, 4, 10, 0, 0, 0, time.UTC)
}

// discardLogger is a logger that writes nowhere.
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// syncBuffer collects log output. The reporter holds its mutex while it logs,
// but a test asserts on the buffer from its own goroutine, so the buffer is
// guarded too.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// capturingLogger returns a logger that writes every level into buffer, so a
// test can assert what the reporter logged without a hook.
func capturingLogger(buffer *syncBuffer) *slog.Logger {
	return slog.New(slog.NewTextHandler(buffer, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// recordedRequest is one POST the test server received, parsed enough to assert
// on the request line, the three headers the wire contract fixes and the
// report's JSON fields.
type recordedRequest struct {
	method        string
	path          string
	contentType   string
	authorization string
	hostHeader    string
	body          []byte
	report        map[string]json.RawMessage
}

// testServer is an httptest server that records every request and answers
// through respond. call is the 1-based index of the request, so a handler can
// answer differently on a retry or a replay without mutable state of its own.
//
// Every response carries the test clock as its Date header unless the respond
// function sets one, so the observed clock offset is exactly zero in every test
// that does not ask for a skew.
type testServer struct {
	t        *testing.T
	srv      *httptest.Server
	mu       sync.Mutex
	requests []recordedRequest
	respond  func(w http.ResponseWriter, call int, req recordedRequest)
}

func newTestServer(t *testing.T, respond func(w http.ResponseWriter, call int, req recordedRequest)) *testServer {
	t.Helper()
	ts := &testServer{t: t, respond: respond}
	ts.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("reading the request body: %v", err)
		}
		rec := recordedRequest{
			method:        r.Method,
			path:          r.URL.Path,
			contentType:   r.Header.Get("Content-Type"),
			authorization: r.Header.Get("Authorization"),
			hostHeader:    r.Header.Get("X-Fleetview-Host-Id"),
			body:          body,
		}
		if err := json.Unmarshal(body, &rec.report); err != nil {
			t.Errorf("request body is not a JSON object: %v; body: %s", err, body)
		}
		ts.mu.Lock()
		ts.requests = append(ts.requests, rec)
		call := len(ts.requests)
		ts.mu.Unlock()
		w.Header().Set("Date", testNow().Format(http.TimeFormat))
		ts.respond(w, call, rec)
	}))
	t.Cleanup(ts.srv.Close)
	return ts
}

// recorded returns the requests the server has seen so far, oldest first.
func (ts *testServer) recorded() []recordedRequest {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return append([]recordedRequest(nil), ts.requests...)
}

// sequences returns the sequence number of every request the server received,
// in arrival order.
func (ts *testServer) sequences() []int64 {
	recs := ts.recorded()
	out := make([]int64, 0, len(recs))
	for _, rec := range recs {
		var head struct {
			Sequence int64 `json:"sequence"`
		}
		if err := json.Unmarshal(rec.body, &head); err != nil {
			ts.t.Errorf("decoding the sequence of a received report: %v", err)
		}
		out = append(out, head.Sequence)
	}
	return out
}

// writeJSON answers with a JSON body.
func writeJSON(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// writeEnvelope answers with the control plane's uniform error envelope.
func writeEnvelope(w http.ResponseWriter, status int, code, message string) {
	// Marshalling a map of strings cannot fail, so the error is not worth a
	// branch in a test helper.
	payload, _ := json.Marshal(map[string]any{
		"error": map[string]any{"code": code, "message": message, "details": map[string]any{}},
	})
	writeJSON(w, status, string(payload))
}

// acceptAll answers every report with an acceptance.
func acceptAll(w http.ResponseWriter, _ int, _ recordedRequest) {
	writeJSON(w, http.StatusAccepted, acceptedBody)
}

// decodeReport decodes one field of a received report into T. It reports a
// failure through t.Errorf rather than t.Fatalf because a handler goroutine may
// call it, and returning the zero value on failure still fails the assertion
// that consumes it.
func decodeReport[T any](t *testing.T, rec recordedRequest, field string) T {
	t.Helper()
	var value T
	raw, ok := rec.report[field]
	if !ok {
		t.Errorf("report carries no %q field; body: %s", field, rec.body)
		return value
	}
	if err := json.Unmarshal(raw, &value); err != nil {
		t.Errorf("decoding report field %q: %v", field, err)
	}
	return value
}

// withReporterJunk returns the fixture with values in the reporter-owned
// fields: the reporter must overwrite them on its own copy of the snapshot and
// leave the caller's value alone.
func withReporterJunk(snap collector.Snapshot) collector.Snapshot {
	snap.SchemaVersion = 99
	snap.HostID = "not-this-host"
	snap.Sequence = 4242
	snap.ClockOffsetMS = -7
	snap.AgentVersion = "junk"
	snap.SpoolDropped = 13
	return snap
}

// testSnapshot is a report the backend's AgentReport accepts: every slice is
// non-nil so the payload carries [] rather than null, and the reporter-owned
// fields are zero as internal/collector leaves them.
func testSnapshot() collector.Snapshot {
	recvBPS := 1827341.5
	sentBPS := 923004.2
	return collector.Snapshot{
		CollectedAt:     time.Date(2026, 5, 4, 10, 0, 0, 0, time.UTC),
		IntervalSeconds: 30,
		Metrics: collector.Metrics{
			Cpu: collector.CPU{
				UsageUser:   41.2,
				UsageSystem: 12.7,
				UsageIdle:   44.9,
				UsageIowait: 1.1,
			},
			Mem: collector.Mem{
				UsedPercent:     63.4,
				UsedBytes:       4257218560,
				AvailableBytes:  2458353664,
				TotalBytes:      8323203072,
				CachedBytes:     1752207360,
				SwapUsedPercent: 2.0,
			},
			Disk: []collector.Disk{{
				Device:      "/dev/vda1",
				Path:        "/",
				Fstype:      "ext4",
				UsedPercent: 71.8,
				UsedBytes:   26843545600,
				FreeBytes:   10737418240,
				TotalBytes:  40265318400,
				InodesFree:  1183422,
			}},
			Net: []collector.Net{{
				Interface: "eth0",
				RecvBPS:   &recvBPS,
				SentBPS:   &sentBPS,
			}},
		},
		Inventory: collector.Inventory{
			Hostname:       "web-1",
			FQDN:           "web-1.example.internal",
			OS:             "Debian GNU/Linux 13 (trixie)",
			Kernel:         "6.12.9-amd64",
			Arch:           "amd64",
			BootTime:       time.Date(2026, 4, 28, 3, 11, 2, 0, time.UTC),
			UptimeSeconds:  546268,
			Load1:          1.42,
			Load5:          1.18,
			Load15:         0.96,
			Interfaces:     []collector.Interface{},
			ListeningPorts: []collector.ListeningPort{},
			Connections:    []collector.Connection{},
			Processes:      []collector.Process{},
			Units:          []collector.Unit{},
			Containers:     []collector.Container{},
			LogSources:     []collector.LogSourceInfo{},
		},
		Services: []collector.Service{},
	}
}

// newTestReporter builds a Reporter against ts with the fixtures every test
// shares. stateDir is the state directory to use; an empty one gets a fresh
// temporary directory. tweak adjusts the configuration and the options before
// New validates them.
func newTestReporter(t *testing.T, ts *testServer, stateDir string, tweak func(*config.Config, *Options)) *Reporter {
	t.Helper()
	if stateDir == "" {
		stateDir = t.TempDir()
	}
	cfg := &config.Config{
		BackendURL: ts.srv.URL,
		HostID:     testHostID,
		StateDir:   stateDir,
	}
	opts := Options{
		Token:        testToken,
		AgentVersion: testAgentVersion,
		Logger:       discardLogger(),
		Now:          testNow,
		HTTPClient:   ts.srv.Client(),
	}
	if tweak != nil {
		tweak(cfg, &opts)
	}
	rep, err := New(cfg, opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = rep.Close() })
	return rep
}

// withLogger installs a capturing logger and returns the buffer it writes to.
func withLogger(buffer *syncBuffer) func(*config.Config, *Options) {
	return func(_ *config.Config, opts *Options) {
		opts.Logger = capturingLogger(buffer)
	}
}

func TestNewValidatesItsArguments(t *testing.T) {
	dir := t.TempDir()
	valid := func() *config.Config {
		return &config.Config{BackendURL: "http://backend:8000", HostID: testHostID, StateDir: dir}
	}
	validOpts := func() Options { return Options{Token: testToken, AgentVersion: testAgentVersion} }

	cases := []struct {
		name    string
		cfg     func() *config.Config
		opts    func() Options
		wantErr string
	}{
		{
			name:    "no configuration",
			cfg:     func() *config.Config { return nil },
			opts:    validOpts,
			wantErr: "configuration is required",
		},
		{
			name: "unparsable backend URL",
			cfg: func() *config.Config {
				c := valid()
				c.BackendURL = "http://exa mple.com"
				return c
			},
			opts:    validOpts,
			wantErr: "cannot be parsed",
		},
		{
			name: "backend URL with another scheme",
			cfg: func() *config.Config {
				c := valid()
				c.BackendURL = "ftp://backend:8000"
				return c
			},
			opts:    validOpts,
			wantErr: "http or https",
		},
		{
			name: "backend URL without a host",
			cfg: func() *config.Config {
				c := valid()
				c.BackendURL = "http:///api"
				return c
			},
			opts:    validOpts,
			wantErr: "has no host",
		},
		{
			name: "no host id",
			cfg: func() *config.Config {
				c := valid()
				c.HostID = "   "
				return c
			},
			opts:    validOpts,
			wantErr: "host id is required",
		},
		{
			name: "no token",
			cfg:  valid,
			opts: func() Options {
				o := validOpts()
				o.Token = ""
				return o
			},
			wantErr: "agent token is required",
		},
		{
			name: "token with a character a header cannot carry",
			cfg:  valid,
			opts: func() Options {
				o := validOpts()
				o.Token = "bad token"
				return o
			},
			wantErr: "not valid in a header value",
		},
		{
			name: "no agent version",
			cfg:  valid,
			opts: func() Options {
				o := validOpts()
				o.AgentVersion = ""
				return o
			},
			wantErr: "agent version is required",
		},
		{
			name: "no state directory",
			cfg: func() *config.Config {
				c := valid()
				c.StateDir = ""
				return c
			},
			opts:    validOpts,
			wantErr: "state directory is required",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rep, err := New(tc.cfg(), tc.opts())
			if err == nil {
				t.Fatalf("New accepted the configuration; want an error containing %q", tc.wantErr)
			}
			if rep != nil {
				t.Fatalf("New returned a reporter alongside its error")
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("New error = %q, want it to contain %q", err.Error(), tc.wantErr)
			}
			if strings.Contains(err.Error(), testToken) {
				t.Fatalf("the error echoes the agent token: %q", err.Error())
			}
		})
	}
}

func TestNewRejectsAStatePathThatIsNotADirectory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "regular-file")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatalf("write the blocker file: %v", err)
	}
	cfg := &config.Config{BackendURL: "http://backend:8000", HostID: testHostID, StateDir: path}
	if _, err := New(cfg, Options{Token: testToken, AgentVersion: testAgentVersion}); err == nil {
		t.Fatal("New accepted a state path that is a regular file")
	}
}

func TestNewReportsAnUnreadableSequenceFile(t *testing.T) {
	// A missing sequence file is the first start and means 0. Anything else that
	// stops the file being read is not a first start — the control plane may
	// already have seen the number it holds — so New fails with an error that
	// names the file rather than restarting the sequence and risking a duplicate
	// (AAP §0.4.2's idempotency key, §0.14.1's wrapped errors). A directory in
	// the sequence file's place is the unreadable path a test can produce as root.
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, sequenceFileName), 0o700); err != nil {
		t.Fatalf("put a directory where the sequence file belongs: %v", err)
	}
	cfg := &config.Config{BackendURL: "http://backend:8000", HostID: testHostID, StateDir: dir}
	rep, err := New(cfg, Options{Token: testToken, AgentVersion: testAgentVersion, Now: testNow})
	if err == nil {
		_ = rep.Close()
		t.Fatal("New accepted a sequence file it could not read")
	}
	if !strings.Contains(err.Error(), "read sequence file") {
		t.Errorf("New error = %q, want it to name the sequence file it could not read", err.Error())
	}
}

// TestNewPlumbsTheTokenIntoTheSpool checks that New hands the agent token to the spool it
// opens, so a warning about a file under a state directory whose path carries the token
// reaches the log scrubbed: the spool's path attributes name files under state_dir, and that
// path can carry the credential.
func TestNewPlumbsTheTokenIntoTheSpool(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), testToken, "state")
	spoolDir := filepath.Join(stateDir, spoolDirName)
	if err := os.MkdirAll(spoolDir, 0o700); err != nil {
		t.Fatalf("create the token-bearing spool directory: %v", err)
	}
	// One whole record and a torn tail: opening the spool discards the torn append and warns
	// about it.
	torn := append(joinRecords(reportRecord(1)), []byte(`{"sequence":1,"truncated`)...)
	if err := os.WriteFile(filepath.Join(spoolDir, spoolRecordsFile), torn, 0o600); err != nil {
		t.Fatalf("write the torn records file: %v", err)
	}

	var logs syncBuffer
	cfg := &config.Config{BackendURL: "http://backend:8000", HostID: testHostID, StateDir: stateDir}
	rep, err := New(cfg, Options{
		Token:        testToken,
		AgentVersion: testAgentVersion,
		Logger:       capturingLogger(&logs),
		Now:          testNow,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = rep.Close() })

	out := logs.String()
	if !strings.Contains(out, "spool: discarded a report torn by an interrupted append") {
		t.Fatalf("the spool's torn-append warning was not logged: %s", out)
	}
	if strings.Contains(out, testToken) {
		t.Fatalf("the agent token reached the log through the spool: %s", out)
	}
	if !strings.Contains(out, "[redacted]") {
		t.Errorf("the token in the spool's path attribute was not redacted: %s", out)
	}
}

// TestNewScrubsTheTokenFromTheSequenceWarning checks that the WARN New emits about an
// unreadable sequence file scrubs the agent token from the path it names. That path is under
// state_dir, and a state_dir path can carry the credential (AAP §0.14.1: agent logs are
// always safe to paste).
func TestNewScrubsTheTokenFromTheSequenceWarning(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), testToken, "state")
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatalf("create the token-bearing state directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(stateDir, sequenceFileName), []byte("not-a-number\n"), 0o600); err != nil {
		t.Fatalf("seed the unreadable sequence file: %v", err)
	}

	var logs syncBuffer
	cfg := &config.Config{BackendURL: "http://backend:8000", HostID: testHostID, StateDir: stateDir}
	rep, err := New(cfg, Options{
		Token:        testToken,
		AgentVersion: testAgentVersion,
		Logger:       capturingLogger(&logs),
		Now:          testNow,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = rep.Close() })

	out := logs.String()
	if !strings.Contains(out, "level=WARN") || !strings.Contains(out, "the sequence file is unreadable") {
		t.Fatalf("the sequence file warning was not logged at Warn: %s", out)
	}
	if strings.Contains(out, testToken) {
		t.Fatalf("the agent token reached the log through the sequence path: %s", out)
	}
	if strings.Contains(out, testToken[:16]) {
		t.Fatalf("a prefix of the agent token reached the log through the sequence path: %s", out)
	}
	if !strings.Contains(out, "[redacted]") {
		t.Errorf("the token in the sequence path attribute was not redacted: %s", out)
	}
}

func TestNewAppliesDefaultsAndCreatesItsState(t *testing.T) {
	// The state directory does not exist yet: New creates it and the spool
	// inside it, so a host with a fresh state_dir needs no preparation step.
	stateDir := filepath.Join(t.TempDir(), "state")
	cfg := &config.Config{
		BackendURL: "http://backend:8000/",
		HostID:     testHostID,
		StateDir:   stateDir,
	}

	rep, err := New(cfg, Options{Token: testToken, AgentVersion: testAgentVersion})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = rep.Close() })

	if rep.reportsURL != "http://backend:8000/api/v1/agent/reports" {
		t.Errorf("reports URL = %q, want the reports path appended once", rep.reportsURL)
	}
	if rep.maxFlush != defaultMaxFlushPerCycle {
		t.Errorf("maxFlush = %d, want the default of %d", rep.maxFlush, defaultMaxFlushPerCycle)
	}
	if rep.logger != slog.Default() {
		t.Errorf("logger was not defaulted to slog.Default()")
	}
	if rep.now == nil {
		t.Errorf("now was not defaulted")
	}
	if rep.httpClient == nil || rep.httpClient.Timeout != requestTimeout {
		t.Errorf("the default HTTP client does not carry the ten-second timeout")
	}
	if rep.lastSequence != 0 {
		t.Errorf("lastSequence = %d on a first start, want 0", rep.lastSequence)
	}
	if rep.hasClockOffset || rep.clockOffsetMS != 0 {
		t.Errorf("the clock offset was not started at its unset state")
	}
	if rep.spool == nil {
		t.Fatal("the spool was not opened")
	}

	info, err := os.Stat(stateDir)
	if err != nil {
		t.Fatalf("stat the state directory: %v", err)
	}
	if !info.IsDir() {
		t.Errorf("the state directory was not created")
	}
	if _, err := os.Stat(filepath.Join(stateDir, spoolDirName)); err != nil {
		t.Errorf("the spool directory was not created: %v", err)
	}
	if rep.sequencePath != filepath.Join(stateDir, sequenceFileName) {
		t.Errorf("sequencePath = %q, want it under state_dir", rep.sequencePath)
	}
}

func TestReportAccepted(t *testing.T) {
	ts := newTestServer(t, acceptAll)
	rep := newTestReporter(t, ts, "", nil)

	snap := withReporterJunk(testSnapshot())
	result, err := rep.Report(context.Background(), snap)
	if err != nil {
		t.Fatalf("Report: %v", err)
	}

	if result.Outcome != OutcomeAccepted {
		t.Errorf("outcome = %q, want %q", result.Outcome, OutcomeAccepted)
	}
	if result.StatusCode != http.StatusAccepted {
		t.Errorf("status = %d, want 202", result.StatusCode)
	}
	if result.Spooled || result.Duplicate {
		t.Errorf("accepted report reported spooled=%t duplicate=%t", result.Spooled, result.Duplicate)
	}
	if result.Attempts != 1 {
		t.Errorf("attempts = %d, want 1", result.Attempts)
	}
	if result.Dropped != 0 {
		t.Errorf("dropped = %d, want 0", result.Dropped)
	}

	recs := ts.recorded()
	if len(recs) != 1 {
		t.Fatalf("the server saw %d requests, want 1", len(recs))
	}
	rec := recs[0]
	if rec.method != http.MethodPost {
		t.Errorf("method = %q, want POST", rec.method)
	}
	if rec.path != "/api/v1/agent/reports" {
		t.Errorf("path = %q, want /api/v1/agent/reports", rec.path)
	}
	if rec.contentType != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", rec.contentType)
	}
	if rec.authorization != "Bearer "+testToken {
		t.Errorf("Authorization = %q, want the bearer token", rec.authorization)
	}
	if rec.hostHeader != testHostID {
		t.Errorf("X-Fleetview-Host-Id = %q, want %q", rec.hostHeader, testHostID)
	}

	if got := decodeReport[int](t, rec, "schema_version"); got != reportSchemaVersion {
		t.Errorf("schema_version = %d, want %d", got, reportSchemaVersion)
	}
	if got := decodeReport[string](t, rec, "host_id"); got != testHostID {
		t.Errorf("host_id = %q, want %q", got, testHostID)
	}
	if got := decodeReport[int64](t, rec, "sequence"); got != 1 {
		t.Errorf("sequence = %d, want 1", got)
	}
	if got := decodeReport[int64](t, rec, "clock_offset_ms"); got != 0 {
		t.Errorf("clock_offset_ms = %d, want 0 before any response", got)
	}
	if got := decodeReport[string](t, rec, "agent_version"); got != testAgentVersion {
		t.Errorf("agent_version = %q, want %q", got, testAgentVersion)
	}
	if _, ok := rec.report["spool_dropped"]; ok {
		t.Errorf("the payload carries spool_dropped with nothing dropped: %s", rec.body)
	}

	// The collector's own keys survive the reporter's stamp untouched.
	if got := decodeReport[int](t, rec, "interval_seconds"); got != 30 {
		t.Errorf("interval_seconds = %d, want 30", got)
	}
	if _, ok := rec.report["collected_at"]; !ok {
		t.Errorf("the payload lost collected_at: %s", rec.body)
	}
	var metrics struct {
		Cpu struct {
			UsageUser float64 `json:"usage_user"`
		} `json:"cpu"`
	}
	if err := json.Unmarshal(rec.report["metrics"], &metrics); err != nil {
		t.Fatalf("decoding metrics: %v", err)
	}
	if metrics.Cpu.UsageUser != 41.2 {
		t.Errorf("metrics.cpu.usage_user = %v, want 41.2", metrics.Cpu.UsageUser)
	}
	var inventory struct {
		Hostname string `json:"hostname"`
	}
	if err := json.Unmarshal(rec.report["inventory"], &inventory); err != nil {
		t.Fatalf("decoding inventory: %v", err)
	}
	if inventory.Hostname != "web-1" {
		t.Errorf("inventory.hostname = %q, want web-1", inventory.Hostname)
	}

	// The caller's snapshot is left exactly as it was handed over.
	if snap.SchemaVersion != 99 || snap.HostID != "not-this-host" || snap.Sequence != 4242 ||
		snap.ClockOffsetMS != -7 || snap.AgentVersion != "junk" || snap.SpoolDropped != 13 {
		t.Errorf("Report modified the caller's snapshot: %+v", snap)
	}

	second, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("second Report: %v", err)
	}
	if second.Outcome != OutcomeAccepted {
		t.Fatalf("second outcome = %q, want accepted", second.Outcome)
	}
	if got := ts.sequences(); len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Errorf("sequences = %v, want [1 2]", got)
	}
}

func TestReportDuplicate(t *testing.T) {
	ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		writeJSON(w, http.StatusAccepted, duplicateBody)
	})
	rep := newTestReporter(t, ts, "", nil)

	result, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("Report: %v", err)
	}
	if result.Outcome != OutcomeDuplicate {
		t.Errorf("outcome = %q, want %q", result.Outcome, OutcomeDuplicate)
	}
	if !result.Duplicate {
		t.Errorf("Duplicate = false, want true")
	}
	if result.Spooled {
		t.Errorf("a duplicate acknowledgement spooled the report")
	}
	if got := len(ts.recorded()); got != 1 {
		t.Errorf("the server saw %d requests, want 1", got)
	}
	if got := rep.spool.Len(); got != 0 {
		t.Errorf("the spool holds %d records after a duplicate, want 0", got)
	}
}

func TestReportSequencePersistedAndMonotonic(t *testing.T) {
	// The sequence is the report's idempotency key: it is stamped and persisted
	// before the report is sent or spooled, and a restart continues from the
	// persisted counter instead of reusing a number the control plane would read
	// as a duplicate and skip evaluating (AAP §0.4.2).
	t.Run("persisted before the attempt and continued across a restart", func(t *testing.T) {
		stateDir := t.TempDir()

		var mu sync.Mutex
		var inFlight string
		ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
			data, err := os.ReadFile(filepath.Join(stateDir, sequenceFileName))
			mu.Lock()
			switch {
			case err != nil:
				inFlight = "read failed: " + err.Error()
			default:
				inFlight = strings.TrimSpace(string(data))
			}
			mu.Unlock()
			writeJSON(w, http.StatusAccepted, acceptedBody)
		})
		rep := newTestReporter(t, ts, stateDir, nil)

		// A missing sequence file is a first start: the counter is 0, so the
		// first report this host ever sends carries sequence 1.
		if got := rep.lastSequence; got != 0 {
			t.Errorf("lastSequence = %d with no sequence file, want 0", got)
		}

		if _, err := rep.Report(context.Background(), testSnapshot()); err != nil {
			t.Fatalf("Report: %v", err)
		}

		mu.Lock()
		seen := inFlight
		mu.Unlock()
		if seen != "1" {
			t.Errorf("the sequence file held %q while sequence 1 was in flight, want 1", seen)
		}

		data, err := os.ReadFile(filepath.Join(stateDir, sequenceFileName))
		if err != nil {
			t.Fatalf("read the sequence file: %v", err)
		}
		if got := strings.TrimSpace(string(data)); got != "1" {
			t.Errorf("the sequence file holds %q after the report, want 1", got)
		}
		info, err := os.Stat(filepath.Join(stateDir, sequenceFileName))
		if err != nil {
			t.Fatalf("stat the sequence file: %v", err)
		}
		if perm := info.Mode().Perm(); perm != stateFileMode {
			t.Errorf("the sequence file mode is %o, want %o", perm, stateFileMode)
		}
		if _, err := os.Stat(filepath.Join(stateDir, sequenceTempName)); !os.IsNotExist(err) {
			t.Errorf("the temporary sequence file was left behind: %v", err)
		}

		// A second reporter over the same state directory continues from the
		// persisted counter instead of reusing a sequence.
		restarted := newTestReporter(t, ts, stateDir, nil)
		if got := restarted.lastSequence; got != 1 {
			t.Errorf("a restarted reporter loaded sequence %d, want 1", got)
		}
		if _, err := restarted.Report(context.Background(), testSnapshot()); err != nil {
			t.Fatalf("Report after restart: %v", err)
		}
		got := ts.sequences()
		if len(got) != 2 || got[0] != 1 || got[1] != 2 {
			t.Fatalf("sequences across a restart = %v, want [1 2]", got)
		}
		t.Logf("the report before the restart carried sequence %d; the report after it carried sequence %d",
			got[0], got[1])
		if got[1] <= got[0] {
			t.Errorf("the sequence after a restart (%d) is not greater than the one before it (%d)", got[1], got[0])
		}
	})

	t.Run("stamped before the report is spooled", func(t *testing.T) {
		stateDir := t.TempDir()
		closed := newTestServer(t, acceptAll)
		backendURL := closed.srv.URL
		closed.srv.Close()

		cfg := &config.Config{BackendURL: backendURL, HostID: testHostID, StateDir: stateDir}
		rep, err := New(cfg, Options{
			Token:        testToken,
			AgentVersion: testAgentVersion,
			Logger:       discardLogger(),
			Now:          testNow,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = rep.Close() })

		result, err := rep.Report(context.Background(), testSnapshot())
		if err != nil {
			t.Fatalf("Report: %v", err)
		}
		if !result.Spooled {
			t.Fatalf("the report was not spooled although the backend was unreachable")
		}

		written, err := os.ReadFile(filepath.Join(stateDir, sequenceFileName))
		if err != nil {
			t.Fatalf("read the sequence file: %v", err)
		}
		persisted := strings.TrimSpace(string(written))

		records, err := rep.spool.Peek(1)
		if err != nil {
			t.Fatalf("peek the spool: %v", err)
		}
		if len(records) != 1 {
			t.Fatalf("the spool holds %d records, want 1", len(records))
		}
		var spooled struct {
			Sequence int64 `json:"sequence"`
		}
		if err := json.Unmarshal(records[0], &spooled); err != nil {
			t.Fatalf("decode the spooled payload: %v", err)
		}
		if fmt.Sprint(spooled.Sequence) != persisted {
			t.Errorf("the spooled payload carries sequence %d while the sequence file holds %q: the number is stamped before the report is spooled",
				spooled.Sequence, persisted)
		}
		if spooled.Sequence != 1 {
			t.Errorf("the spooled payload carries sequence %d, want 1", spooled.Sequence)
		}
	})
}

func TestDamagedSequenceFileRestartsAtOne(t *testing.T) {
	for _, content := range []string{"", "   ", "not-a-number", "-5", "12.5"} {
		t.Run("content="+content, func(t *testing.T) {
			stateDir := t.TempDir()
			if err := os.WriteFile(filepath.Join(stateDir, sequenceFileName), []byte(content), 0o600); err != nil {
				t.Fatalf("seed the damaged sequence file: %v", err)
			}
			logs := &syncBuffer{}
			ts := newTestServer(t, acceptAll)
			rep := newTestReporter(t, ts, stateDir, withLogger(logs))

			if _, err := rep.Report(context.Background(), testSnapshot()); err != nil {
				t.Fatalf("Report: %v", err)
			}
			if got := ts.sequences(); len(got) != 1 || got[0] != 1 {
				t.Errorf("sequences after a damaged counter = %v, want [1]", got)
			}
			if !strings.Contains(logs.String(), "restarts at 1") {
				t.Errorf("the damaged counter was not logged at Warn: %s", logs.String())
			}
		})
	}
}

func TestReportRejectedNotRetried(t *testing.T) {
	// A 4xx is a permanent refusal of this payload: it is never retried and
	// never spooled, and the operator has to see it, so the outcome is logged at
	// Warn with the status the control plane answered (AAP §0.4.2, §0.14.1).
	for _, status := range []int{
		http.StatusBadRequest,
		http.StatusForbidden,
		http.StatusNotFound,
		http.StatusConflict,
		http.StatusRequestEntityTooLarge,
		http.StatusUnprocessableEntity,
		http.StatusTooManyRequests,
	} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			logs := &syncBuffer{}
			ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
				writeEnvelope(w, status, "refused", "the control plane refused the report")
			})
			rep := newTestReporter(t, ts, "", withLogger(logs))

			result, err := rep.Report(context.Background(), testSnapshot())
			if err != nil {
				t.Fatalf("a rejected report returned an error: %v", err)
			}
			if result.Outcome != OutcomeRejected {
				t.Errorf("outcome = %q, want %q", result.Outcome, OutcomeRejected)
			}
			if result.StatusCode != status {
				t.Errorf("status = %d, want %d", result.StatusCode, status)
			}
			if result.Spooled {
				t.Errorf("a permanently rejected report was spooled")
			}
			if got := len(ts.recorded()); got != 1 {
				t.Errorf("the server saw %d requests, want 1 (a rejection is never retried)", got)
			}
			if got := rep.spool.Len(); got != 0 {
				t.Errorf("the spool holds %d records after a rejection, want 0", got)
			}

			out := logs.String()
			if !strings.Contains(out, "level=WARN") {
				t.Errorf("the rejection was not logged at Warn: %s", out)
			}
			if !strings.Contains(out, fmt.Sprintf("status=%d", status)) {
				t.Errorf("the warning does not name the status %d: %s", status, out)
			}
			if strings.Contains(out, testToken) {
				t.Errorf("the agent token reached the log: %s", out)
			}
		})
	}
}

func TestAnUnexpectedRedirectIsRejected(t *testing.T) {
	ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		w.WriteHeader(http.StatusFound)
	})
	rep := newTestReporter(t, ts, "", nil)

	result, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("Report: %v", err)
	}
	if result.Outcome != OutcomeRejected {
		t.Errorf("outcome = %q, want %q", result.Outcome, OutcomeRejected)
	}
	if result.Spooled {
		t.Errorf("an unexpected 3xx was spooled")
	}
	if got := len(ts.recorded()); got != 1 {
		t.Errorf("the server saw %d requests, want 1", got)
	}
}

func TestRateLimitIsRejectedAndLogsRetryAfter(t *testing.T) {
	// A 429 is classified as a rejection and never retried: the backend's ingest
	// ceiling is 10 reports per minute per host against a 2-per-minute cadence,
	// so being told to slow down means the limit or the interval was
	// misconfigured rather than that the control plane is under load (AAP
	// §0.7.3). The Retry-After the answer carried is logged for the operator.
	logs := &syncBuffer{}
	ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		w.Header().Set("Retry-After", "30")
		writeEnvelope(w, http.StatusTooManyRequests, "rate_limited", "the ingest limit of 10 per minute is exhausted")
	})
	rep := newTestReporter(t, ts, "", withLogger(logs))

	result, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("Report: %v", err)
	}
	if result.Outcome != OutcomeRejected {
		t.Errorf("outcome = %q, want %q", result.Outcome, OutcomeRejected)
	}
	if result.Spooled {
		t.Errorf("a 429 was spooled; the rate ceiling is a misconfiguration, not load")
	}
	if got := len(ts.recorded()); got != 1 {
		t.Errorf("the server saw %d requests, want 1 (a 429 is not retried)", got)
	}
	if got := rep.spool.Len(); got != 0 {
		t.Errorf("the spool holds %d records after a 429, want 0", got)
	}
	out := logs.String()
	if !strings.Contains(out, "retry_after=30s") {
		t.Errorf("the Retry-After value is missing from the log: %s", out)
	}
	if !strings.Contains(out, "rate_limited") {
		t.Errorf("the control plane's error code is missing from the log: %s", out)
	}
}

func TestReportAuthFailureNotSpooled(t *testing.T) {
	// A refused credential is not a transient failure: spooling it would fill
	// the bounded spool with reports that can never be sent until the token is
	// rotated, so each report is attempted once, refused, logged at Error and
	// dropped (AAP §0.4.2).
	logs := &syncBuffer{}
	ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		writeEnvelope(w, http.StatusUnauthorized, "unauthorized", "unknown agent token")
	})
	rep := newTestReporter(t, ts, "", withLogger(logs))

	for i := 0; i < 2; i++ {
		result, err := rep.Report(context.Background(), testSnapshot())
		if err != nil {
			t.Fatalf("Report %d: %v", i+1, err)
		}
		if result.Outcome != OutcomeAuthFailure {
			t.Errorf("outcome = %q, want %q", result.Outcome, OutcomeAuthFailure)
		}
		if result.Spooled {
			t.Errorf("a refused credential spooled the report")
		}
		if got := rep.spool.Len(); got != 0 {
			t.Errorf("the spool holds %d records after an auth refusal, want 0", got)
		}
	}
	if got := len(ts.recorded()); got != 2 {
		t.Errorf("the server saw %d requests, want 2 (one per report, never retried)", got)
	}
	out := logs.String()
	if !strings.Contains(out, "level=ERROR") {
		t.Errorf("the auth refusal was not logged at Error: %s", out)
	}
	if !strings.Contains(out, testHostID) {
		t.Errorf("the error line does not name the host id %q: %s", testHostID, out)
	}
	if !strings.Contains(out, "rotate it in the dashboard") {
		t.Errorf("the auth refusal was not logged with its remedy: %s", out)
	}
	if strings.Contains(out, testToken) {
		t.Errorf("the agent token reached the log: %s", out)
	}
}

func TestReportPartialRetriedOnce(t *testing.T) {
	// A 2xx that carries an error field is a partial acceptance: the report is
	// retried once immediately and spooled if the retry is partial too (AAP
	// §0.4.2). The retry is one attempt, never a loop.
	partialBody := `{"accepted":false,"duplicate":false,"error":{"code":"partial","message":"evaluation deferred"}}`

	t.Run("still partial on the retry, so the report is spooled", func(t *testing.T) {
		ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
			writeJSON(w, http.StatusAccepted, partialBody)
		})
		rep := newTestReporter(t, ts, "", nil)

		result, err := rep.Report(context.Background(), testSnapshot())
		if err != nil {
			t.Fatalf("Report: %v", err)
		}
		if result.Outcome != OutcomePartial {
			t.Errorf("outcome = %q, want %q", result.Outcome, OutcomePartial)
		}
		if result.Attempts != 2 {
			t.Errorf("attempts = %d, want 2 (one retry)", result.Attempts)
		}
		if !result.Spooled {
			t.Errorf("a report that is still partial after its retry was not spooled")
		}
		if got := len(ts.recorded()); got != 2 {
			t.Errorf("the server saw %d requests, want 2: the retry is once, not a loop", got)
		}
		if got := rep.spool.Len(); got != 1 {
			t.Errorf("the spool holds %d records, want 1", got)
		}
	})

	t.Run("accepted on the retry", func(t *testing.T) {
		ts := newTestServer(t, func(w http.ResponseWriter, call int, _ recordedRequest) {
			if call == 1 {
				writeJSON(w, http.StatusAccepted, `{"accepted":false,"duplicate":false,"error":"try again"}`)
				return
			}
			writeJSON(w, http.StatusAccepted, acceptedBody)
		})
		rep := newTestReporter(t, ts, "", nil)

		result, err := rep.Report(context.Background(), testSnapshot())
		if err != nil {
			t.Fatalf("Report: %v", err)
		}
		if result.Outcome != OutcomeAccepted {
			t.Errorf("outcome = %q, want %q", result.Outcome, OutcomeAccepted)
		}
		if result.Attempts != 2 {
			t.Errorf("attempts = %d, want 2", result.Attempts)
		}
		if result.Spooled {
			t.Errorf("a report accepted on its retry was spooled")
		}
		if got := len(ts.recorded()); got != 2 {
			t.Errorf("the server saw %d requests, want 2", got)
		}
		if got := rep.spool.Len(); got != 0 {
			t.Errorf("the spool holds %d records, want 0", got)
		}
	})
}

func TestPartialFailureRefusedOnTheRetryIsRejected(t *testing.T) {
	ts := newTestServer(t, func(w http.ResponseWriter, call int, _ recordedRequest) {
		if call == 1 {
			writeJSON(w, http.StatusAccepted, `{"accepted":false,"duplicate":false,"error":"try again"}`)
			return
		}
		writeEnvelope(w, http.StatusBadRequest, "validation_error", "the report does not validate")
	})
	rep := newTestReporter(t, ts, "", nil)

	result, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("Report: %v", err)
	}
	if result.Outcome != OutcomeRejected {
		t.Errorf("outcome = %q, want %q", result.Outcome, OutcomeRejected)
	}
	if result.Spooled {
		t.Errorf("a report refused on its retry was spooled")
	}
	if got := rep.spool.Len(); got != 0 {
		t.Errorf("the spool holds %d records, want 0", got)
	}
}

func TestReportServerErrorThenSuccessKeepsSequence(t *testing.T) {
	// The plan's headline case (AAP §0.10.1 item 3): a 5xx from a storage outage
	// spools the report, and the replay reaches the backend with the sequence
	// number the failed attempt carried, so ingest recognises it as the same
	// report and deduplicates it instead of scoring a breach twice.
	ts := newTestServer(t, func(w http.ResponseWriter, call int, _ recordedRequest) {
		if call == 1 {
			writeEnvelope(w, http.StatusInternalServerError, "storage_unavailable", "the time-series store is down")
			return
		}
		writeJSON(w, http.StatusAccepted, acceptedBody)
	})
	rep := newTestReporter(t, ts, "", nil)

	first, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("first Report: %v", err)
	}
	if first.Outcome != OutcomeServerError {
		t.Errorf("outcome = %q, want %q", first.Outcome, OutcomeServerError)
	}
	if first.StatusCode != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500", first.StatusCode)
	}
	if !first.Spooled {
		t.Errorf("a 5xx did not spool the report")
	}
	if got := rep.spool.Len(); got != 1 {
		t.Errorf("the spool holds %d records, want 1", got)
	}

	// The next cycle replays the spool.
	flushed, err := rep.Flush(context.Background())
	if err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if flushed != 1 {
		t.Errorf("Flush delivered %d records, want 1", flushed)
	}
	if got := rep.spool.Len(); got != 0 {
		t.Errorf("the spool holds %d records after the successful replay, want 0", got)
	}

	observed := ts.sequences()
	if len(observed) != 2 {
		t.Fatalf("the server saw %d requests, want 2 (the failed attempt and its replay)", len(observed))
	}
	t.Logf("the 5xx attempt carried sequence %d; the successful replay carried sequence %d", observed[0], observed[1])
	if observed[0] != observed[1] {
		t.Errorf("the replayed report carried sequence %d, want the original %d", observed[1], observed[0])
	}

	// The replay is the payload that failed, not a re-stamped one.
	recs := ts.recorded()
	if !bytes.Equal(recs[0].body, recs[1].body) {
		t.Errorf("the spooled report was re-stamped before its replay:\n first: %s\n retry: %s", recs[0].body, recs[1].body)
	}
	if got := decodeReport[int64](t, recs[1], "sequence"); got != observed[0] {
		t.Errorf("the replayed payload carries sequence %d, want %d", got, observed[0])
	}
	firstCollected := decodeReport[string](t, recs[0], "collected_at")
	replayedCollected := decodeReport[string](t, recs[1], "collected_at")
	if firstCollected != replayedCollected {
		t.Errorf("the replayed payload carries collected_at %q, want the original %q", replayedCollected, firstCollected)
	}
}

func TestReportUnreachableSpools(t *testing.T) {
	// A refused connection, a request that times out and a cancelled context are
	// the same outcome from the report's point of view: no response arrived, so
	// the payload is spooled with the sequence it was stamped with (AAP §0.4.2).
	t.Run("connection refused", func(t *testing.T) {
		ts := newTestServer(t, acceptAll)
		backendURL := ts.srv.URL
		ts.srv.Close()

		cfg := &config.Config{BackendURL: backendURL, HostID: testHostID, StateDir: t.TempDir()}
		rep, err := New(cfg, Options{
			Token:        testToken,
			AgentVersion: testAgentVersion,
			Logger:       discardLogger(),
			Now:          testNow,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = rep.Close() })

		result, err := rep.Report(context.Background(), testSnapshot())
		if err != nil {
			t.Fatalf("an unreachable backend returned an error: %v", err)
		}
		if result.Outcome != OutcomeUnreachable {
			t.Errorf("outcome = %q, want %q", result.Outcome, OutcomeUnreachable)
		}
		if result.StatusCode != 0 {
			t.Errorf("status = %d, want 0 when no response arrived", result.StatusCode)
		}
		if !result.Spooled {
			t.Errorf("an unreachable backend did not spool the report")
		}
		if result.Attempts != 1 {
			t.Errorf("attempts = %d, want 1", result.Attempts)
		}
		if result.Latency <= 0 {
			t.Errorf("latency = %v, want a positive duration", result.Latency)
		}
		if got := rep.spool.Len(); got != 1 {
			t.Errorf("the spool holds %d records, want 1", got)
		}

		// What the spool holds is the stamped payload that would have been sent.
		records, perr := rep.spool.Peek(1)
		if perr != nil {
			t.Fatalf("peek the spool: %v", perr)
		}
		if len(records) != 1 {
			t.Fatalf("the spool peeked %d records, want 1", len(records))
		}
		var spooled struct {
			SchemaVersion int    `json:"schema_version"`
			HostID        string `json:"host_id"`
			Sequence      int64  `json:"sequence"`
		}
		if jerr := json.Unmarshal(records[0], &spooled); jerr != nil {
			t.Fatalf("decode the spooled payload: %v", jerr)
		}
		if spooled.SchemaVersion != reportSchemaVersion {
			t.Errorf("the spooled payload carries schema_version %d, want %d", spooled.SchemaVersion, reportSchemaVersion)
		}
		if spooled.HostID != testHostID {
			t.Errorf("the spooled payload carries host_id %q, want %q", spooled.HostID, testHostID)
		}
		if spooled.Sequence != 1 {
			t.Errorf("the spooled payload carries sequence %d, want 1", spooled.Sequence)
		}
	})

	t.Run("request timeout", func(t *testing.T) {
		// The reporter's own budget is ten seconds; a client with a shorter
		// timeout proves the same classification without waiting it out.
		ts := newTestServer(t, slowAccept)
		rep := newTestReporter(t, ts, "", func(_ *config.Config, opts *Options) {
			opts.HTTPClient = &http.Client{Timeout: 50 * time.Millisecond}
		})

		result, err := rep.Report(context.Background(), testSnapshot())
		if err != nil {
			t.Fatalf("a timed-out report returned an error: %v", err)
		}
		if result.Outcome != OutcomeUnreachable {
			t.Errorf("outcome = %q, want %q", result.Outcome, OutcomeUnreachable)
		}
		if result.StatusCode != 0 {
			t.Errorf("status = %d, want 0", result.StatusCode)
		}
		if !result.Spooled {
			t.Errorf("a timed-out report was discarded rather than spooled")
		}
		if got := rep.spool.Len(); got != 1 {
			t.Errorf("the spool holds %d records, want 1", got)
		}
	})

	t.Run("cancelled context", func(t *testing.T) {
		ts := newTestServer(t, slowAccept)
		rep := newTestReporter(t, ts, "", nil)

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()

		result, err := rep.Report(ctx, testSnapshot())
		if err != nil {
			t.Fatalf("a cancelled report returned an error: %v", err)
		}
		if result.Outcome != OutcomeUnreachable {
			t.Errorf("outcome = %q, want %q", result.Outcome, OutcomeUnreachable)
		}
		if result.StatusCode != 0 {
			t.Errorf("status = %d, want 0", result.StatusCode)
		}
		if !result.Spooled {
			t.Errorf("a cancelled report was discarded rather than spooled")
		}
		if got := rep.spool.Len(); got != 1 {
			t.Errorf("the spool holds %d records, want 1", got)
		}
	})
}

// slowAccept is the one deliberately slow handler in this file: it answers well
// after the client has given up, which is what proves the timeout path without
// waiting out the reporter's ten-second budget.
func slowAccept(w http.ResponseWriter, _ int, _ recordedRequest) {
	time.Sleep(200 * time.Millisecond)
	writeJSON(w, http.StatusAccepted, acceptedBody)
}

func TestUnreadableAcknowledgementIsTreatedAsAccepted(t *testing.T) {
	for _, body := range []string{"not json at all", "", "null", "{}"} {
		t.Run("body="+body, func(t *testing.T) {
			logs := &syncBuffer{}
			ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
				writeJSON(w, http.StatusAccepted, body)
			})
			rep := newTestReporter(t, ts, "", withLogger(logs))

			result, err := rep.Report(context.Background(), testSnapshot())
			if err != nil {
				t.Fatalf("Report: %v", err)
			}
			if result.Outcome != OutcomeAccepted {
				t.Errorf("outcome = %q, want %q", result.Outcome, OutcomeAccepted)
			}
			if result.Spooled {
				t.Errorf("a 2xx whose body could not be read spooled the report")
			}
			if !strings.Contains(logs.String(), "could not be decoded") {
				t.Errorf("the unreadable acknowledgement was not logged at Warn: %s", logs.String())
			}
		})
	}
}

func TestReportClockOffsetSmoothing(t *testing.T) {
	// Each Date header the control plane answers with is a different distance
	// from the host clock the test froze. The first sample sets the offset
	// exactly; every later one moves it a fraction of the way toward the new
	// measurement (AAP §0.4.2, "Clock handling").
	skew := []time.Duration{2 * time.Second, 6 * time.Second, -7 * time.Second}
	ts := newTestServer(t, func(w http.ResponseWriter, call int, _ recordedRequest) {
		if call <= len(skew) {
			w.Header().Set("Date", testNow().Add(skew[call-1]).Format(http.TimeFormat))
		}
		writeJSON(w, http.StatusAccepted, acceptedBody)
	})
	rep := newTestReporter(t, ts, "", nil)

	first, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("first Report: %v", err)
	}
	if first.ClockOffsetMS != 2000 {
		t.Errorf("first offset = %d ms, want the exact sample 2000", first.ClockOffsetMS)
	}

	// 2000 + clockOffsetAlpha*(6000-2000) = 3000.
	wantSecond := int64(2000) + int64(clockOffsetAlpha*float64(6000-2000))
	second, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("second Report: %v", err)
	}
	if second.ClockOffsetMS != wantSecond {
		t.Errorf("second offset = %d ms, want %d (2000 plus %v of the 4000 ms change)",
			second.ClockOffsetMS, wantSecond, clockOffsetAlpha)
	}

	wantThird := wantSecond + int64(clockOffsetAlpha*float64(-7000-wantSecond))
	third, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("third Report: %v", err)
	}
	if third.ClockOffsetMS != wantThird {
		t.Errorf("third offset = %d ms, want %d", third.ClockOffsetMS, wantThird)
	}

	// The offset a call reports is the one the next payload carries.
	last := ts.recorded()[2]
	if got := decodeReport[int64](t, last, "clock_offset_ms"); got != wantSecond {
		t.Errorf("the third payload carried clock_offset_ms = %d, want %d", got, wantSecond)
	}
}

func TestClockOffsetIgnoresRefusalsAndUnreadableDates(t *testing.T) {
	ts := newTestServer(t, func(w http.ResponseWriter, call int, _ recordedRequest) {
		switch call {
		case 1:
			// A refusal's Date header is not a clock sample.
			w.Header().Set("Date", testNow().Add(5*time.Second).Format(http.TimeFormat))
			writeEnvelope(w, http.StatusInternalServerError, "storage_unavailable", "the store is down")
		case 2:
			w.Header().Set("Date", testNow().Add(9*time.Second).Format(http.TimeFormat))
			writeJSON(w, http.StatusAccepted, acceptedBody)
		case 3:
			w.Header().Set("Date", "not-a-date")
			writeJSON(w, http.StatusAccepted, acceptedBody)
		default:
			// A response with no Date header at all. net/http adds one to every
			// response unless the handler suppresses it by setting the key to
			// nil, which is what a proxy that strips the header looks like here.
			w.Header()["Date"] = nil
			writeJSON(w, http.StatusAccepted, acceptedBody)
		}
	})
	rep := newTestReporter(t, ts, "", nil)

	first, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("first Report: %v", err)
	}
	if first.ClockOffsetMS != 0 {
		t.Errorf("offset = %d ms after a 500, want it untouched at 0", first.ClockOffsetMS)
	}

	second, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("second Report: %v", err)
	}
	if second.ClockOffsetMS != 9000 {
		t.Errorf("offset = %d ms, want the exact first sample 9000", second.ClockOffsetMS)
	}

	third, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("third Report: %v", err)
	}
	if third.ClockOffsetMS != 9000 {
		t.Errorf("offset = %d ms after an unreadable Date, want it untouched at 9000", third.ClockOffsetMS)
	}

	fourth, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("fourth Report: %v", err)
	}
	if fourth.ClockOffsetMS != 9000 {
		t.Errorf("offset = %d ms after a response with no Date header, want it untouched at 9000", fourth.ClockOffsetMS)
	}
}

func TestParseBackendDateRejectsWhatItCannotRead(t *testing.T) {
	if _, ok := parseBackendDate(""); ok {
		t.Errorf("an empty Date header produced a sample")
	}
	if _, ok := parseBackendDate("not-a-date"); ok {
		t.Errorf("an unparsable Date header produced a sample")
	}
	want := testNow().Add(3 * time.Second)
	got, ok := parseBackendDate(want.Format(http.TimeFormat))
	if !ok {
		t.Fatalf("a well-formed Date header produced no sample")
	}
	if !got.Equal(want) {
		t.Errorf("parsed Date = %v, want %v", got, want)
	}
}

func TestClampOffsetBoundsTheStoredValue(t *testing.T) {
	if got := clampOffset(clockOffsetLimitMS + 1); got != clockOffsetLimitMS {
		t.Errorf("clampOffset above the ceiling = %d, want %d", got, clockOffsetLimitMS)
	}
	if got := clampOffset(-clockOffsetLimitMS - 1); got != -clockOffsetLimitMS {
		t.Errorf("clampOffset below the floor = %d, want %d", got, -clockOffsetLimitMS)
	}
	if got := clampOffset(1234); got != 1234 {
		t.Errorf("clampOffset of an in-range value = %d, want 1234", got)
	}
}

func TestReportSpoolDroppedOnce(t *testing.T) {
	// Measure one stamped payload, so the spool cap below holds exactly one
	// record: every further report pushes the record before it out and adds to
	// the pending drop count, which travels on the next accepted report and is
	// cleared by it (AAP §0.4.2). The 32 bytes of headroom let a payload that
	// already carries spool_dropped still fit in the one-record spool.
	//
	// Every report built while the flush is failing is queued behind the backlog
	// rather than sent, so the pending count rides none of those records and
	// stays pending until a report is actually sent and accepted.
	measure := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		writeEnvelope(w, http.StatusInternalServerError, "storage_unavailable", "the store is down")
	})
	measured := newTestReporter(t, measure, "", nil)
	if _, err := measured.Report(context.Background(), testSnapshot()); err != nil {
		t.Fatalf("measuring Report: %v", err)
	}
	recordBytes := int64(len(measure.recorded()[0].body)) + 1 // payload plus its terminator

	var mu sync.Mutex
	accepting := false
	ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		mu.Lock()
		up := accepting
		mu.Unlock()
		if !up {
			writeEnvelope(w, http.StatusInternalServerError, "storage_unavailable", "the store is down")
			return
		}
		writeJSON(w, http.StatusAccepted, acceptedBody)
	})
	rep := newTestReporter(t, ts, "", func(cfg *config.Config, _ *Options) {
		cfg.SpoolMaxBytes = recordBytes + 32
	})

	for i := 0; i < 2; i++ {
		result, err := rep.Report(context.Background(), testSnapshot())
		if err != nil {
			t.Fatalf("Report %d: %v", i+1, err)
		}
		if !result.Spooled {
			t.Fatalf("Report %d was not spooled while the backend was down", i+1)
		}
	}
	if got := rep.spool.PendingDropped(); got != 1 {
		t.Fatalf("pending dropped = %d, want 1: the second append should have dropped the first", got)
	}
	if got := rep.spool.Len(); got != 1 {
		t.Fatalf("the spool holds %d records, want 1", got)
	}

	// A failed attempt does not clear the count, and a report queued behind the
	// backlog is not the report the control plane accepts next: it carries no
	// spool_dropped and the count stays pending for the report that is accepted.
	whileDown, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("Report during the outage: %v", err)
	}
	if !whileDown.Spooled {
		t.Errorf("the report built during the outage was not spooled")
	}
	if whileDown.Dropped != 0 {
		t.Errorf("the report queued behind the backlog carried %d drops, want 0: the pending count stays for the next accepted report", whileDown.Dropped)
	}
	if got := rep.spool.PendingDropped(); got != 2 {
		t.Errorf("pending dropped = %d after the failed attempt, want 2: a failure must not clear the count", got)
	}
	if got := rep.spool.Len(); got != 1 {
		t.Errorf("the spool holds %d records after the failed attempt, want 1", got)
	}
	queued, err := rep.spool.Peek(1)
	if err != nil {
		t.Fatalf("peek the spool: %v", err)
	}
	if got := payloadDropped(queued[0]); got != 0 {
		t.Errorf("the queued record carries spool_dropped = %d, want 0: it was never sent to the control plane", got)
	}

	mu.Lock()
	accepting = true
	mu.Unlock()

	accepted, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("Report after recovery: %v", err)
	}
	if accepted.Outcome != OutcomeAccepted {
		t.Fatalf("outcome = %q, want %q", accepted.Outcome, OutcomeAccepted)
	}
	// The replayed record was spooled before either drop happened, so it carries
	// no spool_dropped; the live report is the next report the control plane
	// accepts and it carries both drops at once (AAP §0.4.2: dropped counts are
	// reported on the next accepted report).
	if accepted.Dropped != 2 {
		t.Errorf("the accepted report carried %d drops, want the 2 still pending", accepted.Dropped)
	}
	recs := ts.recorded()
	if len(recs) < 2 {
		t.Fatalf("the server saw %d requests, want the flushed record and the live report", len(recs))
	}
	flushed := recs[len(recs)-2]
	live := recs[len(recs)-1]
	flushedSequence := decodeReport[int64](t, flushed, "sequence")
	liveSequence := decodeReport[int64](t, live, "sequence")
	if flushedSequence != 3 {
		t.Fatalf("the flushed record carried sequence %d, want 3", flushedSequence)
	}
	if liveSequence != 4 {
		t.Fatalf("the live report carried sequence %d, want 4", liveSequence)
	}
	if raw, ok := flushed.report["spool_dropped"]; ok {
		t.Errorf("the replayed record carried spool_dropped: %s, want none: it was queued before the drops", raw)
	}
	liveDropped := decodeReport[int64](t, live, "spool_dropped")
	t.Logf("server observed spool_dropped: flushed sequence %d carried none, live sequence %d carried %d for the 2 dropped reports",
		flushedSequence, liveSequence, liveDropped)
	if liveDropped != 2 {
		t.Errorf("the live report carried spool_dropped = %d, want 2 (every drop pending when it was built)", liveDropped)
	}
	if got := rep.spool.PendingDropped(); got != 0 {
		t.Errorf("pending dropped = %d after the accepted report, want 0", got)
	}

	quiet, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("Report after the acknowledgement: %v", err)
	}
	if quiet.Dropped != 0 {
		t.Errorf("the next report carried %d drops, want 0", quiet.Dropped)
	}
	recs = ts.recorded()
	after := recs[len(recs)-1]
	if _, ok := after.report["spool_dropped"]; ok {
		t.Errorf("the report after the acknowledgement still carries spool_dropped: %s", after.body)
	}
}

// TestSpoolDroppedReportedOnceAcrossQueuedRecords covers a backlog of more than
// one record. Every payload built while the flush is failing is queued behind
// that backlog rather than sent, so none of the queued records carries a
// spool_dropped count: the whole pending count travels once, on the next report
// the control plane accepts, instead of being split across records the flush
// reaches only after replaying everything ahead of them (AAP §0.4.2: dropped
// counts are reported on the next accepted report).
func TestSpoolDroppedReportedOnceAcrossQueuedRecords(t *testing.T) {
	measure := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		writeEnvelope(w, http.StatusInternalServerError, "storage_unavailable", "the store is down")
	})
	measured := newTestReporter(t, measure, "", nil)
	if _, err := measured.Report(context.Background(), testSnapshot()); err != nil {
		t.Fatalf("measuring Report: %v", err)
	}
	recordBytes := int64(len(measure.recorded()[0].body)) + 1 // payload plus its terminator
	if recordBytes <= 136 {
		t.Fatalf("the test payload is %d bytes, too small to size the spool cap", recordBytes)
	}

	var mu sync.Mutex
	accepting := false
	ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		mu.Lock()
		up := accepting
		mu.Unlock()
		if !up {
			writeEnvelope(w, http.StatusInternalServerError, "storage_unavailable", "the store is down")
			return
		}
		writeJSON(w, http.StatusAccepted, acceptedBody)
	})
	rep := newTestReporter(t, ts, "", func(cfg *config.Config, _ *Options) {
		// The cap holds three records whatever spool_dropped adds to their size,
		// and no fourth one: the backlog is several records at once.
		cfg.SpoolMaxBytes = 3*(recordBytes+40) + 16
	})

	const reports = 8
	for i := 0; i < reports; i++ {
		if _, err := rep.Report(context.Background(), testSnapshot()); err != nil {
			t.Fatalf("Report %d while the backend is down: %v", i+1, err)
		}
	}
	if got := rep.spool.Len(); got != 3 {
		t.Fatalf("the spool holds %d records, want the 3 the cap allows", got)
	}
	drops := rep.spool.PendingDropped()
	if drops != reports-3 {
		t.Fatalf("pending dropped = %d, want %d (one per record the cap pushed out)", drops, reports-3)
	}
	queued, err := rep.spool.Peek(3)
	if err != nil {
		t.Fatalf("peek the spool: %v", err)
	}
	for i, record := range queued {
		if got := payloadDropped(record); got != 0 {
			t.Errorf("queued record %d carries spool_dropped = %d, want 0: it was never sent to the control plane", i, got)
		}
	}

	mu.Lock()
	accepting = true
	mu.Unlock()
	before := len(ts.recorded())

	recovery, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("recovery Report: %v", err)
	}
	if recovery.Outcome != OutcomeAccepted {
		t.Fatalf("recovery outcome = %q, want %q", recovery.Outcome, OutcomeAccepted)
	}

	var reported int64
	carried := 0
	for _, rec := range ts.recorded()[before:] {
		raw, ok := rec.report["spool_dropped"]
		if !ok {
			continue
		}
		var n int64
		if err := json.Unmarshal(raw, &n); err != nil {
			t.Fatalf("decoding spool_dropped: %v", err)
		}
		reported += n
		carried++
	}
	t.Logf("server observed spool_dropped on %d accepted payloads, total %d for the %d dropped reports", carried, reported, drops)
	if carried != 1 {
		t.Fatalf("%d accepted payloads carried spool_dropped, want 1: the drops are reported once, on the next accepted report", carried)
	}
	if reported != drops {
		t.Errorf("the accepted payloads reported %d drops in total, want %d (the number actually dropped)", reported, drops)
	}
	if got := rep.spool.PendingDropped(); got != 0 {
		t.Errorf("pending dropped = %d after the recovery report, want 0", got)
	}

	quiet, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("Report after recovery: %v", err)
	}
	if quiet.Dropped != 0 {
		t.Errorf("the report after recovery carried %d drops, want 0", quiet.Dropped)
	}
	recs := ts.recorded()
	if _, ok := recs[len(recs)-1].report["spool_dropped"]; ok {
		t.Errorf("the report after recovery still carries spool_dropped: %s", recs[len(recs)-1].body)
	}
}

// TestFlushAcknowledgesOnlyTheDropsTheControlPlaneAccepted drives the degraded
// recovery path through the explicit Flush: a record sent while drops were
// pending carries spool_dropped, so the control plane is told about those drops
// the moment the record is accepted, and the pending count must shrink by
// exactly what the record carried or the next live report would report the same
// drops again (AAP §0.4.2). A record the control plane refuses was never
// accepted, so the drops it carried stay pending for the next accepted report.
func TestFlushAcknowledgesOnlyTheDropsTheControlPlaneAccepted(t *testing.T) {
	cases := []struct {
		name        string
		flushState  string
		wantFlushed int
		wantPending int64
	}{
		{name: "a record the flush gets accepted clears its drops", flushState: "up", wantFlushed: 1, wantPending: 0},
		{name: "a record the flush has refused keeps its drops pending", flushState: "reject", wantFlushed: 0, wantPending: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Measure one stamped payload, so the cap below holds one record.
			measure := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
				writeEnvelope(w, http.StatusInternalServerError, "storage_unavailable", "the store is down")
			})
			measured := newTestReporter(t, measure, "", nil)
			if _, err := measured.Report(context.Background(), testSnapshot()); err != nil {
				t.Fatalf("measuring Report: %v", err)
			}
			recordBytes := int64(len(measure.recorded()[0].body)) + 1 // payload plus its terminator

			var mu sync.Mutex
			state := "down"
			ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
				mu.Lock()
				current := state
				mu.Unlock()
				switch current {
				case "down":
					writeEnvelope(w, http.StatusInternalServerError, "storage_unavailable", "the store is down")
				case "reject":
					writeEnvelope(w, http.StatusUnprocessableEntity, "validation_error", "the record does not validate")
				default:
					writeJSON(w, http.StatusAccepted, acceptedBody)
				}
			})
			rep := newTestReporter(t, ts, "", func(cfg *config.Config, _ *Options) {
				cfg.SpoolMaxBytes = recordBytes + 32
			})

			// Three failing Reports leave one record queued and 2 drops pending.
			// Each of them stopped on the flush, so each live payload was queued
			// behind the backlog without being sent: the queued record carries no
			// drop count and the 2 drops stay pending.
			for i := 0; i < 3; i++ {
				if _, err := rep.Report(context.Background(), testSnapshot()); err != nil {
					t.Fatalf("Report %d during the outage: %v", i+1, err)
				}
			}
			if got := rep.spool.PendingDropped(); got != 2 {
				t.Fatalf("pending dropped = %d, want 2 from the two records the one-record spool pushed out", got)
			}
			records, err := rep.spool.Peek(1)
			if err != nil {
				t.Fatalf("peek the spool: %v", err)
			}
			if len(records) != 1 {
				t.Fatalf("the spool holds %d records, want 1", len(records))
			}
			if got := payloadDropped(records[0]); got != 0 {
				t.Fatalf("the queued record carries spool_dropped = %d, want 0: it was never sent to the control plane", got)
			}

			// A refused record empties the spool with the 2 drops still pending,
			// so the next report is built for transmission and carries them; a
			// failing send queues that record with the count it carried.
			mu.Lock()
			state = "reject"
			mu.Unlock()
			if _, err := rep.Flush(context.Background()); err != nil {
				t.Fatalf("Flush of the queued record: %v", err)
			}
			if got := rep.spool.PendingDropped(); got != 2 {
				t.Fatalf("pending dropped = %d after the refusal, want 2: a refusal reports nothing", got)
			}
			if got := rep.spool.Len(); got != 0 {
				t.Fatalf("the spool holds %d records after the refusal, want 0", got)
			}
			mu.Lock()
			state = "down"
			mu.Unlock()
			spooled, err := rep.Report(context.Background(), testSnapshot())
			if err != nil {
				t.Fatalf("Report building the record that carries the drops: %v", err)
			}
			if !spooled.Spooled {
				t.Fatalf("the report carrying the drops was not spooled while the backend was down")
			}
			records, err = rep.spool.Peek(1)
			if err != nil {
				t.Fatalf("peek the spool: %v", err)
			}
			if len(records) != 1 {
				t.Fatalf("the spool holds %d records, want 1", len(records))
			}
			if got := payloadDropped(records[0]); got != 2 {
				t.Fatalf("the spooled record carries spool_dropped = %d, want the 2 drops pending when it was built", got)
			}

			mu.Lock()
			state = tc.flushState
			mu.Unlock()

			before := len(ts.recorded())
			flushed, err := rep.Flush(context.Background())
			if err != nil {
				t.Fatalf("Flush: %v", err)
			}
			if flushed != tc.wantFlushed {
				t.Errorf("Flush delivered %d records, want %d", flushed, tc.wantFlushed)
			}
			if got := rep.spool.PendingDropped(); got != tc.wantPending {
				t.Errorf("pending dropped = %d after the flush, want %d", got, tc.wantPending)
			}
			if got := rep.spool.Len(); got != 0 {
				t.Errorf("the spool holds %d records after the flush, want 0", got)
			}
			afterFlush := ts.recorded()
			if len(afterFlush) != before+1 {
				t.Fatalf("the server saw %d requests for the flush, want 1", len(afterFlush)-before)
			}
			if got := decodeReport[int64](t, afterFlush[before], "spool_dropped"); got != 2 {
				t.Errorf("the flushed record carried spool_dropped = %d, want 2", got)
			}
			t.Logf("the flush facing %q accepted %d of the record carrying spool_dropped=2 and left pending dropped = %d",
				tc.flushState, tc.wantFlushed, rep.spool.PendingDropped())

			// The next live report carries only what the flush left pending, so
			// the payloads the control plane accepted add up to the 2 drops.
			mu.Lock()
			state = "up"
			mu.Unlock()
			live, err := rep.Report(context.Background(), testSnapshot())
			if err != nil {
				t.Fatalf("Report after the flush: %v", err)
			}
			if live.Outcome != OutcomeAccepted {
				t.Fatalf("outcome = %q, want %q", live.Outcome, OutcomeAccepted)
			}
			if live.Dropped != tc.wantPending {
				t.Errorf("the live report carried %d drops, want the %d the flush left pending", live.Dropped, tc.wantPending)
			}
			recs := ts.recorded()[before:]
			if tc.wantPending > 0 {
				if got := decodeReport[int64](t, recs[len(recs)-1], "spool_dropped"); got != tc.wantPending {
					t.Errorf("the live payload carried spool_dropped = %d, want %d", got, tc.wantPending)
				}
			} else if raw, ok := recs[len(recs)-1].report["spool_dropped"]; ok {
				t.Errorf("the live payload carried spool_dropped: %s, want none: the accepted record already reported them", raw)
			}
			var reported int64
			for i, rec := range recs {
				if i == 0 && tc.wantFlushed == 0 {
					// The refused record was never accepted, so it reported no
					// drops to the control plane.
					continue
				}
				if raw, ok := rec.report["spool_dropped"]; ok {
					var n int64
					if jerr := json.Unmarshal(raw, &n); jerr != nil {
						t.Fatalf("decoding spool_dropped: %v", jerr)
					}
					reported += n
				}
			}
			if reported != 2 {
				t.Errorf("the accepted payloads reported %d drops in total, want 2 (the number actually dropped)", reported)
			}
			if got := rep.spool.PendingDropped(); got != 0 {
				t.Errorf("pending dropped = %d after the live report was accepted, want 0", got)
			}
		})
	}
}

func TestAcceptedReportLogsAnUnrecordableDropCount(t *testing.T) {
	// The report was accepted, so the drops it carried are spoken for and the
	// count is acknowledged so it is not reported a second time. Recording that
	// acknowledgement replaces the drop counter through the filesystem seam; a
	// counter that cannot be replaced is a warning rather than a delivery failure,
	// because the report itself was ingested and the worst case is that the same
	// count travels once more after a restart (AAP §0.4.2, §0.14.1).
	stateDir := t.TempDir()
	spoolDir := filepath.Join(stateDir, spoolDirName)
	if err := os.MkdirAll(spoolDir, spoolDirMode); err != nil {
		t.Fatalf("create the spool directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(spoolDir, spoolDroppedFile), []byte("1"), spoolFileMode); err != nil {
		t.Fatalf("seed the pending drop count: %v", err)
	}

	logs := &syncBuffer{}
	ts := newTestServer(t, acceptAll)
	rep := newTestReporter(t, ts, stateDir, withLogger(logs))

	// The counter is replaced by renaming the temporary file over it, and a
	// healthy filesystem will not refuse that rename while the test runs as root,
	// so the seam refuses the drop counter's own destination and leaves the
	// sequence counter's replace alone.
	droppedPath := filepath.Join(spoolDir, spoolDroppedFile)
	patchSpoolFS(t, func(fs *spoolFilesystem) {
		rename := fs.rename
		fs.rename = func(oldpath, newpath string) error {
			if newpath == droppedPath {
				return errors.New("injected rename failure")
			}
			return rename(oldpath, newpath)
		}
	})

	result, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("Report returned an error although the control plane accepted the report: %v", err)
	}
	if result.Outcome != OutcomeAccepted {
		t.Errorf("outcome = %q, want %q: the report was accepted", result.Outcome, OutcomeAccepted)
	}
	if result.Dropped != 1 {
		t.Errorf("Result.Dropped = %d, want the 1 drop the accepted report carried", result.Dropped)
	}
	if got := len(ts.recorded()); got != 1 {
		t.Errorf("the server saw %d requests, want 1", got)
	}
	out := logs.String()
	if !strings.Contains(out, "spool drop count could not be recorded") {
		t.Errorf("the unrecordable drop count was not logged: %s", out)
	}
	if strings.Contains(out, testToken) {
		t.Errorf("the agent token reached the log: %s", out)
	}
}

func TestSpoolAppendFailureLogsRedactedAndBoundedText(t *testing.T) {
	// A spool that cannot take the report is the failure that leaves it neither
	// delivered nor durable, so it is logged at ERROR. The error text comes from
	// the filesystem, outside this package, and reaches the log the way every
	// other external text does: bounded by capText and scrubbed by redact, so a
	// filesystem message or path that carries the agent token is truncated and
	// redacted before it is written (AAP §0.14.1).
	failure := errors.New("injected spool open failure for " + testToken + ": " + strings.Repeat("x", 400))

	assertLoggedError := func(t *testing.T, logs *syncBuffer, wantMessage string) {
		t.Helper()
		out := logs.String()
		if !strings.Contains(out, wantMessage) {
			t.Fatalf("the spool append failure was not logged with %q: %s", wantMessage, out)
		}
		if strings.Contains(out, testToken) {
			t.Fatalf("the agent token reached a log line: %s", out)
		}
		if !strings.Contains(out, "[redacted]") {
			t.Errorf("the token in the spool error was not redacted: %s", out)
		}
		if strings.Contains(out, strings.Repeat("x", maxErrorCauseBytes+1)) {
			t.Errorf("the unbounded spool error text reached a log line: %s", out)
		}
		var (
			value string
			found bool
		)
		for _, line := range strings.Split(out, "\n") {
			if !strings.Contains(line, wantMessage) {
				continue
			}
			idx := strings.Index(line, `error="`)
			if idx < 0 {
				t.Fatalf("the log line carries no error attribute: %s", line)
			}
			value = strings.TrimSuffix(line[idx+len(`error="`):], `"`)
			found = true
		}
		if !found {
			t.Fatalf("no log line carried %q: %s", wantMessage, out)
		}
		if len(value) > maxErrorCauseBytes+len("...") {
			t.Errorf("the logged error attribute is %d bytes, want at most %d", len(value), maxErrorCauseBytes+len("..."))
		}
		if !strings.HasSuffix(value, "...") {
			t.Errorf("the logged error attribute was not marked as truncated: %q", value)
		}
	}

	cases := []struct {
		name        string
		wantMessage string
		// seed is the backlog the reporter holds when the failing append runs: an
		// empty spool is the live report failing on its own, and a queued backlog
		// whose flush fails with a spoolable outcome is the live report spooled
		// behind it.
		seed int
	}{
		{name: "live report", wantMessage: "report could not be delivered or spooled", seed: 0},
		{name: "live report behind a failing flush", wantMessage: "report could not be spooled behind the backlog", seed: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logs := &syncBuffer{}
			ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
				writeEnvelope(w, http.StatusInternalServerError, "storage_unavailable", "the store is down")
			})
			rep := newTestReporter(t, ts, "", withLogger(logs))

			for i := 0; i < tc.seed; i++ {
				if _, err := rep.Report(context.Background(), testSnapshot()); err != nil {
					t.Fatalf("seeding report %d: %v", i+1, err)
				}
			}

			// A healthy filesystem running as root will not refuse to open the
			// records file, so the spool's filesystem seam answers the append's
			// open with the failure whose text a log line must not carry raw. Only
			// the append's own open fails: the flush that runs ahead of the live
			// report still reads the records it is replaying.
			target := filepath.Join(rep.spool.dir, spoolRecordsFile)
			patchSpoolFS(t, func(fs *spoolFilesystem) {
				open := fs.openFile
				fs.openFile = func(name string, flag int, perm os.FileMode) (spoolFile, error) {
					if name == target && flag&os.O_APPEND != 0 {
						return nil, failure
					}
					return open(name, flag, perm)
				}
			})

			if _, err := rep.Report(context.Background(), testSnapshot()); err == nil {
				t.Fatal("Report succeeded although the report could neither be delivered nor spooled")
			}
			assertLoggedError(t, logs, tc.wantMessage)
		})
	}
}

func TestFlushOrderAndBound(t *testing.T) {
	var mu sync.Mutex
	accepting := false
	ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		mu.Lock()
		up := accepting
		mu.Unlock()
		if !up {
			writeEnvelope(w, http.StatusInternalServerError, "storage_unavailable", "the store is down")
			return
		}
		writeJSON(w, http.StatusAccepted, acceptedBody)
	})
	rep := newTestReporter(t, ts, "", func(_ *config.Config, opts *Options) {
		opts.MaxFlushPerCycle = 2
	})

	for i := 0; i < 5; i++ {
		if _, err := rep.Report(context.Background(), testSnapshot()); err != nil {
			t.Fatalf("Report %d: %v", i+1, err)
		}
	}
	if got := rep.spool.Len(); got != 5 {
		t.Fatalf("the spool holds %d records while the backend is down, want 5", got)
	}
	before := len(ts.recorded())

	mu.Lock()
	accepting = true
	mu.Unlock()

	flushed, err := rep.Flush(context.Background())
	if err != nil {
		t.Fatalf("first Flush: %v", err)
	}
	if flushed != 2 {
		t.Errorf("first Flush delivered %d records, want 2 (the cycle bound)", flushed)
	}
	if got := rep.spool.Len(); got != 3 {
		t.Errorf("the spool holds %d records after the first Flush, want 3", got)
	}
	// The two records that reached the backend are the two oldest, ascending.
	delivered := ts.sequences()[before:]
	if len(delivered) != 2 || delivered[0] != 1 || delivered[1] != 2 {
		t.Fatalf("the first Flush replayed %v, want the two smallest sequences [1 2]", delivered)
	}

	flushed, err = rep.Flush(context.Background())
	if err != nil {
		t.Fatalf("second Flush: %v", err)
	}
	if flushed != 2 {
		t.Errorf("second Flush delivered %d records, want 2", flushed)
	}
	if got := rep.spool.Len(); got != 1 {
		t.Errorf("the spool holds %d records after the second Flush, want 1", got)
	}

	flushed, err = rep.Flush(context.Background())
	if err != nil {
		t.Fatalf("third Flush: %v", err)
	}
	if flushed != 1 {
		t.Errorf("third Flush delivered %d records, want 1", flushed)
	}
	if got := rep.spool.Len(); got != 0 {
		t.Errorf("the spool holds %d records after the third Flush, want 0", got)
	}

	replayed := ts.sequences()[before:]
	if len(replayed) != 5 {
		t.Fatalf("the three Flushes replayed %d records, want 5", len(replayed))
	}
	for i, seq := range replayed {
		if seq != int64(i+1) {
			t.Fatalf("replayed sequences = %v, want [1 2 3 4 5] strictly ascending and complete", replayed)
		}
	}
}

func TestFlushStopsAtTheFirstFailureAndKeepsTheRest(t *testing.T) {
	var mu sync.Mutex
	state := "down"
	ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		mu.Lock()
		current := state
		if current == "half" {
			state = "down"
		}
		mu.Unlock()
		if current == "down" {
			writeEnvelope(w, http.StatusInternalServerError, "storage_unavailable", "the store is down")
			return
		}
		writeJSON(w, http.StatusAccepted, acceptedBody)
	})
	rep := newTestReporter(t, ts, "", nil)

	for i := 0; i < 3; i++ {
		if _, err := rep.Report(context.Background(), testSnapshot()); err != nil {
			t.Fatalf("Report %d: %v", i+1, err)
		}
	}
	if got := rep.spool.Len(); got != 3 {
		t.Fatalf("the spool holds %d records, want 3", got)
	}

	mu.Lock()
	state = "half"
	mu.Unlock()

	flushed, err := rep.Flush(context.Background())
	if err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if flushed != 1 {
		t.Errorf("Flush delivered %d records, want 1 before the failure", flushed)
	}
	if got := rep.spool.Len(); got != 2 {
		t.Errorf("the spool holds %d records, want the 2 it could not deliver", got)
	}

	mu.Lock()
	state = "up"
	mu.Unlock()

	flushed, err = rep.Flush(context.Background())
	if err != nil {
		t.Fatalf("second Flush: %v", err)
	}
	if flushed != 2 {
		t.Errorf("second Flush delivered %d records, want the 2 that were left", flushed)
	}
}

func TestFlushDropsAPermanentlyRejectedRecord(t *testing.T) {
	var mu sync.Mutex
	state := "down"
	ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		mu.Lock()
		current := state
		mu.Unlock()
		switch current {
		case "down":
			writeEnvelope(w, http.StatusInternalServerError, "storage_unavailable", "the store is down")
		case "reject":
			writeEnvelope(w, http.StatusUnprocessableEntity, "validation_error", "the record does not validate")
		default:
			writeJSON(w, http.StatusAccepted, acceptedBody)
		}
	})
	rep := newTestReporter(t, ts, "", nil)

	if _, err := rep.Report(context.Background(), testSnapshot()); err != nil {
		t.Fatalf("Report: %v", err)
	}
	if got := rep.spool.Len(); got != 1 {
		t.Fatalf("the spool holds %d records, want 1", got)
	}

	mu.Lock()
	state = "reject"
	mu.Unlock()

	flushed, err := rep.Flush(context.Background())
	if err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if flushed != 0 {
		t.Errorf("Flush reported %d delivered records, want 0", flushed)
	}
	if got := rep.spool.Len(); got != 0 {
		t.Errorf("the spool holds %d records, want the rejected record dropped so it is never retried", got)
	}

	mu.Lock()
	state = "up"
	mu.Unlock()
	result, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("Report after the drop: %v", err)
	}
	if result.Outcome != OutcomeAccepted {
		t.Errorf("outcome = %q, want %q", result.Outcome, OutcomeAccepted)
	}
}

func TestFlushAuthRefusalKeepsTheQueueAndDoesNotSpoolTheLiveReport(t *testing.T) {
	var mu sync.Mutex
	state := "down"
	ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		mu.Lock()
		current := state
		mu.Unlock()
		if current == "down" {
			writeEnvelope(w, http.StatusInternalServerError, "storage_unavailable", "the store is down")
			return
		}
		writeEnvelope(w, http.StatusUnauthorized, "unauthorized", "the agent token was revoked")
	})
	rep := newTestReporter(t, ts, "", nil)

	if _, err := rep.Report(context.Background(), testSnapshot()); err != nil {
		t.Fatalf("Report: %v", err)
	}
	before := len(ts.recorded())
	if got := rep.spool.Len(); got != 1 {
		t.Fatalf("the spool holds %d records, want 1", got)
	}

	mu.Lock()
	state = "revoked"
	mu.Unlock()

	result, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("Report: %v", err)
	}
	if result.Outcome != OutcomeAuthFailure {
		t.Errorf("outcome = %q, want %q", result.Outcome, OutcomeAuthFailure)
	}
	if result.Spooled {
		t.Errorf("the live report was spooled behind a refused credential")
	}
	if got := rep.spool.Len(); got != 1 {
		t.Errorf("the spool holds %d records, want the queued one kept and the live report not appended", got)
	}
	if got := len(ts.recorded()) - before; got != 1 {
		t.Errorf("the server saw %d requests after the refusal, want 1 (the flush; the live report is not attempted)", got)
	}
}

func TestFlushOnAnEmptySpoolDoesNothing(t *testing.T) {
	ts := newTestServer(t, acceptAll)
	rep := newTestReporter(t, ts, "", nil)

	flushed, err := rep.Flush(context.Background())
	if err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if flushed != 0 {
		t.Errorf("Flush of an empty spool reported %d", flushed)
	}
	if got := len(ts.recorded()); got != 0 {
		t.Errorf("the server saw %d requests for an empty spool, want 0", got)
	}
}

func TestReportErrorOnlyWhenUndeliverable(t *testing.T) {
	// Report returns an error only when the report could neither be delivered nor
	// spooled — the one case in which the agent has genuinely lost it (AAP
	// §0.14.1).
	t.Run("the spool cannot take the report", func(t *testing.T) {
		ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
			writeEnvelope(w, http.StatusInternalServerError, "storage_unavailable", "the store is down")
		})
		rep := newTestReporter(t, ts, "", func(cfg *config.Config, _ *Options) {
			// A spool smaller than one record cannot take a report at all.
			cfg.SpoolMaxBytes = 1
		})

		result, err := rep.Report(context.Background(), testSnapshot())
		if err == nil {
			t.Fatal("Report succeeded although the report could be neither delivered nor spooled")
		}
		if !strings.Contains(err.Error(), "spool report sequence 1") {
			t.Errorf("error = %q, want it to name the sequence it could not spool", err.Error())
		}
		if result.Spooled {
			t.Errorf("Result.Spooled = true although nothing was spooled")
		}
		if result != (Result{}) {
			t.Errorf("a failed Report returned a Result: %+v", result)
		}
		if got := rep.spool.Len(); got != 0 {
			t.Errorf("the spool holds %d records, want 0", got)
		}
	})

	t.Run("the sequence cannot be persisted", func(t *testing.T) {
		ts := newTestServer(t, acceptAll)
		rep := newTestReporter(t, ts, "", nil)

		// Renaming the temporary file onto a directory fails, which is the state
		// a report must not be sent from: reusing a sequence would read as a
		// duplicate. The path is obstructed rather than made read-only with
		// chmod, because the agent runs as an unprivileged user on a host while
		// this test runs as root, where a 0500 directory is still writable.
		blocker := filepath.Join(rep.stateDir, sequenceFileName)
		if err := os.Mkdir(blocker, 0o700); err != nil {
			t.Fatalf("create the blocker: %v", err)
		}

		result, err := rep.Report(context.Background(), testSnapshot())
		if err == nil {
			t.Fatal("Report succeeded although its sequence could not be persisted")
		}
		if !strings.Contains(err.Error(), "sequence") {
			t.Errorf("error = %q, want it to name the sequence it could not persist", err.Error())
		}
		if result.Spooled {
			t.Errorf("Result.Spooled = true although the report was never spooled")
		}
		if result != (Result{}) {
			t.Errorf("a failed Report returned a Result: %+v", result)
		}
		if got := len(ts.recorded()); got != 0 {
			t.Errorf("the server saw %d requests, want 0: the report must not be sent without its sequence", got)
		}
		if got := rep.spool.Len(); got != 0 {
			t.Errorf("the spool holds %d records, want 0: the report must not be spooled without its sequence", got)
		}
	})

	t.Run("the sequence temporary file cannot be removed after a failed replace", func(t *testing.T) {
		ts := newTestServer(t, acceptAll)
		rep := newTestReporter(t, ts, "", nil)

		// A directory where the live sequence file belongs makes the replace fail.
		// The cleanup of the temporary file is then a second failure, and a
		// healthy filesystem will not produce it for a test running as root, so
		// the spool's filesystem seam refuses that one removal and leaves every
		// other path to the real os.Remove.
		if err := os.Mkdir(filepath.Join(rep.stateDir, sequenceFileName), 0o700); err != nil {
			t.Fatalf("create the blocker: %v", err)
		}
		removeErr := errors.New("device or resource busy")
		temp := filepath.Join(rep.stateDir, sequenceTempName)
		// The real rename failure is captured through the seam so the test can
		// assert it stays reachable beside the cleanup failure rather than
		// restating the error the OS is expected to return.
		var renameErr error
		patchSpoolFS(t, func(fs *spoolFilesystem) {
			rename := fs.rename
			fs.rename = func(oldpath, newpath string) error {
				renameErr = rename(oldpath, newpath)
				return renameErr
			}
			remove := fs.remove
			fs.remove = func(name string) error {
				if name == temp {
					return removeErr
				}
				return remove(name)
			}
		})

		result, err := rep.Report(context.Background(), testSnapshot())
		if err == nil {
			t.Fatal("Report succeeded although its sequence could neither be persisted nor cleaned up")
		}
		// The cleanup failure is reported beside the replace failure rather than
		// swallowed: a leftover temporary file beside a sequence that could not be
		// replaced is the state an operator has to be told about (AAP §0.14.1).
		if msg := err.Error(); !strings.Contains(msg, "the temporary file could not be removed") {
			t.Errorf("error = %q, want it to name the temporary file it could not remove", msg)
		}
		if msg := err.Error(); !strings.Contains(msg, removeErr.Error()) {
			t.Errorf("error = %q, want it to name the cleanup failure %q", msg, removeErr.Error())
		}
		// Both causes are wrapped, so errors.Is reaches the replace failure and
		// the cleanup failure alike (AAP §0.14.1).
		if renameErr == nil {
			t.Fatal("the replace succeeded although the blocker directory should have refused it")
		}
		if !errors.Is(err, renameErr) {
			t.Errorf("error = %v, want it to wrap the replace failure %v", err, renameErr)
		}
		if !errors.Is(err, removeErr) {
			t.Errorf("error = %v, want it to wrap the cleanup failure %v", err, removeErr)
		}
		if result != (Result{}) {
			t.Errorf("a failed Report returned a Result: %+v", result)
		}
		if got := len(ts.recorded()); got != 0 {
			t.Errorf("the server saw %d requests, want 0: the report must not be sent without its sequence", got)
		}
		if got := rep.spool.Len(); got != 0 {
			t.Errorf("the spool holds %d records, want 0: the report must not be spooled without its sequence", got)
		}
	})

	// The converse contract, which is the one that keeps the agent running: every
	// network outcome a report can meet is a Result and a nil error, so the
	// report loop can log the network's state without mistaking it for a fatal
	// condition (AAP §0.14.1).
	t.Run("every network outcome returns no error", func(t *testing.T) {
		closed := newTestServer(t, acceptAll)
		unreachableURL := closed.srv.URL
		closed.srv.Close()

		cases := []struct {
			name    string
			backend string
			respond func(w http.ResponseWriter, _ int, _ recordedRequest)
		}{
			{name: "accepted", respond: acceptAll},
			{name: "duplicate", respond: func(w http.ResponseWriter, _ int, _ recordedRequest) {
				writeJSON(w, http.StatusAccepted, duplicateBody)
			}},
			{name: "partial", respond: func(w http.ResponseWriter, _ int, _ recordedRequest) {
				writeJSON(w, http.StatusAccepted, `{"accepted":false,"error":"evaluation deferred"}`)
			}},
			{name: "server error", respond: func(w http.ResponseWriter, _ int, _ recordedRequest) {
				writeEnvelope(w, http.StatusInternalServerError, "storage_unavailable", "the store is down")
			}},
			{name: "rejected", respond: func(w http.ResponseWriter, _ int, _ recordedRequest) {
				writeEnvelope(w, http.StatusBadRequest, "invalid_report", "the report does not validate")
			}},
			{name: "auth failure", respond: func(w http.ResponseWriter, _ int, _ recordedRequest) {
				writeEnvelope(w, http.StatusUnauthorized, "unauthorized", "unknown agent token")
			}},
			{name: "unreachable", backend: unreachableURL},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				backend := tc.backend
				if backend == "" {
					ts := newTestServer(t, tc.respond)
					backend = ts.srv.URL
				}
				cfg := &config.Config{BackendURL: backend, HostID: testHostID, StateDir: t.TempDir()}
				rep, err := New(cfg, Options{
					Token:        testToken,
					AgentVersion: testAgentVersion,
					Logger:       discardLogger(),
					Now:          testNow,
				})
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				t.Cleanup(func() { _ = rep.Close() })

				if _, err := rep.Report(context.Background(), testSnapshot()); err != nil {
					t.Errorf("Report returned an error for the %s outcome: %v", tc.name, err)
				}
			})
		}
	})
}

func TestAuthHeadersOnEveryRequest(t *testing.T) {
	// The credential and the host id travel on every request the reporter makes:
	// the live report, the retry of a partial acceptance and each record a flush
	// replays out of the spool. Nothing else may carry the token.
	ts := newTestServer(t, func(w http.ResponseWriter, call int, _ recordedRequest) {
		switch call {
		case 1:
			// The live report is spooled, so a flush has something to replay.
			writeEnvelope(w, http.StatusInternalServerError, "storage_unavailable", "the store is down")
		case 2:
			// The flush's first attempt is partial, so it is retried once.
			writeJSON(w, http.StatusAccepted, `{"accepted":false,"error":"evaluation deferred"}`)
		default:
			writeJSON(w, http.StatusAccepted, acceptedBody)
		}
	})
	rep := newTestReporter(t, ts, "", nil)

	if _, err := rep.Report(context.Background(), testSnapshot()); err != nil {
		t.Fatalf("live Report: %v", err)
	}
	if _, err := rep.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if _, err := rep.Report(context.Background(), testSnapshot()); err != nil {
		t.Fatalf("second Report: %v", err)
	}

	recs := ts.recorded()
	if len(recs) != 4 {
		t.Fatalf("the server saw %d requests, want 4 (the spooled report, its partial attempt, its retry and the second live report)", len(recs))
	}
	for i, rec := range recs {
		if rec.authorization != "Bearer "+testToken {
			t.Errorf("request %d carried Authorization %q, want the bearer token", i+1, rec.authorization)
		}
		if rec.hostHeader != testHostID {
			t.Errorf("request %d carried X-Fleetview-Host-Id %q, want %q", i+1, rec.hostHeader, testHostID)
		}
		if rec.contentType != "application/json" {
			t.Errorf("request %d carried Content-Type %q, want application/json", i+1, rec.contentType)
		}
		if rec.method != http.MethodPost || rec.path != "/api/v1/agent/reports" {
			t.Errorf("request %d was %s %s, want POST /api/v1/agent/reports", i+1, rec.method, rec.path)
		}
	}
	// The retry of a partial acceptance re-sends the same bytes, so the two
	// blobs on the wire are one report and the credential alone identifies it.
	if !bytes.Equal(recs[1].body, recs[2].body) {
		t.Errorf("the retried partial report was re-stamped:\n first: %s\n retry: %s", recs[1].body, recs[2].body)
	}
	if seqs := ts.sequences(); seqs[0] != 1 || seqs[1] != 1 || seqs[2] != 1 || seqs[3] != 2 {
		t.Errorf("sequences = %v, want [1 1 1 2]", seqs)
	}
}

func TestCloseIsIdempotentAndStopsFurtherUse(t *testing.T) {
	ts := newTestServer(t, acceptAll)
	rep := newTestReporter(t, ts, "", nil)

	if err := rep.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := rep.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := rep.Report(context.Background(), testSnapshot()); err == nil {
		t.Errorf("Report succeeded on a closed reporter")
	}
	if _, err := rep.Flush(context.Background()); err == nil {
		t.Errorf("Flush succeeded on a closed reporter")
	}
	if got := len(ts.recorded()); got != 0 {
		t.Errorf("a closed reporter sent %d requests, want 0", got)
	}
}

func TestNilContextIsRejected(t *testing.T) {
	ts := newTestServer(t, acceptAll)
	rep := newTestReporter(t, ts, "", nil)

	if _, err := rep.Report(nil, testSnapshot()); err == nil { //nolint:staticcheck // the nil context is the case under test
		t.Errorf("Report accepted a nil context")
	}
	if _, err := rep.Flush(nil); err == nil { //nolint:staticcheck // the nil context is the case under test
		t.Errorf("Flush accepted a nil context")
	}
}

func TestConcurrentReportsNeverReuseASequence(t *testing.T) {
	ts := newTestServer(t, acceptAll)
	rep := newTestReporter(t, ts, "", nil)

	const callers = 24
	var wg sync.WaitGroup
	failures := make(chan error, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := rep.Report(context.Background(), testSnapshot()); err != nil {
				failures <- err
			}
		}()
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		t.Errorf("concurrent Report: %v", err)
	}

	seen := make(map[int64]int, callers)
	for _, seq := range ts.sequences() {
		seen[seq]++
	}
	if len(seen) != callers {
		t.Errorf("the %d concurrent reports produced %d distinct sequences: %v", callers, len(seen), seen)
	}
	for seq, count := range seen {
		if count != 1 {
			t.Errorf("sequence %d was used %d times", seq, count)
		}
		if seq < 1 || seq > callers {
			t.Errorf("sequence %d is outside 1..%d", seq, callers)
		}
	}
}

func TestTokenNeverReachesALogLineOrAnError(t *testing.T) {
	logs := &syncBuffer{}
	ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		// A control plane (or a proxy in front of it) that echoes the header it
		// was given must not be able to put the credential into the agent's log.
		writeEnvelope(w, http.StatusUnauthorized, "unauthorized", "rejected credential: Bearer "+testToken)
	})
	rep := newTestReporter(t, ts, "", withLogger(logs))

	result, err := rep.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("Report: %v", err)
	}
	if result.Outcome != OutcomeAuthFailure {
		t.Fatalf("outcome = %q, want %q", result.Outcome, OutcomeAuthFailure)
	}
	out := logs.String()
	if strings.Contains(out, testToken) {
		t.Fatalf("the agent token reached a log line: %s", out)
	}
	if !strings.Contains(out, "[redacted]") {
		t.Errorf("the echoed credential was not redacted: %s", out)
	}
}

func TestTruncatedResponseBodyClassifiesByStatus(t *testing.T) {
	// The status line arrives and the body stops halfway, so there is no
	// acknowledgement to read and the status family decides: a 2xx becomes
	// unreachable and is spooled, because spooling a report that may already have
	// been ingested costs one duplicate the control plane skips while accepting
	// one that was not leaves a gap in the host's charts; a 5xx is a server error
	// and takes the same spool path (AAP §0.4.2, §0.3.3); a 401 is a refused
	// credential and any other 4xx a permanent refusal, neither of which is
	// spooled or retried (AAP §0.14.1). No family is retried: only a partial
	// acceptance earns the one immediate retry, so a status the control plane
	// answered is one request.
	cases := []struct {
		name        string
		status      int
		want        Outcome
		wantSpooled bool
	}{
		{
			name:        "2xx with a broken body is unreachable and spooled",
			status:      http.StatusAccepted,
			want:        OutcomeUnreachable,
			wantSpooled: true,
		},
		{
			name:        "401 with a broken body is a credential refusal",
			status:      http.StatusUnauthorized,
			want:        OutcomeAuthFailure,
			wantSpooled: false,
		},
		{
			name:        "422 with a broken body is rejected",
			status:      http.StatusUnprocessableEntity,
			want:        OutcomeRejected,
			wantSpooled: false,
		},
		{
			name:        "500 with a broken body is a server error and spooled",
			status:      http.StatusInternalServerError,
			want:        OutcomeServerError,
			wantSpooled: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			requests := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				mu.Lock()
				requests++
				mu.Unlock()
				hijacker, ok := w.(http.Hijacker)
				if !ok {
					t.Errorf("the test server does not support hijacking")
					return
				}
				conn, buf, err := hijacker.Hijack()
				if err != nil {
					t.Errorf("hijack: %v", err)
					return
				}
				defer func() { _ = conn.Close() }()
				// The status and the declared length arrive; the body stops halfway.
				_, _ = buf.WriteString(fmt.Sprintf("HTTP/1.1 %d %s\r\nContent-Length: 64\r\nDate: %s\r\n\r\n{\"accepted\":",
					tc.status, http.StatusText(tc.status), testNow().Format(http.TimeFormat)))
				_ = buf.Flush()
			}))
			t.Cleanup(srv.Close)

			cfg := &config.Config{BackendURL: srv.URL, HostID: testHostID, StateDir: t.TempDir()}
			rep, err := New(cfg, Options{
				Token:        testToken,
				AgentVersion: testAgentVersion,
				Logger:       discardLogger(),
				Now:          testNow,
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			t.Cleanup(func() { _ = rep.Close() })

			result, err := rep.Report(context.Background(), testSnapshot())
			if err != nil {
				t.Fatalf("Report: %v", err)
			}
			if result.Outcome != tc.want {
				t.Errorf("outcome = %q, want %q: a truncated body carries no acknowledgement, so the status family decides",
					result.Outcome, tc.want)
			}
			if result.StatusCode != tc.status {
				t.Errorf("StatusCode = %d, want the %d the control plane answered", result.StatusCode, tc.status)
			}
			if result.Spooled != tc.wantSpooled {
				t.Errorf("Spooled = %t, want %t for a %d whose body broke", result.Spooled, tc.wantSpooled, tc.status)
			}
			wantLen := 0
			if tc.wantSpooled {
				wantLen = 1
			}
			if got := rep.spool.Len(); got != wantLen {
				t.Errorf("the spool holds %d records, want %d", got, wantLen)
			}
			mu.Lock()
			seen := requests
			mu.Unlock()
			if seen != 1 {
				t.Errorf("the server saw %d requests, want 1: only a partial acceptance is retried", seen)
			}
		})
	}
}

func TestPayloadDroppedReadsOnlyAValidCount(t *testing.T) {
	// A record's spool_dropped field is what the flush acknowledges on the control
	// plane's behalf, so only a count this package could have stamped is a count:
	// a field that is absent, zero, negative, unparsable or not a number reports
	// no drops, because telling the control plane about drops that never happened
	// and acknowledging drops that did are both wrong (AAP §0.4.2: dropped counts
	// are reported on the next accepted report).
	cases := []struct {
		name   string
		record string
		want   int64
	}{
		{name: "a stamped count is read", record: `{"spool_dropped":3}`, want: 3},
		{name: "a record without the field carries no drops", record: `{"sequence":4}`, want: 0},
		{name: "a zero count is no drops", record: `{"spool_dropped":0}`, want: 0},
		{name: "a negative count is not a count", record: `{"spool_dropped":-1}`, want: 0},
		{name: "a record that is not JSON carries no drops", record: `not-json`, want: 0},
		{name: "a truncated record carries no drops", record: `{"spool_dropped":`, want: 0},
		{name: "a count that is not a number is not a count", record: `{"spool_dropped":"3"}`, want: 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := payloadDropped([]byte(tc.record)); got != tc.want {
				t.Errorf("payloadDropped(%s) = %d, want %d", tc.record, got, tc.want)
			}
		})
	}
}

func TestParseRetryAfterReadsBothForms(t *testing.T) {
	// The HTTP-date form is measured against the instant the response arrived,
	// which the caller takes from the reporter's injected clock, so the header
	// and the expectation below are built from the same fixed instant: no pause
	// between the two can turn a correct answer into a failure, and a wrong one
	// is a defect rather than a flake (AAP §0.14.2). testNow is on a whole second
	// so the HTTP date's second precision costs nothing.
	now := testNow()
	if got := parseRetryAfter("45", now); got != 45*time.Second {
		t.Errorf("parseRetryAfter(45) = %v, want 45s", got)
	}
	when := now.Add(20 * time.Second).Format(http.TimeFormat)
	if got := parseRetryAfter(when, now); got != 20*time.Second {
		t.Errorf("parseRetryAfter(%q, %v) = %v, want exactly 20s", when, now, got)
	}
	past := now.Add(-time.Minute).Format(http.TimeFormat)
	if got := parseRetryAfter(past, now); got != 0 {
		t.Errorf("parseRetryAfter(%q, %v) = %v, want 0: a date that has passed leaves no wait", past, now, got)
	}
	for _, bad := range []string{"", "  ", "soon", "-3", "0"} {
		if got := parseRetryAfter(bad, now); got != 0 {
			t.Errorf("parseRetryAfter(%q, %v) = %v, want 0", bad, now, got)
		}
	}
}

func TestRetryAfterDateIsMeasuredAgainstTheInjectedClock(t *testing.T) {
	// The date form is measured against the instant post reads from the
	// reporter's clock when the response arrives, so the wait in the log is
	// reproducible from the injected clock alone (AAP §0.14.2). Measured against
	// the wall clock the answer below would be a different value or, as here,
	// none at all, because the fixture clock is not the runner's.
	logs := &syncBuffer{}
	when := testNow().Add(20 * time.Second).Format(http.TimeFormat)
	ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		w.Header().Set("Retry-After", when)
		writeEnvelope(w, http.StatusTooManyRequests, "rate_limited", "the ingest limit of 10 per minute is exhausted")
	})
	rep := newTestReporter(t, ts, "", withLogger(logs))

	if _, err := rep.Report(context.Background(), testSnapshot()); err != nil {
		t.Fatalf("Report: %v", err)
	}
	if out := logs.String(); !strings.Contains(out, "retry_after=20s") {
		t.Errorf("the Retry-After date was not measured against the injected clock: %s", out)
	}
}

func TestCapTextKeepsValidTextWithinItsBound(t *testing.T) {
	if got := capText("short", 40); got != "short" {
		t.Errorf("capText left a short string alone as %q", got)
	}
	long := strings.Repeat("é", 100) // two bytes per rune
	got := capText(long, 11)         // 11 bytes lands mid-rune
	if !strings.HasSuffix(got, "...") {
		t.Errorf("capText did not mark the truncation: %q", got)
	}
	if len(got) > 11+len("...") {
		t.Errorf("capText returned %d bytes, want at most 14", len(got))
	}
	if strings.ContainsRune(got, '\uFFFD') {
		t.Errorf("capText split a rune: %q", got)
	}
}

func TestSafeErrorRendersBoundedRedactedText(t *testing.T) {
	// SafeError is the rendering the agent's report loop logs for an error Report
	// returned, so it carries the same bound and the same redaction the
	// reporter's own ERROR records apply: a filesystem message naming a path
	// under the state directory reaches stderr neither at unbounded length nor
	// with the agent token in it (AAP §0.14.1).
	rep := &Reporter{token: testToken}
	recordsPath := "/var/lib/fleetview/" + testToken + "/spool/spool.ndjson"

	cases := []struct {
		name         string
		reporter     *Reporter
		err          error
		wantExact    string
		wantCut      bool
		wantRedacted bool
	}{
		{
			name:      "a nil error renders as the empty string",
			reporter:  rep,
			wantExact: "",
		},
		{
			name:      "a short error with nothing to redact is unchanged",
			reporter:  rep,
			err:       errors.New("reporter: report: the reporter is closed"),
			wantExact: "reporter: report: the reporter is closed",
		},
		{
			name:         "a state directory path carrying the token is redacted",
			reporter:     rep,
			err:          errors.New("reporter: spool append: open " + recordsPath + ": is a directory"),
			wantExact:    "reporter: spool append: open /var/lib/fleetview/[redacted]/spool/spool.ndjson: is a directory",
			wantRedacted: true,
		},
		{
			name:     "a long error is cut at the bound and marked",
			reporter: rep,
			err:      errors.New("reporter: spool report sequence 7: " + strings.Repeat("x", 400)),
			wantCut:  true,
		},
		{
			name:         "a long error carrying the token is cut and redacted",
			reporter:     rep,
			err:          errors.New("reporter: spool append: open " + recordsPath + ": " + strings.Repeat("x", 400)),
			wantCut:      true,
			wantRedacted: true,
		},
		{
			// The token starts at offset 185, so the 200-byte bound falls inside
			// it. Bounded before the redaction, the token would be cut to a
			// prefix that no longer matches redact, and a prefix of a credential
			// is still the credential's secret: the redaction runs first.
			name:         "a token straddling the bound is redacted rather than left as a prefix",
			reporter:     rep,
			err:          errors.New("reporter: spool append: open " + strings.Repeat("x", 156) + testToken + ": is a directory"),
			wantCut:      true,
			wantRedacted: true,
		},
		{
			name:     "a reporter assembled without New still bounds the text",
			reporter: nil,
			err:      errors.New("reporter: " + strings.Repeat("x", 400)),
			wantCut:  true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.reporter.SafeError(tc.err)
			if len(got) > maxErrorCauseBytes+len("...") {
				t.Errorf("SafeError returned %d bytes, want at most %d", len(got), maxErrorCauseBytes+len("..."))
			}
			if tc.wantCut {
				if !strings.HasSuffix(got, "...") {
					t.Errorf("SafeError did not mark the truncation: %q", got)
				}
				if !strings.HasPrefix(got, "reporter: ") {
					t.Errorf("SafeError did not keep the start of the error: %q", got)
				}
			} else if got != tc.wantExact {
				t.Errorf("SafeError = %q, want %q", got, tc.wantExact)
			}
			if strings.Contains(got, testToken) {
				t.Errorf("the agent token survived the rendering: %q", got)
			}
			// Every case reaches the cut with the whole token in the text, so no
			// part of it may appear: a bounded prefix of the token is still a
			// secret. The first eight characters are distinctive enough that no
			// other wording in these cases can collide with them.
			if strings.Contains(got, testToken[:8]) {
				t.Errorf("a prefix of the agent token survived the rendering: %q", got)
			}
			if tc.wantRedacted && !strings.Contains(got, "[redacted]") {
				t.Errorf("the token in the error was not marked as redacted: %q", got)
			}
		})
	}
}

// roundTripFunc adapts a function to http.RoundTripper, so a test can make a
// delivery attempt fail at the transport layer with an error text of its own
// choosing: a proxy's mangled response or a broken handshake carries wording no
// reachable test server produces on demand.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestReporterRedactsTheTokenStraddlingEveryLogBound checks the reporter's log
// records for the text it takes from outside the agent — the control plane's
// error code and message, and a transport error's cause — when the agent token
// sits across the bound each of them is cut to.
//
// The redaction runs before the bound, because a credential straddling the cut
// is truncated mid-value and a cut token is no longer a whole-token match: it
// would survive as a prefix of itself, and a prefix of a 32-byte token is still
// the credential's secret (AAP §0.14.1: agent logs are always safe to paste).
// Each case places the token so that its first bytes fall inside the bound and
// the rest outside it, so a rendering that bounded first would leave those bytes
// in the record and this test would see them.
func TestReporterRedactsTheTokenStraddlingEveryLogBound(t *testing.T) {
	t.Run("a rejection envelope past the code and message bounds", func(t *testing.T) {
		// Both values put the token's first bytes inside the bound: the code
		// starts it 54 bytes into the 64-byte code bound and the message 150
		// bytes into the 160-byte message bound.
		code := strings.Repeat("c", maxErrorCodeBytes-len("[redacted]")) + testToken
		message := strings.Repeat("m", maxErrorMessageBytes-len("[redacted]")) + testToken + strings.Repeat("t", 40)
		ts := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
			writeEnvelope(w, http.StatusBadRequest, code, message)
		})
		logs := &syncBuffer{}
		rep := newTestReporter(t, ts, "", withLogger(logs))

		if _, err := rep.Report(context.Background(), testSnapshot()); err != nil {
			t.Fatalf("Report: %v", err)
		}

		out := logs.String()
		if !strings.Contains(out, "the report was rejected and dropped") {
			t.Fatalf("the rejection was not logged: %s", out)
		}
		if got := strings.Count(out, "[redacted]"); got != 2 {
			t.Errorf("the record carries %d redaction marks, want one for the code and one for the message: %s", got, out)
		}
		if strings.Contains(out, testToken) {
			t.Errorf("the agent token survived into the log record: %s", out)
		}
		if strings.Contains(out, testToken[:8]) {
			t.Errorf("a prefix of the agent token survived into the log record: %s", out)
		}
	})

	t.Run("a transport error past the cause bound", func(t *testing.T) {
		ts := newTestServer(t, acceptAll)
		logs := &syncBuffer{}
		// http.Client puts `Post "<url>": ` in front of the transport's error, so
		// the padding is measured against that prefix: the token starts where the
		// replacement fits exactly inside the bound, which is the one placement
		// that both straddles the cut and leaves the marker whole.
		transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			prefix := len(fmt.Sprintf("Post %q: ", req.URL.String()))
			pad := maxErrorCauseBytes - len("[redacted]") - prefix
			if pad < 0 {
				t.Fatalf("the transport error's prefix is %d bytes, leaving no room before the %d-byte bound", prefix, maxErrorCauseBytes)
			}
			return nil, errors.New(strings.Repeat("x", pad) + testToken + strings.Repeat("y", 40))
		})
		rep := newTestReporter(t, ts, "", func(cfg *config.Config, opts *Options) {
			withLogger(logs)(cfg, opts)
			opts.HTTPClient = &http.Client{Transport: transport}
		})

		if _, err := rep.Report(context.Background(), testSnapshot()); err != nil {
			t.Fatalf("Report: %v", err)
		}

		out := logs.String()
		if !strings.Contains(out, "the control plane could not be reached") {
			t.Fatalf("the unreachable outcome was not logged: %s", out)
		}
		if !strings.Contains(out, "[redacted]") {
			t.Errorf("the transport cause was logged without redacting the token: %s", out)
		}
		if strings.Contains(out, testToken) {
			t.Errorf("the agent token survived into the log record: %s", out)
		}
		if strings.Contains(out, testToken[:8]) {
			t.Errorf("a prefix of the agent token survived into the log record: %s", out)
		}
	})
}

// TestSafeErrorTextRendersBoundedRedactedText checks the exported rendering a
// caller outside this package reaches for when it logs an error: the token it
// passes is scrubbed before the bound, a caller without a token still gets the
// bound, and a nil error renders as the empty string.
func TestSafeErrorTextRendersBoundedRedactedText(t *testing.T) {
	cases := []struct {
		name         string
		token        string
		err          error
		wantCut      bool
		wantRedacted bool
		wantKept     string
	}{
		{
			name:  "a nil error renders as the empty string",
			token: testToken,
		},
		{
			name:         "a token straddling the bound is redacted rather than left as a prefix",
			token:        testToken,
			err:          errors.New(strings.Repeat("x", maxErrorCauseBytes-len("[redacted]")) + testToken + strings.Repeat("y", 40)),
			wantCut:      true,
			wantRedacted: true,
			wantKept:     "x[redacted]",
		},
		{
			// The agent's startup path logs an error before it holds the token,
			// so it passes "": nothing is scrubbed and the text is still bounded.
			name:     "a caller with no token yet still gets the bound",
			token:    "",
			err:      errors.New("tailer: ship batch: " + testToken + strings.Repeat("z", 400)),
			wantCut:  true,
			wantKept: "tailer: ship batch: ",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := SafeErrorText(tc.token, tc.err)
			if tc.err == nil {
				if got != "" {
					t.Errorf("SafeErrorText(nil) = %q, want the empty string", got)
				}
				return
			}
			if len(got) > maxErrorCauseBytes+len("...") {
				t.Errorf("SafeErrorText returned %d bytes, want at most %d", len(got), maxErrorCauseBytes+len("..."))
			}
			if tc.wantCut && !strings.HasSuffix(got, "...") {
				t.Errorf("SafeErrorText did not mark the truncation: %q", got)
			}
			if !strings.Contains(got, tc.wantKept) {
				t.Errorf("SafeErrorText = %q, want it to carry %q", got, tc.wantKept)
			}
			if tc.wantRedacted && strings.Contains(got, testToken[:8]) {
				t.Errorf("a prefix of the agent token survived the rendering: %q", got)
			}
			if !tc.wantRedacted && !strings.Contains(got, testToken) {
				t.Errorf("SafeErrorText redacted a token it was never given: %q", got)
			}
		})
	}
}

func TestReporterFallsBackToTheDefaultClockAndLogger(t *testing.T) {
	bare := &Reporter{}
	if bare.clock().IsZero() {
		t.Errorf("clock fell back to the zero time rather than the wall clock")
	}
	if bare.log() != slog.Default() {
		t.Errorf("log did not fall back to slog.Default()")
	}
	if got := bare.redact("nothing to redact"); got != "nothing to redact" {
		t.Errorf("redact changed a string with no token in it: %q", got)
	}
}

func TestSpooledRecordIsSentVerbatim(t *testing.T) {
	ts := newTestServer(t, func(w http.ResponseWriter, call int, _ recordedRequest) {
		if call == 1 {
			writeEnvelope(w, http.StatusInternalServerError, "storage_unavailable", "the store is down")
			return
		}
		writeJSON(w, http.StatusAccepted, acceptedBody)
	})
	rep := newTestReporter(t, ts, "", nil)

	if _, err := rep.Report(context.Background(), testSnapshot()); err != nil {
		t.Fatalf("Report: %v", err)
	}
	if _, err := rep.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	recs := ts.recorded()
	if len(recs) != 2 {
		t.Fatalf("the server saw %d requests, want 2", len(recs))
	}
	if !bytes.Equal(recs[0].body, recs[1].body) {
		t.Errorf("the spooled record was not sent byte for byte:\n first: %s\n replay: %s", recs[0].body, recs[1].body)
	}
}
