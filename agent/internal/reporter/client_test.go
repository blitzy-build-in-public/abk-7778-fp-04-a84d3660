package reporter

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fleetview/fleetview/agent/internal/collector"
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
// fields: the client must overwrite them on its own copy of the snapshot and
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

// newTestClient builds a Client against srv with the fixtures every test
// shares; tweak adjusts the options before NewClient validates them.
func newTestClient(t *testing.T, srv *testServer, stateDir string, tweak func(*ClientOptions)) *Client {
	t.Helper()
	opts := ClientOptions{
		BackendURL:   srv.srv.URL,
		HostID:       testHostID,
		Token:        testToken,
		AgentVersion: testAgentVersion,
		StateDir:     stateDir,
		HTTPClient:   srv.srv.Client(),
		Logger:       discardLogger(),
		Now:          testNow,
	}
	if tweak != nil {
		tweak(&opts)
	}
	client, err := NewClient(opts)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return client
}

func TestNewClientValidatesOptions(t *testing.T) {
	notADir := filepath.Join(t.TempDir(), "regular-file")
	if err := os.WriteFile(notADir, []byte("x"), 0o600); err != nil {
		t.Fatalf("writing the file fixture: %v", err)
	}
	cases := []struct {
		name    string
		tweak   func(*ClientOptions)
		wantErr string
	}{
		{"unparsable backend URL", func(o *ClientOptions) { o.BackendURL = "http://[::1" }, "backend URL"},
		{"backend URL without http scheme", func(o *ClientOptions) { o.BackendURL = "ftp://backend:8000" }, "http or https"},
		{"backend URL without host", func(o *ClientOptions) { o.BackendURL = "http://" }, "no host"},
		{"empty host id", func(o *ClientOptions) { o.HostID = "" }, "host id"},
		{"empty token", func(o *ClientOptions) { o.Token = "" }, "agent token"},
		{"token with a header separator", func(o *ClientOptions) { o.Token = "two words" }, "agent token"},
		{"empty state directory", func(o *ClientOptions) { o.StateDir = "   " }, "state directory"},
		{"state directory is a file", func(o *ClientOptions) { o.StateDir = notADir }, "state directory"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := ClientOptions{
				BackendURL: "http://127.0.0.1:1",
				HostID:     testHostID,
				Token:      testToken,
				StateDir:   t.TempDir(),
				Logger:     discardLogger(),
			}
			tc.tweak(&opts)
			client, err := NewClient(opts)
			if err == nil {
				t.Fatalf("NewClient accepted invalid options: %+v", opts)
			}
			if client != nil {
				t.Errorf("NewClient returned a client alongside the error")
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error = %q, want it to name %q", err, tc.wantErr)
			}
			if strings.Contains(err.Error(), testToken) {
				t.Errorf("error = %q, must not contain the agent token", err)
			}
		})
	}
}

func TestNewClientCreatesStateDirectory(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "fleetview", "state")
	srv := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		writeJSON(w, http.StatusAccepted, acceptedBody)
	})
	newTestClient(t, srv, stateDir, nil)
	info, err := os.Stat(stateDir)
	if err != nil {
		t.Fatalf("state directory was not created: %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("state directory %s is not a directory", stateDir)
	}
	if perm := info.Mode().Perm(); perm != stateDirMode {
		t.Errorf("state directory mode = %o, want %o", perm, stateDirMode)
	}
}

func TestNewClientAppliesDefaultOptions(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		writeJSON(w, http.StatusAccepted, acceptedBody)
	})
	client, err := NewClient(ClientOptions{
		// The trailing slash is trimmed, so the request still lands on the
		// ingest path rather than on a doubled separator.
		BackendURL: srv.srv.URL + "/",
		HostID:     testHostID,
		Token:      testToken,
		StateDir:   t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if client.client == nil {
		t.Fatalf("default HTTP client was not created")
	} else if client.client.Timeout != requestTimeout {
		t.Errorf("default HTTP client timeout = %v, want %v", client.client.Timeout, requestTimeout)
	}
	if client.logger != slog.Default() {
		t.Errorf("default logger is not slog.Default()")
	}
	if client.now == nil {
		t.Errorf("default clock was not filled in")
	}
	if client.maxDrain != defaultMaxDrain {
		t.Errorf("default MaxDrain = %d, want %d", client.maxDrain, defaultMaxDrain)
	}
	if client.spool == nil {
		t.Errorf("spool was not opened")
	}
	if want := srv.srv.URL + reportsPath; client.reportsURL != want {
		t.Errorf("reports URL = %q, want %q", client.reportsURL, want)
	}
	if _, err := client.Report(context.Background(), testSnapshot()); err != nil {
		t.Fatalf("Report: %v", err)
	}
	requests := srv.recorded()
	if len(requests) != 1 || requests[0].path != reportsPath {
		t.Errorf("requests = %+v, want one POST to %s", requests, reportsPath)
	}
}

func TestReportPostsStampedReport(t *testing.T) {
	for _, tc := range []struct {
		name      string
		ackBody   string
		duplicate bool
	}{
		{"accepted", acceptedBody, false},
		{"duplicate", duplicateBody, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
				writeJSON(w, http.StatusAccepted, tc.ackBody)
			})
			client := newTestClient(t, srv, t.TempDir(), nil)

			snap := withReporterJunk(testSnapshot())
			untouched := withReporterJunk(testSnapshot())

			result, err := client.Report(context.Background(), snap)
			if err != nil {
				t.Fatalf("Report: %v", err)
			}
			wantResult := Result{Accepted: true, Duplicate: tc.duplicate}
			if result != wantResult {
				t.Errorf("Result = %+v, want %+v", result, wantResult)
			}
			if !reflect.DeepEqual(snap, untouched) {
				t.Errorf("Report modified the caller's snapshot:\n got %+v\nwant %+v", snap, untouched)
			}

			requests := srv.recorded()
			if len(requests) != 1 {
				t.Fatalf("requests = %d, want 1", len(requests))
			}
			req := requests[0]
			if req.method != http.MethodPost {
				t.Errorf("method = %q, want %q", req.method, http.MethodPost)
			}
			if req.path != reportsPath {
				t.Errorf("path = %q, want %q", req.path, reportsPath)
			}
			if req.contentType != "application/json" {
				t.Errorf("Content-Type = %q, want application/json", req.contentType)
			}
			if req.authorization != "Bearer "+testToken {
				t.Errorf("Authorization = %q, want the bearer agent token", req.authorization)
			}
			if req.hostHeader != testHostID {
				t.Errorf("X-Fleetview-Host-Id = %q, want %q", req.hostHeader, testHostID)
			}

			if got := decodeReport[int](t, req, "schema_version"); got != 1 {
				t.Errorf("schema_version = %d, want 1", got)
			}
			if got := decodeReport[string](t, req, "host_id"); got != testHostID {
				t.Errorf("host_id = %q, want %q", got, testHostID)
			}
			if got := decodeReport[int64](t, req, "sequence"); got != 1 {
				t.Errorf("sequence = %d, want 1", got)
			}
			if got := decodeReport[int64](t, req, "clock_offset_ms"); got != 0 {
				t.Errorf("clock_offset_ms = %d, want 0 on the first report", got)
			}
			if got := decodeReport[string](t, req, "agent_version"); got != testAgentVersion {
				t.Errorf("agent_version = %q, want %q", got, testAgentVersion)
			}
			if _, present := req.report["spool_dropped"]; present {
				t.Errorf("spool_dropped was stamped with the caller's value: %s", req.body)
			}

			// The collector-owned half travels untouched, so the body is exactly
			// the clean fixture with the reporter-owned fields filled in.
			want := testSnapshot()
			want.SchemaVersion = 1
			want.HostID = testHostID
			want.Sequence = 1
			want.AgentVersion = testAgentVersion
			wantBody, merr := json.Marshal(want)
			if merr != nil {
				t.Fatalf("encoding the expected report: %v", merr)
			}
			if !bytes.Equal(req.body, wantBody) {
				t.Errorf("posted body =\n%s\nwant\n%s", req.body, wantBody)
			}
		})
	}
}

func TestSequenceAdvancesAndPersistsAcrossRestart(t *testing.T) {
	stateDir := t.TempDir()
	sequencePath := filepath.Join(stateDir, sequenceFileName)
	srv := newTestServer(t, func(w http.ResponseWriter, _ int, req recordedRequest) {
		// The sequence is persisted before the request for it is attempted, so
		// a crash mid-send can never reuse a number.
		sequence := decodeReport[int64](t, req, "sequence")
		data, err := os.ReadFile(sequencePath)
		if err != nil {
			t.Errorf("sequence file at the request for sequence %d: %v", sequence, err)
		} else {
			var stored sequenceRecord
			if err := json.Unmarshal(data, &stored); err != nil {
				t.Errorf("sequence file at the request for sequence %d: %v", sequence, err)
			} else if stored.NextSequence != sequence+1 {
				t.Errorf("at the request for sequence %d the sequence file held %d, want %d",
					sequence, stored.NextSequence, sequence+1)
			}
		}
		writeJSON(w, http.StatusAccepted, acceptedBody)
	})

	client := newTestClient(t, srv, stateDir, nil)
	for want := int64(1); want <= 2; want++ {
		if _, err := client.Report(context.Background(), testSnapshot()); err != nil {
			t.Fatalf("Report %d: %v", want, err)
		}
	}

	info, err := os.Stat(sequencePath)
	if err != nil {
		t.Fatalf("sequence file: %v", err)
	}
	if perm := info.Mode().Perm(); perm != stateFileMode {
		t.Errorf("sequence file mode = %o, want %o", perm, stateFileMode)
	}
	data, err := os.ReadFile(sequencePath)
	if err != nil {
		t.Fatalf("sequence file: %v", err)
	}
	var stored sequenceRecord
	if err := json.Unmarshal(data, &stored); err != nil {
		t.Fatalf("sequence file is not JSON: %v", err)
	}
	if stored.NextSequence != 3 {
		t.Errorf("stored next sequence = %d, want 3", stored.NextSequence)
	}

	restarted := newTestClient(t, srv, stateDir, nil)
	if _, err := restarted.Report(context.Background(), testSnapshot()); err != nil {
		t.Fatalf("Report after the restart: %v", err)
	}

	requests := srv.recorded()
	sequences := make([]int64, 0, len(requests))
	for _, req := range requests {
		sequences = append(sequences, decodeReport[int64](t, req, "sequence"))
	}
	if want := []int64{1, 2, 3}; !reflect.DeepEqual(sequences, want) {
		t.Errorf("sequences = %v, want %v", sequences, want)
	}
}

func TestCorruptSequenceFileIsRejected(t *testing.T) {
	for _, tc := range []struct {
		name    string
		content string
	}{
		{"not json", "not json"},
		{"empty file", ""},
		{"no sequence field", `{}`},
		{"zero sequence", `{"next_sequence":0}`},
		{"negative sequence", `{"next_sequence":-3}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stateDir := t.TempDir()
			path := filepath.Join(stateDir, sequenceFileName)
			if err := os.WriteFile(path, []byte(tc.content), 0o600); err != nil {
				t.Fatalf("writing the sequence file fixture: %v", err)
			}
			client, err := NewClient(ClientOptions{
				BackendURL: "http://127.0.0.1:1",
				HostID:     testHostID,
				Token:      testToken,
				StateDir:   stateDir,
				Logger:     discardLogger(),
			})
			if err == nil {
				t.Fatalf("NewClient silently reset a corrupt sequence file")
			}
			if client != nil {
				t.Errorf("NewClient returned a client alongside the error")
			}
			if !strings.Contains(err.Error(), path) {
				t.Errorf("error = %q, want it to name %q", err, path)
			}
		})
	}
}

func TestTransientStatusesSpoolTheReport(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   string
	}{
		{http.StatusTooManyRequests, "rate_limited"},
		{http.StatusInternalServerError, "internal_error"},
		{http.StatusBadGateway, "bad_gateway"},
		{http.StatusServiceUnavailable, "storage_unavailable"},
		{http.StatusGatewayTimeout, "gateway_timeout"},
	} {
		t.Run(strconv.Itoa(tc.status), func(t *testing.T) {
			srv := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
				writeEnvelope(w, tc.status, tc.code, "the control plane cannot take the report now")
			})
			client := newTestClient(t, srv, t.TempDir(), nil)
			result, err := client.Report(context.Background(), testSnapshot())
			if err != nil {
				t.Fatalf("Report(%d): %v", tc.status, err)
			}
			if result != (Result{Spooled: true}) {
				t.Errorf("Result = %+v, want Spooled", result)
			}
			if got := client.spool.Len(); got != 1 {
				t.Errorf("spooled records = %d, want 1", got)
			}
		})
	}
}

func TestUnreachableBackendSpoolsTheReport(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		writeJSON(w, http.StatusAccepted, acceptedBody)
	})
	client := newTestClient(t, srv, t.TempDir(), nil)
	srv.srv.Close()
	result, err := client.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("Report against an unreachable backend: %v", err)
	}
	if result != (Result{Spooled: true}) {
		t.Errorf("Result = %+v, want Spooled", result)
	}
	if got := client.spool.Len(); got != 1 {
		t.Errorf("spooled records = %d, want 1", got)
	}
}

func TestSpooledReportsReplayOldestFirstAfterAcceptance(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, call int, _ recordedRequest) {
		if call <= 2 {
			writeEnvelope(w, http.StatusServiceUnavailable, "storage_unavailable", "influxdb is unavailable")
			return
		}
		writeJSON(w, http.StatusAccepted, acceptedBody)
	})
	client := newTestClient(t, srv, t.TempDir(), nil)

	for i := 1; i <= 2; i++ {
		result, err := client.Report(context.Background(), testSnapshot())
		if err != nil {
			t.Fatalf("Report %d: %v", i, err)
		}
		if result != (Result{Spooled: true}) {
			t.Errorf("Report %d Result = %+v, want Spooled", i, result)
		}
	}
	if got := client.spool.Len(); got != 2 {
		t.Fatalf("spooled records = %d, want 2", got)
	}

	result, err := client.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("Report 3: %v", err)
	}
	if result != (Result{Accepted: true}) {
		t.Errorf("Report 3 Result = %+v, want Accepted", result)
	}
	if got := client.spool.Len(); got != 0 {
		t.Errorf("spooled records after the flush = %d, want 0", got)
	}

	requests := srv.recorded()
	if len(requests) != 5 {
		t.Fatalf("requests = %d, want 5 (two spooled, the live report, two replayed)", len(requests))
	}
	sequences := make([]int64, 0, len(requests))
	for _, req := range requests {
		sequences = append(sequences, decodeReport[int64](t, req, "sequence"))
	}
	if want := []int64{1, 2, 3, 1, 2}; !reflect.DeepEqual(sequences, want) {
		t.Errorf("request sequences = %v, want %v", sequences, want)
	}
	if !bytes.Equal(requests[3].body, requests[0].body) {
		t.Errorf("replayed report is not byte-identical to the spooled one:\n got %s\nwant %s",
			requests[3].body, requests[0].body)
	}
	if !bytes.Equal(requests[4].body, requests[1].body) {
		t.Errorf("second replayed report is not byte-identical to the spooled one:\n got %s\nwant %s",
			requests[4].body, requests[1].body)
	}
}

func TestMaxDrainBoundsTheReplay(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, call int, _ recordedRequest) {
		if call <= 2 {
			writeEnvelope(w, http.StatusServiceUnavailable, "storage_unavailable", "influxdb is unavailable")
			return
		}
		writeJSON(w, http.StatusAccepted, acceptedBody)
	})
	client := newTestClient(t, srv, t.TempDir(), func(o *ClientOptions) { o.MaxDrain = 1 })

	for i := 1; i <= 2; i++ {
		if _, err := client.Report(context.Background(), testSnapshot()); err != nil {
			t.Fatalf("Report %d: %v", i, err)
		}
	}
	if _, err := client.Report(context.Background(), testSnapshot()); err != nil {
		t.Fatalf("Report 3: %v", err)
	}
	if got := client.spool.Len(); got != 1 {
		t.Errorf("spooled records after one bounded flush = %d, want 1", got)
	}
	if got := len(srv.recorded()); got != 4 {
		t.Errorf("requests after one bounded flush = %d, want 4 (two spooled, live, one replay)", got)
	}

	if _, err := client.Report(context.Background(), testSnapshot()); err != nil {
		t.Fatalf("Report 4: %v", err)
	}
	if got := client.spool.Len(); got != 0 {
		t.Errorf("spooled records after the second flush = %d, want 0", got)
	}
	requests := srv.recorded()
	sequences := make([]int64, 0, len(requests))
	for _, req := range requests {
		sequences = append(sequences, decodeReport[int64](t, req, "sequence"))
	}
	if want := []int64{1, 2, 3, 1, 4, 2}; !reflect.DeepEqual(sequences, want) {
		t.Errorf("request sequences = %v, want %v", sequences, want)
	}
}

func TestSpoolReplayStopsAtTheFirstTransientFailure(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, call int, _ recordedRequest) {
		switch call {
		case 1, 2: // the two reports that fill the spool
			writeEnvelope(w, http.StatusServiceUnavailable, "storage_unavailable", "influxdb is unavailable")
		case 3: // the live report is accepted
			writeJSON(w, http.StatusAccepted, acceptedBody)
		case 4: // the oldest spooled report replays
			writeJSON(w, http.StatusAccepted, acceptedBody)
		default: // the next one meets the outage again
			writeEnvelope(w, http.StatusServiceUnavailable, "storage_unavailable", "influxdb is unavailable")
		}
	})
	client := newTestClient(t, srv, t.TempDir(), nil)
	for i := 1; i <= 2; i++ {
		if _, err := client.Report(context.Background(), testSnapshot()); err != nil {
			t.Fatalf("Report %d: %v", i, err)
		}
	}
	result, err := client.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("Report 3: %v", err)
	}
	if result != (Result{Accepted: true}) {
		t.Errorf("Report 3 Result = %+v, want Accepted", result)
	}
	if got := len(srv.recorded()); got != 5 {
		t.Errorf("requests = %d, want 5 (the flush stops at the failed replay)", got)
	}
	if got := client.spool.Len(); got != 1 {
		t.Errorf("spooled records = %d, want 1 (the report that failed stays queued)", got)
	}
}

func TestPermanentlyRejectedSpooledReportIsDropped(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, call int, req recordedRequest) {
		if call == 1 {
			writeEnvelope(w, http.StatusServiceUnavailable, "storage_unavailable", "influxdb is unavailable")
			return
		}
		if sequence := decodeReport[int64](t, req, "sequence"); sequence == 1 {
			writeEnvelope(w, http.StatusUnprocessableEntity, "validation_error", "sample rejected by the store")
			return
		}
		writeJSON(w, http.StatusAccepted, acceptedBody)
	})
	client := newTestClient(t, srv, t.TempDir(), nil)
	if _, err := client.Report(context.Background(), testSnapshot()); err != nil {
		t.Fatalf("Report 1: %v", err)
	}
	result, err := client.Report(context.Background(), testSnapshot())
	if err == nil {
		t.Fatalf("Report 2 returned no error although the spooled report was refused permanently")
	}
	if !result.Accepted {
		t.Errorf("Result = %+v, want Accepted for the live report", result)
	}
	for _, want := range []string{"422", "validation_error"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error = %q, want it to contain %q", err, want)
		}
	}
	if got := client.spool.Len(); got != 0 {
		t.Errorf("spooled records = %d, want 0: a permanently rejected report must not stay queued", got)
	}
}

func TestSpoolReplayAuthRefusalKeepsTheQueue(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, call int, _ recordedRequest) {
		switch call {
		case 1:
			writeEnvelope(w, http.StatusServiceUnavailable, "storage_unavailable", "influxdb is unavailable")
		case 2:
			writeJSON(w, http.StatusAccepted, acceptedBody)
		default:
			writeEnvelope(w, http.StatusUnauthorized, "unauthorized", "agent authentication failed")
		}
	})
	client := newTestClient(t, srv, t.TempDir(), nil)
	if _, err := client.Report(context.Background(), testSnapshot()); err != nil {
		t.Fatalf("Report 1: %v", err)
	}
	result, err := client.Report(context.Background(), testSnapshot())
	if err == nil {
		t.Fatalf("Report 2 returned no error although the replayed report was refused")
	}
	if !result.Accepted {
		t.Errorf("Result = %+v, want Accepted for the live report", result)
	}
	for _, want := range []string{"401", "unauthorized"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error = %q, want it to contain %q", err, want)
		}
	}
	if strings.Contains(err.Error(), testToken) {
		t.Errorf("error = %q, must not contain the agent token", err)
	}
	if got := client.spool.Len(); got != 1 {
		t.Errorf("spooled records = %d, want 1: an authentication refusal must not drop the queue", got)
	}
}

// measureSpooledRecord returns the exact number of bytes the spool stores for
// one report of snap, by letting a throwaway client spool it once against a
// server that answers 503 and reading the records file's size. It is how a test
// caps the spool at exactly one record without hard-coding the payload's size.
func measureSpooledRecord(t *testing.T, snap collector.Snapshot) int64 {
	t.Helper()
	srv := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		writeEnvelope(w, http.StatusServiceUnavailable, "storage_unavailable", "influxdb is unavailable")
	})
	stateDir := t.TempDir()
	client := newTestClient(t, srv, stateDir, nil)
	if _, err := client.Report(context.Background(), snap); err != nil {
		t.Fatalf("measuring a spooled report: %v", err)
	}
	info, err := os.Stat(filepath.Join(stateDir, spoolRecordsFile))
	if err != nil {
		t.Fatalf("statting the spool records file: %v", err)
	}
	return info.Size()
}

func TestSpoolCapDropIsReportedThenCleared(t *testing.T) {
	snap := testSnapshot()
	recordBytes := measureSpooledRecord(t, snap)

	srv := newTestServer(t, func(w http.ResponseWriter, call int, _ recordedRequest) {
		if call <= 2 {
			writeEnvelope(w, http.StatusServiceUnavailable, "storage_unavailable", "influxdb is unavailable")
			return
		}
		writeJSON(w, http.StatusAccepted, acceptedBody)
	})
	// A spool capped at exactly one record drops the oldest report when the
	// second one arrives.
	client := newTestClient(t, srv, t.TempDir(), func(o *ClientOptions) {
		o.SpoolMaxBytes = recordBytes
	})

	for i := 1; i <= 2; i++ {
		result, err := client.Report(context.Background(), snap)
		if err != nil {
			t.Fatalf("Report %d: %v", i, err)
		}
		if result != (Result{Spooled: true}) {
			t.Fatalf("Report %d Result = %+v, want Spooled", i, result)
		}
	}
	if got := client.spool.Len(); got != 1 {
		t.Fatalf("spooled records = %d, want 1: the second report should have dropped the first", got)
	}
	if got := client.spool.PendingDropped(); got != 1 {
		t.Fatalf("pending dropped = %d, want 1", got)
	}

	result, err := client.Report(context.Background(), snap)
	if err != nil {
		t.Fatalf("Report 3: %v", err)
	}
	if result != (Result{Accepted: true}) {
		t.Errorf("Report 3 Result = %+v, want Accepted", result)
	}
	requests := srv.recorded()
	if len(requests) != 4 {
		t.Fatalf("requests = %d, want 4 (two spooled, the live report, the surviving record)", len(requests))
	}
	if got := decodeReport[int64](t, requests[2], "spool_dropped"); got != 1 {
		t.Errorf("live report spool_dropped = %d, want 1", got)
	}
	if got := decodeReport[int64](t, requests[3], "sequence"); got != 2 {
		t.Errorf("replayed record sequence = %d, want 2: the surviving record is the second report", got)
	}
	if got := client.spool.PendingDropped(); got != 0 {
		t.Errorf("pending dropped after the accepted report = %d, want 0", got)
	}

	if _, err := client.Report(context.Background(), snap); err != nil {
		t.Fatalf("Report 4: %v", err)
	}
	requests = srv.recorded()
	last := requests[len(requests)-1]
	if _, present := last.report["spool_dropped"]; present {
		t.Errorf("spool_dropped was reported again after it had been acknowledged: %s", last.body)
	}
}

func TestRejectedReportIsNotSpooled(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, call int, _ recordedRequest) {
		if call == 1 {
			writeEnvelope(w, http.StatusUnprocessableEntity, "validation_error", "sample was rejected by the store")
			return
		}
		writeJSON(w, http.StatusAccepted, acceptedBody)
	})
	client := newTestClient(t, srv, t.TempDir(), nil)
	result, err := client.Report(context.Background(), testSnapshot())
	if err == nil {
		t.Fatalf("Report returned no error for a 422 rejection")
	}
	if result != (Result{Rejected: true}) {
		t.Errorf("Result = %+v, want Rejected", result)
	}
	for _, want := range []string{"422", "validation_error", "sample was rejected by the store"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error = %q, want it to contain %q", err, want)
		}
	}
	if got := client.spool.Len(); got != 0 {
		t.Errorf("spooled records after a rejection = %d, want 0", got)
	}

	// The rejected sequence is not reused: the next report carries the next one.
	result, err = client.Report(context.Background(), testSnapshot())
	if err != nil {
		t.Fatalf("Report 2: %v", err)
	}
	if !result.Accepted {
		t.Errorf("Report 2 Result = %+v, want Accepted", result)
	}
	requests := srv.recorded()
	if got := decodeReport[int64](t, requests[1], "sequence"); got != 2 {
		t.Errorf("second report sequence = %d, want 2", got)
	}
}

func TestAuthenticationRefusalIsNotSpooled(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		code   string
	}{
		{"unauthorized", http.StatusUnauthorized, "unauthorized"},
		{"forbidden", http.StatusForbidden, "forbidden"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
				writeEnvelope(w, tc.status, tc.code, "agent authentication failed")
			})
			client := newTestClient(t, srv, t.TempDir(), nil)
			result, err := client.Report(context.Background(), testSnapshot())
			if err == nil {
				t.Fatalf("Report returned no error for HTTP %d", tc.status)
			}
			if result != (Result{}) {
				t.Errorf("Result = %+v, want the zero Result", result)
			}
			if !strings.Contains(err.Error(), strconv.Itoa(tc.status)) {
				t.Errorf("error = %q, want it to name the status %d", err, tc.status)
			}
			if !strings.Contains(err.Error(), tc.code) {
				t.Errorf("error = %q, want it to name the error code %q", err, tc.code)
			}
			if strings.Contains(err.Error(), testToken) {
				t.Errorf("error = %q, must not contain the agent token", err)
			}
			if got := client.spool.Len(); got != 0 {
				t.Errorf("spooled records after an authentication refusal = %d, want 0", got)
			}
		})
	}
}

func TestTokenNeverAppearsInLogsOrErrors(t *testing.T) {
	var logged bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug}))
	// A control-plane message that echoes the credential the agent sent: the
	// redaction filter has to catch it before it reaches a log line or a
	// returned error (AAP §0.14.1).
	srv := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		writeEnvelope(w, http.StatusUnprocessableEntity, "validation_error", "rejected credential "+testToken)
	})
	client := newTestClient(t, srv, t.TempDir(), func(o *ClientOptions) { o.Logger = logger })
	_, err := client.Report(context.Background(), testSnapshot())
	if err == nil {
		t.Fatalf("Report returned no error for a 422 rejection")
	}
	if strings.Contains(err.Error(), testToken) {
		t.Errorf("the returned error carries the agent token: %q", err)
	}
	if strings.Contains(logged.String(), testToken) {
		t.Errorf("the debug log carries the agent token: %s", logged.String())
	}
	if !strings.Contains(err.Error(), "validation_error") {
		t.Errorf("error = %q, want it to keep the error code", err)
	}
	if logged.Len() == 0 {
		t.Errorf("the client logged nothing at debug level")
	}
}

func TestClockOffsetIsSmoothedAndStampedOnTheNextReport(t *testing.T) {
	// The backend clock runs four seconds ahead of the host clock. The smoothed
	// offset is an integer exponential moving average starting from zero:
	//   0 + (4000-0)/4 = 1000, then 1000 + (4000-1000)/4 = 1750.
	skew := 4 * time.Second
	srv := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
		w.Header().Set("Date", testNow().Add(skew).Format(http.TimeFormat))
		writeJSON(w, http.StatusAccepted, acceptedBody)
	})
	client := newTestClient(t, srv, t.TempDir(), nil)
	for i, want := range []int64{0, 1000, 1750} {
		if _, err := client.Report(context.Background(), testSnapshot()); err != nil {
			t.Fatalf("Report %d: %v", i+1, err)
		}
		requests := srv.recorded()
		if got := decodeReport[int64](t, requests[i], "clock_offset_ms"); got != want {
			t.Errorf("report %d clock_offset_ms = %d, want %d", i+1, got, want)
		}
	}
}

func TestMissingOrUnparsableDateKeepsThePreviousOffset(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, call int, _ recordedRequest) {
		switch call {
		case 1:
			w.Header().Set("Date", testNow().Add(4*time.Second).Format(http.TimeFormat))
		case 2:
			// A nil Date value suppresses the header entirely.
			w.Header()["Date"] = nil
		default:
			w.Header().Set("Date", "not-a-date")
		}
		writeJSON(w, http.StatusAccepted, acceptedBody)
	})
	client := newTestClient(t, srv, t.TempDir(), nil)
	for i := 0; i < 4; i++ {
		if _, err := client.Report(context.Background(), testSnapshot()); err != nil {
			t.Fatalf("Report %d: %v", i+1, err)
		}
	}
	requests := srv.recorded()
	for i, want := range []int64{0, 1000, 1000, 1000} {
		if got := decodeReport[int64](t, requests[i], "clock_offset_ms"); got != want {
			t.Errorf("report %d clock_offset_ms = %d, want %d", i+1, got, want)
		}
	}
}

func TestPartialFailureIsRetriedOnceThenSpooled(t *testing.T) {
	const partialBody = `{"accepted":false,"duplicate":false,"error":"evaluation did not finish"}`

	t.Run("the retry is accepted", func(t *testing.T) {
		srv := newTestServer(t, func(w http.ResponseWriter, call int, _ recordedRequest) {
			if call == 1 {
				writeJSON(w, http.StatusAccepted, partialBody)
				return
			}
			writeJSON(w, http.StatusAccepted, acceptedBody)
		})
		client := newTestClient(t, srv, t.TempDir(), nil)
		result, err := client.Report(context.Background(), testSnapshot())
		if err != nil {
			t.Fatalf("Report: %v", err)
		}
		if result != (Result{Accepted: true}) {
			t.Errorf("Result = %+v, want Accepted", result)
		}
		requests := srv.recorded()
		if len(requests) != 2 {
			t.Fatalf("requests = %d, want 2 (the attempt and its one retry)", len(requests))
		}
		if !bytes.Equal(requests[0].body, requests[1].body) {
			t.Errorf("the retry did not resend the same report:\n got %s\nwant %s", requests[1].body, requests[0].body)
		}
		if got := decodeReport[int64](t, requests[1], "sequence"); got != 1 {
			t.Errorf("retried sequence = %d, want 1", got)
		}
		if got := client.spool.Len(); got != 0 {
			t.Errorf("spooled records = %d, want 0", got)
		}
	})

	t.Run("the retry is partial too", func(t *testing.T) {
		srv := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
			writeJSON(w, http.StatusAccepted, partialBody)
		})
		client := newTestClient(t, srv, t.TempDir(), nil)
		result, err := client.Report(context.Background(), testSnapshot())
		if err != nil {
			t.Fatalf("Report: %v", err)
		}
		if result != (Result{Spooled: true}) {
			t.Errorf("Result = %+v, want Spooled", result)
		}
		if got := len(srv.recorded()); got != 2 {
			t.Errorf("requests = %d, want 2 (one attempt and one retry)", got)
		}
		if got := client.spool.Len(); got != 1 {
			t.Errorf("spooled records = %d, want 1", got)
		}
	})
}

func TestUnreadableAcknowledgementIsAnError(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
	}{
		{"not JSON", "<html>accepted</html>"},
		{"not an object", `["accepted"]`},
		{"missing duplicate", `{"accepted":true}`},
		{"missing accepted", `{"duplicate":false}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newTestServer(t, func(w http.ResponseWriter, _ int, _ recordedRequest) {
				writeJSON(w, http.StatusAccepted, tc.body)
			})
			client := newTestClient(t, srv, t.TempDir(), nil)
			result, err := client.Report(context.Background(), testSnapshot())
			if err == nil {
				t.Fatalf("Report returned no error for the 202 body %q", tc.body)
			}
			if result != (Result{}) {
				t.Errorf("Result = %+v, want the zero Result", result)
			}
			if got := client.spool.Len(); got != 0 {
				t.Errorf("spooled records = %d, want 0", got)
			}
		})
	}
}
