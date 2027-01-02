package tailer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/fleetview/fleetview/agent/internal/config"
)

// The fixtures every test draws on. The host id is the shape the control plane
// issues, the token is a value no assertion should ever find in a payload, the
// source id is the decimal form of the integer log_sources.id the control plane
// attributes a batch to, the source name is the label the corpus lines carry,
// and the timestamp keeps every corpus line the same length so a seeded count
// is also a byte count.
const (
	testHostID       = "01JQ8Z6T9K4M2X5V7B1C3D5E7F"
	testToken        = "test-token"
	testSourceID     = "7"
	testSourceName   = "app"
	testLogTimestamp = "2026-05-04T10:00:00Z"

	// pastBackoffDelay exceeds the retry ceiling the shared backoff policy
	// states (60s), so advancing a fake clock by it always clears a scheduled
	// retry without needing to know the jittered delay itself.
	pastBackoffDelay = 61 * time.Second

	// waitLimit bounds a wait on a channel the tailer's own goroutines signal,
	// so a broken implementation fails the test instead of hanging it.
	waitLimit = 15 * time.Second
)

// fakeClock is the injected clock. Options.Now is the only clock the tailer
// reads for line timestamps, the batch cadence, the batch gate and the retry
// backoff, so advancing this value is what releases each of them and no test
// sleeps on the wall clock.
//
// The mutex is there because Follow runs on its own goroutine in the tests that
// exercise it, and the race detector reads the clock from both.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

// newFakeClock returns a clock at a fixed instant, so no assertion depends on
// the wall clock and every run sees identical timestamps.
func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 5, 4, 10, 0, 0, 0, time.UTC)}
}

// Now returns the clock's current instant.
func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock forward.
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// discardLogger is a logger that writes nowhere, so a follower's routine
// warnings about a fixture's rotation do not clutter the output.
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// loggedRecord is one record a recordLogger kept: the level, the message and
// every attribute rendered as text, which is what a test asserting on "logged
// once per transition" and on the fields of a record both need.
type loggedRecord struct {
	level slog.Level
	msg   string
	attrs map[string]string
}

// attr returns the rendered value of one attribute the record carried, and
// whether it carried it at all.
func (r loggedRecord) attr(key string) (string, bool) {
	value, ok := r.attrs[key]
	return value, ok
}

// recordLogger is a slog.Handler that keeps every record and signals a channel
// on each one. It is how a test waits for a tailer goroutine to reach a state
// without sleeping: the record is the synchronisation point.
type recordLogger struct {
	mu      sync.Mutex
	records []loggedRecord
	notify  chan struct{}
}

// newRecordLogger returns an empty recording logger.
func newRecordLogger() *recordLogger {
	return &recordLogger{notify: make(chan struct{}, 256)}
}

// Enabled reports that every level is kept, so a debug record can synchronise a
// test as well as an error one.
func (l *recordLogger) Enabled(context.Context, slog.Level) bool { return true }

// Handle keeps the record and signals any waiter.
func (l *recordLogger) Handle(_ context.Context, rec slog.Record) error {
	attrs := make(map[string]string, rec.NumAttrs())
	rec.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = fmt.Sprint(a.Value.Any())
		return true
	})
	l.mu.Lock()
	l.records = append(l.records, loggedRecord{level: rec.Level, msg: rec.Message, attrs: attrs})
	l.mu.Unlock()
	select {
	case l.notify <- struct{}{}:
	default:
	}
	return nil
}

// WithAttrs returns the logger unchanged: the assertions match on messages.
func (l *recordLogger) WithAttrs([]slog.Attr) slog.Handler { return l }

// WithGroup returns the logger unchanged for the same reason.
func (l *recordLogger) WithGroup(string) slog.Handler { return l }

// logger returns the *slog.Logger that writes into this handler.
func (l *recordLogger) logger() *slog.Logger { return slog.New(l) }

// count reports how many kept records are at level and contain substr.
func (l *recordLogger) count(level slog.Level, substr string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, rec := range l.records {
		if rec.level == level && strings.Contains(rec.msg, substr) {
			n++
		}
	}
	return n
}

// messages returns every kept message, for a failure report.
func (l *recordLogger) messages() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, 0, len(l.records))
	for _, rec := range l.records {
		out = append(out, rec.msg)
	}
	return out
}

// find returns the first kept record at level whose message contains substr, so
// a test can assert on the fields of that record rather than on its message
// alone.
func (l *recordLogger) find(level slog.Level, substr string) (loggedRecord, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, rec := range l.records {
		if rec.level == level && strings.Contains(rec.msg, substr) {
			return rec, true
		}
	}
	return loggedRecord{}, false
}

// text returns every kept record as one string — its message and each of its
// attribute values — so a test can assert that something appears nowhere in the
// agent's log rather than in one record alone.
func (l *recordLogger) text() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var b strings.Builder
	for _, rec := range l.records {
		b.WriteString(rec.msg)
		for key, value := range rec.attrs {
			b.WriteString(" " + key + "=" + value)
		}
		b.WriteString("\n")
	}
	return b.String()
}

// waitFor blocks until a record containing substr has been kept, or fails the
// test at the deadline. The channel send in Handle happens after the record is
// stored and the buffer is deeper than any test's record count, so a record that
// arrives between the check and the wait is not lost.
func (l *recordLogger) waitFor(t *testing.T, substr string, within time.Duration) {
	t.Helper()
	deadline := time.After(within)
	for {
		l.mu.Lock()
		found := false
		for _, rec := range l.records {
			if strings.Contains(rec.msg, substr) {
				found = true
				break
			}
		}
		l.mu.Unlock()
		if found {
			return
		}
		select {
		case <-l.notify:
		case <-deadline:
			t.Fatalf("waited %s for a log record containing %q; kept %q", within, substr, l.messages())
		}
	}
}

// recordedRequest is one request the recorder received. Fields and Lines hold
// the raw JSON objects so a test can assert the exact key set on the wire,
// while Batch is the package's own decoded shape.
type recordedRequest struct {
	Status int
	Method string
	Path   string
	Header http.Header
	Body   []byte
	Fields map[string]json.RawMessage
	Lines  []map[string]json.RawMessage
	Batch  logBatch
}

// accepted reports whether the recorder answered this request with a 2xx.
func (r recordedRequest) accepted() bool { return r.Status >= 200 && r.Status < 300 }

// recorder is a control-plane stand-in: it decodes every batch, answers a
// scripted status sequence and records what it saw.
type recorder struct {
	t *testing.T

	srv *httptest.Server

	mu       sync.Mutex
	statuses []int
	requests []recordedRequest

	// errorBody, when set, is the body a failing request is answered with
	// instead of responseBody's default envelope, so a case can script the
	// envelope the control plane actually sends — an echo of the submitted lines
	// included.
	errorBody string

	// notify signals every accepted batch, so a test driving Follow can wait on
	// delivery instead of sleeping.
	notify chan struct{}
}

// newRecorder starts the server. It answers 202 to every batch until a test
// scripts something else, and it stops with the test.
func newRecorder(t *testing.T) *recorder {
	t.Helper()
	r := &recorder{t: t, notify: make(chan struct{}, 64)}
	r.srv = httptest.NewServer(http.HandlerFunc(r.handle))
	t.Cleanup(r.srv.Close)
	return r
}

// handle decodes the batch, picks the status to answer and records the request.
func (r *recorder) handle(w http.ResponseWriter, req *http.Request) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		r.t.Errorf("recorder: reading the request body: %v", err)
	}
	rec := recordedRequest{
		Method: req.Method,
		Path:   req.URL.Path,
		Header: req.Header.Clone(),
		Body:   body,
	}
	if err := json.Unmarshal(body, &rec.Fields); err == nil {
		if raw, ok := rec.Fields["lines"]; ok {
			_ = json.Unmarshal(raw, &rec.Lines)
		}
		_ = json.Unmarshal(body, &rec.Batch)
	}

	r.mu.Lock()
	rec.Status = r.nextStatusLocked()
	r.requests = append(r.requests, rec)
	r.mu.Unlock()

	if rec.accepted() {
		select {
		case r.notify <- struct{}{}:
		default:
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(rec.Status)
	if rec.Status == http.StatusNotModified || rec.Status == http.StatusNoContent {
		// A 304 carries no body, and writing one would be a protocol error.
		return
	}
	respBody := responseBody(rec.Status)
	if !rec.accepted() {
		r.mu.Lock()
		scripted := r.errorBody
		r.mu.Unlock()
		if scripted != "" {
			respBody = scripted
		}
	}
	_, _ = w.Write([]byte(respBody))
}

// responseBody is the JSON the stand-in answers with: the ingest contract's
// accepted flag on a 2xx and the uniform error envelope otherwise.
func responseBody(status int) string {
	if status >= 200 && status < 300 {
		return `{"accepted":true,"duplicate":false}`
	}
	return `{"error":{"code":"scripted","message":"status set by the test"}}`
}

// nextStatusLocked returns the next scripted status: the queued codes in order,
// and the last one for every request after the queue drains. That makes
// setStatuses(500) mean "always 500" and setStatuses(500, 202) mean "500 once,
// then accepted".
func (r *recorder) nextStatusLocked() int {
	switch len(r.statuses) {
	case 0:
		return http.StatusAccepted
	case 1:
		return r.statuses[0]
	default:
		status := r.statuses[0]
		r.statuses = r.statuses[1:]
		return status
	}
}

// setStatuses scripts the statuses the recorder answers from now on.
func (r *recorder) setStatuses(codes ...int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.statuses = append([]int(nil), codes...)
}

// setErrorBody scripts the body the recorder answers a failing request with, so
// a case can drive the envelope the control plane actually sends.
func (r *recorder) setErrorBody(body string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errorBody = body
}

// reset forgets the requests recorded so far, so a test that restarts the
// tailer can assert on the second run alone.
func (r *recorder) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.requests = nil
}

// snapshot returns a copy of the recorded requests in arrival order.
func (r *recorder) snapshot() []recordedRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]recordedRequest(nil), r.requests...)
}

// count reports how many requests arrived, accepted or not.
func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.requests)
}

// accepted returns the accepted requests in arrival order.
func (r *recorder) accepted() []recordedRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]recordedRequest, 0, len(r.requests))
	for _, req := range r.requests {
		if req.accepted() {
			out = append(out, req)
		}
	}
	return out
}

// acceptedMessages returns every message of every accepted batch, in delivery
// order, which is the stream the control plane would have stored.
func (r *recorder) acceptedMessages() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, req := range r.requests {
		if !req.accepted() {
			continue
		}
		out = append(out, messagesOf(req)...)
	}
	return out
}

// acceptedLineCount reports how many lines arrived in accepted batches.
func (r *recorder) acceptedLineCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, req := range r.requests {
		if req.accepted() {
			n += len(req.Batch.Lines)
		}
	}
	return n
}

// batchesFrom reports how many requests carried a batch for sourceID, which is
// the decimal form of the integer log_sources.id the batch ships.
func (r *recorder) batchesFrom(sourceID string) int {
	id, err := strconv.ParseInt(sourceID, 10, 64)
	if err != nil || id <= 0 {
		r.t.Fatalf("batchesFrom(%q): the source id must be the numeric log_sources.id the batch ships", sourceID)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, req := range r.requests {
		if req.Batch.SourceID == id {
			n++
		}
	}
	return n
}

// waitAccepted blocks until wantLines lines have arrived in accepted batches,
// or fails the test at the deadline.
func (r *recorder) waitAccepted(t *testing.T, wantLines int, within time.Duration) {
	t.Helper()
	deadline := time.After(within)
	for {
		if r.acceptedLineCount() >= wantLines {
			return
		}
		select {
		case <-r.notify:
		case <-deadline:
			t.Fatalf("waited %s for %d accepted lines, got %d in %d requests",
				within, wantLines, r.acceptedLineCount(), r.count())
		}
	}
}

// errScriptedTransport is the error a scriptedTransport fails with when a case
// sets no error of its own, so the transport can never answer an attempt with a
// nil error and no response.
var errScriptedTransport = errors.New("tailer test: scripted transport failure")

// scriptedTransport is an http.RoundTripper in front of the recorder's own
// transport, so a test can script a transport failure — a refused dial, a reset
// connection, a DNS failure — without a listener to race against. The first
// failures attempts fail with err and reach no recorder at all; every later
// attempt is delegated, so the retry that recovers travels the real HTTP path.
//
// onFailure, when set, runs on the shipping goroutine just before a scripted
// failure is returned. That is where a case changes the world between a batch
// being drained and the same batch being put back.
type scriptedTransport struct {
	base http.RoundTripper

	mu        sync.Mutex
	err       error
	failures  int
	attempts  int
	onFailure func()
}

// RoundTrip counts the attempt, fails it while the scripted failures last and
// otherwise hands the request to the recorder's transport. An error returned
// from RoundTrip is wrapped in *url.Error by http.Client exactly as a real
// refused dial is, which is what makes the cause a test asserts on the one
// production code produces.
func (s *scriptedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	s.mu.Lock()
	s.attempts++
	failing := s.attempts <= s.failures
	hook, err, base := s.onFailure, s.err, s.base
	s.mu.Unlock()

	if !failing {
		if base == nil {
			base = http.DefaultTransport
		}
		return base.RoundTrip(req)
	}
	if hook != nil {
		hook()
	}
	if err == nil {
		err = errScriptedTransport
	}
	return nil, err
}

// attemptCount reports how many attempts the transport has answered, including
// the ones that failed before reaching the recorder, so a test can assert that
// a poll inside the retry delay sent nothing at all.
func (s *scriptedTransport) attemptCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempts
}

// tailerHarness is a Tailer wired to a scripted control plane, an injected
// clock and a temporary state directory.
type tailerHarness struct {
	t      *testing.T
	tailer *Tailer
	clock  *fakeClock
	rec    *recorder
	ctx    context.Context

	stateDir string
}

// newHarness builds a harness whose state directory is a fresh temporary
// directory. mutate adjusts any option a case drives directly; it must not
// replace StateDir, because stateDir is what a restart reuses.
func newHarness(t *testing.T, mutate func(*Options)) *tailerHarness {
	t.Helper()
	h := &tailerHarness{
		t:     t,
		clock: newFakeClock(),
		rec:   newRecorder(t),
		ctx:   context.Background(),
	}
	h.stateDir = t.TempDir()
	h.tailer = h.build(h.stateDir, mutate)
	return h
}

// build returns a Tailer over the harness's recorder, clock and given state
// directory and registers its shutdown with the test. A case that restarts the
// tailer calls it again with the same state directory, which is what proves a
// position survives a restart.
func (h *tailerHarness) build(stateDir string, mutate func(*Options)) *Tailer {
	h.t.Helper()
	opts := Options{
		BackendURL: h.rec.srv.URL,
		HostID:     testHostID,
		Token:      testToken,
		StateDir:   stateDir,
		HTTPClient: h.rec.srv.Client(),
		Logger:     discardLogger(),
		Now:        h.clock.Now,
	}
	if mutate != nil {
		mutate(&opts)
	}
	tl, err := New(opts)
	if err != nil {
		h.t.Fatalf("New: %v", err)
	}
	h.stateDir = tl.opts.StateDir
	h.t.Cleanup(func() { _ = tl.Close() })
	return tl
}

// newTestTailer builds a Tailer with nothing but the defaults, over the given
// server and clock.
func newTestTailer(t *testing.T, srv *httptest.Server, clock *fakeClock) *Tailer {
	t.Helper()
	tl, err := New(Options{
		BackendURL: srv.URL,
		HostID:     testHostID,
		Token:      testToken,
		StateDir:   t.TempDir(),
		HTTPClient: srv.Client(),
		Logger:     discardLogger(),
		Now:        clock.Now,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = tl.Close() })
	return tl
}

// pollNow performs one poll step for f at the current fake instant and fails the
// test when the step returns an error.
func (h *tailerHarness) pollNow(f *follower) {
	h.t.Helper()
	if err := h.tailer.poll(h.ctx, f); err != nil {
		h.t.Fatalf("poll: %v", err)
	}
}

// step advances the fake clock by one batch interval and polls once. The
// interval is the host-wide batch gate's, so a step is exactly what releases
// the next shipped batch.
func (h *tailerHarness) step(f *follower) {
	h.t.Helper()
	interval := h.tailer.opts.BatchInterval
	if interval <= 0 {
		interval = defaultBatchInterval
	}
	h.clock.Advance(interval)
	h.pollNow(f)
}

// deliver steps the poll seam until want lines have arrived in accepted batches
// and fails the test when the bound on steps is reached.
func (h *tailerHarness) deliver(f *follower, want int) {
	h.t.Helper()
	for i := 0; i < 32; i++ {
		if h.rec.acceptedLineCount() >= want {
			return
		}
		h.step(f)
	}
	h.t.Fatalf("delivered %d of %d lines in 32 polls", h.rec.acceptedLineCount(), want)
}

// testSource is the configured source the tests follow: one file inside its own
// allowed root.
func testSource(t *testing.T, dir string) Source {
	t.Helper()
	return testSourceNamed(t, dir, testSourceID, "app.log")
}

// testSourceNamed is a source with its own id and file name inside dir.
func testSourceNamed(t *testing.T, dir, id, name string) Source {
	t.Helper()
	return config.LogSource{
		ID:           id,
		Path:         filepath.Join(dir, name),
		AllowedRoots: []string{dir},
	}
}

// corpusLine returns the line numbered n in the shape the product's fixtures
// use: a timestamp, a level, the source and a searchable phrase. Every line has
// the same length, which makes a seeded count a byte count too.
func corpusLine(n int) string {
	return fmt.Sprintf("%s INFO %s evt=%04d payment-gateway timeout", testLogTimestamp, testSourceName, n)
}

// writeCorpusLines appends count newline-terminated lines numbered from.. and
// returns the text written, so a seeded count is a number the test prints.
func writeCorpusLines(t *testing.T, path string, from, count int) []string {
	t.Helper()
	lines := make([]string, 0, count)
	for i := 0; i < count; i++ {
		lines = append(lines, corpusLine(from+i))
	}
	appendRaw(t, path, terminated(lines)...)
	return lines
}

// terminated joins lines the way a writer emits them: each followed by its
// newline.
func terminated(lines []string) []string {
	out := make([]string, 0, len(lines))
	for _, line := range lines {
		out = append(out, line+"\n")
	}
	return out
}

// appendRaw appends text to path, creating the file when it is absent and
// writing the bytes exactly as given so a test can leave a line unterminated.
func appendRaw(t *testing.T, path string, chunks ...string) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer func() {
		if err := file.Close(); err != nil {
			t.Fatalf("close %s: %v", path, err)
		}
	}()
	for _, chunk := range chunks {
		if _, err := file.WriteString(chunk); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}
}

// mkdirAll creates dir and fails the test when it cannot.
func mkdirAll(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("create %s: %v", dir, err)
	}
}

// fileSize reports a file's size, which is the offset a fully read source holds.
func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return info.Size()
}

// fileIdentity reports the device and inode the path names today.
func fileIdentity(t *testing.T, path string) (uint64, uint64) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	device, inode, err := identityOf(info)
	if err != nil {
		t.Fatalf("identity of %s: %v", path, err)
	}
	return device, inode
}

// messagesOf returns the messages of one recorded batch.
func messagesOf(req recordedRequest) []string {
	out := make([]string, 0, len(req.Batch.Lines))
	for _, line := range req.Batch.Lines {
		out = append(out, line.Message)
	}
	return out
}

// ringMessages returns the messages the ring holds, oldest first. It reads the
// slots directly, which is the point of a white-box test: the ring's ordering is
// the claim under test, not an implementation detail to route around.
func ringMessages(r *ringBuffer) []string {
	out := make([]string, 0, r.size)
	for i := 0; i < r.size; i++ {
		out = append(out, r.buf[(r.head+i)%len(r.buf)].Message)
	}
	return out
}

// sortedCopy returns the messages sorted, so two multisets can be compared
// without depending on the order they were delivered in.
func sortedCopy(messages []string) []string {
	out := append([]string(nil), messages...)
	slices.Sort(out)
	return out
}

// assertSameMessages fails the test when the delivered messages are not exactly
// the seeded ones: same count, same multiset, no duplicates and none missing.
func assertSameMessages(t *testing.T, want, got []string) {
	t.Helper()
	if slices.Equal(sortedCopy(want), sortedCopy(got)) {
		return
	}
	t.Fatalf("delivered %d messages, want %d\nmissing: %v\nunexpected: %v",
		len(got), len(want), missingFrom(want, got), missingFrom(got, want))
}

// missingFrom returns the messages of a that b does not carry, counting
// multiplicity, so a line delivered twice shows up as an unexpected message.
func missingFrom(a, b []string) []string {
	counts := make(map[string]int, len(b))
	for _, msg := range b {
		counts[msg]++
	}
	var out []string
	for _, msg := range a {
		if counts[msg] == 0 {
			out = append(out, msg)
			continue
		}
		counts[msg]--
	}
	slices.Sort(out)
	if len(out) > 8 {
		return append(out[:8:8], fmt.Sprintf("... and %d more", len(out)-8))
	}
	return out
}

// assertNoDuplicates fails the test when any message was delivered more than
// once, naming the duplicated messages in a deterministic order.
func assertNoDuplicates(t *testing.T, messages []string) {
	t.Helper()
	seen := make(map[string]int, len(messages))
	for _, msg := range messages {
		seen[msg]++
	}
	var dupes []string
	for msg, n := range seen {
		if n > 1 {
			dupes = append(dupes, fmt.Sprintf("%q x%d", msg, n))
		}
	}
	if len(dupes) > 0 {
		slices.Sort(dupes)
		t.Fatalf("delivered %d duplicate messages: %v", len(dupes), dupes)
	}
}

// assertSeqOrdinals fails the test unless the seq ordinals of the accepted
// batches, in arrival order, are exactly 1..want. Seq is the source's
// per-process read ordinal, so a gap is a lost line and a repeat is a duplicate.
func assertSeqOrdinals(t *testing.T, reqs []recordedRequest, want int) {
	t.Helper()
	var seqs []int64
	for _, req := range reqs {
		for _, line := range req.Batch.Lines {
			seqs = append(seqs, line.Seq)
		}
	}
	if len(seqs) != want {
		t.Fatalf("collected %d seq ordinals from %d batches, want %d", len(seqs), len(reqs), want)
	}
	for i, seq := range seqs {
		if seq != int64(i+1) {
			t.Fatalf("seq at position %d is %d, want %d", i, seq, i+1)
		}
	}
}

// assertJSONKeys fails the test unless obj carries exactly the keys named.
func assertJSONKeys(t *testing.T, obj map[string]json.RawMessage, want ...string) {
	t.Helper()
	got := make([]string, 0, len(obj))
	for key := range obj {
		got = append(got, key)
	}
	slices.Sort(got)
	expected := append([]string(nil), want...)
	slices.Sort(expected)
	if !slices.Equal(got, expected) {
		t.Fatalf("JSON keys = %v, want %v", got, expected)
	}
}

// TestFollowRenameAndCreateRotation is the rotation contract of AAP §0.10.2 row
// 6 in miniature: a rename-and-create cycle loses no line and duplicates none.
//
// The order the follower keeps is the whole point. The writer puts its last line
// into the file it is about to rotate, the rename lands before the replacement
// exists — the window logrotate opens — and the new file is filled afterwards. A
// follower that reopened on the path before draining the descriptor it holds
// would lose the line written just before the rename; one that trusted the
// offset across the inode change would lose or repeat lines from the new file.
func TestFollowRenameAndCreateRotation(t *testing.T) {
	h := newHarness(t, nil)
	src := testSource(t, t.TempDir())
	f := h.tailer.newFollower(src)

	seeded := writeCorpusLines(t, src.Path, 1, 18)
	h.deliver(f, 18)

	// The last two lines of the old file: one terminated, one still without its
	// newline, which is the write a rotation interrupts.
	seeded = append(seeded, writeCorpusLines(t, src.Path, 19, 1)...)
	interrupted := corpusLine(20)
	seeded = append(seeded, interrupted)
	appendRaw(t, src.Path, interrupted)

	rotated := src.Path + ".1"
	if err := os.Rename(src.Path, rotated); err != nil {
		t.Fatalf("rename %s: %v", src.Path, err)
	}

	// A poll while the replacement does not exist yet: the held descriptor is
	// drained and kept, and nothing is lost by the missing path.
	h.step(f)

	// The new file appears and fills with the rest of the stream.
	seeded = append(seeded, writeCorpusLines(t, src.Path, 21, 10)...)
	h.deliver(f, 30)

	delivered := h.rec.acceptedMessages()
	t.Logf("seeded=%d delivered=%d", len(seeded), len(delivered))

	if len(delivered) != len(seeded) {
		t.Fatalf("seeded=%d delivered=%d", len(seeded), len(delivered))
	}
	assertSameMessages(t, seeded, delivered)
	assertNoDuplicates(t, delivered)
	assertSeqOrdinals(t, h.rec.accepted(), len(seeded))

	// The line the rotation interrupted was delivered whole, as the old file's
	// last line, from the descriptor the follower was still holding.
	if !slices.Contains(delivered, interrupted) {
		t.Fatalf("the line written just before the rename was not delivered: %q", interrupted)
	}
}

// TestFollowTruncation covers a copytruncate rotation: the file keeps its inode
// and its size falls below the offset already consumed, so reading has to start
// over without re-shipping the lines that were read before the cut.
func TestFollowTruncation(t *testing.T) {
	h := newHarness(t, nil)
	src := testSource(t, t.TempDir())
	f := h.tailer.newFollower(src)

	before := writeCorpusLines(t, src.Path, 1, 10)
	h.deliver(f, 10)
	full := fileSize(t, src.Path)

	if err := os.Truncate(src.Path, 0); err != nil {
		t.Fatalf("truncate %s: %v", src.Path, err)
	}
	after := writeCorpusLines(t, src.Path, 101, 5)
	if grown := fileSize(t, src.Path); grown >= full {
		t.Fatalf("fixture error: the truncated file is %d bytes, want less than the %d it held", grown, full)
	}

	h.deliver(f, 15)

	delivered := h.rec.acceptedMessages()
	if len(delivered) != 15 {
		t.Fatalf("delivered %d lines, want 15 (10 before the truncation and 5 after)", len(delivered))
	}
	assertSameMessages(t, append(append([]string(nil), before...), after...), delivered)
	assertNoDuplicates(t, delivered)

	stored := h.tailer.Positions()[src.Path]
	if want := fileSize(t, src.Path); stored.Offset != want {
		t.Fatalf("stored offset %d, want %d (the length of the truncated and refilled file)", stored.Offset, want)
	}
}

// TestInodeReuseDetectedByFingerprint is the trap AAP §0.2.1 names: the kernel
// hands a deleted file's inode to a new one, so a position whose device and
// inode still match can describe different content. The first line's
// fingerprint is what tells the two generations apart.
//
// The fixture rewrites the file in place, so the identity pair is genuinely
// unchanged, and makes the new file longer than the stored offset, so identity
// alone would resume in the middle of the new content and skip its first lines.
func TestInodeReuseDetectedByFingerprint(t *testing.T) {
	h := newHarness(t, nil)
	src := testSource(t, t.TempDir())

	first := writeCorpusLines(t, src.Path, 1, 5)
	f := h.tailer.newFollower(src)
	h.deliver(f, 5)
	if err := h.tailer.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	stored, ok := positionsReadFile(t, positionsPath(h.stateDir))[src.Path]
	if !ok {
		t.Fatalf("the closed tailer stored no position for %s", src.Path)
	}
	device, inode := fileIdentity(t, src.Path)
	if stored.Device != device || stored.Inode != inode {
		t.Fatalf("stored identity %d:%d, want the file's own %d:%d", stored.Device, stored.Inode, device, inode)
	}
	if stored.Fingerprint == "" {
		t.Fatalf("stored position carries no fingerprint, so an inode reuse could not be recognised")
	}

	// The same inode now holds a new generation of the file: a different first
	// line and more bytes than the stored offset.
	if err := os.Truncate(src.Path, 0); err != nil {
		t.Fatalf("truncate %s: %v", src.Path, err)
	}
	second := writeCorpusLines(t, src.Path, 501, 6)
	if size := fileSize(t, src.Path); size <= stored.Offset {
		t.Fatalf("fixture error: the new file is %d bytes, want more than the stored offset %d", size, stored.Offset)
	}
	if againDevice, againInode := fileIdentity(t, src.Path); againDevice != device || againInode != inode {
		t.Fatalf("fixture error: the rewritten file changed identity to %d:%d", againDevice, againInode)
	}

	h.rec.reset()
	h.tailer = h.build(h.stateDir, nil)
	f2 := h.tailer.newFollower(src)
	h.deliver(f2, len(second))

	delivered := h.rec.acceptedMessages()
	if len(delivered) != len(second) {
		t.Fatalf("delivered %d lines of the reused inode, want all %d (the stored offset was trusted)", len(delivered), len(second))
	}
	assertSameMessages(t, second, delivered)
	assertNoDuplicates(t, delivered)
	for _, line := range first {
		for _, msg := range delivered {
			if msg == line {
				t.Fatalf("the previous generation's line %q was delivered again", line)
			}
		}
	}
}

// TestResumeAtStoredOffsetAfterRestart covers AAP §0.2.1's resume rule: a
// restart continues from the persisted offset instead of re-shipping the file.
func TestResumeAtStoredOffsetAfterRestart(t *testing.T) {
	h := newHarness(t, nil)
	src := testSource(t, t.TempDir())

	before := writeCorpusLines(t, src.Path, 1, 3)
	f := h.tailer.newFollower(src)
	h.deliver(f, 3)
	if err := h.tailer.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	after := writeCorpusLines(t, src.Path, 4, 2)

	h.rec.reset()
	h.tailer = h.build(h.stateDir, nil)
	f2 := h.tailer.newFollower(src)
	h.deliver(f2, len(after))

	delivered := h.rec.acceptedMessages()
	if len(delivered) != len(after) {
		t.Fatalf("delivered %d lines after the restart, want only the %d written since", len(delivered), len(after))
	}
	assertSameMessages(t, after, delivered)
	for _, line := range before {
		for _, msg := range delivered {
			if msg == line {
				t.Fatalf("line %q was shipped again after the restart", line)
			}
		}
	}

	// The restarted tailer's own ordinals start at 1: Seq is per process, not a
	// deduplication key (AAP §0.7.2).
	if seq := h.rec.accepted()[0].Batch.Lines[0].Seq; seq != 1 {
		t.Fatalf("first seq after the restart is %d, want 1", seq)
	}
	if stored := h.tailer.Positions()[src.Path]; stored.Offset != fileSize(t, src.Path) {
		t.Fatalf("stored offset %d, want %d", stored.Offset, fileSize(t, src.Path))
	}
}

// TestPathOutsideAllowedRootsRefused covers AAP §0.4.3's guard: the file exists
// and is readable, and the agent refuses it because it lies outside the source's
// allowed_roots — for following and for backfill alike, before any read.
func TestPathOutsideAllowedRootsRefused(t *testing.T) {
	h := newHarness(t, nil)
	base := t.TempDir()
	allowed := filepath.Join(base, "allowed")
	secret := filepath.Join(base, "secret")
	mkdirAll(t, allowed)
	mkdirAll(t, secret)

	secretFile := filepath.Join(secret, "app.log")
	appendRaw(t, secretFile, terminated([]string{corpusLine(1)})...)
	src := Source{ID: testSourceID, Path: secretFile, AllowedRoots: []string{allowed}}

	ctx, cancel := context.WithTimeout(h.ctx, waitLimit)
	defer cancel()

	if err := h.tailer.Follow(ctx, src); !errors.Is(err, errSourceNotAllowed) {
		t.Fatalf("Follow returned %v, want an error matching errSourceNotAllowed", err)
	}

	lines, err := h.tailer.ReadSince(ctx, src, 0, 10)
	if !errors.Is(err, errSourceNotAllowed) {
		t.Fatalf("ReadSince returned %v, want an error matching errSourceNotAllowed", err)
	}
	if len(lines) != 0 {
		t.Fatalf("ReadSince returned %d lines from a refused path, want none", len(lines))
	}
	if got := h.rec.count(); got != 0 {
		t.Fatalf("the control plane received %d batches for a refused source, want 0", got)
	}
	if got := len(h.tailer.Positions()); got != 0 {
		t.Fatalf("a refused source produced %d stored positions, want 0", got)
	}
}

// TestRingOverflowDropsOldestAndReportsCount covers the bounded ring: a source
// that outruns its delivery budget loses its oldest lines and says how many with
// the next batch it does deliver, so being behind is visible rather than silent.
func TestRingOverflowDropsOldestAndReportsCount(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.RingLines = 5 })
	h.rec.setStatuses(http.StatusInternalServerError)

	src := testSource(t, t.TempDir())
	seeded := writeCorpusLines(t, src.Path, 1, 12)
	f := h.tailer.newFollower(src)

	// One poll reads all 12 lines into a 5-line ring; the ship attempt is
	// refused, so the batch it drained goes back and the ring keeps the newest.
	h.step(f)

	if got := f.dropped; got != 7 {
		t.Fatalf("dropped=%d, want 7 (12 lines pushed into a 5-line ring)", got)
	}
	if got := f.ring.len(); got != 5 {
		t.Fatalf("ring holds %d lines, want 5", got)
	}
	assertSameMessages(t, seeded[7:], ringMessages(f.ring))

	// A poll inside the retry delay sends nothing, so the accounting below is
	// not disturbed by an early attempt.
	before := h.rec.count()
	h.pollNow(f)
	if got := h.rec.count(); got != before {
		t.Fatalf("a poll inside the retry window sent %d more requests", got-before)
	}

	// The control plane recovers: the next accepted batch carries the count and
	// the five lines the ring kept.
	h.rec.setStatuses(http.StatusAccepted)
	h.clock.Advance(pastBackoffDelay)
	h.pollNow(f)

	accepted := h.rec.accepted()
	if len(accepted) != 1 {
		t.Fatalf("got %d accepted batches after recovery, want 1", len(accepted))
	}
	if got := accepted[0].Batch.Dropped; got != 7 {
		t.Fatalf("accepted batch carries dropped=%d, want 7", got)
	}
	assertSameMessages(t, seeded[7:], messagesOf(accepted[0]))
	if got := f.dropped; got != 0 {
		t.Fatalf("dropped=%d after the batch was accepted, want 0", got)
	}

	// A later batch reports nothing dropped, because the count was reported once.
	writeCorpusLines(t, src.Path, 13, 1)
	h.step(f)

	accepted = h.rec.accepted()
	if len(accepted) != 2 {
		t.Fatalf("got %d accepted batches, want 2", len(accepted))
	}
	if got := accepted[1].Batch.Dropped; got != 0 {
		t.Fatalf("the next accepted batch carries dropped=%d, want 0", got)
	}
	if got := len(accepted[1].Batch.Lines); got != 1 {
		t.Fatalf("the next accepted batch carries %d lines, want 1", got)
	}
	if got := accepted[1].Batch.Lines[0].Message; got != corpusLine(13) {
		t.Fatalf("the next accepted batch carries %q, want %q", got, corpusLine(13))
	}
}

// TestPrependedBatchLinesEvictedByTheRingAreCountedAsDropped covers the bounded
// ring on the retry path. A batch is drained and the request fails, but the
// source kept reading while it was in flight: the ring filled, so putting the
// drained batch back has no room for its line and evicts it. That evicted line
// was dropped, so the next accepted batch has to state the whole loss — the one
// the push closed out of the ring and the one prepend had no room for — rather
// than only the first.
func TestPrependedBatchLinesEvictedByTheRingAreCountedAsDropped(t *testing.T) {
	var transport *scriptedTransport
	h := newHarness(t, func(o *Options) {
		o.RingLines = 2
		o.MaxBatchLines = 1
		transport = &scriptedTransport{
			base:     o.HTTPClient.Transport,
			failures: 1,
			err:      &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED},
		}
		o.HTTPClient = &http.Client{Transport: transport}
	})

	src := testSource(t, t.TempDir())
	writeCorpusLines(t, src.Path, 1, 2)
	f := h.tailer.newFollower(src)

	// Two more lines arrive while the first batch is in flight. Each is written
	// to the file and emitted through the follower's own bookkeeping, with the
	// descriptor moved past the bytes it consumed, so the descriptor, the
	// buffered reader and the follower's offset stay in step with what the file
	// now holds and the next poll reads those lines once.
	arrived := []string{corpusLine(3), corpusLine(4)}
	transport.onFailure = func() {
		appendRaw(t, src.Path, terminated(arrived)...)
		for _, line := range arrived {
			consumed := int64(len(line) + 1)
			if _, err := f.file.Seek(consumed, io.SeekCurrent); err != nil {
				t.Fatalf("seek past the appended line: %v", err)
			}
			h.tailer.emit(f, line, consumed)
		}
	}

	h.pollNow(f)

	if got := transport.attemptCount(); got != 1 {
		t.Fatalf("the transport answered %d attempts, want 1", got)
	}
	if got := f.dropped; got != 2 {
		t.Fatalf("dropped=%d, want 2: one line pushed out of the ring while it filled and one that had no room when the batch came back", got)
	}
	if got := ringMessages(f.ring); !slices.Equal(got, arrived) {
		t.Fatalf("the ring holds %v, want the newest lines %v", got, arrived)
	}
	if got := f.backoff.Attempts(); got != 1 {
		t.Fatalf("backoff attempts = %d after the transport failure, want 1", got)
	}

	// Nothing leaves inside the retry delay, and the failed attempt delivered
	// nothing to the control plane.
	h.pollNow(f)
	if got := transport.attemptCount(); got != 1 {
		t.Fatalf("a poll inside the retry delay made %d transport attempts, want 1", got)
	}
	if got := h.rec.count(); got != 0 {
		t.Fatalf("the control plane received %d requests from a failed attempt, want 0", got)
	}

	h.clock.Advance(pastBackoffDelay)
	h.pollNow(f)

	accepted := h.rec.accepted()
	if len(accepted) != 1 {
		t.Fatalf("got %d accepted batches after the control plane recovered, want 1", len(accepted))
	}
	if got := accepted[0].Batch.Dropped; got != 2 {
		t.Fatalf("the accepted batch carries dropped=%d, want 2", got)
	}
	if got := messagesOf(accepted[0]); !slices.Equal(got, arrived[:1]) {
		t.Fatalf("the accepted batch carries %v, want the oldest line the ring kept, %v", got, arrived[:1])
	}
	if got := f.dropped; got != 0 {
		t.Fatalf("dropped=%d after the batch was accepted, want 0", got)
	}

	// The line the ring still held ships next and reports nothing newly dropped,
	// because the loss was stated once.
	h.step(f)
	accepted = h.rec.accepted()
	if len(accepted) != 2 {
		t.Fatalf("got %d accepted batches, want 2", len(accepted))
	}
	if got := accepted[1].Batch.Dropped; got != 0 {
		t.Fatalf("the next accepted batch carries dropped=%d, want 0", got)
	}
	if got := messagesOf(accepted[1]); !slices.Equal(got, arrived[1:]) {
		t.Fatalf("the next accepted batch carries %v, want %v", got, arrived[1:])
	}
}

// TestPartialTrailingLineWaitsForNewline covers the write that is still in
// flight: bytes without their newline are held, not shipped and not consumed, so
// the line reaches the control plane once and whole.
func TestPartialTrailingLineWaitsForNewline(t *testing.T) {
	h := newHarness(t, nil)
	src := testSource(t, t.TempDir())
	f := h.tailer.newFollower(src)

	line := corpusLine(1)
	half := len(line) / 2
	appendRaw(t, src.Path, line[:half])

	h.step(f)

	if got := h.rec.count(); got != 0 {
		t.Fatalf("a partial line produced %d requests, want 0", got)
	}
	stored, ok := h.tailer.Positions()[src.Path]
	if !ok {
		t.Fatalf("no position was stored for %s", src.Path)
	}
	if stored.Offset != 0 {
		t.Fatalf("stored offset advanced to %d over a partial line, want 0", stored.Offset)
	}

	// The rest of the line and its newline arrive.
	appendRaw(t, src.Path, line[half:]+"\n")
	h.step(f)

	delivered := h.rec.acceptedMessages()
	if len(delivered) != 1 {
		t.Fatalf("delivered %d lines, want the one that was completed", len(delivered))
	}
	if delivered[0] != line {
		t.Fatalf("delivered %q, want the whole original line %q", delivered[0], line)
	}
	if got, want := h.tailer.Positions()[src.Path].Offset, fileSize(t, src.Path); got != want {
		t.Fatalf("stored offset %d, want %d once the line is complete", got, want)
	}
}

// TestLineSizeCapTruncatesWithMarker covers the bound on one line's text: a line
// past the cap is cut at it and visibly marked, so a truncated line is never
// mistaken for a short one.
func TestLineSizeCapTruncatesWithMarker(t *testing.T) {
	const maxLineBytes = 128

	h := newHarness(t, func(o *Options) { o.MaxLineBytes = maxLineBytes })
	src := testSource(t, t.TempDir())
	f := h.tailer.newFollower(src)

	prefix := fmt.Sprintf("%s INFO %s evt=0001 ", testLogTimestamp, testSourceName)
	long := prefix + strings.Repeat("x", maxLineBytes+4096-len(prefix))
	appendRaw(t, src.Path, long+"\n")

	h.step(f)

	delivered := h.rec.acceptedMessages()
	if len(delivered) != 1 {
		t.Fatalf("delivered %d lines for one oversized line, want 1", len(delivered))
	}
	message := delivered[0]
	if !strings.HasSuffix(message, truncationMarker) {
		t.Fatalf("the delivered message does not end with the truncation marker %q: %q", truncationMarker, message)
	}
	if want := maxLineBytes + len(truncationMarker); len(message) != want {
		t.Fatalf("delivered message is %d bytes, want %d (the cap plus the marker)", len(message), want)
	}
	if want := long[:maxLineBytes] + truncationMarker; message != want {
		t.Fatalf("delivered message = %q, want the first %d bytes plus the marker", message, maxLineBytes)
	}
	if got := h.rec.accepted()[0].Batch.Lines[0].Level; got != levelInfo {
		t.Fatalf("level of the truncated line is %q, want %q", got, levelInfo)
	}
}

// TestLevelParsing pins the one level heuristic: the first recognised token
// inside levelScanBytes, normalised into the fixed set, with anything else
// reading as info. The cases are the vocabularies the common text formats use,
// and the negative ones are what keep the heuristic from matching a word in a
// message body.
func TestLevelParsing(t *testing.T) {
	stamp := testLogTimestamp + " "
	message := " " + testSourceName + " evt=0001 payment-gateway timeout"

	cases := []struct {
		name string
		line string
		want string
	}{
		{"upper case info", stamp + "INFO" + message, levelInfo},
		{"lower case info", stamp + "info" + message, levelInfo},
		{"warn", stamp + "WARN" + message, levelWarn},
		{"warning folds onto warn", stamp + "WARNING" + message, levelWarn},
		{"error", stamp + "ERROR" + message, levelError},
		{"err shorthand folds onto error", stamp + "ERR" + message, levelError},
		{"debug", stamp + "DEBUG" + message, levelDebug},
		{"notice folds onto info", stamp + "NOTICE" + message, levelInfo},
		{"critical", stamp + "CRITICAL" + message, levelCritical},
		{"crit shorthand folds onto critical", stamp + "CRIT" + message, levelCritical},
		{"fatal", stamp + "FATAL" + message, levelFatal},
		{"emergency folds onto fatal", stamp + "EMERGENCY" + message, levelFatal},
		{"no level token reads as info", stamp + testSourceName + " evt=0001 payment-gateway timeout", levelInfo},
		{"a word containing a level token does not match", stamp + "information about payment-gateway timeout", levelInfo},
		{
			// A blank line carries no level token at all: the heuristic answers
			// info, which is the value an unparsed level normalises to.
			"empty line reads as info",
			"",
			levelInfo,
		},
		{
			"a level token past the scan window is ignored",
			strings.Repeat("a", levelScanBytes+8) + " ERROR payment-gateway timeout",
			levelInfo,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := levelOf(tc.line); got != tc.want {
				t.Fatalf("levelOf(%q) = %q, want %q", tc.line, got, tc.want)
			}
		})
	}
}

// TestBatchRequestShapeAndAuthHeaders pins the ingest contract of AAP §0.7.3:
// the method, the path, the agent authentication headers and the exact keys of
// the envelope and of each line, including the absence of the agent's own read
// offset from the wire.
func TestBatchRequestShapeAndAuthHeaders(t *testing.T) {
	h := newHarness(t, nil)
	src := testSource(t, t.TempDir())
	seeded := writeCorpusLines(t, src.Path, 1, 2)
	f := h.tailer.newFollower(src)

	h.step(f)

	reqs := h.rec.snapshot()
	if len(reqs) != 1 {
		t.Fatalf("got %d requests, want 1", len(reqs))
	}
	req := reqs[0]

	if req.Method != http.MethodPost {
		t.Fatalf("method = %q, want %q", req.Method, http.MethodPost)
	}
	if req.Path != "/api/v1/agent/logs" {
		t.Fatalf("path = %q, want %q", req.Path, "/api/v1/agent/logs")
	}
	if got := req.Header.Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want %q", got, "application/json")
	}
	if got, want := req.Header.Get("Authorization"), "Bearer "+testToken; got != want {
		t.Fatalf("Authorization = %q, want %q", got, want)
	}
	if got := req.Header.Get("X-Fleetview-Host-Id"); got != h.tailer.opts.HostID || got != testHostID {
		t.Fatalf("X-Fleetview-Host-Id = %q, want the host id %q", got, testHostID)
	}
	if strings.Contains(string(req.Body), testToken) {
		t.Fatalf("the agent token appeared in the request body: %s", req.Body)
	}

	assertJSONKeys(t, req.Fields, "schema_version", "host_id", "source_id", "sent_at", "dropped", "lines")

	if req.Batch.SchemaVersion != logSchemaVersion {
		t.Fatalf("schema_version = %d, want %d", req.Batch.SchemaVersion, logSchemaVersion)
	}
	if req.Batch.HostID != testHostID {
		t.Fatalf("host_id = %q, want %q", req.Batch.HostID, testHostID)
	}
	// The control plane attributes a batch by the integer log_sources.id
	// (AgentLogBatch.source_id, log_entries.source_id BIGINT, AAP §0.7.2), never
	// by the source's name or its decimal config string.
	wantSourceID, err := strconv.ParseInt(testSourceID, 10, 64)
	if err != nil {
		t.Fatalf("the fixture source id %q is not a decimal integer: %v", testSourceID, err)
	}
	decoder := json.NewDecoder(strings.NewReader(string(req.Fields["source_id"])))
	decoder.UseNumber()
	var wireSourceID any
	if err := decoder.Decode(&wireSourceID); err != nil {
		t.Fatalf("decoding the source_id field %s: %v", req.Fields["source_id"], err)
	}
	number, isNumber := wireSourceID.(json.Number)
	if !isNumber {
		t.Fatalf("source_id on the wire is %s, which decodes as %T, want the JSON number %d",
			req.Fields["source_id"], wireSourceID, wantSourceID)
	}
	if got, err := number.Int64(); err != nil || got != wantSourceID {
		t.Fatalf("source_id on the wire is %s, want the integer %d", req.Fields["source_id"], wantSourceID)
	}
	if req.Batch.SourceID != wantSourceID {
		t.Fatalf("source_id = %d, want the integer %d", req.Batch.SourceID, wantSourceID)
	}
	if !req.Batch.SentAt.Equal(h.clock.Now()) {
		t.Fatalf("sent_at = %s, want the tailer's clock %s", req.Batch.SentAt, h.clock.Now())
	}
	if req.Batch.Dropped != 0 {
		t.Fatalf("dropped = %d, want 0", req.Batch.Dropped)
	}
	if len(req.Batch.Lines) != len(seeded) {
		t.Fatalf("batch carries %d lines, want %d", len(req.Batch.Lines), len(seeded))
	}
	for i, line := range req.Lines {
		assertJSONKeys(t, line, "seq", "ts", "level", "message")
		if _, ok := line["offset"]; ok {
			t.Fatalf("line %d carries an offset key, which is agent-side metadata", i)
		}
		if got := req.Batch.Lines[i].Message; got != seeded[i] {
			t.Fatalf("line %d = %q, want the original line %q", i, got, seeded[i])
		}
		if got := req.Batch.Lines[i].Offset; got != 0 {
			t.Fatalf("line %d arrived with read offset %d: the offset is agent-side metadata", i, got)
		}
	}
}

// TestBatchRateLimitedPerHost covers the control plane's 60 log batches a minute
// per host (AAP §0.7.3). The allowance belongs to the host, so it is spent
// across every source on the agent rather than per source: within one batch
// interval only one batch leaves, whichever source asks first.
func TestBatchRateLimitedPerHost(t *testing.T) {
	h := newHarness(t, func(o *Options) {
		o.BatchInterval = time.Second
		o.MaxBatchLines = 1
	})
	dir := t.TempDir()
	app := testSourceNamed(t, dir, "7", "app.log")
	worker := testSourceNamed(t, dir, "8", "worker.log")
	writeCorpusLines(t, app.Path, 1, 2)
	writeCorpusLines(t, worker.Path, 101, 2)

	fApp := h.tailer.newFollower(app)
	fWorker := h.tailer.newFollower(worker)

	// Both sources have lines and both poll at the same instant.
	h.pollNow(fApp)
	h.pollNow(fWorker)
	if got := h.rec.count(); got != 1 {
		t.Fatalf("within one batch interval the host sent %d batches across two sources, want 1", got)
	}
	if got := h.rec.batchesFrom("7"); got != 1 {
		t.Fatalf("the first source sent %d batches, want 1", got)
	}
	if got := h.rec.batchesFrom("8"); got != 0 {
		t.Fatalf("the second source sent %d batches inside the interval, want 0", got)
	}

	// Polling again inside the same interval changes nothing.
	h.pollNow(fApp)
	h.pollNow(fWorker)
	if got := h.rec.count(); got != 1 {
		t.Fatalf("polling inside the interval raised the batch count to %d, want 1", got)
	}

	// Advancing the clock by one interval releases exactly one more batch.
	h.clock.Advance(time.Second)
	h.pollNow(fApp)
	h.pollNow(fWorker)
	if got := h.rec.count(); got != 2 {
		t.Fatalf("after one interval the host sent %d batches, want 2", got)
	}

	h.clock.Advance(time.Second)
	h.pollNow(fWorker)
	h.pollNow(fApp)
	if got := h.rec.count(); got != 3 {
		t.Fatalf("after two intervals the host sent %d batches, want 3", got)
	}
	if got := h.rec.batchesFrom("8"); got != 1 {
		t.Fatalf("the second source sent %d batches by the third interval, want 1", got)
	}

	h.clock.Advance(time.Second)
	h.pollNow(fWorker)
	if got := h.rec.count(); got != 4 {
		t.Fatalf("after three intervals the host sent %d batches, want 4", got)
	}
	if got := h.rec.batchesFrom("8"); got != 2 {
		t.Fatalf("the second source sent %d batches, want 2", got)
	}
}

// TestTransientFailureRetriesThroughBackoff covers the shared retry policy: a
// batch the control plane could not take goes back into the ring, the source
// waits the exponential delay with nothing shipped in the meantime, and the
// accepted batch carries each line exactly once.
//
// Attempts is the count of delays the backoff has produced, and an accepted
// batch resets it, so the count is observed between the failures and again after
// the success rather than at the end.
func TestTransientFailureRetriesThroughBackoff(t *testing.T) {
	h := newHarness(t, nil)
	h.rec.setStatuses(http.StatusInternalServerError, http.StatusInternalServerError, http.StatusAccepted)

	src := testSource(t, t.TempDir())
	seeded := writeCorpusLines(t, src.Path, 1, 3)
	f := h.tailer.newFollower(src)

	h.pollNow(f)
	if got := h.rec.count(); got != 1 {
		t.Fatalf("got %d requests after the first attempt, want 1", got)
	}
	if got := f.backoff.Attempts(); got != 1 {
		t.Fatalf("backoff attempts = %d after one failure, want 1", got)
	}
	if got := f.ring.len(); got != len(seeded) {
		t.Fatalf("ring holds %d lines after a 500, want %d put back", got, len(seeded))
	}

	// Nothing is shipped before the delay elapses.
	h.pollNow(f)
	if got := h.rec.count(); got != 1 {
		t.Fatalf("got %d requests inside the retry delay, want 1", got)
	}

	h.clock.Advance(pastBackoffDelay)
	h.pollNow(f)
	if got := h.rec.count(); got != 2 {
		t.Fatalf("got %d requests after the second attempt, want 2", got)
	}
	if got := f.backoff.Attempts(); got != 2 {
		t.Fatalf("backoff attempts = %d after two failures, want 2", got)
	}

	h.clock.Advance(pastBackoffDelay)
	h.pollNow(f)
	if got := h.rec.count(); got != 3 {
		t.Fatalf("got %d requests after the successful attempt, want 3", got)
	}
	if got := f.backoff.Attempts(); got != 0 {
		t.Fatalf("backoff attempts = %d after an accepted batch, want 0", got)
	}
	if got := f.ring.len(); got != 0 {
		t.Fatalf("ring holds %d lines after an accepted batch, want 0", got)
	}

	accepted := h.rec.accepted()
	if len(accepted) != 1 {
		t.Fatalf("got %d accepted batches, want 1", len(accepted))
	}
	assertSameMessages(t, seeded, messagesOf(accepted[0]))
	assertNoDuplicates(t, messagesOf(accepted[0]))
}

// TestRejectedBatchIsNotRetriedForever covers the rule that a request the
// control plane refused will be refused again: a permanent 4xx drops that batch,
// the source does not spin retrying it, and the lines written afterwards still
// ship.
func TestRejectedBatchIsNotRetriedForever(t *testing.T) {
	h := newHarness(t, nil)
	h.rec.setStatuses(http.StatusBadRequest, http.StatusAccepted)

	src := testSource(t, t.TempDir())
	rejected := writeCorpusLines(t, src.Path, 1, 3)
	f := h.tailer.newFollower(src)

	h.pollNow(f)
	if got := h.rec.count(); got != 1 {
		t.Fatalf("got %d requests, want 1", got)
	}
	if got := f.ring.len(); got != 0 {
		t.Fatalf("ring holds %d lines after a rejection, want 0", got)
	}
	if got := f.backoff.Attempts(); got != 0 {
		t.Fatalf("backoff attempts = %d after a rejection, want 0: a refused batch schedules no retry", got)
	}

	// Polling on with nothing new to read sends nothing more.
	for i := 0; i < 5; i++ {
		h.step(f)
	}
	if got := h.rec.count(); got != 1 {
		t.Fatalf("the rejected batch was retried: %d requests after 5 more polls", got)
	}

	// New lines still ship, and the rejected ones are not re-sent with them.
	later := writeCorpusLines(t, src.Path, 50, 2)
	h.step(f)
	if got := h.rec.count(); got != 2 {
		t.Fatalf("got %d requests after the next batch, want 2", got)
	}
	accepted := h.rec.accepted()
	if len(accepted) != 1 {
		t.Fatalf("got %d accepted batches, want 1", len(accepted))
	}
	if got := messagesOf(accepted[0]); !slices.Equal(got, later) {
		t.Fatalf("accepted batch carries %v, want only the lines written after the rejection %v", got, later)
	}
	for _, msg := range messagesOf(accepted[0]) {
		for _, refused := range rejected {
			if msg == refused {
				t.Fatalf("the rejected line %q was sent again", refused)
			}
		}
	}
}

// TestFailingResponseBodyIsNeverLogged covers the debug record of a failing
// response. A 422 validation envelope can echo fragments of the lines the agent
// has just submitted in its details, so the record carries the status and the
// envelope's code and bounded message only: no raw body and no details, because
// the agent's own log has to stay safe to paste (AAP §0.14.1). A failing body
// that is not that envelope — a proxy's HTML error page — is logged as the
// status alone.
func TestFailingResponseBodyIsNeverLogged(t *testing.T) {
	const echo = "card=4111111111111111 declined for customer 8812"

	t.Run("validation_envelope", func(t *testing.T) {
		const envelope = `{"error":{"code":"validation_error","message":"batch rejected",` +
			`"details":{"echo":"` + echo + `"}}}`

		logger := newRecordLogger()
		h := newHarness(t, func(o *Options) { o.Logger = logger.logger() })
		h.rec.setErrorBody(envelope)
		h.rec.setStatuses(http.StatusUnprocessableEntity, http.StatusAccepted)

		src := testSource(t, t.TempDir())
		writeCorpusLines(t, src.Path, 1, 2)
		f := h.tailer.newFollower(src)

		h.pollNow(f)

		rec, ok := logger.find(slog.LevelDebug, "tailer: log ingest response")
		if !ok {
			t.Fatalf("no debug record for a failing response; kept %q", logger.messages())
		}
		if got := rec.attrs["status"]; got != strconv.Itoa(http.StatusUnprocessableEntity) {
			t.Fatalf("the debug record names status %q, want %d", got, http.StatusUnprocessableEntity)
		}
		if got, ok := rec.attr("code"); !ok || got != "validation_error" {
			t.Fatalf("the debug record names code %q (present=%v), want %q", got, ok, "validation_error")
		}
		if got, ok := rec.attr("message"); !ok || got != "batch rejected" {
			t.Fatalf("the debug record names message %q (present=%v), want %q", got, ok, "batch rejected")
		}
		if got, ok := rec.attr("body"); ok {
			t.Fatalf("the debug record still carries the raw response body: %q", got)
		}

		// Neither the echoed payload nor the raw envelope reaches any record.
		logged := logger.text()
		for _, forbidden := range []string{echo, "4111111111111111", "details", `{"error"`} {
			if strings.Contains(logged, forbidden) {
				t.Fatalf("the agent log carries %q, which came from the failing response body:\n%s", forbidden, logged)
			}
		}
	})

	t.Run("not_an_error_envelope", func(t *testing.T) {
		const proxyPage = `<html><head><title>502 Bad Gateway</title></head><body>nginx</body></html>`

		logger := newRecordLogger()
		h := newHarness(t, func(o *Options) { o.Logger = logger.logger() })
		h.rec.setErrorBody(proxyPage)
		h.rec.setStatuses(http.StatusBadGateway, http.StatusAccepted)

		src := testSource(t, t.TempDir())
		writeCorpusLines(t, src.Path, 1, 1)
		f := h.tailer.newFollower(src)

		h.pollNow(f)

		rec, ok := logger.find(slog.LevelDebug, "tailer: log ingest response")
		if !ok {
			t.Fatalf("no debug record for a failing response; kept %q", logger.messages())
		}
		if got := rec.attrs["status"]; got != strconv.Itoa(http.StatusBadGateway) {
			t.Fatalf("the debug record names status %q, want %d", got, http.StatusBadGateway)
		}
		if len(rec.attrs) != 1 {
			t.Fatalf("a body that is not the error envelope left %v on the debug record, want the status alone", rec.attrs)
		}

		logged := logger.text()
		for _, forbidden := range []string{"Bad Gateway", "<html", "nginx"} {
			if strings.Contains(logged, forbidden) {
				t.Fatalf("the agent log carries %q, which came from the failing response body:\n%s", forbidden, logged)
			}
		}
	})
}

// TestMissingSourceLoggedAndRetried covers the source that does not exist yet:
// the warning is written once per transition rather than once per poll, the
// agent keeps polling, and it picks the file up and delivers its lines when the
// file appears. Neither Follow nor the poll seam treats the absent path as an
// error.
func TestMissingSourceLoggedAndRetried(t *testing.T) {
	const warnMsg = "tailer: log source is not readable; retrying"

	// The poll seam, driven directly, re-enters noteUnreadable's "already
	// warned" guard on every poll after the first: three polls of the absent
	// path must still leave exactly one warning, so a warning written per poll
	// fails here without depending on any timing.
	logger := newRecordLogger()
	h := newHarness(t, func(o *Options) {
		o.Logger = logger.logger()
		o.PollInterval = minPollInterval
	})
	src := testSource(t, t.TempDir())
	f := h.tailer.newFollower(src)
	for i := 0; i < 3; i++ {
		h.pollNow(f)
		if got := h.rec.count(); got != 0 {
			t.Fatalf("poll %d of the absent source shipped %d batches, want none", i+1, got)
		}
		if n := logger.count(slog.LevelWarn, warnMsg); n != 1 {
			t.Fatalf("after %d polls of the absent source the warning was logged %d times, want once per transition", i+1, n)
		}
	}

	seeded := writeCorpusLines(t, src.Path, 1, 3)
	h.deliver(f, len(seeded))
	if got := h.rec.acceptedMessages(); !slices.Equal(got, seeded) {
		t.Fatalf("delivered %v, want the %d lines written after the source appeared", got, len(seeded))
	}
	if n := logger.count(slog.LevelWarn, warnMsg); n != 1 {
		t.Fatalf("the missing source was logged %d times across the transition, want once", n)
	}

	// Follow's own loop does the same: it warns once, keeps polling while the
	// path is absent, picks the file up when it appears, and returns nil when
	// its context is cancelled.
	loopLogger := newRecordLogger()
	loop := newHarness(t, func(o *Options) {
		o.Logger = loopLogger.logger()
		o.PollInterval = minPollInterval
	})
	loopSrc := testSource(t, t.TempDir())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- loop.tailer.Follow(ctx, loopSrc) }()

	loopLogger.waitFor(t, warnMsg, waitLimit)

	loopLines := writeCorpusLines(t, loopSrc.Path, 1, 3)
	loop.rec.waitAccepted(t, len(loopLines), waitLimit)

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Follow returned %v, want nil when the context is cancelled", err)
		}
	case <-time.After(waitLimit):
		t.Fatal("Follow did not return after the context was cancelled")
	}

	if got := loop.rec.acceptedMessages(); !slices.Equal(got, loopLines) {
		t.Fatalf("delivered %v, want the %d lines written after the source appeared", got, len(loopLines))
	}
	if n := loopLogger.count(slog.LevelWarn, warnMsg); n != 1 {
		t.Fatalf("the missing source was logged %d times, want once per transition", n)
	}
}

// TestReadSinceBackfillDoesNotMovePositions covers the bounded backfill behind
// logs.read: it returns lines from a byte offset with 1-based ordinals and
// strictly increasing offsets, reports nothing at a clean end of file, and never
// touches the follower's stored positions.
func TestReadSinceBackfillDoesNotMovePositions(t *testing.T) {
	h := newHarness(t, nil)
	src := testSource(t, t.TempDir())
	seeded := writeCorpusLines(t, src.Path, 1, 10)

	all, err := h.tailer.ReadSince(h.ctx, src, 0, 0)
	if err != nil {
		t.Fatalf("ReadSince from 0: %v", err)
	}
	if len(all) != len(seeded) {
		t.Fatalf("ReadSince returned %d lines, want %d", len(all), len(seeded))
	}
	for i, line := range all {
		if line.Message != seeded[i] {
			t.Fatalf("line %d = %q, want %q", i, line.Message, seeded[i])
		}
		if line.Level != levelInfo {
			t.Fatalf("line %d has level %q, want %q", i, line.Level, levelInfo)
		}
		if line.Seq != int64(i+1) {
			t.Fatalf("line %d has seq %d, want %d", i, line.Seq, i+1)
		}
		if i > 0 && line.Offset <= all[i-1].Offset {
			t.Fatalf("offsets are not strictly increasing: %d follows %d", line.Offset, all[i-1].Offset)
		}
	}

	window, err := h.tailer.ReadSince(h.ctx, src, 0, 5)
	if err != nil {
		t.Fatalf("ReadSince window: %v", err)
	}
	if len(window) != 5 {
		t.Fatalf("ReadSince with maxLines=5 returned %d lines", len(window))
	}
	for i, line := range window {
		if line.Seq != int64(i+1) {
			t.Fatalf("window line %d has seq %d, want %d", i, line.Seq, i+1)
		}
		if line.Message != seeded[i] {
			t.Fatalf("window line %d = %q, want %q", i, line.Message, seeded[i])
		}
	}

	// The rest, from the sixth line's own offset.
	rest, err := h.tailer.ReadSince(h.ctx, src, all[5].Offset, 0)
	if err != nil {
		t.Fatalf("ReadSince from the sixth line: %v", err)
	}
	if len(rest) != len(seeded)-5 {
		t.Fatalf("ReadSince returned %d lines from the sixth, want %d", len(rest), len(seeded)-5)
	}
	for i, line := range rest {
		if line.Message != seeded[5+i] {
			t.Fatalf("rest line %d = %q, want %q", i, line.Message, seeded[5+i])
		}
		if line.Seq != int64(i+1) {
			t.Fatalf("rest line %d has seq %d, want a per-window ordinal of %d", i, line.Seq, i+1)
		}
	}

	// A clean end of file is (nil, nil), not an error.
	if beyond, err := h.tailer.ReadSince(h.ctx, src, fileSize(t, src.Path), 5); err != nil || beyond != nil {
		t.Fatalf("ReadSince at end of file returned %d lines and %v, want none and nil", len(beyond), err)
	}

	if got := len(h.tailer.Positions()); got != 0 {
		t.Fatalf("the backfill stored %d positions, want none", got)
	}
	if got := h.rec.count(); got != 0 {
		t.Fatalf("the backfill shipped %d batches, want none", got)
	}
}

// TestFollowReturnsNilOnCancelAndFlushesPositions covers the shutdown path: a
// cancelled context ends Follow with nil, the follower hands its last position
// to the store, and Close — the agent's one shutdown call — writes the positions
// file with the offset the source reached.
func TestFollowReturnsNilOnCancelAndFlushesPositions(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.PollInterval = minPollInterval })
	src := testSource(t, t.TempDir())
	seeded := writeCorpusLines(t, src.Path, 1, 3)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- h.tailer.Follow(ctx, src) }()

	h.rec.waitAccepted(t, len(seeded), waitLimit)

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Follow returned %v, want nil on cancellation", err)
		}
	case <-time.After(waitLimit):
		t.Fatal("Follow did not return after the context was cancelled")
	}

	if err := h.tailer.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	path := positionsPath(h.tailer.opts.StateDir)
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("positions file %s: %v", path, err)
	}
	stored := positionsReadFile(t, path)
	position, ok := stored[src.Path]
	if !ok {
		t.Fatalf("positions file holds %v, want an entry for %s", stored, src.Path)
	}
	if want := fileSize(t, src.Path); position.Offset != want {
		t.Fatalf("stored offset %d, want %d (everything the source delivered)", position.Offset, want)
	}
	if position.Inode == 0 || position.Device == 0 {
		t.Fatalf("stored position carries no file identity: %+v", position)
	}
}

// TestFollowReturnsNilWhenTheContextIsAlreadyDone covers the shutdown that beats
// the first poll: Follow returns nil without opening anything, so a source the
// agent never started following leaves no descriptor and no position behind.
func TestFollowReturnsNilWhenTheContextIsAlreadyDone(t *testing.T) {
	h := newHarness(t, nil)
	src := testSource(t, t.TempDir())
	writeCorpusLines(t, src.Path, 1, 2)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := h.tailer.Follow(ctx, src); err != nil {
		t.Fatalf("Follow with a cancelled context = %v, want nil", err)
	}
	if got := h.rec.count(); got != 0 {
		t.Fatalf("Follow shipped %d batches after the context was already cancelled", got)
	}
	if got := len(h.tailer.Positions()); got != 0 {
		t.Fatalf("Follow stored %d positions without following anything", got)
	}
}

// TestPositionsReturnsCopy covers the boundary of Tailer.Positions: the map it
// hands out is fresh, so no caller can rewrite the live store through it.
func TestPositionsReturnsCopy(t *testing.T) {
	h := newHarness(t, nil)
	src := testSource(t, t.TempDir())
	writeCorpusLines(t, src.Path, 1, 2)
	f := h.tailer.newFollower(src)
	h.step(f)

	first := h.tailer.Positions()
	if len(first) != 1 {
		t.Fatalf("Positions() returned %d entries, want 1", len(first))
	}
	position, ok := first[src.Path]
	if !ok {
		t.Fatalf("Positions() has no entry for %s: %v", src.Path, first)
	}
	if position.Offset == 0 {
		t.Fatalf("stored offset is 0 after %d bytes were delivered", fileSize(t, src.Path))
	}

	first[src.Path] = Position{Offset: 999}
	first[filepath.Join(t.TempDir(), "planted.log")] = Position{Offset: 7}

	second := h.tailer.Positions()
	if got, ok := second[src.Path]; !ok || got.Offset != position.Offset {
		t.Fatalf("the live store changed through the returned copy: %+v, want offset %d", got, position.Offset)
	}
	if len(second) != 1 {
		t.Fatalf("a path added to the copy appeared in the store: %v", second)
	}
}

// TestNewValidatesOptions covers the three options a Tailer cannot work
// without: New refuses each and says which one, rather than failing later on a
// nil parse or an unwritable state directory.
func TestNewValidatesOptions(t *testing.T) {
	stateDir := t.TempDir()
	blocker := filepath.Join(t.TempDir(), "blocked")
	positionsWriteFile(t, blocker, "not a directory")

	cases := []struct {
		name string
		opts Options
		want string
	}{
		{
			"url must be http or https",
			Options{BackendURL: "ftp://logs.invalid", HostID: testHostID, StateDir: stateDir},
			"http or https",
		},
		{
			"url must have a host",
			Options{BackendURL: "http://", HostID: testHostID, StateDir: stateDir},
			"has no host",
		},
		{
			"url must parse",
			Options{BackendURL: "://logs.invalid", HostID: testHostID, StateDir: stateDir},
			"backend URL",
		},
		{
			"host id is required",
			Options{BackendURL: "http://127.0.0.1:1", StateDir: stateDir},
			"host id is required",
		},
		{
			"state directory is required",
			Options{BackendURL: "http://127.0.0.1:1", HostID: testHostID, StateDir: "   "},
			"state directory is required",
		},
		{
			"state directory must be creatable",
			Options{BackendURL: "http://127.0.0.1:1", HostID: testHostID, StateDir: filepath.Join(blocker, "state")},
			"open positions store",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tl, err := New(tc.opts)
			if err == nil {
				t.Fatalf("New accepted %+v", tc.opts)
			}
			if tl != nil {
				t.Fatalf("New returned a tailer beside the error %v", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %q, want it to mention %q", err, tc.want)
			}
		})
	}
}

// TestClampPollInterval pins the bounds a configured poll interval is held to,
// which is what keeps a misconfigured source from spinning on stat or reading as
// a stalled view.
func TestClampPollInterval(t *testing.T) {
	cases := []struct {
		name string
		in   time.Duration
		want time.Duration
	}{
		{"zero selects the default", 0, defaultPollInterval},
		{"negative selects the default", -time.Second, defaultPollInterval},
		{"below the floor is raised", 10 * time.Millisecond, minPollInterval},
		{"inside the bounds is kept", 2 * time.Second, 2 * time.Second},
		{"above the ceiling is lowered", 30 * time.Second, maxPollInterval},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := clampPollInterval(tc.in); got != tc.want {
				t.Fatalf("clampPollInterval(%s) = %s, want %s", tc.in, got, tc.want)
			}
		})
	}
}

// TestNewFillsDefaults pins every bound New substitutes for a zero option, so a
// Tailer assembled from a partial Options literal behaves as documented.
func TestNewFillsDefaults(t *testing.T) {
	rec := newRecorder(t)
	clock := newFakeClock()
	tl := newTestTailer(t, rec.srv, clock)

	if got := tl.opts.PollInterval; got != defaultPollInterval {
		t.Fatalf("PollInterval = %s, want %s", got, defaultPollInterval)
	}
	if got := tl.opts.BatchInterval; got != defaultBatchInterval {
		t.Fatalf("BatchInterval = %s, want %s", got, defaultBatchInterval)
	}
	if got := tl.opts.MaxBatchLines; got != defaultMaxBatchLines {
		t.Fatalf("MaxBatchLines = %d, want %d", got, defaultMaxBatchLines)
	}
	if got := tl.opts.MaxLineBytes; got != defaultMaxLineBytes {
		t.Fatalf("MaxLineBytes = %d, want %d", got, defaultMaxLineBytes)
	}
	if got := tl.opts.RingLines; got != defaultRingLines {
		t.Fatalf("RingLines = %d, want %d", got, defaultRingLines)
	}
	if got, want := tl.logsURL, rec.srv.URL+"/api/v1/agent/logs"; got != want {
		t.Fatalf("logs URL = %q, want %q", got, want)
	}
	if tl.client == nil {
		t.Fatal("New left the HTTP client nil")
	}
	if got := tl.clock(); !got.Equal(clock.Now()) {
		t.Fatalf("clock() = %s, want the injected clock's %s", got, clock.Now())
	}
	if tl.log() == nil {
		t.Fatal("log() returned nil")
	}
	if _, err := os.Stat(tl.opts.StateDir); err != nil {
		t.Fatalf("New did not leave a state directory at %s: %v", tl.opts.StateDir, err)
	}
}

// TestRetryableResponsesAreRetried covers the outcomes that mean "not now": a
// throttled, unauthorised, server-failing or unexpected answer leaves the batch
// in the ring and retries it through the shared backoff, and the retry delivers
// each line exactly once.
func TestRetryableResponsesAreRetried(t *testing.T) {
	statuses := []int{
		http.StatusUnauthorized,
		http.StatusForbidden,
		http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusServiceUnavailable,
		http.StatusNotModified,
	}

	for _, status := range statuses {
		t.Run(fmt.Sprintf("status_%d", status), func(t *testing.T) {
			h := newHarness(t, nil)
			h.rec.setStatuses(status, http.StatusAccepted)

			src := testSource(t, t.TempDir())
			seeded := writeCorpusLines(t, src.Path, 1, 2)
			f := h.tailer.newFollower(src)

			h.pollNow(f)
			if got := h.rec.count(); got != 1 {
				t.Fatalf("got %d requests after a %d, want 1", got, status)
			}
			if got := f.ring.len(); got != len(seeded) {
				t.Fatalf("ring holds %d lines after a %d, want %d put back", got, status, len(seeded))
			}
			if got := f.backoff.Attempts(); got != 1 {
				t.Fatalf("backoff attempts = %d after a %d, want 1", got, status)
			}

			h.clock.Advance(pastBackoffDelay)
			h.pollNow(f)

			accepted := h.rec.accepted()
			if len(accepted) != 1 {
				t.Fatalf("got %d accepted batches after a %d, want 1", len(accepted), status)
			}
			assertSameMessages(t, seeded, messagesOf(accepted[0]))
			if got := f.ring.len(); got != 0 {
				t.Fatalf("ring holds %d lines after the retry was accepted, want 0", got)
			}
		})
	}
}

// TestTransportFailureIsRetriedThroughBackoff covers the outcome no HTTP status
// can express: the control plane is unreachable, so there is no response to
// script at all (AAP N3). A refused dial, a reset connection, a DNS failure and
// a timed-out attempt all reach no recorder, put the whole batch back in the
// ring, advance the backoff and send nothing again inside the delay; once the
// control plane answers, the retry delivers every line exactly once, leaves the
// ring empty and resets the backoff.
func TestTransportFailureIsRetriedThroughBackoff(t *testing.T) {
	causes := []struct {
		name string
		err  error
	}{
		{"refused_dial", &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}},
		{"connection_reset", &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}},
		{"dns_failure", &net.DNSError{Err: "no such host", Name: "control-plane.invalid", IsNotFound: true}},
		{"timeout", context.DeadlineExceeded},
	}

	for _, cause := range causes {
		t.Run(cause.name, func(t *testing.T) {
			var transport *scriptedTransport
			h := newHarness(t, func(o *Options) {
				transport = &scriptedTransport{
					base:     o.HTTPClient.Transport,
					failures: 1,
					err:      cause.err,
				}
				o.HTTPClient = &http.Client{Transport: transport}
			})

			src := testSource(t, t.TempDir())
			seeded := writeCorpusLines(t, src.Path, 1, 2)
			f := h.tailer.newFollower(src)

			h.pollNow(f)
			if got := transport.attemptCount(); got != 1 {
				t.Fatalf("the transport answered %d attempts after an unreachable control plane, want 1", got)
			}
			if got := h.rec.count(); got != 0 {
				t.Fatalf("the failed attempt delivered %d requests to the control plane, want 0", got)
			}
			if got := f.ring.len(); got != len(seeded) {
				t.Fatalf("ring holds %d lines after a transport failure, want %d put back", got, len(seeded))
			}
			assertSameMessages(t, seeded, ringMessages(f.ring))
			if got := f.backoff.Attempts(); got != 1 {
				t.Fatalf("backoff attempts = %d after a transport failure, want 1", got)
			}

			// Inside the retry delay nothing is attempted at all.
			h.pollNow(f)
			if got := transport.attemptCount(); got != 1 {
				t.Fatalf("a poll inside the retry delay made %d transport attempts, want 1", got)
			}

			h.clock.Advance(pastBackoffDelay)
			h.pollNow(f)

			accepted := h.rec.accepted()
			if len(accepted) != 1 {
				t.Fatalf("got %d accepted batches once the control plane answered, want 1", len(accepted))
			}
			assertSameMessages(t, seeded, messagesOf(accepted[0]))
			assertNoDuplicates(t, messagesOf(accepted[0]))
			if got := f.ring.len(); got != 0 {
				t.Fatalf("ring holds %d lines after the retry was accepted, want 0", got)
			}
			if got := f.backoff.Attempts(); got != 0 {
				t.Fatalf("backoff attempts = %d after an accepted batch, want 0", got)
			}
		})
	}
}

// TestTransportFailureRecordCarriesTheCause covers the record an undelivered
// batch leaves behind: it names the cause as well as the source, the line count,
// the attempt and the delay, so a refused dial, a TLS failure and a DNS failure
// are distinguishable in the agent's log. The cause is bounded and scrubbed of
// the agent token: a proxy that echoed the Authorization header is scrubbed out
// of the outbound-derived text before the bound is applied, so the credential
// cannot reach the record (AAP §0.14.1).
func TestTransportFailureRecordCarriesTheCause(t *testing.T) {
	const retryWarn = "tailer: log batch was not delivered; retrying"
	maxCause := errorCauseBytes + len(truncationMarker)

	t.Run("refused_dial", func(t *testing.T) {
		logger := newRecordLogger()
		h := newHarness(t, func(o *Options) {
			o.Logger = logger.logger()
			o.HTTPClient = &http.Client{Transport: &scriptedTransport{
				base:     o.HTTPClient.Transport,
				failures: 1,
				err:      &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED},
			}}
		})

		src := testSource(t, t.TempDir())
		writeCorpusLines(t, src.Path, 1, 2)
		f := h.tailer.newFollower(src)

		h.pollNow(f)

		rec, ok := logger.find(slog.LevelWarn, retryWarn)
		if !ok {
			t.Fatalf("no warn record for an undelivered batch; kept %q", logger.messages())
		}
		cause, ok := rec.attr("error")
		if !ok {
			t.Fatalf("the retry warning carries no error attribute: %v", rec.attrs)
		}
		if !strings.Contains(cause, "connection refused") {
			t.Fatalf("the retry warning's error attribute is %q, want the refused dial's cause", cause)
		}
		if len(cause) > maxCause {
			t.Fatalf("the error attribute is %d bytes, want at most %d: %q", len(cause), maxCause, cause)
		}
		if strings.Contains(cause, testToken) {
			t.Fatalf("the retry warning's error attribute carried the agent token: %q", cause)
		}
		if got := rec.attrs["source"]; got != testSourceID {
			t.Fatalf("the retry warning names source %q, want %q", got, testSourceID)
		}
		if got := rec.attrs["lines"]; got != "2" {
			t.Fatalf("the retry warning names %q lines, want 2", got)
		}
		if got := rec.attrs["attempt"]; got != "1" {
			t.Fatalf("the retry warning names attempt %q, want 1", got)
		}
	})

	t.Run("long_cause_is_bounded", func(t *testing.T) {
		longCause := "tls: " + strings.Repeat("handshake-failure-detail ", 200)
		logger := newRecordLogger()
		h := newHarness(t, func(o *Options) {
			o.Logger = logger.logger()
			o.HTTPClient = &http.Client{Transport: &scriptedTransport{
				base:     o.HTTPClient.Transport,
				failures: 1,
				err:      errors.New(longCause),
			}}
		})

		src := testSource(t, t.TempDir())
		writeCorpusLines(t, src.Path, 1, 1)
		f := h.tailer.newFollower(src)

		h.pollNow(f)

		rec, ok := logger.find(slog.LevelWarn, retryWarn)
		if !ok {
			t.Fatalf("no warn record for an undelivered batch; kept %q", logger.messages())
		}
		cause, ok := rec.attr("error")
		if !ok {
			t.Fatalf("the retry warning carries no error attribute: %v", rec.attrs)
		}
		if len(cause) > maxCause {
			t.Fatalf("a %d-byte transport error produced a %d-byte attribute, want at most %d",
				len(longCause), len(cause), maxCause)
		}
		if !strings.HasSuffix(cause, truncationMarker) {
			t.Fatalf("a bounded cause does not end with the truncation marker: %q", cause)
		}
		if !strings.Contains(cause, "tls: handshake-failure-detail") {
			t.Fatalf("the bounded cause does not carry the error text: %q", cause)
		}
	})
}

// straddleToken assembles a token shaped like the control plane's — 32 random
// bytes rendered by token_urlsafe, around 43 characters — so a case can place a
// credential across a bound. It is built from parts rather than written as one
// literal, and its leading characters ("agent-token-") are distinctive enough
// that finding them in a log is finding the credential.
func straddleToken() string {
	return "agent-" + "token-" + strings.Repeat("0123456789", 4)
}

// TestOutboundDerivedTextIsScrubbedOfTheToken covers the one class of secret a
// transport error or a failing response can repeat: the agent token the tailer
// itself sent in the Authorization header. A reverse proxy that echoes the
// header, or a control-plane message that quotes it, puts the host's whole
// identity into text the tailer logs, so the tailer applies the reporter's own
// scrub (reporter.RedactToken) to every outbound-derived string. The scrub runs
// before the bound: a cut applied first would truncate the token mid-value, so
// it would no longer match the whole-token scrub and its leading characters
// would survive in the record (AAP §0.14.1: agent logs are always safe to
// paste).
func TestOutboundDerivedTextIsScrubbedOfTheToken(t *testing.T) {
	const (
		retryWarn   = "tailer: log batch was not delivered; retrying"
		ingestDebug = "tailer: log ingest response"
		redacted    = "[redacted]"
	)
	maxCause := errorCauseBytes + len(truncationMarker)
	maxMessage := errorMessageBytes + len(truncationMarker)

	// assertScrubbed fails when any record the logger kept carries the token or
	// its leading characters, which is what a bound applied before the scrub
	// leaves behind in the record.
	assertScrubbed := func(t *testing.T, logger *recordLogger, token string) {
		t.Helper()
		logged := logger.text()
		for _, forbidden := range []string{token, token[:len(token)/2], token[:8]} {
			if strings.Contains(logged, forbidden) {
				t.Fatalf("the agent log carries the credential fragment %q:\n%s", forbidden, logged)
			}
		}
	}

	t.Run("transport_cause_carrying_the_token_is_scrubbed", func(t *testing.T) {
		logger := newRecordLogger()
		h := newHarness(t, func(o *Options) {
			o.Logger = logger.logger()
			o.HTTPClient = &http.Client{Transport: &scriptedTransport{
				base:     o.HTTPClient.Transport,
				failures: 1,
				err:      errors.New("proxy echoed header: Authorization: Bearer " + testToken),
			}}
		})

		src := testSource(t, t.TempDir())
		writeCorpusLines(t, src.Path, 1, 1)
		f := h.tailer.newFollower(src)

		h.pollNow(f)

		rec, ok := logger.find(slog.LevelWarn, retryWarn)
		if !ok {
			t.Fatalf("no warn record for an undelivered batch; kept %q", logger.messages())
		}
		cause, ok := rec.attr("error")
		if !ok {
			t.Fatalf("the retry warning carries no error attribute: %v", rec.attrs)
		}
		if !strings.Contains(cause, "Authorization: Bearer "+redacted) {
			t.Fatalf("the retry warning's error attribute is %q, want the token replaced by %s", cause, redacted)
		}
		if len(cause) > maxCause {
			t.Fatalf("the error attribute is %d bytes, want at most %d: %q", len(cause), maxCause, cause)
		}
		assertScrubbed(t, logger, testToken)
	})

	t.Run("transport_cause_token_across_the_bound_is_scrubbed", func(t *testing.T) {
		token := straddleToken()
		logger := newRecordLogger()
		h := newHarness(t, func(o *Options) {
			o.Logger = logger.logger()
			o.Token = token
		})

		// http.Client renders the transport cause as `Post "<url>": <cause>`, so
		// the cause is padded until the token begins where the replacement ends
		// the 200-byte bound: a bound applied first would cut the token inside
		// the credential and leave its leading characters in the record.
		rendered := fmt.Sprintf("Post %q: ", h.tailer.logsURL)
		pad := errorCauseBytes - len(redacted) - len(rendered)
		if pad < 0 {
			t.Fatalf("the rendered transport prefix is %d bytes, too long to place a token across the %d-byte bound",
				len(rendered), errorCauseBytes)
		}
		h.tailer.client.Transport = &scriptedTransport{
			base:     h.tailer.client.Transport,
			failures: 1,
			err:      errors.New(strings.Repeat("a", pad) + token + strings.Repeat("b", 64)),
		}

		src := testSource(t, t.TempDir())
		writeCorpusLines(t, src.Path, 1, 1)
		f := h.tailer.newFollower(src)

		h.pollNow(f)

		rec, ok := logger.find(slog.LevelWarn, retryWarn)
		if !ok {
			t.Fatalf("no warn record for an undelivered batch; kept %q", logger.messages())
		}
		cause, ok := rec.attr("error")
		if !ok {
			t.Fatalf("the retry warning carries no error attribute: %v", rec.attrs)
		}
		if !strings.Contains(cause, redacted) {
			t.Fatalf("a token across the %d-byte bound produced %q, want it scrubbed to %s",
				errorCauseBytes, cause, redacted)
		}
		if !strings.HasSuffix(cause, truncationMarker) {
			t.Fatalf("the bounded cause does not end with the truncation marker: %q", cause)
		}
		if len(cause) > maxCause {
			t.Fatalf("the error attribute is %d bytes, want at most %d: %q", len(cause), maxCause, cause)
		}
		assertScrubbed(t, logger, token)
	})

	t.Run("envelope_message_echoing_the_token_is_scrubbed", func(t *testing.T) {
		const want = "Bearer " + redacted + " was rejected by the proxy"
		envelope := `{"error":{"code":"bad_gateway","message":"Bearer ` + testToken +
			` was rejected by the proxy"}}`

		logger := newRecordLogger()
		h := newHarness(t, func(o *Options) { o.Logger = logger.logger() })
		h.rec.setErrorBody(envelope)
		h.rec.setStatuses(http.StatusBadGateway, http.StatusAccepted)

		src := testSource(t, t.TempDir())
		writeCorpusLines(t, src.Path, 1, 1)
		f := h.tailer.newFollower(src)

		h.pollNow(f)

		rec, ok := logger.find(slog.LevelDebug, ingestDebug)
		if !ok {
			t.Fatalf("no debug record for a failing response; kept %q", logger.messages())
		}
		if message, ok := rec.attr("message"); !ok || message != want {
			t.Fatalf("the debug record names message %q (present=%v), want %q", message, ok, want)
		}
		assertScrubbed(t, logger, testToken)
	})

	t.Run("long_envelope_message_is_scrubbed_and_bounded", func(t *testing.T) {
		message := "Bearer " + testToken + " " + strings.Repeat("rejected-batch-detail ", 20)
		envelope := fmt.Sprintf(`{"error":{"code":"validation_error","message":%q}}`, message)

		logger := newRecordLogger()
		h := newHarness(t, func(o *Options) { o.Logger = logger.logger() })
		h.rec.setErrorBody(envelope)
		h.rec.setStatuses(http.StatusUnprocessableEntity, http.StatusAccepted)

		src := testSource(t, t.TempDir())
		writeCorpusLines(t, src.Path, 1, 1)
		f := h.tailer.newFollower(src)

		h.pollNow(f)

		rec, ok := logger.find(slog.LevelDebug, ingestDebug)
		if !ok {
			t.Fatalf("no debug record for a failing response; kept %q", logger.messages())
		}
		got, ok := rec.attr("message")
		if !ok {
			t.Fatalf("the debug record carries no message attribute: %v", rec.attrs)
		}
		if !strings.HasPrefix(got, "Bearer "+redacted+" rejected-batch-detail") {
			t.Fatalf("the debug record's message = %q, want the token scrubbed to %s", got, redacted)
		}
		if len(got) > maxMessage || !strings.HasSuffix(got, truncationMarker) {
			t.Fatalf("the message attribute is %d bytes (:%q), want at most %d and the truncation marker",
				len(got), got, maxMessage)
		}
		assertScrubbed(t, logger, testToken)
	})

	t.Run("envelope_message_token_across_the_bound_is_scrubbed", func(t *testing.T) {
		token := straddleToken()
		message := strings.Repeat("m", errorMessageBytes-len(redacted)) + token + strings.Repeat("z", 64)
		envelope := fmt.Sprintf(`{"error":{"code":"validation_error","message":%q}}`, message)

		logger := newRecordLogger()
		h := newHarness(t, func(o *Options) {
			o.Logger = logger.logger()
			o.Token = token
		})
		h.rec.setErrorBody(envelope)
		h.rec.setStatuses(http.StatusUnprocessableEntity, http.StatusAccepted)

		src := testSource(t, t.TempDir())
		writeCorpusLines(t, src.Path, 1, 1)
		f := h.tailer.newFollower(src)

		h.pollNow(f)

		rec, ok := logger.find(slog.LevelDebug, ingestDebug)
		if !ok {
			t.Fatalf("no debug record for a failing response; kept %q", logger.messages())
		}
		got, ok := rec.attr("message")
		if !ok {
			t.Fatalf("the debug record carries no message attribute: %v", rec.attrs)
		}
		if !strings.Contains(got, redacted) {
			t.Fatalf("a token across the %d-byte bound produced %q, want it scrubbed to %s",
				errorMessageBytes, got, redacted)
		}
		if len(got) > maxMessage || !strings.HasSuffix(got, truncationMarker) {
			t.Fatalf("the message attribute is %d bytes (:%q), want at most %d and the truncation marker",
				len(got), got, maxMessage)
		}
		assertScrubbed(t, logger, token)
	})

	t.Run("envelope_code_carrying_the_token_is_scrubbed", func(t *testing.T) {
		const want = redacted + "_rejected"
		envelope := `{"error":{"code":"` + testToken + `_rejected","message":"bad batch"}}`

		logger := newRecordLogger()
		h := newHarness(t, func(o *Options) { o.Logger = logger.logger() })
		h.rec.setErrorBody(envelope)
		h.rec.setStatuses(http.StatusUnprocessableEntity, http.StatusAccepted)

		src := testSource(t, t.TempDir())
		writeCorpusLines(t, src.Path, 1, 1)
		f := h.tailer.newFollower(src)

		h.pollNow(f)

		rec, ok := logger.find(slog.LevelDebug, ingestDebug)
		if !ok {
			t.Fatalf("no debug record for a failing response; kept %q", logger.messages())
		}
		if code, ok := rec.attr("code"); !ok || code != want {
			t.Fatalf("the debug record names code %q (present=%v), want %q", code, ok, want)
		}
		assertScrubbed(t, logger, testToken)
	})
}

// TestUnauthorizedBatchIsLoggedOncePerTransition covers the loud record a refused
// agent token deserves: one error per transition rather than one per batch, with
// the repeat kept at debug so a long outage cannot flood the agent's log.
func TestUnauthorizedBatchIsLoggedOncePerTransition(t *testing.T) {
	logger := newRecordLogger()
	h := newHarness(t, func(o *Options) { o.Logger = logger.logger() })
	h.rec.setStatuses(http.StatusUnauthorized, http.StatusUnauthorized, http.StatusAccepted)

	src := testSource(t, t.TempDir())
	seeded := writeCorpusLines(t, src.Path, 1, 2)
	f := h.tailer.newFollower(src)

	h.pollNow(f)
	h.clock.Advance(pastBackoffDelay)
	h.pollNow(f)
	h.clock.Advance(pastBackoffDelay)
	h.pollNow(f)

	if got := logger.count(slog.LevelError, "refused this host's agent credentials"); got != 1 {
		t.Fatalf("a rejected token produced %d error records, want 1: %q", got, logger.messages())
	}
	if got := logger.count(slog.LevelDebug, "still refused as unauthorized"); got != 1 {
		t.Fatalf("the repeat refusal produced %d debug records, want 1: %q", got, logger.messages())
	}
	if got := h.rec.acceptedMessages(); !slices.Equal(got, seeded) {
		t.Fatalf("delivered %v, want %v", got, seeded)
	}
	if got := f.backoff.Attempts(); got != 0 {
		t.Fatalf("backoff attempts = %d after an accepted batch, want 0", got)
	}
}

// TestGuardRefusalIsLoggedOncePerTransition covers the record a source refused by
// the allowed_roots guard produces through the poll seam: an error the first
// time, debug for the repeats, and nothing read or shipped.
func TestGuardRefusalIsLoggedOncePerTransition(t *testing.T) {
	logger := newRecordLogger()
	h := newHarness(t, func(o *Options) { o.Logger = logger.logger() })

	base := t.TempDir()
	allowed := filepath.Join(base, "allowed")
	secret := filepath.Join(base, "secret")
	mkdirAll(t, allowed)
	mkdirAll(t, secret)
	secretFile := filepath.Join(secret, "app.log")
	appendRaw(t, secretFile, terminated([]string{corpusLine(1)})...)

	src := Source{ID: testSourceID, Path: secretFile, AllowedRoots: []string{allowed}}
	f := h.tailer.newFollower(src)

	err := h.tailer.poll(h.ctx, f)
	if !errors.Is(err, errSourceNotAllowed) {
		t.Fatalf("poll returned %v, want an error matching errSourceNotAllowed", err)
	}
	h.tailer.logPollError(f, err)
	h.tailer.logPollError(f, err)

	if got := logger.count(slog.LevelError, "refused by the allowed_roots guard"); got != 1 {
		t.Fatalf("a refused source produced %d error records, want 1: %q", got, logger.messages())
	}
	if got := logger.count(slog.LevelDebug, "still refused by the allowed_roots guard"); got != 1 {
		t.Fatalf("the repeat refusal produced %d debug records, want 1: %q", got, logger.messages())
	}
	if got := h.rec.count(); got != 0 {
		t.Fatalf("a refused source shipped %d batches, want 0", got)
	}
	if got := len(h.tailer.Positions()); got != 0 {
		t.Fatalf("a refused source stored %d positions, want 0", got)
	}
}

// TestDirectorySourceIsRefusedWithAnErrorRecord covers a source whose path
// names a directory: the allowed_roots guard accepts a path inside its roots
// and says nothing about what sits there, so the guarded open's own type check
// refuses it with errSourceInvalid. The first refusal is an error record
// saying the source is not followable — not the guard's message, which names
// the wrong cause — the repeats are debug records, and nothing is read,
// shipped or persisted. A source that recovers and is refused again is a new
// transition and reports it, which is what clearing the refusal flag on a
// successful open is for.
func TestDirectorySourceIsRefusedWithAnErrorRecord(t *testing.T) {
	const errorMsg = "tailer: log source is not followable"
	const debugMsg = "tailer: log source is still not followable"

	logger := newRecordLogger()
	h := newHarness(t, func(o *Options) {
		o.Logger = logger.logger()
		o.PollInterval = minPollInterval
	})

	dir := t.TempDir()
	dirPath := filepath.Join(dir, "logs")
	mkdirAll(t, dirPath)
	// Created now, while the file this test is about to write holds its own
	// inode, so renaming it over the source path later cannot reuse that inode
	// and be taken for the same file.
	replacement := filepath.Join(dir, "replacement")
	mkdirAll(t, replacement)
	src := Source{ID: testSourceID, Path: dirPath, AllowedRoots: []string{dir}}
	f := h.tailer.newFollower(src)

	for i := 0; i < 3; i++ {
		err := h.tailer.poll(h.ctx, f)
		if !errors.Is(err, errSourceInvalid) {
			t.Fatalf("poll %d over a directory = %v, want an error matching errSourceInvalid", i+1, err)
		}
		h.tailer.logPollError(f, err)
		if got := h.rec.count(); got != 0 {
			t.Fatalf("poll %d over a directory shipped %d batches, want none", i+1, got)
		}
		if got := logger.count(slog.LevelError, errorMsg); got != 1 {
			t.Fatalf("after %d polls over a directory the error record was logged %d times, want once per transition: %q",
				i+1, got, logger.messages())
		}
	}
	if got := logger.count(slog.LevelDebug, debugMsg); got != 2 {
		t.Fatalf("the two repeat polls produced %d debug records, want 2: %q", got, logger.messages())
	}
	if got := logger.count(slog.LevelError, "allowed_roots guard"); got != 0 {
		t.Fatalf("a directory source produced %d guard-refusal records, want 0: %q", got, logger.messages())
	}
	if got := len(h.tailer.Positions()); got != 0 {
		t.Fatalf("a directory source stored %d positions, want 0", got)
	}

	// The operator replaces the directory with the file the source was meant
	// to follow: the source opens — clearing the refusal transition — and its
	// lines ship.
	if err := os.Remove(dirPath); err != nil {
		t.Fatalf("remove %s: %v", dirPath, err)
	}
	seeded := writeCorpusLines(t, src.Path, 1, 3)
	h.deliver(f, len(seeded))
	if got := h.rec.acceptedMessages(); !slices.Equal(got, seeded) {
		t.Fatalf("delivered %v, want %v", got, seeded)
	}

	// A second refusal — the file replaced by a directory — is a new
	// transition, so the error record is written again.
	if err := os.Remove(src.Path); err != nil {
		t.Fatalf("remove %s: %v", src.Path, err)
	}
	if err := os.Rename(replacement, src.Path); err != nil {
		t.Fatalf("rename %s to %s: %v", replacement, src.Path, err)
	}
	err := h.tailer.poll(h.ctx, f)
	if !errors.Is(err, errSourceInvalid) {
		t.Fatalf("poll after the file became a directory = %v, want an error matching errSourceInvalid", err)
	}
	h.tailer.logPollError(f, err)
	if got := logger.count(slog.LevelError, errorMsg); got != 2 {
		t.Fatalf("after the second refusal the error record was logged %d times, want 2: %q", got, logger.messages())
	}
}

// TestFollowOverADirectoryLogsAnErrorAndShipsNothing covers the same refusal
// through Follow's own loop: the error record is written once per transition
// rather than once per poll, the follower keeps polling without reading a
// byte, no batch and no position is ever produced, and Follow returns nil when
// its context is cancelled.
func TestFollowOverADirectoryLogsAnErrorAndShipsNothing(t *testing.T) {
	const errorMsg = "tailer: log source is not followable"

	logger := newRecordLogger()
	h := newHarness(t, func(o *Options) {
		o.Logger = logger.logger()
		o.PollInterval = minPollInterval
	})

	dir := t.TempDir()
	dirPath := filepath.Join(dir, "logs")
	mkdirAll(t, dirPath)
	src := Source{ID: testSourceID, Path: dirPath, AllowedRoots: []string{dir}}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- h.tailer.Follow(ctx, src) }()

	logger.waitFor(t, errorMsg, waitLimit)
	logger.waitFor(t, "still not followable", waitLimit)

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Follow returned %v, want nil when the context is cancelled", err)
		}
	case <-time.After(waitLimit):
		t.Fatal("Follow did not return after the context was cancelled")
	}

	if got := logger.count(slog.LevelError, errorMsg); got != 1 {
		t.Fatalf("Follow over a directory logged %d error records, want 1: %q", got, logger.messages())
	}
	if got := h.rec.count(); got != 0 {
		t.Fatalf("Follow over a directory shipped %d batches, want 0", got)
	}
	if got := len(h.tailer.Positions()); got != 0 {
		t.Fatalf("Follow over a directory stored %d positions, want 0", got)
	}
}

// TestSymlinkPlantedAfterValidationIsRefused covers the attack the per-open
// check exists for (AAP §0.4.3): a path that was inside its allowed_roots when
// the source was validated is replaced by a symlink pointing out of them. The
// guard runs on every open, so the loop refuses the path, says so once, and
// never ships a byte of the file it now names.
func TestSymlinkPlantedAfterValidationIsRefused(t *testing.T) {
	logger := newRecordLogger()
	h := newHarness(t, func(o *Options) {
		o.Logger = logger.logger()
		o.PollInterval = minPollInterval
	})

	base := t.TempDir()
	allowed := filepath.Join(base, "allowed")
	secret := filepath.Join(base, "secret")
	mkdirAll(t, allowed)
	mkdirAll(t, secret)

	src := Source{ID: testSourceID, Path: filepath.Join(allowed, "app.log"), AllowedRoots: []string{allowed}}
	seeded := writeCorpusLines(t, src.Path, 1, 2)
	secretFile := filepath.Join(secret, "app.log")
	writeCorpusLines(t, secretFile, 900, 2)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- h.tailer.Follow(ctx, src) }()

	h.rec.waitAccepted(t, len(seeded), waitLimit)

	// The path is swapped for a symlink out of the allowed roots while the
	// follower holds the descriptor it opened earlier.
	if err := os.Remove(src.Path); err != nil {
		t.Fatalf("remove %s: %v", src.Path, err)
	}
	if err := os.Symlink(secretFile, src.Path); err != nil {
		t.Fatalf("symlink %s: %v", src.Path, err)
	}

	logger.waitFor(t, "refused by the allowed_roots guard", waitLimit)
	// A second refused poll proves the loop kept the refusal rather than reading
	// the file the link names.
	logger.waitFor(t, "still refused by the allowed_roots guard", waitLimit)

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Follow returned %v, want nil when the context is cancelled", err)
		}
	case <-time.After(waitLimit):
		t.Fatal("Follow did not return after the context was cancelled")
	}

	if got := h.rec.acceptedMessages(); !slices.Equal(got, seeded) {
		t.Fatalf("delivered %v, want only the lines read before the symlink was planted %v", got, seeded)
	}
}

// TestOversizedUnterminatedLineIsStoppedAtTheCap covers the writer that never
// terminates a line: once the held bytes pass the cap the line is emitted
// truncated and the position advances, so memory stays bounded and the file
// keeps being followed instead of stalling on a byte that never arrives.
func TestOversizedUnterminatedLineIsStoppedAtTheCap(t *testing.T) {
	const maxLineBytes = 32

	h := newHarness(t, func(o *Options) { o.MaxLineBytes = maxLineBytes })
	src := testSource(t, t.TempDir())
	f := h.tailer.newFollower(src)

	unterminated := corpusLine(1) + " " + strings.Repeat("y", 200)
	appendRaw(t, src.Path, unterminated)

	h.step(f)

	delivered := h.rec.acceptedMessages()
	if len(delivered) != 1 {
		t.Fatalf("an unterminated line past the cap produced %d lines, want 1", len(delivered))
	}
	if want := unterminated[:maxLineBytes] + truncationMarker; delivered[0] != want {
		t.Fatalf("delivered %q, want the capped line %q", delivered[0], want)
	}
	if got, want := h.tailer.Positions()[src.Path].Offset, int64(len(unterminated)); got != want {
		t.Fatalf("stored offset %d after the capped line, want %d", got, want)
	}
}

// TestShrinkWithinPartialLineResumesAfterTheLastCompleteLine covers a file that
// shrinks into the bytes held for a line still being assembled: those bytes are
// gone, so the partial is dropped and reading resumes just past the last
// complete line rather than at an offset that no longer means anything.
func TestShrinkWithinPartialLineResumesAfterTheLastCompleteLine(t *testing.T) {
	h := newHarness(t, nil)
	src := testSource(t, t.TempDir())
	f := h.tailer.newFollower(src)

	first := corpusLine(1)
	appendRaw(t, src.Path, first+"\n"+"ab")

	h.step(f)
	if got := h.rec.acceptedMessages(); len(got) != 1 || got[0] != first {
		t.Fatalf("delivered %v, want only the complete line %q", got, first)
	}
	offset := h.tailer.Positions()[src.Path].Offset
	if want := int64(len(first) + 1); offset != want {
		t.Fatalf("stored offset %d, want %d (just past the complete line)", offset, want)
	}

	// One of the two partial bytes is lost: the file is now shorter than the
	// offset plus the bytes held for the incomplete line.
	if err := os.Truncate(src.Path, offset+1); err != nil {
		t.Fatalf("truncate %s: %v", src.Path, err)
	}
	h.step(f)
	if got := h.rec.acceptedMessages(); len(got) != 1 {
		t.Fatalf("the shrink produced %d delivered lines, want the single complete line", len(got))
	}

	// The rest of a line written from the surviving byte arrives as one line.
	appendRaw(t, src.Path, "bc\n")
	h.step(f)

	delivered := h.rec.acceptedMessages()
	if len(delivered) != 2 {
		t.Fatalf("delivered %v, want the complete line and the one assembled after the shrink", delivered)
	}
	if delivered[1] != "abc" {
		t.Fatalf("line assembled after the shrink = %q, want %q", delivered[1], "abc")
	}
	if got, want := h.tailer.Positions()[src.Path].Offset, fileSize(t, src.Path); got != want {
		t.Fatalf("stored offset %d, want %d", got, want)
	}
}

// TestCRLFLineIsShippedWithoutCarriageReturn covers the line ending the Windows
// logs of a monitored host use: the carriage return is dropped and the rest of
// the line travels untouched.
func TestCRLFLineIsShippedWithoutCarriageReturn(t *testing.T) {
	h := newHarness(t, nil)
	src := testSource(t, t.TempDir())
	f := h.tailer.newFollower(src)

	line := corpusLine(1)
	appendRaw(t, src.Path, line+"\r\n")

	h.step(f)

	delivered := h.rec.acceptedMessages()
	if len(delivered) != 1 {
		t.Fatalf("delivered %d lines, want 1", len(delivered))
	}
	if delivered[0] != line {
		t.Fatalf("delivered %q, want %q without the carriage return", delivered[0], line)
	}
	if got, want := h.tailer.Positions()[src.Path].Offset, fileSize(t, src.Path); got != want {
		t.Fatalf("stored offset %d, want %d", got, want)
	}
}

// TestReadSinceEdgeCases covers the backfill's own boundaries: a missing file is
// an error, a negative offset reads from the start, a line count past the
// ceiling is clamped, a cancelled context stops the read, and a line past the
// cap is returned truncated rather than stalling the window.
func TestReadSinceEdgeCases(t *testing.T) {
	h := newHarness(t, nil)
	dir := t.TempDir()
	src := testSource(t, dir)
	seeded := writeCorpusLines(t, src.Path, 1, 3)

	missing := Source{ID: "missing", Path: filepath.Join(dir, "absent.log"), AllowedRoots: []string{dir}}
	if _, err := h.tailer.ReadSince(h.ctx, missing, 0, 5); err == nil {
		t.Fatal("ReadSince on a missing file returned no error")
	}

	lines, err := h.tailer.ReadSince(h.ctx, src, -1, 1<<20)
	if err != nil {
		t.Fatalf("ReadSince with a negative offset: %v", err)
	}
	if len(lines) != len(seeded) {
		t.Fatalf("ReadSince returned %d lines, want %d", len(lines), len(seeded))
	}
	if lines[0].Message != seeded[0] || lines[0].Offset != 0 {
		t.Fatalf("the first line is %q at offset %d, want the file's first line at 0", lines[0].Message, lines[0].Offset)
	}

	ctx, cancel := context.WithCancel(h.ctx)
	cancel()
	if _, err := h.tailer.ReadSince(ctx, src, 0, 2); err == nil {
		t.Fatal("ReadSince ignored a cancelled context")
	}

	long := Source{ID: "long", Path: filepath.Join(dir, "long.log"), AllowedRoots: []string{dir}}
	unterminated := corpusLine(1) + " " + strings.Repeat("z", defaultMaxLineBytes+512)
	appendRaw(t, long.Path, unterminated)
	truncated, err := h.tailer.ReadSince(h.ctx, long, 0, 0)
	if err != nil {
		t.Fatalf("ReadSince on an oversized line: %v", err)
	}
	if len(truncated) != 1 {
		t.Fatalf("ReadSince returned %d lines for one oversized line, want 1", len(truncated))
	}
	if !strings.HasSuffix(truncated[0].Message, truncationMarker) {
		t.Fatalf("the truncated line does not end with the marker %q", truncationMarker)
	}
}

// TestValidateSourceRejects covers the definitions the agent can never follow,
// each with the sentinel class a caller asserts with errors.Is.
func TestValidateSourceRejects(t *testing.T) {
	dir := t.TempDir()
	cases := []struct {
		name string
		src  Source
		want error
	}{
		{"no id", Source{Path: filepath.Join(dir, "app.log"), AllowedRoots: []string{dir}}, errSourceInvalid},
		{"non-numeric id", Source{ID: "app", Path: filepath.Join(dir, "app.log"), AllowedRoots: []string{dir}}, errSourceInvalid},
		{"non-positive id", Source{ID: "0", Path: filepath.Join(dir, "app.log"), AllowedRoots: []string{dir}}, errSourceInvalid},
		{"no path", Source{ID: testSourceID, AllowedRoots: []string{dir}}, errSourceInvalid},
		{"relative path", Source{ID: testSourceID, Path: "app.log", AllowedRoots: []string{dir}}, errSourceInvalid},
		{"no allowed roots", Source{ID: testSourceID, Path: filepath.Join(dir, "app.log")}, errSourceNotAllowed},
		{
			"relative allowed root",
			Source{ID: testSourceID, Path: filepath.Join(dir, "app.log"), AllowedRoots: []string{"logs"}},
			errSourceInvalid,
		},
		{
			"a root that cleans elsewhere does not admit the source",
			Source{ID: testSourceID, Path: filepath.Join(dir, "app.log"), AllowedRoots: []string{dir + "/../elsewhere"}},
			errSourceNotAllowed,
		},
		{
			"path escaping its root",
			Source{ID: testSourceID, Path: filepath.Join(dir, "..", "elsewhere", "app.log"), AllowedRoots: []string{dir}},
			errSourceNotAllowed,
		},
		{
			"sibling sharing the root's name as a prefix",
			Source{ID: testSourceID, Path: dir + "-evil/app.log", AllowedRoots: []string{dir}},
			errSourceNotAllowed,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateSource(tc.src); !errors.Is(err, tc.want) {
				t.Fatalf("validateSource = %v, want an error matching %v", err, tc.want)
			}
		})
	}

	valid := Source{ID: testSourceID, Path: filepath.Join(dir, "app.log"), AllowedRoots: []string{dir}}
	if err := validateSource(valid); err != nil {
		t.Fatalf("validateSource on a source inside its root = %v, want nil", err)
	}
}

// TestResolveAllowedPathGuard covers the lexical-then-real check both Follow and
// ReadSince run before every open: what resolves inside the root is admitted,
// what resolves outside it — a symlink planted later, a loop, a path through a
// file — is refused, and a root that is itself a symlink still admits its own
// paths.
func TestResolveAllowedPathGuard(t *testing.T) {
	base := t.TempDir()
	allowed := filepath.Join(base, "allowed")
	outside := filepath.Join(base, "outside")
	mkdirAll(t, allowed)
	mkdirAll(t, outside)

	inside := filepath.Join(allowed, "app.log")
	appendRaw(t, inside, terminated([]string{corpusLine(1)})...)
	secret := filepath.Join(outside, "secret.log")
	appendRaw(t, secret, terminated([]string{corpusLine(2)})...)

	src := Source{ID: testSourceID, Path: inside, AllowedRoots: []string{allowed}}

	resolved, err := resolveAllowedPath(src, inside)
	if err != nil {
		t.Fatalf("resolveAllowedPath inside the root: %v", err)
	}
	wantResolved, err := filepath.EvalSymlinks(inside)
	if err != nil {
		t.Fatalf("resolving the fixture path: %v", err)
	}
	if resolved != wantResolved {
		t.Fatalf("resolveAllowedPath = %q, want the resolved path %q", resolved, wantResolved)
	}

	// The root itself lies inside itself, so a source pointing at it is admitted
	// lexically and left for the open to decide.
	if _, err := resolveAllowedPath(src, allowed); err != nil {
		t.Fatalf("resolveAllowedPath for the root itself: %v", err)
	}

	// A file that does not exist yet is admitted on its lexical path, so a
	// source created later is followed rather than refused.
	if _, err := resolveAllowedPath(src, filepath.Join(allowed, "later.log")); err != nil {
		t.Fatalf("resolveAllowedPath for a file created later: %v", err)
	}
	// So is one whose directory does not exist yet.
	if _, err := resolveAllowedPath(src, filepath.Join(allowed, "nested", "later.log")); err != nil {
		t.Fatalf("resolveAllowedPath for a directory created later: %v", err)
	}

	// A symlink inside the root that points out of it is refused.
	link := filepath.Join(allowed, "link.log")
	if err := os.Symlink(secret, link); err != nil {
		t.Fatalf("symlink %s: %v", link, err)
	}
	if _, err := resolveAllowedPath(src, link); !errors.Is(err, errSourceNotAllowed) {
		t.Fatalf("resolveAllowedPath for a symlink out of the root = %v, want errSourceNotAllowed", err)
	}

	// A symlink loop cannot be resolved, so it is refused rather than opened.
	loopA := filepath.Join(allowed, "loop-a.log")
	loopB := filepath.Join(allowed, "loop-b.log")
	if err := os.Symlink(loopB, loopA); err != nil {
		t.Fatalf("symlink %s: %v", loopA, err)
	}
	if err := os.Symlink(loopA, loopB); err != nil {
		t.Fatalf("symlink %s: %v", loopB, err)
	}
	// The cause stays reachable beside the refusal, so a caller can tell a loop
	// from a permission failure without parsing the message (AAP §0.14.1).
	// filepath.EvalSymlinks reports a loop as a plain error rather than an errno
	// ("EvalSymlinks: too many links"), so reachability is checked on the wrap
	// chain the second %w verb makes: the refusal sentinel first, the
	// EvalSymlinks cause second.
	_, err = resolveAllowedPath(src, loopA)
	if !errors.Is(err, errSourceNotAllowed) {
		t.Fatalf("resolveAllowedPath for a symlink loop = %v, want errSourceNotAllowed", err)
	}
	multi, ok := err.(interface{ Unwrap() []error })
	if !ok || len(multi.Unwrap()) != 2 || !strings.Contains(multi.Unwrap()[1].Error(), "EvalSymlinks: too many links") {
		t.Fatalf("resolveAllowedPath for a symlink loop = %v, want errSourceNotAllowed wrapping the EvalSymlinks cause", err)
	}

	// A path through a regular file cannot be resolved either; EvalSymlinks
	// answers ENOTDIR there, which stays reachable as an errno.
	if _, err := resolveAllowedPath(src, filepath.Join(inside, "child.log")); !errors.Is(err, errSourceNotAllowed) || !errors.Is(err, syscall.ENOTDIR) {
		t.Fatalf("resolveAllowedPath through a regular file = %v, want errSourceNotAllowed wrapping ENOTDIR", err)
	}

	// A root that is itself a symlink admits the paths it names.
	rootLink := filepath.Join(base, "root-link")
	if err := os.Symlink(allowed, rootLink); err != nil {
		t.Fatalf("symlink %s: %v", rootLink, err)
	}
	linked := Source{ID: testSourceID, Path: filepath.Join(rootLink, "app.log"), AllowedRoots: []string{rootLink}}
	if _, err := resolveAllowedPath(linked, linked.Path); err != nil {
		t.Fatalf("resolveAllowedPath under a symlinked root: %v", err)
	}
}

// TestOpenResolvedPathRefusesASymlinkPlantedAfterResolution covers the last
// component of the window between the guard and the open (CWE-367): the path
// the guard resolved inside its allowed roots is replaced by a symlink pointing
// out of them before the open runs. O_NOFOLLOW makes the open fail with ELOOP
// rather than follow the link, so no descriptor is returned and nothing of the
// file the link names is read; the next poll resolves the path again and
// refuses it through the guard.
func TestOpenResolvedPathRefusesASymlinkPlantedAfterResolution(t *testing.T) {
	base := t.TempDir()
	allowed := filepath.Join(base, "allowed")
	outside := filepath.Join(base, "outside")
	mkdirAll(t, allowed)
	mkdirAll(t, outside)

	path := filepath.Join(allowed, "app.log")
	appendRaw(t, path, terminated([]string{corpusLine(1)})...)
	secret := filepath.Join(outside, "secret.log")
	appendRaw(t, secret, terminated([]string{corpusLine(900)})...)

	src := Source{ID: testSourceID, Path: path, AllowedRoots: []string{allowed}}
	resolved, err := resolveAllowedPath(src, path)
	if err != nil {
		t.Fatalf("resolveAllowedPath: %v", err)
	}

	// The window: the resolved path is swapped for a symlink out of the root.
	if err := os.Remove(path); err != nil {
		t.Fatalf("remove %s: %v", path, err)
	}
	if err := os.Symlink(secret, path); err != nil {
		t.Fatalf("symlink %s: %v", path, err)
	}

	file, err := openResolvedPath(resolved)
	if file != nil {
		_ = file.Close()
		t.Fatal("openResolvedPath returned a descriptor for a symlink planted after resolution")
	}
	if err == nil {
		t.Fatal("openResolvedPath accepted a symlink planted after resolution")
	}
	if !errors.Is(err, syscall.ELOOP) {
		t.Fatalf("openResolvedPath = %v, want an error matching ELOOP from O_NOFOLLOW", err)
	}

	// A fresh guard run on the same path sees the symlink and refuses it, which
	// is what the next poll does.
	if _, err := openAllowedPath(src, path); !errors.Is(err, errSourceNotAllowed) {
		t.Fatalf("openAllowedPath after the symlink was planted = %v, want errSourceNotAllowed", err)
	}
}

// TestOpenResolvedPathRefusesASymlinkedIntermediateDirectory covers the half of
// the same window O_NOFOLLOW cannot see (CWE-367): the last component is still a
// regular file, but a directory above it was replaced by a symlink pointing
// outside the allowed roots after the guard resolved the path. The descriptor's
// own path, read back from /proc/self/fd, names the directory it really reached,
// so the mismatch closes the descriptor and refuses with errSourceNotAllowed —
// the class of a guard refusal — and no bytes of the outside file are read.
func TestOpenResolvedPathRefusesASymlinkedIntermediateDirectory(t *testing.T) {
	base := t.TempDir()
	allowed := filepath.Join(base, "allowed")
	nested := filepath.Join(allowed, "nested")
	outside := filepath.Join(base, "outside")
	mkdirAll(t, nested)
	mkdirAll(t, outside)

	path := filepath.Join(nested, "app.log")
	appendRaw(t, path, terminated([]string{corpusLine(1)})...)
	appendRaw(t, filepath.Join(outside, "app.log"), terminated([]string{corpusLine(900)})...)

	src := Source{ID: testSourceID, Path: path, AllowedRoots: []string{allowed}}
	resolved, err := resolveAllowedPath(src, path)
	if err != nil {
		t.Fatalf("resolveAllowedPath: %v", err)
	}

	// The window: the parent directory is replaced by a symlink to a directory
	// outside the roots that holds a file of the same name.
	if err := os.RemoveAll(nested); err != nil {
		t.Fatalf("remove %s: %v", nested, err)
	}
	if err := os.Symlink(outside, nested); err != nil {
		t.Fatalf("symlink %s: %v", nested, err)
	}

	file, err := openResolvedPath(resolved)
	if file != nil {
		_ = file.Close()
		t.Fatal("openResolvedPath returned a descriptor for a path through a symlinked directory")
	}
	if !errors.Is(err, errSourceNotAllowed) {
		t.Fatalf("openResolvedPath through a symlinked directory = %v, want errSourceNotAllowed", err)
	}

	// A fresh guard run resolves the path through the symlink, sees it land
	// outside the roots and refuses it, which is what the next poll does.
	if _, err := openAllowedPath(src, path); !errors.Is(err, errSourceNotAllowed) {
		t.Fatalf("openAllowedPath through the symlinked directory = %v, want errSourceNotAllowed", err)
	}
}

// TestOpenAllowedPathOpensWhatTheGuardAccepted covers the other side of the
// guarded open: a legitimate file still opens and reads, whether it is a plain
// file in its root, a symlink inside its root that resolves to a file inside
// it, or a file created after configuration. A symlink out of the roots is
// refused by the guard before any open, carrying errSourceNotAllowed. The
// follow loop over the same open is covered by the rotation, truncation and
// backfill tests.
func TestOpenAllowedPathOpensWhatTheGuardAccepted(t *testing.T) {
	base := t.TempDir()
	allowed := filepath.Join(base, "allowed")
	outside := filepath.Join(base, "outside")
	mkdirAll(t, allowed)
	mkdirAll(t, outside)

	want := corpusLine(1) + "\n"
	inside := filepath.Join(allowed, "app.log")
	appendRaw(t, inside, want)
	secret := filepath.Join(outside, "secret.log")
	appendRaw(t, secret, corpusLine(2)+"\n")

	linkInside := filepath.Join(allowed, "link-in.log")
	if err := os.Symlink(inside, linkInside); err != nil {
		t.Fatalf("symlink %s: %v", linkInside, err)
	}
	linkOutside := filepath.Join(allowed, "link-out.log")
	if err := os.Symlink(secret, linkOutside); err != nil {
		t.Fatalf("symlink %s: %v", linkOutside, err)
	}
	later := filepath.Join(allowed, "later.log")
	appendRaw(t, later, want)

	src := Source{ID: testSourceID, Path: inside, AllowedRoots: []string{allowed}}

	cases := []struct {
		name string
		path string
	}{
		{"plain file inside its root", inside},
		{"symlink inside its root resolving inside it", linkInside},
		{"file created after configuration", later},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			file, err := openAllowedPath(src, tc.path)
			if err != nil {
				t.Fatalf("openAllowedPath = %v, want the file to open", err)
			}
			got, err := io.ReadAll(file)
			if closeErr := file.Close(); closeErr != nil {
				t.Fatalf("close: %v", closeErr)
			}
			if err != nil {
				t.Fatalf("reading the opened file: %v", err)
			}
			if string(got) != want {
				t.Fatalf("read %q, want %q", got, want)
			}
		})
	}

	file, err := openAllowedPath(src, linkOutside)
	if file != nil {
		_ = file.Close()
		t.Fatal("openAllowedPath opened a symlink pointing outside the allowed roots")
	}
	if !errors.Is(err, errSourceNotAllowed) {
		t.Fatalf("openAllowedPath for a symlink out of the root = %v, want errSourceNotAllowed", err)
	}
}

// TestOpenAllowedPathRefusesNonRegularPaths covers the other half of the
// guarded open: the guard proves where a path lands and says nothing about what
// sits there, and Linux opens a directory read-only without complaint, so the
// descriptor's own mode is what refuses it with errSourceInvalid — no
// descriptor is returned and nothing is ever read. The FIFO case is the one
// that would hold the follower's poll loop for good if the open lacked
// O_NONBLOCK, which is why every open here runs on its own goroutine and the
// test fails on the timeout instead of blocking the test binary.
func TestOpenAllowedPathRefusesNonRegularPaths(t *testing.T) {
	base := t.TempDir()
	allowed := filepath.Join(base, "allowed")
	mkdirAll(t, allowed)

	dirPath := filepath.Join(allowed, "logs")
	mkdirAll(t, dirPath)
	linkToDir := filepath.Join(allowed, "logs-link")
	if err := os.Symlink(dirPath, linkToDir); err != nil {
		t.Fatalf("symlink %s: %v", linkToDir, err)
	}
	fifoPath := filepath.Join(allowed, "app.fifo")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("mkfifo %s: %v", fifoPath, err)
	}
	// A unix socket cannot be opened at all, so it is refused from the path's
	// own stat rather than from the descriptor: the case proves that refusal
	// reaches the same class and message. The listener stays open for the test
	// so the socket file keeps existing.
	socketPath := filepath.Join(allowed, "app.sock")
	socketListener, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatalf("listen on %s: %v", socketPath, err)
	}
	t.Cleanup(func() { _ = socketListener.Close() })

	src := Source{ID: testSourceID, Path: filepath.Join(allowed, "app.log"), AllowedRoots: []string{allowed}}

	cases := []struct {
		name     string
		path     string
		wantType byte
	}{
		{"directory inside its root", dirPath, 'd'},
		{"symlink inside its root resolving to a directory", linkToDir, 'd'},
		{"FIFO inside its root", fifoPath, 'p'},
		{"unix socket inside its root", socketPath, 'S'},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			done := make(chan error, 1)
			go func() {
				file, err := openAllowedPath(src, tc.path)
				if file != nil {
					_ = file.Close()
					done <- fmt.Errorf("openAllowedPath returned a descriptor for %s", tc.path)
					return
				}
				done <- err
			}()
			select {
			case err := <-done:
				if err == nil {
					t.Fatalf("openAllowedPath(%s) = nil, want a refusal", tc.path)
				}
				if !errors.Is(err, errSourceInvalid) {
					t.Fatalf("openAllowedPath(%s) = %v, want an error matching errSourceInvalid", tc.path, err)
				}
				if !strings.Contains(err.Error(), "is not a regular file") {
					t.Fatalf("openAllowedPath(%s) error %q does not say the path is not a regular file", tc.path, err)
				}
				if want := "(mode " + string(tc.wantType); !strings.Contains(err.Error(), want) {
					t.Fatalf("openAllowedPath(%s) error %q does not carry the mode %q", tc.path, err, want)
				}
			case <-time.After(waitLimit):
				t.Fatalf("openAllowedPath(%s) did not return within %s: a non-regular path blocked the open", tc.path, waitLimit)
			}
		})
	}
}

// TestReadSinceRefusesNonRegularPath covers the backfill side of the same
// guarded open: a source whose path is a directory is refused with
// errSourceInvalid and returns no lines, so the logs.read handler cannot read
// a directory either.
func TestReadSinceRefusesNonRegularPath(t *testing.T) {
	h := newHarness(t, nil)
	dir := t.TempDir()
	dirPath := filepath.Join(dir, "logs")
	mkdirAll(t, dirPath)

	src := Source{ID: testSourceID, Path: dirPath, AllowedRoots: []string{dir}}
	lines, err := h.tailer.ReadSince(context.Background(), src, 0, 10)
	if lines != nil {
		t.Fatalf("ReadSince over a directory returned %d lines, want none", len(lines))
	}
	if !errors.Is(err, errSourceInvalid) {
		t.Fatalf("ReadSince over a directory = %v, want an error matching errSourceInvalid", err)
	}
	if !strings.Contains(err.Error(), "is not a regular file") {
		t.Fatalf("ReadSince over a directory error %q does not say the path is not a regular file", err)
	}
}

// TestBatchGateSpacesBatches covers the host-wide gate directly: it reserves one
// slot per interval and never limits a gate with no interval.
func TestBatchGateSpacesBatches(t *testing.T) {
	t0 := time.Date(2026, 5, 4, 10, 0, 0, 0, time.UTC)
	gate := batchGate{interval: time.Second}

	if !gate.allow(t0) {
		t.Fatal("the first batch was refused")
	}
	if gate.allow(t0) {
		t.Fatal("a second batch was allowed at the same instant")
	}
	if gate.allow(t0.Add(999 * time.Millisecond)) {
		t.Fatal("a batch inside the interval was allowed")
	}
	if !gate.allow(t0.Add(time.Second)) {
		t.Fatal("a batch after the interval was refused")
	}
	if gate.allow(t0.Add(time.Second)) {
		t.Fatal("a second batch in the same slot was allowed")
	}

	var unlimited batchGate
	if !unlimited.allow(t0) || !unlimited.allow(t0) {
		t.Fatal("a gate with no interval limited a batch")
	}
}

// TestRingBufferKeepsTheNewestLines covers the ring directly: it holds at most
// its capacity, drops the oldest line and says so, drains oldest-first, and puts
// drained lines back at the oldest end.
func TestRingBufferKeepsTheNewestLines(t *testing.T) {
	ring := newRingBuffer(3)
	if ring.len() != 0 {
		t.Fatalf("a new ring holds %d lines, want 0", ring.len())
	}

	for i := 1; i <= 5; i++ {
		want := 0
		if i > 3 {
			want = 1
		}
		if got := ring.push(Line{Seq: int64(i), Message: corpusLine(i)}); got != want {
			t.Fatalf("push %d dropped %d, want %d", i, got, want)
		}
	}
	if got := ring.len(); got != 3 {
		t.Fatalf("ring holds %d lines, want 3", got)
	}
	assertSameMessages(t, []string{corpusLine(3), corpusLine(4), corpusLine(5)}, ringMessages(ring))

	drained := ring.drain(0)
	if len(drained) != 3 {
		t.Fatalf("drain returned %d lines, want 3", len(drained))
	}
	if drained[0].Message != corpusLine(3) || drained[2].Message != corpusLine(5) {
		t.Fatalf("drain returned %q..%q, want the oldest first: %q..%q",
			drained[0].Message, drained[2].Message, corpusLine(3), corpusLine(5))
	}
	if ring.len() != 0 {
		t.Fatalf("ring holds %d lines after a full drain, want 0", ring.len())
	}
	if drainedEmpty := ring.drain(0); drainedEmpty != nil {
		t.Fatalf("drain on an empty ring returned %d lines, want nil", len(drainedEmpty))
	}

	// prepend restores lines at the oldest end and reports what had no room.
	ring = newRingBuffer(3)
	ring.push(Line{Message: corpusLine(9)})
	dropped := ring.prepend([]Line{{Message: corpusLine(6)}, {Message: corpusLine(7)}, {Message: corpusLine(8)}})
	if dropped != 1 {
		t.Fatalf("prepend dropped %d lines, want 1 (three into room for two)", dropped)
	}
	assertSameMessages(t, []string{corpusLine(7), corpusLine(8), corpusLine(9)}, ringMessages(ring))

	// A capacity that is not positive becomes one, so the ring is always usable.
	small := newRingBuffer(0)
	if got := small.push(Line{Message: corpusLine(1)}); got != 0 {
		t.Fatalf("push into a fresh ring dropped %d lines, want 0", got)
	}
	if got := small.push(Line{Message: corpusLine(2)}); got != 1 {
		t.Fatalf("push past a one-line ring dropped %d lines, want 1", got)
	}
}

// TestCapMessageBounds covers the cap on one line's text, including the two
// settings that mean "no cap" and the multi-byte case where the cap would land
// inside a rune: the cut backs up to the rune's start so the capped message
// stays valid UTF-8.
func TestCapMessageBounds(t *testing.T) {
	cases := []struct {
		name     string
		text     string
		maxBytes int
		want     string
	}{
		{"under the cap is untouched", "short line", 16, "short line"},
		{"at the cap is untouched", "exactly-16-bytes", 16, "exactly-16-bytes"},
		{"over the cap is cut and marked", "abcdefghijklmnopq", 4, "abcd" + truncationMarker},
		{"a zero cap leaves the text whole", "kept", 0, "kept"},
		{"a negative cap leaves the text whole", "kept", -1, "kept"},
		// "aé" is three bytes: "a" plus the two bytes of "é". A cap of two
		// would land inside "é", so the cut backs up to "a".
		{"a cap inside a multi-byte rune backs up to its start", "aé", len("a") + 1, "a" + truncationMarker},
		// "é" alone is two bytes, so a cap of one leaves no whole rune.
		{"a cap below the first rune's width leaves the marker alone", "é", len("é") - 1, truncationMarker},
		// "aéx" is four bytes: cutting at three lands exactly on "x".
		{"a cap on a rune boundary keeps the whole rune", "aéx", len("aé"), "aé" + truncationMarker},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := capMessage(tc.text, tc.maxBytes)
			if got != tc.want {
				t.Fatalf("capMessage(%q, %d) = %q, want %q", tc.text, tc.maxBytes, got, tc.want)
			}
			if !utf8.ValidString(got) {
				t.Fatalf("capMessage(%q, %d) = %q, which is not valid UTF-8", tc.text, tc.maxBytes, got)
			}
		})
	}
}

// hostileLine is one line's text carrying every byte class the sanitiser
// replaces and every class it leaves alone: a NUL, two invalid lead bytes, a
// CESU-8 encoded surrogate and a DEL are replaced, while a tab, an ESC, a BEL
// and an interior carriage return survive verbatim as ordinary log content —
// plus valid multi-byte text ("café") and a genuine U+FFFD that must survive
// untouched.
// offendingBytes is the count of bytes that each become one U+FFFD: the NUL,
// 0xFF, 0xFE, the three bytes of the surrogate and the DEL.
func hostileLine() (raw, want string, offendingBytes int) {
	prefix := testLogTimestamp + " ERROR " + testSourceName + " "
	raw = prefix + "nul:\x00 ff:\xff fe:\xfe surrogate:\xed\xa0\x80 tab:\t esc:\x1b bel:\x07 del:\x7f cr:\rx caf\u00e9 genuine:\ufffd end"
	want = prefix + "nul:\ufffd ff:\ufffd fe:\ufffd surrogate:\ufffd\ufffd\ufffd tab:\t esc:\x1b bel:\x07 del:\ufffd cr:\rx caf\u00e9 genuine:\ufffd end"
	return raw, want, 7
}

// assertNoRefusedByte fails when a shipped message still carries a byte the
// control plane refuses in a log line: a NUL or a DEL.
func assertNoRefusedByte(t *testing.T, message string) {
	t.Helper()
	for i := 0; i < len(message); i++ {
		if c := message[i]; c == 0x00 || c == 0x7f {
			t.Fatalf("shipped message still carries the refused byte %#x: %q", c, message)
		}
	}
}

// TestFollowSanitisesRefusedCharacters covers the message contract on the
// follow path: a line read from a log file ships with each NUL byte, each DEL
// byte and each invalid UTF-8 byte replaced by U+FFFD, and every other byte —
// a tab or an ANSI escape included — verbatim, because a line is stored as the
// file carries it. The control plane refuses a NUL, a DEL and an unpaired
// surrogate with a 422 and this tailer drops a batch the control plane refuses,
// so one such line would otherwise take every line it was packed with out of
// that host's log pipeline. The level is still parsed from the line and the read
// position still counts the raw file bytes, so sanitisation neither loses the
// level nor makes the follower re-read or skip a line.
func TestFollowSanitisesRefusedCharacters(t *testing.T) {
	h := newHarness(t, nil)
	src := testSource(t, t.TempDir())
	f := h.tailer.newFollower(src)

	raw, want, offendingBytes := hostileLine()
	appendRaw(t, src.Path, raw+"\n")

	h.step(f)

	delivered := h.rec.acceptedMessages()
	if len(delivered) != 1 {
		t.Fatalf("delivered %d lines for one hostile line, want 1", len(delivered))
	}
	message := delivered[0]
	if message != want {
		t.Fatalf("delivered message = %q, want %q", message, want)
	}
	if !utf8.ValidString(message) {
		t.Fatalf("delivered message is not valid UTF-8: %q", message)
	}
	assertNoRefusedByte(t, message)
	if got := strings.Count(message, "\ufffd"); got != offendingBytes+1 {
		t.Fatalf("delivered message carries %d U+FFFD, want %d (one per offending byte plus the genuine character)",
			got, offendingBytes+1)
	}
	req := h.rec.accepted()[0]
	if got := req.Batch.Lines[0].Level; got != levelError {
		t.Fatalf("level of the sanitised line is %q, want %q", got, levelError)
	}
	if strings.Contains(string(req.Body), `\u0000`) {
		t.Fatalf("the posted batch body carries a \\u0000 escape: %s", req.Body)
	}
	if strings.ContainsRune(string(req.Body), 0) {
		t.Fatalf("the posted batch body carries a raw NUL byte: %q", req.Body)
	}
	if got, wantOffset := h.tailer.Positions()[src.Path].Offset, fileSize(t, src.Path); got != wantOffset {
		t.Fatalf("stored offset %d, want the raw file length %d", got, wantOffset)
	}
}

// TestReadSinceSanitisesRefusedCharacters covers the same message contract on
// the backfill path: a line returned by logs.read carries the sanitised text
// with a tab, an ESC, a BEL and an interior carriage return still verbatim,
// because the control plane stores the line as the file carries it. The next
// line's Offset still counts the hostile line's raw bytes.
func TestReadSinceSanitisesRefusedCharacters(t *testing.T) {
	h := newHarness(t, nil)
	src := testSource(t, t.TempDir())

	raw, want, offendingBytes := hostileLine()
	appendRaw(t, src.Path, raw+"\n"+corpusLine(1)+"\n")

	lines, err := h.tailer.ReadSince(h.ctx, src, 0, 0)
	if err != nil {
		t.Fatalf("ReadSince: %v", err)
	}
	if len(lines) != 2 {
		t.Fatalf("ReadSince returned %d lines, want 2", len(lines))
	}
	message := lines[0].Message
	if message != want {
		t.Fatalf("ReadSince message = %q, want %q", message, want)
	}
	if !utf8.ValidString(message) {
		t.Fatalf("ReadSince message is not valid UTF-8: %q", message)
	}
	assertNoRefusedByte(t, message)
	if got := strings.Count(message, "\ufffd"); got != offendingBytes+1 {
		t.Fatalf("ReadSince message carries %d U+FFFD, want %d (one per offending byte plus the genuine character)",
			got, offendingBytes+1)
	}
	if got := lines[0].Level; got != levelError {
		t.Fatalf("level of the sanitised line is %q, want %q", got, levelError)
	}
	if got, wantOffset := lines[1].Offset, int64(len(raw)+1); got != wantOffset {
		t.Fatalf("the line after the hostile one starts at %d, want %d raw bytes", got, wantOffset)
	}
	if got := lines[1].Message; got != corpusLine(1) {
		t.Fatalf("the clean line after the hostile one reads %q, want it untouched", got)
	}
}

// TestSanitizeMessage pins the replacement rules: only a NUL byte, a DEL byte
// and each invalid UTF-8 byte becomes one U+FFFD; every other valid UTF-8
// character passes through unchanged — a tab, a BEL, an interior carriage
// return, an ANSI escape and another C0 control included, as is a genuine
// U+FFFD — because a line is stored as the file carries it.
func TestSanitizeMessage(t *testing.T) {
	cases := []struct {
		name string
		text string
		want string
	}{
		{"valid ascii is unchanged", "plain ascii line", "plain ascii line"},
		{"valid multi-byte utf-8 is unchanged", "caf\u00e9 \u2014 \u65e5\u672c\u8a9e", "caf\u00e9 \u2014 \u65e5\u672c\u8a9e"},
		{"a genuine replacement character is preserved", "already \ufffd here", "already \ufffd here"},
		{"a NUL byte becomes a replacement character", "a\x00b", "a\ufffdb"},
		{"each NUL byte gets its own replacement character", "\x00\x00", "\ufffd\ufffd"},
		{"a tab is unchanged", "a\tb", "a\tb"},
		{"a BEL is unchanged", "a\x07b", "a\x07b"},
		{"another C0 control byte is unchanged", "a\x01b", "a\x01b"},
		{"a DEL becomes a replacement character", "a\x7fb", "a\ufffdb"},
		{"an interior carriage return is unchanged", "a\rb", "a\rb"},
		{"an ANSI colour sequence is unchanged", "\x1b[31mred\x1b[0m", "\x1b[31mred\x1b[0m"},
		{"a tab-separated line survives whole", "2026-05-04T10:15:30Z INFO app qa-batch\tfield2\tfield3", "2026-05-04T10:15:30Z INFO app qa-batch\tfield2\tfield3"},
		{"an ANSI-coloured line survives whole", "2026-05-04T10:15:30Z INFO app qa-esc \x1b[31mred\x1b[0m", "2026-05-04T10:15:30Z INFO app qa-esc \x1b[31mred\x1b[0m"},
		{"an invalid single byte becomes a replacement character", "a\xffb", "a\ufffdb"},
		{"each invalid byte gets its own replacement character", "a\xff\xfeb", "a\ufffd\ufffdb"},
		{"a CESU-8 surrogate becomes one replacement character per byte", "a\xed\xa0\x80b", "a\ufffd\ufffd\ufffdb"},
		{"valid multi-byte text survives beside hostile bytes", "caf\u00e9\x00\xff", "caf\u00e9\ufffd\ufffd"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := sanitizeMessage(tc.text)
			if got != tc.want {
				t.Fatalf("sanitizeMessage(%q) = %q, want %q", tc.text, got, tc.want)
			}
			if !utf8.ValidString(got) {
				t.Fatalf("sanitizeMessage(%q) = %q, which is not valid UTF-8", tc.text, got)
			}
			assertNoRefusedByte(t, got)
		})
	}
}

// TestZeroTailerFallsBackToDefaults covers the guards that keep a Tailer
// assembled without New usable: the wall clock, the default logger, the default
// line cap and the empty positions map, each instead of a nil call.
func TestZeroTailerFallsBackToDefaults(t *testing.T) {
	var tl Tailer

	if got := tl.clock(); got.IsZero() {
		t.Fatal("a zero Tailer reported a zero time")
	}
	if tl.log() == nil {
		t.Fatal("a zero Tailer has no logger")
	}
	if got := tl.lineLimit(); got != defaultMaxLineBytes {
		t.Fatalf("lineLimit = %d, want the default %d", got, defaultMaxLineBytes)
	}
	if got := tl.Positions(); len(got) != 0 {
		t.Fatalf("Positions = %v, want an empty map", got)
	}
	if err := tl.Close(); err != nil {
		t.Fatalf("Close on a zero Tailer = %v, want nil", err)
	}
}

// TestPollWorksOnAHandBuiltFollower covers the poll seam on a follower that has
// none of its collaborators yet: ensure creates the ring and the retry policy,
// which is what lets a test drive one poll step without building a whole Tailer.
func TestPollWorksOnAHandBuiltFollower(t *testing.T) {
	h := newHarness(t, nil)
	src := testSource(t, t.TempDir())
	seeded := writeCorpusLines(t, src.Path, 1, 2)

	f := &follower{src: src}
	h.step(f)

	if f.ring == nil {
		t.Fatal("the poll seam left the follower without a ring")
	}
	if f.backoff == nil {
		t.Fatal("the poll seam left the follower without a retry policy")
	}
	if got := h.rec.acceptedMessages(); !slices.Equal(got, seeded) {
		t.Fatalf("delivered %v, want %v", got, seeded)
	}
}

// TestPollWithACancelledContextShipsNothing covers the tailer's last look at the
// context: lines read while the agent is shutting down stay in the ring rather
// than starting a request nobody will wait for.
func TestPollWithACancelledContextShipsNothing(t *testing.T) {
	h := newHarness(t, nil)
	src := testSource(t, t.TempDir())
	seeded := writeCorpusLines(t, src.Path, 1, 2)
	f := h.tailer.newFollower(src)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := h.tailer.poll(ctx, f); err != nil {
		t.Fatalf("poll with a cancelled context: %v", err)
	}
	if got := f.ring.len(); got != len(seeded) {
		t.Fatalf("ring holds %d lines, want the %d it read", got, len(seeded))
	}
	if got := h.rec.count(); got != 0 {
		t.Fatalf("poll shipped %d batches after the context was cancelled", got)
	}
}
