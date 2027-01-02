package channel

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/fleetview/fleetview/agent/internal/config"
	"github.com/fleetview/fleetview/agent/internal/docker"
	"github.com/fleetview/fleetview/agent/internal/probe"
	"github.com/fleetview/fleetview/agent/internal/tailer"
)

// The router's only observable output is the frame stream on the connection it
// is bound to: answers leave through Client.Send, which writes to the open
// WebSocket, and RouterOptions carries no sender seam. These tests therefore
// drive a real Client over a loopback httptest server with the test holding the
// control plane's end of the socket, so every case runs decode, dispatch, the
// operation and the answer's encoding rather than a handler called directly.
// Nothing leaves the host: loopback only, no Docker daemon, and a PTY only in
// the cases that are about one, always closed in t.Cleanup.
//
// TestRouter carries the eleven cases this file exists to prove, one subtest
// each so a reviewer can point at one assertion per requirement:
//
//	 1 dispatch by frame type and by payload op
//	 2 id echo on every answer
//	 3 full stream lifecycle
//	 4 per-stream cancellation and isolation
//	 5 concurrent-stream ceiling
//	 6 unknown op answered, not dropped
//	 7 malformed payload
//	 8 config.sync validated through the applier
//	 9 probe.run positional results
//	10 pty.open limits and stream control
//	11 Close cancels every stream and sends nothing
//
// The top-level tests beside TestRouter cover what the eleven do not: a nil
// dependency's stable code, an unknown log source, a stream operation sent as a
// one-shot request, a deploy with no usable target, probe.run's named-check
// selection, and the deep paths that need a real shell or a deployer.
//
// Three parts of the folder brief are spelled differently by the committed
// contract, which a plan-derived brief cannot override, and these tests pin
// what the contract actually does:
//
//   - The router has no Sender, Handle or CloseAll: Attach registers its
//     handlers on the Client, answers go out through Client.Send, and Close is
//     the close-everything entry point. There is no seam a recording Sender
//     could implement.
//   - The agent emits no stream.ack (the control plane's protocol declares
//     stream.ack as a control-plane-to-agent type), so a stream's frames are
//     its stream.data frames followed by exactly one terminal frame.
//   - A stream frame carries the stream's own id and a fresh frame id rather
//     than the request's id: the control plane correlates stream frames by
//     stream_id and seq (SeqTracker), and a response frame is the one that
//     echoes the request's id.
const quietWindow = 200 * time.Millisecond

// logSourceYAML is the configuration a logs.read case needs: one source inside
// a root the file itself grants, which is also the only authority a config.sync
// push can draw on later.
const logSourceYAML = `log_sources:
  - id: "1"
    path: /var/log/fleetview/app.log
    allowed_roots:
      - /var/log/fleetview
`

// serviceChecksYAML is two configured health checks, in a fixed order, so a
// probe.run answer can be checked against the order they were configured in.
const serviceChecksYAML = `service_checks:
  - id: "1"
    name: nginx
    kind: tcp
    target: 127.0.0.1
    port: 8080
  - id: "2"
    name: redis
    kind: tcp
    target: 127.0.0.1
    port: 6379
`

// routerHarness is one connected router with the control plane's end of the
// socket in the test.
type routerHarness struct {
	t       *testing.T
	router  *Router
	client  *Client
	cfg     *config.Config
	ws      *websocket.Conn
	inbound chan Frame
	cancel  context.CancelFunc
}

// harnessConfig is the smallest configuration that loads: a backend URL, a host
// id and a state directory the test owns. A test that needs log sources,
// service checks or a terminal shell appends them through extra.
func harnessConfig(t *testing.T, stateDir, extra string) *config.Config {
	t.Helper()
	body := "backend_url: http://127.0.0.1:8000\n" +
		"host_id: 01ARZ3NDEKTSV4RRFFQ69G5FAV\n" +
		"state_dir: " + stateDir + "\n" +
		extra
	path := filepath.Join(t.TempDir(), "agent.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write configuration: %v", err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("load configuration: %v\n%s", err, body)
	}
	return cfg
}

// newHarness connects a router to a test server and waits for the agent's hello
// frame, so every frame a test sends arrives on an established session.
func newHarness(t *testing.T, opts RouterOptions, extraYAML string) *routerHarness {
	t.Helper()
	h := &routerHarness{t: t, inbound: make(chan Frame, 128)}

	upgraded := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		select {
		case upgraded <- ws:
		default:
			_ = ws.Close()
			return
		}
		for {
			if err := ws.SetReadDeadline(time.Now().Add(waitFor)); err != nil {
				return
			}
			_, raw, err := ws.ReadMessage()
			if err != nil {
				return
			}
			frame, err := Decode(raw)
			if err != nil {
				t.Errorf("the agent sent an undecodable frame: %v", err)
				return
			}
			select {
			case h.inbound <- frame:
			default:
				t.Errorf("agent frame buffer full; test not draining")
				return
			}
		}
	}))
	t.Cleanup(srv.Close)

	stateDir := filepath.Join(t.TempDir(), "state")
	if opts.Config == nil {
		opts.Config = harnessConfig(t, stateDir, extraYAML)
	}
	if opts.Logger == nil {
		opts.Logger = quietLogger()
	}
	h.cfg = opts.Config

	router, err := NewRouter(opts)
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	h.router = router

	client, err := NewClient(ClientOptions{
		BackendURL:   srv.URL,
		HostID:       "01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Token:        "test-token",
		AgentVersion: "test",
		Logger:       quietLogger(),
		PingInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	h.client = client
	router.Bind(client)
	router.Attach(client)

	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	done := make(chan struct{})
	go func() { defer close(done); _ = client.Connect(ctx) }()

	select {
	case ws := <-upgraded:
		h.ws = ws
	case <-time.After(waitFor):
		t.Fatal("the client never connected")
	}
	// The hello frame is the session's first message; read past it so tests
	// only see the answers to the frames they sent.
	if hello, ok := h.next(waitFor); !ok {
		t.Fatal("no hello frame arrived")
	} else if hello.Type != TypeHello {
		t.Fatalf("first agent frame = %q, want hello", hello.Type)
	}

	t.Cleanup(func() {
		cancel()
		_ = client.Close()
		router.Close()
		_ = h.ws.Close()
		<-done
	})
	return h
}

// send writes one frame to the agent.
func (h *routerHarness) send(f Frame) {
	h.t.Helper()
	raw, err := Encode(f)
	if err != nil {
		h.t.Fatalf("encode %s: %v", f.Type, err)
	}
	if err := h.ws.WriteMessage(websocket.TextMessage, raw); err != nil {
		h.t.Fatalf("send %s: %v", f.Type, err)
	}
}

// next reads the agent's next frame within the timeout.
func (h *routerHarness) next(timeout time.Duration) (Frame, bool) {
	h.t.Helper()
	select {
	case f := <-h.inbound:
		return f, true
	case <-time.After(timeout):
		return Frame{}, false
	}
}

// expect reads the agent's next frame and fails when none arrives.
func (h *routerHarness) expect() Frame {
	h.t.Helper()
	f, ok := h.next(waitFor)
	if !ok {
		h.t.Fatal("no frame arrived from the agent")
	}
	return f
}

// expectNoFrame fails the test when any frame arrives within the window. It is
// what proves "exactly one reply" and "nothing after the terminal frame": the
// alternative to a bounded wait would be a hung test.
func (h *routerHarness) expectNoFrame(window time.Duration) {
	h.t.Helper()
	if f, ok := h.next(window); ok {
		h.t.Errorf("an unexpected frame arrived: type=%s id=%q stream=%q seq=%d error=%+v",
			f.Type, f.ID, f.StreamID, f.Seq, f.Error)
	}
}

// nextForStream reads until a frame for streamID arrives.
func (h *routerHarness) nextForStream(streamID string) Frame {
	h.t.Helper()
	deadline := time.Now().Add(waitFor)
	for time.Now().Before(deadline) {
		f := h.expect()
		if f.StreamID == streamID {
			return f
		}
	}
	h.t.Fatalf("no frame for stream %s arrived", streamID)
	return Frame{}
}

// nextForRequest reads until a response frame bearing id arrives.
func (h *routerHarness) nextForRequest(id string) Frame {
	h.t.Helper()
	deadline := time.Now().Add(waitFor)
	for time.Now().Before(deadline) {
		f := h.expect()
		if f.ID == id {
			return f
		}
	}
	h.t.Fatalf("no response for request %s arrived", id)
	return Frame{}
}

// errorCode reads the code off an error frame, failing when the frame carries
// none.
func errorCode(t *testing.T, f Frame) string {
	t.Helper()
	if f.Error == nil {
		t.Fatalf("frame %s carries no error: %+v", f.Type, f)
	}
	return f.Error.Code
}

// newBackfillHarness connects a router whose logs.read handler reads through
// reader, so the test decides exactly when the stream produces its lines.
func newBackfillHarness(t *testing.T, reader BackfillReader, opts RouterOptions) *routerHarness {
	t.Helper()
	cfg := harnessConfig(t, filepath.Join(t.TempDir(), "state"), logSourceYAML)
	opts.Config = cfg
	opts.Backfill = NewLogBackfill(cfg.LogSources, reader, quietLogger())
	return newHarness(t, opts, "")
}

// openBlockingStream opens a logs.read stream and waits until the reader is
// inside its read, which is the state every stream-bookkeeping case starts
// from.
func openBlockingStream(t *testing.T, h *routerHarness, streamID string, started <-chan struct{}) {
	t.Helper()
	h.send(Frame{
		Type:     TypeStreamOpen,
		StreamID: streamID,
		Payload:  json.RawMessage(`{"op":"logs.read","source_id":"1"}`),
	})
	select {
	case <-started:
	case <-time.After(waitFor):
		t.Fatalf("stream %s never started its read", streamID)
	}
}

// waitForTerminalSession waits until the stream holds its terminal session.
// PTYManager.Sessions rises inside Open, before the router has attached the
// session to the stream, and a pty.input that arrives in that window is
// answered invalid_payload because the stream holds no session yet: a test that
// types as soon as the count rises races its own input frame.
func waitForTerminalSession(t *testing.T, h *routerHarness, streamID string) {
	t.Helper()
	waitUntil(t, "the stream to hold its terminal session", func() bool {
		st, open := h.router.stream(streamID)
		if !open {
			return false
		}
		_, ok := st.pty()
		return ok
	})
}

// ---------------------------------------------------------------------------
// Fakes
// ---------------------------------------------------------------------------

// logBuffer collects the router's log output so a test can assert on a record
// rather than on stderr. slog calls Write from whichever goroutine is logging,
// so the buffer carries its own mutex.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// Write appends one log record to the buffer.
func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// String returns everything logged so far.
func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// captureLogger returns a logger that writes every record at Debug and above
// into a buffer the test can read back.
func captureLogger() (*slog.Logger, *logBuffer) {
	buf := &logBuffer{}
	return slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})), buf
}

// waitForLine waits until one logged line carries every needle and returns it.
func (b *logBuffer) waitForLine(t *testing.T, needles ...string) string {
	t.Helper()
	deadline := time.Now().Add(waitFor)
	for {
		out := b.String()
		for _, line := range strings.Split(out, "\n") {
			if line == "" {
				continue
			}
			matched := true
			for _, needle := range needles {
				if !strings.Contains(line, needle) {
					matched = false
					break
				}
			}
			if matched {
				return line
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no logged line carries all of %q; the log held:\n%s", needles, out)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// fakeProber stands in for probe.Run: it records every batch of checks it was
// handed and answers positionally from its canned results, which is how a test
// proves one batch ran and the configured order survived the round trip.
type fakeProber struct {
	mu      sync.Mutex
	batches [][]probe.Check
	results []probe.Result
}

// run is the RouterOptions.Probe seam.
func (p *fakeProber) run(_ context.Context, checks []probe.Check) []probe.Result {
	p.mu.Lock()
	defer p.mu.Unlock()
	batch := make([]probe.Check, len(checks))
	copy(batch, checks)
	p.batches = append(p.batches, batch)

	out := make([]probe.Result, len(checks))
	for i := range checks {
		if i < len(p.results) {
			out[i] = p.results[i]
			continue
		}
		out[i] = probe.Result{Name: checks[i].Name, Status: probe.StatusOK}
	}
	return out
}

// calls returns the batches the prober was handed, in call order.
func (p *fakeProber) calls() [][]probe.Check {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([][]probe.Check, len(p.batches))
	copy(out, p.batches)
	return out
}

// fakeApplier is the router's OnConfig seam: it records the configuration an
// accepted config.sync push installed. Validation runs inside
// config.Config.ApplySync before the router reaches the seam, so a refused push
// never arrives here.
type fakeApplier struct {
	mu      sync.Mutex
	applied []*config.Config
}

// adopt is the RouterOptions.OnConfig seam.
func (a *fakeApplier) adopt(cfg *config.Config) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.applied = append(a.applied, cfg)
}

// configs returns the adopted configurations, in adoption order.
func (a *fakeApplier) configs() []*config.Config {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]*config.Config, len(a.applied))
	copy(out, a.applied)
	return out
}

// fakeBackfillReader stands in for the tailer's read path. It never touches the
// filesystem: a test scripts the lines it returns, gates it so a stream stays
// open while the test asserts on the stream table, and observes the context
// cancellation a closing stream causes.
type fakeBackfillReader struct {
	lines   []tailer.Line
	block   bool
	err     error
	started chan struct{}
	gate    chan struct{}
	// cancelled is closed when a read returned because its context was done.
	cancelled  chan struct{}
	cancelOnce sync.Once
}

// ReadSince implements BackfillReader.
func (r *fakeBackfillReader) ReadSince(
	ctx context.Context,
	_ config.LogSource,
	_ int64,
	_ int,
	_ int64,
) ([]tailer.Line, error) {
	if r.started != nil {
		select {
		case r.started <- struct{}{}:
		default:
		}
	}
	if r.gate != nil {
		select {
		case <-r.gate:
		case <-ctx.Done():
			r.noteCancelled()
			return nil, ctx.Err()
		}
	}
	if r.block {
		<-ctx.Done()
		r.noteCancelled()
		return nil, ctx.Err()
	}
	if r.err != nil {
		return nil, r.err
	}
	return r.lines, nil
}

// noteCancelled records that a read ended on its context rather than on data.
func (r *fakeBackfillReader) noteCancelled() {
	if r.cancelled == nil {
		return
	}
	r.cancelOnce.Do(func() { close(r.cancelled) })
}

// stubDockerClient is an operator's seven-method daemon seam with only List
// implemented: the embedded interface supplies the rest, so a method this test
// does not script panics on the nil interface rather than reaching a daemon.
type stubDockerClient struct {
	dockerClient
	containers []docker.Container
	lists      atomic.Int32
}

// List returns the containers the test seeded.
func (s *stubDockerClient) List(context.Context) ([]docker.Container, error) {
	s.lists.Add(1)
	return s.containers, nil
}

// newStubDockerOperator returns an operator over a stub client. The socket path
// names a tcp target, which DockerOperator.Available reports as available
// without stating a file, so no socket has to exist on the host.
func newStubDockerOperator(client *stubDockerClient) *DockerOperator {
	return &DockerOperator{
		client:     client,
		log:        quietLogger(),
		socketPath: "tcp://127.0.0.1:2375",
	}
}

// ---------------------------------------------------------------------------
// The eleven cases
// ---------------------------------------------------------------------------

// TestRouter proves the eleven behaviours this file exists for, one subtest
// each, so a plan requirement maps to exactly one place to look.
func TestRouter(t *testing.T) {
	t.Run("1 dispatch by frame type and by payload op", func(t *testing.T) {
		// With no Docker runtime on this host, both spellings of docker.list
		// must reach the docker handler — the only branch that answers
		// runtime_unavailable — rather than the unknown-op branch, and each
		// must produce exactly one reply.
		h := newHarness(t, RouterOptions{}, "")
		for _, tc := range []struct {
			name  string
			frame Frame
		}{
			{
				name:  "payload op",
				frame: Frame{ID: "list-op", Type: TypeRequest, Payload: json.RawMessage(`{"op":"docker.list","all":true}`)},
			},
			{
				name:  "frame type",
				frame: Frame{ID: "list-type", Type: OpDockerList, Payload: json.RawMessage(`{"all":true}`)},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				h.send(tc.frame)
				resp := h.nextForRequest(tc.frame.ID)
				if resp.Type != TypeResponse {
					t.Errorf("answer type = %q, want response", resp.Type)
				}
				if got := errorCode(t, resp); got != CodeRuntimeUnavailable {
					t.Errorf("code = %q, want %q", got, CodeRuntimeUnavailable)
				}
				h.expectNoFrame(quietWindow)
			})
		}

		// With an operator in place both spellings must reach that same
		// operator and answer with the container it listed.
		client := &stubDockerClient{containers: []docker.Container{{
			ID:     strings.Repeat("a", 64),
			Name:   "web",
			Image:  "nginx:1.29",
			State:  "running",
			Status: "Up 2 hours",
		}}}
		h2 := newHarness(t, RouterOptions{Docker: newStubDockerOperator(client)}, "")
		for _, tc := range []struct {
			name  string
			frame Frame
		}{
			{
				name:  "payload op",
				frame: Frame{ID: "op-1", Type: TypeRequest, Payload: json.RawMessage(`{"op":"docker.list","all":true}`)},
			},
			{
				name:  "frame type",
				frame: Frame{ID: "op-2", Type: OpDockerList, Payload: json.RawMessage(`{"all":true}`)},
			},
		} {
			t.Run("operator "+tc.name, func(t *testing.T) {
				h2.send(tc.frame)
				resp := h2.nextForRequest(tc.frame.ID)
				if resp.Error != nil {
					t.Fatalf("docker.list failed: %+v", resp.Error)
				}
				var body struct {
					Containers []struct {
						ID    string `json:"id"`
						Name  string `json:"name"`
						Image string `json:"image"`
						State string `json:"state"`
					} `json:"containers"`
				}
				if err := json.Unmarshal(resp.Payload, &body); err != nil {
					t.Fatalf("decode answer %s: %v", resp.Payload, err)
				}
				if len(body.Containers) != 1 || body.Containers[0].Name != "web" || body.Containers[0].State != "running" {
					t.Errorf("containers = %+v, want the stub's container", body.Containers)
				}
				h2.expectNoFrame(quietWindow)
			})
		}
		if got := client.lists.Load(); got != 2 {
			t.Errorf("the docker client was listed %d times, want 2", got)
		}
	})

	t.Run("2 id echo on every answer", func(t *testing.T) {
		prober := &fakeProber{}
		cfg := harnessConfig(t, filepath.Join(t.TempDir(), "state"), serviceChecksYAML)
		h := newHarness(t, RouterOptions{Config: cfg, Probe: prober.run}, "")

		// A successful response echoes the request's id and carries no stream
		// id, because the request named none.
		h.send(Frame{ID: "req-ok", Type: TypeRequest, Payload: json.RawMessage(`{"op":"probe.run"}`)})
		resp := h.nextForRequest("req-ok")
		if resp.ID != "req-ok" || resp.StreamID != "" {
			t.Errorf("response id/stream = %q/%q, want req-ok and no stream id", resp.ID, resp.StreamID)
		}
		if resp.Error != nil {
			t.Fatalf("probe.run failed: %+v", resp.Error)
		}

		// A failed response echoes the same way.
		h.send(Frame{ID: "req-bad", Type: TypeRequest, Payload: json.RawMessage(`{"op":"docker.eat"}`)})
		resp = h.nextForRequest("req-bad")
		if resp.Type != TypeResponse || resp.StreamID != "" {
			t.Errorf("answer = %s stream=%q, want response with no stream id", resp.Type, resp.StreamID)
		}

		// A stream-control frame that cannot be applied is answered with a
		// response echoing both the request id and the stream id it named, so
		// the failure can be correlated without ending the stream.
		h.send(Frame{
			ID:       "ctl-1",
			Type:     TypeRequest,
			StreamID: "ghost",
			Payload:  json.RawMessage(`{"op":"pty.input","data":"x"}`),
		})
		resp = h.nextForRequest("ctl-1")
		if resp.Type != TypeResponse {
			t.Errorf("answer type = %q, want response (a control frame must not end a stream)", resp.Type)
		}
		if resp.StreamID != "ghost" {
			t.Errorf("answer stream id = %q, want ghost", resp.StreamID)
		}
		if got := errorCode(t, resp); got != CodeInvalidPayload {
			t.Errorf("code = %q, want %q", got, CodeInvalidPayload)
		}
		h.expectNoFrame(quietWindow)

		// A stream's frames carry the stream's id and an id of their own, never
		// the id of the frame that opened the stream: the control plane
		// correlates them by stream_id and seq.
		reader := &fakeBackfillReader{lines: []tailer.Line{
			{Seq: 1, TS: time.Now().UTC(), Level: "info", Message: "one"},
			{Seq: 2, TS: time.Now().UTC(), Level: "info", Message: "two"},
		}}
		hb := newBackfillHarness(t, reader, RouterOptions{})
		hb.send(Frame{
			ID:       "open-1",
			Type:     TypeStreamOpen,
			StreamID: "st-echo",
			Payload:  json.RawMessage(`{"op":"logs.read","source_id":"1"}`),
		})
		seen := map[string]bool{"open-1": true}
		for i := 1; i <= 2; i++ {
			f := hb.nextForStream("st-echo")
			if f.Type != TypeStreamData {
				t.Fatalf("frame %d = %s %+v, want stream.data", i, f.Type, f.Error)
			}
			if f.Seq != uint64(i) {
				t.Errorf("frame %d seq = %d, want %d", i, f.Seq, i)
			}
			if f.StreamID != "st-echo" {
				t.Errorf("frame %d stream id = %q, want st-echo", i, f.StreamID)
			}
			if f.ID == "" || f.ID == "open-1" || seen[f.ID] {
				t.Errorf("frame %d id = %q, want a fresh id of its own", i, f.ID)
			}
			seen[f.ID] = true
		}
		end := hb.nextForStream("st-echo")
		if end.Type != TypeStreamEnd {
			t.Fatalf("terminal frame = %s %+v, want stream.end", end.Type, end.Error)
		}
		if end.StreamID != "st-echo" || end.ID == "" || seen[end.ID] {
			t.Errorf("stream.end stream id/id = %q/%q, want st-echo and a fresh id", end.StreamID, end.ID)
		}
	})

	t.Run("3 full stream lifecycle", func(t *testing.T) {
		started := make(chan struct{}, 1)
		gate := make(chan struct{})
		reader := &fakeBackfillReader{
			lines: []tailer.Line{
				{Seq: 1, TS: time.Now().UTC(), Level: "info", Message: "first"},
				{Seq: 2, TS: time.Now().UTC(), Level: "error", Message: "second"},
				{Seq: 3, TS: time.Now().UTC(), Level: "warn", Message: "third"},
			},
			gate:    gate,
			started: started,
		}
		h := newBackfillHarness(t, reader, RouterOptions{})
		h.send(Frame{
			Type:     TypeStreamOpen,
			StreamID: "st-life",
			Payload:  json.RawMessage(`{"op":"logs.read","source_id":"1","max_lines":10}`),
		})
		select {
		case <-started:
		case <-time.After(waitFor):
			t.Fatal("the stream never started its read")
		}
		if got := h.router.ActiveStreams(); got != 1 {
			t.Errorf("ActiveStreams while the stream is open = %d, want 1", got)
		}
		close(gate)

		var (
			seqs  []uint64
			lines []string
			end   Frame
		)
		for end.Type == "" {
			f := h.expect()
			if f.StreamID != "st-life" {
				t.Fatalf("a frame for stream %q arrived while only st-life was open", f.StreamID)
			}
			switch f.Type {
			case TypeStreamData:
				var line tailer.Line
				if err := json.Unmarshal(f.Payload, &line); err != nil {
					t.Fatalf("decode line %s: %v", f.Payload, err)
				}
				seqs = append(seqs, f.Seq)
				lines = append(lines, line.Message)
			case TypeStreamEnd:
				end = f
			default:
				t.Fatalf("unexpected %s frame in a stream: %+v", f.Type, f.Error)
			}
		}
		if len(seqs) != 3 {
			t.Fatalf("stream.data frames = %d, want 3", len(seqs))
		}
		for i, seq := range seqs {
			if seq != uint64(i+1) {
				t.Errorf("stream.data seq[%d] = %d, want %d (a gap is how the control plane reads a dropped frame)", i, seq, i+1)
			}
		}
		if got := strings.Join(lines, ","); got != "first,second,third" {
			t.Errorf("lines = %q, want the reader's lines in order", got)
		}
		var ending struct {
			Count int `json:"count"`
		}
		if err := json.Unmarshal(end.Payload, &ending); err != nil {
			t.Fatalf("decode stream.end payload %s: %v", end.Payload, err)
		}
		if ending.Count != 3 {
			t.Errorf("stream.end count = %d, want 3", ending.Count)
		}
		// Nothing follows the terminal frame, and the stream left the table
		// before that frame was sent.
		h.expectNoFrame(quietWindow)
		if got := h.router.ActiveStreams(); got != 0 {
			t.Errorf("ActiveStreams after the terminal frame = %d, want 0", got)
		}
	})

	t.Run("4 per-stream cancellation and isolation", func(t *testing.T) {
		t.Run("a lost socket cancels the stream and its read", func(t *testing.T) {
			started := make(chan struct{}, 1)
			reader := &fakeBackfillReader{block: true, started: started, cancelled: make(chan struct{})}
			h := newBackfillHarness(t, reader, RouterOptions{})
			openBlockingStream(t, h, "st-drop", started)
			st, open := h.router.stream("st-drop")
			if !open {
				t.Fatal("the stream is not registered")
			}

			// Dropping the socket cancels every stream the connection carried:
			// the control plane has already failed them on its side, so a
			// stream kept alive would be work nobody is listening to.
			_ = h.ws.Close()
			select {
			case <-st.ctx.Done():
			case <-time.After(waitFor):
				t.Fatal("the stream's context was not cancelled when the connection dropped")
			}
			select {
			case <-reader.cancelled:
			case <-time.After(waitFor):
				t.Fatal("the blocked read never observed the cancellation")
			}
			waitUntil(t, "the stream table to empty", func() bool { return h.router.ActiveStreams() == 0 })
		})

		t.Run("stream.close is unsupported and changes nothing", func(t *testing.T) {
			started := make(chan struct{}, 2)
			reader := &fakeBackfillReader{block: true, started: started}
			h := newBackfillHarness(t, reader, RouterOptions{})
			openBlockingStream(t, h, "a", started)
			openBlockingStream(t, h, "b", started)
			if got := h.router.ActiveStreams(); got != 2 {
				t.Fatalf("ActiveStreams = %d, want 2", got)
			}
			a, okA := h.router.stream("a")
			b, okB := h.router.stream("b")
			if !okA || !okB {
				t.Fatalf("streams registered: a=%v b=%v, want both", okA, okB)
			}

			// A generic stream.close is not part of the plan's host-action
			// surface: a terminal closes with pty.close, and every other stream
			// ends when the control plane stops its keepalives and the orphan
			// reaper takes it. The frame is therefore an unknown op, answered
			// unsupported on a response frame so the stream it named lives on.
			h.send(Frame{
				ID:       "close-a",
				Type:     TypeRequest,
				StreamID: "a",
				Payload:  json.RawMessage(`{"op":"stream.close"}`),
			})
			resp := h.nextForRequest("close-a")
			if resp.Type != TypeResponse {
				t.Errorf("answer type = %q, want response", resp.Type)
			}
			if got := errorCode(t, resp); got != CodeUnsupported {
				t.Errorf("code = %q, want %q", got, CodeUnsupported)
			}
			// Under the frame-type spelling it is refused the same way.
			h.send(Frame{
				ID:       "close-b",
				Type:     "stream.close",
				StreamID: "b",
				Payload:  json.RawMessage(`{}`),
			})
			resp = h.nextForRequest("close-b")
			if got := errorCode(t, resp); got != CodeUnsupported {
				t.Errorf("frame-typed stream.close code = %q, want %q", got, CodeUnsupported)
			}

			// Neither stream was touched: both contexts are live and both are
			// still registered.
			for _, st := range []*streamState{a, b} {
				select {
				case <-st.ctx.Done():
					t.Fatalf("stream %s was cancelled by a refused stream.close", st.id)
				case <-time.After(quietWindow):
				}
			}
			if got := h.router.ActiveStreams(); got != 2 {
				t.Errorf("ActiveStreams after a refused stream.close = %d, want 2", got)
			}
			h.expectNoFrame(quietWindow)
		})
	})

	t.Run("5 concurrent-stream ceiling", func(t *testing.T) {
		clock := newPTYTestClock(ptyTestEpoch())
		started := make(chan struct{}, 4)
		reader := &fakeBackfillReader{block: true, started: started}
		h := newBackfillHarness(t, reader, RouterOptions{
			MaxStreams:      2,
			Now:             clock.Now,
			StreamReapAfter: 5 * time.Second,
		})
		openBlockingStream(t, h, "s1", started)
		openBlockingStream(t, h, "s2", started)
		if got := h.router.ActiveStreams(); got != 2 {
			t.Fatalf("ActiveStreams at the ceiling = %d, want 2", got)
		}

		// A third stream is refused with busy and is not registered, so a peer
		// that opens streams without closing them cannot grow the agent's
		// goroutine count.
		h.send(Frame{
			Type:     TypeStreamOpen,
			StreamID: "s3",
			Payload:  json.RawMessage(`{"op":"logs.read","source_id":"1"}`),
		})
		f := h.nextForStream("s3")
		if f.Type != TypeStreamError {
			t.Fatalf("third stream answer = %s, want stream.error", f.Type)
		}
		if got := errorCode(t, f); got != CodeBusy {
			t.Errorf("code = %q, want %q", got, CodeBusy)
		}
		if _, open := h.router.stream("s3"); open {
			t.Error("the refused stream was registered")
		}
		if got := h.router.ActiveStreams(); got != 2 {
			t.Errorf("ActiveStreams after a refused stream = %d, want 2", got)
		}

		// A second stream.open naming an id already held is refused too: a
		// duplicate would interleave two frame sequences on one number line.
		h.send(Frame{
			Type:     TypeStreamOpen,
			StreamID: "s1",
			Payload:  json.RawMessage(`{"op":"logs.read","source_id":"1"}`),
		})
		dup := h.nextForStream("s1")
		if dup.Type != TypeStreamError || errorCode(t, dup) != CodeBusy {
			t.Errorf("duplicate stream.open answer = %s %+v, want stream.error busy", dup.Type, dup.Error)
		}

		// A stream frees its slot when the orphan reaper ends it: s1 is left
		// silent, s2 is heartbeated, and the clock passes the reap window. Only
		// the stream whose keepalives stopped is reaped, and the slot it held
		// lets the next stream register.
		clock.Advance(3 * time.Second)
		h.send(Frame{
			ID:       "ka-s2",
			Type:     TypeRequest,
			StreamID: "s2",
			Payload:  json.RawMessage(`{"op":"stream.keepalive"}`),
		})
		time.Sleep(3 * streamReapTick)
		clock.Advance(3 * time.Second)
		waitUntil(t, "the silent stream to be reaped", func() bool { return h.router.ActiveStreams() == 1 })
		if _, open := h.router.stream("s1"); open {
			t.Error("s1 was not reaped although no keepalive arrived for it")
		}
		if _, open := h.router.stream("s2"); !open {
			t.Error("s2 was reaped although keepalives kept arriving for it")
		}
		openBlockingStream(t, h, "s4", started)
		waitUntil(t, "the replacement stream to register", func() bool { return h.router.ActiveStreams() == 2 })
		if _, open := h.router.stream("s4"); !open {
			t.Error("the stream opened after a slot was freed is not registered")
		}
	})

	t.Run("6 unknown operation is answered and logged", func(t *testing.T) {
		logger, logs := captureLogger()
		h := newHarness(t, RouterOptions{Logger: logger}, "")

		// An op outside the closed vocabulary is answered unsupported and never
		// dropped: the control plane would otherwise wait out its own timeout.
		h.send(Frame{
			ID:      "unknown-1",
			Type:    TypeRequest,
			Payload: json.RawMessage(`{"op":"docker.exec"}`),
		})
		resp := h.nextForRequest("unknown-1")
		if resp.Type != TypeResponse {
			t.Errorf("answer type = %q, want response", resp.Type)
		}
		if got := errorCode(t, resp); got != CodeUnsupported {
			t.Errorf("code = %q, want %q", got, CodeUnsupported)
		}
		h.expectNoFrame(quietWindow)
		logs.waitForLine(t, "level=WARN", "docker.exec", "unknown-1")

		// A payload that names no operation at all is a malformed payload
		// rather than an unknown operation: there is no op to log an
		// unsupported refusal against.
		h.send(Frame{
			ID:      "unknown-2",
			Type:    TypeRequest,
			Payload: json.RawMessage(`{"op":""}`),
		})
		resp = h.nextForRequest("unknown-2")
		if got := errorCode(t, resp); got != CodeInvalidPayload {
			t.Errorf("blank op code = %q, want %q", got, CodeInvalidPayload)
		}
		h.expectNoFrame(quietWindow)

		// The same unknown op opening a stream fails that stream with the same
		// stable code and releases the slot it took.
		h.send(Frame{
			Type:     TypeStreamOpen,
			StreamID: "st-unknown",
			Payload:  json.RawMessage(`{"op":"docker.exec"}`),
		})
		f := h.nextForStream("st-unknown")
		if f.Type != TypeStreamError {
			t.Fatalf("unknown streaming op answer = %s, want stream.error", f.Type)
		}
		if got := errorCode(t, f); got != CodeUnsupported {
			t.Errorf("code = %q, want %q", got, CodeUnsupported)
		}
		logs.waitForLine(t, "level=WARN", "stream_id=st-unknown", "code="+CodeUnsupported)
		waitUntil(t, "the refused stream to leave the table", func() bool { return h.router.ActiveStreams() == 0 })
	})

	t.Run("7 malformed payload is refused without touching a dependency", func(t *testing.T) {
		prober := &fakeProber{}
		cfg := harnessConfig(t, filepath.Join(t.TempDir(), "state"), serviceChecksYAML)
		h := newHarness(t, RouterOptions{Config: cfg, Probe: prober.run}, "")

		for i, tc := range []struct {
			name    string
			payload string
		}{
			{name: "missing container id", payload: `{"op":"docker.start"}`},
			{name: "container id of the wrong type", payload: `{"op":"docker.start","container_id":123}`},
			{name: "payload is a string", payload: `"docker.start"`},
			{name: "payload is a number", payload: `7`},
			{name: "no op", payload: `{"container_id":"abc"}`},
			{name: "not an object", payload: `[1,2,3]`},
			{name: "probe check_ids not a list", payload: `{"op":"probe.run","check_ids":"all"}`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				id := fmt.Sprintf("bad-%d", i)
				h.send(Frame{ID: id, Type: TypeRequest, Payload: json.RawMessage(tc.payload)})
				resp := h.nextForRequest(id)
				if resp.Type != TypeResponse {
					t.Errorf("answer type = %q, want response", resp.Type)
				}
				if got := errorCode(t, resp); got != CodeInvalidPayload {
					t.Errorf("code = %q, want %q", got, CodeInvalidPayload)
				}
				if len(resp.Payload) != 0 {
					t.Errorf("a refused payload was answered with a body: %s", resp.Payload)
				}
				// No dependency was reached: a docker op that got as far as the
				// (absent) runtime would have answered runtime_unavailable, and
				// the prober would have recorded a batch.
				h.expectNoFrame(quietWindow)
			})
		}
		if calls := len(prober.calls()); calls != 0 {
			t.Errorf("probe.run ran %d times for malformed payloads, want 0", calls)
		}
		// The connection survives a malformed frame: the frame costs its own
		// answer and nothing else.
		h.send(Frame{ID: "after-bad", Type: TypeRequest, Payload: json.RawMessage(`{"op":"probe.run"}`)})
		if resp := h.nextForRequest("after-bad"); resp.Error != nil {
			t.Fatalf("the connection did not survive the malformed frames: %+v", resp.Error)
		}
	})

	t.Run("8 config.sync validated through the applier", func(t *testing.T) {
		applier := &fakeApplier{}
		logger, logs := captureLogger()
		cfg := harnessConfig(t, filepath.Join(t.TempDir(), "state"), logSourceYAML)
		h := newHarness(t, RouterOptions{Config: cfg, Logger: logger, OnConfig: applier.adopt}, "")

		// A push naming an out-of-root log source and a deployment target the
		// host never granted is admitted around those entries: the valid
		// service check installs, the refusals travel in the existing response
		// frame, and neither the logger nor the answer echoes the rest of the
		// payload.
		const marker = "MARKER-NEVER-ECHOED"
		push := `{"log_sources":[{"id":"9","path":"/etc/shadow","allowed_roots":["/var/log/fleetview"]}],` +
			`"deployment_targets":[{"id":"7","repo_path":"/etc","remote":"origin","branch":"main","service_kind":"systemd","service_name":"demo.service"}],` +
			`"service_checks":[{"id":"1","name":"` + marker + `","kind":"tcp","target":"127.0.0.1","port":80}]}`
		h.send(Frame{ID: "cs-bad", Type: TypeConfigSync, Payload: json.RawMessage(push)})
		resp := h.nextForRequest("cs-bad")
		if resp.Type != TypeResponse {
			t.Fatalf("answer type = %q, want response", resp.Type)
		}
		if resp.Error != nil {
			t.Fatalf("a push with refused entries was answered with an error: %+v", resp.Error)
		}
		var partial struct {
			Applied           bool               `json:"applied"`
			LogSources        int                `json:"log_sources"`
			DeploymentTargets int                `json:"deployment_targets"`
			ServiceChecks     int                `json:"service_checks"`
			Rejected          []config.Rejection `json:"rejected"`
		}
		if err := json.Unmarshal(resp.Payload, &partial); err != nil {
			t.Fatalf("decode config.sync answer %s: %v", resp.Payload, err)
		}
		if !partial.Applied {
			t.Errorf("config.sync answer = %s, want applied true", resp.Payload)
		}
		if partial.LogSources != 0 || partial.DeploymentTargets != 0 || partial.ServiceChecks != 1 {
			t.Errorf("admitted counts = %d/%d/%d, want 0/0/1", partial.LogSources, partial.DeploymentTargets, partial.ServiceChecks)
		}
		if len(partial.Rejected) != 2 {
			t.Fatalf("rejected = %+v, want the refused log source and deployment target", partial.Rejected)
		}
		if got := partial.Rejected[0]; got.List != config.ListLogSources || got.Index != 0 || got.ID != "9" {
			t.Errorf("first rejection = %+v, want the refused log source", got)
		}
		for _, want := range []string{"log_sources[0].path", "/etc/shadow", "outside the locally granted roots"} {
			if !strings.Contains(partial.Rejected[0].Reason, want) {
				t.Errorf("log-source rejection %q does not name %q", partial.Rejected[0].Reason, want)
			}
		}
		if got := partial.Rejected[1]; got.List != config.ListDeploymentTargets || got.Index != 0 || got.ID != "7" {
			t.Errorf("second rejection = %+v, want the refused deployment target", got)
		}
		if !strings.Contains(partial.Rejected[1].Reason, "deployment_targets[0].repo_path") {
			t.Errorf("deployment-target rejection %q does not name the checkout", partial.Rejected[1].Reason)
		}
		for _, rejection := range partial.Rejected {
			if strings.Contains(rejection.Reason, marker) {
				t.Errorf("the refusal echoed a payload it refused: %s", rejection.Reason)
			}
		}
		line := logs.waitForLine(t, "level=WARN", "config.sync refused", "log_sources[0].path")
		if strings.Contains(line, marker) {
			t.Errorf("the refusal echoed a payload it refused: %s", line)
		}
		h.expectNoFrame(quietWindow)

		// The valid sibling applied: the check is the configuration the router
		// holds, the applier was handed it once, and the effective file carries
		// the admitted subset rather than the raw push.
		if got := h.router.Config(); len(got.LogSources) != 0 || len(got.DeploymentTargets) != 0 || len(got.ServiceChecks) != 1 {
			t.Errorf("configuration after the push = %+v, want only the admitted check", got)
		}
		adopted := applier.configs()
		if len(adopted) != 1 || len(adopted[0].ServiceChecks) != 1 || len(adopted[0].LogSources) != 0 {
			t.Errorf("OnConfig received %d configurations, want once with the admitted subset", len(adopted))
		}
		effective, err := config.LoadEffective(cfg.StateDir)
		if err != nil {
			t.Fatalf("the effective configuration was not persisted: %v", err)
		}
		if len(effective.LogSources) != 0 || len(effective.DeploymentTargets) != 0 || len(effective.ServiceChecks) != 1 {
			t.Errorf("persisted payload = %+v, want the admitted subset only", effective)
		}

		// A push carrying a field this build does not know is still refused
		// whole: an unknown key is refused rather than dropped, so a reshaped
		// payload cannot clear the managed lists.
		h.send(Frame{
			ID:      "cs-bad-2",
			Type:    TypeConfigSync,
			Payload: json.RawMessage(`{"log_sources":[{"id":"9","path":"/var/log/fleetview/app.log","allowed_roots":["/var/log/fleetview"],"unexpected":1}],"deployment_targets":[],"service_checks":[]}`),
		})
		refused := h.nextForRequest("cs-bad-2")
		if got := errorCode(t, refused); got != CodeInvalidPayload {
			t.Errorf("unknown-field push code = %q, want %q", got, CodeInvalidPayload)
		}
		if len(refused.Payload) != 0 {
			t.Errorf("a wholly refused push was answered with a body: %s", refused.Payload)
		}
		if n := len(applier.configs()); n != 1 {
			t.Errorf("OnConfig ran %d times after the wholly refused push, want 1", n)
		}

		// An accepted push installs the configuration, hands it to the applier
		// and persists it so a restart resumes from it.
		h.send(Frame{
			ID:      "cs-ok",
			Type:    TypeConfigSync,
			Payload: json.RawMessage(`{"log_sources":[{"id":"2","path":"/var/log/fleetview/access.log","allowed_roots":["/var/log/fleetview"]}],"deployment_targets":[],"service_checks":[]}`),
		})
		resp = h.nextForRequest("cs-ok")
		if resp.Error != nil {
			t.Fatalf("config.sync refused: %+v", resp.Error)
		}
		var applied struct {
			Applied    bool  `json:"applied"`
			LogSources int   `json:"log_sources"`
			Rejected   []any `json:"rejected"`
		}
		if err := json.Unmarshal(resp.Payload, &applied); err != nil {
			t.Fatalf("decode config.sync answer %s: %v", resp.Payload, err)
		}
		if !applied.Applied {
			t.Errorf("config.sync answer = %s, want applied true", resp.Payload)
		}
		if applied.LogSources != 1 {
			t.Errorf("config.sync answer = %s, want the one admitted log source", resp.Payload)
		}
		if applied.Rejected != nil {
			t.Errorf("config.sync answer = %s, want no rejected member on a fully admitted push", resp.Payload)
		}
		if got := h.router.Config(); len(got.LogSources) != 1 || got.LogSources[0].ID != "2" {
			t.Errorf("log sources after the push = %+v, want the pushed source", got.LogSources)
		}
		adopted = applier.configs()
		if len(adopted) != 2 || len(adopted[1].LogSources) != 1 || adopted[1].LogSources[0].ID != "2" {
			t.Errorf("OnConfig received %d configurations, want the second carrying the pushed source", len(adopted))
		}
		effective, err = config.LoadEffective(cfg.StateDir)
		if err != nil {
			t.Fatalf("the effective configuration was not persisted: %v", err)
		}
		if len(effective.LogSources) != 1 || effective.LogSources[0].ID != "2" {
			t.Errorf("persisted log sources = %+v, want the pushed source", effective.LogSources)
		}
		h.expectNoFrame(quietWindow)
	})

	t.Run("9 probe.run answers positionally", func(t *testing.T) {
		prober := &fakeProber{results: []probe.Result{
			{Name: "nginx", Status: probe.StatusOK, LatencyMS: 4},
			{Name: "redis", Status: probe.StatusDown, LatencyMS: 900, Detail: "connection_refused"},
		}}
		cfg := harnessConfig(t, filepath.Join(t.TempDir(), "state"), serviceChecksYAML)
		h := newHarness(t, RouterOptions{Config: cfg, Probe: prober.run}, "")

		h.send(Frame{ID: "probe-1", Type: TypeRequest, Payload: json.RawMessage(`{"op":"probe.run"}`)})
		resp := h.nextForRequest("probe-1")
		if resp.Error != nil {
			t.Fatalf("probe.run failed: %+v", resp.Error)
		}
		// One response carries both results: the answer is one frame, not one
		// per check.
		h.expectNoFrame(quietWindow)
		var body struct {
			Results []probe.Result `json:"results"`
		}
		if err := json.Unmarshal(resp.Payload, &body); err != nil {
			t.Fatalf("decode probe.run answer %s: %v", resp.Payload, err)
		}
		if len(body.Results) != 2 {
			t.Fatalf("results = %d, want one per configured check", len(body.Results))
		}
		if body.Results[0].Name != "nginx" || body.Results[1].Name != "redis" {
			t.Errorf("results = %+v, want the checks in the order they were configured", body.Results)
		}
		if body.Results[1].Status != probe.StatusDown || body.Results[1].Detail != "connection_refused" {
			t.Errorf("second result = %+v, want the prober's second result unchanged", body.Results[1])
		}
		// The prober ran once, over both configured checks, in configuration
		// order, so results[i] belongs to checks[i].
		batches := prober.calls()
		if len(batches) != 1 {
			t.Fatalf("the prober ran %d times, want once", len(batches))
		}
		if len(batches[0]) != 2 {
			t.Fatalf("the prober was handed %d checks, want 2", len(batches[0]))
		}
		if batches[0][0].ID != "1" || batches[0][1].ID != "2" {
			t.Errorf("prober received %q then %q, want the configured order", batches[0][0].ID, batches[0][1].ID)
		}
	})

	t.Run("10 pty.open limits and stream control", func(t *testing.T) {
		shell := "/bin/sh"
		if _, err := os.Stat(shell); err != nil {
			t.Skipf("%s is not present on this host", shell)
		}
		extra := "pty:\n  shell: " + shell + "\n  idle_timeout: 60s\n  max_sessions: 1\n"
		cfg := harnessConfig(t, filepath.Join(t.TempDir(), "state"), extra)
		mgr := NewPTYManager(PTYOptions{Limits: cfg.PTY.Limits(), Log: quietLogger()})
		h := newHarness(t, RouterOptions{Config: cfg, PTY: mgr}, "")

		// A size the kernel would have to allocate or xterm.js could not draw is
		// refused before a shell is spawned, and no session slot is left taken.
		for _, tc := range []struct {
			name    string
			payload string
		}{
			{name: "cols zero", payload: `{"op":"pty.open","session_id":"s1","cols":0,"rows":24}`},
			{name: "cols above the ceiling", payload: `{"op":"pty.open","session_id":"s1","cols":1001,"rows":24}`},
			{name: "rows zero", payload: `{"op":"pty.open","session_id":"s1","cols":80,"rows":0}`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				h.send(Frame{Type: TypeStreamOpen, StreamID: "pty-bad", Payload: json.RawMessage(tc.payload)})
				f := h.nextForStream("pty-bad")
				if f.Type != TypeStreamError {
					t.Fatalf("frame = %s %+v, want stream.error", f.Type, f.Error)
				}
				if got := errorCode(t, f); got != CodeInvalidPayload {
					t.Errorf("code = %q, want %q", got, CodeInvalidPayload)
				}
				if got := mgr.Sessions(); got != 0 {
					t.Errorf("%d sessions were left open", got)
				}
			})
		}

		// A real shell so the operator's input can be seen reaching the
		// session's Write: the shell runs what the frame spelled and prints the
		// answer. It is closed before the test returns.
		h.send(Frame{
			Type:     TypeStreamOpen,
			StreamID: "term-ctl",
			Payload:  json.RawMessage(`{"op":"pty.open","session_id":"sess-ctl","cols":80,"rows":24}`),
		})
		waitForTerminalSession(t, h, "term-ctl")
		h.send(Frame{
			ID:       "in-1",
			Type:     TypeRequest,
			StreamID: "term-ctl",
			Payload:  json.RawMessage(`{"op":"pty.input","data":"echo fv-$((6*7))\n"}`),
		})

		var output strings.Builder
		deadline := time.After(waitFor)
		for !strings.Contains(output.String(), "fv-42") {
			select {
			case f := <-h.inbound:
				if f.Type == TypeStreamData && f.StreamID == "term-ctl" {
					var chunk struct {
						Data string `json:"data"`
					}
					if err := json.Unmarshal(f.Payload, &chunk); err != nil {
						t.Fatalf("decode pty chunk: %v", err)
					}
					output.WriteString(chunk.Data)
				}
			case <-deadline:
				t.Fatalf("the shell printed no answer; output so far: %q", output.String())
			}
		}

		// pty.close closes the session: the shell is told, the slot is
		// released, and the stream ends with the session's own reason.
		h.send(Frame{
			ID:       "close-term",
			Type:     TypeRequest,
			StreamID: "term-ctl",
			Payload:  json.RawMessage(`{"op":"pty.close"}`),
		})
		var end Frame
		closing := time.After(waitFor)
		for end.Type == "" {
			select {
			case f := <-h.inbound:
				if f.StreamID == "term-ctl" && (f.Type == TypeStreamEnd || f.Type == TypeStreamError) {
					end = f
				}
			case <-closing:
				t.Fatalf("no terminal frame arrived; last = %+v", end)
			}
		}
		if end.Type != TypeStreamEnd {
			t.Fatalf("terminal frame = %s %+v, want stream.end", end.Type, end.Error)
		}
		var ending struct {
			ExitCode int    `json:"exit_code"`
			Reason   string `json:"reason"`
		}
		if err := json.Unmarshal(end.Payload, &ending); err != nil {
			t.Fatalf("decode stream.end payload %s: %v", end.Payload, err)
		}
		if ending.Reason != ReasonPeerClose {
			t.Errorf("reason = %q, want %q", ending.Reason, ReasonPeerClose)
		}
		waitUntil(t, "the session to close", func() bool { return mgr.Sessions() == 0 })
	})

	t.Run("11 Close cancels every stream and sends nothing", func(t *testing.T) {
		started := make(chan struct{}, 2)
		reader := &fakeBackfillReader{block: true, started: started, cancelled: make(chan struct{})}
		h := newBackfillHarness(t, reader, RouterOptions{})
		openBlockingStream(t, h, "c1", started)
		openBlockingStream(t, h, "c2", started)
		if got := h.router.ActiveStreams(); got != 2 {
			t.Fatalf("ActiveStreams = %d, want 2", got)
		}
		open := make([]*streamState, 0, 2)
		for _, id := range []string{"c1", "c2"} {
			st, ok := h.router.stream(id)
			if !ok {
				t.Fatalf("stream %s is not registered", id)
			}
			open = append(open, st)
		}

		// Close is the shutdown path: it cancels every stream the connection
		// carried and sends nothing, because the connection is going away.
		h.router.Close()

		if got := h.router.ActiveStreams(); got != 0 {
			t.Errorf("ActiveStreams after Close = %d, want 0", got)
		}
		for _, st := range open {
			select {
			case <-st.ctx.Done():
			case <-time.After(waitFor):
				t.Fatalf("stream %s was not cancelled by Close", st.id)
			}
		}
		select {
		case <-reader.cancelled:
		case <-time.After(waitFor):
			t.Fatal("the blocked read never observed the cancellation")
		}
		h.expectNoFrame(quietWindow)

		// A stream opened after Close is refused rather than started, so a
		// shutting-down agent does not take on new work.
		h.send(Frame{
			Type:     TypeStreamOpen,
			StreamID: "c3",
			Payload:  json.RawMessage(`{"op":"logs.read","source_id":"1"}`),
		})
		f := h.nextForStream("c3")
		if f.Type != TypeStreamError {
			t.Fatalf("stream opened after Close = %s, want stream.error", f.Type)
		}
		if got := errorCode(t, f); got != CodeBusy {
			t.Errorf("code = %q, want %q", got, CodeBusy)
		}
	})
}

// ---------------------------------------------------------------------------
// Error paths beside the eleven cases
// ---------------------------------------------------------------------------

// A config.sync whose payload validates but whose persistence fails is refused
// with the same code, and the refusal record scrubs the agent token from the
// state_dir path that the persistence error names: a state_dir path can embed
// the credential (AAP §0.14.1: agent logs are always safe to paste).
func TestRouterConfigSyncRefusalScrubsTheToken(t *testing.T) {
	const token = "agent-token-must-not-leak-configsync"

	// A regular file standing where a state directory component would go makes
	// os.MkdirAll fail ENOTDIR, and the error text names the state dir under a
	// regular file whose name embeds the token.
	blocker := filepath.Join(t.TempDir(), token)
	if err := os.WriteFile(blocker, []byte("not a directory\n"), 0o600); err != nil {
		t.Fatalf("write the blocking file: %v", err)
	}
	cfg := harnessConfig(t, filepath.Join(blocker, "state"), "")
	logger, logs := captureLogger()
	h := newHarness(t, RouterOptions{Config: cfg, Logger: logger, Token: token}, "")

	h.send(Frame{
		ID:      "cs-persist-fail",
		Type:    TypeConfigSync,
		Payload: json.RawMessage(`{"log_sources":[],"deployment_targets":[],"service_checks":[]}`),
	})
	resp := h.nextForRequest("cs-persist-fail")
	if resp.Type != TypeResponse {
		t.Fatalf("answer type = %q, want response", resp.Type)
	}
	if got := errorCode(t, resp); got != CodeInvalidPayload {
		t.Errorf("code = %q, want %q", got, CodeInvalidPayload)
	}
	line := logs.waitForLine(t, "level=WARN", "config.sync refused")
	if !strings.Contains(line, "[redacted]") {
		t.Errorf("the refusal record did not redact the token in the state_dir path: %s", line)
	}
	out := logs.String()
	if strings.Contains(out, token) {
		t.Fatalf("the agent token reached a router log record: %s", out)
	}
	if strings.Contains(out, token[:16]) {
		t.Fatalf("a prefix of the agent token reached a router log record: %s", out)
	}
	h.expectNoFrame(quietWindow)
}

// TestRedactedErrorStringScrubsBeforeTheBound puts the token across errString's
// byte cut: the redaction has to run on the whole error first, or the clipped
// text would carry a prefix of the token that no later match can scrub.
func TestRedactedErrorStringScrubsBeforeTheBound(t *testing.T) {
	const token = "agent-token-must-not-leak-boundary"
	cut := maxLogErrorBytes - len(logErrorEllipsis)
	// The token starts inside the kept span and ends past the cut, so errString
	// alone would keep its first bytes and drop the rest.
	prefix := strings.Repeat("a", cut-13)
	err := errors.New(prefix + token + strings.Repeat("b", maxLogErrorBytes))

	got := redactedErrorString(token, err)
	if strings.Contains(got, token[:8]) {
		t.Fatalf("a prefix of the token survived the cut: %s", got)
	}
	if !strings.Contains(got, "[redacted]") {
		t.Errorf("the token was not redacted: %s", got)
	}
	if len(got) > maxLogErrorBytes {
		t.Errorf("redacted error is %d bytes, want at most %d", len(got), maxLogErrorBytes)
	}
	if redactedErrorString(token, nil) != "" {
		t.Errorf("redactedErrorString(nil) = %q, want the empty string", redactedErrorString(token, nil))
	}
}

// A streaming operation that arrives as a one-shot request is refused for what
// it is: the control plane carries its stream id and its frames on a
// stream.open, so a request frame has nowhere to put either.
func TestRouterRefusesAStreamOperationSentAsARequest(t *testing.T) {
	h := newHarness(t, RouterOptions{}, "")
	for _, op := range []string{OpDeployRun, OpDockerLogs} {
		id := "stream-op-" + op
		h.send(Frame{ID: id, Type: TypeRequest, Payload: json.RawMessage(`{"op":"` + op + `"}`)})
		resp := h.nextForRequest(id)
		if got := errorCode(t, resp); got != CodeUnsupported {
			t.Errorf("%s as a request code = %q, want %q", op, got, CodeUnsupported)
		}
	}
	h.expectNoFrame(quietWindow)
}

// A host with no terminal manager answers pty.open with pty_unavailable rather
// than dropping the frame, so the dashboard shows why a shell cannot be opened.
func TestRouterPTYOpenWithoutAManagerIsPtyUnavailable(t *testing.T) {
	h := newHarness(t, RouterOptions{}, "")
	h.send(Frame{
		Type:     TypeStreamOpen,
		StreamID: "pty-1",
		Payload:  json.RawMessage(`{"op":"pty.open","session_id":"s1","cols":80,"rows":24}`),
	})
	f := h.nextForStream("pty-1")
	if f.Type != TypeStreamError {
		t.Fatalf("frame = %s, want stream.error", f.Type)
	}
	if got := errorCode(t, f); got != CodePtyUnavailable {
		t.Errorf("code = %q, want %q", got, CodePtyUnavailable)
	}
	waitUntil(t, "the refused stream to leave the table", func() bool { return h.router.ActiveStreams() == 0 })
}

// A logs.read naming a source the host was never configured with fails the
// stream with unknown_source, and the reader is never asked to open anything.
func TestRouterFailsALogsReadOnAnUnknownSource(t *testing.T) {
	reader := &fakeBackfillReader{}
	h := newBackfillHarness(t, reader, RouterOptions{})

	h.send(Frame{
		Type:     TypeStreamOpen,
		StreamID: "st-2",
		Payload:  json.RawMessage(`{"op":"logs.read","source_id":"77"}`),
	})
	f := h.nextForStream("st-2")
	if f.Type != TypeStreamError {
		t.Fatalf("frame = %s, want stream.error", f.Type)
	}
	if got := errorCode(t, f); got != CodeUnknownSource {
		t.Errorf("code = %q, want %q", got, CodeUnknownSource)
	}
}

// check_ids narrows a probe.run to the named checks, and an id naming nothing
// configured is refused rather than answered with an empty batch.
func TestRouterProbeRunSelectsNamedChecks(t *testing.T) {
	prober := &fakeProber{}
	cfg := harnessConfig(t, filepath.Join(t.TempDir(), "state"), serviceChecksYAML)
	h := newHarness(t, RouterOptions{Config: cfg, Probe: prober.run}, "")

	h.send(Frame{ID: "p2", Type: TypeRequest, Payload: json.RawMessage(`{"op":"probe.run","check_ids":["2"]}`)})
	resp := h.nextForRequest("p2")
	if resp.Error != nil {
		t.Fatalf("probe.run with check_ids failed: %+v", resp.Error)
	}
	var one struct {
		Results []probe.Result `json:"results"`
	}
	if err := json.Unmarshal(resp.Payload, &one); err != nil {
		t.Fatalf("decode probe.run answer: %v", err)
	}
	if len(one.Results) != 1 || one.Results[0].Name != "redis" {
		t.Errorf("results = %+v, want only the named check", one.Results)
	}
	batches := prober.calls()
	if len(batches) != 1 || len(batches[0]) != 1 || batches[0][0].ID != "2" {
		t.Errorf("the prober was handed %+v, want only check 2", batches)
	}

	h.send(Frame{ID: "p3", Type: TypeRequest, Payload: json.RawMessage(`{"op":"probe.run","check_ids":["nope"]}`)})
	if got := errorCode(t, h.nextForRequest("p3")); got != CodeInvalidPayload {
		t.Errorf("unknown check id code = %q, want %q", got, CodeInvalidPayload)
	}
}

// A deploy with no configured target fails its stream with deploy_failed, and a
// deploy naming no target id is a malformed payload: neither reaches a command.
func TestRouterDeployWithoutAConfiguredTargetFails(t *testing.T) {
	h := newHarness(t, RouterOptions{Deployer: NewDeployer(nil, quietLogger(), nil)}, "")
	h.send(Frame{
		Type:     TypeStreamOpen,
		StreamID: "dep-1",
		Payload:  json.RawMessage(`{"op":"deploy.run","target_id":7,"revision":null,"request_id":"req-1"}`),
	})
	f := h.nextForStream("dep-1")
	if f.Type != TypeStreamError {
		t.Fatalf("frame = %s, want stream.error", f.Type)
	}
	if got := errorCode(t, f); got != CodeDeployFailed {
		t.Errorf("code = %q, want %q", got, CodeDeployFailed)
	}
}

// A rollback with no target id is refused before any target lookup, so the
// control plane learns the request was malformed rather than that the host has
// no such target.
func TestRouterDeployRequiresATargetID(t *testing.T) {
	h := newHarness(t, RouterOptions{Deployer: NewDeployer(nil, quietLogger(), nil)}, "")
	h.send(Frame{
		Type:     TypeStreamOpen,
		StreamID: "dep-2",
		Payload:  json.RawMessage(`{"op":"deploy.rollback","revision":"abc","request_id":"req-2"}`),
	})
	f := h.nextForStream("dep-2")
	if f.Type != TypeStreamError {
		t.Fatalf("frame = %s, want stream.error", f.Type)
	}
	if got := errorCode(t, f); got != CodeInvalidPayload {
		t.Errorf("code = %q, want %q", got, CodeInvalidPayload)
	}
}

// A deploy or rollback whose configured checkout is not on this host is refused
// with repo_path_unavailable (plan 0.7.2), the same way a systemd target on a
// host without systemctl is: the code travels on stream.error — the only part
// of a FrameError that reaches the wire — and no command runs. The message
// stays on the host, where the router logs it beside the stream id, naming the
// path an administrator has to fix.
func TestRouterRefusesADeployWhoseCheckoutIsMissing(t *testing.T) {
	checkout := filepath.Join(t.TempDir(), "no-such-checkout")
	target := config.DeploymentTarget{
		ID: "1", RepoPath: checkout, Remote: "origin", Branch: "main",
		ServiceKind: "compose", ServiceName: "demo",
		ComposeFile: filepath.Join(checkout, "docker-compose.yml"),
	}
	rec := newRecorder()
	deployer := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	deployer.exec = rec.exec
	logger, logs := captureLogger()
	h := newHarness(t, RouterOptions{Deployer: deployer, Logger: logger}, "")

	cases := []struct {
		name     string
		streamID string
		payload  string
	}{
		{
			name:     "deploy.run",
			streamID: "dep-missing-path",
			payload: `{"op":"deploy.run","target_id":1,"revision":null,` +
				`"request_id":"req-missing-path"}`,
		},
		{
			name:     "deploy.rollback",
			streamID: "dep-missing-path-rollback",
			payload: `{"op":"deploy.rollback","target_id":1,"revision":"` + strings.Repeat("a", 40) + `",` +
				`"request_id":"req-missing-path-rollback"}`,
		},
	}
	for _, tc := range cases {
		h.send(Frame{
			Type:     TypeStreamOpen,
			StreamID: tc.streamID,
			Payload:  json.RawMessage(tc.payload),
		})
		f := h.nextForStream(tc.streamID)
		if f.Type != TypeStreamError {
			t.Fatalf("%s frame = %s, want stream.error", tc.name, f.Type)
		}
		if got := errorCode(t, f); got != CodeRepoPathUnavailable {
			t.Errorf("%s code = %q, want %q", tc.name, got, CodeRepoPathUnavailable)
		}
		logs.waitForLine(t, "level=WARN", "stream failed", tc.streamID, "code="+CodeRepoPathUnavailable, checkout)
	}
	assertZeroCalls(t, rec)
}

// ---------------------------------------------------------------------------
// Deep paths: a real shell and a real deployer
// ---------------------------------------------------------------------------

// TestRouterRunsATerminalSessionEndToEnd drives a real login shell over the
// router: keystrokes reach the PTY, a resize reaches the shell's own idea of
// its window, and pty.close ends the stream with the session's reason.
func TestRouterRunsATerminalSessionEndToEnd(t *testing.T) {
	shell := "/bin/sh"
	if _, err := os.Stat(shell); err != nil {
		t.Skipf("%s is not present on this host", shell)
	}
	extra := `pty:
  shell: ` + shell + `
  idle_timeout: 60s
  max_sessions: 1
`
	cfg := harnessConfig(t, filepath.Join(t.TempDir(), "state"), extra)
	mgr := NewPTYManager(PTYOptions{Limits: cfg.PTY.Limits(), Log: quietLogger()})
	h := newHarness(t, RouterOptions{Config: cfg, PTY: mgr}, "")

	h.send(Frame{
		Type:     TypeStreamOpen,
		StreamID: "term-1",
		Payload:  json.RawMessage(`{"op":"pty.open","session_id":"sess-1","cols":80,"rows":24}`),
	})

	// Wait until the shell has opened and the stream holds its session, then
	// type a command and read its output.
	waitForTerminalSession(t, h, "term-1")
	h.send(Frame{
		ID:       "in-1",
		Type:     TypeRequest,
		StreamID: "term-1",
		Payload:  json.RawMessage(`{"op":"pty.input","data":"echo fleetview-$((6*7))\n"}`),
	})

	var output strings.Builder
	deadline := time.After(waitFor)
	for !strings.Contains(output.String(), "fleetview-42") {
		select {
		case f := <-h.inbound:
			if f.Type == TypeStreamData && f.StreamID == "term-1" {
				var chunk struct {
					Data string `json:"data"`
				}
				if err := json.Unmarshal(f.Payload, &chunk); err != nil {
					t.Fatalf("decode pty chunk: %v", err)
				}
				output.WriteString(chunk.Data)
			}
		case <-deadline:
			t.Fatalf("the shell printed no answer; output so far: %q", output.String())
		}
	}

	// A resize is applied and is visible to the shell: stty reports the size.
	h.send(Frame{
		ID:       "rs-1",
		Type:     TypeRequest,
		StreamID: "term-1",
		Payload:  json.RawMessage(`{"op":"pty.resize","cols":100,"rows":40}`),
	})
	h.send(Frame{
		ID:       "in-2",
		Type:     TypeRequest,
		StreamID: "term-1",
		Payload:  json.RawMessage(`{"op":"pty.input","data":"stty size\n"}`),
	})
	deadline = time.After(waitFor)
	for !strings.Contains(output.String(), "40 100") {
		select {
		case f := <-h.inbound:
			if f.Type == TypeStreamData && f.StreamID == "term-1" {
				var chunk struct {
					Data string `json:"data"`
				}
				if err := json.Unmarshal(f.Payload, &chunk); err != nil {
					t.Fatalf("decode pty chunk: %v", err)
				}
				output.WriteString(chunk.Data)
			}
		case <-deadline:
			t.Fatalf("stty reported no size; output so far: %q", output.String())
		}
	}

	// pty.close ends the session with peer_close, which reaches the stream's
	// terminal frame.
	h.send(Frame{
		ID:       "pc-1",
		Type:     TypeRequest,
		StreamID: "term-1",
		Payload:  json.RawMessage(`{"op":"pty.close"}`),
	})
	var end Frame
	deadline = time.After(waitFor)
	for {
		select {
		case f := <-h.inbound:
			if f.StreamID == "term-1" && (f.Type == TypeStreamEnd || f.Type == TypeStreamError) {
				end = f
			}
		case <-deadline:
			t.Fatalf("no terminal frame arrived; last = %+v", end)
		}
		if end.Type != "" {
			break
		}
	}
	if end.Type != TypeStreamEnd {
		t.Fatalf("terminal frame = %s %+v, want stream.end", end.Type, end.Error)
	}
	var ending struct {
		ExitCode int    `json:"exit_code"`
		Reason   string `json:"reason"`
	}
	if err := json.Unmarshal(end.Payload, &ending); err != nil {
		t.Fatalf("decode stream.end payload %s: %v", end.Payload, err)
	}
	if ending.Reason != ReasonPeerClose {
		t.Errorf("reason = %q, want %q", ending.Reason, ReasonPeerClose)
	}
	waitUntil(t, "the session to close", func() bool { return mgr.Sessions() == 0 })
}

// TestRouterPtyPauseHoldsOutputUntilResume is plan 0.4.5's terminal flow
// control reaching the agent: pty.pause stops the stream emitting stream.data
// frames and pty.resume lets them flow again. The marker is printed by an
// arithmetic expansion so the echo of the typed command can never be mistaken
// for the program's output.
func TestRouterPtyPauseHoldsOutputUntilResume(t *testing.T) {
	shell := "/bin/sh"
	if _, err := os.Stat(shell); err != nil {
		t.Skipf("%s is not present on this host", shell)
	}
	extra := "pty:\n  shell: " + shell + "\n  idle_timeout: 60s\n  max_sessions: 1\n"
	cfg := harnessConfig(t, filepath.Join(t.TempDir(), "state"), extra)
	mgr := NewPTYManager(PTYOptions{Limits: cfg.PTY.Limits(), Log: quietLogger()})
	h := newHarness(t, RouterOptions{Config: cfg, PTY: mgr}, "")

	h.send(Frame{
		Type:     TypeStreamOpen,
		StreamID: "term-flow",
		Payload:  json.RawMessage(`{"op":"pty.open","session_id":"sess-flow","cols":80,"rows":24}`),
	})
	waitForTerminalSession(t, h, "term-flow")

	// A program that prints a tick every 50ms: a stream that is still draining
	// the PTY emits a frame every tick, so silence is the pause gate holding
	// and nothing else. The marker is printed by an arithmetic expansion, so
	// the echo of the typed command cannot carry it.
	h.send(Frame{
		ID:       "in-ticks",
		Type:     TypeRequest,
		StreamID: "term-flow",
		Payload:  json.RawMessage(`{"op":"pty.input","data":"while true; do echo PTY-$((6*7))-TICK; sleep 0.05; done\n"}`),
	})
	ptyAwaitRouterOutput(t, h, "term-flow", "PTY-42-TICK", waitFor)

	// Pause takes effect on the reader's next pass, so a read already in flight
	// may still deliver one chunk: drain it, then require the stream to be
	// silent while the program keeps producing.
	h.send(Frame{
		ID:       "pause-1",
		Type:     TypeRequest,
		StreamID: "term-flow",
		Payload:  json.RawMessage(`{"op":"pty.pause"}`),
	})
	time.Sleep(400 * time.Millisecond)
draining:
	for {
		select {
		case f := <-h.inbound:
			if f.Type == TypeResponse || f.Type == TypeStreamError || f.Type == TypeStreamEnd {
				t.Fatalf("pty.pause was answered with %s %+v", f.Type, f.Error)
			}
		default:
			break draining
		}
	}
	h.expectNoFrame(600 * time.Millisecond)

	// The resume reaches the agent under its own op name as the frame type, the
	// second spelling the router honours, and the backlogged ticks flow again.
	h.send(Frame{Type: OpPtyResume, StreamID: "term-flow", Payload: json.RawMessage(`{}`)})
	ptyAwaitRouterOutput(t, h, "term-flow", "PTY-42-TICK", waitFor)

	h.send(Frame{
		ID:       "close-flow",
		Type:     TypeRequest,
		StreamID: "term-flow",
		Payload:  json.RawMessage(`{"op":"pty.close"}`),
	})
	end := awaitStreamTerminal(t, h, "term-flow", waitFor)
	var ending struct {
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(end.Payload, &ending); err != nil {
		t.Fatalf("decode stream.end payload %s: %v", end.Payload, err)
	}
	if ending.Reason != ReasonPeerClose {
		t.Errorf("reason = %q, want %q", ending.Reason, ReasonPeerClose)
	}
	waitUntil(t, "the session to close", func() bool { return mgr.Sessions() == 0 })
}

// TestRouterPtyFlowControlRefusesAStreamWithNoSession: pty.pause and pty.resume
// act on a terminal session, so a stream that owns none answers
// CodeInvalidPayload exactly as pty.resize does, on a response frame that does
// not end the stream.
func TestRouterPtyFlowControlRefusesAStreamWithNoSession(t *testing.T) {
	started := make(chan struct{}, 1)
	reader := &fakeBackfillReader{block: true, started: started}
	h := newBackfillHarness(t, reader, RouterOptions{})
	openBlockingStream(t, h, "logs-flow", started)

	for _, op := range []string{OpPtyPause, OpPtyResume} {
		id := "ctl-" + op
		h.send(Frame{
			ID:       id,
			Type:     TypeRequest,
			StreamID: "logs-flow",
			Payload:  json.RawMessage(`{"op":"` + op + `"}`),
		})
		resp := h.nextForRequest(id)
		if resp.Type != TypeResponse {
			t.Errorf("%s answer type = %q, want response", op, resp.Type)
		}
		if got := errorCode(t, resp); got != CodeInvalidPayload {
			t.Errorf("%s code = %q, want %q", op, got, CodeInvalidPayload)
		}
	}
	if _, open := h.router.stream("logs-flow"); !open {
		t.Error("a refused flow-control op ended the stream")
	}
	h.expectNoFrame(quietWindow)
}

// ptyAwaitRouterOutput reads the harness's frames until want appears in the
// terminal output streamID sent, and fails the test when it never does.
func ptyAwaitRouterOutput(t *testing.T, h *routerHarness, streamID, want string, timeout time.Duration) string {
	t.Helper()
	var output strings.Builder
	deadline := time.After(timeout)
	for !strings.Contains(output.String(), want) {
		select {
		case f := <-h.inbound:
			if f.Type == TypeStreamData && f.StreamID == streamID {
				var chunk struct {
					Data string `json:"data"`
				}
				if err := json.Unmarshal(f.Payload, &chunk); err != nil {
					t.Fatalf("decode pty chunk %s: %v", f.Payload, err)
				}
				output.WriteString(chunk.Data)
			}
		case <-deadline:
			t.Fatalf("the terminal printed no %q; output so far: %q", want, output.String())
		}
	}
	return output.String()
}

// TestRouterReapsANonTerminalStreamWhenKeepalivesStop is plan 0.4.5's orphan
// reaper for a stream that has no session of its own: stream.keepalive keeps it
// alive past the reap window, one window with no keepalive ends it silently,
// and the operation the stream was running is cancelled with it.
func TestRouterReapsANonTerminalStreamWhenKeepalivesStop(t *testing.T) {
	clock := newPTYTestClock(ptyTestEpoch())
	started := make(chan struct{}, 1)
	reader := &fakeBackfillReader{block: true, started: started, cancelled: make(chan struct{})}
	h := newBackfillHarness(t, reader, RouterOptions{
		Now:             clock.Now,
		StreamReapAfter: 20 * time.Second,
	})
	openBlockingStream(t, h, "logs-live", started)
	st, open := h.router.stream("logs-live")
	if !open {
		t.Fatal("the stream is not registered")
	}

	// Four keepalives at 10s intervals carry the stream to 40s — twice the
	// window it was opened with — without the reaper touching it.
	for i := 0; i < 4; i++ {
		clock.Advance(10 * time.Second)
		frame := Frame{
			ID:       fmt.Sprintf("ka-%d", i),
			Type:     TypeRequest,
			StreamID: "logs-live",
			Payload:  json.RawMessage(`{"op":"stream.keepalive"}`),
		}
		if i == 3 {
			// The last one arrives under the op-as-frame-type spelling.
			frame = Frame{Type: OpStreamKeepalive, StreamID: "logs-live", Payload: json.RawMessage(`{}`)}
		}
		h.send(frame)
		time.Sleep(3 * streamReapTick)
		if _, open := h.router.stream("logs-live"); !open {
			t.Fatalf("the stream was reaped at %ds although keepalives kept arriving",
				(i+1)*10)
		}
	}
	h.expectNoFrame(quietWindow)

	// The heartbeats stop: one full window later the stream is reaped, its
	// operation observes the cancellation and nothing is sent for it.
	clock.Advance(21 * time.Second)
	waitUntil(t, "the stream to be reaped", func() bool { return h.router.ActiveStreams() == 0 })
	select {
	case <-st.ctx.Done():
	case <-time.After(waitFor):
		t.Fatal("the reaped stream's context was not cancelled")
	}
	select {
	case <-reader.cancelled:
	case <-time.After(waitFor):
		t.Fatal("the blocked read never observed the reaped stream's cancellation")
	}
	h.expectNoFrame(quietWindow)
}

// TestRouterKeepaliveKeepsAnIdleTerminalSessionAlive: a connected operator who
// is thinking must not be reaped as an orphan. Two sessions are opened on a
// fake clock whose reap window is 5s; only one is heartbeated, and the clock
// then passes the window. The heartbeated session is still open while the other
// ends with ReasonPeerSilent — and the heartbeated one ends the same way once
// its keepalives stop.
func TestRouterKeepaliveKeepsAnIdleTerminalSessionAlive(t *testing.T) {
	shell := "/bin/sh"
	if _, err := os.Stat(shell); err != nil {
		t.Skipf("%s is not present on this host", shell)
	}
	const reapAfter = 5 * time.Second

	clock := newPTYTestClock(ptyTestEpoch())
	extra := "pty:\n  shell: " + shell + "\n  idle_timeout: 60s\n  max_sessions: 2\n"
	cfg := harnessConfig(t, filepath.Join(t.TempDir(), "state"), extra)
	mgr := NewPTYManager(PTYOptions{
		Limits:    cfg.PTY.Limits(),
		Log:       quietLogger(),
		Now:       clock.Now,
		ReapAfter: reapAfter,
	})
	h := newHarness(t, RouterOptions{
		Config:          cfg,
		PTY:             mgr,
		Now:             clock.Now,
		StreamReapAfter: reapAfter,
	}, "")

	for _, id := range []string{"term-ka", "term-orphan"} {
		h.send(Frame{
			Type:     TypeStreamOpen,
			StreamID: id,
			Payload:  json.RawMessage(`{"op":"pty.open","session_id":"sess-` + id + `","cols":80,"rows":24}`),
		})
		waitForTerminalSession(t, h, id)
	}

	// One heartbeat at 3s: inside the window for both sessions, so neither is
	// reaped yet, and it moves only the heartbeated session's peer deadline.
	clock.Advance(3 * time.Second)
	h.send(Frame{
		ID:       "ka-1",
		Type:     TypeRequest,
		StreamID: "term-ka",
		Payload:  json.RawMessage(`{"op":"stream.keepalive"}`),
	})
	time.Sleep(3 * ptyTimerTick)
	for _, id := range []string{"term-ka", "term-orphan"} {
		if reason := routerTerminalReason(t, h, id); reason != "" {
			t.Fatalf("%s ended with %q at 3s of a 5s reap window, want it still open", id, reason)
		}
	}

	// Past the window the session with no heartbeat is reaped as an orphan; the
	// heartbeated one, whose deadline moved to 8s, is still open.
	clock.Advance(3 * time.Second)
	end := awaitStreamTerminal(t, h, "term-orphan", waitFor)
	var ending struct {
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(end.Payload, &ending); err != nil {
		t.Fatalf("decode stream.end payload %s: %v", end.Payload, err)
	}
	if ending.Reason != ReasonPeerSilent {
		t.Errorf("unheartbeated session reason = %q, want %q", ending.Reason, ReasonPeerSilent)
	}
	if reason := routerTerminalReason(t, h, "term-ka"); reason != "" {
		t.Fatalf("the heartbeated session ended with %q, want it still open", reason)
	}

	// With the keepalives stopped, the heartbeated session is reaped a window
	// after its last one.
	clock.Advance(6 * time.Second)
	end = awaitStreamTerminal(t, h, "term-ka", waitFor)
	ending = struct {
		Reason string `json:"reason"`
	}{}
	if err := json.Unmarshal(end.Payload, &ending); err != nil {
		t.Fatalf("decode stream.end payload %s: %v", end.Payload, err)
	}
	if ending.Reason != ReasonPeerSilent {
		t.Errorf("heartbeated session reason = %q, want %q once its keepalives stopped", ending.Reason, ReasonPeerSilent)
	}
	waitUntil(t, "both sessions to close", func() bool { return mgr.Sessions() == 0 })
	h.expectNoFrame(quietWindow)
}

// TestRouterStreamKeepaliveRefusesAnUnknownStream: a keepalive is answered with
// nothing for a live stream and with CodeInvalidPayload for a stream id this
// host does not hold, on a response frame that names the stream.
func TestRouterStreamKeepaliveRefusesAnUnknownStream(t *testing.T) {
	h := newHarness(t, RouterOptions{}, "")

	h.send(Frame{
		ID:       "ka-ghost",
		Type:     TypeRequest,
		StreamID: "ghost",
		Payload:  json.RawMessage(`{"op":"stream.keepalive"}`),
	})
	resp := h.nextForRequest("ka-ghost")
	if resp.Type != TypeResponse {
		t.Errorf("answer type = %q, want response", resp.Type)
	}
	if resp.StreamID != "ghost" {
		t.Errorf("answer stream id = %q, want ghost", resp.StreamID)
	}
	if got := errorCode(t, resp); got != CodeInvalidPayload {
		t.Errorf("code = %q, want %q", got, CodeInvalidPayload)
	}
	h.expectNoFrame(quietWindow)
}

// routerTerminalReason reads the reason of the terminal session a stream holds,
// or reports that it holds none.
func routerTerminalReason(t *testing.T, h *routerHarness, streamID string) string {
	t.Helper()
	st, open := h.router.stream(streamID)
	if !open {
		t.Fatalf("stream %s is not registered", streamID)
	}
	session, ok := st.pty()
	if !ok {
		return "no_session"
	}
	return session.Reason()
}

// awaitStreamTerminal reads frames until streamID's terminal frame arrives.
func awaitStreamTerminal(t *testing.T, h *routerHarness, streamID string, timeout time.Duration) Frame {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case f := <-h.inbound:
			if f.StreamID == streamID && (f.Type == TypeStreamEnd || f.Type == TypeStreamError) {
				if f.Type != TypeStreamEnd {
					t.Fatalf("terminal frame for %s = %s %+v, want stream.end", streamID, f.Type, f.Error)
				}
				return f
			}
		case <-deadline:
			t.Fatalf("no terminal frame arrived for stream %s", streamID)
		}
	}
}

// TestRouterPtyInputAnswersBusyWhenTheInputBacklogIsFull covers the frame
// reader's side of the bounded PTY write path: a shell that has stopped reading
// fills the session's backlog, and the next pty.input is answered CodeBusy
// rather than parking the connection's reader goroutine. The answer echoes the
// frame's own id and stream id, the stream survives it, and nothing the
// operator typed reaches the log.
func TestRouterPtyInputAnswersBusyWhenTheInputBacklogIsFull(t *testing.T) {
	const canary = "s3cr3t-backlog-canary"

	logger, logs := captureLogger()
	h := newHarness(t, RouterOptions{Logger: logger}, "")

	// A session around a descriptor the test owns, with no writer goroutine
	// draining it: that is exactly the state a shell that stopped reading
	// leaves its backlog in.
	_, write := ptyTestPipe(t)
	sessionLogs := &ptyLogBuffer{}
	session := ptyTestBareSessionWithLog(t, write, sessionLogs)
	st, err := h.router.newStream(context.Background(), "term-full")
	if err != nil {
		t.Fatalf("register the stream: %v", err)
	}
	st.attachSession(session)

	// The first frame fills the whole budget and is accepted silently.
	h.send(Frame{
		ID:       "in-fill",
		Type:     TypeRequest,
		StreamID: "term-full",
		Payload:  json.RawMessage(`{"op":"pty.input","data":"` + strings.Repeat("a", ptyInputBudget) + `"}`),
	})
	h.expectNoFrame(quietWindow)

	// The next one cannot be queued: the answer is CodeBusy, on a response
	// frame that names the request and the stream so the control plane can
	// correlate it, and the stream is still open.
	h.send(Frame{
		ID:       "in-full",
		Type:     TypeRequest,
		StreamID: "term-full",
		Payload:  json.RawMessage(`{"op":"pty.input","data":"` + canary + `"}`),
	})
	resp := h.nextForRequest("in-full")
	if resp.Type != TypeResponse {
		t.Fatalf("answer type = %q, want response: a control frame must not end the stream", resp.Type)
	}
	if resp.StreamID != "term-full" {
		t.Errorf("answer stream id = %q, want term-full", resp.StreamID)
	}
	if got := errorCode(t, resp); got != CodeBusy {
		t.Errorf("code = %q, want %q", got, CodeBusy)
	}
	if _, open := h.router.stream("term-full"); !open {
		t.Error("the stream left the table over a refused keystroke")
	}
	h.expectNoFrame(quietWindow)

	logs.waitForLine(t, "level=WARN", "input backlog is full")
	if strings.Contains(logs.String()+sessionLogs.String(), canary) {
		t.Errorf("a refused pty.input was echoed into the log: %s%s", logs.String(), sessionLogs.String())
	}
}

// TestRouterStreamsADeployRunWhoseResultIsAStreamDataFrame checks the framing
// the control plane's deployment consumer depends on: each line of the run's
// output travels as a numbered stream.data frame, the run's result is the last
// stream.data frame (status, from_sha, to_sha), and stream.end closes the stream.
func TestRouterStreamsADeployRunWhoseResultIsAStreamDataFrame(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	target := fx.composeTarget()
	deployer := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	deployer.exec = rec.exec
	h := newHarness(t, RouterOptions{Deployer: deployer}, "")

	h.send(Frame{
		Type:     TypeStreamOpen,
		StreamID: "dep-live",
		Payload:  json.RawMessage(`{"op":"deploy.run","target_id":1,"revision":null,"request_id":"req-live"}`),
	})

	var (
		lines   []string
		result  DeployResult
		sawEnd  bool
		lastSeq uint64
	)
	deadline := time.Now().Add(waitFor)
	for time.Now().Before(deadline) && !sawEnd {
		f := h.nextForStream("dep-live")
		switch f.Type {
		case TypeStreamData:
			if f.Seq != lastSeq+1 {
				t.Errorf("stream.data seq = %d, want %d", f.Seq, lastSeq+1)
			}
			lastSeq = f.Seq
			var frame struct {
				Line    string `json:"line"`
				Status  string `json:"status"`
				FromSHA string `json:"from_sha"`
				ToSHA   string `json:"to_sha"`
				Error   string `json:"error"`
			}
			if err := json.Unmarshal(f.Payload, &frame); err != nil {
				t.Fatalf("decode stream.data %s: %v", f.Payload, err)
			}
			if frame.Status != "" {
				result = DeployResult{
					Status: frame.Status, FromSHA: frame.FromSHA, ToSHA: frame.ToSHA, Error: frame.Error,
				}
				continue
			}
			lines = append(lines, frame.Line)
		case TypeStreamEnd:
			sawEnd = true
		default:
			t.Fatalf("unexpected %s frame: %+v", f.Type, f.Error)
		}
	}
	if !sawEnd {
		t.Fatal("the deploy stream never ended")
	}
	if result.Status != "succeeded" {
		t.Fatalf("result = %+v, want succeeded", result)
	}
	if result.FromSHA != fx.first || result.ToSHA != fx.second {
		t.Errorf("result shas = %s -> %s, want %s -> %s", result.FromSHA, result.ToSHA, fx.first, fx.second)
	}
	joined := strings.Join(lines, "\n")
	for _, want := range []string{
		"+ git ls-remote --heads --tags origin",
		"+ git fetch --prune origin " + fx.second,
		"+ git reset --hard " + fx.second,
		"+ docker compose",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("relayed output does not contain %q:\n%s", want, joined)
		}
	}
	if got := len(rec.argvFor("docker")); got != 1 {
		t.Errorf("the compose restart ran %d times, want 1", got)
	}
}

// TestRouterStreamsAFailedDeployAsAFailedResult checks that a run which landed
// nothing still reports how it ended, as a result frame rather than a protocol
// error.
func TestRouterStreamsAFailedDeployAsAFailedResult(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	rec.failOn = "docker"
	target := fx.composeTarget()
	deployer := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	deployer.exec = rec.exec
	h := newHarness(t, RouterOptions{Deployer: deployer}, "")

	h.send(Frame{
		Type:     TypeStreamOpen,
		StreamID: "dep-fail",
		Payload:  json.RawMessage(`{"op":"deploy.run","target_id":1,"revision":null,"request_id":"req-fail"}`),
	})

	var result DeployResult
	deadline := time.Now().Add(waitFor)
	for time.Now().Before(deadline) {
		f := h.nextForStream("dep-fail")
		if f.Type == TypeStreamEnd {
			break
		}
		if f.Type == TypeStreamError {
			t.Fatalf("a failed run was reported as stream.error: %+v", f.Error)
		}
		var frame struct {
			Status  string `json:"status"`
			FromSHA string `json:"from_sha"`
			ToSHA   string `json:"to_sha"`
			Error   string `json:"error"`
		}
		if err := json.Unmarshal(f.Payload, &frame); err != nil {
			t.Fatalf("decode stream.data %s: %v", f.Payload, err)
		}
		if frame.Status != "" {
			result = DeployResult{
				Status: frame.Status, FromSHA: frame.FromSHA, ToSHA: frame.ToSHA, Error: frame.Error,
			}
		}
	}
	if result.Status != "failed" {
		t.Fatalf("result = %+v, want failed", result)
	}
	if result.Error == "" || !strings.Contains(result.Error, "docker") {
		t.Errorf("error = %q, want it to name the failed command", result.Error)
	}
	if result.ToSHA != fx.second {
		t.Errorf("to_sha = %q, want %q (the commit landed before the restart failed)", result.ToSHA, fx.second)
	}
}
