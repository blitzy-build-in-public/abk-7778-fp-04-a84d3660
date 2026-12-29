package channel

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/fleetview/fleetview/agent/internal/config"
	"github.com/fleetview/fleetview/agent/internal/probe"
	"github.com/fleetview/fleetview/agent/internal/tailer"
)

// The router tests drive a real Client over a real WebSocket: a test server
// takes the agent's frames from the socket, and the test writes the control
// plane's frames back. That exercises the whole path a frame takes — decode,
// dispatch, the operation, the answer's encoding — rather than calling handler
// functions directly.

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
// id and a state directory the test owns. A test that needs log sources or
// service checks appends them through extra.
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
	if hello, ok := h.next(claimHello); !ok {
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

// claimHello is the timeout the harness waits for the hello frame.
const claimHello = waitFor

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

// next reads the agent's next frame within the harness timeout.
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

func TestRouterAnswersAnUnknownOperationWithUnsupported(t *testing.T) {
	h := newHarness(t, RouterOptions{}, "")
	h.send(Frame{ID: "r1", Type: TypeRequest, Payload: json.RawMessage(`{"op":"docker.eat"}`)})
	resp := h.nextForRequest("r1")
	if resp.Type != TypeResponse {
		t.Errorf("answer type = %q, want response", resp.Type)
	}
	if got := errorCode(t, resp); got != CodeUnsupported {
		t.Errorf("code = %q, want %q", got, CodeUnsupported)
	}
}

func TestRouterRefusesAMalformedRequestPayload(t *testing.T) {
	cases := []struct {
		name    string
		payload string
	}{
		{name: "not an object", payload: `[1,2,3]`},
		{name: "no op", payload: `{"container_id":"abc"}`},
		{name: "empty payload", payload: ``},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, RouterOptions{}, "")
			h.send(Frame{ID: "bad-1", Type: TypeRequest, Payload: json.RawMessage(tc.payload)})
			resp := h.nextForRequest("bad-1")
			if got := errorCode(t, resp); got != CodeInvalidPayload {
				t.Errorf("code = %q, want %q", got, CodeInvalidPayload)
			}
		})
	}
}

func TestRouterAnswersDockerOpsWithRuntimeUnavailableWhenNoDocker(t *testing.T) {
	h := newHarness(t, RouterOptions{}, "")

	h.send(Frame{ID: "d1", Type: TypeRequest, Payload: json.RawMessage(`{"op":"docker.list","all":true}`)})
	if got := errorCode(t, h.nextForRequest("d1")); got != CodeRuntimeUnavailable {
		t.Errorf("docker.list code = %q, want %q", got, CodeRuntimeUnavailable)
	}

	h.send(Frame{ID: "d2", Type: TypeRequest, Payload: json.RawMessage(`{"op":"docker.start","container_id":"abcdef123456"}`)})
	if got := errorCode(t, h.nextForRequest("d2")); got != CodeRuntimeUnavailable {
		t.Errorf("docker.start code = %q, want %q", got, CodeRuntimeUnavailable)
	}

	// A lifecycle request without a container id is refused before the runtime
	// is consulted.
	h.send(Frame{ID: "d3", Type: TypeRequest, Payload: json.RawMessage(`{"op":"docker.stop"}`)})
	if got := errorCode(t, h.nextForRequest("d3")); got != CodeInvalidPayload {
		t.Errorf("docker.stop without container_id code = %q, want %q", got, CodeInvalidPayload)
	}

	// A streaming op sent as a one-shot request is refused for what it is.
	h.send(Frame{ID: "d4", Type: TypeRequest, Payload: json.RawMessage(`{"op":"docker.logs"}`)})
	if got := errorCode(t, h.nextForRequest("d4")); got != CodeUnsupported {
		t.Errorf("docker.logs as request code = %q, want %q", got, CodeUnsupported)
	}
}

func TestRouterRunsConfiguredProbes(t *testing.T) {
	var mu sync.Mutex
	var ran []string
	probeFn := func(_ context.Context, checks []probe.Check) []probe.Result {
		mu.Lock()
		defer mu.Unlock()
		out := make([]probe.Result, 0, len(checks))
		for _, c := range checks {
			ran = append(ran, c.ID)
			out = append(out, probe.Result{Name: c.Name, Status: probe.StatusOK, LatencyMS: 2})
		}
		return out
	}

	extra := `service_checks:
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
	h := newHarness(t, RouterOptions{Probe: probeFn}, extra)

	h.send(Frame{ID: "p1", Type: TypeRequest, Payload: json.RawMessage(`{"op":"probe.run"}`)})
	resp := h.nextForRequest("p1")
	if resp.Error != nil {
		t.Fatalf("probe.run failed: %+v", resp.Error)
	}
	var all struct {
		Results []probe.Result `json:"results"`
	}
	if err := json.Unmarshal(resp.Payload, &all); err != nil {
		t.Fatalf("decode probe.run answer %s: %v", resp.Payload, err)
	}
	if len(all.Results) != 2 || all.Results[0].Name != "nginx" || all.Results[1].Name != "redis" {
		t.Errorf("results = %+v, want one per configured check in order", all.Results)
	}

	h.send(Frame{ID: "p2", Type: TypeRequest, Payload: json.RawMessage(`{"op":"probe.run","check_ids":["2"]}`)})
	resp = h.nextForRequest("p2")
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

	h.send(Frame{ID: "p3", Type: TypeRequest, Payload: json.RawMessage(`{"op":"probe.run","check_ids":["nope"]}`)})
	if got := errorCode(t, h.nextForRequest("p3")); got != CodeInvalidPayload {
		t.Errorf("unknown check id code = %q, want %q", got, CodeInvalidPayload)
	}
}

func TestRouterAppliesAConfigSyncPush(t *testing.T) {
	var (
		mu       sync.Mutex
		adopted  *config.Config
		adoptCnt int
	)
	onConfig := func(next *config.Config) {
		mu.Lock()
		adopted = next
		adoptCnt++
		mu.Unlock()
	}
	extra := `log_sources:
  - id: "1"
    path: /var/log/fleetview/app.log
    allowed_roots:
      - /var/log/fleetview
`
	h := newHarness(t, RouterOptions{OnConfig: onConfig}, extra)

	push := `{"log_sources":[{"id":"2","path":"/var/log/fleetview/access.log","allowed_roots":["/var/log/fleetview"]}],"deployment_targets":[],"service_checks":[]}`
	h.send(Frame{ID: "cs-1", Type: TypeConfigSync, Payload: json.RawMessage(push)})
	resp := h.nextForRequest("cs-1")
	if resp.Error != nil {
		t.Fatalf("config.sync refused: %+v", resp.Error)
	}

	cfg := h.router.Config()
	if len(cfg.LogSources) != 1 || cfg.LogSources[0].ID != "2" {
		t.Errorf("log sources after the push = %+v, want the pushed source", cfg.LogSources)
	}
	mu.Lock()
	gotAdopted, calls := adopted, adoptCnt
	mu.Unlock()
	if calls != 1 || gotAdopted == nil || len(gotAdopted.LogSources) != 1 {
		t.Errorf("OnConfig called %d times with %+v, want once with the pushed config", calls, gotAdopted)
	}
	// The accepted push is persisted so a restart resumes from it.
	effective, err := config.LoadEffective(cfg.StateDir)
	if err != nil {
		t.Fatalf("the effective configuration was not persisted: %v", err)
	}
	if len(effective.LogSources) != 1 || effective.LogSources[0].ID != "2" {
		t.Errorf("persisted log sources = %+v, want the pushed source", effective.LogSources)
	}
}

func TestRouterRefusesAConfigSyncThatWidensTrust(t *testing.T) {
	var (
		mu       sync.Mutex
		adoptCnt int
	)
	onConfig := func(*config.Config) {
		mu.Lock()
		adoptCnt++
		mu.Unlock()
	}
	extra := `log_sources:
  - id: "1"
    path: /var/log/fleetview/app.log
    allowed_roots:
      - /var/log/fleetview
`
	h := newHarness(t, RouterOptions{OnConfig: onConfig}, extra)

	// A push naming a path outside the local anchors is refused whole; a push
	// granting itself a wider root is refused too.
	for _, push := range []string{
		`{"log_sources":[{"id":"9","path":"/etc/shadow","allowed_roots":["/var/log/fleetview"]}],"deployment_targets":[],"service_checks":[]}`,
		`{"log_sources":[{"id":"9","path":"/etc/shadow","allowed_roots":["/etc"]}],"deployment_targets":[],"service_checks":[]}`,
		`{"log_sources":[{"id":"9","path":"/var/log/fleetview/app.log","allowed_roots":["/var/log/fleetview"],"unexpected":1}],"deployment_targets":[],"service_checks":[]}`,
	} {
		h.send(Frame{ID: "cs-bad", Type: TypeConfigSync, Payload: json.RawMessage(push)})
		resp := h.nextForRequest("cs-bad")
		if resp.Error == nil {
			t.Fatalf("config.sync %s was accepted", push)
		}
		if got := resp.Error.Code; got != CodeInvalidPayload {
			t.Errorf("code = %q, want %q", got, CodeInvalidPayload)
		}
		if len(h.router.Config().LogSources) != 1 || h.router.Config().LogSources[0].ID != "1" {
			t.Errorf("a refused push changed the configuration: %+v", h.router.Config().LogSources)
		}
	}
	mu.Lock()
	calls := adoptCnt
	mu.Unlock()
	if calls != 0 {
		t.Errorf("OnConfig ran %d times for refused pushes, want 0", calls)
	}
	if _, err := os.Stat(config.EffectivePath(h.cfg.StateDir)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a refused push wrote the effective file: %v", err)
	}
}

// fakeBackfillReader stands in for the tailer's read path.
type fakeBackfillReader struct {
	lines   []tailer.Line
	block   bool
	started chan struct{}
	err     error
}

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
	if r.block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if r.err != nil {
		return nil, r.err
	}
	return r.lines, nil
}

func TestRouterServesALogsReadStream(t *testing.T) {
	extra := `log_sources:
  - id: "1"
    path: /var/log/fleetview/app.log
    allowed_roots:
      - /var/log/fleetview
`
	cfg := harnessConfig(t, filepath.Join(t.TempDir(), "state"), extra)
	reader := &fakeBackfillReader{lines: []tailer.Line{
		{Seq: 1, TS: time.Now().UTC(), Level: "info", Message: "first"},
		{Seq: 2, TS: time.Now().UTC(), Level: "error", Message: "second"},
		{Seq: 3, TS: time.Now().UTC(), Level: "warn", Message: "third"},
	}}
	backfill := NewLogBackfill(cfg.LogSources, reader, quietLogger())
	h := newHarness(t, RouterOptions{Config: cfg, Backfill: backfill}, "")

	h.send(Frame{
		Type:     TypeStreamOpen,
		StreamID: "st-1",
		Payload:  json.RawMessage(`{"op":"logs.read","source_id":"1","max_lines":10}`),
	})

	var messages []string
	for i := 0; i < 3; i++ {
		f := h.nextForStream("st-1")
		if f.Type != TypeStreamData {
			t.Fatalf("frame %d = %s %+v, want stream.data", i, f.Type, f.Error)
		}
		if f.Seq != uint64(i+1) {
			t.Errorf("frame %d seq = %d, want %d", i, f.Seq, i+1)
		}
		var line tailer.Line
		if err := json.Unmarshal(f.Payload, &line); err != nil {
			t.Fatalf("decode line %s: %v", f.Payload, err)
		}
		messages = append(messages, line.Message)
	}
	if strings.Join(messages, ",") != "first,second,third" {
		t.Errorf("messages = %v, want the reader's lines in order", messages)
	}

	end := h.nextForStream("st-1")
	if end.Type != TypeStreamEnd {
		t.Fatalf("terminal frame = %s %+v, want stream.end", end.Type, end.Error)
	}
	var count struct {
		Count int `json:"count"`
	}
	if err := json.Unmarshal(end.Payload, &count); err != nil {
		t.Fatalf("decode stream.end payload %s: %v", end.Payload, err)
	}
	if count.Count != 3 {
		t.Errorf("count = %d, want 3", count.Count)
	}
}

func TestRouterFailsALogsReadOnAnUnknownSource(t *testing.T) {
	extra := `log_sources:
  - id: "1"
    path: /var/log/fleetview/app.log
    allowed_roots:
      - /var/log/fleetview
`
	cfg := harnessConfig(t, filepath.Join(t.TempDir(), "state"), extra)
	backfill := NewLogBackfill(cfg.LogSources, &fakeBackfillReader{}, quietLogger())
	h := newHarness(t, RouterOptions{Config: cfg, Backfill: backfill}, "")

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

func TestRouterFailsAStreamForAnUnknownOperation(t *testing.T) {
	h := newHarness(t, RouterOptions{}, "")
	h.send(Frame{
		Type:     TypeStreamOpen,
		StreamID: "st-bad",
		Payload:  json.RawMessage(`{"op":"docker.eat"}`),
	})
	f := h.nextForStream("st-bad")
	if f.Type != TypeStreamError {
		t.Fatalf("frame = %s, want stream.error", f.Type)
	}
	if got := errorCode(t, f); got != CodeUnsupported {
		t.Errorf("code = %q, want %q", got, CodeUnsupported)
	}
}

func TestRouterRefusesAStreamOpSentAsARequest(t *testing.T) {
	h := newHarness(t, RouterOptions{}, "")
	h.send(Frame{ID: "sx", Type: TypeRequest, Payload: json.RawMessage(`{"op":"deploy.run"}`)})
	resp := h.nextForRequest("sx")
	if got := errorCode(t, resp); got != CodeUnsupported {
		t.Errorf("code = %q, want %q", got, CodeUnsupported)
	}
}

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
}

func TestRouterPTYOpenRefusesAnImpossibleSize(t *testing.T) {
	cfg := harnessConfig(t, filepath.Join(t.TempDir(), "state"), "")
	mgr := NewPTYManager(PTYOptions{Limits: cfg.PTY.Limits(), Log: quietLogger()})
	h := newHarness(t, RouterOptions{Config: cfg, PTY: mgr}, "")

	h.send(Frame{
		Type:     TypeStreamOpen,
		StreamID: "pty-2",
		Payload:  json.RawMessage(`{"op":"pty.open","session_id":"s1","cols":0,"rows":24}`),
	})
	f := h.nextForStream("pty-2")
	if f.Type != TypeStreamError {
		t.Fatalf("frame = %s, want stream.error", f.Type)
	}
	if got := errorCode(t, f); got != CodeInvalidPayload {
		t.Errorf("code = %q, want %q", got, CodeInvalidPayload)
	}
	if mgr.Sessions() != 0 {
		t.Errorf("%d sessions were left open", mgr.Sessions())
	}
}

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

// blockingBackfill sets up a harness whose only stream blocks in its reader
// until the stream's context ends, which is what a test of the router's stream
// bookkeeping needs.
func blockingBackfill(t *testing.T) (*routerHarness, chan struct{}) {
	t.Helper()
	extra := `log_sources:
  - id: "1"
    path: /var/log/fleetview/app.log
    allowed_roots:
      - /var/log/fleetview
`
	cfg := harnessConfig(t, filepath.Join(t.TempDir(), "state"), extra)
	started := make(chan struct{}, 1)
	reader := &fakeBackfillReader{block: true, started: started}
	backfill := NewLogBackfill(cfg.LogSources, reader, quietLogger())
	return newHarness(t, RouterOptions{Config: cfg, Backfill: backfill}, ""), started
}

func TestRouterStreamCloseCancelsAStream(t *testing.T) {
	h, started := blockingBackfill(t)
	h.send(Frame{
		Type:     TypeStreamOpen,
		StreamID: "st-block",
		Payload:  json.RawMessage(`{"op":"logs.read","source_id":"1"}`),
	})
	select {
	case <-started:
	case <-time.After(waitFor):
		t.Fatal("the stream never started its read")
	}

	// A second stream.open over the same id is refused as busy.
	h.send(Frame{
		Type:     TypeStreamOpen,
		StreamID: "st-block",
		Payload:  json.RawMessage(`{"op":"logs.read","source_id":"1"}`),
	})
	dup := h.nextForStream("st-block")
	if dup.Type != TypeStreamError || errorCode(t, dup) != CodeBusy {
		t.Errorf("duplicate stream.open answer = %s %+v, want stream.error busy", dup.Type, dup.Error)
	}

	// stream.close ends the stream without a terminal frame.
	h.send(Frame{
		ID:       "close-1",
		Type:     TypeRequest,
		StreamID: "st-block",
		Payload:  json.RawMessage(`{"op":"stream.close"}`),
	})
	waitUntil(t, "the stream table to empty", func() bool {
		_, open := h.router.stream("st-block")
		return !open
	})
	// The id is free again and nothing was sent for the closed stream.
	if f, ok := h.next(200 * time.Millisecond); ok {
		t.Errorf("closing a stream sent a frame: %s %+v", f.Type, f.Error)
	}
}

func TestRouterCancelsStreamsWhenTheConnectionDrops(t *testing.T) {
	h, started := blockingBackfill(t)
	h.send(Frame{
		Type:     TypeStreamOpen,
		StreamID: "st-drop",
		Payload:  json.RawMessage(`{"op":"logs.read","source_id":"1"}`),
	})
	select {
	case <-started:
	case <-time.After(waitFor):
		t.Fatal("the stream never started its read")
	}
	st, ok := h.router.stream("st-drop")
	if !ok {
		t.Fatal("the stream is not registered")
	}

	// Dropping the socket cancels every stream the connection carried.
	_ = h.ws.Close()
	select {
	case <-st.ctx.Done():
	case <-time.After(waitFor):
		t.Fatal("the stream's context was not cancelled when the connection dropped")
	}
	waitUntil(t, "the stream table to empty", func() bool {
		_, open := h.router.stream("st-drop")
		return !open
	})
}

func TestRouterRefusesAStreamControlForAnUnknownStream(t *testing.T) {
	h := newHarness(t, RouterOptions{}, "")
	h.send(Frame{
		ID:       "ctl-1",
		Type:     TypeRequest,
		StreamID: "ghost",
		Payload:  json.RawMessage(`{"op":"pty.input","data":"ls\n"}`),
	})
	resp := h.nextForRequest("ctl-1")
	if resp.Type != TypeResponse {
		t.Errorf("answer type = %q, want response (a control frame must not end a stream)", resp.Type)
	}
	if got := errorCode(t, resp); got != CodeInvalidPayload {
		t.Errorf("code = %q, want %q", got, CodeInvalidPayload)
	}
}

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

	// Wait until the shell has opened, then type a command and read its output.
	waitUntil(t, "the session to open", func() bool { return mgr.Sessions() == 1 })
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
