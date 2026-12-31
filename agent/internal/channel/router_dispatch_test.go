package channel

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/fleetview/fleetview/agent/internal/probe"
)

// A one-shot operation that outlives RequestTimeout is answered with the stable
// timeout code rather than left to the operation's own client to label it a
// cancellation, so the control plane learns the agent gave up on the deadline.
func TestRouterAnswersARequestThatOutlivesItsDeadlineWithTimeout(t *testing.T) {
	blocking := func(ctx context.Context, _ []probe.Check) []probe.Result {
		<-ctx.Done()
		return nil
	}
	h := newHarness(t, RouterOptions{
		RequestTimeout: 80 * time.Millisecond,
		Probe:          blocking,
	}, "")

	h.send(Frame{ID: "pr-1", Type: TypeRequest, Payload: json.RawMessage(`{"op":"probe.run"}`)})
	resp := h.nextForRequest("pr-1")
	if resp.Type != TypeResponse {
		t.Errorf("answer type = %q, want response", resp.Type)
	}
	if got := errorCode(t, resp); got != CodeTimeout {
		t.Errorf("code = %q, want %q", got, CodeTimeout)
	}
}

// A frame whose type this build does not know is answered `unsupported` as a
// response frame: it is never dropped, and the answer never ends a stream the
// unknown frame happened to name.
func TestRouterAnswersAnUnknownFrameTypeWithUnsupported(t *testing.T) {
	h := newHarness(t, RouterOptions{}, "")

	h.send(Frame{
		ID:       "uk-1",
		Type:     "stream.pause",
		StreamID: "live-1",
		Payload:  json.RawMessage(`{}`),
	})
	resp := h.nextForRequest("uk-1")
	if resp.Type != TypeResponse {
		t.Errorf("answer type = %q, want response", resp.Type)
	}
	if got := errorCode(t, resp); got != CodeUnsupported {
		t.Errorf("code = %q, want %q", got, CodeUnsupported)
	}
}

// An operation spelled as the frame type — the folder brief's shape, beside the
// control plane's payload-op shape — reaches the handler that owns it.
func TestRouterDispatchesAnOpSentAsTheFrameType(t *testing.T) {
	extra := `service_checks:
  - id: "1"
    name: nginx
    kind: tcp
    target: 127.0.0.1
    port: 8080
`
	stub := func(_ context.Context, checks []probe.Check) []probe.Result {
		out := make([]probe.Result, 0, len(checks))
		for _, c := range checks {
			out = append(out, probe.Result{Name: c.Name, Status: probe.StatusOK})
		}
		return out
	}
	h := newHarness(t, RouterOptions{Probe: stub}, extra)

	h.send(Frame{ID: "op-1", Type: OpProbeRun, Payload: json.RawMessage(`{}`)})
	resp := h.nextForRequest("op-1")
	if resp.Error != nil {
		t.Fatalf("probe.run sent as a frame type failed: %+v", resp.Error)
	}
	var body struct {
		Results []probe.Result `json:"results"`
	}
	if err := json.Unmarshal(resp.Payload, &body); err != nil {
		t.Fatalf("decode answer %s: %v", resp.Payload, err)
	}
	if len(body.Results) != 1 || body.Results[0].Name != "nginx" {
		t.Errorf("results = %+v, want the configured check", body.Results)
	}
}

// The stream above MaxStreams is refused with CodeBusy, and ActiveStreams
// follows the registry as a stream opens and is closed.
func TestRouterRefusesAStreamAboveTheMaxStreamsCeiling(t *testing.T) {
	extra := `log_sources:
  - id: "1"
    path: /var/log/fleetview/app.log
    allowed_roots:
      - /var/log/fleetview
`
	cfg := harnessConfig(t, filepath.Join(t.TempDir(), "state"), extra)
	clock := newPTYTestClock(ptyTestEpoch())
	started := make(chan struct{}, 1)
	reader := &fakeBackfillReader{block: true, started: started}
	backfill := NewLogBackfill(cfg.LogSources, reader, quietLogger())
	h := newHarness(t, RouterOptions{
		Config:          cfg,
		Backfill:        backfill,
		MaxStreams:      1,
		Now:             clock.Now,
		StreamReapAfter: 5 * time.Second,
	}, "")

	h.send(Frame{
		Type:     TypeStreamOpen,
		StreamID: "s1",
		Payload:  json.RawMessage(`{"op":"logs.read","source_id":"1"}`),
	})
	select {
	case <-started:
	case <-time.After(waitFor):
		t.Fatal("the first stream never started")
	}
	if got := h.router.ActiveStreams(); got != 1 {
		t.Errorf("ActiveStreams = %d, want 1", got)
	}

	h.send(Frame{
		Type:     TypeStreamOpen,
		StreamID: "s2",
		Payload:  json.RawMessage(`{"op":"logs.read","source_id":"1"}`),
	})
	f := h.nextForStream("s2")
	if f.Type != TypeStreamError {
		t.Fatalf("second stream answer = %s, want stream.error", f.Type)
	}
	if got := errorCode(t, f); got != CodeBusy {
		t.Errorf("code = %q, want %q", got, CodeBusy)
	}

	// The stream leaves the table when its keepalives stop: no keepalive is
	// sent for s1, so one reap window after it opened the orphan reaper ends
	// it and the slot is free again.
	clock.Advance(6 * time.Second)
	deadline := time.Now().Add(waitFor)
	for time.Now().Before(deadline) && h.router.ActiveStreams() != 0 {
		time.Sleep(5 * time.Millisecond)
	}
	if got := h.router.ActiveStreams(); got != 0 {
		t.Errorf("ActiveStreams after the orphan reaper ran = %d, want 0", got)
	}
}

// A stream.open naming no stream id opens nothing and has no stream to answer
// on, so it is answered as a response frame rather than dropped.
func TestRouterAnswersAStreamOpenWithoutAStreamId(t *testing.T) {
	h := newHarness(t, RouterOptions{}, "")

	h.send(Frame{
		ID:      "noid-1",
		Type:    TypeStreamOpen,
		Payload: json.RawMessage(`{"op":"logs.read","source_id":"1"}`),
	})
	resp := h.nextForRequest("noid-1")
	if resp.Type != TypeResponse {
		t.Errorf("answer type = %q, want response", resp.Type)
	}
	if got := errorCode(t, resp); got != CodeInvalidPayload {
		t.Errorf("code = %q, want %q", got, CodeInvalidPayload)
	}
}
