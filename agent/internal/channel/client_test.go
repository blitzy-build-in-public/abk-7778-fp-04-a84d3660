package channel

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/fleetview/fleetview/agent/internal/reporter"
)

// The tests in this file run a real WebSocket server through httptest: the
// upgrade, the framing, the ping/pong exchange and the close codes are all
// exercised on a real socket, because that is what the client is.

const (
	waitFor = 5 * time.Second
	pollFor = 5 * time.Millisecond
)

// testToken is the placeholder agent credential the socket cases present. It is
// long and distinctive on purpose: every log buffer a case captures is searched
// for the token its client was given, so a line that printed the credential
// fails the case that printed it (plan 0.4.2: the upgrade headers carry the
// host token, so nothing on that path may be logged).
const testToken = "fv-agent-test-token-8c1d0a4b"

// noRetryWindow is how long a case that must not dial again waits before
// asserting the dial count has not moved. A negative cannot be shown without
// waiting, so the wait is named once here and bounded rather than spelled out
// in each case.
const noRetryWindow = 200 * time.Millisecond

// quietLogger discards everything: for a client that never opens a socket, and
// for the option-validation tables which assert on what NewClient returned.
func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// newTestClient builds a client whose log records the test can read back, and
// registers the two guarantees every socket case in this file needs: the client
// is closed when the case ends, and no line it logged carries the token it was
// given. Close is idempotent, so a case that closes the client itself to assert
// on the close's effect is unaffected.
func newTestClient(t *testing.T, opts ClientOptions) (*Client, *logBuffer) {
	t.Helper()
	buf := &logBuffer{}
	opts.Logger = slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	client, err := NewClient(opts)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
		// Short tokens ("t", "h") would match any line; every socket case uses
		// testToken, so the check is meaningful wherever it runs.
		if len(opts.Token) >= 8 && strings.Contains(buf.String(), opts.Token) {
			t.Errorf("the agent token was logged; the log held:\n%s", buf.String())
		}
	})
	return client, buf
}

// testUpgrader accepts every handshake; each test's handler does its own
// assertions on the request before calling it.
var testUpgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	// httptest's client sends no Origin header; allowing all is fine for a
	// loopback test server that closes with the test.
	CheckOrigin: func(*http.Request) bool { return true },
}

// The three helpers below are used from the test server's handler goroutine, so
// they report a failure with t.Errorf and return ok=false rather than calling
// t.Fatalf: Fatalf ends the calling goroutine, and the calling goroutine here is
// the server's, not the test's.

// readFrameWithin reads one frame from a server-side connection.
func readFrameWithin(t *testing.T, ws *websocket.Conn, within time.Duration) (Frame, bool) {
	t.Helper()
	if err := ws.SetReadDeadline(time.Now().Add(within)); err != nil {
		t.Errorf("set read deadline: %v", err)
		return Frame{}, false
	}
	_, raw, err := ws.ReadMessage()
	if err != nil {
		t.Errorf("server read: %v", err)
		return Frame{}, false
	}
	f, err := Decode(raw)
	if err != nil {
		t.Errorf("server decode %q: %v", raw, err)
		return Frame{}, false
	}
	return f, true
}

// readUntil reads frames from a server-side connection until one has the wanted
// type, returning it and every frame seen on the way.
func readUntil(t *testing.T, ws *websocket.Conn, want string) (Frame, []Frame, bool) {
	t.Helper()
	var seen []Frame
	for i := 0; i < 64; i++ {
		f, ok := readFrameWithin(t, ws, waitFor)
		if !ok {
			return Frame{}, seen, false
		}
		if f.Type == want {
			return f, seen, true
		}
		seen = append(seen, f)
	}
	t.Errorf("no %q frame arrived within 64 frames", want)
	return Frame{}, seen, false
}

// writeFrame sends a frame from the server side.
func writeFrame(t *testing.T, ws *websocket.Conn, f Frame) bool {
	t.Helper()
	raw, err := Encode(f)
	if err != nil {
		t.Errorf("server encode %s: %v", f.Type, err)
		return false
	}
	if err := ws.WriteMessage(websocket.TextMessage, raw); err != nil {
		t.Errorf("server write %s: %v", f.Type, err)
		return false
	}
	return true
}

// sendClose ends a control-plane session with an abnormal close code, which is
// how the control plane tells the agent what its ending meant (plan 0.7.3). The
// agent reads it back as a *websocket.CloseError and classifies it by code:
// 1001 (going away) is a reconnect, 1008 (policy violation) is a refused
// credential that stops the client for good, and 1011 (internal error) is a
// protocol fault that is retried once and then given up on.
func sendClose(ws *websocket.Conn, code int, reason string) {
	_ = ws.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(code, reason))
}

// drainUntilClosed reads the server side until the client closes the socket.
func drainUntilClosed(ws *websocket.Conn) {
	_ = ws.SetReadDeadline(time.Time{})
	for {
		if _, _, err := ws.ReadMessage(); err != nil {
			return
		}
	}
}

// waitUntil polls cond until it holds or the deadline passes.
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitFor)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(pollFor)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// countLoggedLines returns how many logged lines carry needle, which is how a
// case asserts that a failure was logged once rather than once per retry.
func countLoggedLines(logged, needle string) int {
	n := 0
	for _, line := range strings.Split(logged, "\n") {
		if strings.Contains(line, needle) {
			n++
		}
	}
	return n
}

// startConnect runs Connect in a goroutine and returns its result channel.
func startConnect(client *Client) (context.CancelFunc, <-chan error) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- client.Connect(ctx) }()
	return cancel, done
}

// TestClientDialsTheChannelRouteWithAgentCredentials checks the handshake: the
// route the backend mounts, the bearer token and the host-id header, the hello
// frame declaring the agent version, and that a handler's response travels back
// with the request's id.
func TestClientDialsTheChannelRouteWithAgentCredentials(t *testing.T) {
	type handshake struct {
		path   string
		auth   string
		hostID string
		hello  Frame
	}
	seen := make(chan handshake, 1)
	serverErr := make(chan error, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			serverErr <- err
			return
		}
		defer func() { _ = ws.Close() }()

		hello, ok := readFrameWithin(t, ws, waitFor)
		if !ok {
			return
		}
		seen <- handshake{
			path:   r.URL.Path,
			auth:   r.Header.Get(authorizationHeader),
			hostID: r.Header.Get(hostIDHeader),
			hello:  hello,
		}

		if !writeFrame(t, ws, Frame{
			ID:      "req-1",
			Type:    TypeRequest,
			Payload: json.RawMessage(`{"op":"docker.list","payload":{"all":true}}`),
		}) {
			return
		}
		response, _, ok := readUntil(t, ws, TypeResponse)
		if !ok {
			return
		}
		if response.ID != "req-1" {
			serverErr <- errors.New("response did not echo the request id: " + response.ID)
			return
		}
		if string(response.Payload) != `{"containers":[]}` {
			serverErr <- errors.New("unexpected response payload: " + string(response.Payload))
			return
		}
		drainUntilClosed(ws)
	}))
	defer srv.Close()

	client, _ := newTestClient(t, ClientOptions{
		BackendURL:   srv.URL,
		HostID:       "host-1",
		Token:        testToken,
		AgentVersion: "1.2.3",
		PingInterval: time.Hour,
	})

	handled := make(chan struct{}, 1)
	client.On(TypeRequest, func(_ context.Context, f Frame) {
		response, err := ResponseFrame(f, map[string]any{"containers": []any{}})
		if err != nil {
			t.Errorf("ResponseFrame: %v", err)
			return
		}
		if err := client.Send(response); err != nil {
			t.Errorf("Send response: %v", err)
		}
		handled <- struct{}{}
	})

	cancel, connectDone := startConnect(client)
	defer cancel()

	got := <-seen
	if got.path != controlChannelPath {
		t.Errorf("upgrade path = %q, want %q", got.path, controlChannelPath)
	}
	if got.auth != "Bearer "+testToken {
		t.Errorf("Authorization = %q, want the bearer token", got.auth)
	}
	if got.hostID != "host-1" {
		t.Errorf("%s = %q, want host-1", hostIDHeader, got.hostID)
	}
	if got.hello.Type != TypeHello || got.hello.ID == "" {
		t.Errorf("first frame = %+v, want a hello with an id", got.hello)
	}
	// The hello payload is the agent version and nothing else: the host id and
	// the credential already travelled in the upgrade headers, and the control
	// plane's registry.py _on_hello adopts this one field.
	var hello struct {
		AgentVersion string `json:"agent_version"`
	}
	if err := json.Unmarshal(got.hello.Payload, &hello); err != nil {
		t.Fatalf("decode hello payload %s: %v", got.hello.Payload, err)
	}
	if hello.AgentVersion != "1.2.3" {
		t.Errorf("hello agent_version = %q, want 1.2.3", hello.AgentVersion)
	}

	select {
	case <-handled:
	case <-time.After(waitFor):
		t.Fatal("the request handler did not run")
	}

	if err := client.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	select {
	case err := <-connectDone:
		if err != nil {
			t.Errorf("Connect after Close = %v, want nil", err)
		}
	case <-time.After(waitFor):
		t.Fatal("Connect did not return after Close")
	}
	select {
	case err := <-serverErr:
		t.Fatalf("server reported: %v", err)
	default:
	}
}

// TestClientAnswersItsOwnPingWithThePeerPong checks the liveness exchange: the
// agent pings on its interval, the control plane's pong keeps the session alive,
// and no disconnect is reported.
func TestClientAnswersItsOwnPingWithThePeerPong(t *testing.T) {
	pings := make(chan Frame, 16)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.Close() }()

		_ = ws.SetReadDeadline(time.Now().Add(waitFor))
		for {
			_, raw, err := ws.ReadMessage()
			if err != nil {
				return
			}
			f, err := Decode(raw)
			if err != nil {
				return
			}
			if f.Type != TypePing {
				continue
			}
			select {
			case pings <- f:
			default:
			}
			if !writeFrame(t, ws, Frame{ID: f.ID, Type: TypePong}) {
				return
			}
		}
	}))
	defer srv.Close()

	client, _ := newTestClient(t, ClientOptions{
		BackendURL:   srv.URL,
		HostID:       "host-1",
		Token:        testToken,
		PingInterval: 20 * time.Millisecond,
		PongTimeout:  200 * time.Millisecond,
	})
	var disconnects atomic.Int32
	client.OnDisconnect(func() { disconnects.Add(1) })

	cancel, connectDone := startConnect(client)
	defer cancel()

	var first Frame
	select {
	case first = <-pings:
	case <-time.After(waitFor):
		t.Fatal("no ping frame arrived")
	}
	if first.ID == "" {
		t.Error("the ping frame carries no id, so its pong cannot be paired")
	}
	// Several more intervals pass: the pong keeps the session alive throughout.
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		if !client.Connected() {
			t.Fatal("the session ended although the peer answered every ping")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if n := disconnects.Load(); n != 0 {
		t.Errorf("disconnect callbacks fired %d times, want 0", n)
	}

	_ = client.Close()
	select {
	case err := <-connectDone:
		if err != nil {
			t.Errorf("Connect after Close = %v, want nil", err)
		}
	case <-time.After(waitFor):
		t.Fatal("Connect did not return after Close")
	}
}

// TestClientAuthCloseIsTerminalAndLogged checks that a 1008 close ends Connect
// with ErrAuthFailed, that the refusal is logged once at Error with the host id
// so an operator can tell a revoked token from a transport fault, and that the
// client does not dial again: a revoked credential reconnects into a storm that
// can never succeed.
func TestClientAuthCloseIsTerminalAndLogged(t *testing.T) {
	var dialCount atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dialCount.Add(1)
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		// Read the hello so the client is fully connected before the refusal.
		_ = ws.SetReadDeadline(time.Now().Add(waitFor))
		_, _, _ = ws.ReadMessage()
		sendClose(ws, websocket.ClosePolicyViolation, "auth failed") // 1008
		_ = ws.Close()
	}))
	defer srv.Close()

	client, logs := newTestClient(t, ClientOptions{
		BackendURL: srv.URL,
		HostID:     "host-1",
		Token:      "revoked-token",
		MinBackoff: 2 * time.Millisecond,
		MaxBackoff: 5 * time.Millisecond,
	})

	_, connectDone := startConnect(client)
	select {
	case err := <-connectDone:
		if !errors.Is(err, ErrAuthFailed) {
			t.Fatalf("Connect = %v, want an error wrapping ErrAuthFailed", err)
		}
	case <-time.After(waitFor):
		t.Fatal("Connect did not return after a 1008 close")
	}

	line := logs.waitForLine(t, "level=ERROR", "host_id=host-1", "credentials refused")
	if !strings.Contains(line, "1008") {
		t.Errorf("refusal line = %q, want the close code named", line)
	}
	if n := countLoggedLines(logs.String(), "level=ERROR"); n != 1 {
		t.Errorf("%d error lines were logged for one refusal, want 1:\n%s", n, logs.String())
	}

	// A retry loop would show itself inside this window.
	time.Sleep(noRetryWindow)
	if got := dialCount.Load(); got != 1 {
		t.Errorf("the client dialled %d times after an authentication refusal, want 1", got)
	}
}

// TestClientUpgradeRefusalIsTerminal checks the other spelling of an
// authentication refusal: an upgrade answered 401 before any socket exists. It
// is terminal for the same reason a 1008 close is.
func TestClientUpgradeRefusalIsTerminal(t *testing.T) {
	var dialCount atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		dialCount.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"detail":"agent_unauthenticated"}`)
	}))
	defer srv.Close()

	client, logs := newTestClient(t, ClientOptions{
		BackendURL: srv.URL,
		HostID:     "host-1",
		Token:      "bad-token",
		MinBackoff: 2 * time.Millisecond,
	})
	_, connectDone := startConnect(client)
	select {
	case err := <-connectDone:
		if !errors.Is(err, ErrAuthFailed) {
			t.Fatalf("Connect = %v, want an error wrapping ErrAuthFailed", err)
		}
	case <-time.After(waitFor):
		t.Fatal("Connect did not return after a 401 upgrade refusal")
	}
	logs.waitForLine(t, "level=ERROR", "host_id=host-1", "credentials refused")

	time.Sleep(noRetryWindow)
	if got := dialCount.Load(); got != 1 {
		t.Errorf("the client dialled %d times after a 401 refusal, want 1", got)
	}
}

// TestClientReconnectsAfterGoingAway checks that a clean control-plane close
// (1001, a backend restart) is followed by exactly one reconnect, that the
// second connection opens with its own hello, that the disconnect callbacks run,
// and that the second connection serves frames again.
func TestClientReconnectsAfterGoingAway(t *testing.T) {
	var dialCount atomic.Int32
	secondReqHandled := make(chan struct{}, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.Close() }()
		n := dialCount.Add(1)

		// Every connection opens with a hello, the second one included.
		hello, ok := readFrameWithin(t, ws, waitFor)
		if !ok {
			return
		}
		if hello.Type != TypeHello {
			t.Errorf("connection %d opened with %q, want %q", n, hello.Type, TypeHello)
			return
		}
		if n == 1 {
			// The backend is shutting down: 1001 tells the agent to come back.
			sendClose(ws, websocket.CloseGoingAway, "host restart") // 1001
			return
		}
		if !writeFrame(t, ws, Frame{ID: "req-after-reconnect", Type: TypeRequest}) {
			return
		}
		drainUntilClosed(ws)
	}))
	defer srv.Close()

	client, _ := newTestClient(t, ClientOptions{
		BackendURL: srv.URL,
		HostID:     "host-1",
		Token:      testToken,
		MinBackoff: 5 * time.Millisecond,
		MaxBackoff: 20 * time.Millisecond,
	})
	var disconnects atomic.Int32
	client.OnDisconnect(func() { disconnects.Add(1) })
	client.On(TypeRequest, func(_ context.Context, f Frame) {
		if f.ID == "req-after-reconnect" {
			select {
			case secondReqHandled <- struct{}{}:
			default:
			}
		}
	})

	cancel, connectDone := startConnect(client)
	defer cancel()

	select {
	case <-secondReqHandled:
	case <-time.After(waitFor):
		t.Fatal("no frame arrived on the reconnected session")
	}
	if got := dialCount.Load(); got != 2 {
		t.Errorf("the client dialled %d times for one 1001 close, want 2", got)
	}
	waitUntil(t, "the disconnect callback", func() bool { return disconnects.Load() >= 1 })

	_ = client.Close()
	select {
	case err := <-connectDone:
		if err != nil {
			t.Errorf("Connect after Close = %v, want nil", err)
		}
	case <-time.After(waitFor):
		t.Fatal("Connect did not return after Close")
	}
}

// TestClientPongTimeoutEndsTheSessionAndReconnects checks the liveness deadline:
// a control plane that stops answering pings loses the session, the disconnect
// callbacks run, and the client dials again.
func TestClientPongTimeoutEndsTheSessionAndReconnects(t *testing.T) {
	var dialCount atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.Close() }()
		dialCount.Add(1)
		// Read and discard everything: the peer never answers a ping.
		drainUntilClosed(ws)
	}))
	defer srv.Close()

	client, logs := newTestClient(t, ClientOptions{
		BackendURL:   srv.URL,
		HostID:       "host-1",
		Token:        testToken,
		PingInterval: 15 * time.Millisecond,
		PongTimeout:  15 * time.Millisecond,
		MinBackoff:   5 * time.Millisecond,
		MaxBackoff:   10 * time.Millisecond,
	})
	var disconnects atomic.Int32
	client.OnDisconnect(func() { disconnects.Add(1) })

	cancel, connectDone := startConnect(client)
	defer cancel()

	waitUntil(t, "a second connection after the pong timeout", func() bool { return dialCount.Load() >= 2 })
	waitUntil(t, "the disconnect callback", func() bool { return disconnects.Load() >= 1 })
	// The deadline that ended the session is named in the log, so an operator
	// reads a missed pong rather than a bare socket error.
	logs.waitForLine(t, "no pong within the pong timeout")

	_ = client.Close()
	select {
	case <-connectDone:
	case <-time.After(waitFor):
		t.Fatal("Connect did not return after Close")
	}
}

// TestClientMalformedFrameIsSkipped checks client.go's contract for a frame that
// fails to decode: it is logged beside its length and the connection continues,
// so a newer control plane's bad frame cannot drop every open stream. The next
// valid frame still reaches its handler.
func TestClientMalformedFrameIsSkipped(t *testing.T) {
	handled := make(chan Frame, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.Close() }()
		_ = ws.SetReadDeadline(time.Now().Add(waitFor))
		if _, _, err := ws.ReadMessage(); err != nil { // hello
			return
		}
		if err := ws.WriteMessage(websocket.TextMessage, []byte("not json at all")); err != nil {
			return
		}
		// A JSON value that is not a frame object is refused too.
		if err := ws.WriteMessage(websocket.TextMessage, []byte(`{"no_type":true}`)); err != nil {
			return
		}
		if !writeFrame(t, ws, Frame{ID: "req-after-garbage", Type: TypeRequest}) {
			return
		}
		drainUntilClosed(ws)
	}))
	defer srv.Close()

	client, logs := newTestClient(t, ClientOptions{
		BackendURL:   srv.URL,
		HostID:       "host-1",
		Token:        testToken,
		PingInterval: time.Hour,
	})
	client.On(TypeRequest, func(_ context.Context, f Frame) {
		select {
		case handled <- f:
		default:
		}
	})

	cancel, connectDone := startConnect(client)
	defer cancel()

	select {
	case f := <-handled:
		if f.ID != "req-after-garbage" {
			t.Errorf("handler got %+v, want the valid frame", f)
		}
	case <-time.After(waitFor):
		t.Fatal("the valid frame after two malformed ones never reached the handler")
	}
	if !client.Connected() {
		t.Error("the session ended on a malformed frame")
	}
	// Each refusal is logged with the frame's length and never its body: a
	// malformed frame may be a truncated keystroke stream.
	logs.waitForLine(t, "level=WARN", "channel frame refused")
	if n := countLoggedLines(logs.String(), "channel frame refused"); n != 2 {
		t.Errorf("%d refusals were logged for two malformed frames, want 2:\n%s", n, logs.String())
	}
	if logged := logs.String(); strings.Contains(logged, "not json at all") {
		t.Errorf("the refused frame's body was logged:\n%s", logged)
	}

	_ = client.Close()
	<-connectDone
}

// TestClientAgentFrameTypeFromThePeerEndsTheSession checks the protocol-fault
// path: a frame whose type belongs to the agent's own vocabulary (hello, ping,
// response, stream.data, stream.end, stream.error) cannot have come from a
// correct control plane, so the session ends there and the client reconnects —
// the mirror of the control plane closing with 1011 when the agent sends a
// control-plane type. stream.data is the case a mis-wired peer would most
// plausibly send, because it is the frame an operator's stream carries in the
// other direction.
func TestClientAgentFrameTypeFromThePeerEndsTheSession(t *testing.T) {
	for _, typ := range []string{TypeHello, TypeStreamData} {
		t.Run(typ, func(t *testing.T) {
			var dialCount atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ws, err := testUpgrader.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer func() { _ = ws.Close() }()
				if dialCount.Add(1) == 1 {
					_ = ws.SetReadDeadline(time.Now().Add(waitFor))
					if _, _, err := ws.ReadMessage(); err != nil { // hello
						return
					}
					if !writeFrame(t, ws, Frame{ID: NewID(), Type: typ}) {
						return
					}
				}
				drainUntilClosed(ws)
			}))
			defer srv.Close()

			client, logs := newTestClient(t, ClientOptions{
				BackendURL: srv.URL,
				HostID:     "host-1",
				Token:      testToken,
				MinBackoff: 10 * time.Millisecond,
				MaxBackoff: 20 * time.Millisecond,
			})
			var disconnects atomic.Int32
			client.OnDisconnect(func() { disconnects.Add(1) })

			cancel, connectDone := startConnect(client)
			defer cancel()

			waitUntil(t, "the reconnect after the protocol fault", func() bool { return dialCount.Load() >= 2 })
			if disconnects.Load() < 1 {
				t.Error("the disconnect callback did not run for the protocol fault")
			}
			logs.waitForLine(t, "protocol fault", typ)

			_ = client.Close()
			select {
			case <-connectDone:
			case <-time.After(waitFor):
				t.Fatal("Connect did not return after Close")
			}
		})
	}
}

// TestClientSendWithoutAConnectionFails checks ErrNotConnected: a stream cannot
// queue frames for a socket that does not exist.
func TestClientSendWithoutAConnectionFails(t *testing.T) {
	client, err := NewClient(ClientOptions{
		BackendURL: "http://127.0.0.1:1",
		HostID:     "host-1",
		Token:      "token-abc",
		Logger:     quietLogger(),
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if err := client.Send(Frame{Type: TypePing}); !errors.Is(err, ErrNotConnected) {
		t.Errorf("Send before Connect = %v, want ErrNotConnected", err)
	}
	if err := client.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	// A closed client refuses a session outright: Connect returns nil without
	// dialling 127.0.0.1:1.
	if err := client.Connect(context.Background()); err != nil {
		t.Errorf("Connect after Close = %v, want nil", err)
	}
}

// TestClientOversizedFrameIsRefused checks the 256 KiB bound on the write path.
func TestClientOversizedFrameIsRefused(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.Close() }()
		drainUntilClosed(ws)
	}))
	defer srv.Close()

	client, _ := newTestClient(t, ClientOptions{
		BackendURL:   srv.URL,
		HostID:       "host-1",
		Token:        testToken,
		PingInterval: time.Hour,
	})
	cancel, connectDone := startConnect(client)
	defer cancel()
	waitUntil(t, "the connection", client.Connected)

	big := strings.Repeat("x", MaxFrameBytes)
	frame := Frame{
		ID:      NewID(),
		Type:    TypeStreamData,
		Payload: json.RawMessage(`{"data":"` + big + `"}`),
	}
	if err := client.Send(frame); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("Send of an oversized frame = %v, want ErrFrameTooLarge", err)
	}
	// The refusal is local: the session is still usable.
	if !client.Connected() {
		t.Error("refusing an oversized frame closed the session")
	}
	if err := client.Send(Frame{ID: NewID(), Type: TypePing}); err != nil {
		t.Errorf("Send of a small frame after the refusal: %v", err)
	}

	_ = client.Close()
	<-connectDone
}

// TestNewClientValidatesOptions checks the required fields and the URL
// translation from the reporter's http(s) origin to the channel's ws(s) URL.
func TestNewClientValidatesOptions(t *testing.T) {
	cases := []struct {
		name    string
		opts    ClientOptions
		wantErr bool
		wantURL string
	}{
		{
			name:    "missing host id",
			opts:    ClientOptions{BackendURL: "https://fleetview.example.com", Token: "t"},
			wantErr: true,
		},
		{
			name:    "missing token",
			opts:    ClientOptions{BackendURL: "https://fleetview.example.com", HostID: "h"},
			wantErr: true,
		},
		{
			name:    "empty URL",
			opts:    ClientOptions{HostID: "h", Token: "t"},
			wantErr: true,
		},
		{
			name:    "unsupported scheme",
			opts:    ClientOptions{BackendURL: "ftp://fleetview.example.com", HostID: "h", Token: "t"},
			wantErr: true,
		},
		{
			name:    "no host",
			opts:    ClientOptions{BackendURL: "https://", HostID: "h", Token: "t"},
			wantErr: true,
		},
		{
			name:    "https becomes wss",
			opts:    ClientOptions{BackendURL: "https://fleetview.example.com", HostID: "h", Token: "t"},
			wantURL: "wss://fleetview.example.com/api/v1/agent/channel",
		},
		{
			name:    "http becomes ws",
			opts:    ClientOptions{BackendURL: "http://backend:8000", HostID: "h", Token: "t"},
			wantURL: "ws://backend:8000/api/v1/agent/channel",
		},
		{
			name:    "a trailing slash and a base path are kept",
			opts:    ClientOptions{BackendURL: "https://example.com/fleetview/", HostID: "h", Token: "t"},
			wantURL: "wss://example.com/fleetview/api/v1/agent/channel",
		},
		{
			name:    "a ws URL is accepted as written",
			opts:    ClientOptions{BackendURL: "ws://127.0.0.1:8000", HostID: "h", Token: "t"},
			wantURL: "ws://127.0.0.1:8000/api/v1/agent/channel",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.opts.Logger = quietLogger()
			client, err := NewClient(tc.opts)
			if tc.wantErr {
				if err == nil {
					t.Fatal("NewClient succeeded, want an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			if got := client.URL(); got != tc.wantURL {
				t.Errorf("URL() = %q, want %q", got, tc.wantURL)
			}
		})
	}
}

// TestClientTimingDefaultsAreApplied checks the defaults the liveness and backoff
// numbers take, including the floor that keeps a tiny backoff from busy-looping.
func TestClientTimingDefaultsAreApplied(t *testing.T) {
	client, err := NewClient(ClientOptions{
		BackendURL: "https://fleetview.example.com",
		HostID:     "h",
		Token:      "t",
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if client.opts.PingInterval != DefaultPingInterval {
		t.Errorf("PingInterval = %s, want %s", client.opts.PingInterval, DefaultPingInterval)
	}
	if client.opts.PongTimeout != DefaultPongTimeout {
		t.Errorf("PongTimeout = %s, want %s", client.opts.PongTimeout, DefaultPongTimeout)
	}
	if client.opts.MinBackoff != DefaultMinBackoff {
		t.Errorf("MinBackoff = %s, want %s", client.opts.MinBackoff, DefaultMinBackoff)
	}
	if client.opts.MaxBackoff != DefaultMaxBackoff {
		t.Errorf("MaxBackoff = %s, want %s", client.opts.MaxBackoff, DefaultMaxBackoff)
	}
	if client.opts.WriteTimeout != DefaultWriteTimeout {
		t.Errorf("WriteTimeout = %s, want %s", client.opts.WriteTimeout, DefaultWriteTimeout)
	}

	tiny, err := NewClient(ClientOptions{
		BackendURL: "https://fleetview.example.com",
		HostID:     "h",
		Token:      "t",
		MinBackoff: time.Nanosecond,
		MaxBackoff: time.Nanosecond,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if tiny.opts.MinBackoff < minBackoffFloor {
		t.Errorf("MinBackoff = %s, want at least %s", tiny.opts.MinBackoff, minBackoffFloor)
	}
	if tiny.opts.MaxBackoff < tiny.opts.MinBackoff {
		t.Errorf("MaxBackoff = %s is below MinBackoff = %s", tiny.opts.MaxBackoff, tiny.opts.MinBackoff)
	}
}

// TestClientConcurrentSendsAreSerialised checks that twenty goroutines sending at
// once never corrupt a frame on the wire: gorilla allows one writer at a time,
// and the session's write lock is what guarantees it. Each frame carries a
// kilobyte of payload, so a partial or interleaved write shows up as a message
// that does not decode rather than fitting into one small write by luck.
func TestClientConcurrentSendsAreSerialised(t *testing.T) {
	const senders = 20
	const perSender = 4
	const want = senders * perSender

	payload, err := json.Marshal(map[string]string{"padding": strings.Repeat("p", 1024)})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	received := make(chan Frame, want)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.Close() }()
		for {
			_ = ws.SetReadDeadline(time.Now().Add(waitFor))
			_, raw, err := ws.ReadMessage()
			if err != nil {
				return
			}
			f, err := Decode(raw)
			if err != nil {
				t.Errorf("frame corrupted on the wire after %d intact frames: %v", len(received), err)
				return
			}
			received <- f
		}
	}))
	defer srv.Close()

	client, _ := newTestClient(t, ClientOptions{
		BackendURL:   srv.URL,
		HostID:       "host-1",
		Token:        testToken,
		PingInterval: time.Hour,
	})
	cancel, connectDone := startConnect(client)
	defer cancel()
	waitUntil(t, "the connection", client.Connected)

	var wg sync.WaitGroup
	for i := 0; i < senders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perSender; j++ {
				frame := Frame{ID: NewID(), Type: TypePing, Payload: payload}
				if err := client.Send(frame); err != nil {
					t.Errorf("concurrent Send: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()

	deadline := time.After(waitFor)
	seen := 0
	for seen < want {
		select {
		case f := <-received:
			if f.Type == TypeHello {
				continue // the session's own opening frame
			}
			if f.Type != TypePing || f.ID == "" || string(f.Payload) != string(payload) {
				t.Fatalf("unexpected frame on the wire: type=%s id=%s payload=%d bytes",
					f.Type, f.ID, len(f.Payload))
			}
			seen++
		case <-deadline:
			t.Fatalf("only %d of %d frames arrived intact", seen, want)
		}
	}
	if extra := len(received); extra != 0 {
		t.Errorf("%d frames beyond the %d sent arrived on the wire", extra, want)
	}

	_ = client.Close()
	<-connectDone
}

// TestClientContextCancellationEndsTheSession checks that cancelling the context
// of a running Connect ends the live socket and returns an error wrapping
// context.Canceled: the reader blocks in ReadMessage, which cannot watch a
// context, so a supervisor that cancels instead of calling Close must not leave
// Connect parked on a socket that will never speak again — and must not dial
// again afterwards.
func TestClientContextCancellationEndsTheSession(t *testing.T) {
	var dialCount atomic.Int32
	closed := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dialCount.Add(1)
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.Close() }()
		drainUntilClosed(ws)
		closed <- struct{}{}
	}))
	defer srv.Close()

	client, _ := newTestClient(t, ClientOptions{
		BackendURL:   srv.URL,
		HostID:       "host-1",
		Token:        testToken,
		PingInterval: time.Hour,
	})

	cancel, connectDone := startConnect(client)
	waitUntil(t, "the connection", client.Connected)

	cancel()
	select {
	case err := <-connectDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Connect after a cancelled context = %v, want context.Canceled", err)
		}
	case <-time.After(waitFor):
		t.Fatal("Connect did not return after its context was cancelled")
	}
	select {
	case <-closed:
	case <-time.After(waitFor):
		t.Fatal("the socket stayed open after the context was cancelled")
	}
	if client.Connected() {
		t.Error("Connected reports a live session after the context was cancelled")
	}
	time.Sleep(noRetryWindow)
	if got := dialCount.Load(); got != 1 {
		t.Errorf("the client dialled %d times around one cancelled context, want 1", got)
	}
}

// TestClientProtocolErrorCloseIsRetriedOnceAndStops checks the 1011 rule: the
// control plane reporting a protocol error means a bug rather than weather, so
// the client reconnects once on a fresh socket and then stops with
// ErrProtocolFault instead of dialling on into a storm that cannot succeed.
func TestClientProtocolErrorCloseIsRetriedOnceAndStops(t *testing.T) {
	var dialCount atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dialCount.Add(1)
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.Close() }()
		_ = ws.SetReadDeadline(time.Now().Add(waitFor))
		if _, _, err := ws.ReadMessage(); err != nil { // hello
			return
		}
		sendClose(ws, websocket.CloseInternalServerErr, "protocol error") // 1011
		_ = ws.Close()
	}))
	defer srv.Close()

	client, logs := newTestClient(t, ClientOptions{
		BackendURL:   srv.URL,
		HostID:       "host-1",
		Token:        testToken,
		MinBackoff:   2 * time.Millisecond,
		MaxBackoff:   5 * time.Millisecond,
		PingInterval: time.Hour,
	})

	_, connectDone := startConnect(client)
	select {
	case err := <-connectDone:
		if !errors.Is(err, ErrProtocolFault) {
			t.Fatalf("Connect = %v, want an error wrapping ErrProtocolFault", err)
		}
	case <-time.After(waitFor):
		t.Fatal("Connect did not stop after a repeated 1011 close")
	}
	if got := dialCount.Load(); got != 2 {
		t.Errorf("the client dialled %d times after repeated protocol errors, want 2", got)
	}
	// The stop is logged with the host id: an agent that has given up on the
	// control channel has to say so where an operator will read it.
	logs.waitForLine(t, "level=ERROR", "host_id=host-1", "repeated protocol error")

	time.Sleep(noRetryWindow)
	if got := dialCount.Load(); got != 2 {
		t.Errorf("a third dial happened after Connect returned: dialled %d times, want 2", got)
	}
}

// TestClientInjectedBackoffDrivesTheReconnectDelay checks that a supplied
// reporter.Backoff is the retry policy the reconnect loop draws from: its
// bounds win over MinBackoff and MaxBackoff, which here would hold every retry
// back for an hour.
func TestClientInjectedBackoffDrivesTheReconnectDelay(t *testing.T) {
	dials := make(chan struct{}, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		select {
		case dials <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	// A neutral jitter source keeps each step at its nominal value.
	policy := reporter.NewBackoffWithSource(nil, func() float64 { return 0.5 })
	policy.Min = 5 * time.Millisecond
	policy.Max = 20 * time.Millisecond

	client, _ := newTestClient(t, ClientOptions{
		BackendURL: srv.URL,
		HostID:     "host-1",
		Token:      testToken,
		Backoff:    policy,
		MinBackoff: time.Hour,
		MaxBackoff: time.Hour,
	})

	cancel, connectDone := startConnect(client)
	defer cancel()
	for i := 0; i < 3; i++ {
		select {
		case <-dials:
		case <-time.After(waitFor):
			t.Fatalf("only %d dial attempts arrived: the injected policy was not used", i)
		}
	}

	_ = client.Close()
	select {
	case <-connectDone:
	case <-time.After(waitFor):
		t.Fatal("Connect did not return after Close")
	}
}

// TestClientDialUsesWSSForAnHTTPSBackend checks the scheme translation at the
// wire: an https backend origin dials wss, not ws. The handshake is the proof —
// a ws:// dial sends a plaintext upgrade request to a TLS listener and never
// completes, so a session that opens against httptest's TLS server can only have
// been opened over wss. This is the production shape; the local stack's http
// origin, which dials ws, is what every other case in this file exercises.
func TestClientDialUsesWSSForAnHTTPSBackend(t *testing.T) {
	type handshake struct {
		path string
		tls  bool
		auth string
	}
	seen := make(chan handshake, 1)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.Close() }()
		hello, ok := readFrameWithin(t, ws, waitFor)
		if !ok {
			return
		}
		if hello.Type != TypeHello {
			t.Errorf("first frame = %q, want %q", hello.Type, TypeHello)
			return
		}
		select {
		case seen <- handshake{
			path: r.URL.Path,
			tls:  r.TLS != nil,
			auth: r.Header.Get(authorizationHeader),
		}:
		default:
		}
		drainUntilClosed(ws)
	}))
	defer srv.Close()

	client, _ := newTestClient(t, ClientOptions{
		BackendURL:   srv.URL, // httptest's TLS server reports an https:// origin
		HostID:       "host-1",
		Token:        testToken,
		PingInterval: time.Hour,
		Dialer:       &websocket.Dialer{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}},
		MinBackoff:   5 * time.Millisecond,
		MaxBackoff:   20 * time.Millisecond,
	})
	want := "wss://" + strings.TrimPrefix(srv.URL, "https://") + controlChannelPath
	if got := client.URL(); got != want {
		t.Errorf("URL() = %q, want %q", got, want)
	}

	cancel, connectDone := startConnect(client)
	defer cancel()

	select {
	case got := <-seen:
		if !got.tls {
			t.Error("the upgrade arrived without TLS: the client dialled ws at an https origin")
		}
		if got.path != controlChannelPath {
			t.Errorf("upgrade path = %q, want %q", got.path, controlChannelPath)
		}
		if got.auth != "Bearer "+testToken {
			t.Errorf("Authorization = %q, want the bearer token", got.auth)
		}
	case <-time.After(waitFor):
		t.Fatal("the client never completed a wss handshake")
	}
	// The server holds the hello as soon as the frame lands, while the client
	// publishes the session only once the dial returns — after the hello is on
	// the wire, so that hello is the first frame any sender can see. Waiting for
	// the publication is what keeps the assertion about the completed handshake
	// instead of about which goroutine the scheduler ran first.
	waitUntil(t, "the connected session", client.Connected)

	_ = client.Close()
	select {
	case err := <-connectDone:
		if err != nil {
			t.Errorf("Connect after Close = %v, want nil", err)
		}
	case <-time.After(waitFor):
		t.Fatal("Connect did not return after Close")
	}
}

// TestClientNeverLogsTheToken drives a whole session — the upgrade, the connect
// line, a frame the client refuses, a reconnect after a peer close — and asserts
// no logged line carries the token. The upgrade headers hold the credential, so
// a debug line that dumped the handshake would put it in the agent's log, which
// an operator pastes into a ticket.
func TestClientNeverLogsTheToken(t *testing.T) {
	const token = "fv-agent-secret-token-3b7e9d2c"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.Close() }()
		if _, ok := readFrameWithin(t, ws, waitFor); !ok { // hello
			return
		}
		// A frame the client refuses, then a close the client reconnects after:
		// both produce logs, so a silent logger cannot make the check vacuous.
		_ = ws.WriteMessage(websocket.TextMessage, []byte(`{"type":`))
		sendClose(ws, websocket.CloseGoingAway, "host restart") // 1001
		_ = ws.Close()
	}))
	defer srv.Close()

	client, logs := newTestClient(t, ClientOptions{
		BackendURL: srv.URL,
		HostID:     "host-1",
		Token:      token,
		MinBackoff: 50 * time.Millisecond,
		MaxBackoff: 100 * time.Millisecond,
	})

	cancel, connectDone := startConnect(client)
	defer cancel()

	logs.waitForLine(t, "level=INFO", "agent channel connected")
	logs.waitForLine(t, "level=WARN", "channel frame refused")
	if logged := logs.String(); strings.Contains(logged, token) {
		t.Errorf("the agent token was logged; the log held:\n%s", logged)
	}

	_ = client.Close()
	select {
	case <-connectDone:
	case <-time.After(waitFor):
		t.Fatal("Connect did not return after Close")
	}
	if logged := logs.String(); strings.Contains(logged, token) {
		t.Errorf("the agent token was logged; the log held:\n%s", logged)
	}
}

// stalledControlPlane is a control plane that accepts the TCP connection and
// never answers the WebSocket upgrade: it reads the upgrade request and then
// says nothing, which is the failure that parks a dial inside gorilla's
// synchronous read of the response. requested is how a case waits for its dial
// to reach the stall before it aborts it.
type stalledControlPlane struct {
	origin    string
	requested atomic.Int32
}

// startStalledControlPlane starts one on a loopback port and closes it, with
// every connection it accepted, when the test ends.
func startStalledControlPlane(t *testing.T) *stalledControlPlane {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on a loopback port: %v", err)
	}
	plane := &stalledControlPlane{origin: "http://" + ln.Addr().String()}

	var mu sync.Mutex
	var conns []net.Conn
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, conn := range conns {
			_ = conn.Close()
		}
	})

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
			go func(c net.Conn) {
				// Read the request line so a case can tell its upgrade request
				// has landed, then answer nothing at all and leave the
				// connection open.
				_, _ = bufio.NewReader(c).ReadString('\n')
				plane.requested.Add(1)
			}(conn)
		}
	}()
	return plane
}

// countDials returns a NetDialContext that counts every connection attempt and
// dials normally, which is how a case asserts a stalled handshake is aborted
// rather than retried. countPlainDials is the same for a dialer that supplies
// NetDial instead of a context-aware dial function.
func countDials(dials *atomic.Int32) func(context.Context, string, string) (net.Conn, error) {
	netDialer := &net.Dialer{}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		dials.Add(1)
		return netDialer.DialContext(ctx, network, addr)
	}
}

func countPlainDials(dials *atomic.Int32) func(string, string) (net.Conn, error) {
	return func(network, addr string) (net.Conn, error) {
		dials.Add(1)
		return net.Dial(network, addr)
	}
}

// TestClientDialAbortsAStalledHandshake checks the stop path a control plane
// that accepts the connection and never answers the upgrade puts the agent in.
// gorilla reads the upgrade response on the dialling goroutine and watches no
// context while it does, so only closing the connection ends that read:
// cancelling the context must return an error wrapping context.Canceled and
// Close must return nil, both inside the agent's shutdown drain rather than at
// the dialer's handshake timeout, and neither may dial a second time.
func TestClientDialAbortsAStalledHandshake(t *testing.T) {
	// stalledHandshake is the dialer's own bound. A minute sits far past waitFor,
	// so the size of the case's assertion window is the proof that the abort and
	// not the handshake timeout ended the dial.
	const stalledHandshake = time.Minute

	newStalledClient := func(t *testing.T, plane *stalledControlPlane, dials func(*websocket.Dialer)) *Client {
		t.Helper()
		dialer := &websocket.Dialer{HandshakeTimeout: stalledHandshake}
		dials(dialer)
		client, _ := newTestClient(t, ClientOptions{
			BackendURL: plane.origin,
			HostID:     "host-1",
			Token:      testToken,
			Dialer:     dialer,
			MinBackoff: 2 * time.Millisecond,
			MaxBackoff: 5 * time.Millisecond,
		})
		return client
	}

	t.Run("the context is cancelled", func(t *testing.T) {
		plane := startStalledControlPlane(t)
		var dials atomic.Int32
		client := newStalledClient(t, plane, func(d *websocket.Dialer) {
			d.NetDialContext = countDials(&dials)
		})

		cancel, connectDone := startConnect(client)
		waitUntil(t, "the upgrade request to reach the stalled control plane", func() bool {
			return plane.requested.Load() == 1
		})

		cancel()
		select {
		case err := <-connectDone:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Connect after a cancelled context = %v, want an error wrapping context.Canceled", err)
			}
		case <-time.After(waitFor):
			t.Fatal("Connect did not return after its context was cancelled mid-handshake")
		}

		time.Sleep(noRetryWindow)
		if got := dials.Load(); got != 1 {
			t.Errorf("the client dialled %d times around one cancelled handshake, want 1", got)
		}
	})

	t.Run("Close is called", func(t *testing.T) {
		plane := startStalledControlPlane(t)
		var dials atomic.Int32
		client := newStalledClient(t, plane, func(d *websocket.Dialer) {
			d.NetDialContext = countDials(&dials)
		})

		_, connectDone := startConnect(client)
		waitUntil(t, "the upgrade request to reach the stalled control plane", func() bool {
			return plane.requested.Load() == 1
		})

		if err := client.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		select {
		case err := <-connectDone:
			if err != nil {
				t.Fatalf("Connect after Close = %v, want nil", err)
			}
		case <-time.After(waitFor):
			t.Fatal("Connect did not return after Close was called mid-handshake")
		}

		time.Sleep(noRetryWindow)
		if got := dials.Load(); got != 1 {
			t.Errorf("the client dialled %d times while one handshake stalled, want 1", got)
		}
	})

	// A dialer that supplies only NetDial — the one dial function gorilla calls
	// without a context — must be covered too: the abort has to close the
	// connection that dial function opened, not just a context-aware one.
	t.Run("the caller's dialer dials through NetDial", func(t *testing.T) {
		plane := startStalledControlPlane(t)
		var dials atomic.Int32
		client := newStalledClient(t, plane, func(d *websocket.Dialer) {
			d.NetDial = countPlainDials(&dials)
		})

		cancel, connectDone := startConnect(client)
		waitUntil(t, "the upgrade request to reach the stalled control plane", func() bool {
			return plane.requested.Load() == 1
		})

		cancel()
		select {
		case err := <-connectDone:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Connect after a cancelled context = %v, want an error wrapping context.Canceled", err)
			}
		case <-time.After(waitFor):
			t.Fatal("Connect did not return after its context was cancelled mid-handshake")
		}

		time.Sleep(noRetryWindow)
		if got := dials.Load(); got != 1 {
			t.Errorf("the client dialled %d times around one cancelled handshake, want 1", got)
		}
	})
}

// TestClientDialerHandshakeBound checks the bound a dial runs under. With no
// Dialer configured the client must not inherit gorilla's 45-second
// DefaultDialer timeout — it outlasts the agent's drain budget — so it dials
// with that dialer's transport configuration and its own handshakeTimeout; a
// caller's own bound is kept as given, an unset one is filled, and the caller's
// dialer is never mutated.
func TestClientDialerHandshakeBound(t *testing.T) {
	cases := []struct {
		name      string
		dialer    *websocket.Dialer
		want      time.Duration
		wantProxy bool
	}{
		{
			name:      "no dialer configured",
			dialer:    nil,
			want:      handshakeTimeout,
			wantProxy: true,
		},
		{
			name:   "a caller's own bound is kept",
			dialer: &websocket.Dialer{HandshakeTimeout: time.Minute},
			want:   time.Minute,
		},
		{
			name:   "an unset bound on a caller's dialer is filled",
			dialer: &websocket.Dialer{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}},
			want:   handshakeTimeout,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := time.Duration(0)
			if tc.dialer != nil {
				before = tc.dialer.HandshakeTimeout
			}
			client, _ := newTestClient(t, ClientOptions{
				BackendURL: "https://fleetview.example.com",
				HostID:     "host-1",
				Token:      testToken,
				Dialer:     tc.dialer,
			})

			d := client.dialer()
			if d.HandshakeTimeout != tc.want {
				t.Errorf("HandshakeTimeout = %s, want %s", d.HandshakeTimeout, tc.want)
			}
			if tc.wantProxy && d.Proxy == nil {
				t.Error("the default dialer has no proxy function: a proxied deployment could not dial the control plane")
			}
			if tc.dialer != nil && tc.dialer.HandshakeTimeout != before {
				t.Errorf("the caller's dialer was mutated: HandshakeTimeout = %s, want %s",
					tc.dialer.HandshakeTimeout, before)
			}
		})
	}
}
