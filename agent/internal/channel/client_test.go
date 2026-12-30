package channel

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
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

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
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

	client, err := NewClient(ClientOptions{
		BackendURL:   srv.URL,
		HostID:       "host-1",
		Token:        "token-abc",
		AgentVersion: "1.2.3",
		Logger:       quietLogger(),
		PingInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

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
	if got.auth != "Bearer token-abc" {
		t.Errorf("Authorization = %q, want the bearer token", got.auth)
	}
	if got.hostID != "host-1" {
		t.Errorf("%s = %q, want host-1", hostIDHeader, got.hostID)
	}
	if got.hello.Type != TypeHello || got.hello.ID == "" {
		t.Errorf("first frame = %+v, want a hello with an id", got.hello)
	}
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

	client, err := NewClient(ClientOptions{
		BackendURL:   srv.URL,
		HostID:       "host-1",
		Token:        "token-abc",
		Logger:       quietLogger(),
		PingInterval: 20 * time.Millisecond,
		PongTimeout:  200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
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

// TestAuthCloseIsTerminal checks that a 1008 close ends Connect with
// ErrAuthFailed and that the client does not dial again.
func TestAuthCloseIsTerminal(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		// Read the hello so the client is fully connected before the refusal.
		_ = ws.SetReadDeadline(time.Now().Add(waitFor))
		_, _, _ = ws.ReadMessage()
		_ = ws.WriteMessage(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "auth failed"),
		)
		_ = ws.Close()
	}))
	defer srv.Close()

	client, err := NewClient(ClientOptions{
		BackendURL: srv.URL,
		HostID:     "host-1",
		Token:      "revoked-token",
		Logger:     quietLogger(),
		MinBackoff: 2 * time.Millisecond,
		MaxBackoff: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	_, connectDone := startConnect(client)
	select {
	case err := <-connectDone:
		if !errors.Is(err, ErrAuthFailed) {
			t.Fatalf("Connect = %v, want an error wrapping ErrAuthFailed", err)
		}
	case <-time.After(waitFor):
		t.Fatal("Connect did not return after a 1008 close")
	}
	// Give a retry loop time to show itself if one existed.
	time.Sleep(50 * time.Millisecond)
	if got := attempts.Load(); got != 1 {
		t.Errorf("the client dialled %d times after an authentication refusal, want 1", got)
	}
}

// TestUpgradeRefusalIsTerminal checks the other spelling of an authentication
// refusal: an upgrade answered 401 before any socket exists.
func TestUpgradeRefusalIsTerminal(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"detail":"agent_unauthenticated"}`)
	}))
	defer srv.Close()

	client, err := NewClient(ClientOptions{
		BackendURL: srv.URL,
		HostID:     "host-1",
		Token:      "bad-token",
		Logger:     quietLogger(),
		MinBackoff: 2 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	_, connectDone := startConnect(client)
	select {
	case err := <-connectDone:
		if !errors.Is(err, ErrAuthFailed) {
			t.Fatalf("Connect = %v, want an error wrapping ErrAuthFailed", err)
		}
	case <-time.After(waitFor):
		t.Fatal("Connect did not return after a 401 upgrade refusal")
	}
}

// TestClientReconnectsAfterGoingAway checks that a clean control-plane close
// (1001, a backend restart) is followed by a reconnect, that the disconnect
// callbacks run, and that the second connection serves frames again.
func TestClientReconnectsAfterGoingAway(t *testing.T) {
	var connections atomic.Int32
	secondReqHandled := make(chan struct{}, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.Close() }()
		n := connections.Add(1)

		_ = ws.SetReadDeadline(time.Now().Add(waitFor))
		_, _, err = ws.ReadMessage() // hello
		if err != nil {
			return
		}
		if n == 1 {
			// The backend is shutting down: 1001 tells the agent to come back.
			_ = ws.WriteMessage(
				websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseGoingAway, "host restart"),
			)
			return
		}
		if !writeFrame(t, ws, Frame{ID: "req-after-reconnect", Type: TypeRequest}) {
			return
		}
		drainUntilClosed(ws)
	}))
	defer srv.Close()

	client, err := NewClient(ClientOptions{
		BackendURL: srv.URL,
		HostID:     "host-1",
		Token:      "token-abc",
		Logger:     quietLogger(),
		MinBackoff: 5 * time.Millisecond,
		MaxBackoff: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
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
	if got := connections.Load(); got < 2 {
		t.Errorf("the server saw %d connections, want at least 2", got)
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

// TestPongTimeoutEndsTheSessionAndReconnects checks the liveness deadline: a
// control plane that stops answering pings loses the session, the disconnect
// callbacks run, and the client dials again.
func TestPongTimeoutEndsTheSessionAndReconnects(t *testing.T) {
	var connections atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.Close() }()
		connections.Add(1)
		// Read and discard everything: the peer never answers a ping.
		drainUntilClosed(ws)
	}))
	defer srv.Close()

	client, err := NewClient(ClientOptions{
		BackendURL:   srv.URL,
		HostID:       "host-1",
		Token:        "token-abc",
		Logger:       quietLogger(),
		PingInterval: 15 * time.Millisecond,
		PongTimeout:  15 * time.Millisecond,
		MinBackoff:   5 * time.Millisecond,
		MaxBackoff:   10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	var disconnects atomic.Int32
	client.OnDisconnect(func() { disconnects.Add(1) })

	cancel, connectDone := startConnect(client)
	defer cancel()

	waitUntil(t, "a second connection after the pong timeout", func() bool { return connections.Load() >= 2 })
	waitUntil(t, "the disconnect callback", func() bool { return disconnects.Load() >= 1 })

	_ = client.Close()
	select {
	case <-connectDone:
	case <-time.After(waitFor):
		t.Fatal("Connect did not return after Close")
	}
}

// TestMalformedFrameIsSkipped checks that a frame which fails to decode is
// logged and refused without dropping the session: the next valid frame still
// reaches its handler.
func TestMalformedFrameIsSkipped(t *testing.T) {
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

	client, err := NewClient(ClientOptions{
		BackendURL:   srv.URL,
		HostID:       "host-1",
		Token:        "token-abc",
		Logger:       quietLogger(),
		PingInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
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

	_ = client.Close()
	<-connectDone
}

// TestAgentFrameTypeFromThePeerEndsTheSession checks the protocol-fault path:
// a frame whose type belongs to the agent's own vocabulary cannot have come from
// a correct control plane, so the session ends and the client reconnects.
func TestAgentFrameTypeFromThePeerEndsTheSession(t *testing.T) {
	var connections atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.Close() }()
		if connections.Add(1) == 1 {
			_ = ws.SetReadDeadline(time.Now().Add(waitFor))
			if _, _, err := ws.ReadMessage(); err != nil { // hello
				return
			}
			if !writeFrame(t, ws, Frame{ID: NewID(), Type: TypeHello}) {
				return
			}
		}
		drainUntilClosed(ws)
	}))
	defer srv.Close()

	client, err := NewClient(ClientOptions{
		BackendURL: srv.URL,
		HostID:     "host-1",
		Token:      "token-abc",
		Logger:     quietLogger(),
		MinBackoff: 10 * time.Millisecond,
		MaxBackoff: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	var disconnects atomic.Int32
	client.OnDisconnect(func() { disconnects.Add(1) })

	cancel, connectDone := startConnect(client)
	defer cancel()

	waitUntil(t, "the reconnect after the protocol fault", func() bool { return connections.Load() >= 2 })
	if disconnects.Load() < 1 {
		t.Error("the disconnect callback did not run for the protocol fault")
	}

	_ = client.Close()
	select {
	case <-connectDone:
	case <-time.After(waitFor):
		t.Fatal("Connect did not return after Close")
	}
}

// TestSendWithoutAConnectionFails checks ErrNotConnected: a stream cannot queue
// frames for a socket that does not exist.
func TestSendWithoutAConnectionFails(t *testing.T) {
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

// TestOversizedFrameIsRefused checks the 256 KiB bound on the write path.
func TestOversizedFrameIsRefused(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.Close() }()
		drainUntilClosed(ws)
	}))
	defer srv.Close()

	client, err := NewClient(ClientOptions{
		BackendURL:   srv.URL,
		HostID:       "host-1",
		Token:        "token-abc",
		Logger:       quietLogger(),
		PingInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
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

// TestTimingDefaultsAreApplied checks the defaults the liveness and backoff
// numbers take, including the floor that keeps a tiny backoff from busy-looping.
func TestTimingDefaultsAreApplied(t *testing.T) {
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

// TestConcurrentSendsAreSerialised checks that many goroutines sending at once
// never corrupt a frame on the wire: gorilla allows one writer at a time and the
// session's write lock is what guarantees it.
func TestConcurrentSendsAreSerialised(t *testing.T) {
	const senders = 8
	const perSender = 8

	received := make(chan Frame, senders*perSender)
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
				t.Errorf("frame corrupted on the wire: %v", err)
				return
			}
			received <- f
		}
	}))
	defer srv.Close()

	client, err := NewClient(ClientOptions{
		BackendURL:   srv.URL,
		HostID:       "host-1",
		Token:        "token-abc",
		Logger:       quietLogger(),
		PingInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	cancel, connectDone := startConnect(client)
	defer cancel()
	waitUntil(t, "the connection", client.Connected)

	var wg sync.WaitGroup
	for i := 0; i < senders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perSender; j++ {
				if err := client.Send(Frame{ID: NewID(), Type: TypePing}); err != nil {
					t.Errorf("concurrent Send: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()

	deadline := time.After(waitFor)
	seen := 0
	for seen < senders*perSender {
		select {
		case f := <-received:
			if f.Type == TypeHello {
				continue // the session's own opening frame
			}
			if f.Type != TypePing || f.ID == "" {
				t.Fatalf("unexpected frame on the wire: %+v", f)
			}
			seen++
		case <-deadline:
			t.Fatalf("only %d of %d frames arrived", seen, senders*perSender)
		}
	}

	_ = client.Close()
	<-connectDone
}

// TestContextCancellationEndsTheSession checks that cancelling the context of a
// running Connect ends the live socket and returns context.Canceled: the reader
// blocks in ReadMessage, which cannot watch a context, so a supervisor that
// cancels instead of calling Close must not leave Connect parked on a socket
// that will never speak again.
func TestContextCancellationEndsTheSession(t *testing.T) {
	closed := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.Close() }()
		drainUntilClosed(ws)
		closed <- struct{}{}
	}))
	defer srv.Close()

	client, err := NewClient(ClientOptions{
		BackendURL:   srv.URL,
		HostID:       "host-1",
		Token:        "token-abc",
		Logger:       quietLogger(),
		PingInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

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
}

// TestProtocolErrorCloseIsRetriedOnceAndStops checks the 1011 rule: the control
// plane reporting a protocol error means a bug rather than weather, so the
// client reconnects once on a fresh socket and then stops with ErrProtocolFault
// instead of dialling on into a storm that cannot succeed.
func TestProtocolErrorCloseIsRetriedOnceAndStops(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.Close() }()
		_ = ws.SetReadDeadline(time.Now().Add(waitFor))
		if _, _, err := ws.ReadMessage(); err != nil { // hello
			return
		}
		_ = ws.WriteMessage(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseInternalServerErr, "protocol error"),
		)
		_ = ws.Close()
	}))
	defer srv.Close()

	client, err := NewClient(ClientOptions{
		BackendURL:   srv.URL,
		HostID:       "host-1",
		Token:        "token-abc",
		Logger:       quietLogger(),
		MinBackoff:   2 * time.Millisecond,
		MaxBackoff:   5 * time.Millisecond,
		PingInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	_, connectDone := startConnect(client)
	select {
	case err := <-connectDone:
		if !errors.Is(err, ErrProtocolFault) {
			t.Fatalf("Connect = %v, want an error wrapping ErrProtocolFault", err)
		}
	case <-time.After(waitFor):
		t.Fatal("Connect did not stop after a repeated 1011 close")
	}
	if got := attempts.Load(); got != 2 {
		t.Errorf("the client dialled %d times after repeated protocol errors, want 2", got)
	}
}

// TestInjectedBackoffDrivesTheReconnectDelay checks that a supplied
// reporter.Backoff is the retry policy the reconnect loop draws from: its
// bounds win over MinBackoff and MaxBackoff, which here would hold every retry
// back for an hour.
func TestInjectedBackoffDrivesTheReconnectDelay(t *testing.T) {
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

	client, err := NewClient(ClientOptions{
		BackendURL: srv.URL,
		HostID:     "host-1",
		Token:      "token-abc",
		Logger:     quietLogger(),
		Backoff:    policy,
		MinBackoff: time.Hour,
		MaxBackoff: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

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
