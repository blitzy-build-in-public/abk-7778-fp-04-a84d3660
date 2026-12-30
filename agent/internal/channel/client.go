package channel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/fleetview/fleetview/agent/internal/reporter"
)

// This file is the agent's side of the single control socket (plan 0.4.2, 0.4.5,
// 0.7.3). The agent dials out; the control plane never opens a connection to a
// host. One connection carries every operator action as a typed frame, so its
// liveness and its framing are the two things this file owns:
//
//   - Framing: every message is one frame envelope (frames.go), encoded on send
//     and decoded on receipt. A read is bounded to MaxFrameBytes (256 KiB, plan
//     0.4.5) so a peer cannot make the agent buffer an unbounded message.
//   - Liveness: the agent sends a `ping` frame every PingInterval and expects the
//     control plane's `pong` echoing its id within PongTimeout. The control
//     plane's own 20s/10s ping named in plan 0.7.3 is uvicorn's protocol-level
//     WebSocket keepalive (backend/app/agent_hub/protocol.py declares no server
//     `ping` frame), which gorilla answers automatically with a pong; it is not
//     something this file sends.
//
// Reconnection belongs to this file too. A control socket dies whenever the
// backend restarts, a proxy reaps an idle connection or the network blinks; the
// agent's job is to come back, with the agent's shared retry policy
// (reporter.Backoff: doubling delays between MinBackoff and MaxBackoff, spread
// by jitter so a fleet that lost the same backend does not return in lockstep),
// unless the control plane refused its credentials — a 1008 close, or an
// upgrade answered 401/403 — which is terminal because a revoked token
// reconnects into a storm and never succeeds. A 1011 close is the control
// plane's protocol complaint: that is a bug rather than weather, so it is
// retried once and then left alone. Everything the agent reports keeps flowing
// over HTTPS while the channel is down (see the package comment); a channel
// outage removes operator actions and nothing else.
//
// Nothing in this file logs a frame payload or a header: a `pty.input` payload is
// an operator's keystrokes and the upgrade headers carry the host token.

// controlChannelPath is the route the backend mounts the agent control channel
// on (backend/app/api/routes_agent.py: `@router.websocket("/channel")` under the
// `/api/v1/agent` prefix). The configured backend URL is the origin the agent
// also posts its reports to, so the path is appended to it rather than taken
// from the configuration.
const controlChannelPath = "/api/v1/agent/channel"

// Authorization and host-identity headers, exactly as backend/app/api/deps.py
// names them: AGENT_HOST_HEADER is "X-Fleetview-Host-Id" and the credential
// travels as `Authorization: Bearer <token>`. The same pair authenticates the
// report and log ingest routes and the channel handshake, so the host id is not
// inferred from the token.
const (
	authorizationHeader = "Authorization"
	hostIDHeader        = "X-Fleetview-Host-Id"
)

// MaxFrameBytes bounds one frame in either direction: 256 KiB of plan 0.4.5's
// bounded buffering. A read past it fails the connection (gorilla's read limit
// answers with a close frame) and a write past it is refused before it reaches
// the socket, so neither direction can put an oversized message on the wire.
const MaxFrameBytes = 262144

// Defaults for the timing knobs on ClientOptions. The two liveness numbers are
// plan 0.7.3's, read from the server side of the same contract:
// backend/app/agent_hub/protocol.py sets SERVER_PING_INTERVAL = 20 and
// PONG_TIMEOUT = 10, and a dead connection is detected on the agent side inside
// one ping interval plus one pong timeout of the failure. The backoff bounds are
// reporter's: one second before the first retry, sixty seconds as the hard
// ceiling every reconnect delay is clamped to (plan 0.4.2).
const (
	DefaultPingInterval = 20 * time.Second
	DefaultPongTimeout  = 10 * time.Second
	DefaultMinBackoff   = 1 * time.Second
	DefaultMaxBackoff   = 60 * time.Second
	DefaultWriteTimeout = 10 * time.Second

	// handshakeTimeout bounds one upgrade attempt: a control plane that accepts
	// the connection and never answers the WebSocket handshake must not wedge
	// the reconnect loop on one dial. It is the bound for a dial whose context
	// is still alive, so 15s is a reconnect-loop figure rather than a shutdown
	// one: a stop ends the handshake through the context instead of waiting this
	// out, because the agent's own drain budget is shorter than this deadline
	// (cmd/fleetview-agent's shutdownDrain). See dial for how.
	handshakeTimeout = 15 * time.Second

	// minBackoffFloor keeps a test's sub-millisecond backoff from becoming a busy
	// loop: a reconnect attempt is never closer than this to the previous one.
	minBackoffFloor = time.Millisecond
)

// Sentinel errors a caller classifies with errors.Is.
var (
	// ErrAuthFailed means the control plane refused this host's credentials: the
	// channel closed with 1008, or the upgrade was answered 401 or 403. It is
	// terminal — Connect returns it instead of reconnecting — because retrying a
	// revoked token only builds a reconnect storm. A host whose token is reissued
	// is restarted with a new configuration.
	ErrAuthFailed = errors.New("channel: agent credentials refused")

	// ErrNotConnected means Send was called while no socket is open — before the
	// first connection, between a disconnect and the next reconnect, or after
	// Close. A stream that gets it is answering a request the host can no longer
	// serve, so the failure is reported rather than queued.
	ErrNotConnected = errors.New("channel: not connected")

	// ErrFrameTooLarge means the frame would exceed MaxFrameBytes on the wire. It
	// is refused in the agent rather than sent, because the control plane's own
	// bound would reject it and the failure would arrive attached to the wrong
	// frame.
	ErrFrameTooLarge = errors.New("channel: frame exceeds the 256 KiB frame bound")

	// errPongTimeout is the session failure when the control plane's pong did not
	// arrive within PongTimeout of the agent's ping.
	errPongTimeout = errors.New("channel: no pong within the pong timeout")

	// errDialAborted is the dial failure when the agent itself ended the
	// handshake — its context ended or Close was called — before the connection
	// was established, so there was nothing for the abort to close. A dial whose
	// connection was already open fails with the transport's own error instead,
	// because closing that connection is what ends the upgrade read.
	errDialAborted = errors.New("channel: dial aborted")

	// ErrProtocolFault means the control plane closed the channel with 1011: it
	// decided the frames it received were invalid (plan 0.7.3's protocol-error
	// code). It is a bug on one side of the socket rather than a network blip,
	// so Connect retries it once and then stops — a caller that reads this from
	// Connect knows the channel will not come back on its own. Everything the
	// agent reports keeps flowing over HTTPS meanwhile.
	ErrProtocolFault = errors.New("channel: the control plane reported a protocol error")
)

// FrameHandler handles one inbound frame. ctx is the session's context: it is
// cancelled when the connection the frame arrived on ends, so work a handler
// starts for a stream is stopped by a disconnect without the router having to
// track it.
//
// The handler runs on the connection's single reader goroutine, in arrival
// order, so a handler must not block for long: the router answers a long
// operation by starting a goroutine for it, and handles stream-control frames
// inline because they are short and ordered.
type FrameHandler func(ctx context.Context, f Frame)

// ClientOptions configures a Client. BackendURL, HostID and Token are required;
// every other field has a default.
type ClientOptions struct {
	// BackendURL is the control plane's origin — the same base URL the reporter
	// posts reports to, e.g. "https://fleetview.example.com" or, on the local
	// stack, "http://backend:8000". http and https are translated to ws and wss.
	BackendURL string

	// HostID is the host's identifier, sent as X-Fleetview-Host-Id on the
	// upgrade request.
	HostID string

	// Token is the host's agent token, sent as `Authorization: Bearer <token>`.
	// It is never logged.
	Token string

	// AgentVersion is what the hello frame declares, so the fleet view can show
	// which build a host runs.
	AgentVersion string

	// Dialer, when non-nil, is the WebSocket dialer used to open the socket. A
	// test supplies one with a small handshake timeout or custom TLS config; the
	// client copies it and fills the handshake timeout on the copy only when the
	// caller left it unset, so the caller's value is never mutated and its own
	// bound is never overridden. nil uses the default transport configuration
	// with this client's handshakeTimeout as the bound.
	Dialer *websocket.Dialer

	// Logger records the connection's lifecycle — connected, disconnected,
	// reconnecting — never a frame payload and never a header. nil uses
	// slog.Default().
	Logger *slog.Logger

	// Now is the clock the liveness deadlines are measured against, injected so a
	// test can advance it. nil uses time.Now.
	Now func() time.Time

	// PingInterval is how often the agent sends a ping frame.
	// Zero or negative takes DefaultPingInterval.
	PingInterval time.Duration

	// PongTimeout is how long the agent waits for the pong answering its ping.
	// Zero or negative takes DefaultPongTimeout.
	PongTimeout time.Duration

	// Backoff, when non-nil, is the retry policy the reconnect loop draws its
	// delays from. It is the agent's shared policy type (internal/reporter), so
	// the report loop, the log tailer and this channel spread their retries the
	// same way. The client owns its attempt state for the duration of a Connect,
	// so a caller passes a policy it is not also driving elsewhere. nil builds
	// one from MinBackoff and MaxBackoff.
	Backoff *reporter.Backoff

	// MinBackoff and MaxBackoff bound the delay between reconnect attempts when
	// Backoff is nil. Zero or negative take DefaultMinBackoff and
	// DefaultMaxBackoff.
	MinBackoff time.Duration
	MaxBackoff time.Duration

	// WriteTimeout bounds one frame write, so a peer that stopped reading cannot
	// block a handler forever. Zero or negative takes DefaultWriteTimeout.
	WriteTimeout time.Duration
}

// withDefaults fills every unset timing field and the logger and clock.
func (o ClientOptions) withDefaults() ClientOptions {
	if o.PingInterval <= 0 {
		o.PingInterval = DefaultPingInterval
	}
	if o.PongTimeout <= 0 {
		o.PongTimeout = DefaultPongTimeout
	}
	if o.MinBackoff <= 0 {
		o.MinBackoff = DefaultMinBackoff
	}
	if o.MinBackoff < minBackoffFloor {
		o.MinBackoff = minBackoffFloor
	}
	if o.MaxBackoff <= 0 {
		o.MaxBackoff = DefaultMaxBackoff
	}
	if o.MaxBackoff < o.MinBackoff {
		o.MaxBackoff = o.MinBackoff
	}
	if o.WriteTimeout <= 0 {
		o.WriteTimeout = DefaultWriteTimeout
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return o
}

// channelURL turns the configured backend origin into the control channel's
// WebSocket URL. The origin is the one the reporter uses, so the scheme is
// translated (http→ws, https→wss) and the path is appended to any base path the
// deployment already carries, because the API may be mounted under a prefix.
func channelURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("channel: backend URL is empty")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("channel: backend URL %q is not a URL: %w", raw, err)
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "ws":
		u.Scheme = "ws"
	case "https", "wss":
		u.Scheme = "wss"
	default:
		return "", fmt.Errorf(
			"channel: backend URL scheme %q is not http or https", u.Scheme,
		)
	}
	if u.Host == "" {
		return "", fmt.Errorf("channel: backend URL %q names no host", raw)
	}
	u.Path = strings.TrimRight(u.Path, "/") + controlChannelPath
	u.RawQuery = ""
	u.Fragment = ""
	return u.String(), nil
}

// Client owns the agent's control socket: the dial, the read loop, the ping
// loop, the reconnect loop and the handler registry.
//
// One Client is created per process and Connect runs on the process's lifetime
// context. Send, Close and the On/OnDisconnect registrations are safe for
// concurrent use from any goroutine: the router calls Send from its handlers and
// the main loop calls Close on shutdown.
type Client struct {
	opts ClientOptions
	url  string

	mu       sync.Mutex
	handlers map[string][]FrameHandler
	unknown  FrameHandler
	disconns []func()
	active   *session
	running  bool
	closed   bool

	// closedCh is closed by the first Close, so a reconnect backoff sleep ends
	// immediately on shutdown instead of waiting out the delay.
	closedCh  chan struct{}
	closeOnce sync.Once
}

// NewClient validates the options and builds a client that is ready to Connect.
// It opens nothing: no socket, no goroutine and no state file.
func NewClient(opts ClientOptions) (*Client, error) {
	if strings.TrimSpace(opts.HostID) == "" {
		return nil, errors.New("channel: host id is required")
	}
	if strings.TrimSpace(opts.Token) == "" {
		return nil, errors.New("channel: agent token is required")
	}
	target, err := channelURL(opts.BackendURL)
	if err != nil {
		return nil, err
	}
	return &Client{
		opts:     opts.withDefaults(),
		url:      target,
		handlers: make(map[string][]FrameHandler),
		closedCh: make(chan struct{}),
	}, nil
}

// URL reports the WebSocket endpoint the client dials. The token is not part of
// it, so it is safe to log.
func (c *Client) URL() string { return c.url }

// logger never returns nil, so every log call in this file is safe on a Client
// built without NewClient's defaults.
func (c *Client) logger() *slog.Logger {
	if c.opts.Logger != nil {
		return c.opts.Logger
	}
	return slog.Default()
}

// now reads the injected clock, defaulting to time.Now.
func (c *Client) now() time.Time {
	if c.opts.Now != nil {
		return c.opts.Now()
	}
	return time.Now()
}

// On registers h for frames of type typ. A type may have several handlers; they
// run in registration order on the reader goroutine. A router registers one
// handler per inbound frame type (request, stream.open, config.sync).
func (c *Client) On(typ string, h FrameHandler) {
	if h == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.handlers == nil {
		c.handlers = make(map[string][]FrameHandler)
	}
	c.handlers[typ] = append(c.handlers[typ], h)
}

// OnUnknown registers h for a frame whose type this build does not know:
// neither an agent frame type nor a control-plane frame type (frames.go's
// IsInbound and IsOutbound both reject it). Decode lets such a type through so
// that a newer control plane does not fail at the socket (plan 0.1.3's forward
// compatibility), and this hook is how the dispatcher answers it instead of the
// frame being dropped. One handler is kept; a second registration replaces the
// first.
func (c *Client) OnUnknown(h FrameHandler) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.unknown = h
}

// unknownHandler returns the registered unknown-type handler, if any.
func (c *Client) unknownHandler() FrameHandler {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.unknown
}

// OnDisconnect registers fn to run every time an established connection ends —
// a peer close, a failed ping, a transport error or a Close call — before the
// next reconnect attempt. The router uses it to cancel every stream that
// connection carried, because the control plane fails those same streams on its
// side of the socket.
//
// The callbacks run on their own goroutine, so a slow callback cannot delay the
// reconnect.
func (c *Client) OnDisconnect(fn func()) {
	if fn == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.disconns = append(c.disconns, fn)
}

// Connected reports whether a socket is open right now.
func (c *Client) Connected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.active != nil
}

// Send encodes f and writes it to the open socket under the connection's write
// lock. A WebSocket allows one concurrent writer, and frames are written from
// the ping loop, from handler goroutines and from handlers running on the reader
// itself, so every write takes the same lock.
//
// Send returns ErrNotConnected when no socket is open, ErrFrameTooLarge when the
// encoded frame would exceed MaxFrameBytes, and the transport's error when the
// write failed. A failed write ends the session: the socket is closed so the
// reader notices and the reconnect loop starts, which is what makes a stream's
// failure to send an operator keystroke a disconnect rather than a lost frame.
func (c *Client) Send(f Frame) error {
	c.mu.Lock()
	s := c.active
	c.mu.Unlock()
	if s == nil {
		return ErrNotConnected
	}
	return s.send(f)
}

// Close ends the channel for good: it closes the open socket, aborts a dial
// whose handshake is still in flight, wakes a reconnect backoff sleep and makes
// Connect return nil. It is idempotent.
func (c *Client) Close() error {
	c.mu.Lock()
	c.closed = true
	s := c.active
	c.mu.Unlock()
	c.closeOnce.Do(func() { close(c.closedCh) })
	if s != nil {
		s.close(errors.New("channel: closed by the agent"))
	}
	return nil
}

// isClosed reports whether Close has been called.
func (c *Client) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// Connect runs the control channel for as long as ctx lives: it dials, speaks
// hello, serves frames until the socket ends, and then reconnects after a delay
// drawn from the agent's shared retry policy (reporter.Backoff, bounded by
// MinBackoff and MaxBackoff).
//
// It returns nil when Close was called, ctx.Err() — wrapped — when the context
// ended, ErrAuthFailed — wrapped — when the control plane refused this host's
// credentials, and ErrProtocolFault when the control plane closed the
// channel with 1011 twice in a row. A 1008 refusal is terminal because a
// revoked token reconnects into a storm that can never succeed; a protocol
// fault is retried once because it means a bug rather than weather, and a bug
// that survives a fresh socket will survive the next one too. Every other
// failure (a backend restart, a proxy timeout, a DNS blip) is retried for as
// long as ctx lives, because it is transient from the agent's point of view.
// Only one Connect may run at a time.
func (c *Client) Connect(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	if c.running {
		c.mu.Unlock()
		return errors.New("channel: Connect is already running")
	}
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.running = true
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.running = false
		c.mu.Unlock()
	}()

	backoff := c.reconnectBackoff()
	// protocolFaults counts consecutive sessions the control plane ended with a
	// protocol error. One is retried on a fresh socket; two in a row is a bug
	// that a reconnect cannot fix, so the loop stops instead of dialling on.
	protocolFaults := 0

	for {
		if err := ctx.Err(); err != nil {
			return connectStopped(err)
		}
		if c.isClosed() {
			return nil
		}

		sess, err := c.dial(ctx)
		if err == nil {
			backoff.Reset()
			c.setActive(sess)
			c.logger().Info("agent channel connected",
				slog.String("url", c.url),
				slog.String("host_id", c.opts.HostID),
			)
			err = c.runSession(ctx, sess)
			c.clearActive(sess)
			c.fireDisconnect()
		}

		if errors.Is(err, ErrAuthFailed) {
			c.logger().Error("agent channel refused",
				slog.String("error", err.Error()),
				slog.String("host_id", c.opts.HostID),
			)
			return err
		}
		if c.isClosed() {
			c.noteDisconnect(err)
			return nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return connectStopped(ctxErr)
		}

		if errors.Is(err, ErrProtocolFault) {
			protocolFaults++
			if protocolFaults > 1 {
				c.logger().Error("agent channel stopped after a repeated protocol error",
					slog.String("error", errString(err)),
					slog.String("host_id", c.opts.HostID),
				)
				return err
			}
			c.logger().Error("agent channel protocol error; reconnecting once",
				slog.String("error", errString(err)),
				slog.String("host_id", c.opts.HostID),
			)
		} else {
			protocolFaults = 0
		}

		c.noteDisconnect(err)
		delay := backoff.Next()
		c.logger().Warn("agent channel reconnecting",
			slog.String("error", errString(err)),
			slog.Duration("in", delay),
			slog.Int("attempt", backoff.Attempts()),
		)

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return connectStopped(ctx.Err())
		case <-c.closedCh:
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}

// reconnectBackoff returns the retry policy the reconnect loop draws its delays
// from: the one the caller supplied, or one built from the configured bounds on
// the agent's shared policy type, which contributes the doubling factor and the
// ±20% jitter that keeps a fleet from returning in lockstep.
func (c *Client) reconnectBackoff() *reporter.Backoff {
	if c.opts.Backoff != nil {
		return c.opts.Backoff
	}
	b := reporter.NewBackoff()
	b.Min = c.opts.MinBackoff
	b.Max = c.opts.MaxBackoff
	return b
}

// connectStopped wraps a context cause so a caller can still classify it with
// errors.Is while the error says which operation ended.
func connectStopped(cause error) error {
	return fmt.Errorf("channel: connect stopped: %w", cause)
}

// noteDisconnect logs a connection's end at the level its cause deserves: a
// session the agent closed itself is not a fault and needs no line at all.
func (c *Client) noteDisconnect(err error) {
	if err == nil {
		return
	}
	c.logger().Warn("agent channel disconnected", slog.String("error", errString(err)))
}

// setActive publishes the live session so Send can reach it.
func (c *Client) setActive(s *session) {
	c.mu.Lock()
	c.active = s
	c.mu.Unlock()
}

// clearActive withdraws the session if it is still the published one. A session
// is only ever replaced after it ends, so the identity check is a guard rather
// than a race resolution.
func (c *Client) clearActive(s *session) {
	c.mu.Lock()
	if c.active == s {
		c.active = nil
	}
	c.mu.Unlock()
}

// fireDisconnect runs every registered disconnect callback on its own goroutine.
func (c *Client) fireDisconnect() {
	c.mu.Lock()
	fns := make([]func(), len(c.disconns))
	copy(fns, c.disconns)
	c.mu.Unlock()
	for _, fn := range fns {
		go func(f func()) {
			defer func() {
				if r := recover(); r != nil {
					c.logger().Error("channel disconnect callback panicked",
						slog.Any("panic", r),
					)
				}
			}()
			f()
		}(fn)
	}
}

// handlersFor returns a copy of the handlers registered for typ.
func (c *Client) handlersFor(typ string) []FrameHandler {
	c.mu.Lock()
	defer c.mu.Unlock()
	hs := c.handlers[typ]
	if len(hs) == 0 {
		return nil
	}
	out := make([]FrameHandler, len(hs))
	copy(out, hs)
	return out
}

// connAborter holds the network connection a handshake is running on, so an
// upgrade can be ended from outside the goroutine that is blocked in it.
//
// gorilla's Dialer.DialContext writes the upgrade request and reads the answer
// with http.ReadResponse on the calling goroutine. The context it is given
// bounds the dial through the connection's deadline and nothing more: that read
// never watches a context, so cancelling the caller's context does not end it —
// only the deadline or closing the connection does. Closing the connection is
// therefore what this client aborts a handshake with, which is what keeps a
// control plane that accepts the connection and stays silent from holding the
// dial past the caller's cancellation and the agent's shutdown drain.
//
// The zero value tracks nothing and is ready to use.
type connAborter struct {
	mu     sync.Mutex
	conn   net.Conn
	closed bool
}

// track records conn as the connection an abort closes, reporting whether the
// abort has already run. A true result means the aborter had nothing to close
// when it ran, so the caller owns closing conn itself: whoever aborted asked for
// this connection to be dead on arrival.
func (a *connAborter) track(conn net.Conn) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return true
	}
	a.conn = conn
	return false
}

// abort closes the tracked connection and makes every later track report that
// the abort already ran. It is safe to call before a connection is tracked, more
// than once, and from several goroutines: the context's abort and the Close
// watcher both reach it.
func (a *connAborter) abort() {
	a.mu.Lock()
	a.closed = true
	conn := a.conn
	a.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}

// adopt hands a freshly dialled connection to the aborter, closing it straight
// away when the abort ran while the connection was still being established.
func (a *connAborter) adopt(conn net.Conn) (net.Conn, error) {
	if a.track(conn) {
		_ = conn.Close()
		return nil, errDialAborted
	}
	return conn, nil
}

// wrapDialContext wraps a dial function so the connection it opens is the one
// abort closes. A dialer that supplies its own NetDialContext or
// NetDialTLSContext keeps doing the dialling; only the connection it returns is
// tracked.
func (a *connAborter) wrapDialContext(
	dial func(context.Context, string, string) (net.Conn, error),
) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return a.adopt(conn)
	}
}

// wrapDial wraps a NetDial function — one without a context — the same way.
func (a *connAborter) wrapDial(
	dial func(string, string) (net.Conn, error),
) func(string, string) (net.Conn, error) {
	return func(network, addr string) (net.Conn, error) {
		conn, err := dial(network, addr)
		if err != nil {
			return nil, err
		}
		return a.adopt(conn)
	}
}

// dialer returns the WebSocket dialer one dial runs on: a copy of the caller's,
// or the default transport configuration without gorilla's 45-second handshake
// timeout, which would outlast every deadline this client documents. The
// handshake timeout is filled in only when the dialer carries none of its own,
// so a caller — a test above all — can shorten the bound and the copy never
// mutates the caller's dialer.
func (c *Client) dialer() websocket.Dialer {
	dialer := c.opts.Dialer
	if dialer == nil {
		dialer = &websocket.Dialer{Proxy: http.ProxyFromEnvironment}
	}
	d := *dialer
	if d.HandshakeTimeout <= 0 {
		d.HandshakeTimeout = handshakeTimeout
	}
	return d
}

// dial opens one control socket and sends its hello frame. Every failure the
// agent can retry is returned as an error; an authentication refusal is wrapped
// with ErrAuthFailed so Connect stops trying.
//
// A dial ends when the caller's context ends or Close is called, whatever the
// control plane is doing: the handshake runs on a connection tracked by a
// connAborter, and cancelling the context or closing the client closes that
// connection, which is the only thing that interrupts gorilla's synchronous
// read of the upgrade answer.
func (c *Client) dial(ctx context.Context) (*session, error) {
	d := c.dialer()

	header := http.Header{}
	header.Set(authorizationHeader, "Bearer "+c.opts.Token)
	header.Set(hostIDHeader, c.opts.HostID)

	// dialCtx is the context the abort watches rather than ctx itself, so that
	// this dial's own cleanup can cancel it without aborting a handshake that is
	// already over: the defers below are ordered for exactly that.
	dialCtx, cancelDial := context.WithCancel(ctx)
	defer cancelDial()

	aborter := &connAborter{}
	// stopAbort is deferred after cancelDial, so it runs first: cancelDial must
	// never be what closes the connection of a dial that succeeded, and with the
	// abort disarmed the cancel closes nothing. When stopAbort reports that the
	// abort already ran, the caller's context ended while the handshake was in
	// flight and closing the connection is the intended outcome.
	stopAbort := context.AfterFunc(dialCtx, aborter.abort)
	defer stopAbort()

	// Close can be called while a dial is in flight and is not a context of its
	// own, so it is watched here. The goroutine ends with the dial.
	abortWatcherDone := make(chan struct{})
	defer close(abortWatcherDone)
	go func() {
		select {
		case <-c.closedCh:
			aborter.abort()
		case <-abortWatcherDone:
		}
	}()

	// Track the connection the handshake runs on. gorilla dials a plain ws URL
	// through NetDialContext, then NetDial, and only then through a bare
	// net.Dialer of its own; that last fallback would give the aborter nothing
	// to close, so a wrapped net.Dialer is supplied whenever neither of those
	// two dial functions is set.
	if d.NetDialTLSContext != nil {
		d.NetDialTLSContext = aborter.wrapDialContext(d.NetDialTLSContext)
	}
	if d.NetDialContext != nil {
		d.NetDialContext = aborter.wrapDialContext(d.NetDialContext)
	}
	if d.NetDial != nil {
		d.NetDial = aborter.wrapDial(d.NetDial)
	}
	if d.NetDialContext == nil && d.NetDial == nil {
		netDialer := &net.Dialer{}
		d.NetDialContext = aborter.wrapDialContext(netDialer.DialContext)
	}

	ws, resp, err := d.DialContext(dialCtx, c.url, header)
	if resp != nil && resp.Body != nil {
		// The upgrade answer has no body worth reading; closing it returns the
		// connection to the transport's pool.
		_ = resp.Body.Close()
	}
	if err != nil {
		if resp != nil && (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) {
			return nil, fmt.Errorf("%w: upgrade answered %d", ErrAuthFailed, resp.StatusCode)
		}
		if resp != nil {
			return nil, fmt.Errorf("channel dial %s: %w (HTTP %d)", c.url, err, resp.StatusCode)
		}
		return nil, fmt.Errorf("channel dial %s: %w", c.url, err)
	}

	ws.SetReadLimit(MaxFrameBytes)

	sess := &session{
		client:  c,
		ws:      ws,
		inbound: make(chan struct{}, 1),
	}
	payload, err := json.Marshal(struct {
		AgentVersion string `json:"agent_version"`
	}{AgentVersion: c.opts.AgentVersion})
	if err != nil {
		sess.close(err)
		return nil, fmt.Errorf("channel hello payload: %w", err)
	}
	hello := Frame{ID: NewID(), Type: TypeHello, Payload: payload}
	if err := sess.send(hello); err != nil {
		sess.close(err)
		return nil, fmt.Errorf("channel hello: %w", err)
	}
	return sess, nil
}

// runSession serves one established connection until it ends: the hello frame is
// already sent, the ping loop runs beside the reader, and both stop when the
// socket does. The returned error is the session's failure, nil when the agent
// closed it or the context ended.
func (c *Client) runSession(ctx context.Context, s *session) error {
	sessionCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	s.setContext(sessionCtx)

	// The reader blocks in ReadMessage, which has no way to watch a context, so
	// cancelling ctx has to close the socket for the session to end at all.
	// Without this, a caller that cancels instead of calling Close leaves
	// Connect parked on a socket that will never speak again.
	stopWatcher := context.AfterFunc(ctx, func() { s.close(nil) })
	defer stopWatcher()

	pingDone := make(chan struct{})
	go func() {
		defer close(pingDone)
		s.pingLoop()
	}()

	err := s.readLoop(sessionCtx)

	// Close the socket first: the ping loop selects on the context, but a send
	// already blocked on the socket is released by the close.
	s.close(nil)
	cancel()
	<-pingDone

	if failure := s.failureErr(); failure != nil {
		return failure
	}
	if err == nil || c.isClosed() || ctx.Err() != nil {
		return nil
	}
	return err
}

// session is one established connection. It is created by dial, served by
// runSession, reached by Send while it is the client's active session, and
// discarded when it ends — nothing about a connection survives it except what
// the handlers recorded.
type session struct {
	client *Client
	ws     *websocket.Conn

	writeMu   sync.Mutex
	closeOnce sync.Once

	mu      sync.Mutex
	ctx     context.Context
	closed  bool
	failure error

	// inbound carries one signal per inbound frame from the reader to the ping
	// loop, which is how any frame the peer sends answers the ping outstanding.
	// It is buffered one deep, so a signal that arrives while the ping loop is
	// busy is kept and a second one is dropped rather than blocking the reader.
	inbound chan struct{}
}

// setContext records the session's lifetime context. Handlers receive it, so
// work started for a stream is cancelled when its connection ends.
func (s *session) setContext(ctx context.Context) {
	s.mu.Lock()
	s.ctx = ctx
	s.mu.Unlock()
}

// sessionContext returns the session's lifetime context, or context.Background
// before runSession has set it.
func (s *session) sessionContext() context.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx == nil {
		return context.Background()
	}
	return s.ctx
}

// isClosed reports whether this session's socket has been closed.
func (s *session) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// failureErr returns the failure that ended the session, if one was recorded
// before the socket was closed.
func (s *session) failureErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.failure
}

// fail records err as the session's failure and closes the socket, which is
// what unblocks a reader blocked on ReadMessage. The first failure wins: a
// close that follows it is a consequence, not a second cause.
func (s *session) fail(err error) {
	s.mu.Lock()
	if s.failure == nil {
		s.failure = err
	}
	s.mu.Unlock()
	s.closeSocket()
}

// close ends the session, recording cause as its failure when one is given. It
// is idempotent.
func (s *session) close(cause error) {
	if cause != nil {
		s.mu.Lock()
		if s.failure == nil {
			s.failure = cause
		}
		s.mu.Unlock()
	}
	s.closeSocket()
}

// closeSocket closes the underlying connection exactly once.
func (s *session) closeSocket() {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		_ = s.ws.Close()
	})
}

// send encodes f and writes it to this session's socket. It is the one write
// path: the hello frame, the agent's pings and every frame the router sends all
// go through here.
func (s *session) send(f Frame) error {
	raw, err := Encode(f)
	if err != nil {
		return err
	}
	if len(raw) > MaxFrameBytes {
		return fmt.Errorf(
			"%w: %s frame for stream %q is %d bytes",
			ErrFrameTooLarge, f.Type, f.StreamID, len(raw),
		)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.isClosed() {
		return ErrNotConnected
	}
	_ = s.ws.SetWriteDeadline(s.client.now().Add(s.client.opts.WriteTimeout))
	if err := s.ws.WriteMessage(websocket.TextMessage, raw); err != nil {
		// A write that failed leaves the socket in an unknown state, so the
		// session ends here and the reconnect loop takes over; the frame is not
		// retried, because a control frame replayed out of order is worse than a
		// stream that reports its disconnect.
		s.fail(fmt.Errorf("channel write of %s frame failed: %w", f.Type, err))
		return fmt.Errorf("channel write of %s frame failed: %w", f.Type, err)
	}
	return nil
}

// pingLoop sends a ping frame every PingInterval and fails the session when the
// pong answering a ping has not arrived within PongTimeout. It ends when the
// session's context is done or its socket is closed.
//
// The pong deadline is a timer of its own rather than a check at the next tick.
// PongTimeout (10s) sits inside PingInterval (20s) in the liveness contract
// (plan 0.7.3), so a tick-quantised check would only notice a silent peer two
// intervals later, at 40s, instead of at the 30s the bound names.
func (s *session) pingLoop() {
	ctx := s.sessionContext()
	ticker := time.NewTicker(s.client.opts.PingInterval)
	defer ticker.Stop()

	deadline := time.NewTimer(s.client.opts.PongTimeout)
	deadline.Stop()
	defer deadline.Stop()
	// due is the channel the select watches for the outstanding ping's deadline,
	// and nil while no ping is waiting for an answer: a nil channel never fires.
	var due <-chan time.Time

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.inbound:
			// Any inbound frame answers the ping that is outstanding. The ping
			// itself is only sent on a tick, so this branch ends the iteration.
			deadline.Stop()
			due = nil
			continue
		case <-due:
			s.fail(fmt.Errorf("%w after %s", errPongTimeout, s.client.opts.PongTimeout))
			return
		case <-ticker.C:
		}
		if s.isClosed() {
			return
		}

		// Drop a signal that predates this ping, so a frame that arrived before
		// it was sent cannot pass for its answer.
		for drained := false; !drained; {
			select {
			case <-s.inbound:
			default:
				drained = true
			}
		}

		if err := s.send(Frame{ID: NewID(), Type: TypePing}); err != nil {
			// send has already ended the session on a write failure; a send that
			// found the session closed means the reader is closing it too.
			return
		}
		deadline.Reset(s.client.opts.PongTimeout)
		due = deadline.C
	}
}

// noteInbound records that the peer sent something, which answers the liveness
// question the ping asked. Any inbound frame counts, the same rule the control
// plane applies to the agent's frames (backend/app/agent_hub/registry.py
// read_loop), so a lost pong beside a flowing stream never fails the session.
//
// It never blocks the reader: the signal channel is one deep and a signal
// already pending says exactly what this one would.
func (s *session) noteInbound() {
	select {
	case s.inbound <- struct{}{}:
	default:
	}
}

// readLoop reads and delivers frames until the socket ends. A frame that fails
// to decode is refused and logged beside its length — never its payload — and
// the connection continues, because one malformed frame from a newer control
// plane must not drop every open stream. A frame carrying the agent's own
// vocabulary is a protocol fault on the connection and ends it, the mirror of the
// backend closing with 1011 when the agent sends a control-plane type.
func (s *session) readLoop(ctx context.Context) error {
	for {
		messageType, raw, err := s.ws.ReadMessage()
		if err != nil {
			return s.classifyRead(err)
		}
		if messageType != websocket.TextMessage {
			s.fail(fmt.Errorf(
				"channel protocol fault: binary message of %d bytes (frames are JSON text)", len(raw),
			))
			return s.failureErr()
		}
		frame, err := Decode(raw)
		if err != nil {
			s.client.logger().Warn("channel frame refused",
				slog.String("error", errString(err)),
				slog.Int("bytes", len(raw)),
			)
			continue
		}
		s.noteInbound()
		if IsInbound(frame.Type) {
			s.fail(fmt.Errorf(
				"channel protocol fault: the control plane sent the agent frame type %q", frame.Type,
			))
			return s.failureErr()
		}
		s.client.deliver(ctx, frame)
	}
}

// classifyRead turns a ReadMessage failure into the session's outcome. A socket
// the agent closed itself carries the failure that caused the close, or nil when
// the close was the intended end of the session (Close, or the context). A peer
// close maps 1008 onto ErrAuthFailed, which is the code the control plane uses
// for a refused credential, and 1011 onto ErrProtocolFault, which is how it
// reports a framing fault (plan 0.7.3); every other close code is a disconnect
// the reconnect loop answers.
func (s *session) classifyRead(err error) error {
	if failure := s.failureErr(); failure != nil {
		return failure
	}
	if s.isClosed() {
		return nil
	}
	var closeErr *websocket.CloseError
	if errors.As(err, &closeErr) {
		switch closeErr.Code {
		case websocket.ClosePolicyViolation:
			return fmt.Errorf("%w: the control plane closed the channel with 1008 (%s)",
				ErrAuthFailed, closeErr.Text)
		case websocket.CloseInternalServerErr:
			return fmt.Errorf("%w: the control plane closed the channel with 1011 (%s)",
				ErrProtocolFault, closeErr.Text)
		}
		return fmt.Errorf("channel closed by peer: code %d %q", closeErr.Code, closeErr.Text)
	}
	if errors.Is(err, net.ErrClosed) || errors.Is(err, websocket.ErrCloseSent) {
		return nil
	}
	return fmt.Errorf("channel read failed: %w", err)
}

// deliver hands one decoded frame to the handlers registered for its type.
// Pong frames are the liveness answer and need no handler; a handler that panics
// is contained here so one bad handler cannot take the connection's reader down.
//
// A type this build does not know at all — neither an agent frame type nor a
// control-plane frame type — goes to the unknown-type handler when one is
// registered, so it is answered rather than dropped and logged at Warn when
// nothing is. A known type with no handler (pong, or stream.ack which this
// control plane never sends) is simply read past.
func (c *Client) deliver(ctx context.Context, f Frame) {
	handlers := c.handlersFor(f.Type)
	if len(handlers) == 0 {
		if !IsInbound(f.Type) && !IsOutbound(f.Type) {
			if h := c.unknownHandler(); h != nil {
				c.invoke(ctx, h, f)
				return
			}
			c.logger().Warn("channel frame of an unknown type",
				slog.String("type", f.Type),
				slog.String("id", f.ID),
			)
			return
		}
		if f.Type != TypePong {
			c.logger().Debug("channel frame with no handler",
				slog.String("type", f.Type),
				slog.String("stream_id", f.StreamID),
			)
		}
		return
	}
	for _, h := range handlers {
		c.invoke(ctx, h, f)
	}
}

// invoke runs one handler, recovering a panic so the connection survives it.
func (c *Client) invoke(ctx context.Context, h FrameHandler, f Frame) {
	defer func() {
		if r := recover(); r != nil {
			c.logger().Error("channel handler panicked",
				slog.String("type", f.Type),
				slog.Any("panic", r),
			)
		}
	}()
	h(ctx, f)
}
