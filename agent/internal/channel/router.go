package channel

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/fleetview/fleetview/agent/internal/collector"
	"github.com/fleetview/fleetview/agent/internal/config"
	"github.com/fleetview/fleetview/agent/internal/docker"
	"github.com/fleetview/fleetview/agent/internal/probe"
	"github.com/fleetview/fleetview/agent/internal/reporter"
	"github.com/fleetview/fleetview/agent/internal/tailer"
)

// This file is the channel's dispatcher: it registers the handlers a Client
// calls for each inbound frame type, decodes each operation's payload, runs the
// handler that owns it (docker.go, pty.go, logs.go, deploy.go) and turns its
// outcome into the frame the control plane expects.
//
// The op vocabulary is closed (frames.go): a frame naming an op this file does
// not know is answered with `unsupported` and changes nothing. A frame whose
// payload cannot be decoded is answered with `invalid_payload`. Neither case
// closes the socket, because the control plane's own protocol handler turns a
// bad frame into a stream or request failure and keeps the connection for the
// next operator action.
//
// An operation reaches its handler in one of two spellings: the op named in the
// payload of a request or a stream.open — what the control plane's frame
// builders send — or the op used as the frame type itself, which is the shape
// the folder brief lists. Both are honoured. A frame type that is neither a
// known frame type nor a known op is answered `unsupported` and logged at Warn
// with its type and id, because frames.go's Decode lets an unknown type through
// for forward compatibility and an unrecognised frame is never dropped silently.
//
// Two concurrency rules hold throughout:
//
//   - The frame handlers this file registers run on the connection's single
//     reader goroutine, in arrival order, and do only short, non-blocking work
//     there: registering a stream, queueing keystrokes on the terminal
//     session's input backlog, resizing it, pausing it, closing it. The PTY
//     write itself runs on the session's own writer goroutine (pty.go):
//     queueing never waits for the shell, so a program that stops reading
//     cannot park the reader goroutine and silence the host's control channel.
//     Every operation that waits — a listing, a container action, a log
//     stream, a terminal's read loop, a pull, a deploy, a backfill — runs on
//     its own goroutine, so one slow host operation cannot stall the keystrokes
//     of an operator's terminal.
//   - A stream's frames are numbered from 1 under the stream's own mutex, and
//     its terminal frame is sent exactly once. The control plane's SeqTracker
//     reads the gap in those numbers as a dropped frame, so two producers on one
//     stream (a PTY's read loop and its closing path, say) must not interleave.

// defaultMaxStreams bounds the streams one connection may hold at once. Two
// terminals, a couple of container log streams, one pull, one deploy and a
// backfill fit comfortably inside it; the ceiling exists so a control plane that
// opens streams without closing them cannot grow the agent's goroutine count
// without bound (plan 0.4.5's bounded buffering). No request may spawn unbounded
// goroutines, which is why the ceiling is fixed and never derived from what a
// peer asks for. RouterOptions.MaxStreams overrides it.
const defaultMaxStreams = 16

// defaultRequestTimeout bounds one one-shot operation — a listing, an
// inspection, a container action, an on-demand probe — so a daemon call that
// never answers cannot hold a goroutine, and an operator's request, for ever.
// The bound sits above the agent's 10 s container-stop grace and under the
// control plane's own 60 s allowance for a container action, so the agent is
// the side that answers a stuck operation, and it answers with CodeTimeout.
// RouterOptions.RequestTimeout overrides it.
const defaultRequestTimeout = 30 * time.Second

// streamReapTick is how often a stream's orphan reaper compares its peer
// deadline against the router's clock. It polls rather than arming a timer for
// the reason pty.go's supervisor does: RouterOptions.Now is injectable, so a
// test that advances a fake clock must be noticed without sleeping for the real
// window. Each tick is one comparison, and MaxStreams bounds how many reapers
// run at once.
const streamReapTick = 200 * time.Millisecond

// RouterOptions configures a Router. Config is required; every other field has
// a defined default.
type RouterOptions struct {
	// Config is the agent's effective configuration at startup — loaded from
	// the file and reconciled with the persisted effective file by the caller.
	// A config.sync push replaces it inside the router.
	Config *config.Config

	// Logger records every operation's start and outcome, never a payload and
	// never terminal content. nil uses slog.Default().
	Logger *slog.Logger

	// Token is the host's agent token. It is never logged; the router holds it
	// only so the config.sync refusal record can scrub the state_dir path the
	// error it reports can name, because state_dir's path can embed the
	// credential (AAP §0.14.1: agent logs are always safe to paste).
	Token string

	// Now is the router's clock: the orphan reapers measure a stream's peer
	// deadline against it, and a test advances a fake clock rather than
	// sleeping for the window. nil uses time.Now.
	Now func() time.Time

	// MaxStreams is the ceiling on streams one connection may hold open at
	// once. Zero or negative takes defaultMaxStreams. It is the whole bound on
	// the goroutines a peer can cause: a stream above the ceiling is refused
	// with CodeBusy rather than started.
	MaxStreams int

	// RequestTimeout bounds one one-shot operation. Zero or negative takes
	// defaultRequestTimeout. An operation that outlives it is answered with
	// CodeTimeout and its context is cancelled, which stops the daemon call or
	// probe batch it was running.
	RequestTimeout time.Duration

	// StreamReapAfter is how long a non-terminal stream survives without a
	// frame from the control plane. Zero or negative takes DefaultReapAfter,
	// the same 30s window a terminal session's own peer deadline uses: the
	// control plane heartbeats every stream it keeps open with stream.keepalive
	// well inside it, so a stream past it belongs to a peer that is gone. It is
	// measured against Now, so a test can reap a stream by advancing a fake
	// clock rather than by sleeping for the window.
	StreamReapAfter time.Duration

	// Docker answers the docker.* operations. nil means the Docker runtime is
	// unavailable on this host: every docker.* op is answered with
	// runtime_unavailable rather than dropped.
	Docker *DockerOperator

	// PTY owns the host's terminal session budget. nil means terminals are
	// unavailable: pty.open is answered with pty_unavailable.
	PTY *PTYManager

	// Deployer runs the deployment targets a config push may replace. nil means
	// no target is configured, so deploy.run and deploy.rollback are answered
	// with deploy_failed naming the target.
	Deployer *Deployer

	// Backfill answers logs.read requests against the configured log sources.
	Backfill *LogBackfill

	// BackfillFor rebuilds the logs.read handler for a configuration a
	// config.sync push installed. nil keeps the handler the router was built
	// with, which reads the sources it was constructed with.
	BackfillFor func(*config.Config) *LogBackfill

	// Probe runs a batch of health checks; nil means probe.Run.
	Probe func(context.Context, []probe.Check) []probe.Result

	// OnConfig runs after a config.sync push has been applied, persisted and
	// installed in the router. The caller uses it to adopt the new configuration
	// for its report loop: rebuild the collector, reconcile the followed log
	// sources. It runs on the connection's reader goroutine, so it must be quick.
	OnConfig func(*config.Config)
}

// Router dispatches the control channel's frames onto the agent's operations.
//
// One Router is created per process and attached to the Client with Attach.
// Config, Close and the handlers are safe for concurrent use: the config is
// swapped under a mutex, the open-stream table under another, and each stream's
// own state under its own.
type Router struct {
	opts RouterOptions

	mu       sync.Mutex
	cfg      *config.Config
	backfill *LogBackfill
	client   *Client

	streamsMu sync.Mutex
	streams   map[string]*streamState
	closed    bool
}

// NewRouter returns a router over opts, filling the defaults.
func NewRouter(opts RouterOptions) (*Router, error) {
	if opts.Config == nil {
		return nil, errors.New("channel: router needs a configuration")
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Probe == nil {
		opts.Probe = probe.Run
	}
	if opts.MaxStreams <= 0 {
		opts.MaxStreams = defaultMaxStreams
	}
	if opts.RequestTimeout <= 0 {
		opts.RequestTimeout = defaultRequestTimeout
	}
	if opts.StreamReapAfter <= 0 {
		opts.StreamReapAfter = DefaultReapAfter
	}
	return &Router{
		opts:     opts,
		cfg:      opts.Config,
		backfill: opts.Backfill,
		streams:  make(map[string]*streamState),
	}, nil
}

// logger returns a non-nil logger.
func (r *Router) logger() *slog.Logger {
	if r.opts.Logger != nil {
		return r.opts.Logger
	}
	return slog.Default()
}

// Config returns the configuration the router currently answers from: the one
// it was built with, or the one the most recent accepted config.sync push
// installed.
func (r *Router) Config() *config.Config {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cfg
}

// Attach registers the router's handlers on the client: the three control-plane
// frame types the agent acts on, the fallback that answers a frame type this
// build does not know, and the disconnect callback that cancels every stream
// the lost connection carried.
func (r *Router) Attach(c *Client) {
	c.On(TypeRequest, r.onRequest)
	c.On(TypeStreamOpen, r.onStreamOpen)
	c.On(TypeConfigSync, r.onConfigSync)
	// frames.go's Decode lets an unknown frame type through so a newer control
	// plane is not failed at the socket (plan 0.1.3's forward compatibility).
	// That makes answering it this file's job: without this registration the
	// client logs it at Debug and drops it, and the operator's request never
	// gets an answer at all.
	c.OnUnknown(r.onUnknown)
	c.OnDisconnect(r.connectionLost)
}

// ActiveStreams reports how many streams the router is holding open right now.
// It is the observable form of the MaxStreams ceiling: a caller checking the
// host's stream budget reads it instead of guessing from the configuration.
func (r *Router) ActiveStreams() int {
	r.streamsMu.Lock()
	defer r.streamsMu.Unlock()
	return len(r.streams)
}

// Close cancels every open stream and leaves the router refusing new ones. It
// is called on shutdown, after the client has stopped sending.
func (r *Router) Close() {
	r.streamsMu.Lock()
	r.closed = true
	open := make([]*streamState, 0, len(r.streams))
	for id, st := range r.streams {
		open = append(open, st)
		delete(r.streams, id)
	}
	r.streamsMu.Unlock()

	for _, st := range open {
		st.cancel()
		st.markEnded()
	}
}

// connectionLost cancels every stream the control plane's connection carried.
//
// The control plane fails every stream on its side of the socket when the
// connection goes (backend/app/agent_hub/registry.py `fail_all`), so a stream
// the agent kept running would be work nobody is listening to: a deploy would
// land a commit no record names and a PTY would hold a shell no operator can
// type into. Cancelling releases them at once.
func (r *Router) connectionLost() {
	r.streamsMu.Lock()
	open := make([]*streamState, 0, len(r.streams))
	for id, st := range r.streams {
		open = append(open, st)
		delete(r.streams, id)
	}
	r.streamsMu.Unlock()

	if len(open) == 0 {
		return
	}
	r.logger().Info("cancelling open streams after a disconnect",
		slog.Int("streams", len(open)),
	)
	for _, st := range open {
		st.cancel()
		st.markEnded()
	}
}

// ---------------------------------------------------------------------------
// Frame dispatch
// ---------------------------------------------------------------------------

// opEnvelope is the part of a payload every operation shares: the op name. The
// remaining keys belong to the operation and are decoded by it.
type opEnvelope struct {
	Op string `json:"op"`
}

// opOf reads the op name out of a frame payload.
func opOf(f Frame) (string, error) {
	var env opEnvelope
	if err := DecodePayload(f, &env); err != nil {
		return "", err
	}
	return env.Op, nil
}

// onRequest handles a `request` frame. A frame bound to a stream id is a stream
// control operation (keystrokes, a resize, flow control, a heartbeat, a close)
// and is applied inline because it is short, non-blocking and ordered; anything
// else is a one-shot operation and runs on its own goroutine so a slow daemon
// call cannot delay the next frame.
func (r *Router) onRequest(ctx context.Context, f Frame) {
	if f.StreamID != "" {
		r.handleStreamControl(ctx, f)
		return
	}
	go r.handleRequest(ctx, f)
}

// handleRequest runs one one-shot request and answers it with a response frame
// carrying its payload, or an error frame carrying a stable code.
func (r *Router) handleRequest(ctx context.Context, f Frame) {
	op, err := opOf(f)
	if err != nil {
		r.answerError(f, CodeInvalidPayload, "the request payload is not a JSON object")
		return
	}
	if strings.TrimSpace(op) == "" {
		r.answerError(f, CodeInvalidPayload, "the request payload names no operation")
		return
	}
	r.requestOp(ctx, f, op)
}

// requestOp runs one one-shot operation under the request deadline and answers
// it. The deadline is derived from the connection's context, so a disconnect
// still cancels the operation at once; expiry is answered with CodeTimeout by
// answerOpError rather than left to the operation's own client to label.
func (r *Router) requestOp(ctx context.Context, f Frame, op string) {
	opCtx, cancel := context.WithTimeout(ctx, r.requestTimeout())
	defer cancel()

	switch op {
	case OpDockerList:
		r.handleDockerList(opCtx, f)
	case OpDockerInspect:
		r.handleDockerLifecycle(opCtx, f, op)
	case OpDockerStart, OpDockerStop, OpDockerRestart:
		r.handleDockerLifecycle(opCtx, f, op)
	case OpProbeRun:
		r.handleProbeRun(opCtx, f)
	case OpPtyOpen, OpDockerLogs, OpDockerPull, OpDeployRun, OpDeployRollback, OpLogsRead:
		// These operations answer with a stream. A request frame cannot carry
		// one: the control plane opens them with stream.open (frames.go's op
		// split is the same one backend/app/agent_hub/protocol.py enforces).
		r.answerError(f, CodeUnsupported,
			fmt.Sprintf("%s opens a stream and must arrive as stream.open", op))
	default:
		r.logger().Warn("refusing an unknown one-shot operation",
			slog.String("type", f.Type),
			slog.String("id", f.ID),
			slog.String("op", op),
		)
		r.answerError(f, CodeUnsupported, fmt.Sprintf("operation %q is not supported", op))
	}
}

// requestTimeout reads the resolved one-shot deadline.
func (r *Router) requestTimeout() time.Duration {
	if r.opts.RequestTimeout > 0 {
		return r.opts.RequestTimeout
	}
	return defaultRequestTimeout
}

// streamReapAfter reads the resolved orphan-reap window for a non-terminal
// stream.
func (r *Router) streamReapAfter() time.Duration {
	if r.opts.StreamReapAfter > 0 {
		return r.opts.StreamReapAfter
	}
	return DefaultReapAfter
}

// now reads the router's clock, the one the orphan reapers measure a stream's
// peer deadline against.
func (r *Router) now() time.Time {
	if r.opts.Now != nil {
		return r.opts.Now()
	}
	return time.Now()
}

// touchPeer records that the control plane sent a frame for this stream.
func (r *Router) touchPeer(st *streamState) {
	st.touchPeer(r.now())
}

// answerOpError answers a failed one-shot operation. When the request's own
// deadline is what ended it, the answer is CodeTimeout: the operation's client
// reports its own cancellation as `cancelled`, which is right for a stream whose
// caller went away but hides the fact that the request outlived the bound the
// agent gave it.
func (r *Router) answerOpError(ctx context.Context, f Frame, code, message string) {
	if ctx != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		r.answerError(f, CodeTimeout, "the operation did not finish before the request deadline")
		return
	}
	r.answerError(f, code, message)
}

// onStreamOpen handles a `stream.open` frame: it reads the op the frame names
// and hands it to startStream.
func (r *Router) onStreamOpen(ctx context.Context, f Frame) {
	if f.StreamID == "" {
		// A stream operation that names no stream id opens nothing and has no
		// stream to answer on, so it is answered as a response frame rather
		// than dropped: the control plane is told the frame was malformed
		// instead of waiting out its own request timeout.
		r.logger().Warn("refusing a stream.open frame with no stream id",
			slog.String("type", f.Type), slog.String("id", f.ID))
		r.sendResponseError(f, CodeInvalidPayload, "a stream operation needs a stream_id")
		return
	}
	op, err := opOf(f)
	if err != nil {
		r.sendStreamError(f.StreamID, CodeInvalidPayload, "the stream.open payload is not a JSON object")
		return
	}
	if strings.TrimSpace(op) == "" {
		r.sendStreamError(f.StreamID, CodeInvalidPayload, "the stream.open payload names no operation")
		return
	}
	r.startStream(ctx, f, op)
}

// startStream registers a stream for the operation named and starts the
// operation on its own goroutine. The stream is registered before the goroutine
// starts, so a control frame that arrives in the same batch of frames finds it.
//
// Every stream kind but a terminal gets the router's orphan reaper: a terminal
// stream's own session carries the peer deadline (pty.go), and stream.keepalive
// moves both.
func (r *Router) startStream(ctx context.Context, f Frame, op string) {
	if f.StreamID == "" {
		r.logger().Warn("refusing a stream operation with no stream id",
			slog.String("type", f.Type), slog.String("id", f.ID), slog.String("op", op))
		r.sendResponseError(f, CodeInvalidPayload, "a stream operation needs a stream_id")
		return
	}

	st, err := r.newStream(ctx, f.StreamID)
	if err != nil {
		r.sendStreamError(f.StreamID, CodeBusy, err.Error())
		return
	}

	switch op {
	case OpDockerLogs:
		r.startStreamReaper(st)
		go r.runDockerLogs(st, f)
	case OpDockerPull:
		r.startStreamReaper(st)
		go r.runDockerPull(st, f)
	case OpPtyOpen:
		go r.runPTY(st, f)
	case OpDeployRun:
		r.startStreamReaper(st)
		go r.runDeploy(st, f, false)
	case OpDeployRollback:
		r.startStreamReaper(st)
		go r.runDeploy(st, f, true)
	case OpLogsRead:
		r.startStreamReaper(st)
		go r.runLogsRead(st, f)
	case OpDockerList, OpDockerInspect, OpDockerStart, OpDockerStop, OpDockerRestart, OpProbeRun:
		st.fail(CodeUnsupported, fmt.Sprintf("%s answers with a response, not a stream", op))
	default:
		r.logger().Warn("refusing an unknown streaming operation",
			slog.String("type", f.Type),
			slog.String("id", f.ID),
			slog.String("op", op),
		)
		st.fail(CodeUnsupported, fmt.Sprintf("operation %q is not supported", op))
	}
}

// startStreamReaper starts the orphan reaper for a stream that is not a
// terminal.
//
// The control plane heartbeats every stream it keeps open with stream.keepalive
// (plan 0.4.5), so a non-terminal stream — a container log tail, a pull, a
// deploy, a rollback, a log backfill — whose heartbeats stop belongs to a
// control plane that is gone or has forgotten it, and plan 0.4.5 has the agent
// reap the orphan rather than let the work run with nobody reading it. It is
// one goroutine per stream, bounded by MaxStreams, and it ends when the
// stream's context does.
func (r *Router) startStreamReaper(st *streamState) {
	go func() {
		ticker := time.NewTicker(streamReapTick)
		defer ticker.Stop()
		for {
			select {
			case <-st.ctx.Done():
				return
			case <-ticker.C:
				if !st.peerExpired(r.now(), r.streamReapAfter()) {
					continue
				}
				r.reapStream(st)
				return
			}
		}
	}()
}

// reapStream ends a stream whose control plane went silent. It sends nothing —
// the peer that would read a terminal frame is the one that stopped sending —
// and cancels the stream's context, so the operation's daemon call or git
// command stops and the stream's slot is released.
func (r *Router) reapStream(st *streamState) {
	st.cancel()
	st.markEnded()
	r.streamDone(st.id)
	r.logger().Info("reaped an orphaned stream",
		slog.String("stream_id", st.id),
		slog.Duration("reap_after", r.streamReapAfter()),
	)
}

// handleStreamControl applies a stream-control request (a `request` frame bound
// to a stream id). The control plane does not read an answer to these — it
// sends them with `send_control` — so a failure is logged and answered with a
// response frame nothing waits on, never with stream.error, which would end the
// operator's stream over a dropped keystroke.
func (r *Router) handleStreamControl(_ context.Context, f Frame) {
	op, err := opOf(f)
	if err != nil {
		r.answerError(f, CodeInvalidPayload, "the control payload is not a JSON object")
		return
	}
	if strings.TrimSpace(op) == "" {
		r.answerError(f, CodeInvalidPayload, "the control payload names no operation")
		return
	}
	r.applyStreamControl(f, op)
}

// applyStreamControl applies one control operation to the stream it names. The
// pty.input, pty.resize, pty.pause and pty.resume operations act on a terminal
// session's own stream, pty.close ends it, and stream.keepalive records the
// control plane's per-stream heartbeat. Every one of them is refused with
// CodeInvalidPayload when the stream id is not open here, and an op outside the
// closed set is answered CodeUnsupported.
func (r *Router) applyStreamControl(f Frame, op string) {
	st, ok := r.stream(f.StreamID)
	if !ok {
		r.answerError(f, CodeInvalidPayload,
			fmt.Sprintf("stream %q is not open on this host", f.StreamID))
		return
	}

	switch op {
	case OpPtyInput:
		r.applyPtyInput(st, f)
	case OpPtyResize:
		r.applyPtyResize(st, f)
	case OpPtyPause:
		r.applyPtyPause(st, f)
	case OpPtyResume:
		r.applyPtyResume(st, f)
	case OpPtyClose:
		r.applyPtyClose(st, f)
	case OpStreamKeepalive:
		r.applyStreamKeepalive(st)
	default:
		r.logger().Warn("refusing an unknown stream-control operation",
			slog.String("type", f.Type),
			slog.String("id", f.ID),
			slog.String("op", op),
			slog.String("stream_id", f.StreamID),
		)
		r.answerError(f, CodeUnsupported, fmt.Sprintf("operation %q is not supported", op))
	}
}

// ---------------------------------------------------------------------------
// Unknown frame types and the op-as-type spelling
// ---------------------------------------------------------------------------

// onUnknown handles a frame whose type this build does not know: neither an
// agent frame type nor a control-plane frame type (frames.go's IsInbound and
// IsOutbound both reject it). frames.go's Decode let it through on purpose, so
// that a newer control plane does not fail at the socket (plan 0.1.3's forward
// compatibility), which makes answering it here the price of that tolerance.
//
// Two shapes reach this function. A frame type that names one of the closed op
// set is the second spelling of an operation: the folder brief lists ops as
// frame types, while the control plane's builders carry the op in the payload of
// a request or a stream.open (backend/app/agent_hub/protocol.py). Both are
// honoured, so an operation reaches the one handler that owns it whichever way
// it was spelled. Any other type is answered `unsupported` and logged at Warn
// with its type and id: an unrecognised frame is never dropped silently.
func (r *Router) onUnknown(ctx context.Context, f Frame) {
	if r.dispatchByOpName(ctx, f, f.Type) {
		return
	}
	r.logger().Warn("refusing a frame of an unknown type",
		slog.String("type", f.Type),
		slog.String("id", f.ID),
		slog.String("stream_id", f.StreamID),
	)
	// The answer is a response frame even when the frame carries a stream id:
	// an unknown type may belong to a live stream this build does not know how
	// to extend, and answering with stream.error would end that stream over a
	// frame that only needed refusing.
	r.sendResponseError(f, CodeUnsupported, fmt.Sprintf("frame type %q is not supported", f.Type))
}

// dispatchByOpName routes a frame whose type is itself an operation name to the
// handler that operation belongs to, reporting whether the type named one.
func (r *Router) dispatchByOpName(ctx context.Context, f Frame, op string) bool {
	switch {
	case isStreamControlOp(op):
		r.applyStreamControl(f, op)
	case isStreamOp(op):
		r.startStream(ctx, f, op)
	case isRequestOp(op):
		go r.requestOp(ctx, f, op)
	default:
		return false
	}
	return true
}

// isStreamOp reports whether op opens a stream: the six operations the control
// plane opens with a stream.open frame.
func isStreamOp(op string) bool {
	switch op {
	case OpDockerLogs, OpDockerPull, OpPtyOpen, OpDeployRun, OpDeployRollback, OpLogsRead:
		return true
	default:
		return false
	}
}

// isStreamControlOp reports whether op acts on a stream an earlier stream.open
// opened: a terminal's keystrokes, geometry, flow control and close, and the
// per-stream keepalive.
func isStreamControlOp(op string) bool {
	switch op {
	case OpPtyInput, OpPtyResize, OpPtyPause, OpPtyResume, OpPtyClose, OpStreamKeepalive:
		return true
	default:
		return false
	}
}

// isRequestOp reports whether op answers with one response frame.
func isRequestOp(op string) bool {
	switch op {
	case OpDockerList, OpDockerInspect, OpDockerStart, OpDockerStop, OpDockerRestart, OpProbeRun:
		return true
	default:
		return false
	}
}

// ---------------------------------------------------------------------------
// Stream registry
// ---------------------------------------------------------------------------

// newStream registers a stream under its id with a context derived from the
// connection's. A stream id is single-use: a second stream.open naming an id
// already held is refused, because the control plane never reuses one and a
// duplicate would interleave two frames sequences under one number line.
func (r *Router) newStream(parent context.Context, id string) (*streamState, error) {
	if parent == nil {
		parent = context.Background()
	}
	r.streamsMu.Lock()
	defer r.streamsMu.Unlock()
	if r.closed {
		return nil, errors.New("the agent is shutting down")
	}
	if _, exists := r.streams[id]; exists {
		return nil, fmt.Errorf("stream %q is already open", id)
	}
	if limit := r.maxStreams(); len(r.streams) >= limit {
		return nil, fmt.Errorf("the host already holds %d open streams", len(r.streams))
	}
	ctx, cancel := context.WithCancel(parent)
	st := &streamState{
		id:       id,
		ctx:      ctx,
		cancel:   cancel,
		client:   r.client,
		router:   r,
		logger:   r.logger(),
		lastPeer: r.now(),
	}
	r.streams[id] = st
	return st, nil
}

// client is the connection the router's streams send on. It is set by Bind,
// which the caller calls once with the client it also calls Attach on: a
// stream's terminal frame is built from the connection's frame helpers but is
// written through this pointer.
func (r *Router) Bind(c *Client) {
	r.mu.Lock()
	r.client = c
	r.mu.Unlock()
}

// maxStreams reads the resolved stream ceiling.
func (r *Router) maxStreams() int {
	if r.opts.MaxStreams > 0 {
		return r.opts.MaxStreams
	}
	return defaultMaxStreams
}

// stream looks up an open stream.
func (r *Router) stream(id string) (*streamState, bool) {
	r.streamsMu.Lock()
	defer r.streamsMu.Unlock()
	st, ok := r.streams[id]
	return st, ok
}

// streamDone removes a stream from the table once its terminal frame has been
// sent.
func (r *Router) streamDone(id string) {
	r.streamsMu.Lock()
	delete(r.streams, id)
	r.streamsMu.Unlock()
}

// streamState is one open stream: its id, its context, the connection it writes
// on, the sequence number of its last data frame and the last time the control
// plane said anything about it.
type streamState struct {
	id     string
	ctx    context.Context
	cancel context.CancelFunc
	client *Client
	router *Router
	logger *slog.Logger

	mu      sync.Mutex
	seq     uint64
	ended   bool
	session *Session
	// lastPeer is when the control plane last sent a frame for this stream:
	// a stream.keepalive, or a control op it accepted. The orphan reaper
	// measures the reap window from it.
	lastPeer time.Time
}

// touchPeer records a frame from the control plane for this stream, pushing the
// stream's orphan deadline out by StreamReapAfter.
func (s *streamState) touchPeer(now time.Time) {
	s.mu.Lock()
	s.lastPeer = now
	s.mu.Unlock()
}

// peerExpired reports whether the stream has gone a whole reap window without a
// frame from the control plane.
func (s *streamState) peerExpired(now time.Time, after time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !now.Before(s.lastPeer.Add(after))
}

// markEnded marks the stream ended without sending anything — used when the
// connection is gone and there is nothing to send on.
func (s *streamState) markEnded() {
	s.mu.Lock()
	s.ended = true
	s.session = nil
	s.mu.Unlock()
}

// attachSession binds a terminal session to the stream so the stream's control
// frames reach it.
func (s *streamState) attachSession(session *Session) {
	s.mu.Lock()
	s.session = session
	s.mu.Unlock()
}

// pty returns the stream's terminal session, if it owns one.
func (s *streamState) pty() (*Session, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.session, s.session != nil && !s.ended
}

// data sends the next stream.data frame, numbering it under the stream's lock.
// A stream that has already ended accepts no further frames: the return is nil
// for that case, because a producer whose stream was closed by the operator has
// done nothing wrong and must simply stop.
func (s *streamState) data(payload any) error {
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return nil
	}
	s.seq++
	seq := s.seq
	s.mu.Unlock()

	frame, err := StreamDataFrame(s.id, seq, payload)
	if err != nil {
		return err
	}
	if s.client == nil {
		return ErrNotConnected
	}
	return s.client.Send(frame)
}

// end sends the stream's terminal frame with payload and removes the stream. It
// is idempotent: only the first caller sends anything.
func (s *streamState) end(payload any) {
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return
	}
	s.ended = true
	s.session = nil
	s.mu.Unlock()

	s.cancel()
	s.router.streamDone(s.id)
	if s.client == nil {
		return
	}
	frame, err := streamEndFrame(s.id, payload)
	if err != nil {
		s.logger.Warn("could not encode a stream.end payload",
			slog.String("stream_id", s.id), slog.String("error", errString(err)))
		return
	}
	_ = s.client.Send(frame)
}

// fail sends the stream's terminal frame as stream.error carrying a stable code
// and removes the stream. It is idempotent in the same way end is.
func (s *streamState) fail(code, message string) {
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return
	}
	s.ended = true
	s.session = nil
	s.mu.Unlock()

	s.cancel()
	s.router.streamDone(s.id)
	s.router.logger().Warn("stream failed",
		slog.String("stream_id", s.id),
		slog.String("code", code),
		slog.String("message", message),
	)
	if s.client == nil {
		return
	}
	_ = s.client.Send(Frame{
		ID:       NewID(),
		Type:     TypeStreamError,
		StreamID: s.id,
		Error:    &FrameError{Code: code, Message: message},
	})
}

// streamEndFrame builds a stream.end frame carrying payload, or a payload-less
// one when payload is nil.
func streamEndFrame(streamID string, payload any) (Frame, error) {
	f := Frame{ID: NewID(), Type: TypeStreamEnd, StreamID: streamID}
	if payload == nil {
		return f, nil
	}
	raw, err := marshalFramePayload(payload)
	if err != nil {
		return Frame{}, err
	}
	f.Payload = raw
	return f, nil
}

// sendStreamError sends a stream.error for a stream the router refused before it
// had a streamState — the payload was undecodable or the table was full.
func (r *Router) sendStreamError(streamID, code, message string) {
	if streamID == "" {
		return
	}
	client := r.currentClient()
	if client == nil {
		return
	}
	_ = client.Send(Frame{
		ID:       NewID(),
		Type:     TypeStreamError,
		StreamID: streamID,
		Error:    &FrameError{Code: code, Message: message},
	})
}

// currentClient reads the bound client.
func (r *Router) currentClient() *Client {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.client
}

// answer sends a successful response to a one-shot request.
func (r *Router) answer(f Frame, payload any) {
	client := r.currentClient()
	if client == nil {
		return
	}
	frame, err := ResponseFrame(f, payload)
	if err != nil {
		r.logger().Warn("could not encode a response payload",
			slog.String("op", opName(f)), slog.String("error", errString(err)))
		r.sendResponseError(f, CodeInternal, "the answer could not be encoded")
		return
	}
	if err := client.Send(frame); err != nil {
		r.logger().Warn("could not send a response",
			slog.String("op", opName(f)), slog.String("error", errString(err)))
	}
}

// answerError sends a request's failure: a response frame carrying a stable
// code. It never carries a payload's content, only the code and a short
// explanation the agent wrote itself.
func (r *Router) answerError(f Frame, code, message string) {
	r.sendResponseError(f, code, message)
}

// sendResponseError writes a response-typed error frame echoing f's id and
// stream id. It is the one place an error answer to a request is built, so a
// control frame — whose stream id must not be ended by a stream.error — is
// answered the same way as a one-shot request.
func (r *Router) sendResponseError(f Frame, code, message string) {
	client := r.currentClient()
	if client == nil {
		return
	}
	frame := ErrorFrame(f, code, message)
	if f.StreamID != "" {
		// ErrorFrame answers a stream-bound frame with stream.error. A
		// stream-control frame is not the stream's outcome, so the error is
		// answered as a response and the stream lives on.
		frame.Type = TypeResponse
	}
	_ = client.Send(frame)
}

// opName reads the op out of a frame for logging, tolerating an undecodable
// payload.
func opName(f Frame) string {
	op, err := opOf(f)
	if err != nil {
		return ""
	}
	return op
}

// ---------------------------------------------------------------------------
// docker.* operations
// ---------------------------------------------------------------------------

// dockerOp returns the Docker operator or an unavailable error.
func (r *Router) dockerOp() (*DockerOperator, error) {
	if r.opts.Docker == nil || !r.opts.Docker.Available() {
		return nil, &DockerError{
			Code:    CodeRuntimeUnavailable,
			Message: "this host has no reachable Docker socket",
		}
	}
	return r.opts.Docker, nil
}

// wireContainer is one container as a docker.* answer carries it: the report's
// own container shape (app.schemas.agent.ContainerInfo), which is what the
// control plane validates a listing, an action and a report against alike.
func wireContainer(c docker.Container) collector.Container {
	ports := make([]collector.ContainerPort, 0, len(c.Ports))
	for _, port := range c.Ports {
		ports = append(ports, collector.ContainerPort{
			PrivatePort: port.Private,
			PublicPort:  port.Public,
			Protocol:    port.Type,
			IP:          port.IP,
		})
	}
	labels := maps.Clone(c.Labels)
	if labels == nil {
		labels = map[string]string{}
	}
	return collector.Container{
		ID:             c.ID,
		Name:           c.Name,
		Image:          c.Image,
		ImageDigest:    c.ImageDigest,
		State:          c.State,
		Status:         c.Status,
		Ports:          ports,
		Labels:         labels,
		ComposeProject: c.ComposeProject,
	}
}

// wireContainerDetail is the inspect answer: the container's listing shape plus
// the detail fields an inspection adds.
type wireContainerDetail struct {
	collector.Container
	PID          int       `json:"pid"`
	ExitCode     int       `json:"exit_code"`
	RestartCount int       `json:"restart_count"`
	Health       string    `json:"health"`
	StartedAt    time.Time `json:"started_at"`
	FinishedAt   time.Time `json:"finished_at"`
}

// handleDockerList answers docker.list: the host's containers, filtered by the
// configured label filter inside the operator.
func (r *Router) handleDockerList(ctx context.Context, f Frame) {
	var req struct {
		All bool `json:"all"`
	}
	if err := DecodePayload(f, &req); err != nil {
		r.answerError(f, CodeInvalidPayload, "docker.list payload must be a JSON object")
		return
	}
	op, err := r.dockerOp()
	if err != nil {
		code, message := FrameCode(err)
		r.answerOpError(ctx, f, code, message)
		return
	}
	listed, err := op.List(ctx, req.All)
	if err != nil {
		code, message := FrameCode(err)
		r.answerOpError(ctx, f, code, message)
		return
	}
	containers := make([]collector.Container, 0, len(listed))
	for _, item := range listed {
		containers = append(containers, wireContainer(item))
	}
	r.answer(f, map[string]any{"containers": containers})
}

// handleDockerLifecycle answers docker.start, docker.stop, docker.restart and
// docker.inspect — the four operations that name one container and answer with
// it. The container id travels as a configured-name request field and reaches
// the daemon only through the operator's validated id handling.
func (r *Router) handleDockerLifecycle(ctx context.Context, f Frame, op string) {
	var req struct {
		ContainerID string `json:"container_id"`
	}
	if err := DecodePayload(f, &req); err != nil {
		r.answerError(f, CodeInvalidPayload, "the payload must be a JSON object naming container_id")
		return
	}
	if strings.TrimSpace(req.ContainerID) == "" {
		r.answerError(f, CodeInvalidPayload, "container_id is required")
		return
	}
	dockerOp, err := r.dockerOp()
	if err != nil {
		code, message := FrameCode(err)
		r.answerOpError(ctx, f, code, message)
		return
	}

	switch op {
	case OpDockerInspect:
		detail, err := dockerOp.Inspect(ctx, req.ContainerID)
		if err != nil {
			code, message := FrameCode(err)
			r.answerOpError(ctx, f, code, message)
			return
		}
		r.answer(f, map[string]any{"container": wireContainerDetail{
			Container:    wireContainer(detail.Container),
			PID:          detail.PID,
			ExitCode:     detail.ExitCode,
			RestartCount: detail.RestartCount,
			Health:       detail.Health,
			StartedAt:    detail.StartedAt,
			FinishedAt:   detail.FinishedAt,
		}})
	case OpDockerStart:
		container, err := dockerOp.Start(ctx, req.ContainerID)
		r.answerLifecycle(ctx, f, container, err)
	case OpDockerStop:
		container, err := dockerOp.Stop(ctx, req.ContainerID)
		r.answerLifecycle(ctx, f, container, err)
	case OpDockerRestart:
		container, err := dockerOp.Restart(ctx, req.ContainerID)
		r.answerLifecycle(ctx, f, container, err)
	}
}

// answerLifecycle sends a lifecycle answer: the container as it now stands.
func (r *Router) answerLifecycle(ctx context.Context, f Frame, container docker.Container, err error) {
	if err != nil {
		code, message := FrameCode(err)
		r.answerOpError(ctx, f, code, message)
		return
	}
	r.answer(f, map[string]any{"container": wireContainer(container)})
}

// ---------------------------------------------------------------------------
// probe.run
// ---------------------------------------------------------------------------

// handleProbeRun answers probe.run: the configured service checks, or the ones
// the request names by id.
func (r *Router) handleProbeRun(ctx context.Context, f Frame) {
	var req struct {
		CheckIDs []string `json:"check_ids"`
	}
	if err := DecodePayload(f, &req); err != nil {
		r.answerError(f, CodeInvalidPayload, "probe.run payload must be a JSON object")
		return
	}
	cfg := r.Config()
	wanted := make(map[string]bool, len(req.CheckIDs))
	for _, id := range req.CheckIDs {
		wanted[id] = true
	}
	checks := make([]probe.Check, 0, len(cfg.ServiceChecks))
	for _, configured := range cfg.ServiceChecks {
		if len(wanted) > 0 && !wanted[configured.ID] {
			continue
		}
		checks = append(checks, probeCheck(configured))
	}
	if len(wanted) > 0 && len(checks) == 0 {
		r.answerError(f, CodeInvalidPayload, "no configured service check matches the requested ids")
		return
	}
	results := r.opts.Probe(ctx, checks)
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		// The run outlived the request deadline: probe.Run reports the checks it
		// did not finish as down, but the request itself failed, and the control
		// plane is told so rather than being handed a partial answer as a whole
		// one.
		r.answerOpError(ctx, f, CodeTimeout, "the probe run did not finish before the request deadline")
		return
	}
	if results == nil {
		results = []probe.Result{}
	}
	r.answer(f, map[string]any{"results": results})
}

// probeCheck converts one configured service check into the probe the run
// takes. It mirrors the collector's own conversion so a probe.run answer and a
// report's check results describe one check the same way.
func probeCheck(configured config.ServiceCheck) probe.Check {
	name := configured.Name
	if name == "" {
		name = configured.ID
	}
	return probe.Check{
		ID:     configured.ID,
		Name:   name,
		Kind:   configured.Kind,
		Target: configured.Target,
		Port:   configured.Port,
		Path:   configured.Path,
	}
}

// ---------------------------------------------------------------------------
// docker.logs
// ---------------------------------------------------------------------------

// runDockerLogs streams one container's log lines as stream.data frames
// carrying {"line": "..."}, and ends the stream when the daemon closes it or
// the container stops.
func (r *Router) runDockerLogs(st *streamState, f Frame) {
	var req struct {
		ContainerID string `json:"container_id"`
		Tail        int    `json:"tail"`
		Follow      bool   `json:"follow"`
	}
	if err := DecodePayload(f, &req); err != nil || strings.TrimSpace(req.ContainerID) == "" {
		st.fail(CodeInvalidPayload, "docker.logs needs container_id, tail and follow")
		return
	}
	op, err := r.dockerOp()
	if err != nil {
		code, message := FrameCode(err)
		st.fail(code, message)
		return
	}
	opts := docker.LogOptions{Follow: req.Follow}
	if req.Tail > 0 {
		opts.Tail = strconv.Itoa(req.Tail)
	}
	err = op.Logs(st.ctx, req.ContainerID, opts, func(line docker.LogLine) error {
		return st.data(map[string]string{"line": line.Text})
	})
	if err != nil {
		if st.ctx.Err() != nil {
			return
		}
		code, message := FrameCode(err)
		st.fail(code, message)
		return
	}
	st.end(map[string]string{"reason": "container_stopped"})
}

// ---------------------------------------------------------------------------
// docker.pull
// ---------------------------------------------------------------------------

// runDockerPull relays the daemon's pull progress and ends the stream with the
// digest the daemon resolved the reference to.
func (r *Router) runDockerPull(st *streamState, f Frame) {
	var req struct {
		Reference string `json:"reference"`
	}
	if err := DecodePayload(f, &req); err != nil || strings.TrimSpace(req.Reference) == "" {
		st.fail(CodeInvalidPayload, "docker.pull needs a reference")
		return
	}
	op, err := r.dockerOp()
	if err != nil {
		code, message := FrameCode(err)
		st.fail(code, message)
		return
	}
	result, err := op.Pull(st.ctx, req.Reference, func(progress docker.PullProgress) error {
		return st.data(map[string]string{
			"status":   progress.Status,
			"progress": progress.Progress,
			"id":       progress.ID,
		})
	})
	if err != nil {
		if st.ctx.Err() != nil {
			return
		}
		code, message := FrameCode(err)
		st.fail(code, message)
		return
	}
	// The digest is the pull's result and travels as a stream.data frame: the
	// control plane's ImagePullSession reads `digest` off each frame it receives
	// (backend/app/services/actions.py) and treats a stream that ends before one
	// arrives as a pull it cannot say finished.
	if err := st.data(map[string]string{"digest": result.Digest}); err != nil {
		st.fail(CodeInternal, "the pull's digest could not be reported")
		return
	}
	st.end(map[string]string{"digest": result.Digest})
}

// ---------------------------------------------------------------------------
// pty.*
// ---------------------------------------------------------------------------

// runPTY opens a terminal session for the stream, relays its output as
// stream.data frames carrying {"data": "..."} and ends the stream with the
// shell's exit code and the session's reason.
func (r *Router) runPTY(st *streamState, f Frame) {
	var req struct {
		SessionID string `json:"session_id"`
		Cols      uint16 `json:"cols"`
		Rows      uint16 `json:"rows"`
	}
	if err := DecodePayload(f, &req); err != nil {
		st.fail(CodeInvalidPayload, "pty.open payload must be a JSON object")
		return
	}
	if r.opts.PTY == nil {
		st.fail(CodePtyUnavailable, "this host is not configured for terminal sessions")
		return
	}

	session, err := r.opts.PTY.Open(st.ctx, req.Cols, req.Rows)
	if err != nil {
		code, ok := PTYCode(err)
		if !ok {
			code = CodeInternal
		}
		message := "the terminal session could not be started"
		var ptyErr *PTYError
		if errors.As(err, &ptyErr) && ptyErr.Message != "" {
			message = ptyErr.Message
		}
		st.fail(code, message)
		return
	}
	st.attachSession(session)
	r.logger().Info("terminal session opened",
		slog.String("stream_id", st.id),
		slog.String("session_id", req.SessionID),
		slog.Int("cols", int(req.Cols)),
		slog.Int("rows", int(req.Rows)),
	)

	// ReadLoop returns nil for both endings it handles — the shell exiting and
	// the session being closed — so the stream's terminal frame carries the
	// session's own exit code and reason either way.
	loopErr := session.ReadLoop(st.ctx, func(chunk []byte) error {
		return st.data(map[string]string{"data": string(chunk)})
	})
	if loopErr != nil && st.ctx.Err() == nil {
		code, ok := PTYCode(loopErr)
		if !ok {
			code = CodeInternal
		}
		st.fail(code, "the terminal session's output could not be read")
		return
	}
	st.end(map[string]any{
		"exit_code": session.ExitCode(),
		"reason":    session.Reason(),
	})
}

// applyPtyInput queues an operator's keystrokes for the stream's terminal.
//
// The payload's data is the only free-form text the channel carries, and it
// goes to the PTY's stdin and nowhere else: never to a command line, a log line
// or an error message. Queueing is non-blocking — the session's own writer
// goroutine performs the write — so this handler cannot park the reader
// goroutine on a shell that has stopped reading. A full backlog is answered
// CodeBusy, which tells the control plane the program on the host is not
// reading; a session that has already ended answers nothing, because its stream
// is on its way to a terminal frame either way.
func (r *Router) applyPtyInput(st *streamState, f Frame) {
	var req struct {
		Data string `json:"data"`
	}
	if err := DecodePayload(f, &req); err != nil {
		r.answerError(f, CodeInvalidPayload, "pty.input payload must carry a string data")
		return
	}
	session, ok := st.pty()
	if !ok {
		r.answerError(f, CodeInvalidPayload, "this stream holds no terminal session")
		return
	}
	session.Touch()
	r.touchPeer(st)
	switch err := session.Send([]byte(req.Data)); {
	case err == nil:
	case errors.Is(err, ErrInputFull):
		r.logger().Warn("pty input refused: the terminal's input backlog is full",
			slog.String("stream_id", st.id))
		r.answerError(f, CodeBusy,
			"the terminal input buffer is full: the program on the host is not reading")
	case errors.Is(err, ErrSessionClosed):
		r.logger().Debug("pty input dropped: the terminal session has ended",
			slog.String("stream_id", st.id))
	default:
		r.logger().Warn("pty input could not be queued",
			slog.String("stream_id", st.id), slog.String("error", errString(err)))
	}
}

// applyPtyResize sets the stream terminal's window size.
func (r *Router) applyPtyResize(st *streamState, f Frame) {
	var req struct {
		Cols uint16 `json:"cols"`
		Rows uint16 `json:"rows"`
	}
	if err := DecodePayload(f, &req); err != nil {
		r.answerError(f, CodeInvalidPayload, "pty.resize payload must carry cols and rows")
		return
	}
	session, ok := st.pty()
	if !ok {
		r.answerError(f, CodeInvalidPayload, "this stream holds no terminal session")
		return
	}
	session.Touch()
	r.touchPeer(st)
	if err := session.Resize(req.Cols, req.Rows); err != nil {
		code, ok := PTYCode(err)
		if !ok {
			code = CodeInvalidPayload
		}
		r.answerError(f, code, "the terminal size was refused")
	}
}

// applyPtyPause stops the stream's reader draining the PTY, which is the
// backpressure plan 0.4.5 gives the browser: a browser whose buffer crosses its
// high-water mark sends pty.pause, the shell's output then fills the PTY's
// buffer and the program writing to it blocks, exactly as it would behind a
// slow terminal. Nothing is answered on success, like every other control op;
// a stream that holds no terminal session is refused the way a resize is.
func (r *Router) applyPtyPause(st *streamState, f Frame) {
	session, ok := st.pty()
	if !ok {
		r.answerError(f, CodeInvalidPayload, "this stream holds no terminal session")
		return
	}
	session.Touch()
	r.touchPeer(st)
	session.Pause()
}

// applyPtyResume lets the stream's reader drain the PTY again, the other half
// of plan 0.4.5's flow control: the browser sends it once its buffer falls
// below the low-water mark, and stream.data frames flow again. Resuming a
// running session is a no-op in pty.go, so a resume that arrives after a close
// is harmless.
func (r *Router) applyPtyResume(st *streamState, f Frame) {
	session, ok := st.pty()
	if !ok {
		r.answerError(f, CodeInvalidPayload, "this stream holds no terminal session")
		return
	}
	session.Touch()
	r.touchPeer(st)
	session.Resume()
}

// applyStreamKeepalive records the control plane's per-stream heartbeat.
//
// The control plane sends one for every stream it keeps open (plan 0.4.5), so
// it is the liveness signal both orphan reapers measure: the stream's own peer
// deadline here, which reaps a non-terminal stream, and a terminal session's
// peer deadline through Touch, which is why an operator who is reading and
// thinking is not reaped like a dead backend. Nothing is answered on success —
// a heartbeat is sent for streams of every kind and nothing waits on an answer —
// and a stream id that is not open is refused like any other control op.
func (r *Router) applyStreamKeepalive(st *streamState) {
	r.touchPeer(st)
	if session, ok := st.pty(); ok {
		session.Touch()
	}
}

// applyPtyClose ends the stream's terminal because the control plane asked it
// to. The session's reason becomes peer_close, which the dashboard renders as
// closed by the operator rather than as a shell that exited.
func (r *Router) applyPtyClose(st *streamState, f Frame) {
	session, ok := st.pty()
	if !ok {
		return
	}
	r.logger().Info("closing a terminal session on the operator's request",
		slog.String("stream_id", st.id))
	_ = session.Close(ReasonPeerClose)
}

// ---------------------------------------------------------------------------
// logs.read
// ---------------------------------------------------------------------------

// runLogsRead answers a logs.read backfill: one stream.data frame per line,
// each carrying the line's own JSON, then a stream.end naming the count.
func (r *Router) runLogsRead(st *streamState, f Frame) {
	var req BackfillRequest
	if err := DecodePayload(f, &req); err != nil {
		st.fail(CodeInvalidPayload, "logs.read payload must be a JSON object")
		return
	}
	backfill := r.backfillHandler()
	if backfill == nil {
		st.fail(CodeInternal, "no log backfill handler is configured")
		return
	}

	var emitErr error
	count, err := backfill.Read(st.ctx, req, func(_ uint64, line tailer.Line) error {
		if err := st.data(line); err != nil {
			emitErr = err
			return err
		}
		return nil
	})
	if emitErr != nil {
		// The stream itself could not take a frame — the connection is gone or
		// the stream ended — so there is nobody to report a failure to.
		return
	}
	if err != nil {
		if st.ctx.Err() != nil {
			return
		}
		code, ok := LogReadCode(err)
		if !ok {
			code = CodeInternal
		}
		st.fail(code, "the log backfill could not be read")
		return
	}
	st.end(map[string]any{"count": count})
}

// backfillHandler returns the logs.read handler for the current configuration.
func (r *Router) backfillHandler() *LogBackfill {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.backfill
}

// ---------------------------------------------------------------------------
// deploy.run and deploy.rollback
// ---------------------------------------------------------------------------

// runDeploy runs one deployment on a stream: each line of command output
// becomes a stream.data frame carrying {"line": "...", "stream": "stdout"|
// "stderr"}, and the run's outcome is the terminal frame's payload.
func (r *Router) runDeploy(st *streamState, f Frame, rollback bool) {
	var req struct {
		TargetID  int64   `json:"target_id"`
		Revision  *string `json:"revision"`
		RequestID string  `json:"request_id"`
	}
	if err := DecodePayload(f, &req); err != nil {
		st.fail(CodeInvalidPayload, "the deploy payload must be a JSON object")
		return
	}
	if req.TargetID <= 0 {
		st.fail(CodeInvalidPayload, "target_id is required")
		return
	}
	targetID := strconv.FormatInt(req.TargetID, 10)
	if r.opts.Deployer == nil {
		st.fail(CodeDeployFailed, "no deployment target is configured on this host")
		return
	}
	target, ok := r.opts.Deployer.Lookup(targetID)
	if !ok {
		st.fail(CodeDeployFailed,
			fmt.Sprintf("deployment target %s is not configured on this host", targetID))
		return
	}

	emit := func(stream, line string) error {
		return st.data(map[string]string{"line": line, "stream": stream})
	}
	deployReq := DeployRequest{
		TargetID:  targetID,
		RequestID: req.RequestID,
	}
	var (
		result DeployResult
		err    error
	)
	if rollback {
		revision := ""
		if req.Revision != nil {
			revision = *req.Revision
		}
		deployReq.Revision = revision
		result, err = r.opts.Deployer.Rollback(st.ctx, target, revision, deployReq, emit)
	} else {
		if req.Revision != nil {
			deployReq.Revision = *req.Revision
		}
		result, err = r.opts.Deployer.Run(st.ctx, target, deployReq, emit)
	}

	if err != nil {
		if st.ctx.Err() != nil {
			// The stream was closed or the connection went away: the run was
			// cancelled and there is nobody to answer.
			return
		}
		code, ok := DeployCode(err)
		if !ok {
			code = CodeDeployFailed
		}
		st.fail(code, err.Error())
		return
	}
	if st.ctx.Err() != nil {
		return
	}
	// The result travels as the stream's last stream.data frame, not as the
	// stream.end payload: the control plane's deployment consumer reads `status`,
	// `from_sha`, `to_sha` and `error` off the frames it receives and treats a
	// stream that ends without one as a run that never reported how it ended
	// (backend/app/services/deployments.py `_intercept`, whose tests build the
	// terminal result as a stream.data frame). The same payload rides on
	// stream.end so the end of the stream and the result read alike.
	if err := st.data(result); err != nil {
		st.fail(CodeInternal, "the deployment result could not be reported")
		return
	}
	st.end(result)
}

// ---------------------------------------------------------------------------
// config.sync
// ---------------------------------------------------------------------------

// redactedErrorString renders err for a config.sync refusal record: errString's
// newline folding and byte bound, applied after the agent token is scrubbed
// from the whole error text.
//
// The order is the reporter's redactedText order and for the same reason: a
// persistence failure names state_dir, whose path can embed the token, and a
// token sitting across errString's cut would survive as a prefix of itself —
// a cut token is no longer a match for RedactToken, and a prefix of a 32-byte
// token is still a secret (AAP §0.14.1: agent logs are always safe to paste).
func redactedErrorString(token string, err error) string {
	if err == nil {
		return ""
	}
	return errString(errors.New(reporter.RedactToken(token, err.Error())))
}

// onConfigSync applies a pushed configuration: it admits and persists the push
// through Config.ApplySync (which anchors every pushed path to the host's local
// grants and refuses an unknown key), installs it, updates the deployer's
// targets and the backfill handler, and tells the caller so the report loop
// adopts it. The answer is a response frame echoing the push's id, which is
// what the control plane waits on (backend/app/api/routes_hosts.py
// `push_config_sync`).
//
// A push whose decode fails whole — not a JSON object, an unknown field, trailing
// data — or that fails Validate is answered with an invalid_payload error, as
// before, and its record scrubs the agent token through redactedErrorString. A
// push whose individual entries are refused still applies: the valid entries are
// installed and persisted, and the response payload carries the counts plus one
// `rejected` member per refused entry, so the control plane can record and
// surface which stored configuration this host would not take. The rejection
// travels in the existing response frame — the frame vocabulary is closed
// (AAP §0.7.3) — and the journal record keeps the reasons readable.
func (r *Router) onConfigSync(_ context.Context, f Frame) {
	current := r.Config()
	next, rejected, err := current.ApplySync(f.Payload)
	if err != nil {
		r.logger().Warn("config.sync refused", slog.String("error", redactedErrorString(r.opts.Token, err)))
		r.answerError(f, CodeInvalidPayload, err.Error())
		return
	}

	r.mu.Lock()
	r.cfg = next
	if r.opts.BackfillFor != nil {
		r.backfill = r.opts.BackfillFor(next)
	}
	r.mu.Unlock()

	if r.opts.Deployer != nil {
		r.opts.Deployer.SetTargets(next.DeploymentTargets)
	}
	if r.opts.OnConfig != nil {
		r.opts.OnConfig(next)
	}
	r.logger().Info("config.sync applied",
		slog.Int("log_sources", len(next.LogSources)),
		slog.Int("deployment_targets", len(next.DeploymentTargets)),
		slog.Int("service_checks", len(next.ServiceChecks)),
	)
	if len(rejected) > 0 {
		reasons := make([]string, 0, len(rejected))
		for _, entry := range rejected {
			reasons = append(reasons, entry.Reason)
		}
		r.logger().Warn("config.sync refused some entries",
			slog.Int("rejected", len(rejected)),
			slog.String("reasons", strings.Join(reasons, "; ")),
		)
	}
	answer := map[string]any{
		"applied":            true,
		"log_sources":        len(next.LogSources),
		"deployment_targets": len(next.DeploymentTargets),
		"service_checks":     len(next.ServiceChecks),
	}
	if len(rejected) > 0 {
		answer["rejected"] = rejected
	}
	r.answer(f, answer)
}
