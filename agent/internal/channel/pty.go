// PTY sessions: the interactive shell an operator opens on a host from the
// dashboard (plan 0.4.3, feature 2).
//
// The agent is the only component with host privilege, so it owns the PTY: it
// spawns the shell locally, resizes it, and hangs it up. The control plane
// relays frames and holds no credential for the host. Everything in this file
// exists to keep that privileged surface as small as plan 0.4.3 demands:
//
//   - The shell is spawned as `exec.Command(shell, "-l")` and nothing else.
//     There is no "-c", no shell string and no argument assembled from a frame,
//     so a frame carrying "; rm -rf /" types those characters into the PTY's
//     stdin and reaches a prompt that belongs to the operator — exactly what
//     SSH would do with the same keystrokes.
//   - The environment is rebuilt from a fixed allowlist and never inherited
//     wholesale: the agent's own environment carries the host token's path, the
//     backend URL and every FLEETVIEW_* setting, none of which may become
//     readable from an operator's shell.
//   - Nothing written to the PTY is logged, echoed, buffered into a line or
//     attached to an error. Plan 0.4.3 forbids keystroke logging; the audit
//     record of a session is the row the control plane writes for it.
//
// Two independent deadlines bound a session's life. pty.idle_timeout (15
// minutes by default) ends a session with no traffic in either direction, and
// the peer-silence ceiling (30 seconds by default) ends one whose control plane
// stopped sending frames — plan 0.4.5's orphan reaper, so a terminal cannot
// outlive the backend that opened it. The control plane heartbeats every open
// stream with stream.keepalive, which is what tells an operator who is thinking
// apart from a backend that is gone: the heartbeat moves the peer-silence
// deadline and nothing else, so a connected idle session still ends on
// pty.idle_timeout. The reasons are distinct strings because the dashboard
// reports them differently: an idle logout is a courtesy, a silent peer is a
// broken connection.
package channel

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"github.com/creack/pty"

	"github.com/fleetview/fleetview/agent/internal/config"
)

// ---------------------------------------------------------------------------
// Bounds, error codes and end-of-session reasons
// ---------------------------------------------------------------------------

const (
	// DefaultReapAfter is how long a session survives without a frame from the
	// control plane. The control plane heartbeats every stream it keeps open
	// with stream.keepalive (plan 0.4.5), so 30s is several missed heartbeats
	// at the cadence it sends them: past it the peer is gone — a dead backend
	// or a closed laptop — and plan 0.4.5 requires the agent to reap the orphan
	// rather than leave a login shell running with nobody reading it.
	// RouterOptions.StreamReapAfter measures a stream that has no session of
	// its own against the same window.
	DefaultReapAfter = 30 * time.Second

	// maxPTYDimension is the largest column or row count a peer may ask for.
	// The kernel allocates per-line state for the size it is handed and
	// xterm.js on the other side of the socket would try to render it, so 1000
	// is far past any real terminal (a 4K display at 8-pixel cells is under
	// 500x120) while keeping a malformed or hostile frame from requesting an
	// arbitrary allocation.
	maxPTYDimension = 1000

	// ptyTimerTick is how often a session compares its two deadlines against
	// the clock. It polls rather than arming a time.Timer because the clock is
	// injectable (PTYOptions.Now): a timer armed from one reading cannot see a
	// clock its owner advances, which is precisely what a test with a fake
	// clock does. Each tick is two comparisons, it runs once per session, and
	// pty.max_sessions bounds the sessions — so 5 ticks a second per session
	// costs less than the timer it replaces and bounds both deadlines to 200ms.
	ptyTimerTick = 200 * time.Millisecond

	// ptyHangupGrace is how long the child has to exit after SIGHUP before the
	// session sends SIGKILL. A shell at a prompt exits in milliseconds; the
	// grace is for a shell blocked in a syscall or waiting on a slow child,
	// which a bare kill would cut off mid-write.
	ptyHangupGrace = 2 * time.Second

	// ptyKillGrace is how long the session waits after SIGKILL before it stops
	// waiting altogether. A process in an uninterruptible wait cannot die until
	// its syscall returns, and a Close that blocked on it would hold the host's
	// session slot for as long as the mount or device stayed stuck.
	ptyKillGrace = 1 * time.Second

	// ptyReadBuffer is the buffer one ReadLoop allocates. Terminal output
	// arrives in small writes, so 32 KiB drains a screen of scrollback in one
	// or two reads while keeping each session's footprint small: pty.max_sessions
	// bounds the number of sessions, never the size of a read buffer.
	ptyReadBuffer = 32 << 10

	// ptyInputBudget is the most input one session may hold queued for a shell
	// that is not reading. 64 KiB is a generous paste and small enough that
	// pty.max_sessions sessions amount to nothing against the agent's 50 MB
	// ceiling (plan 0.4.2). A chunk larger than the whole budget is still
	// accepted when the queue is empty, so one large paste is never refused for
	// its own size.
	ptyInputBudget = 64 << 10

	// ptyWriteTimeout bounds one write of a queued chunk to the shell's stdin.
	// The descriptor is pollable, so without it a shell that stops reading
	// would park the session's writer goroutine for as long as it liked; with
	// it the deadline expires, the rest of that chunk is dropped and the
	// session stays open for the next keystroke. It sits well above any
	// legitimate write to a shell's stdin and well below the 30s reap ceiling,
	// so a slow shell is never itself the reason a session ends.
	ptyWriteTimeout = 2 * time.Second

	// ptyTermName is the TERM a session's shell is given. The agent has no
	// terminal of its own to inherit a value from, and this name is the one the
	// dashboard's xterm.js renders 256 colours and cursor keys for.
	ptyTermName = "fleetview-256color"

	// defaultPTYPath is the PATH a session's shell falls back to when the
	// inherited environment carries none: the system directories an operator's
	// shell needs, and nothing that points into the agent's own state.
	defaultPTYPath = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
)

// Stable channel error codes for a PTY failure. They sit beside the Code* set
// in frames.go, which names this file as the owner of these two, and a code
// keeps its value across releases because the control plane maps it to a
// stream.error frame the dashboard displays.
const (
	// CodePtyLimit marks a session refused because the host already runs the
	// number pty.max_sessions allows.
	CodePtyLimit = "pty_limit"

	// CodePtyUnavailable marks a shell that could not be started at all —
	// usually a missing or non-executable pty.shell on the host.
	CodePtyUnavailable = "pty_unavailable"
)

// End-of-session reasons. ExitCode and Reason are what the router puts in the
// stream.end frame, so the browser can distinguish a shell that exited from a
// session the agent closed and say which limit closed it.
const (
	// ReasonPeerClose is a close the control plane asked for.
	ReasonPeerClose = "peer_close"

	// ReasonIdleTimeout is pty.idle_timeout: no traffic in either direction.
	ReasonIdleTimeout = "idle_timeout"

	// ReasonPeerSilent is the reap ceiling: no frame from the peer in time.
	ReasonPeerSilent = "peer_silent"

	// ReasonShellExit is the shell ending on its own — the operator typed
	// "exit", the shell crashed, or the tty hung up.
	ReasonShellExit = "shell_exit"

	// ReasonCanceled is the session context ending: the stream or the agent
	// itself went away.
	ReasonCanceled = "canceled"
)

// Sentinel errors for the ways a PTY operation is refused or ends. Each is
// wrapped by a PTYError carrying the channel code the router needs, so a caller
// can assert either the class of failure with errors.Is or the wire code with
// PTYCode.
var (
	// ErrTooManySessions is returned by PTYManager.Open when the host already
	// runs pty.max_sessions sessions.
	ErrTooManySessions = errors.New("pty: session limit reached")

	// ErrInvalidSize is returned when a requested terminal size is zero or
	// beyond maxPTYDimension.
	ErrInvalidSize = errors.New("pty: terminal size out of range")

	// ErrSessionClosed is returned by a session operation that needs a live
	// PTY after the session has been closed.
	ErrSessionClosed = errors.New("pty: session closed")

	// ErrShellNotAbsolute is returned when pty.shell does not name a program by
	// absolute path, so spawning it would mean a PATH lookup.
	ErrShellNotAbsolute = errors.New("pty: shell path is not absolute")

	// ErrInputFull is returned by Session.Send when the session's input backlog
	// is full: the shell has stopped reading and already holds ptyInputBudget
	// bytes of input nobody has consumed. The router answers the frame that hit
	// it with CodeBusy rather than waiting, so a program that is not reading
	// pushes back on the operator instead of parking the host's control
	// channel.
	ErrInputFull = errors.New("pty: input backlog is full")
)

// PTYError is a PTY failure carrying the stable channel error code the router
// answers a failed pty.* frame with. Message is the handler-side explanation
// and stays on the host (see FrameError): only Code travels.
type PTYError struct {
	// Code is one of the stable error codes, never a free-form message.
	Code string
	// Message explains the failure for the agent's own log line.
	Message string
	// Err is the cause, wrapped so errors.Is and errors.As reach it.
	Err error
}

// Error renders the code, the explanation and the cause in one line.
func (e *PTYError) Error() string {
	switch {
	case e.Message == "" && e.Err == nil:
		return "pty error: " + e.Code
	case e.Err == nil:
		return fmt.Sprintf("pty error %s: %s", e.Code, e.Message)
	case e.Message == "":
		return fmt.Sprintf("pty error %s: %v", e.Code, e.Err)
	default:
		return fmt.Sprintf("pty error %s: %s: %v", e.Code, e.Message, e.Err)
	}
}

// Unwrap exposes the cause so errors.Is(err, ErrTooManySessions) holds for a
// refusal and errors.As reaches an underlying *os.PathError.
func (e *PTYError) Unwrap() error { return e.Err }

// PTYCode reports the channel error code a PTY failure carries. The router uses
// it to build the stream.error frame: a failure with no code of its own is
// answered with CodeInternal, which is why the boolean matters.
func PTYCode(err error) (string, bool) {
	var ptyErr *PTYError
	if errors.As(err, &ptyErr) && ptyErr.Code != "" {
		return ptyErr.Code, true
	}
	return "", false
}

// ---------------------------------------------------------------------------
// Manager
// ---------------------------------------------------------------------------

// PTYOptions configures a PTYManager and every session it opens. The zero
// value is usable: defaults fill every unset field, so a caller that passes
// nothing gets the configured shell, the 15-minute idle timeout, the
// two-session cap and the 30-second reap ceiling.
type PTYOptions struct {
	// Limits are the host's pty block: shell path, idle timeout and the
	// concurrent session cap. Callers pass config.PTY.Limits(), which has
	// already defaulted them.
	Limits config.PTYLimits

	// Env is the environment a session's shell may inherit. nil takes the
	// agent's own environment as the source; either way the result is filtered
	// through the allowlist in sanitiseEnv, so passing os.Environ() here does
	// not widen what a shell can see.
	Env []string

	// Log records session open and close. It is never given terminal content:
	// see the no-keystroke-logging rule at the top of this file. nil uses
	// slog.Default().
	Log *slog.Logger

	// Now is the clock both deadlines are measured against, injected so a test
	// can advance time without sleeping. nil uses time.Now.
	Now func() time.Time

	// ReapAfter is the peer-silence ceiling of plan 0.4.5. Zero or negative
	// takes DefaultReapAfter.
	ReapAfter time.Duration
}

// withDefaults fills every unset field. The three limit defaults are config's
// own constants so this file cannot drift from the numbers a validated
// configuration uses.
func (o PTYOptions) withDefaults() PTYOptions {
	if o.Limits.Shell == "" {
		o.Limits.Shell = config.DefaultPTYShell
	}
	if o.Limits.IdleTimeout <= 0 {
		o.Limits.IdleTimeout = config.DefaultPTYIdleTimeout
	}
	if o.Limits.MaxSessions < 1 {
		o.Limits.MaxSessions = config.DefaultPTYMaxSessions
	}
	if o.ReapAfter <= 0 {
		o.ReapAfter = DefaultReapAfter
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	return o
}

// PTYManager owns the host's terminal session budget: it counts the sessions in
// flight and refuses one past pty.max_sessions. It holds nothing else — no PTY,
// no process, no shared state between sessions — because plan 0.4.3 requires a
// session to apply only to itself. The counter is the whole reason a manager
// exists; a session keeps a reference to release its slot when it closes.
type PTYManager struct {
	opts PTYOptions
	env  []string

	mu   sync.Mutex
	open int
}

// NewPTYManager returns a manager with defaults applied. The session
// environment is derived once here, so every session on this host sees the
// same filtered set and no session pays for the filtering.
func NewPTYManager(opts PTYOptions) *PTYManager {
	opts = opts.withDefaults()
	return &PTYManager{
		opts: opts,
		env:  sanitiseEnv(opts.Env, opts.Limits.Shell),
	}
}

// Sessions reports how many terminal sessions are open on this host.
func (m *PTYManager) Sessions() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.open
}

// Open starts a login shell on a fresh PTY and returns the session that owns
// it. The shell is the configured pty.shell and its only argument is "-l": no
// command, no script, nothing from the caller but the initial size.
//
// The returned session's lifetime is bound to ctx: when ctx is done the shell
// is closed with ReasonCanceled, so a stream that ended cannot leave a login
// shell behind. A session that reaches pty.max_sessions returns an error
// wrapping ErrTooManySessions with code CodePtyLimit; a size outside
// 1..maxPTYDimension returns code CodeInvalidPayload; a shell that cannot be
// started returns code CodePtyUnavailable.
func (m *PTYManager) Open(ctx context.Context, cols, rows uint16) (*Session, error) {
	if err := validatePTYSize(cols, rows); err != nil {
		return nil, err
	}
	// The shell is spawned by absolute path and never looked up on PATH: a
	// configuration that names a bare program is refused rather than resolved
	// from a directory the agent happens to have on its own path, which is the
	// rule config.validatePTY already applies to pty.shell.
	if !filepath.IsAbs(m.opts.Limits.Shell) {
		return nil, &PTYError{
			Code:    CodePtyUnavailable,
			Message: fmt.Sprintf("pty.shell %q is not an absolute path", m.opts.Limits.Shell),
			Err:     ErrShellNotAbsolute,
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, &PTYError{
			Code:    CodeCancelled,
			Message: "the terminal session cannot start: the caller's context is already done",
			Err:     err,
		}
	}
	if err := m.reserve(); err != nil {
		return nil, err
	}

	// The argv is the shell and its login flag, and nothing else. Plan 0.4.3:
	// no "-c", no shell string, no argument derived from a frame — which is why
	// text a peer sends as "; rm -rf /" is typed at a prompt rather than run.
	cmd := exec.Command(m.opts.Limits.Shell, "-l")
	cmd.Env = m.env
	// Setsid makes the shell a session and process-group leader, so the group
	// Close signals is the shell's own pid and a hangup reaches the shell plus
	// everything the operator started from it. Setctty attaches the tty as its
	// controlling terminal, which is what makes Ctrl-C deliver SIGINT to the
	// foreground job and what a program reads to find its terminal at all.
	//
	// cmd.Dir is left as the agent's working directory on purpose: a login
	// shell's profile moves to $HOME itself, and pointing Dir at a HOME the
	// service user cannot enter would refuse the session to the one operator
	// who needs it to repair that directory.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Setctty: true, Ctty: 0}

	ptmx, err := pty.StartWithSize(cmd, &pty.Winsize{Rows: rows, Cols: cols})
	if err != nil {
		m.release()
		return nil, &PTYError{
			Code:    CodePtyUnavailable,
			Message: fmt.Sprintf("start %s on a pseudo-terminal", m.opts.Limits.Shell),
			Err:     err,
		}
	}

	now := m.opts.Now()
	sctx, cancel := context.WithCancel(ctx)
	s := &Session{
		pty:          ptmx,
		cmd:          cmd,
		limits:       m.opts.Limits,
		mgr:          m,
		log:          m.opts.Log,
		now:          m.opts.Now,
		reapAfter:    m.opts.ReapAfter,
		ctx:          sctx,
		cancel:       cancel,
		exited:       make(chan struct{}),
		exitCode:     -1,
		openedAt:     now,
		lastActivity: now,
		lastPeer:     now,
	}

	// One waiter, one supervisor and one writer per session, all bounded by
	// pty.max_sessions (plan 0.4.2's one writer per active stream). The waiter
	// is the only caller of cmd.Wait, so the child is reaped exactly once
	// whether it exits on its own or the session closes it; the supervisor is
	// started through StartIdleTimer, the same entry point a caller uses; and
	// the writer is the session's only writer goroutine, so a shell that stops
	// reading can never park the connection's frame reader.
	go s.wait()
	s.StartIdleTimer(sctx)
	s.startWriter()

	s.log.Info("pty session opened",
		slog.String("shell", m.opts.Limits.Shell),
		slog.Int("cols", int(cols)),
		slog.Int("rows", int(rows)),
		slog.Int("pid", cmd.Process.Pid),
		slog.Duration("idle_timeout", s.limits.IdleTimeout),
		slog.Duration("reap_after", s.reapAfter),
	)

	return s, nil
}

// reserve claims a session slot, or refuses with the limit code. Reserving
// before the shell is started is what keeps two concurrent Opens from both
// passing the check and taking the host past pty.max_sessions.
func (m *PTYManager) reserve() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.open >= m.opts.Limits.MaxSessions {
		return &PTYError{
			Code: CodePtyLimit,
			Message: fmt.Sprintf(
				"the host already runs %d terminal sessions, the configured pty.max_sessions limit",
				m.open,
			),
			Err: ErrTooManySessions,
		}
	}
	m.open++
	return nil
}

// release returns a session slot. Close and a failed Open are its only callers,
// each exactly once, so the count cannot drift below zero.
func (m *PTYManager) release() {
	m.mu.Lock()
	if m.open > 0 {
		m.open--
	}
	m.mu.Unlock()
}

// ---------------------------------------------------------------------------
// Session
// ---------------------------------------------------------------------------

// Session is one operator's interactive shell: a PTY master, the login shell
// attached to it, and the counters and deadlines that bound both.
//
// A session owns everything it touches — its descriptor, its process, its
// goroutines, its pause gate — so nothing here is shared with another session.
// Every method is safe for concurrent use, because the router writes keystrokes
// and resizes from the frame reader while ReadLoop drains output on its own
// goroutine and the supervisor watches the clock on a third.
type Session struct {
	pty    *os.File
	cmd    *exec.Cmd
	limits config.PTYLimits

	mgr       *PTYManager
	log       *slog.Logger
	now       func() time.Time
	reapAfter time.Duration

	// ctx ends the moment Close is called or the context Open was given is
	// done, which is what unblocks a paused reader and stops the supervisor.
	ctx    context.Context
	cancel context.CancelFunc

	// exited is closed by the waiter once cmd.Wait has returned, so Close can
	// bound its grace periods and never waits on a child indefinitely.
	exited chan struct{}

	// once guards the teardown: Close, the waiter and the supervisor all reach
	// it, and the first one decides the reason while the rest observe it.
	once     sync.Once
	closeErr error

	// stateMu guards everything below, which the router, the supervisor and the
	// waiter read and write from different goroutines.
	stateMu      sync.Mutex
	reason       string
	exitCode     int
	openedAt     time.Time
	lastActivity time.Time
	lastPeer     time.Time
	bytesIn      int64
	bytesOut     int64

	// pauseMu guards the flow-control gate. resumeCh is nil while the session is
	// running and an open channel while it is paused, which is what lets a
	// reader block on a receive instead of polling.
	pauseMu  sync.Mutex
	paused   bool
	resumeCh chan struct{}

	// inputMu guards the input backlog Send fills and the session's writer
	// goroutine drains. inputChunks holds the queued chunks in arrival order
	// and inputBytes their total size, counted against ptyInputBudget.
	inputMu     sync.Mutex
	inputChunks [][]byte
	inputBytes  int

	// inputWake is signalled on every enqueue. It is buffered, so an enqueue
	// never blocks, and the writer selects on it beside the session's context
	// so a close ends a waiting writer at once.
	inputWake chan struct{}

	// writerOnce starts the session's single writer goroutine: Open starts it
	// beside the waiter and the supervisor, and a test built on a bare session
	// starts it itself through startWriter.
	writerOnce sync.Once

	// timerOnce keeps a second StartIdleTimer call from running a second
	// supervisor against the same session.
	timerOnce sync.Once
}

// Write sends p to the shell's stdin — the operator's keystrokes, a paste, the
// bytes of a control sequence — and returns how many were accepted.
//
// It writes synchronously and is the one write path every caller goes through:
// Send's writer goroutine drains its queue through it, and a caller that wants
// its bytes on the descriptor before it returns calls it directly. A caller
// that must not block — the router's frame reader — uses Send instead.
//
// p is never logged, never echoed into a buffer, never accumulated into a line
// and never attached to an error: plan 0.4.3 forbids keystroke logging, so the
// record of a session is the audit row the control plane writes for it. What
// the shell does with those bytes is the shell's business, exactly as it would
// be over SSH.
func (s *Session) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	n, err := s.pty.Write(p)
	if n > 0 {
		s.noteTraffic(int64(n), 0)
	}
	if err != nil {
		if errors.Is(err, os.ErrClosed) {
			return n, fmt.Errorf("%w: %w", ErrSessionClosed, err)
		}
		return n, fmt.Errorf("write to pty: %w", err)
	}
	return n, nil
}

// Send enqueues p for the shell's stdin and returns without waiting for the
// write to happen. It is the entry point the router's frame reader uses, and it
// never blocks: the shell is written to by the session's own writer goroutine,
// which Open starts, so a program that stops reading parks that goroutine and
// cannot silence the host's control channel (plan 0.4.2's one writer per active
// stream).
//
// p is copied, so the caller's slice is never retained. An empty payload is a
// no-op. A session that has ended refuses input with ErrSessionClosed, the same
// condition Write reports. The backlog is bounded by ptyInputBudget bytes: a
// chunk that would take a non-empty queue past the budget is refused with
// ErrInputFull, which the router answers CodeBusy, while a chunk larger than
// the whole budget is accepted when the queue is empty so one large paste is
// never refused for its own size.
func (s *Session) Send(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	if s.ended() {
		return ErrSessionClosed
	}

	chunk := make([]byte, len(p))
	copy(chunk, p)

	s.inputMu.Lock()
	if s.inputBytes > 0 && s.inputBytes+len(chunk) > ptyInputBudget {
		s.inputMu.Unlock()
		return ErrInputFull
	}
	s.inputChunks = append(s.inputChunks, chunk)
	s.inputBytes += len(chunk)
	s.inputMu.Unlock()

	select {
	case s.inputWake <- struct{}{}:
	default:
	}
	return nil
}

// startWriter starts the session's single writer goroutine. Open calls it once
// per session; the writerOnce makes every later call a no-op, which is what
// lets a test built on a bare session start the writer explicitly.
func (s *Session) startWriter() {
	s.writerOnce.Do(func() {
		s.inputWake = make(chan struct{}, 1)
		go s.writeLoop()
	})
}

// writeLoop drains the input backlog onto the shell's stdin until the session
// ends. It is the only goroutine the session writes to the descriptor from, and
// its own context ends it, so a closed session leaves nothing behind.
func (s *Session) writeLoop() {
	for {
		if s.ctx.Err() != nil {
			return
		}
		chunk, ok := s.dequeueInput()
		if !ok {
			select {
			case <-s.inputWake:
				continue
			case <-s.ctx.Done():
				return
			}
		}
		if !s.writeChunk(chunk) {
			return
		}
	}
}

// dequeueInput takes the oldest queued chunk, returns its bytes to the
// session's budget, and reports whether there was one.
func (s *Session) dequeueInput() ([]byte, bool) {
	s.inputMu.Lock()
	defer s.inputMu.Unlock()
	if len(s.inputChunks) == 0 {
		return nil, false
	}
	chunk := s.inputChunks[0]
	s.inputChunks[0] = nil
	s.inputChunks = s.inputChunks[1:]
	if len(s.inputChunks) == 0 {
		// Release the backing array once the queue empties so an idle session
		// holds no queue storage for its whole life.
		s.inputChunks = nil
	}
	s.inputBytes -= len(chunk)
	return chunk, true
}

// writeChunk writes one queued chunk to the shell's stdin under the write
// deadline and reports whether the writer loop should keep going.
//
// The deadline is what bounds the write the review found unbounded: when it
// expires the rest of that chunk is dropped and the session stays open, because
// the shell is still there and the next keystroke may go through. A descriptor
// that cannot take a deadline answers os.ErrNoDeadline; the write then blocks
// as it always did, and Close still unblocks it by closing the descriptor. The
// warning carries the cause alone — never a byte the operator typed, which plan
// 0.4.3 forbids logging.
func (s *Session) writeChunk(chunk []byte) bool {
	if err := s.pty.SetWriteDeadline(time.Now().Add(ptyWriteTimeout)); err != nil {
		if !errors.Is(err, os.ErrNoDeadline) {
			s.log.Warn("pty input write deadline could not be set",
				slog.String("error", errString(err)))
		}
	} else {
		defer func() { _ = s.pty.SetWriteDeadline(time.Time{}) }()
	}

	_, err := s.Write(chunk)
	switch {
	case err == nil:
		return true
	case errors.Is(err, os.ErrDeadlineExceeded):
		// The shell did not read its input before the deadline. The chunk is
		// abandoned rather than retried: retrying would re-send bytes the
		// shell may already have half of, and the operator's next keystroke is
		// the better signal that the shell is reading again.
		s.log.Warn("pty input dropped: the shell did not read it before the write deadline",
			slog.Duration("timeout", ptyWriteTimeout))
		return true
	case errors.Is(err, ErrSessionClosed):
		return false
	default:
		s.log.Warn("pty input could not be written",
			slog.String("error", errString(err)))
		return false
	}
}

// Read drains the shell's output. It returns io.EOF once the last slave of the
// PTY has closed or the session was closed: Linux answers EIO on a master whose
// slave side is gone, which is the normal end of a terminal stream rather than
// a failure.
//
// While the session is paused Read blocks, so a paused consumer stops draining
// the PTY and the program on the other side pushes back exactly as it would
// behind a slow terminal (plan 0.4.5). The block ends on Resume, on Close, or
// when the context Open was given is done.
func (s *Session) Read(p []byte) (int, error) {
	if err := s.waitUnpaused(s.ctx); err != nil {
		return 0, io.EOF
	}
	return s.read(p)
}

// read is the descriptor read both Read and ReadLoop share, with the error
// mapping that makes a closed or hung-up PTY an end of stream.
func (s *Session) read(p []byte) (int, error) {
	n, err := s.pty.Read(p)
	if n > 0 {
		s.noteTraffic(0, int64(n))
	}
	if err != nil {
		switch {
		case errors.Is(err, syscall.EIO), errors.Is(err, io.EOF), errors.Is(err, os.ErrClosed):
			return n, io.EOF
		default:
			return n, fmt.Errorf("read pty: %w", err)
		}
	}
	return n, nil
}

// ReadLoop copies the shell's output into emit until the session ends, and is
// the loop the router wires to the stream: the bytes are read, counted and
// handed on here, so the router never touches the descriptor.
//
// It honours Pause and Resume, reads through a buffer it owns, and passes emit
// a copy of each chunk so a caller that keeps the slice — a queued stream frame,
// say — is not overwritten by the next read.
//
// The return is nil when the stream ended normally, which covers both the shell
// exiting and the session being closed; ctx.Err() when ctx ended first; and
// emit's own error when the peer could not take a chunk. A nil ctx uses the
// session's context. A cancelled ctx is noticed between reads: while the loop
// sits in a blocking read, it is the session's own context — which routine
// closes the PTY on — that ends the loop.
func (s *Session) ReadLoop(ctx context.Context, emit func([]byte) error) error {
	if emit == nil {
		return errors.New("pty read loop: no emit callback was given")
	}
	if ctx == nil {
		ctx = s.ctx
	}

	buf := make([]byte, ptyReadBuffer)
	for {
		// A loop entered after the session ended is an end of stream rather than
		// an error, which is what makes the return above true whichever moment a
		// stream frame reaches the router.
		if s.ctx.Err() != nil {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.waitUnpaused(ctx); err != nil {
			return s.loopEnd(err)
		}

		n, err := s.read(buf)
		if n > 0 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			if emitErr := emit(chunk); emitErr != nil {
				return fmt.Errorf("emit pty output: %w", emitErr)
			}
		}
		if err != nil {
			return s.loopEnd(err)
		}
	}
}

// loopEnd turns the ways a loop iteration stops into the loop's contract: the
// end of the stream is a normal return, and anything else — a cancelled
// context, an emit failure — is reported to ReadLoop's caller as it stands.
func (s *Session) loopEnd(err error) error {
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

// Resize sets the PTY's window size and returns once the kernel has it, which
// is what makes it visible inside the shell: the kernel sends SIGWINCH to the
// foreground process group and a program that asks — stty size, an editor, top
// — reports the new dimensions (plan 0.10.2 row 2).
//
// Both figures are validated: zero or a value past maxPTYDimension is refused
// with code CodeInvalidPayload rather than passed to the ioctl.
func (s *Session) Resize(cols, rows uint16) error {
	if err := validatePTYSize(cols, rows); err != nil {
		return err
	}

	// TIOCSWINSZ is issued on a descriptor taken through SyscallConn rather than
	// through pty.Setsize, which is the obvious call and the wrong one here:
	// Setsize reaches the ioctl through os.File.Fd, and Fd reads the file's
	// descriptor state outside the poller's lock — a data race against the
	// ReadLoop and the Close that run concurrently with a resize — and switches
	// the descriptor into blocking mode, which would make every later read of
	// the session tie up an OS thread. SyscallConn lends the descriptor with its
	// reference held for the duration of the call, so the ioctl is safe beside
	// both, and blocking mode is left alone. The Winsize struct and the ioctl
	// number are the ones creack/pty itself uses.
	raw, err := s.pty.SyscallConn()
	if err != nil {
		return s.resizeFail(err)
	}

	ws := pty.Winsize{Rows: rows, Cols: cols}
	var ioctlErr error
	if ctrlErr := raw.Control(func(fd uintptr) {
		_, _, errno := syscall.Syscall(
			syscall.SYS_IOCTL, fd, uintptr(syscall.TIOCSWINSZ), uintptr(unsafe.Pointer(&ws)),
		)
		if errno != 0 {
			ioctlErr = errno
		}
	}); ctrlErr != nil {
		return s.resizeFail(ctrlErr)
	}
	if ioctlErr != nil {
		return s.resizeFail(ioctlErr)
	}
	return nil
}

// resizeFail classifies a failed resize. A session that has already ended
// answers ErrSessionClosed whatever the descriptor said, because the descriptor
// reports the same condition three different ways: os.File's own methods
// translate the poller's "file is closing" error into os.ErrClosed but a raw
// descriptor taken through SyscallConn does not, and the ioctl itself answers
// EBADF. Only a failure on a session that is still live is a real resize error.
func (s *Session) resizeFail(err error) error {
	if errors.Is(err, os.ErrClosed) || errors.Is(err, syscall.EBADF) || s.ended() {
		return fmt.Errorf("%w: %w", ErrSessionClosed, err)
	}
	return fmt.Errorf("resize pty: %w", err)
}

// ended reports whether the session is closing or has closed: Close cancels the
// session context before it signals the shell, and records the reason first of
// all, so either fact means the descriptor is on its way out.
func (s *Session) ended() bool {
	if s.ctx.Err() != nil {
		return true
	}
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.reason != ""
}

// Pause stops the reader draining the PTY. The shell's output then fills the
// PTY's buffer, the kernel blocks the writer, and the program stalls precisely
// as it would behind a slow terminal — so backpressure reaches the program
// instead of accumulating in the agent's memory (plan 0.4.5). A browser sends
// this when its own buffer crosses the high-water mark. It is idempotent: a
// second call while paused changes nothing.
func (s *Session) Pause() {
	s.pauseMu.Lock()
	defer s.pauseMu.Unlock()
	if s.paused {
		return
	}
	s.paused = true
	s.resumeCh = make(chan struct{})
}

// Resume lets the reader drain the PTY again, releasing every read blocked on
// the pause. Calling it while running is a no-op, which is what makes a resume
// arriving after the browser's own close harmless.
func (s *Session) Resume() {
	s.pauseMu.Lock()
	defer s.pauseMu.Unlock()
	if !s.paused {
		return
	}
	s.paused = false
	close(s.resumeCh)
	s.resumeCh = nil
}

// waitUnpaused blocks while the session is paused. The wait is a channel
// receive rather than a poll, and both the session's context and the caller's
// end it, so a paused session can still be closed and a cancelled stream never
// wedges a reader. It returns io.EOF when the session ended and ctx.Err() when
// the caller's context did.
func (s *Session) waitUnpaused(ctx context.Context) error {
	// The session's own end is checked first so a closed session always reads as
	// an end of stream rather than as whichever of two ready channels a select
	// happened to pick.
	if err := s.ctx.Err(); err != nil {
		return io.EOF
	}

	s.pauseMu.Lock()
	wait := s.resumeCh
	s.pauseMu.Unlock()
	if wait == nil {
		return nil
	}

	select {
	case <-wait:
		return nil
	case <-s.ctx.Done():
		return io.EOF
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close ends the session. It hangs up the shell's process group, kills it if it
// does not go, reaps the child, closes the PTY, releases the host's session
// slot and records reason for Reason and ExitCode to report.
//
// It is idempotent: the first caller's reason is the one the session keeps, and
// every later call returns the first call's error. reason is one of the
// Reason* constants.
func (s *Session) Close(reason string) error {
	s.once.Do(func() {
		s.stateMu.Lock()
		s.reason = reason
		s.stateMu.Unlock()

		// Cancel first: the supervisor stops watching the clock and a paused
		// reader is released before the child is signalled, so nothing that
		// arrives while the shell is dying starts new work on the session.
		s.cancel()

		// Queued input the shell never read is worth nothing once the session
		// is closing, so release it rather than holding the backlog, and let
		// the writer goroutine observe the cancellation it is selecting on.
		s.inputMu.Lock()
		s.inputChunks = nil
		s.inputBytes = 0
		s.inputMu.Unlock()

		s.signalGroup()

		if err := s.pty.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
			s.closeErr = fmt.Errorf("close pty: %w", err)
		}
		s.mgr.release()

		s.stateMu.Lock()
		exitCode := s.exitCode
		bytesIn, bytesOut := s.bytesIn, s.bytesOut
		openedAt := s.openedAt
		s.stateMu.Unlock()

		// The close line records what the session was, never what was typed into
		// it: reason, exit status and byte counters only.
		s.log.Info("pty session closed",
			slog.String("reason", reason),
			slog.Int("exit_code", exitCode),
			slog.Int64("bytes_in", bytesIn),
			slog.Int64("bytes_out", bytesOut),
			slog.Duration("duration", s.now().Sub(openedAt)),
		)
	})
	return s.closeErr
}

// signalGroup hangs up the shell's process group and kills it if it does not
// go, within the two grace periods.
//
// With Setsid in force the shell is a session and process-group leader, so its
// pid is also the group id and -pgid reaches the shell together with everything
// the operator started from it — the same set a hangup on a real login reaches.
// Nothing here can signal the agent's own group: the child's group id is its
// own pid, which Setsid guaranteed before the shell ran.
func (s *Session) signalGroup() {
	select {
	case <-s.exited:
		// cmd.Wait has already reaped the child, so its pid and group are gone;
		// signalling now could only reach a process that reused the number.
		return
	default:
	}

	pgid := s.cmd.Process.Pid
	_ = syscall.Kill(-pgid, syscall.SIGHUP)

	select {
	case <-s.exited:
		return
	case <-time.After(ptyHangupGrace):
	}

	_ = syscall.Kill(-pgid, syscall.SIGKILL)

	select {
	case <-s.exited:
	case <-time.After(ptyKillGrace):
		// A child that has not exited within the kill grace is stuck in an
		// uninterruptible wait. Waiting longer would hold the session slot for
		// as long as the syscall blocks, so Close proceeds and releases it.
	}
}

// wait reaps the child and finishes the session when the shell ends on its own.
// It is the only caller of cmd.Wait, so the exit status is recorded exactly
// once and ProcessState is populated before exited is closed.
func (s *Session) wait() {
	err := s.cmd.Wait()

	code := 0
	if err != nil {
		var exitErr *exec.ExitError
		switch {
		case errors.As(err, &exitErr):
			// ExitCode reports the status, or -1 when a signal terminated the
			// child — which is how both the SIGHUP Close sent and an operator's
			// own kill are recorded.
			code = exitErr.ExitCode()
		default:
			code = -1
		}
	}

	s.stateMu.Lock()
	s.exitCode = code
	s.stateMu.Unlock()
	close(s.exited)

	// The shell ended before anyone closed the session: "exit", a crash, or a
	// Close that has already sent its hangup. Finishing the teardown here
	// releases the slot and closes the descriptor whichever path arrives first;
	// Close's once keeps the reason of a Close that got there before this line.
	_ = s.Close(ReasonShellExit)
}

// StartIdleTimer starts the single goroutine that enforces the session's two
// deadlines. Open has already done so with the session's own context, so a
// caller normally needs nothing here; it is exported and idempotent for a
// caller that wants the supervisor to follow a different context.
//
// The goroutine ends the session with ReasonCanceled when ctx or the session's
// own context is done, and with ReasonIdleTimeout or ReasonPeerSilent when a
// deadline passes first. Every path goes through Close, so it can never do
// anything to a session that Close did not also do. A nil ctx means the
// session's own context.
func (s *Session) StartIdleTimer(ctx context.Context) {
	if ctx == nil {
		ctx = s.ctx
	}
	s.timerOnce.Do(func() { go s.supervise(ctx) })
}

// supervise watches the clock until the session ends.
//
// Both context cases close the session on purpose: the session's own context
// ends when Close cancelled it (a no-op by then) or when the context Open was
// given ended, in which case the shell must not outlive its reader.
func (s *Session) supervise(ctx context.Context) {
	ticker := time.NewTicker(ptyTimerTick)
	defer ticker.Stop()

	for {
		select {
		case <-s.ctx.Done():
			_ = s.Close(ReasonCanceled)
			return
		case <-ctx.Done():
			_ = s.Close(ReasonCanceled)
			return
		case <-ticker.C:
			if reason, expired := s.expired(s.now()); expired {
				_ = s.Close(reason)
				return
			}
		}
	}
}

// expired reports whether either deadline has passed and which limit the
// session reached first. The idle deadline is armed from the last byte of
// session traffic; the peer-silence deadline from the last Touch, which the
// router calls for every frame the control plane sends for this stream. When
// both have passed — which is what a clock advanced past both looks like — the
// earlier deadline is the one the session actually reached, so its reason wins.
func (s *Session) expired(now time.Time) (string, bool) {
	s.stateMu.Lock()
	idleAt := s.lastActivity.Add(s.limits.IdleTimeout)
	peerAt := s.lastPeer.Add(s.reapAfter)
	s.stateMu.Unlock()

	idleOver := s.limits.IdleTimeout > 0 && !now.Before(idleAt)
	peerOver := s.reapAfter > 0 && !now.Before(peerAt)
	switch {
	case idleOver && peerOver:
		if idleAt.Before(peerAt) {
			return ReasonIdleTimeout, true
		}
		return ReasonPeerSilent, true
	case idleOver:
		return ReasonIdleTimeout, true
	case peerOver:
		return ReasonPeerSilent, true
	default:
		return "", false
	}
}

// Touch records a frame from the peer — input, a resize, flow control, the
// per-stream keepalive — and pushes the peer-silence deadline out by ReapAfter.
// It deliberately does not count as session traffic: if it did, a peer that
// kept heartbeating would keep a shell with nothing typed into it alive past
// pty.idle_timeout, and the idle limit could never fire on a connected session.
func (s *Session) Touch() {
	now := s.now()
	s.stateMu.Lock()
	s.lastPeer = now
	s.stateMu.Unlock()
}

// IdleFor reports how long the session has had no traffic: no keystroke in and
// no output out. It never returns a negative duration, so a clock that steps
// backwards reports a session as freshly active rather than as idle.
func (s *Session) IdleFor() time.Duration {
	s.stateMu.Lock()
	last := s.lastActivity
	s.stateMu.Unlock()

	idle := s.now().Sub(last)
	if idle < 0 {
		return 0
	}
	return idle
}

// ExitCode reports the shell's exit status, or -1 while the session is open and
// when a signal terminated the child. It is set by the waiter the moment
// cmd.Wait returns, so a Close waiting on exit sees the final value.
func (s *Session) ExitCode() int {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.exitCode
}

// Reason reports why the session ended, from the Reason* constants, or "" while
// it is still open. ExitCode and Reason are what the router puts into the
// stream.end frame the dashboard shows as the session's epitaph.
func (s *Session) Reason() string {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.reason
}

// noteTraffic records bytes in one direction and moves the idle deadline. Both
// counters are read by the close log line; neither says anything about what was
// typed or printed.
func (s *Session) noteTraffic(in, out int64) {
	now := s.now()
	s.stateMu.Lock()
	s.bytesIn += in
	s.bytesOut += out
	s.lastActivity = now
	s.stateMu.Unlock()
}

// validatePTYSize refuses a terminal size that is zero or past
// maxPTYDimension. A uint16 cannot be negative, so the upper bound is the only
// ceiling to check, and it is checked for both dimensions.
func validatePTYSize(cols, rows uint16) error {
	if cols < 1 || rows < 1 || cols > maxPTYDimension || rows > maxPTYDimension {
		return &PTYError{
			Code: CodeInvalidPayload,
			Message: fmt.Sprintf(
				"terminal size %dx%d is outside 1..%d for both columns and rows",
				cols, rows, maxPTYDimension,
			),
			Err: ErrInvalidSize,
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Session environment
// ---------------------------------------------------------------------------

// ptyEnvKeys is the closed set of variables an operator's shell may inherit.
// The agent's own environment holds the host token's path, the backend URL and
// every FLEETVIEW_* setting; none of that may become readable from a shell just
// because an operator opened one, so this is an allowlist rather than a filter
// over a wholesale copy (plan 0.4.3). Anything not listed here is dropped.
var ptyEnvKeys = [...]string{"PATH", "HOME", "USER", "SHELL", "TERM", "LANG", "TZ"}

// ptyEnvSecretFragments are name fragments a credential is known by. The
// allowlist above already excludes every credential the agent holds; this is a
// second gate, so that adding a key to the allowlist later cannot leak a token
// whose name happens to share its shape.
var ptyEnvSecretFragments = [...]string{"TOKEN", "SECRET", "PASSWORD", "KEY"}

// sanitiseEnv builds the environment a session's shell receives: the allowlist
// names present in env (the agent's own environment when env is nil), plus the
// defaults a login shell needs when the source carries none of them.
//
// TERM and SHELL are never inherited from the agent's own environment: the
// agent has no terminal, so its TERM describes nothing, and its SHELL names the
// account's login shell rather than the one pty.shell configures. Both are set
// below instead. A caller that wants a different terminfo name passes it in
// env, which overrides the default.
func sanitiseEnv(env []string, shell string) []string {
	source := env
	inherited := source == nil
	if inherited {
		source = os.Environ()
	}

	values := make(map[string]string, len(ptyEnvKeys))
	for _, entry := range source {
		key, value, found := strings.Cut(entry, "=")
		if !found || !allowedPTYEnvKey(key) {
			continue
		}
		if inherited && (key == "TERM" || key == "SHELL") {
			continue
		}
		values[key] = value
	}

	if values["TERM"] == "" {
		values["TERM"] = ptyTermName
	}
	if values["SHELL"] == "" {
		values["SHELL"] = shell
	}
	if values["PATH"] == "" {
		values["PATH"] = defaultPTYPath
	}
	if values["HOME"] == "" {
		// The shell runs as the agent's user, so the agent's own home directory
		// is the right fallback; a source that carries HOME already set it.
		if home, err := os.UserHomeDir(); err == nil {
			values["HOME"] = home
		}
	}

	keys := slices.Sorted(maps.Keys(values))
	out := make([]string, 0, len(keys))
	for _, key := range keys {
		out = append(out, key+"="+values[key])
	}
	return out
}

// allowedPTYEnvKey reports whether a variable name may reach an operator's
// shell: it must match an allowlist entry exactly — variable names are
// case-sensitive on Linux, so "path" is a different variable from "PATH" and
// has no business in the environment — and it must carry no credential
// fragment under any capitalisation.
func allowedPTYEnvKey(key string) bool {
	upper := strings.ToUpper(key)
	for _, fragment := range ptyEnvSecretFragments {
		if strings.Contains(upper, fragment) {
			return false
		}
	}
	return slices.Contains(ptyEnvKeys[:], key)
}
