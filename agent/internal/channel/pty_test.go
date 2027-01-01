// Tests for the interactive shell: resize propagation to the kernel PTY, input
// reaching the shell's stdin rather than a command line, the hangup and reap on
// close, both of the session's deadlines, the per-host session cap, the pause
// gate that pushes back on the program writing to the terminal, and the rule
// that nothing an operator types ever reaches a log line (plan 0.4.3, 0.4.5,
// 0.10.2 row 2).
//
// No test here uses t.Parallel: each one owns a real login shell on a PTY of
// this host, and running them together would multiply the shell processes
// without shortening anything.
//
// Every test that opens a session first calls ptyTestRequireHost, so a host
// without a PTY or without the configured shell skips with a stated reason
// instead of failing on the spawn.
package channel

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/creack/pty"

	"github.com/fleetview/fleetview/agent/internal/config"
)

const (
	// ptyTestTimeout bounds every wait for output or for a session to end, so a
	// shell that never answers fails the test instead of hanging the suite.
	ptyTestTimeout = 15 * time.Second

	// ptyTestPoll is how often a bounded wait re-reads what it is waiting for.
	ptyTestPoll = 5 * time.Millisecond

	// ptyTestCleanupReason is the reason the per-test cleanup closes a session
	// with. The session's own test has already finished by then, so the reason
	// only records who closed the shell last.
	ptyTestCleanupReason = "test_cleanup"

	// ptyTestPrompt is the prompt a test gives its shell through a .profile when
	// the test has to wait for the shell itself to be reading. It is a sentinel
	// of its own rather than the "# " or "$ " the login profile derives from the
	// uid, so the wait cannot be satisfied by the prompt of a profile the runner
	// happens to have.
	ptyTestPrompt = "fv-pty-ready> "
)

// ---------------------------------------------------------------------------
// Clock, capture and log sinks the tests share
// ---------------------------------------------------------------------------

// ptyTestEpoch is the instant every injected-clock test starts from. A fixed
// epoch keeps a deadline test's arithmetic readable: 40s of idle is the number
// the assertion names, not a difference of two timestamps.
func ptyTestEpoch() time.Time {
	return time.Date(2026, 5, 4, 10, 0, 0, 0, time.UTC)
}

// ptyTestClock is the clock the deadline tests inject through PTYOptions.Now, so
// both of a session's limits can be crossed without waiting for them. pty.go
// polls its deadlines through Now rather than arming a timer, which is what
// makes advancing this clock visible to a running session.
type ptyTestClock struct {
	mu sync.Mutex
	at time.Time
}

// newPTYTestClock starts a clock at t0.
func newPTYTestClock(t0 time.Time) *ptyTestClock { return &ptyTestClock{at: t0} }

// Now has the shape PTYOptions.Now does.
func (c *ptyTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

// Advance moves the clock. A negative step is deliberate: it is how the tests
// reach pty.go's "a clock that steps backwards" behaviour.
func (c *ptyTestClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.at = c.at.Add(d)
	c.mu.Unlock()
}

// ptyCapture collects what a ReadLoop emits. The loop emits from its own
// goroutine while the test reads from the test goroutine, so every field is
// guarded and the suite stays clean under -race.
type ptyCapture struct {
	mu     sync.Mutex
	buf    bytes.Buffer
	chunks int
}

// emit is the ReadLoop callback.
func (c *ptyCapture) emit(p []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.chunks++
	_, _ = c.buf.Write(p)
	return nil
}

// text is everything emitted so far.
func (c *ptyCapture) text() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}

// chunkCount is how many emits arrived. The pause-gate test counts them to show
// a paused reader drained nothing at all.
func (c *ptyCapture) chunkCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.chunks
}

// ptyLogBuffer is the log sink the no-keystroke-logging test reads back. The
// handler writes from whichever goroutine opened or closed the session, so the
// buffer is guarded.
type ptyLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// Write satisfies io.Writer for a slog handler.
func (b *ptyLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// String is everything logged so far.
func (b *ptyLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// ptyTestLogger returns a debug-level logger over buf, so every line the agent
// can emit — including any debug line that might carry a payload — reaches the
// buffer the assertions read.
func ptyTestLogger(buf *ptyLogBuffer) *slog.Logger {
	return slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// ---------------------------------------------------------------------------
// Session setup and bounded waits
// ---------------------------------------------------------------------------

// ptyTestPTYProbe holds the outcome of the one PTY allocation the package makes
// to decide whether this host can run a session at all. once keeps the probe to
// a single /dev/ptmx open however many tests ask for it.
var ptyTestPTYProbe struct {
	once sync.Once
	err  error
}

// ptyTestRequireHost skips the calling test with a stated reason when this host
// cannot provide what a session needs: a kernel PTY to allocate and the
// configured shell to spawn. The probe is taken once for the package, so the
// tests that open a session skip together on a runner without /dev/ptmx or
// without pty.shell instead of failing on the spawn; a test that needs neither
// does not call this.
func ptyTestRequireHost(t *testing.T) {
	t.Helper()

	ptyTestPTYProbe.once.Do(func() {
		ptmx, tty, err := pty.Open()
		if err != nil {
			ptyTestPTYProbe.err = fmt.Errorf("this host cannot allocate a PTY: %w", err)
			return
		}
		_ = ptmx.Close()
		_ = tty.Close()
	})
	if ptyTestPTYProbe.err != nil {
		t.Skipf("%v", ptyTestPTYProbe.err)
	}

	// Open spawns the shell by absolute path, so the probe stats the file the
	// manager will spawn rather than looking a name up on PATH.
	info, err := os.Stat(config.DefaultPTYShell)
	if err != nil {
		t.Skipf("the configured shell %s is unavailable: %v", config.DefaultPTYShell, err)
	}
	if info.IsDir() {
		t.Skipf("the configured shell %s is a directory, not a program", config.DefaultPTYShell)
	}
	if info.Mode()&0o111 == 0 {
		t.Skipf("the configured shell %s carries no execute bit (mode %s)", config.DefaultPTYShell, info.Mode())
	}
}

// ptyTestOptions is the starting point of every test: the configured default
// shell, the configured limits, a fixed environment, the real clock and the
// default reap ceiling. A test that exercises a limit overrides that field.
func ptyTestOptions(t *testing.T, logs *slog.Logger) PTYOptions {
	t.Helper()
	return PTYOptions{
		Limits: config.PTYLimits{
			Shell:       config.DefaultPTYShell,
			IdleTimeout: config.DefaultPTYIdleTimeout,
			MaxSessions: config.DefaultPTYMaxSessions,
		},
		// A fixed environment with a per-test HOME: the shell then cannot read
		// the runner's own environment or write into a real home directory.
		Env: []string{"PATH=" + defaultPTYPath, "HOME=" + t.TempDir()},
		Log: logs,
		Now: time.Now,
		// The peer-silence ceiling has a test of its own; everywhere else it is
		// kept far away so a slow tick cannot turn an idle test into a reap.
		ReapAfter: time.Hour,
	}
}

// ptyOpen opens a session at cols x rows on a cancellable background context and
// registers the cleanup that closes it, so an assertion failing halfway through
// a test cannot leak a login shell onto the host.
func ptyOpen(t *testing.T, m *PTYManager, cols, rows uint16) *Session {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	s, err := m.Open(ctx, cols, rows)
	if err != nil {
		t.Fatalf("Open(%d, %d): %v", cols, rows, err)
	}
	t.Cleanup(func() { _ = s.Close(ptyTestCleanupReason) })
	return s
}

// ptyStartReadLoop runs a session's read loop on its own goroutine and returns
// the capture it fills and the channel its return value arrives on. The caller
// closes the session and then collects the return with ptyWaitLoopReturn.
func ptyStartReadLoop(s *Session) (*ptyCapture, <-chan error) {
	out := &ptyCapture{}
	done := make(chan error, 1)
	go func() { done <- s.ReadLoop(context.Background(), out.emit) }()
	return out, done
}

// ptyWaitFor polls cond until it holds or timeout passes, and reports which.
func ptyWaitFor(t *testing.T, timeout time.Duration, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(ptyTestPoll)
	}
}

// ptyAwaitOutput waits for want to appear in the session's output and returns
// everything captured by then. A timeout is fatal and prints what the shell did
// say, so a silent shell fails the test rather than hanging it.
func ptyAwaitOutput(t *testing.T, out *ptyCapture, want string, timeout time.Duration) string {
	t.Helper()
	if ptyWaitFor(t, timeout, func() bool { return strings.Contains(out.text(), want) }) {
		return out.text()
	}
	t.Fatalf("pty output never contained %q within %s; captured %q", want, timeout, out.text())
	return ""
}

// ptyAwaitPrompts waits for the shell to have printed its prompt want times and
// returns everything captured by then. A prompt is the only witness that the
// shell is reading again: an interactive shell prints one after installing its
// signal handlers and entering its read loop, and dash prints a fresh one once
// it has handled an interrupt, so a wait for the count answers both questions.
// A timeout is fatal and prints the count it reached and what the shell did say.
func ptyAwaitPrompts(t *testing.T, out *ptyCapture, prompt string, want int, timeout time.Duration) string {
	t.Helper()
	count := func() int { return strings.Count(out.text(), prompt) }
	if ptyWaitFor(t, timeout, func() bool { return count() >= want }) {
		return out.text()
	}
	t.Fatalf("pty output held %d copies of the prompt %q after %s, want %d; captured %q",
		count(), prompt, timeout, want, out.text())
	return ""
}

// ptyAwaitReason waits for the session to record want as its end-of-session
// reason — the epitaph the router puts in the stream.end frame.
func ptyAwaitReason(t *testing.T, s *Session, want string, timeout time.Duration) {
	t.Helper()
	if !ptyWaitFor(t, timeout, func() bool { return s.Reason() == want }) {
		t.Fatalf("session reason = %q after %s, want %q", s.Reason(), timeout, want)
	}
}

// ptyWaitLoopReturn collects the read loop's return value and holds it to its
// contract: a loop that ends with the session returns nil, not an error.
func ptyWaitLoopReturn(t *testing.T, done <-chan error, timeout time.Duration) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ReadLoop returned %v, want nil at the end of the stream", err)
		}
	case <-time.After(timeout):
		t.Fatalf("ReadLoop did not return within %s of the session closing", timeout)
	}
}

// ptyAwaitExit waits for the child's pid to be gone — it no longer takes signal
// 0 — which only holds once cmd.Wait has reaped it.
func ptyAwaitExit(t *testing.T, pid int, timeout time.Duration) {
	t.Helper()
	if !ptyWaitFor(t, timeout, func() bool { return syscall.Kill(pid, 0) != nil }) {
		t.Fatalf("shell pid %d still takes a signal after %s: %v", pid, timeout, syscall.Kill(pid, 0))
	}
}

// ptyAwaitSessions waits for the manager's session count to reach want, which
// is how a test observes a slot being released by a teardown running on another
// goroutine.
func ptyAwaitSessions(t *testing.T, m *PTYManager, want int, timeout time.Duration) {
	t.Helper()
	if !ptyWaitFor(t, timeout, func() bool { return m.Sessions() == want }) {
		t.Fatalf("Sessions() = %d after %s, want %d", m.Sessions(), timeout, want)
	}
}

// ptyLineWith returns what a shell printed from want to the end of its line,
// trimmed of the carriage return a PTY adds. A prompt is written without a line
// break of its own, so slicing from the answer rather than from the start of the
// line is what leaves the figure the shell printed and nothing before it.
func ptyLineWith(text, want string) string {
	for _, line := range strings.Split(text, "\n") {
		if at := strings.Index(line, want); at >= 0 {
			return strings.TrimRight(line[at:], "\r")
		}
	}
	return ""
}

// ptyTestEnvMap turns an environment slice into a map keyed by variable name, so
// an assertion names the variable it is about rather than an index.
func ptyTestEnvMap(env []string) map[string]string {
	values := make(map[string]string, len(env))
	for _, entry := range env {
		key, value, found := strings.Cut(entry, "=")
		if !found {
			continue
		}
		values[key] = value
	}
	return values
}

// ---------------------------------------------------------------------------
// The kernel PTY: size and input
// ---------------------------------------------------------------------------

// TestPTYSessionResizeReachesKernelPTY proves a resize reaches the kernel PTY
// and not only the session's own bookkeeping: the shell's `stty size` answers
// with the size the session was opened at, and with the new one after Resize
// (plan 0.10.2 row 2).
func TestPTYSessionResizeReachesKernelPTY(t *testing.T) {
	ptyTestRequireHost(t)

	m := NewPTYManager(ptyTestOptions(t, nil))
	s := ptyOpen(t, m, 80, 24)
	out, loopDone := ptyStartReadLoop(s)

	if _, err := s.Write([]byte("stty size\n")); err != nil {
		t.Fatalf("write stty size: %v", err)
	}
	before := ptyAwaitOutput(t, out, "24 80", ptyTestTimeout)

	if err := s.Resize(160, 40); err != nil {
		t.Fatalf("Resize(160, 40): %v", err)
	}
	if _, err := s.Write([]byte("stty size\n")); err != nil {
		t.Fatalf("write stty size after the resize: %v", err)
	}
	after := ptyAwaitOutput(t, out, "40 160", ptyTestTimeout)

	// The two figures the test compared, printed for the record: the shell's own
	// answer before the resize and after it.
	t.Logf("stty size before Resize(160, 40) = %q; after = %q",
		ptyLineWith(before, "24 80"), ptyLineWith(after, "40 160"))

	if err := s.Close(ReasonPeerClose); err != nil {
		t.Fatalf("Close: %v", err)
	}
	ptyWaitLoopReturn(t, loopDone, ptyTestTimeout)
}

// TestPTYResizeRefusesOutOfRangeSizes holds the validation Resize and Open
// share: a zero or oversized dimension is refused with the payload code rather
// than handed to the ioctl, and the kernel keeps the size the session opened
// with.
func TestPTYResizeRefusesOutOfRangeSizes(t *testing.T) {
	ptyTestRequireHost(t)

	m := NewPTYManager(ptyTestOptions(t, nil))
	s := ptyOpen(t, m, 80, 24)

	for _, tc := range []struct {
		name string
		cols uint16
		rows uint16
	}{
		{"no columns", 0, 24},
		{"no rows", 80, 0},
		{"columns past the ceiling", maxPTYDimension + 1, 24},
		{"rows past the ceiling", 80, maxPTYDimension + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := s.Resize(tc.cols, tc.rows)
			if !errors.Is(err, ErrInvalidSize) {
				t.Fatalf("Resize(%d, %d) = %v, want ErrInvalidSize", tc.cols, tc.rows, err)
			}
			if code, ok := PTYCode(err); !ok || code != CodeInvalidPayload {
				t.Errorf("PTYCode(Resize(%d, %d)) = %q, %v; want %q, true",
					tc.cols, tc.rows, code, ok, CodeInvalidPayload)
			}
		})
	}

	out, loopDone := ptyStartReadLoop(s)
	if _, err := s.Write([]byte("stty size\n")); err != nil {
		t.Fatalf("write stty size: %v", err)
	}
	ptyAwaitOutput(t, out, "24 80", ptyTestTimeout)

	if err := s.Close(ReasonPeerClose); err != nil {
		t.Fatalf("Close: %v", err)
	}
	ptyWaitLoopReturn(t, loopDone, ptyTestTimeout)
}

// TestPTYInputIsTypedAtThePrompt proves Write puts bytes on the shell's stdin: a
// command typed at the prompt runs and its answer comes back on the read side.
// An empty write is a no-op rather than an error, which is what makes a stray
// empty input frame harmless.
func TestPTYInputIsTypedAtThePrompt(t *testing.T) {
	ptyTestRequireHost(t)

	m := NewPTYManager(ptyTestOptions(t, nil))
	s := ptyOpen(t, m, 80, 24)
	out, loopDone := ptyStartReadLoop(s)

	if n, err := s.Write(nil); n != 0 || err != nil {
		t.Errorf("Write(nil) = %d, %v; want 0, nil", n, err)
	}

	const typed = "echo $((6*7))\n"
	if n, err := s.Write([]byte(typed)); err != nil || n != len(typed) {
		t.Fatalf("Write(%q) = %d, %v; want %d, nil", typed, n, err, len(typed))
	}
	// "42" appears only in the answer: the echoed command line carries 6*7.
	ptyAwaitOutput(t, out, "42", ptyTestTimeout)

	if err := s.Close(ReasonPeerClose); err != nil {
		t.Fatalf("Close: %v", err)
	}
	ptyWaitLoopReturn(t, loopDone, ptyTestTimeout)
}

// TestPTYInputMetacharactersAreTypedNotExecuted holds the promise the shell's
// argv makes (plan 0.4.3): a frame's text reaches the PTY's stdin, so a frame
// carrying shell metacharacters types them at the operator's prompt instead of
// running them. The line is never terminated, so nothing is ever submitted, and
// the canary file the text would destroy is still there afterwards.
func TestPTYInputMetacharactersAreTypedNotExecuted(t *testing.T) {
	ptyTestRequireHost(t)

	canary := filepath.Join(t.TempDir(), "canary.txt")
	const content = "this file must outlive the typed metacharacters"
	if err := os.WriteFile(canary, []byte(content), 0o600); err != nil {
		t.Fatalf("write canary %s: %v", canary, err)
	}

	// The prompt the waits below count is the test's own sentinel, set by a
	// .profile in a per-test HOME: the login profile's "# " or "$ " depends on
	// the uid, and this test waits on the shell's prompt rather than on the echo.
	home := t.TempDir()
	if err := os.WriteFile(filepath.Join(home, ".profile"),
		[]byte("PS1='"+ptyTestPrompt+"'\n"), 0o600); err != nil {
		t.Fatalf("write .profile in %s: %v", home, err)
	}
	opts := ptyTestOptions(t, nil)
	opts.Env = []string{"PATH=" + defaultPTYPath, "HOME=" + home}
	m := NewPTYManager(opts)
	s := ptyOpen(t, m, 80, 24)
	out, loopDone := ptyStartReadLoop(s)

	// Nothing is typed until the shell prints its first prompt: a shell that has
	// not yet installed its SIGINT handler dies on the default disposition when
	// the Ctrl-C below arrives, and it installs the handler on its way to that
	// prompt. Waiting for it is what makes the interrupt land on a shell that
	// can handle it.
	ptyAwaitPrompts(t, out, ptyTestPrompt, 1, ptyTestTimeout)

	const typed = "; rm -rf /"
	if _, err := s.Write([]byte(typed)); err != nil {
		t.Fatalf("Write(%q): %v", typed, err)
	}
	// The line discipline echoes the characters back before the shell has parsed
	// them: they are on the terminal, not in an argv handed to a shell.
	ptyAwaitOutput(t, out, typed, ptyTestTimeout)

	// Ctrl-C discards the line, so the text is never submitted to the shell.
	if _, err := s.Write([]byte{0x03}); err != nil {
		t.Fatalf("write Ctrl-C: %v", err)
	}
	// The shell prints one more prompt when it has handled the interrupt, and
	// until it does a line typed here can be discarded by the SIGINT the kernel
	// delivers when the shell next runs: the line is already in the tty, the
	// shell reads it, then answers the signal by dropping what it read. The
	// second prompt is the witness that the interrupt is behind us, so the
	// follow-up command written after it cannot be swallowed.
	settled := ptyAwaitPrompts(t, out, ptyTestPrompt, 2, ptyTestTimeout)
	// What the shell printed between the typed line and the fresh prompt — its
	// answer to the interrupt — printed for the record.
	if at := strings.Index(settled, typed); at >= 0 {
		t.Logf("shell answered Ctrl-C with %q", settled[at+len(typed):])
	}

	// The shell is still reading its prompt and still answering commands: "23"
	// appears only in the answer, never in the echo of the arithmetic.
	if _, err := s.Write([]byte("echo $((20+3))\n")); err != nil {
		t.Fatalf("write the follow-up command: %v", err)
	}
	ptyAwaitOutput(t, out, "23", ptyTestTimeout)

	body, err := os.ReadFile(canary)
	if err != nil {
		t.Fatalf("canary file %s after typing %q: %v", canary, typed, err)
	}
	if string(body) != content {
		t.Errorf("canary content = %q, want %q", body, content)
	}

	if err := s.Close(ReasonPeerClose); err != nil {
		t.Fatalf("Close: %v", err)
	}
	ptyWaitLoopReturn(t, loopDone, ptyTestTimeout)
}

// ---------------------------------------------------------------------------
// Ending a session: hangup, reap, status and reason
// ---------------------------------------------------------------------------

// TestPTYCloseHangsUpAndReapsTheChild is the session's end: Close hangs up the
// shell's process group, reaps the child so no zombie is left on the host,
// records the reason the caller gave, releases the host's session slot, and is
// idempotent under the second call the control plane's own teardown makes.
func TestPTYCloseHangsUpAndReapsTheChild(t *testing.T) {
	ptyTestRequireHost(t)

	m := NewPTYManager(ptyTestOptions(t, nil))
	s := ptyOpen(t, m, 80, 24)
	pid := s.cmd.Process.Pid

	if got := s.Reason(); got != "" {
		t.Fatalf("Reason() while the session is open = %q, want empty", got)
	}
	if code := s.ExitCode(); code != -1 {
		t.Errorf("ExitCode() while the session is open = %d, want -1", code)
	}
	if got := m.Sessions(); got != 1 {
		t.Fatalf("Sessions() with one open session = %d, want 1", got)
	}

	if err := s.Close(ReasonPeerClose); err != nil {
		t.Fatalf("Close(%q): %v", ReasonPeerClose, err)
	}

	if got := s.Reason(); got != ReasonPeerClose {
		t.Errorf("Reason() = %q, want %q", got, ReasonPeerClose)
	}
	// The waiter is the only caller of cmd.Wait and closes exited once the child
	// is reaped: a Close that returned without it would leave a zombie behind
	// every terminal session the host ever opened.
	select {
	case <-s.exited:
	default:
		t.Error("the session's exited channel is still open after Close returned")
	}
	ptyAwaitExit(t, pid, ptyTestTimeout)
	// A child killed by the hangup reports -1, the value ExitCode also uses for
	// "still open". The reap above, and the shell-exit test below where the
	// status is a real number, are what prove the waiter ran.
	if code := s.ExitCode(); code != -1 && code != 0 {
		t.Errorf("ExitCode() after the hangup = %d, want -1 (signalled) or 0", code)
	}
	ptyAwaitSessions(t, m, 0, ptyTestTimeout)

	// A second Close is a no-op: the first caller's reason and status stand, and
	// nothing panics on the way out.
	firstCode := s.ExitCode()
	if err := s.Close(ReasonIdleTimeout); err != nil {
		t.Errorf("second Close returned %v, want the first call's result (nil)", err)
	}
	if got := s.Reason(); got != ReasonPeerClose {
		t.Errorf("Reason() after a second Close = %q, want %q: the first reason is the session's",
			got, ReasonPeerClose)
	}
	if got := s.ExitCode(); got != firstCode {
		t.Errorf("ExitCode() after a second Close = %d, want %d", got, firstCode)
	}
	if got := m.Sessions(); got != 0 {
		t.Errorf("Sessions() after a second Close = %d, want 0", got)
	}
}

// TestPTYShellExitIsRecordedWithItsStatus covers a shell that ends on its own:
// "exit 3" leaves the session closed with ReasonShellExit, the real exit status
// recorded, the child reaped and the host's slot released — the path an
// operator typing "exit" takes.
func TestPTYShellExitIsRecordedWithItsStatus(t *testing.T) {
	ptyTestRequireHost(t)

	m := NewPTYManager(ptyTestOptions(t, nil))
	s := ptyOpen(t, m, 80, 24)
	pid := s.cmd.Process.Pid

	if _, err := s.Write([]byte("exit 3\n")); err != nil {
		t.Fatalf("write exit: %v", err)
	}
	ptyAwaitReason(t, s, ReasonShellExit, ptyTestTimeout)

	if code := s.ExitCode(); code != 3 {
		t.Errorf("ExitCode() = %d, want 3", code)
	}
	ptyAwaitExit(t, pid, ptyTestTimeout)
	ptyAwaitSessions(t, m, 0, ptyTestTimeout)
}

// TestPTYSessionClosesWhenItsContextIsCancelled: the session's lifetime is
// bound to the context Open was given, so a stream that ended cannot leave a
// login shell behind. StartIdleTimer is idempotent, so the router may call it
// without starting a second supervisor against the same session.
func TestPTYSessionClosesWhenItsContextIsCancelled(t *testing.T) {
	ptyTestRequireHost(t)

	m := NewPTYManager(ptyTestOptions(t, nil))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s, err := m.Open(ctx, 80, 24)
	if err != nil {
		t.Fatalf("Open(80, 24): %v", err)
	}
	t.Cleanup(func() { _ = s.Close(ptyTestCleanupReason) })
	pid := s.cmd.Process.Pid

	// Open has already started the supervisor for this session; a second call
	// must not run one of its own, and a nil context means the session's own.
	s.StartIdleTimer(nil)

	cancel()
	ptyAwaitReason(t, s, ReasonCanceled, ptyTestTimeout)
	ptyAwaitExit(t, pid, ptyTestTimeout)
	ptyAwaitSessions(t, m, 0, ptyTestTimeout)
}

// TestPTYSessionAfterCloseRefusesWork: every operation that needs a live PTY
// reports the closure in its own terms once the session has ended — a refused
// resize and a refused keystroke, an end of stream from a read, and a read loop
// that returns nil instead of reading.
func TestPTYSessionAfterCloseRefusesWork(t *testing.T) {
	ptyTestRequireHost(t)

	m := NewPTYManager(ptyTestOptions(t, nil))
	s := ptyOpen(t, m, 80, 24)

	if err := s.Close(ReasonPeerClose); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if err := s.Resize(100, 50); !errors.Is(err, ErrSessionClosed) {
		t.Errorf("Resize on a closed session = %v, want ErrSessionClosed", err)
	}
	if _, err := s.Write([]byte("x")); !errors.Is(err, ErrSessionClosed) {
		t.Errorf("Write on a closed session = %v, want ErrSessionClosed", err)
	}
	if _, err := s.Read(make([]byte, 16)); !errors.Is(err, io.EOF) {
		t.Errorf("Read on a closed session = %v, want io.EOF", err)
	}
	if err := s.ReadLoop(context.Background(), func([]byte) error {
		t.Error("the read loop emitted output after the session closed")
		return nil
	}); err != nil {
		t.Errorf("ReadLoop on a closed session = %v, want nil", err)
	}
}

// ---------------------------------------------------------------------------
// The two deadlines
// ---------------------------------------------------------------------------

// TestPTYIdleTimeoutEndsASilentSession crosses pty.idle_timeout on an injected
// clock with nothing typed and nothing printed, and asserts the session ends
// with ReasonIdleTimeout: the courtesy logout of plan 0.4.3.
func TestPTYIdleTimeoutEndsASilentSession(t *testing.T) {
	ptyTestRequireHost(t)

	clock := newPTYTestClock(ptyTestEpoch())
	opts := ptyTestOptions(t, nil)
	opts.Now = clock.Now
	opts.Limits.IdleTimeout = 60 * time.Second
	m := NewPTYManager(opts)

	s := ptyOpen(t, m, 80, 24)

	// Inside the timeout, the supervisor's ticks change nothing.
	clock.Advance(30 * time.Second)
	time.Sleep(3 * ptyTimerTick)
	if got := s.Reason(); got != "" {
		t.Fatalf("Reason() = %q at 30s of a 60s idle timeout, want the session still open", got)
	}

	clock.Advance(31 * time.Second)
	ptyAwaitReason(t, s, ReasonIdleTimeout, ptyTestTimeout)

	ptyAwaitSessions(t, m, 0, ptyTestTimeout)
	if got := s.IdleFor(); got != 61*time.Second {
		t.Errorf("IdleFor() = %s, want 61s: no traffic reached the session", got)
	}
}

// TestPTYTouchExtendsThePeerDeadlineNotTheIdleDeadline covers the one frame the
// router sends without a keystroke. A Touch — a ping, a resize — pushes the
// peer-silence deadline out, so the session outlives the ceiling it was opened
// with; and it deliberately leaves the idle deadline alone, because if a ping
// counted as activity a chatty peer would keep an untouched shell alive past
// pty.idle_timeout and the courtesy logout could never fire.
func TestPTYTouchExtendsThePeerDeadlineNotTheIdleDeadline(t *testing.T) {
	ptyTestRequireHost(t)

	clock := newPTYTestClock(ptyTestEpoch())
	opts := ptyTestOptions(t, nil)
	opts.Now = clock.Now
	opts.Limits.IdleTimeout = 60 * time.Second
	opts.ReapAfter = 20 * time.Second
	m := NewPTYManager(opts)

	s := ptyOpen(t, m, 80, 24)

	clock.Advance(15 * time.Second)
	s.Touch()
	// Past the peer deadline the session was opened with and inside the one the
	// Touch moved it to: the session must still be alive.
	clock.Advance(10 * time.Second)
	time.Sleep(3 * ptyTimerTick)
	if got := s.Reason(); got != "" {
		t.Fatalf("Reason() = %q 25s after opening with a Touch at 15s, want the session still open", got)
	}

	// Keep touching while the idle clock runs out: the session still ends on the
	// idle timeout, measured from the last byte of traffic and not from the ping.
	clock.Advance(30 * time.Second)
	s.Touch()
	clock.Advance(6 * time.Second)
	ptyAwaitReason(t, s, ReasonIdleTimeout, ptyTestTimeout)
}

// TestPTYTrafficResetsTheIdleDeadline: a keystroke or a line of output is
// activity, so the idle clock restarts from it. The session outlives the
// deadline it was opened with and ends one full timeout after its last byte.
func TestPTYTrafficResetsTheIdleDeadline(t *testing.T) {
	ptyTestRequireHost(t)

	clock := newPTYTestClock(ptyTestEpoch())
	opts := ptyTestOptions(t, nil)
	opts.Now = clock.Now
	opts.Limits.IdleTimeout = 60 * time.Second
	m := NewPTYManager(opts)

	s := ptyOpen(t, m, 80, 24)

	clock.Advance(40 * time.Second)
	if _, err := s.Write([]byte("\n")); err != nil {
		t.Fatalf("write a keystroke: %v", err)
	}
	clock.Advance(40 * time.Second) // 80s since opening, 40s since the keystroke
	time.Sleep(3 * ptyTimerTick)
	if got := s.Reason(); got != "" {
		t.Fatalf("Reason() = %q 40s after a keystroke, want the session still open", got)
	}
	if got := s.IdleFor(); got != 40*time.Second {
		t.Errorf("IdleFor() = %s, want 40s: the keystroke is the last activity", got)
	}

	clock.Advance(21 * time.Second) // 61s since the keystroke
	ptyAwaitReason(t, s, ReasonIdleTimeout, ptyTestTimeout)
}

// TestPTYExpiredPicksTheDeadlineReachedFirst: when a clock has passed both
// limits — which any long gap does — the session reports the one it reached
// first, so the dashboard can say "idle" or "peer silent" truthfully instead of
// whichever comparison happened to run first.
func TestPTYExpiredPicksTheDeadlineReachedFirst(t *testing.T) {
	ptyTestRequireHost(t)

	for _, tc := range []struct {
		name    string
		idle    time.Duration
		reap    time.Duration
		advance time.Duration
		want    string
	}{
		{"idle deadline first", 10 * time.Second, 30 * time.Second, 40 * time.Second, ReasonIdleTimeout},
		{"peer deadline first", 30 * time.Second, 10 * time.Second, 40 * time.Second, ReasonPeerSilent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newPTYTestClock(ptyTestEpoch())
			opts := ptyTestOptions(t, nil)
			opts.Now = clock.Now
			opts.Limits.IdleTimeout = tc.idle
			opts.ReapAfter = tc.reap
			m := NewPTYManager(opts)

			s := ptyOpen(t, m, 80, 24)
			clock.Advance(tc.advance)
			ptyAwaitReason(t, s, tc.want, ptyTestTimeout)
		})
	}
}

// TestPTYPeerSilenceReapsTheOrphanedSession is plan 0.4.5's orphan reaper on the
// real clock: a session whose control plane stopped sending frames ends with
// ReasonPeerSilent long before pty.idle_timeout, so a backend that died cannot
// leave a login shell on the host with nobody reading it.
func TestPTYPeerSilenceReapsTheOrphanedSession(t *testing.T) {
	ptyTestRequireHost(t)

	opts := ptyTestOptions(t, nil)
	opts.ReapAfter = 100 * time.Millisecond
	opts.Limits.IdleTimeout = time.Hour
	m := NewPTYManager(opts)

	s := ptyOpen(t, m, 80, 24)
	pid := s.cmd.Process.Pid

	// The backend never sends a frame: no Touch, no keystroke, nothing.
	ptyAwaitReason(t, s, ReasonPeerSilent, ptyTestTimeout)
	ptyAwaitExit(t, pid, ptyTestTimeout)
	ptyAwaitSessions(t, m, 0, ptyTestTimeout)
}

// TestPTYIdleForReportsSilenceAndNeverGoesNegative: IdleFor is the number the
// dashboard shows as the session's age of silence, so it grows with the clock
// and reports a freshly active session — never a negative duration — when the
// clock steps backwards.
func TestPTYIdleForReportsSilenceAndNeverGoesNegative(t *testing.T) {
	ptyTestRequireHost(t)

	clock := newPTYTestClock(ptyTestEpoch())
	opts := ptyTestOptions(t, nil)
	opts.Now = clock.Now
	opts.Limits.IdleTimeout = time.Hour
	m := NewPTYManager(opts)

	s := ptyOpen(t, m, 80, 24)

	if got := s.IdleFor(); got != 0 {
		t.Errorf("IdleFor() on a just-opened session = %s, want 0", got)
	}
	clock.Advance(90 * time.Second)
	if got := s.IdleFor(); got != 90*time.Second {
		t.Errorf("IdleFor() 90s after the last traffic = %s, want 90s", got)
	}
	if _, err := s.Write([]byte("\n")); err != nil {
		t.Fatalf("write a keystroke: %v", err)
	}
	if got := s.IdleFor(); got != 0 {
		t.Errorf("IdleFor() after a keystroke = %s, want 0", got)
	}

	clock.Advance(-time.Hour)
	if got := s.IdleFor(); got != 0 {
		t.Errorf("IdleFor() after the clock stepped backwards = %s, want 0", got)
	}
}

// ---------------------------------------------------------------------------
// The host's session budget
// ---------------------------------------------------------------------------

// TestPTYMaxSessionsRefusesTheThird holds pty.max_sessions (2 by default, plan
// 0.4.3): a third session on the same host is refused with ErrTooManySessions
// and the pty_limit code, the refusal takes no slot of its own, and closing one
// session gives the slot back.
func TestPTYMaxSessionsRefusesTheThird(t *testing.T) {
	ptyTestRequireHost(t)

	opts := ptyTestOptions(t, nil)
	opts.Limits.MaxSessions = config.DefaultPTYMaxSessions
	m := NewPTYManager(opts)

	first := ptyOpen(t, m, 80, 24)
	second := ptyOpen(t, m, 80, 24)
	if got := m.Sessions(); got != config.DefaultPTYMaxSessions {
		t.Fatalf("Sessions() with two open sessions = %d, want %d", got, config.DefaultPTYMaxSessions)
	}

	third, err := m.Open(context.Background(), 80, 24)
	if third != nil {
		_ = third.Close(ptyTestCleanupReason)
		t.Error("Open returned a session past pty.max_sessions")
	}
	if !errors.Is(err, ErrTooManySessions) {
		t.Fatalf("Open past the limit = %v, want ErrTooManySessions", err)
	}
	if code, ok := PTYCode(err); !ok || code != CodePtyLimit {
		t.Errorf("PTYCode(Open past the limit) = %q, %v; want %q, true", code, ok, CodePtyLimit)
	}
	if got := m.Sessions(); got != config.DefaultPTYMaxSessions {
		t.Errorf("Sessions() after a refused Open = %d, want %d: the refusal took a slot",
			got, config.DefaultPTYMaxSessions)
	}

	if err := second.Close(ReasonPeerClose); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := m.Sessions(); got != config.DefaultPTYMaxSessions-1 {
		t.Fatalf("Sessions() after closing one session = %d, want %d", got, config.DefaultPTYMaxSessions-1)
	}

	replacement := ptyOpen(t, m, 80, 24)
	if got := m.Sessions(); got != config.DefaultPTYMaxSessions {
		t.Errorf("Sessions() after reopening to the limit = %d, want %d", got, config.DefaultPTYMaxSessions)
	}
	if first.Reason() != "" || replacement.Reason() != "" {
		t.Errorf("the sessions either side of the refusal ended: %q, %q",
			first.Reason(), replacement.Reason())
	}
}

// ---------------------------------------------------------------------------
// No keystroke logging
// ---------------------------------------------------------------------------

// TestPTYDoesNotLogTypedInput is the "no keystroke logging anywhere" assertion of
// plan 0.4.3. A distinctive token is typed into a live session, the shell echoes
// it back — so the bytes really went through the session — and the log, at debug
// level, holds neither the token nor any eight-character fragment of it.
func TestPTYDoesNotLogTypedInput(t *testing.T) {
	ptyTestRequireHost(t)

	const canary = "s3cr3t-input-canary"

	logs := &ptyLogBuffer{}
	m := NewPTYManager(ptyTestOptions(t, ptyTestLogger(logs)))
	s := ptyOpen(t, m, 80, 24)
	out, loopDone := ptyStartReadLoop(s)

	if _, err := s.Write([]byte(canary + "\n")); err != nil {
		t.Fatalf("write the canary: %v", err)
	}
	ptyAwaitOutput(t, out, canary, ptyTestTimeout)

	if err := s.Close(ReasonPeerClose); err != nil {
		t.Fatalf("Close: %v", err)
	}
	ptyWaitLoopReturn(t, loopDone, ptyTestTimeout)
	select {
	case <-s.exited:
	case <-time.After(ptyTestTimeout):
		t.Fatal("the shell was not reaped after Close: the log buffer may still be written")
	}

	captured := logs.String()
	if !strings.Contains(captured, "pty session closed") {
		t.Fatalf("the log holds no session line, so the assertion would pass vacuously: %q", captured)
	}
	if strings.Contains(captured, canary) {
		t.Errorf("the log carries the typed token %q", canary)
	}
	for start := 0; start+8 <= len(canary); start++ {
		for end := start + 8; end <= len(canary); end++ {
			if fragment := canary[start:end]; strings.Contains(captured, fragment) {
				t.Errorf("the log carries %q, a %d-character fragment of the typed token: no part of what an operator types may be logged (plan 0.4.3)",
					fragment, len(fragment))
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Flow control
// ---------------------------------------------------------------------------

// TestPTYPauseHoldsOutputUntilResume is the push-back plan 0.4.5 asks for: while
// the browser has paused the stream the agent drains nothing, the shell's output
// fills the PTY's buffer and the kernel blocks the program writing to it. The
// pause is observed on the read loop's own emits, and resuming drains the lot.
func TestPTYPauseHoldsOutputUntilResume(t *testing.T) {
	ptyTestRequireHost(t)

	m := NewPTYManager(ptyTestOptions(t, nil))
	s := ptyOpen(t, m, 80, 24)

	// Paused before the reader starts, so not even the prompt the shell wrote at
	// startup can be drained.
	s.Pause()

	out, loopDone := ptyStartReadLoop(s)

	// Far more output than a PTY's buffer holds, so the shell's writer blocks and
	// the program on the other side feels the pause exactly as it would behind a
	// slow terminal.
	const marker = "PTY-FLOW-CONTROL-MARKER"
	script := "i=0; while [ $i -lt 4000 ]; do echo \"$i padding padding padding padding\"; i=$((i+1)); done; echo " +
		marker + "\n"
	if _, err := s.Write([]byte(script)); err != nil {
		t.Fatalf("write the bulk-output script: %v", err)
	}

	// Long enough for the loop to have emitted several chunks had the gate not
	// been holding, and short enough to keep the test quick.
	time.Sleep(3 * ptyTimerTick)
	if got := out.chunkCount(); got != 0 {
		t.Fatalf("ReadLoop emitted %d chunks while paused, want none: the pause gate did not hold", got)
	}

	s.Resume()
	ptyAwaitOutput(t, out, marker, ptyTestTimeout)
	if got := out.chunkCount(); got == 0 {
		t.Error("ReadLoop emitted nothing after Resume")
	}

	if err := s.Close(ReasonPeerClose); err != nil {
		t.Fatalf("Close: %v", err)
	}
	ptyWaitLoopReturn(t, loopDone, ptyTestTimeout)
}

// TestPTYPauseAndResumeAreIdempotent: a second Pause changes nothing and a
// Resume while the session is running is a no-op, which is what makes a resume
// arriving after the browser's own close harmless.
func TestPTYPauseAndResumeAreIdempotent(t *testing.T) {
	ptyTestRequireHost(t)

	m := NewPTYManager(ptyTestOptions(t, nil))
	s := ptyOpen(t, m, 80, 24)

	s.Pause()
	s.Pause()
	s.Resume()
	s.Resume()

	out, loopDone := ptyStartReadLoop(s)
	if _, err := s.Write([]byte("echo $((8*8))\n")); err != nil {
		t.Fatalf("write: %v", err)
	}
	// "64" appears only in the answer, never in the echo of the arithmetic.
	ptyAwaitOutput(t, out, "64", ptyTestTimeout)

	if err := s.Close(ReasonPeerClose); err != nil {
		t.Fatalf("Close: %v", err)
	}
	ptyWaitLoopReturn(t, loopDone, ptyTestTimeout)
}

// TestPTYCloseReleasesAPausedReader: a paused session is still closable. Close
// cancels the session's context, which ends the read loop's pause wait, so the
// reader returns instead of hanging on a gate nothing will open.
func TestPTYCloseReleasesAPausedReader(t *testing.T) {
	ptyTestRequireHost(t)

	m := NewPTYManager(ptyTestOptions(t, nil))
	s := ptyOpen(t, m, 80, 24)

	s.Pause()
	out, loopDone := ptyStartReadLoop(s)
	time.Sleep(3 * ptyTimerTick) // let the loop reach the gate
	if got := out.chunkCount(); got != 0 {
		t.Fatalf("ReadLoop emitted %d chunks while paused, want none", got)
	}

	if err := s.Close(ReasonPeerClose); err != nil {
		t.Fatalf("Close: %v", err)
	}
	ptyWaitLoopReturn(t, loopDone, ptyTestTimeout)
}

// TestPTYReadLoopContracts holds the loop's ways of ending: a missing callback is
// refused, a cancelled caller context is reported as its own error, an emit
// failure is reported wrapped so errors.Is reaches the peer's error, and a
// session that has already ended is an end of stream rather than an error.
func TestPTYReadLoopContracts(t *testing.T) {
	ptyTestRequireHost(t)

	m := NewPTYManager(ptyTestOptions(t, nil))

	ended := ptyOpen(t, m, 80, 24)
	if err := ended.Close(ReasonPeerClose); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := ended.ReadLoop(context.Background(), nil); err == nil {
		t.Error("ReadLoop with no emit callback = nil, want an error")
	}
	// A nil context means the session's own, which for an ended session is the
	// end of the stream.
	if err := ended.ReadLoop(nil, func([]byte) error { return nil }); err != nil {
		t.Errorf("ReadLoop with a nil context on an ended session = %v, want nil", err)
	}

	live := ptyOpen(t, m, 80, 24)

	// A caller whose context is already done gets its own error back and the loop
	// reads nothing.
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := live.ReadLoop(cancelled, func([]byte) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Errorf("ReadLoop with a cancelled context = %v, want context.Canceled", err)
	}

	// An emit that fails stops the loop and leaves the peer's error reachable.
	peerErr := errors.New("the peer's queue is full")
	emitDone := make(chan error, 1)
	go func() {
		emitDone <- live.ReadLoop(context.Background(), func([]byte) error { return peerErr })
	}()
	if _, err := live.Write([]byte("echo peer\n")); err != nil {
		t.Fatalf("write: %v", err)
	}
	select {
	case err := <-emitDone:
		if !errors.Is(err, peerErr) {
			t.Errorf("ReadLoop error = %v, want it to wrap %v", err, peerErr)
		}
		if err != nil && !strings.Contains(err.Error(), "emit pty output") {
			t.Errorf("ReadLoop error = %q, want it to name the emit that failed", err)
		}
	case <-time.After(ptyTestTimeout):
		t.Fatal("ReadLoop did not return after its emit callback failed")
	}
}

// ---------------------------------------------------------------------------
// Refusals, codes and the parts of the surface that need no shell
// ---------------------------------------------------------------------------

// TestPTYOpenRefusesBadRequests covers every refusal Open makes before a shell
// runs: a size outside range, a shell named by bare program rather than by
// absolute path, a shell that cannot be started, and a caller whose context is
// already done. Each is a typed failure carrying the stable channel code the
// router answers with, and none of them keeps a session slot.
func TestPTYOpenRefusesBadRequests(t *testing.T) {
	for _, tc := range []struct {
		name     string
		mutate   func(*PTYOptions)
		cols     uint16
		rows     uint16
		ctx      func() context.Context
		wantErr  error
		wantCode string
	}{
		{
			name:     "no columns",
			cols:     0,
			rows:     24,
			wantErr:  ErrInvalidSize,
			wantCode: CodeInvalidPayload,
		},
		{
			name:     "rows past the ceiling",
			cols:     80,
			rows:     maxPTYDimension + 1,
			wantErr:  ErrInvalidSize,
			wantCode: CodeInvalidPayload,
		},
		{
			name:     "shell named without a path",
			mutate:   func(o *PTYOptions) { o.Limits.Shell = "sh" },
			cols:     80,
			rows:     24,
			wantErr:  ErrShellNotAbsolute,
			wantCode: CodePtyUnavailable,
		},
		{
			name:     "shell that is not on the host",
			mutate:   func(o *PTYOptions) { o.Limits.Shell = "/nonexistent/fleetview/shell" },
			cols:     80,
			rows:     24,
			wantCode: CodePtyUnavailable,
		},
		{
			name: "caller already cancelled",
			cols: 80,
			rows: 24,
			ctx: func() context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx
			},
			wantErr:  context.Canceled,
			wantCode: CodeCancelled,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := ptyTestOptions(t, nil)
			if tc.mutate != nil {
				tc.mutate(&opts)
			}
			m := NewPTYManager(opts)

			ctx := context.Background()
			if tc.ctx != nil {
				ctx = tc.ctx()
			}
			s, err := m.Open(ctx, tc.cols, tc.rows)
			if s != nil {
				_ = s.Close(ptyTestCleanupReason)
				t.Error("Open returned a session alongside its error")
			}
			if err == nil {
				t.Fatalf("Open(%d, %d) = nil error, want %s", tc.cols, tc.rows, tc.wantCode)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Errorf("Open error = %v, want it to wrap %v", err, tc.wantErr)
			}
			if code, ok := PTYCode(err); !ok || code != tc.wantCode {
				t.Errorf("PTYCode(Open error) = %q, %v; want %q, true", code, ok, tc.wantCode)
			}
			if got := m.Sessions(); got != 0 {
				t.Errorf("Sessions() = %d after a refused Open, want 0: the slot was not released", got)
			}
		})
	}
}

// TestPTYErrorRendersEachShape pins the message of a PTYError with and without
// its explanation and its cause, and the unwrap that lets a caller assert the
// class of failure with errors.Is while the router reads the code.
func TestPTYErrorRendersEachShape(t *testing.T) {
	cause := errors.New("no such file or directory")

	for _, tc := range []struct {
		name string
		err  *PTYError
		want string
	}{
		{"code only", &PTYError{Code: CodeInternal}, "pty error: internal"},
		{
			"code and explanation",
			&PTYError{Code: CodePtyLimit, Message: "the host is at its session limit"},
			"pty error pty_limit: the host is at its session limit",
		},
		{
			"code and cause",
			&PTYError{Code: CodePtyUnavailable, Err: cause},
			"pty error pty_unavailable: no such file or directory",
		},
		{
			"code, explanation and cause",
			&PTYError{Code: CodePtyUnavailable, Message: "start /bin/sh", Err: cause},
			"pty error pty_unavailable: start /bin/sh: no such file or directory",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.err.Error(); got != tc.want {
				t.Errorf("Error() = %q, want %q", got, tc.want)
			}
		})
	}

	wrapped := &PTYError{Code: CodePtyLimit, Err: ErrTooManySessions}
	if !errors.Is(wrapped, ErrTooManySessions) {
		t.Error("errors.Is(*PTYError, ErrTooManySessions) = false, want true: the cause must be reachable")
	}
}

// TestPTYCodeReportsTheStableCode: a failure with a code of its own travels as
// that code — through a wrap, too — and anything else has none, which is what
// makes the router answer it with CodeInternal rather than an empty code.
func TestPTYCodeReportsTheStableCode(t *testing.T) {
	for _, tc := range []struct {
		name     string
		err      error
		wantCode string
		wantOK   bool
	}{
		{"coded failure", &PTYError{Code: CodePtyLimit}, CodePtyLimit, true},
		{
			"coded failure inside a wrap",
			fmt.Errorf("open terminal: %w", &PTYError{Code: CodePtyUnavailable}),
			CodePtyUnavailable,
			true,
		},
		{"failure with no code", &PTYError{Message: "unclassified"}, "", false},
		{"plain error", errors.New("something else went wrong"), "", false},
		{"no error at all", nil, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, ok := PTYCode(tc.err)
			if code != tc.wantCode || ok != tc.wantOK {
				t.Errorf("PTYCode(%v) = %q, %v; want %q, %v", tc.err, code, ok, tc.wantCode, tc.wantOK)
			}
		})
	}
}

// TestPTYValidateSizeHoldsTheRange: the size check Open and Resize share. One
// column and one row is the smallest terminal there is; past maxPTYDimension is
// refused rather than allocated, because the kernel keeps per-line state for
// the size it is handed and the browser would try to render it.
func TestPTYValidateSizeHoldsTheRange(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cols    uint16
		rows    uint16
		wantErr bool
	}{
		{"the size a session opens at", 80, 24, false},
		{"the smallest terminal", 1, 1, false},
		{"the largest allowed", maxPTYDimension, maxPTYDimension, false},
		{"no columns", 0, 24, true},
		{"no rows", 80, 0, true},
		{"columns past the ceiling", maxPTYDimension + 1, 24, true},
		{"rows past the ceiling", 80, maxPTYDimension + 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validatePTYSize(tc.cols, tc.rows)
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("validatePTYSize(%d, %d) = %v, want nil", tc.cols, tc.rows, err)
				}
				return
			}
			if !errors.Is(err, ErrInvalidSize) {
				t.Fatalf("validatePTYSize(%d, %d) = %v, want ErrInvalidSize", tc.cols, tc.rows, err)
			}
			if code, ok := PTYCode(err); !ok || code != CodeInvalidPayload {
				t.Errorf("PTYCode(...) = %q, %v; want %q, true", code, ok, CodeInvalidPayload)
			}
		})
	}
}

// TestPTYManagerDefaultsFillTheLimitFields: a manager built from a zero-value
// PTYOptions still carries the configured shell, the 15-minute idle timeout, the
// two-session cap and the 30-second reap ceiling, so a caller that passes
// nothing gets the limits plan 0.4.3 names rather than a zero session cap. Its
// session environment was derived once and holds nothing the allowlist excludes.
func TestPTYManagerDefaultsFillTheLimitFields(t *testing.T) {
	m := NewPTYManager(PTYOptions{})

	if got := m.opts.Limits.Shell; got != config.DefaultPTYShell {
		t.Errorf("Limits.Shell = %q, want %q", got, config.DefaultPTYShell)
	}
	if got := m.opts.Limits.IdleTimeout; got != config.DefaultPTYIdleTimeout {
		t.Errorf("Limits.IdleTimeout = %s, want %s", got, config.DefaultPTYIdleTimeout)
	}
	if got := m.opts.Limits.MaxSessions; got != config.DefaultPTYMaxSessions {
		t.Errorf("Limits.MaxSessions = %d, want %d", got, config.DefaultPTYMaxSessions)
	}
	if got := m.opts.ReapAfter; got != DefaultReapAfter {
		t.Errorf("ReapAfter = %s, want %s", got, DefaultReapAfter)
	}
	if m.opts.Now == nil {
		t.Error("Now is nil, want the real clock as the default")
	}
	if m.opts.Log == nil {
		t.Error("Log is nil, want slog.Default() as the default")
	}
	if got := m.Sessions(); got != 0 {
		t.Errorf("Sessions() on a fresh manager = %d, want 0", got)
	}
	if len(m.env) == 0 {
		t.Fatal("the manager's session environment is empty: a shell needs at least PATH and TERM")
	}
	for _, entry := range m.env {
		key, _, _ := strings.Cut(entry, "=")
		if !allowedPTYEnvKey(key) {
			t.Errorf("the manager's session environment carries %q, which the allowlist excludes", entry)
		}
	}
}

// TestPTYSanitiseEnvKeepsOnlyTheAllowlist: the shell inherits a closed set of
// variables. Everything the agent itself holds — its token, its settings, an
// ambient credential, a loader hook, a variable whose name differs only by case
// — is dropped, so opening a terminal cannot widen what an operator can read out
// of the agent's environment (plan 0.4.3).
func TestPTYSanitiseEnvKeepsOnlyTheAllowlist(t *testing.T) {
	got := sanitiseEnv([]string{
		"PATH=/usr/bin:/bin",
		"HOME=/home/operator",
		"USER=operator",
		"TERM=xterm-256color",
		"SHELL=/bin/bash",
		"LANG=C.UTF-8",
		"TZ=UTC",
		"FLEETVIEW_JWT_SECRET=a-value-a-shell-must-never-see",
		"FLEETVIEW_AGENT_TOKEN_PEPPER=another-value-a-shell-must-never-see",
		"AWS_SECRET_ACCESS_KEY=nope",
		"DB_PASSWORD=nope",
		"EDITOR_KEY=nope",
		"LD_PRELOAD=/tmp/not-a-shell-variable.so",
		"path=/lowercase-is-a-different-variable",
		"no-equals-sign",
		"",
	}, "/bin/sh")

	values := ptyTestEnvMap(got)
	for _, keep := range []struct{ key, want string }{
		{"PATH", "/usr/bin:/bin"},
		{"HOME", "/home/operator"},
		{"USER", "operator"},
		{"TERM", "xterm-256color"},
		{"SHELL", "/bin/bash"},
		{"LANG", "C.UTF-8"},
		{"TZ", "UTC"},
	} {
		if values[keep.key] != keep.want {
			t.Errorf("sanitised %s = %q, want %q", keep.key, values[keep.key], keep.want)
		}
	}
	for _, drop := range []string{
		"FLEETVIEW_JWT_SECRET",
		"FLEETVIEW_AGENT_TOKEN_PEPPER",
		"AWS_SECRET_ACCESS_KEY",
		"DB_PASSWORD",
		"EDITOR_KEY",
		"LD_PRELOAD",
		"path",
		"",
	} {
		if value, found := values[drop]; found {
			t.Errorf("sanitised environment carries %q = %q, which the allowlist excludes", drop, value)
		}
	}
	if len(values) != len(ptyEnvKeys) {
		t.Errorf("sanitised %d variables, want the %d the allowlist names: %v", len(values), len(ptyEnvKeys), got)
	}
	if !slices.IsSorted(got) {
		t.Errorf("sanitised environment is not sorted, so two sessions would differ in order: %v", got)
	}
}

// TestPTYSanitiseEnvFillsDefaults: a source carrying none of the allowlisted
// variables still yields what a login shell needs — the TERM the dashboard's
// xterm.js renders, the configured shell, the system PATH, and the agent's own
// home directory as the last resort.
func TestPTYSanitiseEnvFillsDefaults(t *testing.T) {
	values := ptyTestEnvMap(sanitiseEnv([]string{}, "/bin/zsh"))

	if got := values["TERM"]; got != ptyTermName {
		t.Errorf("TERM = %q, want %q", got, ptyTermName)
	}
	if got := values["SHELL"]; got != "/bin/zsh" {
		t.Errorf("SHELL = %q, want the configured shell %q", got, "/bin/zsh")
	}
	if got := values["PATH"]; got != defaultPTYPath {
		t.Errorf("PATH = %q, want %q", got, defaultPTYPath)
	}
	if home, err := os.UserHomeDir(); err == nil && values["HOME"] != home {
		t.Errorf("HOME = %q, want the agent user's home %q", values["HOME"], home)
	}
}

// TestPTYSanitiseEnvDropsTheAgentsOwnTerminalVariables: when the source is the
// agent's own environment, its TERM and SHELL describe the agent — which has no
// terminal at all — so both are replaced, and a setting the agent holds that the
// allowlist excludes stays out of the shell.
func TestPTYSanitiseEnvDropsTheAgentsOwnTerminalVariables(t *testing.T) {
	t.Setenv("TERM", "dumb")
	t.Setenv("SHELL", "/usr/local/bin/agent-login-shell")
	t.Setenv("FLEETVIEW_JWT_SECRET", "a-value-a-shell-must-never-see")

	values := ptyTestEnvMap(sanitiseEnv(nil, config.DefaultPTYShell))

	if got := values["TERM"]; got != ptyTermName {
		t.Errorf("TERM = %q, want %q: the agent's own TERM describes nothing", got, ptyTermName)
	}
	if got := values["SHELL"]; got != config.DefaultPTYShell {
		t.Errorf("SHELL = %q, want the configured shell %q", got, config.DefaultPTYShell)
	}
	if value, found := values["FLEETVIEW_JWT_SECRET"]; found {
		t.Errorf("a secret from the agent's own environment reached the shell: %q", value)
	}
}

// TestPTYAllowedEnvKeyHoldsBothGates: a variable name reaches the shell only if
// it matches an allowlist entry exactly and carries no credential fragment under
// any capitalisation.
func TestPTYAllowedEnvKeyHoldsBothGates(t *testing.T) {
	for _, tc := range []struct {
		key  string
		want bool
	}{
		{"PATH", true},
		{"HOME", true},
		{"USER", true},
		{"SHELL", true},
		{"TERM", true},
		{"LANG", true},
		{"TZ", true},
		{"path", false},
		{"Path", false},
		{"FLEETVIEW_JWT_SECRET", false},
		{"AGENT_TOKEN", false},
		{"DB_PASSWORD", false},
		{"SIGNING_KEY", false},
		{"LD_PRELOAD", false},
		{"", false},
	} {
		if got := allowedPTYEnvKey(tc.key); got != tc.want {
			t.Errorf("allowedPTYEnvKey(%q) = %v, want %v", tc.key, got, tc.want)
		}
	}
}

// ---------------------------------------------------------------------------
// A shell that will not go, a live read, and the caller's own context
// ---------------------------------------------------------------------------

// TestPTYCloseKillsAShellThatIgnoresTheHangup: the hangup grace exists for a
// shell that cannot die yet — one blocked in a syscall or waiting on a slow
// child — and the session escalates to SIGKILL when the grace passes. Either
// way Close returns with the child reaped and the host's session slot released,
// so one stubborn shell cannot hold a host's terminal budget forever.
func TestPTYCloseKillsAShellThatIgnoresTheHangup(t *testing.T) {
	ptyTestRequireHost(t)

	// A configured shell that ignores the hangup is the only way to reach the
	// escalation: pty.go spawns pty.shell and nothing else, so the stub is a
	// shell in the only sense that matters here. It announces itself once the
	// trap is installed, because a hangup sent before that would kill it after
	// all and prove nothing.
	const ready = "stubborn-shell-ready"
	stubborn := filepath.Join(t.TempDir(), "stubborn-shell")
	script := "#!/bin/sh\ntrap '' HUP\necho " + ready + "\nwhile :; do sleep 1; done\n"
	if err := os.WriteFile(stubborn, []byte(script), 0o700); err != nil {
		t.Fatalf("write the stub shell %s: %v", stubborn, err)
	}

	opts := ptyTestOptions(t, nil)
	opts.Limits.Shell = stubborn
	m := NewPTYManager(opts)

	s := ptyOpen(t, m, 80, 24)
	pid := s.cmd.Process.Pid
	out, loopDone := ptyStartReadLoop(s)
	ptyAwaitOutput(t, out, ready, ptyTestTimeout)

	started := time.Now()
	if err := s.Close(ReasonPeerClose); err != nil {
		t.Fatalf("Close(%q): %v", ReasonPeerClose, err)
	}
	if waited := time.Since(started); waited < ptyHangupGrace {
		t.Errorf("Close returned after %s, want at least the %s hangup grace before the kill",
			waited, ptyHangupGrace)
	}

	if got := s.Reason(); got != ReasonPeerClose {
		t.Errorf("Reason() = %q, want %q", got, ReasonPeerClose)
	}
	ptyWaitLoopReturn(t, loopDone, ptyTestTimeout)
	ptyAwaitExit(t, pid, ptyTestTimeout)
	ptyAwaitSessions(t, m, 0, ptyTestTimeout)
}

// TestPTYReadReturnsOutputFromALiveSession covers the read half of the session
// on a running shell: Read hands back the output the shell printed, rather than
// the end of stream a closed session answers with.
func TestPTYReadReturnsOutputFromALiveSession(t *testing.T) {
	ptyTestRequireHost(t)

	m := NewPTYManager(ptyTestOptions(t, nil))
	s := ptyOpen(t, m, 80, 24)

	if _, err := s.Write([]byte("echo $((5+5))\n")); err != nil {
		t.Fatalf("write: %v", err)
	}

	type readResult struct {
		n   int
		err error
	}
	reads := make(chan readResult, 1)
	go func() {
		n, err := s.Read(make([]byte, 4096))
		reads <- readResult{n: n, err: err}
	}()

	select {
	case got := <-reads:
		if got.err != nil {
			t.Fatalf("Read on a live session = %v, want nil", got.err)
		}
		if got.n == 0 {
			t.Error("Read on a live session returned no bytes")
		}
	case <-time.After(ptyTestTimeout):
		t.Fatal("Read on a live session did not return")
	}
}

// TestPTYReadLoopReportsTheCallersCancellation: a loop blocked on the pause gate
// ends with its caller's own error rather than with an end of stream, so the
// router can tell a cancelled stream apart from a shell that exited.
func TestPTYReadLoopReportsTheCallersCancellation(t *testing.T) {
	ptyTestRequireHost(t)

	m := NewPTYManager(ptyTestOptions(t, nil))
	s := ptyOpen(t, m, 80, 24)

	s.Pause()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- s.ReadLoop(ctx, func([]byte) error { return nil }) }()
	time.Sleep(3 * ptyTimerTick) // let the loop reach the gate

	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("ReadLoop after its caller cancelled = %v, want context.Canceled", err)
		}
	case <-time.After(ptyTestTimeout):
		t.Fatal("ReadLoop did not return after its caller's context was cancelled")
	}
}

// TestPTYOpenAcceptsANilContext: a caller that passes no context gets a session
// bound to a background one instead of a panic on the host, so a nil stream
// context reads as "nothing cancels this" and nothing else.
func TestPTYOpenAcceptsANilContext(t *testing.T) {
	ptyTestRequireHost(t)

	m := NewPTYManager(ptyTestOptions(t, nil))

	s, err := m.Open(nil, 80, 24)
	if err != nil {
		t.Fatalf("Open(nil, 80, 24): %v", err)
	}
	t.Cleanup(func() { _ = s.Close(ptyTestCleanupReason) })

	if err := s.Close(ReasonPeerClose); err != nil {
		t.Errorf("Close: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Descriptor failure paths a login shell cannot produce on demand
// ---------------------------------------------------------------------------

// ptyTestPipe returns both ends of a pipe and registers the cleanup that closes
// them. A pipe is a descriptor os.File lends through SyscallConn while the
// TIOCSWINSZ ioctl refuses it with ENOTTY, so its read end stands in for a PTY
// the kernel will not resize; its two ends are also a read-only and a
// write-only descriptor, so a transfer in the wrong direction answers EBADF on
// the descriptor itself.
func ptyTestPipe(t *testing.T) (*os.File, *os.File) {
	t.Helper()

	read, write, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe(): %v", err)
	}
	t.Cleanup(func() {
		_ = write.Close()
		_ = read.Close()
	})
	return read, write
}

// ptyTestBareSession builds a session around a descriptor the test owns rather
// than around one a login shell is attached to. It exists for the failure paths
// pty.go takes when the descriptor itself answers an error — an ioctl the kernel
// refuses, a close that fails — which a login shell on a real PTY cannot produce
// on demand. Nothing here spawns a process: the session reads as live (its
// context is not cancelled and its reason is empty), its exited channel is open,
// and its manager is a real one so the session's slot bookkeeping is the
// production bookkeeping.
func ptyTestBareSession(t *testing.T, file *os.File) *Session {
	t.Helper()
	return ptyTestBareSessionWithLog(t, file, &ptyLogBuffer{})
}

// ptyTestBareSessionWithLog is ptyTestBareSession for a test that asserts on
// what the session logged: the writer's deadline warning, say.
func ptyTestBareSessionWithLog(t *testing.T, file *os.File, logs *ptyLogBuffer) *Session {
	t.Helper()

	opts := ptyTestOptions(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	now := time.Now()
	return &Session{
		pty:          file,
		limits:       opts.Limits,
		mgr:          NewPTYManager(opts),
		log:          ptyTestLogger(logs),
		now:          time.Now,
		reapAfter:    time.Hour,
		ctx:          ctx,
		cancel:       cancel,
		exited:       make(chan struct{}),
		exitCode:     -1,
		openedAt:     now,
		lastActivity: now,
		lastPeer:     now,
	}
}

// ptyTestUnopenedFD names a descriptor the test process cannot hold open: the
// descriptor table on these hosts stops at ulimit -n 65536, far below this
// number, so os.NewFile on it stands for a descriptor that was never opened and
// its Close answers EBADF. That is the failure Close reports in its own right
// rather than swallowing as an already-closed file.
const ptyTestUnopenedFD = 1 << 21

// TestPTYResizeClassifiesADescriptorFailure drives the ways Resize's ioctl can
// fail. A session on a real PTY answers the ioctl successfully, so each
// descriptor state is built from a descriptor the test owns: a pipe, which the
// kernel refuses with ENOTTY; a pipe closed behind the session's back; and a
// session holding no descriptor at all. A failure on a session that is still
// live reports the descriptor's own error, while one on a session that has
// already recorded its end reports ErrSessionClosed whatever the descriptor
// said, because the descriptor reports a closing file in three different
// shapes.
func TestPTYResizeClassifiesADescriptorFailure(t *testing.T) {
	t.Run("descriptor that is not a terminal", func(t *testing.T) {
		read, _ := ptyTestPipe(t)
		s := ptyTestBareSession(t, read)

		err := s.Resize(100, 50)
		if err == nil {
			t.Fatal("Resize on a pipe = nil, want the ioctl's failure")
		}
		if errors.Is(err, ErrSessionClosed) {
			t.Errorf("Resize on a live session = %v, want not ErrSessionClosed", err)
		}
		if !errors.Is(err, syscall.ENOTTY) {
			t.Errorf("Resize on a pipe = %v, want it to wrap ENOTTY: a pipe is not a terminal", err)
		}
		if !strings.HasPrefix(err.Error(), "resize pty: ") {
			t.Errorf("Resize error = %q, want the %q prefix", err, "resize pty: ")
		}
	})

	t.Run("descriptor closed behind the session's back", func(t *testing.T) {
		read, _ := ptyTestPipe(t)
		s := ptyTestBareSession(t, read)
		if err := read.Close(); err != nil {
			t.Fatalf("close the pipe under the session: %v", err)
		}

		// Control answers the poller's "use of closed file", which is not
		// os.ErrClosed, so the failure is reported as the descriptor's own while
		// the session still reads as live. In production Close cancels the
		// context before it closes the descriptor, so a racing Resize takes the
		// ErrSessionClosed arm through ended().
		err := s.Resize(100, 50)
		if err == nil {
			t.Fatal("Resize on a descriptor closed behind the session = nil, want its failure")
		}
		if errors.Is(err, ErrSessionClosed) {
			t.Errorf("Resize on a live session = %v, want not ErrSessionClosed", err)
		}
		if !strings.HasPrefix(err.Error(), "resize pty: ") {
			t.Errorf("Resize error = %q, want the %q prefix", err, "resize pty: ")
		}
	})

	t.Run("session holding no descriptor", func(t *testing.T) {
		s := ptyTestBareSession(t, nil)

		// os.File.SyscallConn answers an error only for a nil file on Linux, so
		// a session holding no descriptor is the one state that reaches this arm.
		err := s.Resize(100, 50)
		if err == nil {
			t.Fatal("Resize with no descriptor = nil, want the invalid-file error")
		}
		if !errors.Is(err, os.ErrInvalid) {
			t.Errorf("Resize with no descriptor = %v, want it to wrap os.ErrInvalid", err)
		}
		if !strings.HasPrefix(err.Error(), "resize pty: ") {
			t.Errorf("Resize error = %q, want the %q prefix", err, "resize pty: ")
		}
	})

	t.Run("session that recorded its end reason", func(t *testing.T) {
		read, _ := ptyTestPipe(t)
		s := ptyTestBareSession(t, read)

		// Close records the reason before it cancels the context, so a Resize
		// landing between the two finds a session whose context is still live and
		// whose reason already names the teardown. Setting the reason under the
		// session's own lock reproduces that window without racing Close.
		s.stateMu.Lock()
		s.reason = ReasonPeerClose
		s.stateMu.Unlock()

		if !s.ended() {
			t.Fatal("ended() with a recorded reason and a live context = false, want true")
		}
		// The descriptor is an open pipe, so the ioctl answers ENOTTY — neither
		// os.ErrClosed nor EBADF — and only ended() can make Resize report the
		// closure.
		err := s.Resize(100, 50)
		if !errors.Is(err, ErrSessionClosed) {
			t.Errorf("Resize on a session that recorded its end = %v, want ErrSessionClosed", err)
		}
	})
}

// TestPTYDescriptorReadAndWriteErrors covers the failure each direction reports
// when the descriptor refuses the transfer for a reason other than closure. A
// non-ErrClosed failure is the descriptor's own error: it must neither read as a
// closed session nor read as an end of stream, because a reader handed io.EOF
// would close a terminal that is still open.
func TestPTYDescriptorReadAndWriteErrors(t *testing.T) {
	t.Run("write to a read-only descriptor", func(t *testing.T) {
		read, _ := ptyTestPipe(t)
		s := ptyTestBareSession(t, read)

		n, err := s.Write([]byte("x"))
		if n != 0 {
			t.Errorf("Write to a read-only descriptor = %d bytes, want 0", n)
		}
		if err == nil {
			t.Fatal("Write to a read-only descriptor = nil, want the descriptor's failure")
		}
		if !errors.Is(err, syscall.EBADF) {
			t.Errorf("Write error = %v, want it to wrap EBADF", err)
		}
		if errors.Is(err, ErrSessionClosed) {
			t.Errorf("Write on a live session = %v, want not ErrSessionClosed", err)
		}
		if !strings.HasPrefix(err.Error(), "write to pty: ") {
			t.Errorf("Write error = %q, want the %q prefix", err, "write to pty: ")
		}
	})

	t.Run("read from a write-only descriptor", func(t *testing.T) {
		_, write := ptyTestPipe(t)
		s := ptyTestBareSession(t, write)

		n, err := s.Read(make([]byte, 16))
		if n != 0 {
			t.Errorf("Read from a write-only descriptor = %d bytes, want 0", n)
		}
		if err == nil {
			t.Fatal("Read from a write-only descriptor = nil, want the descriptor's failure")
		}
		if !errors.Is(err, syscall.EBADF) {
			t.Errorf("Read error = %v, want it to wrap EBADF", err)
		}
		// A non-EOF read failure must not read as an end of stream.
		if errors.Is(err, io.EOF) {
			t.Errorf("Read error = %v, want not io.EOF: the stream has not ended", err)
		}
		if !strings.HasPrefix(err.Error(), "read pty: ") {
			t.Errorf("Read error = %q, want the %q prefix", err, "read pty: ")
		}
	})
}

// TestPTYCloseReportsAFailedDescriptorClose covers Close's own error when the
// descriptor refuses to close: pty.Close answers EBADF for a descriptor that was
// never opened, which is not ErrClosed, so Close reports it and the teardown's
// second call returns that same failure with the first caller's reason kept.
func TestPTYCloseReportsAFailedDescriptorClose(t *testing.T) {
	s := ptyTestBareSession(t, os.NewFile(uintptr(ptyTestUnopenedFD), "unopened"))

	// The waiter closes exited before it calls Close, and a closed exited
	// channel is also what keeps signalGroup from signalling a pid this session
	// does not own: its cmd was never started.
	close(s.exited)

	err := s.Close(ReasonPeerClose)
	if err == nil {
		t.Fatal("Close with a descriptor that cannot be closed = nil, want the close's error")
	}
	if !strings.HasPrefix(err.Error(), "close pty: ") {
		t.Errorf("Close error = %q, want the %q prefix", err, "close pty: ")
	}
	if errors.Is(err, os.ErrClosed) {
		t.Errorf("Close error = %v, want not os.ErrClosed: EBADF is not an already-closed file", err)
	}
	if !errors.Is(err, syscall.EBADF) {
		t.Errorf("Close error = %v, want it to wrap EBADF", err)
	}

	second := s.Close(ReasonIdleTimeout)
	if second == nil || second.Error() != err.Error() {
		t.Errorf("second Close = %v, want the first call's error %v", second, err)
	}
	if got := s.Reason(); got != ReasonPeerClose {
		t.Errorf("Reason() after a second Close = %q, want %q", got, ReasonPeerClose)
	}
}

// TestPTYWaitRecordsTheReasonForACommandThatNeverStarted covers the waiter's arm
// for a cmd.Wait failure that is not an exit status. The waiter is only ever
// started on a shell that started, so the arm is reached by a command that never
// did: cmd.Wait answers "exec: not started", which carries no exit status, so
// the session records -1 rather than a code it invented, closes its exited
// channel and finishes the teardown as a shell exit.
func TestPTYWaitRecordsTheReasonForACommandThatNeverStarted(t *testing.T) {
	read, _ := ptyTestPipe(t)
	s := ptyTestBareSession(t, read)
	s.cmd = exec.Command(config.DefaultPTYShell)

	s.wait()

	select {
	case <-s.exited:
	default:
		t.Error("wait() left the exited channel open")
	}
	if got := s.ExitCode(); got != -1 {
		t.Errorf("ExitCode() after a wait that failed without a status = %d, want -1", got)
	}
	if got := s.Reason(); got != ReasonShellExit {
		t.Errorf("Reason() after the waiter finished the session = %q, want %q", got, ReasonShellExit)
	}
}

// ---------------------------------------------------------------------------
// The bounded input queue
// ---------------------------------------------------------------------------

// TestPTYSendQueuesACopyWithinTheBudget: Send takes a caller's slice without
// retaining it and refuses a chunk that would take a non-empty backlog past
// ptyInputBudget, while a chunk larger than the whole budget is accepted when
// the queue is empty so one large paste is never refused for its own size.
func TestPTYSendQueuesACopyWithinTheBudget(t *testing.T) {
	_, write := ptyTestPipe(t)
	s := ptyTestBareSession(t, write)

	// An empty payload is a no-op on the queue.
	for _, empty := range [][]byte{nil, {}} {
		if err := s.Send(empty); err != nil {
			t.Errorf("Send(%v) = %v, want nil", empty, err)
		}
	}
	if s.inputBytes != 0 || len(s.inputChunks) != 0 {
		t.Fatalf("an empty payload was queued: bytes=%d chunks=%d", s.inputBytes, len(s.inputChunks))
	}

	// The caller's slice is copied, not retained.
	typed := []byte("typed")
	if err := s.Send(typed); err != nil {
		t.Fatalf("Send: %v", err)
	}
	typed[0] = 'X'
	s.inputMu.Lock()
	queued := append([]byte(nil), s.inputChunks[0]...)
	held := s.inputBytes
	s.inputMu.Unlock()
	if string(queued) != "typed" {
		t.Errorf("queued chunk = %q, want the bytes as they were when Send was called", queued)
	}
	if held != 5 {
		t.Errorf("inputBytes = %d, want 5", held)
	}

	// A second chunk that does not fit beside what is already queued is
	// refused rather than blocking or growing the backlog.
	if err := s.Send(make([]byte, ptyInputBudget)); !errors.Is(err, ErrInputFull) {
		t.Errorf("Send past the budget on a non-empty queue = %v, want ErrInputFull", err)
	}
	if held := s.inputBytes; held != 5 {
		t.Errorf("inputBytes after a refused Send = %d, want the backlog unchanged at 5", held)
	}

	// The same oversized chunk is accepted on an empty queue.
	_, other := ptyTestPipe(t)
	empty := ptyTestBareSession(t, other)
	if err := empty.Send(make([]byte, ptyInputBudget+1)); err != nil {
		t.Errorf("Send of a chunk larger than the whole budget on an empty queue = %v, want nil", err)
	}
	if got := empty.inputBytes; got != ptyInputBudget+1 {
		t.Errorf("inputBytes = %d, want %d", got, ptyInputBudget+1)
	}
}

// TestPTYSendRefusesAfterTheSessionEnds: once the session has recorded its end
// there is no shell to type into, so Send reports ErrSessionClosed the way
// Write does, and the backlog the closed session held is dropped.
func TestPTYSendRefusesAfterTheSessionEnds(t *testing.T) {
	_, write := ptyTestPipe(t)
	s := ptyTestBareSession(t, write)

	if err := s.Send([]byte("x")); err != nil {
		t.Fatalf("Send on a live session: %v", err)
	}
	// A bare session has no child to hang up, so its exited channel is closed
	// first: that is what keeps Close's signalGroup from signalling a pid the
	// session does not own.
	close(s.exited)
	if err := s.Close(ReasonPeerClose); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := s.Send([]byte("x")); !errors.Is(err, ErrSessionClosed) {
		t.Errorf("Send after Close = %v, want ErrSessionClosed", err)
	}
	// An empty payload stays a no-op, exactly as Write's is.
	if err := s.Send(nil); err != nil {
		t.Errorf("Send(nil) after Close = %v, want nil", err)
	}
	s.inputMu.Lock()
	held, chunks := s.inputBytes, len(s.inputChunks)
	s.inputMu.Unlock()
	if held != 0 || chunks != 0 {
		t.Errorf("a closed session still holds %d bytes in %d chunks, want its backlog released", held, chunks)
	}
}

// TestPTYWriterDropsAChunkTheShellNeverReads: a shell that stops reading parks
// the session's writer goroutine, and the write deadline bounds it. The rest of
// that chunk is dropped, the session stays open for the next keystroke, the
// backlog is released, and the warning carries no byte the operator typed.
func TestPTYWriterDropsAChunkTheShellNeverReads(t *testing.T) {
	const canary = "s3cr3t-paste-canary"

	_, write := ptyTestPipe(t)
	// Fill the descriptor so the next write has nowhere to go, the way a shell
	// that has stopped reading leaves its input buffer full.
	fill := make([]byte, 64<<10)
	for {
		_ = write.SetWriteDeadline(time.Now().Add(50 * time.Millisecond))
		if _, err := write.Write(fill); err != nil {
			break
		}
	}
	_ = write.SetWriteDeadline(time.Time{})

	logs := &ptyLogBuffer{}
	s := ptyTestBareSessionWithLog(t, write, logs)
	s.startWriter()

	if err := s.Send([]byte(canary)); err != nil {
		t.Fatalf("Send: %v", err)
	}

	if !ptyWaitFor(t, 10*time.Second, func() bool {
		return strings.Contains(logs.String(), "pty input dropped")
	}) {
		t.Fatalf("the writer never reported the timed-out write; log so far: %q", logs.String())
	}
	if got := s.Reason(); got != "" {
		t.Errorf("Reason() after a timed-out write = %q, want the session still open", got)
	}
	if err := s.ctx.Err(); err != nil {
		t.Errorf("session context after a timed-out write = %v, want it live", err)
	}
	s.inputMu.Lock()
	held := s.inputBytes
	s.inputMu.Unlock()
	if held != 0 {
		t.Errorf("inputBytes after the chunk was dropped = %d, want 0", held)
	}

	captured := logs.String()
	if strings.Contains(captured, canary) {
		t.Errorf("the log carries the typed token %q", canary)
	}
	for start := 0; start+8 <= len(canary); start++ {
		if fragment := canary[start : start+8]; strings.Contains(captured, fragment) {
			t.Errorf("the log carries %q, a fragment of what the operator typed (plan 0.4.3)", fragment)
		}
	}
}

// TestPTYWriterFallsBackToABlockingWriteWithoutADeadline: a descriptor the
// runtime cannot poll answers os.ErrNoDeadline to SetWriteDeadline. The writer
// then writes as it always did — the bytes reach the descriptor and the session
// carries on — and nothing is logged as a failure, because a deadline is a
// bound the writer tries to apply and not a condition the session needs.
func TestPTYWriterFallsBackToABlockingWriteWithoutADeadline(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "pty-stdin")
	if err != nil {
		t.Fatalf("create a file that cannot take a deadline: %v", err)
	}
	t.Cleanup(func() { _ = file.Close() })

	logs := &ptyLogBuffer{}
	s := ptyTestBareSessionWithLog(t, file, logs)
	s.startWriter()

	if err := s.Send([]byte("hello\n")); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if !ptyWaitFor(t, ptyTestTimeout, func() bool {
		written, err := os.ReadFile(file.Name())
		return err == nil && string(written) == "hello\n"
	}) {
		got, _ := os.ReadFile(file.Name())
		t.Fatalf("the writer never delivered the chunk without a deadline; file holds %q", got)
	}
	if got := s.Reason(); got != "" {
		t.Errorf("Reason() = %q, want the session still open", got)
	}
	if captured := logs.String(); strings.Contains(captured, "deadline could not be set") {
		t.Errorf("a descriptor without deadline support was logged as a failure: %q", captured)
	}
}
