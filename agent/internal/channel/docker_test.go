// Tests for the Docker operator's privilege boundary and for the host-side
// records it leaves behind.
//
// The boundary half is plan 0.4.3 and plan 0.3.3: an action may name only a
// container id this host has just listed, a malformed or disallowed image
// reference is refused before the daemon is asked for anything, the host's
// container label filter narrows what may be listed and acted on alike, a
// failure carries one of the stable codes the dashboard reads, and a host with
// no daemon answers runtime_unavailable from every method instead of failing to
// start.
//
// The records half is the error text a failure logs: a failed container action
// and a failed log stream each leave a WARN naming the verb, the resolved
// container id and the daemon's own error text, that text is folded onto one
// line and bounded so a verbose or garbled daemon cannot bury the record, and a
// nil error renders as nothing at all.
//
// Every test drives the unexported newDockerOperator seam with a fake
// dockerClient and a fake dockerLogStream, so nothing here dials a daemon or
// needs Docker installed (plan 0.14.2: deterministic tests). The one exception
// is the missing-daemon test, which hands NewDockerOperator a socket path in a
// temporary directory: the path is not there, so nothing is dialled and every
// method answers runtime_unavailable from a stat.
package channel

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/fleetview/fleetview/agent/internal/config"
	"github.com/fleetview/fleetview/agent/internal/docker"
)

// dockerTestContainerID is the full id the fake inventory holds: the id every
// record must name, since a full id resolves without prefix matching.
const dockerTestContainerID = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// dockerTestTimeout bounds every context these tests pass, so a call that
// blocks where it should not fails in seconds rather than hanging the run.
const dockerTestTimeout = 5 * time.Second

// dockerTestID builds a 64-character container id from a twelve-character
// prefix and a repeated hexadecimal digit. An id written out in full invites a
// miscount of its length; building it here keeps the prefix — the part these
// tests turn on — visible on the line that declares it, and keeps the tail
// provably the length a real id has.
func dockerTestID(prefix, fill string) string {
	return prefix + strings.Repeat(fill, 64-len(prefix))
}

var (
	// dockerTestSharedIDOne and dockerTestSharedIDTwo share their first twelve
	// characters, which is the shortest prefix an action may name, so neither
	// resolves by prefix and only an exact id names one of them.
	dockerTestSharedIDOne = dockerTestID("aaaabbbbcccc", "1")
	dockerTestSharedIDTwo = dockerTestID("aaaabbbbcccc", "2")
	// dockerTestUniqueID is a third container whose twelve-character prefix
	// matches nothing else in the inventory.
	dockerTestUniqueID = dockerTestID("ddddeeeeffff", "3")
	// dockerTestOtherID is a well-formed container id that belongs to some
	// other host. Its shape is real on purpose: a request naming another host's
	// container must be refused on identity, not on syntax.
	dockerTestOtherID = dockerTestID("fffeeeeedddd", "4")
	// dockerTestPullDigest is the digest the fake daemon resolves a pull to:
	// "sha256:" followed by 64 lower-case hex characters.
	dockerTestPullDigest = "sha256:" + strings.Repeat("ab", 32)
)

// dockerTestContext returns a context with a deadline, so a call that blocks on
// something that should not be there fails the test quickly instead of hanging.
func dockerTestContext(t *testing.T) context.Context {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), dockerTestTimeout)
	t.Cleanup(cancel)
	return ctx
}

// ---------------------------------------------------------------------------
// Log capture and record lookup
// ---------------------------------------------------------------------------

// dockerLogBuffer is the log sink the record assertions read back. The handler
// writes from whichever goroutine the operator ran on, so the buffer is guarded
// the way pty_test.go's is.
type dockerLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// Write satisfies io.Writer for a slog handler.
func (b *dockerLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// String is everything logged so far.
func (b *dockerLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// dockerTestLogger returns a debug-level text-handler logger over buf, so every
// line the operator can emit — the WARN under test included — reaches the
// buffer the assertions read.
func dockerTestLogger(buf *dockerLogBuffer) *slog.Logger {
	return slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// dockerLogRecord returns the one record carrying msg. Reading a record by its
// message rather than by position keeps an assertion working when another line
// is logged first.
func dockerLogRecord(t *testing.T, buf *dockerLogBuffer, msg string) string {
	t.Helper()

	var found []string
	for _, line := range strings.Split(buf.String(), "\n") {
		if strings.Contains(line, `msg="`+msg+`"`) {
			found = append(found, line)
		}
	}
	if len(found) != 1 {
		t.Fatalf("want one %q record, got %d in:\n%s", msg, len(found), buf.String())
	}
	return found[0]
}

// dockerLogAttr returns the value of the named attribute as the text handler
// wrote it, with the handler's own quoting removed. The attribute is the last
// one on the record it was read from, which is where both WARN records under
// test place their error.
func dockerLogAttr(t *testing.T, record, name string) string {
	t.Helper()

	_, value, ok := strings.Cut(record, " "+name+"=")
	if !ok {
		t.Fatalf("record %q has no %s attribute", record, name)
	}
	if strings.HasPrefix(value, `"`) {
		unquoted, err := strconv.Unquote(value)
		if err != nil {
			t.Fatalf("record %q has an unreadable %s attribute: %v", record, name, err)
		}
		return unquoted
	}
	return value
}

// ---------------------------------------------------------------------------
// The fake daemon client and log stream
// ---------------------------------------------------------------------------

// dockerCall is one daemon call the fake recorded: the verb it stands in for
// and the argument the operator handed it. Recording both is what lets a test
// assert what an action reached — and, for a refused request, that it reached
// nothing at all — off one list rather than by trusting the returned error.
type dockerCall struct {
	verb docker.Verb
	arg  string
}

// dockerVerbsSeen collects every verb a fake in this package recorded. The
// operator's whole purpose is that its daemon surface is seven calls and no
// more, and a test reading only its own call log cannot see a verb another test
// reached by another path — so every recorded call lands here too and one
// assertion reads the whole test binary's surface.
//
// A fake itself needs no lock: it belongs to one test goroutine, which both
// scripts it and calls through it. This set is shared, so it is guarded.
var dockerVerbsSeen = struct {
	mu    sync.Mutex
	verbs map[docker.Verb]struct{}
}{verbs: map[docker.Verb]struct{}{}}

// dockerSeenVerbs returns every verb recorded by any fake so far, in sorted
// order, so a failure names the same list every run.
func dockerSeenVerbs() []docker.Verb {
	dockerVerbsSeen.mu.Lock()
	defer dockerVerbsSeen.mu.Unlock()

	out := make([]docker.Verb, 0, len(dockerVerbsSeen.verbs))
	for verb := range dockerVerbsSeen.verbs {
		out = append(out, verb)
	}
	slices.Sort(out)
	return out
}

// dockerRememberVerb adds one verb to the package-wide set and is the only
// writer of it.
func dockerRememberVerb(verb docker.Verb) {
	dockerVerbsSeen.mu.Lock()
	defer dockerVerbsSeen.mu.Unlock()
	dockerVerbsSeen.verbs[verb] = struct{}{}
}

// dockerFakeClient is the seven-verb seam a test substitutes for the real
// client: List answers with the containers the test set, each lifecycle call
// returns its scripted error, Logs hands back the scripted stream, Pull answers
// the scripted digest, and every call is appended to the log the assertions
// read. It holds no daemon, dials nothing and needs no mocking framework.
type dockerFakeClient struct {
	containers []docker.Container

	listErr    error
	inspectErr error
	logsErr    error
	startErr   error
	stopErr    error
	restartErr error
	pullErr    error

	// pullDigest is the digest Pull reports the daemon resolved to, and
	// pullProgress the messages it streams before answering.
	pullDigest   string
	pullProgress []docker.PullProgress

	stream dockerLogStream

	calls []dockerCall
}

// record appends one call to this fake's log and to the package-wide verb set.
func (c *dockerFakeClient) record(verb docker.Verb, arg string) {
	c.calls = append(c.calls, dockerCall{verb: verb, arg: arg})
	dockerRememberVerb(verb)
}

// recorded returns the call log in the order the operator made the calls.
func (c *dockerFakeClient) recorded() []dockerCall {
	return slices.Clone(c.calls)
}

// verbs returns the recorded verbs in call order, which is what an assertion
// about what an action reached reads.
func (c *dockerFakeClient) verbs() []docker.Verb {
	calls := c.recorded()
	out := make([]docker.Verb, 0, len(calls))
	for _, call := range calls {
		out = append(out, call.verb)
	}
	return out
}

// argsFor returns every argument recorded against verb, in call order. An
// empty result means the daemon was never asked for that verb.
func (c *dockerFakeClient) argsFor(verb docker.Verb) []string {
	var args []string
	for _, call := range c.recorded() {
		if call.verb == verb {
			args = append(args, call.arg)
		}
	}
	return args
}

// List implements dockerClient.
func (c *dockerFakeClient) List(context.Context) ([]docker.Container, error) {
	c.record(docker.VerbContainerList, "")
	if c.listErr != nil {
		return nil, c.listErr
	}
	return slices.Clone(c.containers), nil
}

// Inspect implements dockerClient. The detail it answers names the container it
// was asked about, so an assertion can read the resolved id off either the
// result or the call log.
func (c *dockerFakeClient) Inspect(_ context.Context, id string) (docker.ContainerDetail, error) {
	c.record(docker.VerbContainerInspect, id)
	if c.inspectErr != nil {
		return docker.ContainerDetail{}, c.inspectErr
	}
	return docker.ContainerDetail{Container: docker.Container{ID: id, State: "running"}}, nil
}

// Logs implements dockerClient. An unset stream answers (nil, nil), which is the
// daemon-side defect Logs has to turn into a failure rather than a nil
// dereference.
func (c *dockerFakeClient) Logs(_ context.Context, id string, _ docker.LogOptions) (dockerLogStream, error) {
	c.record(docker.VerbContainerLogs, id)
	if c.logsErr != nil {
		return nil, c.logsErr
	}
	return c.stream, nil
}

// Start implements dockerClient.
func (c *dockerFakeClient) Start(_ context.Context, id string) (docker.Container, error) {
	c.record(docker.VerbContainerStart, id)
	if c.startErr != nil {
		return docker.Container{}, c.startErr
	}
	return docker.Container{ID: id, State: "running"}, nil
}

// Stop implements dockerClient.
func (c *dockerFakeClient) Stop(_ context.Context, id string) (docker.Container, error) {
	c.record(docker.VerbContainerStop, id)
	if c.stopErr != nil {
		return docker.Container{}, c.stopErr
	}
	return docker.Container{ID: id, State: "exited"}, nil
}

// Restart implements dockerClient.
func (c *dockerFakeClient) Restart(_ context.Context, id string) (docker.Container, error) {
	c.record(docker.VerbContainerRestart, id)
	if c.restartErr != nil {
		return docker.Container{}, c.restartErr
	}
	return docker.Container{ID: id, State: "running"}, nil
}

// Pull implements dockerClient. The digest it answers is the scripted one, so a
// test can assert the operator relays what the daemon resolved rather than an
// empty result, and the scripted progress is streamed to the callback in order
// before the answer comes back.
func (c *dockerFakeClient) Pull(
	_ context.Context,
	reference string,
	progress func(docker.PullProgress),
) (docker.PullResult, error) {
	c.record(docker.VerbImagePull, reference)
	if c.pullErr != nil {
		return docker.PullResult{}, c.pullErr
	}
	for _, message := range c.pullProgress {
		if progress != nil {
			progress(message)
		}
	}
	return docker.PullResult{Reference: reference, Digest: c.pullDigest}, nil
}

// dockerFakeStream is the log-stream seam: it replays the scripted lines and
// then returns the scripted error, which is how a read failure is reached
// without a daemon or the demultiplexer.
type dockerFakeStream struct {
	lines  []docker.LogLine
	failAs error
	at     int
	closed bool
}

// Next implements dockerLogStream. With no error scripted the stream ends as a
// daemon's does, at io.EOF.
func (s *dockerFakeStream) Next(context.Context) (docker.LogLine, error) {
	if s.at < len(s.lines) {
		line := s.lines[s.at]
		s.at++
		return line, nil
	}
	if s.failAs != nil {
		return docker.LogLine{}, s.failAs
	}
	return docker.LogLine{}, io.EOF
}

// Close implements dockerLogStream.
func (s *dockerFakeStream) Close() error {
	s.closed = true
	return nil
}

// dockerFakeOperator builds an operator over a fresh fake client holding one
// container, with a debug-level logger writing into buf. The policy is nil,
// which passes the whole fake inventory through filterContainers and keeps a
// pull out of these records' path.
func dockerFakeOperator(t *testing.T, buf *dockerLogBuffer) (*DockerOperator, *dockerFakeClient) {
	t.Helper()

	client := &dockerFakeClient{
		containers: []docker.Container{{ID: dockerTestContainerID, Name: "web", State: "running"}},
	}
	return newDockerOperator(client, nil, "", dockerTestLogger(buf)), client
}

// dockerTestPolicy builds the pull and inventory policy a host's docker
// configuration produces, through the same config.Docker.Allowlist and
// docker.NewAllowlist path NewDockerOperator takes, so a policy assertion here
// is about the policy a host really has rather than a hand-built one.
func dockerTestPolicy(t *testing.T, cfg config.Docker) *docker.Allowlist {
	t.Helper()

	dl, err := cfg.Allowlist()
	if err != nil {
		t.Fatalf("config.Docker.Allowlist() = %v, want the policy inputs", err)
	}
	policy, err := docker.NewAllowlist(dl)
	if err != nil {
		t.Fatalf("docker.NewAllowlist() = %v, want a policy", err)
	}
	return policy
}

// dockerPolicyOperator builds an operator over client under the policy cfg
// produces, with a debug-level logger writing into buf.
func dockerPolicyOperator(
	t *testing.T,
	client dockerClient,
	cfg config.Docker,
	buf *dockerLogBuffer,
) *DockerOperator {
	t.Helper()

	return newDockerOperator(client, dockerTestPolicy(t, cfg), "", dockerTestLogger(buf))
}

// dockerPullPolicyConfig is the docker block a host gets by default: the Docker
// Hub registry allowlist with no image allowlist narrowing it and no label
// filter. It admits "nginx:1.27" and refuses every malformed reference, which
// is what the pull tests turn on.
func dockerPullPolicyConfig() config.Docker {
	return config.Docker{RegistryAllowlist: []string{"docker.io"}}
}

// ---------------------------------------------------------------------------
// errString
// ---------------------------------------------------------------------------

// TestErrString covers the helper every error attribute in this file goes
// through: nil renders as nothing, CR and LF fold onto one line, invalid UTF-8
// is replaced rather than carried, and text past the bound is cut on a rune
// boundary with the truncation mark inside the bound.
func TestErrString(t *testing.T) {
	t.Parallel()

	asciiCut := maxLogErrorBytes - len(logErrorEllipsis)
	longASCII := strings.Repeat("a", maxLogErrorBytes*3)
	longMultibyte := strings.Repeat("é", maxLogErrorBytes) // 2 bytes per rune
	// 253 bytes would land inside an "é"; the cut backs up to 252, 126 runes.
	multibyteCut := strings.Repeat("é", asciiCut/2) + logErrorEllipsis
	folded := strings.Repeat("line ", 200)
	longFolded := strings.Repeat("line\r\n", 200)

	cases := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "nil error renders as nothing",
			err:  nil,
			want: "",
		},
		{
			name: "a short cause is logged as written",
			err:  errors.New("driver failed programming external connectivity"),
			want: "driver failed programming external connectivity",
		},
		{
			name: "carriage returns and newlines fold onto one line",
			err:  errors.New("stop failed\r\nline two\nline three\rline four"),
			want: "stop failed line two line three line four",
		},
		{
			name: "an invalid UTF-8 byte is replaced rather than carried",
			err:  errors.New("bad byte \xff here"),
			want: "bad byte \uFFFD here",
		},
		{
			name: "a long ASCII cause is cut at the bound",
			err:  errors.New(longASCII),
			want: longASCII[:asciiCut] + logErrorEllipsis,
		},
		{
			name: "a multi-byte cause is cut on a rune boundary",
			err:  errors.New(longMultibyte),
			want: multibyteCut,
		},
		{
			name: "line breaks fold before the bound is applied",
			err:  errors.New(longFolded),
			want: folded[:asciiCut] + logErrorEllipsis,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := errString(tc.err)
			if got != tc.want {
				t.Fatalf("errString(%v) = %q, want %q", tc.err, got, tc.want)
			}
			if len(got) > maxLogErrorBytes {
				t.Errorf("errString(%v) is %d bytes, over the %d-byte bound", tc.err, len(got), maxLogErrorBytes)
			}
			if !utf8.ValidString(got) {
				t.Errorf("errString(%v) = %q is not valid UTF-8", tc.err, got)
			}
			if strings.ContainsAny(got, "\r\n") {
				t.Errorf("errString(%v) = %q still carries a line break", tc.err, got)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// The WARN records a failure leaves
// ---------------------------------------------------------------------------

// TestDockerLifecycleFailureLogsCause covers the record a failed Start, Stop or
// Restart leaves: the WARN names the verb, the resolved container id and the
// daemon's own error text, and the error the caller receives is the daemon's
// unchanged.
func TestDockerLifecycleFailureLogsCause(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		verb      docker.Verb
		cause     string
		configure func(*dockerFakeClient, error)
		call      func(*DockerOperator, context.Context, string) (docker.Container, error)
	}{
		{
			name:      "stop carries the daemon's refusal",
			verb:      docker.VerbContainerStop,
			cause:     "driver failed programming external connectivity",
			configure: func(c *dockerFakeClient, err error) { c.stopErr = err },
			call: func(o *DockerOperator, ctx context.Context, id string) (docker.Container, error) {
				return o.Stop(ctx, id)
			},
		},
		{
			name:      "start carries the daemon's refusal",
			verb:      docker.VerbContainerStart,
			cause:     "container is marked for removal and cannot be started",
			configure: func(c *dockerFakeClient, err error) { c.startErr = err },
			call: func(o *DockerOperator, ctx context.Context, id string) (docker.Container, error) {
				return o.Start(ctx, id)
			},
		},
		{
			name:      "restart carries the daemon's refusal",
			verb:      docker.VerbContainerRestart,
			cause:     "OCI runtime create failed",
			configure: func(c *dockerFakeClient, err error) { c.restartErr = err },
			call: func(o *DockerOperator, ctx context.Context, id string) (docker.Container, error) {
				return o.Restart(ctx, id)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			buf := &dockerLogBuffer{}
			op, client := dockerFakeOperator(t, buf)

			daemonErr := &docker.Error{
				Code: docker.CodeDaemonError,
				Verb: tc.verb,
				Err:  errors.New(tc.cause),
			}
			tc.configure(client, daemonErr)

			if _, err := tc.call(op, dockerTestContext(t), dockerTestContainerID); err != daemonErr {
				t.Fatalf("returned error = %v, want the daemon error %v unchanged", err, daemonErr)
			}

			record := dockerLogRecord(t, buf, "container action failed")
			for _, want := range []string{
				"level=WARN",
				"verb=" + string(tc.verb),
				"container=" + dockerTestContainerID,
			} {
				if !strings.Contains(record, want) {
					t.Errorf("record %q does not carry %q", record, want)
				}
			}
			if got := dockerLogAttr(t, record, "error"); got != daemonErr.Error() {
				t.Errorf("record error attribute = %q, want the daemon's own text %q", got, daemonErr.Error())
			}
		})
	}
}

// TestDockerLogStreamFailureLogsCause covers the record a failed log stream
// leaves: the WARN names the verb, the resolved container id, the lines already
// relayed and the error the read failed with, while the error itself is still
// returned to the caller.
func TestDockerLogStreamFailureLogsCause(t *testing.T) {
	t.Parallel()

	asciiCut := maxLogErrorBytes - len(logErrorEllipsis)
	longCause := strings.Repeat("x", maxLogErrorBytes*2)

	cases := []struct {
		name        string
		streamErr   error
		wantError   string
		mustNotHold string
	}{
		{
			name:      "a read error carries its text",
			streamErr: errors.New("unexpected stream header"),
			wantError: "unexpected stream header",
		},
		{
			name: "a daemon error carries its verb, code and cause",
			streamErr: &docker.Error{
				Code: docker.CodeDaemonError,
				Verb: docker.VerbContainerLogs,
				Err:  errors.New("error decoding response body"),
			},
			wantError: "docker: ContainerLogs: daemon_error: error decoding response body",
		},
		{
			name:        "an over-long cause is capped and not logged in full",
			streamErr:   errors.New(longCause),
			wantError:   longCause[:asciiCut] + logErrorEllipsis,
			mustNotHold: longCause,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			buf := &dockerLogBuffer{}
			op, client := dockerFakeOperator(t, buf)
			stream := &dockerFakeStream{
				lines:  []docker.LogLine{{Stream: docker.StreamStdout, Text: "first line"}},
				failAs: tc.streamErr,
			}
			client.stream = stream

			var emitted []docker.LogLine
			err := op.Logs(dockerTestContext(t), dockerTestContainerID, docker.LogOptions{Follow: true},
				func(line docker.LogLine) error {
					emitted = append(emitted, line)
					return nil
				})
			if !errors.Is(err, tc.streamErr) {
				t.Fatalf("returned error = %v, want the stream error %v", err, tc.streamErr)
			}
			if len(emitted) != 1 || emitted[0].Text != "first line" {
				t.Fatalf("emitted %v, want the one line the stream produced before it failed", emitted)
			}
			if !stream.closed {
				t.Error("the failed stream was not closed before Logs returned")
			}

			record := dockerLogRecord(t, buf, "container log stream failed")
			for _, want := range []string{
				"level=WARN",
				"verb=" + string(docker.VerbContainerLogs),
				"container=" + dockerTestContainerID,
				"lines=1",
			} {
				if !strings.Contains(record, want) {
					t.Errorf("record %q does not carry %q", record, want)
				}
			}
			if got := dockerLogAttr(t, record, "error"); got != tc.wantError {
				t.Errorf("record error attribute = %q, want %q", got, tc.wantError)
			}
			if tc.mustNotHold != "" && strings.Contains(record, tc.mustNotHold) {
				t.Errorf("record %q carries the whole cause, want it capped at %d bytes", record, maxLogErrorBytes)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// The container id must be one this host just listed
// ---------------------------------------------------------------------------

// TestDockerUnknownContainerIsRefusedWithoutTouchingTheDaemon covers plan
// 0.4.3's rule that an action may name only a container this host has just
// listed: a well-formed id belonging to another host is refused as
// unknown_container by every id-taking method, and the daemon call the verb
// stands for is never made — the only call is the List that decided the id was
// not this host's.
func TestDockerUnknownContainerIsRefusedWithoutTouchingTheDaemon(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		verb docker.Verb
		call func(*DockerOperator, context.Context, string) error
	}{
		{
			name: "start",
			verb: docker.VerbContainerStart,
			call: func(o *DockerOperator, ctx context.Context, id string) error {
				_, err := o.Start(ctx, id)
				return err
			},
		},
		{
			name: "stop",
			verb: docker.VerbContainerStop,
			call: func(o *DockerOperator, ctx context.Context, id string) error {
				_, err := o.Stop(ctx, id)
				return err
			},
		},
		{
			name: "restart",
			verb: docker.VerbContainerRestart,
			call: func(o *DockerOperator, ctx context.Context, id string) error {
				_, err := o.Restart(ctx, id)
				return err
			},
		},
		{
			name: "inspect",
			verb: docker.VerbContainerInspect,
			call: func(o *DockerOperator, ctx context.Context, id string) error {
				_, err := o.Inspect(ctx, id)
				return err
			},
		},
		{
			name: "logs",
			verb: docker.VerbContainerLogs,
			call: func(o *DockerOperator, ctx context.Context, id string) error {
				return o.Logs(ctx, id, docker.LogOptions{Follow: true}, func(docker.LogLine) error {
					return nil
				})
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			buf := &dockerLogBuffer{}
			op, client := dockerFakeOperator(t, buf)

			err := tc.call(op, dockerTestContext(t), dockerTestOtherID)
			if err == nil {
				t.Fatalf("%s of an id this host has not listed = nil, want unknown_container", tc.name)
			}

			code, message := FrameCode(err)
			if code != CodeUnknownContainer {
				t.Errorf("%s error code = %q, want %q", tc.name, code, CodeUnknownContainer)
			}
			if message == "" {
				t.Errorf("%s error carries no message, want the reason it was refused", tc.name)
			}
			if strings.Contains(message, dockerTestOtherID) {
				t.Errorf("%s error message %q echoes the id it refused", tc.name, message)
			}

			// The List that decision rests on is the only daemon call made: the
			// verb the caller asked for never reached the client.
			if got := client.verbs(); !slices.Equal(got, []docker.Verb{docker.VerbContainerList}) {
				t.Errorf("%s reached %v, want only the ContainerList that refused it", tc.name, got)
			}
			if args := client.argsFor(tc.verb); len(args) != 0 {
				t.Errorf("%s called %s with %v, want no call at all", tc.name, tc.verb, args)
			}

			// The host-side record names the code the dashboard reads and the
			// reason, and never the id the request carried.
			record := dockerLogRecord(t, buf, "container request refused: unknown container")
			if !strings.Contains(record, "code="+CodeUnknownContainer) {
				t.Errorf("record %q does not carry the code %q", record, CodeUnknownContainer)
			}
			if strings.Contains(record, dockerTestOtherID) {
				t.Errorf("record %q echoes the id the request named", record)
			}
		})
	}
}

// dockerInventoryFake holds the three containers the prefix-resolution cases
// list: two that share their first twelve characters, which is the shortest
// prefix an action may name, and one whose prefix matches nothing else.
func dockerInventoryFake() *dockerFakeClient {
	return &dockerFakeClient{containers: []docker.Container{
		{ID: dockerTestSharedIDOne, Name: "one", State: "running"},
		{ID: dockerTestSharedIDTwo, Name: "two", State: "running"},
		{ID: dockerTestUniqueID, Name: "three", State: "running"},
	}}
}

// TestDockerPrefixResolution covers how a caller-supplied string becomes the id
// the daemon sees: an id this host listed, or an unambiguous prefix of at least
// minContainerIDPrefix hexadecimal characters, resolves; anything else is
// unknown_container; and what reaches the client is always the full id, never
// the string the caller typed.
func TestDockerPrefixResolution(t *testing.T) {
	t.Parallel()

	t.Run("a unique twelve-character prefix resolves to the full id", func(t *testing.T) {
		t.Parallel()

		client := dockerInventoryFake()
		op := newDockerOperator(client, nil, "", dockerTestLogger(&dockerLogBuffer{}))

		prefix := dockerTestUniqueID[:minContainerIDPrefix]
		container, err := op.Start(dockerTestContext(t), prefix)
		if err != nil {
			t.Fatalf("Start(%q) = %v, want the container the prefix names", prefix, err)
		}
		if container.ID != dockerTestUniqueID {
			t.Errorf("Start(%q) answered container %q, want %q", prefix, container.ID, dockerTestUniqueID)
		}

		// The daemon is asked for the full id; the prefix never reaches it.
		if got := client.argsFor(docker.VerbContainerStart); !slices.Equal(got, []string{dockerTestUniqueID}) {
			t.Errorf("ContainerStart was called with %v, want exactly [%s]", got, dockerTestUniqueID)
		}
		if got := client.verbs(); !slices.Equal(got, []docker.Verb{docker.VerbContainerList, docker.VerbContainerStart}) {
			t.Errorf("calls = %v, want one list then one start", got)
		}
	})

	t.Run("a prefix two containers share is refused", func(t *testing.T) {
		t.Parallel()

		client := dockerInventoryFake()
		op := newDockerOperator(client, nil, "", dockerTestLogger(&dockerLogBuffer{}))

		shared := dockerTestSharedIDOne[:minContainerIDPrefix]
		_, err := op.Start(dockerTestContext(t), shared)
		if err == nil {
			t.Fatalf("Start(%q) = nil, want unknown_container for an ambiguous prefix", shared)
		}
		code, message := FrameCode(err)
		if code != CodeUnknownContainer {
			t.Errorf("ambiguous prefix code = %q, want %q", code, CodeUnknownContainer)
		}
		if strings.Contains(message, shared) {
			t.Errorf("error message %q echoes the prefix it refused", message)
		}
		if got := client.verbs(); !slices.Equal(got, []docker.Verb{docker.VerbContainerList}) {
			t.Errorf("calls = %v, want only the list that found two matches", got)
		}
		if args := client.argsFor(docker.VerbContainerStart); len(args) != 0 {
			t.Errorf("ambiguous prefix still reached ContainerStart with %v", args)
		}
	})

	t.Run("a prefix shorter than the minimum is refused before any list", func(t *testing.T) {
		t.Parallel()

		client := dockerInventoryFake()
		op := newDockerOperator(client, nil, "", dockerTestLogger(&dockerLogBuffer{}))

		_, err := op.Start(dockerTestContext(t), dockerTestUniqueID[:4])
		if err == nil {
			t.Fatal("Start with a four-character prefix = nil, want a refusal")
		}
		if code, _ := FrameCode(err); code != CodeUnknownContainer {
			t.Errorf("short prefix code = %q, want %q", code, CodeUnknownContainer)
		}
		if calls := client.recorded(); len(calls) != 0 {
			t.Errorf("short prefix reached the daemon with %v, want no call at all", calls)
		}
	})

	t.Run("a container name is not an id", func(t *testing.T) {
		t.Parallel()

		client := dockerInventoryFake()
		op := newDockerOperator(client, nil, "", dockerTestLogger(&dockerLogBuffer{}))

		_, err := op.Start(dockerTestContext(t), "three")
		if err == nil {
			t.Fatal("Start by container name = nil, want unknown_container")
		}
		if code, _ := FrameCode(err); code != CodeUnknownContainer {
			t.Errorf("name request code = %q, want %q", code, CodeUnknownContainer)
		}
		if calls := client.recorded(); len(calls) != 0 {
			t.Errorf("a container name reached the daemon with %v, want no call at all", calls)
		}
	})

	t.Run("an empty id is refused", func(t *testing.T) {
		t.Parallel()

		client := dockerInventoryFake()
		op := newDockerOperator(client, nil, "", dockerTestLogger(&dockerLogBuffer{}))

		for _, id := range []string{"", "   "} {
			_, err := op.Start(dockerTestContext(t), id)
			if err == nil {
				t.Fatalf("Start(%q) = nil, want unknown_container", id)
			}
			if code, _ := FrameCode(err); code != CodeUnknownContainer {
				t.Errorf("Start(%q) code = %q, want %q", id, code, CodeUnknownContainer)
			}
		}
		if calls := client.recorded(); len(calls) != 0 {
			t.Errorf("an empty id reached the daemon with %v, want no call at all", calls)
		}
	})

	t.Run("an upper-case id resolves to the lower-case one the daemon knows", func(t *testing.T) {
		t.Parallel()

		client := dockerInventoryFake()
		op := newDockerOperator(client, nil, "", dockerTestLogger(&dockerLogBuffer{}))

		detail, err := op.Inspect(dockerTestContext(t), strings.ToUpper(dockerTestUniqueID))
		if err != nil {
			t.Fatalf("Inspect of an upper-case id = %v, want the container it names", err)
		}
		if detail.ID != dockerTestUniqueID {
			t.Errorf("Inspect answered container %q, want %q", detail.ID, dockerTestUniqueID)
		}
		if got := client.argsFor(docker.VerbContainerInspect); !slices.Equal(got, []string{dockerTestUniqueID}) {
			t.Errorf("ContainerInspect was called with %v, want the lower-case full id", got)
		}
	})

	t.Run("an exact id wins over a prefix it shares with another container", func(t *testing.T) {
		t.Parallel()

		client := dockerInventoryFake()
		op := newDockerOperator(client, nil, "", dockerTestLogger(&dockerLogBuffer{}))

		container, err := op.Start(dockerTestContext(t), dockerTestSharedIDOne)
		if err != nil {
			t.Fatalf("Start of a full id that shares a prefix = %v, want that container", err)
		}
		if container.ID != dockerTestSharedIDOne {
			t.Errorf("Start answered container %q, want the exact one named %q", container.ID, dockerTestSharedIDOne)
		}
		if got := client.argsFor(docker.VerbContainerStart); !slices.Equal(got, []string{dockerTestSharedIDOne}) {
			t.Errorf("ContainerStart was called with %v, want exactly [%s]", got, dockerTestSharedIDOne)
		}
	})
}

// ---------------------------------------------------------------------------
// The label filter, the image policy and the log relay
// ---------------------------------------------------------------------------

// The per-host label filter a simulated host carries and the label its own
// containers are stamped with. Plan 0.10.1 makes the filter the stand-in for the
// per-host daemon a real deployment has, which is why an id outside it must be
// refused rather than merely hidden from the list.
const (
	dockerTestLabelKey    = "fleetview.host"
	dockerTestLabelValue  = "sim-host-a"
	dockerTestLabelFilter = dockerTestLabelKey + "=" + dockerTestLabelValue
)

// TestDockerLabelFilterNarrowsTheInventoryAndTheActionSurface covers plan
// 0.10.1's isolation property: with the filter configured the inventory holds
// only this host's containers, and an id belonging to a container the filter
// excludes is unknown_container rather than an action taken against another
// host's container.
func TestDockerLabelFilterNarrowsTheInventoryAndTheActionSurface(t *testing.T) {
	t.Parallel()

	ours := dockerTestID("111122223333", "a")
	anotherHosts := dockerTestID("444455556666", "b")
	unlabelled := dockerTestID("777788889999", "c")

	// The client hands back all three; the operator's own policy narrows them,
	// which is the boundary these assertions rest on.
	client := &dockerFakeClient{containers: []docker.Container{
		{ID: ours, Name: "ours", State: "running", Labels: map[string]string{dockerTestLabelKey: dockerTestLabelValue}},
		{ID: anotherHosts, Name: "theirs", State: "running", Labels: map[string]string{dockerTestLabelKey: "sim-host-b"}},
		{ID: unlabelled, Name: "unlabelled", State: "running"},
	}}
	cfg := config.Docker{
		RegistryAllowlist:    []string{"docker.io"},
		ContainerLabelFilter: dockerTestLabelFilter,
	}
	op := dockerPolicyOperator(t, client, cfg, &dockerLogBuffer{})
	ctx := dockerTestContext(t)

	containers, err := op.List(ctx, true)
	if err != nil {
		t.Fatalf("List = %v, want this host's containers", err)
	}
	if len(containers) != 1 || containers[0].ID != ours {
		t.Fatalf("List = %v, want only the container labelled %s=%s",
			containers, dockerTestLabelKey, dockerTestLabelValue)
	}

	for _, id := range []string{anotherHosts, unlabelled} {
		_, err := op.Start(ctx, id)
		if err == nil {
			t.Errorf("Start(%s) = nil, want unknown_container for a container outside the label filter", id)
			continue
		}
		if code, _ := FrameCode(err); code != CodeUnknownContainer {
			t.Errorf("Start(%s) code = %q, want %q", id, code, CodeUnknownContainer)
		}
	}
	if args := client.argsFor(docker.VerbContainerStart); len(args) != 0 {
		t.Errorf("ContainerStart was reached with %v, want no action on a filtered-out container", args)
	}

	// One list for the inventory and one per refused id are everything the
	// daemon saw.
	want := []docker.Verb{docker.VerbContainerList, docker.VerbContainerList, docker.VerbContainerList}
	if got := client.verbs(); !slices.Equal(got, want) {
		t.Errorf("calls = %v, want three lists and nothing else", got)
	}
}

// TestDockerListHidesStoppedContainersUnlessAskedForThem covers the two shapes of
// the inventory read: the dashboard's full view shows a stopped container with
// its state, because an operator needs to see what stopped (plan 0.1.2), while
// the default read leaves out the states the daemon describes as not running.
// A container whose state could not be read is never hidden as though it had
// stopped.
func TestDockerListHidesStoppedContainersUnlessAskedForThem(t *testing.T) {
	t.Parallel()

	running := docker.Container{ID: dockerTestID("111122223333", "a"), Name: "running", State: "running"}
	exited := docker.Container{ID: dockerTestID("444455556666", "b"), Name: "exited", State: "exited"}
	paused := docker.Container{ID: dockerTestID("777788889999", "c"), Name: "paused", State: "paused"}
	unreported := docker.Container{ID: dockerTestID("fffeeeeedddd", "d"), Name: "unreported"}

	client := &dockerFakeClient{containers: []docker.Container{running, exited, paused, unreported}}
	op := newDockerOperator(client, nil, "", dockerTestLogger(&dockerLogBuffer{}))
	ctx := dockerTestContext(t)

	all, err := op.List(ctx, true)
	if err != nil {
		t.Fatalf("List(all=true) = %v", err)
	}
	if len(all) != 4 {
		t.Errorf("List(all=true) returned %d containers, want all four including the stopped one", len(all))
	}

	live, err := op.List(ctx, false)
	if err != nil {
		t.Fatalf("List(all=false) = %v", err)
	}
	got := make([]string, 0, len(live))
	for _, container := range live {
		got = append(got, container.ID)
	}
	want := []string{running.ID, paused.ID, unreported.ID}
	if !slices.Equal(got, want) {
		t.Errorf("List(all=false) = %v, want %v: every state but the stopped ones", got, want)
	}
}

// TestDockerMalformedImageReferenceIsRefusedBeforeTheDaemon covers plan 0.4.3's
// rule that the image policy runs before the daemon does: each of these
// references is refused with invalid_reference, the client's Pull is never
// called, and the message states the reason without echoing what was sent.
func TestDockerMalformedImageReferenceIsRefusedBeforeTheDaemon(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		ref  string
	}{
		{name: "a shell command after the image name", ref: "nginx; rm -rf /"},
		{name: "an upper-case repository", ref: "NGINX:latest"},
		{name: "a path traversal", ref: "../../etc"},
		{name: "an empty reference", ref: ""},
		{name: "whitespace only", ref: "   "},
		{name: "a registry carrying a port", ref: "registry:5000/team/app"},
		{name: "an empty path segment", ref: "nginx//x"},
		{name: "a digest of the wrong shape", ref: "nginx@sha256:abc"},
		{name: "a reference carrying a newline", ref: "nginx\n--force"},
		{name: "a registry outside the host allowlist", ref: "quay.io/team/app:1.2"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			client := &dockerFakeClient{
				containers: []docker.Container{{ID: dockerTestContainerID, Name: "web", State: "running"}},
				pullDigest: dockerTestPullDigest,
			}
			op := dockerPolicyOperator(t, client, dockerPullPolicyConfig(), &dockerLogBuffer{})

			_, err := op.Pull(dockerTestContext(t), tc.ref, nil)
			if err == nil {
				t.Fatalf("Pull(%q) = nil, want invalid_reference", tc.ref)
			}

			code, message := FrameCode(err)
			if code != CodeInvalidReference {
				t.Errorf("Pull(%q) code = %q, want %q", tc.ref, code, CodeInvalidReference)
			}
			if message == "" {
				t.Errorf("Pull(%q) carries no message, want the reason it was refused", tc.ref)
			}
			if tc.ref != "" && strings.Contains(message, tc.ref) {
				t.Errorf("Pull(%q) message %q echoes the reference it refused", tc.ref, message)
			}
			if calls := client.recorded(); len(calls) != 0 {
				t.Errorf("Pull(%q) reached the daemon with %v, want no call at all", tc.ref, calls)
			}
		})
	}
}

// TestDockerPullAdmitsAllowedReferencesAndReturnsTheDigest covers the positive
// half of the pull policy: an allowed tag and a digest-pinned reference both
// reach the daemon, and the digest the daemon resolved comes back with the
// reference that was asked for.
func TestDockerPullAdmitsAllowedReferencesAndReturnsTheDigest(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		ref  string
	}{
		{name: "a tagged Docker Hub image", ref: "nginx:1.27"},
		{name: "the canonical Docker Hub reference", ref: "docker.io/library/nginx:1.27"},
		{name: "a digest-pinned reference", ref: "nginx@" + dockerTestPullDigest},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			client := &dockerFakeClient{pullDigest: dockerTestPullDigest}
			op := dockerPolicyOperator(t, client, dockerPullPolicyConfig(), &dockerLogBuffer{})

			result, err := op.Pull(dockerTestContext(t), tc.ref, nil)
			if err != nil {
				t.Fatalf("Pull(%q) = %v, want the daemon's result", tc.ref, err)
			}
			if result.Digest != dockerTestPullDigest {
				t.Errorf("Pull(%q) digest = %q, want %q", tc.ref, result.Digest, dockerTestPullDigest)
			}
			if result.Reference != tc.ref {
				t.Errorf("Pull(%q) reference = %q, want the reference that was asked for", tc.ref, result.Reference)
			}
			if got := client.argsFor(docker.VerbImagePull); !slices.Equal(got, []string{tc.ref}) {
				t.Errorf("ImagePull was called with %v, want exactly [%s]", got, tc.ref)
			}
		})
	}
}

// TestDockerPullRefusesAnImageOutsideTheImageAllowlist covers the narrowing half
// of the pull policy: a reference that is well formed and names an allowed
// registry is still refused when no docker.image_allowlist entry matches it, and
// the daemon is never asked.
func TestDockerPullRefusesAnImageOutsideTheImageAllowlist(t *testing.T) {
	t.Parallel()

	client := &dockerFakeClient{pullDigest: dockerTestPullDigest}
	cfg := config.Docker{
		RegistryAllowlist: []string{"docker.io"},
		ImageAllowlist:    []string{`nginx(:[A-Za-z0-9._-]+)?`},
	}
	op := dockerPolicyOperator(t, client, cfg, &dockerLogBuffer{})
	ctx := dockerTestContext(t)

	_, err := op.Pull(ctx, "redis:7", nil)
	if err == nil {
		t.Fatal("Pull(redis:7) = nil, want invalid_reference for an image no allowlist entry matches")
	}
	code, message := FrameCode(err)
	if code != CodeInvalidReference {
		t.Errorf("redis:7 code = %q, want %q", code, CodeInvalidReference)
	}
	if strings.Contains(message, "redis:7") {
		t.Errorf("refusal message %q echoes the reference it refused", message)
	}
	if calls := client.recorded(); len(calls) != 0 {
		t.Errorf("the refused pull reached the daemon with %v, want no call at all", calls)
	}

	// The same policy admits the image it was written for.
	result, err := op.Pull(ctx, "nginx:1.27", nil)
	if err != nil {
		t.Fatalf("Pull(nginx:1.27) = %v, want the image the allowlist names", err)
	}
	if result.Digest != dockerTestPullDigest {
		t.Errorf("Pull(nginx:1.27) digest = %q, want %q", result.Digest, dockerTestPullDigest)
	}
	if got := client.argsFor(docker.VerbImagePull); !slices.Equal(got, []string{"nginx:1.27"}) {
		t.Errorf("ImagePull was called with %v, want only the admitted reference", got)
	}
}

// TestDockerPullReportsTheDaemonRejection covers a pull the policy admitted and
// the daemon then refused: the failure is the daemon's, classified daemon_error,
// so the operator relays what the daemon said rather than a policy refusal.
func TestDockerPullReportsTheDaemonRejection(t *testing.T) {
	t.Parallel()

	client := &dockerFakeClient{
		pullDigest: dockerTestPullDigest,
		pullErr: &docker.Error{
			Code: docker.CodeDaemonError,
			Verb: docker.VerbImagePull,
			Err:  errors.New("manifest for nginx:1.27 not found"),
		},
	}
	op := dockerPolicyOperator(t, client, dockerPullPolicyConfig(), &dockerLogBuffer{})

	_, err := op.Pull(dockerTestContext(t), "nginx:1.27", nil)
	if err == nil {
		t.Fatal("Pull of an image the daemon refused = nil, want the daemon's failure")
	}
	if code, message := FrameCode(err); code != CodeDaemonError {
		t.Errorf("code = %q, want %q", code, CodeDaemonError)
	} else if !strings.Contains(message, "manifest for nginx:1.27 not found") {
		t.Errorf("message = %q, want the daemon's own text", message)
	}
	if got := client.argsFor(docker.VerbImagePull); !slices.Equal(got, []string{"nginx:1.27"}) {
		t.Errorf("ImagePull was called with %v, want exactly the admitted reference", got)
	}
}

// TestDockerLogsRelaysEveryLineInOrder covers what Logs promises about the
// daemon's demultiplexed output: each whole line reaches emit exactly once, in
// the order the daemon produced it, with its stream and its text intact, and
// the stream is closed before Logs returns.
func TestDockerLogsRelaysEveryLineInOrder(t *testing.T) {
	t.Parallel()

	lines := []docker.LogLine{
		{Stream: docker.StreamStdout, Text: "first line"},
		{Stream: docker.StreamStderr, Text: "second line"},
		{Stream: docker.StreamStdout, Text: "third line"},
	}
	stream := &dockerFakeStream{lines: lines}
	client := &dockerFakeClient{
		containers: []docker.Container{{ID: dockerTestContainerID, Name: "web", State: "running"}},
		stream:     stream,
	}
	op := newDockerOperator(client, nil, "", dockerTestLogger(&dockerLogBuffer{}))

	var emitted []docker.LogLine
	err := op.Logs(dockerTestContext(t), dockerTestContainerID, docker.LogOptions{Follow: true},
		func(line docker.LogLine) error {
			emitted = append(emitted, line)
			return nil
		})
	if err != nil {
		t.Fatalf("Logs = %v, want a clean end at the end of the stream", err)
	}
	if len(emitted) != len(lines) {
		t.Fatalf("emit was called %d times, want %d", len(emitted), len(lines))
	}
	for i, want := range lines {
		if emitted[i].Stream != want.Stream {
			t.Errorf("line %d came from stream %d, want %d", i, emitted[i].Stream, want.Stream)
		}
		if emitted[i].Text != want.Text {
			t.Errorf("line %d text = %q, want %q", i, emitted[i].Text, want.Text)
		}
	}
	if !stream.closed {
		t.Error("the stream was not closed before Logs returned")
	}
	if got := client.argsFor(docker.VerbContainerLogs); !slices.Equal(got, []string{dockerTestContainerID}) {
		t.Errorf("ContainerLogs was called with %v, want exactly [%s]", got, dockerTestContainerID)
	}
}

// ---------------------------------------------------------------------------
// Stable codes, the operator with no daemon, and the verb closure
// ---------------------------------------------------------------------------

// TestDockerFrameCodeIsStable covers the mapping the control plane relays to
// the dashboard: each class of failure answers the code that class has always
// answered, a non-nil error always carries a message, and a nil error carries
// neither. The mapping is a contract (plan 0.3.3), so a change to it has to
// break this test rather than reach the dashboard unnoticed.
func TestDockerFrameCodeIsStable(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "the unavailable-daemon sentinel",
			err:  docker.ErrRuntimeUnavailable,
			want: CodeRuntimeUnavailable,
		},
		{
			name: "a daemon error carrying the unavailable code",
			err: &docker.Error{
				Code: docker.CodeRuntimeUnavailable,
				Verb: docker.VerbContainerList,
				Err:  docker.ErrRuntimeUnavailable,
			},
			want: CodeRuntimeUnavailable,
		},
		{
			name: "a daemon rejection",
			err: &docker.Error{
				Code: docker.CodeDaemonError,
				Verb: docker.VerbContainerStop,
				Err:  errors.New("driver failed programming external connectivity"),
			},
			want: CodeDaemonError,
		},
		{
			name: "a refused image reference",
			err: &docker.Error{
				Code: docker.CodeInvalidReference,
				Verb: docker.VerbImagePull,
				Err:  docker.ErrInvalidReference,
			},
			want: CodeInvalidReference,
		},
		{
			name: "a verb outside the compiled allowlist",
			err:  &docker.Error{Code: docker.CodeVerbNotAllowed, Verb: docker.VerbImagePull},
			want: CodeInternal,
		},
		{
			name: "a container this host did not list",
			err:  &DockerError{Code: CodeUnknownContainer, Message: "no container on this host has that id"},
			want: CodeUnknownContainer,
		},
		{
			name: "a channel error carrying only its code",
			err:  &DockerError{Code: CodeUnknownContainer},
			want: CodeUnknownContainer,
		},
		{
			name: "the caller going away",
			err: &DockerError{
				Code:    CodeCancelled,
				Message: "ContainerLogs was cancelled by the caller",
				Err:     context.Canceled,
			},
			want: CodeCancelled,
		},
		{
			name: "a bare cancellation",
			err:  context.Canceled,
			want: CodeCancelled,
		},
		{
			name: "an unrelated failure",
			err:  errors.New("connection reset by peer"),
			want: CodeDaemonError,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			code, message := FrameCode(tc.err)
			if code != tc.want {
				t.Errorf("FrameCode(%v) code = %q, want %q", tc.err, code, tc.want)
			}
			if message == "" {
				t.Errorf("FrameCode(%v) message is empty, want the reason", tc.err)
			}
			if strings.Contains(message, "<nil>") {
				t.Errorf("FrameCode(%v) message = %q, which renders a nil value", tc.err, message)
			}
			if errors.Is(tc.err, context.Canceled) && code != CodeCancelled {
				t.Errorf("FrameCode(%v) code = %q, want %q for a cancellation", tc.err, code, CodeCancelled)
			}
		})
	}

	if code, message := FrameCode(nil); code != "" || message != "" {
		t.Errorf("FrameCode(nil) = (%q, %q), want (\"\", \"\")", code, message)
	}
}

// TestDockerOperatorWithoutADaemonAnswersRuntimeUnavailable covers plan 0.3.3:
// a host with no Docker is a normal condition rather than a startup failure. The
// operator is built, Available reports what a probe of the socket path sees, and
// every method answers runtime_unavailable so the dashboard renders "runtime
// unavailable" instead of an empty panel and the host's other monitoring carries
// on.
func TestDockerOperatorWithoutADaemonAnswersRuntimeUnavailable(t *testing.T) {
	t.Parallel()

	t.Run("a socket that is not there", func(t *testing.T) {
		t.Parallel()

		buf := &dockerLogBuffer{}
		// A fresh temporary directory holds nothing, so this path names no
		// socket and there is no daemon behind it.
		socket := filepath.Join(t.TempDir(), "docker.sock")

		op, err := NewDockerOperator(
			dockerTestContext(t), config.Docker{SocketPath: socket}, dockerTestLogger(buf),
		)
		if err != nil {
			t.Fatalf("NewDockerOperator over a missing socket = %v, want an operator and no error", err)
		}
		if op == nil {
			t.Fatal("NewDockerOperator returned no operator, want one that answers runtime_unavailable")
		}
		if op.Available() {
			t.Error("Available() = true for a socket that is not there, want false")
		}

		ctx := dockerTestContext(t)
		methods := []struct {
			name string
			call func() error
		}{
			{name: "List", call: func() error { _, err := op.List(ctx, true); return err }},
			{name: "Inspect", call: func() error { _, err := op.Inspect(ctx, dockerTestContainerID); return err }},
			{name: "Start", call: func() error { _, err := op.Start(ctx, dockerTestContainerID); return err }},
			{name: "Stop", call: func() error { _, err := op.Stop(ctx, dockerTestContainerID); return err }},
			{name: "Restart", call: func() error { _, err := op.Restart(ctx, dockerTestContainerID); return err }},
			{name: "Logs", call: func() error {
				return op.Logs(ctx, dockerTestContainerID, docker.LogOptions{Follow: true}, nil)
			}},
			{name: "Pull", call: func() error {
				_, err := op.Pull(ctx, "nginx:1.27", nil)
				return err
			}},
		}

		for _, method := range methods {
			err := method.call()
			if err == nil {
				t.Errorf("%s on a host with no daemon = nil, want runtime_unavailable", method.name)
				continue
			}
			code, message := FrameCode(err)
			if code != CodeRuntimeUnavailable {
				t.Errorf("%s code = %q, want %q", method.name, code, CodeRuntimeUnavailable)
			}
			if message == "" {
				t.Errorf("%s answered runtime_unavailable with no message", method.name)
			}
			if !docker.IsUnavailable(err) {
				t.Errorf("%s error %v does not answer docker.IsUnavailable", method.name, err)
			}
		}
	})

	t.Run("a socket path on disk reads as available", func(t *testing.T) {
		t.Parallel()

		socket := filepath.Join(t.TempDir(), "docker.sock")
		// A plain file stands in for the socket. Available probes the path, and
		// these tests must not create a real one.
		if err := os.WriteFile(socket, nil, 0o600); err != nil {
			t.Fatalf("writing the socket stand-in: %v", err)
		}

		op, err := NewDockerOperator(
			dockerTestContext(t), config.Docker{SocketPath: socket}, dockerTestLogger(&dockerLogBuffer{}),
		)
		if err != nil {
			t.Fatalf("NewDockerOperator = %v, want an operator", err)
		}
		if !op.Available() {
			t.Error("Available() = false for a socket path that is on disk, want true")
		}

		// An operator built with no client at all, and a nil operator, are
		// unavailable rather than a panic.
		if newDockerOperator(nil, nil, socket, nil).Available() {
			t.Error("Available() = true for an operator with no client, want false")
		}
		var absent *DockerOperator
		if absent.Available() {
			t.Error("Available() = true for a nil operator, want false")
		}
	})

	t.Run("a unix:// socket path is probed like a bare one", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		present := filepath.Join(dir, "present.sock")
		if err := os.WriteFile(present, nil, 0o600); err != nil {
			t.Fatalf("writing the socket stand-in: %v", err)
		}

		cases := []struct {
			name string
			path string
			want bool
		}{
			{name: "a socket that is there", path: "unix://" + present, want: true},
			{name: "a socket that is not there", path: "unix://" + filepath.Join(dir, "absent.sock"), want: false},
		}
		for _, tc := range cases {
			op := newDockerOperator(&dockerFakeClient{}, nil, tc.path, dockerTestLogger(&dockerLogBuffer{}))
			if got := op.Available(); got != tc.want {
				t.Errorf("Available() over %q = %t, want %t", tc.path, got, tc.want)
			}
		}
	})

	t.Run("a directory in place of the socket is not available", func(t *testing.T) {
		t.Parallel()

		// os.Stat would succeed on a directory, which is why Available refuses
		// one: there is no socket there to dial.
		dir := filepath.Join(t.TempDir(), "docker.sock")
		if err := os.Mkdir(dir, 0o750); err != nil {
			t.Fatalf("creating the directory stand-in: %v", err)
		}
		op := newDockerOperator(&dockerFakeClient{}, nil, dir, dockerTestLogger(&dockerLogBuffer{}))
		if op.Available() {
			t.Error("Available() = true for a directory where the socket should be, want false")
		}
	})

	t.Run("a tcp:// target reports available", func(t *testing.T) {
		t.Parallel()

		// A client dialling a TCP target has no file to look at, so the call's
		// own failure answers for it instead of a stat that could never succeed.
		op := newDockerOperator(
			&dockerFakeClient{}, nil, "tcp://127.0.0.1:2375", dockerTestLogger(&dockerLogBuffer{}),
		)
		if !op.Available() {
			t.Error("Available() = false for a tcp:// target, want true")
		}
	})
}

// TestDockerUnreachableDaemonDuringAnActionStaysUnavailable covers the daemon
// that was there when the agent started and is gone by the time an action runs:
// the failure travels out of the operator as the daemon package's own code, the
// id the action names cannot be resolved against an inventory nobody answered
// for, and the verb the caller asked for never runs.
func TestDockerUnreachableDaemonDuringAnActionStaysUnavailable(t *testing.T) {
	t.Parallel()

	client := &dockerFakeClient{
		containers: []docker.Container{{ID: dockerTestContainerID, Name: "web", State: "running"}},
		listErr: &docker.Error{
			Code: docker.CodeRuntimeUnavailable,
			Verb: docker.VerbContainerList,
			Err:  docker.ErrRuntimeUnavailable,
		},
	}
	op := newDockerOperator(client, nil, "", dockerTestLogger(&dockerLogBuffer{}))

	_, err := op.List(dockerTestContext(t), true)
	if err == nil {
		t.Fatal("List against an unreachable daemon = nil, want runtime_unavailable")
	}
	code, message := FrameCode(err)
	if code != CodeRuntimeUnavailable {
		t.Errorf("List code = %q, want %q", code, CodeRuntimeUnavailable)
	}
	if message == "" {
		t.Error("List answered with no message, want the reason it failed")
	}

	_, err = op.Start(dockerTestContext(t), dockerTestContainerID)
	if err == nil {
		t.Fatal("Start against an unreachable daemon = nil, want runtime_unavailable")
	}
	if code, _ := FrameCode(err); code != CodeRuntimeUnavailable {
		t.Errorf("Start code = %q, want %q", code, CodeRuntimeUnavailable)
	}
	if args := client.argsFor(docker.VerbContainerStart); len(args) != 0 {
		t.Errorf("ContainerStart was reached with %v while the daemon was unreachable", args)
	}
}

// TestDockerRecordedVerbsStayWithinTheSeven covers the closure the operator's
// privilege boundary rests on (plan 0.4.3): every daemon call a fake in this
// test binary recorded is one of the seven compiled verbs. This test drives all
// seven itself, so the set it checks is the whole surface rather than whatever
// the other tests happened to sample.
func TestDockerRecordedVerbsStayWithinTheSeven(t *testing.T) {
	t.Parallel()

	client := &dockerFakeClient{
		containers: []docker.Container{{ID: dockerTestContainerID, Name: "web", State: "running"}},
		stream: &dockerFakeStream{
			lines: []docker.LogLine{{Stream: docker.StreamStdout, Text: "hello"}},
		},
		pullDigest: dockerTestPullDigest,
	}
	op := dockerPolicyOperator(t, client, dockerPullPolicyConfig(), &dockerLogBuffer{})
	ctx := dockerTestContext(t)

	if _, err := op.List(ctx, true); err != nil {
		t.Fatalf("List = %v", err)
	}
	if _, err := op.Inspect(ctx, dockerTestContainerID); err != nil {
		t.Fatalf("Inspect = %v", err)
	}
	if _, err := op.Start(ctx, dockerTestContainerID); err != nil {
		t.Fatalf("Start = %v", err)
	}
	if _, err := op.Stop(ctx, dockerTestContainerID); err != nil {
		t.Fatalf("Stop = %v", err)
	}
	if _, err := op.Restart(ctx, dockerTestContainerID); err != nil {
		t.Fatalf("Restart = %v", err)
	}
	if err := op.Logs(ctx, dockerTestContainerID, docker.LogOptions{}, func(docker.LogLine) error {
		return nil
	}); err != nil {
		t.Fatalf("Logs = %v", err)
	}
	if _, err := op.Pull(ctx, "nginx:1.27", nil); err != nil {
		t.Fatalf("Pull = %v", err)
	}

	allowed := make(map[docker.Verb]struct{}, 7)
	for _, verb := range docker.Verbs() {
		allowed[verb] = struct{}{}
	}
	if len(allowed) != 7 {
		t.Fatalf("docker.Verbs() names %d verbs, want the seven of plan 0.4.3", len(allowed))
	}

	// This run reached all seven, and nothing else.
	reached := make(map[docker.Verb]struct{}, 7)
	for _, verb := range client.verbs() {
		if _, ok := allowed[verb]; !ok {
			t.Errorf("this run recorded the verb %q, which is not one of the seven", verb)
		}
		reached[verb] = struct{}{}
	}
	for _, verb := range docker.Verbs() {
		if _, ok := reached[verb]; !ok {
			t.Errorf("the run never reached %s, so the closure assertion would be a sample", verb)
		}
	}

	// Nothing any other test in this binary recorded falls outside the seven
	// either.
	for _, verb := range dockerSeenVerbs() {
		if _, ok := allowed[verb]; !ok {
			t.Errorf("a fake in this package recorded %q, which is not one of the seven", verb)
		}
	}
}

// ---------------------------------------------------------------------------
// The operator's own failure paths
// ---------------------------------------------------------------------------

// dockerOperatorAnswers calls every method on an operator that has no usable
// daemon and returns the errors they answer with, so one loop can assert what
// each of them says.
func dockerOperatorAnswers(t *testing.T, op *DockerOperator) []error {
	t.Helper()

	ctx := dockerTestContext(t)
	answers := make([]error, 0, 7)

	_, err := op.List(ctx, true)
	answers = append(answers, err)
	_, err = op.Inspect(ctx, dockerTestContainerID)
	answers = append(answers, err)
	_, err = op.Start(ctx, dockerTestContainerID)
	answers = append(answers, err)
	_, err = op.Stop(ctx, dockerTestContainerID)
	answers = append(answers, err)
	_, err = op.Restart(ctx, dockerTestContainerID)
	answers = append(answers, err)
	answers = append(answers, op.Logs(ctx, dockerTestContainerID, docker.LogOptions{Follow: true}, nil))
	_, err = op.Pull(ctx, "nginx:1.27", nil)
	answers = append(answers, err)

	return answers
}

// TestDockerOperatorWithAnInvalidConfigurationAnswersRuntimeUnavailable covers
// the other construction outcome NewDockerOperator documents: a docker block
// whose allowlist cannot be built is a defect in agent.yaml, so the error is
// returned — and the operator comes back beside it answering runtime_unavailable
// from every method, so a caller that keeps it cannot dereference a nil. A nil
// operator and a zero-value one answer the same way.
func TestDockerOperatorWithAnInvalidConfigurationAnswersRuntimeUnavailable(t *testing.T) {
	t.Parallel()

	t.Run("an image allowlist that cannot be compiled", func(t *testing.T) {
		t.Parallel()

		cfg := config.Docker{
			SocketPath:     filepath.Join(t.TempDir(), "docker.sock"),
			ImageAllowlist: []string{"([a-z"},
		}
		op, err := NewDockerOperator(dockerTestContext(t), cfg, dockerTestLogger(&dockerLogBuffer{}))
		if err == nil {
			t.Fatal("NewDockerOperator over an uncompilable image allowlist = nil error, want the configuration refused")
		}
		if op == nil {
			t.Fatal("NewDockerOperator returned no operator beside its error, want one that answers runtime_unavailable")
		}
		if op.Available() {
			t.Error("Available() = true for an operator that could not be built, want false")
		}

		for _, err := range dockerOperatorAnswers(t, op) {
			if err == nil {
				t.Error("an operator that could not be built answered nil, want runtime_unavailable")
				continue
			}
			code, message := FrameCode(err)
			if code != CodeRuntimeUnavailable {
				t.Errorf("code = %q, want %q", code, CodeRuntimeUnavailable)
			}
			if message == "" {
				t.Error("the refusal carries no message, want the layer that refused it")
			}
		}
	})

	t.Run("a nil operator", func(t *testing.T) {
		t.Parallel()

		var op *DockerOperator
		if op.Available() {
			t.Error("Available() = true on a nil operator, want false")
		}
		for _, err := range dockerOperatorAnswers(t, op) {
			if err == nil {
				t.Error("a nil operator answered nil, want runtime_unavailable rather than a panic")
				continue
			}
			if code, _ := FrameCode(err); code != CodeRuntimeUnavailable {
				t.Errorf("code = %q, want %q", code, CodeRuntimeUnavailable)
			}
		}
	})

	t.Run("a zero-value operator", func(t *testing.T) {
		t.Parallel()

		op := &DockerOperator{log: dockerTestLogger(&dockerLogBuffer{})}
		if op.Available() {
			t.Error("Available() = true for an operator with no client, want false")
		}
		for _, err := range dockerOperatorAnswers(t, op) {
			if err == nil {
				t.Error("an operator with no client answered nil, want runtime_unavailable")
				continue
			}
			code, message := FrameCode(err)
			if code != CodeRuntimeUnavailable {
				t.Errorf("code = %q, want %q", code, CodeRuntimeUnavailable)
			}
			if message == "" {
				t.Error("the refusal carries no message, want the reason it has no client")
			}
		}
	})
}

// TestDockerNilContextAndMissingLoggerDoNotPanic covers the two defensive
// fallbacks the operator applies to its own arguments: a nil context is a
// caller's mistake rather than a reason to panic, and an operator built without
// a logger still logs through the process default.
func TestDockerNilContextAndMissingLoggerDoNotPanic(t *testing.T) {
	t.Parallel()

	client := &dockerFakeClient{
		containers: []docker.Container{{ID: dockerTestContainerID, Name: "web", State: "running"}},
	}
	op := newDockerOperator(client, nil, "", nil)

	if op.logger() == nil {
		t.Error("logger() = nil for an operator built with no logger, want the process default")
	}

	containers, err := op.List(nil, true)
	if err != nil {
		t.Fatalf("List with a nil context = %v, want the host's containers", err)
	}
	if len(containers) != 1 {
		t.Errorf("List with a nil context returned %d containers, want the one on this host", len(containers))
	}
}

// TestDockerInspectAndLogsReportDaemonFailures covers the two ways a container
// read fails on the daemon's side: a refusal the daemon answered, which travels
// on with the id the operator resolved, and a stream it never returned, which
// becomes a failure rather than a nil the caller would dereference.
func TestDockerInspectAndLogsReportDaemonFailures(t *testing.T) {
	t.Parallel()

	daemonErr := &docker.Error{
		Code: docker.CodeDaemonError,
		Verb: docker.VerbContainerInspect,
		Err:  errors.New("no such container"),
	}

	t.Run("a daemon refusal from Inspect", func(t *testing.T) {
		t.Parallel()

		client := &dockerFakeClient{
			containers: []docker.Container{{ID: dockerTestContainerID, Name: "web", State: "running"}},
			inspectErr: daemonErr,
		}
		op := newDockerOperator(client, nil, "", dockerTestLogger(&dockerLogBuffer{}))

		// The request names a prefix; the daemon sees the full id it resolved to.
		_, err := op.Inspect(dockerTestContext(t), dockerTestContainerID[:minContainerIDPrefix])
		if !errors.Is(err, daemonErr) {
			t.Fatalf("Inspect = %v, want the daemon's own failure %v", err, daemonErr)
		}
		if code, _ := FrameCode(err); code != CodeDaemonError {
			t.Errorf("Inspect code = %q, want %q", code, CodeDaemonError)
		}
		if got := client.argsFor(docker.VerbContainerInspect); !slices.Equal(got, []string{dockerTestContainerID}) {
			t.Errorf("ContainerInspect was called with %v, want exactly [%s]", got, dockerTestContainerID)
		}
	})

	t.Run("a daemon refusal from Logs", func(t *testing.T) {
		t.Parallel()

		client := &dockerFakeClient{
			containers: []docker.Container{{ID: dockerTestContainerID, Name: "web", State: "running"}},
			logsErr:    daemonErr,
		}
		op := newDockerOperator(client, nil, "", dockerTestLogger(&dockerLogBuffer{}))

		err := op.Logs(dockerTestContext(t), dockerTestContainerID, docker.LogOptions{Follow: true},
			func(docker.LogLine) error { return nil })
		if !errors.Is(err, daemonErr) {
			t.Fatalf("Logs = %v, want the daemon's own failure %v", err, daemonErr)
		}
		if code, _ := FrameCode(err); code != CodeDaemonError {
			t.Errorf("Logs code = %q, want %q", code, CodeDaemonError)
		}
	})

	t.Run("a daemon that returned no log stream", func(t *testing.T) {
		t.Parallel()

		// No stream scripted: the fake answers (nil, nil), which is the
		// daemon-side defect Logs has to refuse rather than hand on.
		client := &dockerFakeClient{
			containers: []docker.Container{{ID: dockerTestContainerID, Name: "web", State: "running"}},
		}
		op := newDockerOperator(client, nil, "", dockerTestLogger(&dockerLogBuffer{}))

		err := op.Logs(dockerTestContext(t), dockerTestContainerID, docker.LogOptions{Follow: true},
			func(docker.LogLine) error { return nil })
		if err == nil {
			t.Fatal("Logs with no stream = nil, want a failure")
		}
		code, message := FrameCode(err)
		if code != CodeInternal {
			t.Errorf("missing stream code = %q, want %q", code, CodeInternal)
		}
		if message == "" {
			t.Error("missing stream carries no message, want the reason")
		}
	})
}

// TestDockerLogsStopsWhenTheConsumerStops covers the two ways a log relay ends
// early: a consumer whose emit returns an error stops the relay with that error,
// with the lines already relayed standing and the stream closed; and a read that
// failed because the caller went away is reported as cancelled rather than as a
// daemon fault (plan 0.4.5).
func TestDockerLogsStopsWhenTheConsumerStops(t *testing.T) {
	t.Parallel()

	t.Run("a consumer that stops reading", func(t *testing.T) {
		t.Parallel()

		stop := errors.New("the browser's buffer is full")
		stream := &dockerFakeStream{lines: []docker.LogLine{
			{Stream: docker.StreamStdout, Text: "first"},
			{Stream: docker.StreamStdout, Text: "second"},
		}}
		client := &dockerFakeClient{
			containers: []docker.Container{{ID: dockerTestContainerID, Name: "web", State: "running"}},
			stream:     stream,
		}
		op := newDockerOperator(client, nil, "", dockerTestLogger(&dockerLogBuffer{}))

		var emitted []string
		err := op.Logs(dockerTestContext(t), dockerTestContainerID, docker.LogOptions{Follow: true},
			func(line docker.LogLine) error {
				emitted = append(emitted, line.Text)
				return stop
			})
		if !errors.Is(err, stop) {
			t.Fatalf("Logs = %v, want the consumer's own error %v", err, stop)
		}
		if !slices.Equal(emitted, []string{"first"}) {
			t.Errorf("emit saw %v, want the relay to stop at the line the consumer refused", emitted)
		}
		if !stream.closed {
			t.Error("the stream was not closed after the consumer stopped reading")
		}
	})

	t.Run("a read that failed because the caller went away", func(t *testing.T) {
		t.Parallel()

		stream := &dockerFakeStream{
			lines:  []docker.LogLine{{Stream: docker.StreamStdout, Text: "first"}},
			failAs: context.Canceled,
		}
		client := &dockerFakeClient{
			containers: []docker.Container{{ID: dockerTestContainerID, Name: "web", State: "running"}},
			stream:     stream,
		}
		op := newDockerOperator(client, nil, "", dockerTestLogger(&dockerLogBuffer{}))

		err := op.Logs(dockerTestContext(t), dockerTestContainerID, docker.LogOptions{Follow: true},
			func(docker.LogLine) error { return nil })
		if err == nil {
			t.Fatal("Logs after a cancelled read = nil, want cancelled")
		}
		if code, _ := FrameCode(err); code != CodeCancelled {
			t.Errorf("cancelled read code = %q, want %q", code, CodeCancelled)
		}
	})
}

// TestDockerApplyLifecycleRefusesAVerbOutsideTheThree covers the default branch
// of the one switch that turns a verb into a daemon call: a verb that is not one
// of the three lifecycle calls reaches no call at all, which is what stops the
// switch from becoming a way to reach a verb the allowlist refuses.
func TestDockerApplyLifecycleRefusesAVerbOutsideTheThree(t *testing.T) {
	t.Parallel()

	client := &dockerFakeClient{
		containers: []docker.Container{{ID: dockerTestContainerID, Name: "web", State: "running"}},
	}
	op := newDockerOperator(client, nil, "", dockerTestLogger(&dockerLogBuffer{}))

	for _, verb := range []docker.Verb{
		docker.VerbContainerList,
		docker.VerbContainerInspect,
		docker.VerbContainerLogs,
		docker.VerbImagePull,
		docker.Verb("ContainerRemove"),
		"",
	} {
		_, err := op.applyLifecycle(dockerTestContext(t), verb, dockerTestContainerID)
		if err == nil {
			t.Errorf("applyLifecycle(%q) = nil, want a refusal", verb)
			continue
		}
		code, message := FrameCode(err)
		if code != CodeInternal {
			t.Errorf("applyLifecycle(%q) code = %q, want %q", verb, code, CodeInternal)
		}
		if message == "" {
			t.Errorf("applyLifecycle(%q) carries no message, want the verb it refused", verb)
		}
	}
	if calls := client.recorded(); len(calls) != 0 {
		t.Errorf("a verb outside the three lifecycle calls reached the daemon with %v", calls)
	}
}

// TestDockerPullRelaysProgressAndHonoursAConsumerError covers the pull's
// streaming half: the daemon's progress messages reach the callback in the order
// it sent them, a consumer that stops reading has its error returned in place of
// the result — the pull is drained rather than abandoned mid-flight — and an
// operator with no daemon refuses before the policy is consulted.
func TestDockerPullRelaysProgressAndHonoursAConsumerError(t *testing.T) {
	t.Parallel()

	progress := []docker.PullProgress{
		{Status: "Pulling fs layer", ID: "sha256:aaa"},
		{Status: "Downloading", ID: "sha256:aaa", Progress: "[==>   ]"},
		{Status: "Pull complete", ID: "sha256:aaa"},
	}

	t.Run("progress reaches the callback in order", func(t *testing.T) {
		t.Parallel()

		client := &dockerFakeClient{pullDigest: dockerTestPullDigest, pullProgress: progress}
		op := dockerPolicyOperator(t, client, dockerPullPolicyConfig(), &dockerLogBuffer{})

		var seen []docker.PullProgress
		result, err := op.Pull(dockerTestContext(t), "nginx:1.27", func(message docker.PullProgress) error {
			seen = append(seen, message)
			return nil
		})
		if err != nil {
			t.Fatalf("Pull = %v, want the daemon's result", err)
		}
		if !slices.Equal(seen, progress) {
			t.Errorf("progress = %v, want the three messages in the order the daemon sent them", seen)
		}
		if result.Digest != dockerTestPullDigest {
			t.Errorf("digest = %q, want %q", result.Digest, dockerTestPullDigest)
		}
	})

	t.Run("a consumer that stops reading has its error returned", func(t *testing.T) {
		t.Parallel()

		stop := errors.New("the log drawer was closed")
		client := &dockerFakeClient{pullDigest: dockerTestPullDigest, pullProgress: progress}
		op := dockerPolicyOperator(t, client, dockerPullPolicyConfig(), &dockerLogBuffer{})

		seen := 0
		result, err := op.Pull(dockerTestContext(t), "nginx:1.27", func(docker.PullProgress) error {
			seen++
			return stop
		})
		if !errors.Is(err, stop) {
			t.Fatalf("Pull = %v, want the consumer's own error %v", err, stop)
		}
		if seen != 1 {
			t.Errorf("the callback saw %d messages, want it to stop at the first refusal", seen)
		}
		if result != (docker.PullResult{}) {
			t.Errorf("Pull answered %v beside the consumer's error, want no result", result)
		}
		// The daemon was still asked once: a consumer's error does not abort a
		// pull that is already in flight.
		if got := client.argsFor(docker.VerbImagePull); !slices.Equal(got, []string{"nginx:1.27"}) {
			t.Errorf("ImagePull was called with %v, want exactly one call", got)
		}
	})

	t.Run("an operator with no daemon refuses before the policy is consulted", func(t *testing.T) {
		t.Parallel()

		var op *DockerOperator
		_, err := op.Pull(dockerTestContext(t), "nginx; rm -rf /", nil)
		if err == nil {
			t.Fatal("Pull on a nil operator = nil, want runtime_unavailable")
		}
		if code, _ := FrameCode(err); code != CodeRuntimeUnavailable {
			t.Errorf("code = %q, want %q", code, CodeRuntimeUnavailable)
		}
	})
}
