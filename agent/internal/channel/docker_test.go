// Tests for the Docker operator's host-side records and the error text they
// carry: a failed container action and a failed log stream each leave a WARN
// naming the verb, the resolved container id and the daemon's own error text,
// that text is folded onto one line and bounded so a verbose or garbled daemon
// cannot bury the record, and a nil error renders as nothing at all.
//
// Every test drives the unexported newDockerOperator seam with a fake
// dockerClient and a fake dockerLogStream, so no test here dials a daemon or
// needs Docker installed (plan 0.14.2: deterministic tests).
package channel

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/fleetview/fleetview/agent/internal/docker"
)

// dockerTestContainerID is the full id the fake inventory holds: the id every
// record must name, since a full id resolves without prefix matching.
const dockerTestContainerID = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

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

// dockerFakeClient is the seven-verb seam a test substitutes for the real
// client: List answers with the containers the test set, each lifecycle call
// returns its scripted error, and Logs hands back the scripted stream.
type dockerFakeClient struct {
	containers []docker.Container

	startErr   error
	stopErr    error
	restartErr error

	stream dockerLogStream
}

// List implements dockerClient.
func (c *dockerFakeClient) List(context.Context) ([]docker.Container, error) {
	return c.containers, nil
}

// Inspect implements dockerClient.
func (c *dockerFakeClient) Inspect(context.Context, string) (docker.ContainerDetail, error) {
	return docker.ContainerDetail{}, nil
}

// Logs implements dockerClient.
func (c *dockerFakeClient) Logs(context.Context, string, docker.LogOptions) (dockerLogStream, error) {
	return c.stream, nil
}

// Start implements dockerClient.
func (c *dockerFakeClient) Start(_ context.Context, id string) (docker.Container, error) {
	if c.startErr != nil {
		return docker.Container{}, c.startErr
	}
	return docker.Container{ID: id, State: "running"}, nil
}

// Stop implements dockerClient.
func (c *dockerFakeClient) Stop(_ context.Context, id string) (docker.Container, error) {
	if c.stopErr != nil {
		return docker.Container{}, c.stopErr
	}
	return docker.Container{ID: id, State: "exited"}, nil
}

// Restart implements dockerClient.
func (c *dockerFakeClient) Restart(_ context.Context, id string) (docker.Container, error) {
	if c.restartErr != nil {
		return docker.Container{}, c.restartErr
	}
	return docker.Container{ID: id, State: "running"}, nil
}

// Pull implements dockerClient.
func (c *dockerFakeClient) Pull(
	context.Context,
	string,
	func(docker.PullProgress),
) (docker.PullResult, error) {
	return docker.PullResult{}, nil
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

			if _, err := tc.call(op, context.Background(), dockerTestContainerID); err != daemonErr {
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
			err := op.Logs(context.Background(), dockerTestContainerID, docker.LogOptions{Follow: true},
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
